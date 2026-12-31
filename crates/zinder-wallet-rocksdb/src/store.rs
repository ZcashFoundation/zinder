//! Exact `RocksDB` wallet layout, admission, and reads.

use lru::LruCache;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    mem::size_of,
    num::{NonZeroU16, NonZeroU32, NonZeroU64, NonZeroUsize},
    ops::Range,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use zinder_rocksdb_bulk_load::{SortedVariableValues, VariableValueSorter};

use rust_rocksdb::{
    BlockBasedIndexType, BlockBasedOptions, BoundColumnFamily, Cache, ColumnFamilyDescriptor,
    DBCompressionType, DEFAULT_COLUMN_FAMILY_NAME, Direction, FlushOptions,
    IngestExternalFileOptions, IteratorMode, Options, ReadOptions, WriteBatch, WriteOptions,
    checkpoint::Checkpoint,
};
use zinder_canonical_facts::ValidatedCanonicalBlockReplay;
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, Network, TransparentLockHash,
    TransparentOutPoint, TransparentOutpointSpendStatus,
};
use zinder_store::{
    BoundedRocksDbOpen, CanonicalEventFence, CanonicalRetainedEvent, CanonicalStoreError,
    RocksDbIoMode, RocksDbOpenRole, RocksDbResourceBudget, build_block_based_table_factory,
    header_admission::OpenedSchemaCheck,
    keep_blocks_of_dropped_table_files, open_bounded_rocksdb,
    schema_admission::{AdmissionRole, AdmittedSchema, SchemaVersion},
    store_header_file::{Rebuild, STORE_HEADER_FILE_NAME},
};
use zinder_wallet_projection::{
    StoredWalletSpentOutput, StoredWalletUnspentOutput, TransparentUtxoSetCommitment,
    TransparentUtxoSetCommitmentBatcher, WALLET_PROJECTION_SCHEMA_VERSION,
    WALLET_PROJECTION_STORE_IDENTITY, WALLET_STORE_CONTROL_KEY, WalletAddressBalance,
    WalletAddressTransaction, WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletBlockHash,
    WalletCanonicalSourceIdentity, WalletOutpointKey, WalletProjectionBuildPlan,
    WalletProjectionBuildState, WalletProjectionDigestBatcher, WalletProjectionDigestBuilder,
    WalletProjectionReadyEvidence, WalletProjectionRowFamily, WalletReorgUndo, WalletSpentOutput,
    WalletStoreControlRecord, WalletUnspentOutput, WalletUtxoSetSummary,
};

use crate::{
    RocksDbWalletError, WalletColdReopenPhaseDurations, WalletColdValidationPhaseDurations,
    WalletTransitionFootprint,
    build_lock::WalletBuildLock,
    build_progress::{
        BuildProgress, check_build_cancelled, record_progress, record_progress_every_interval,
    },
    mount_root::{MountTable, SystemMounts, refuse_mount_root},
    projection_load::PreparedWalletProjectionLoad,
    schema_open,
};

#[cfg(test)]
use zinder_testkit::process_crash::crash_point;

#[cfg(not(test))]
const fn crash_point(_name: &str) {}

/// Exact clean wallet-store schema supported by this adapter.
pub const WALLET_ROCKSDB_SCHEMA_VERSION: u16 = WALLET_PROJECTION_SCHEMA_VERSION;

/// Cold-admitted identity and READY evidence for an owner-created wallet checkpoint.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalletOwnerCheckpointEvidence {
    /// Exact `RocksDB` database identity captured from the owner before the
    /// physical checkpoint was created and re-read from the cold checkpoint.
    ///
    /// This prevents a same-plan database swap between physical creation and
    /// cold admission from being mistaken for the owner's immutable copy.
    pub database_identity: Vec<u8>,
    /// Exact physical store identity admitted from the checkpoint.
    pub store_identity: &'static [u8],
    /// Exact physical schema admitted from the checkpoint.
    pub schema_version: u16,
    /// Immutable network admitted from the checkpoint.
    pub network: Network,
    /// Persisted READY evidence read from the cold-opened checkpoint.
    pub ready_evidence: WalletProjectionReadyEvidence,
}

/// Immutable context captured by a wallet owner during physical checkpoint
/// creation.
///
/// The value grants no filesystem access and can only cold-admit a checkpoint
/// whose database identity matches the source primary observed before the
/// checkpoint call.
#[derive(Clone, Debug)]
pub struct WalletOwnerCheckpointAdmission {
    network: Network,
    database_identity: Vec<u8>,
}

/// Explicit bounded resources for one non-serving wallet recovery admission.
///
/// The caller owns `staging_path`; admission creates and removes only its
/// sorter workspaces below that directory. A successful admission returns
/// immutable evidence and never returns a query-serving or mutable store
/// handle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletRecoveryAdmissionConfig<'staging> {
    /// Bounded resources applied while the checkpoint is opened.
    pub resource_budget: RocksDbResourceBudget,
    /// Existing private directory used for bounded external-sort workspaces.
    pub staging_path: &'staging Path,
    /// Accounted memory ceiling applied independently to each validation sorter.
    pub max_sort_memory_bytes_per_sorter: u64,
    /// Temporary-run byte ceiling applied independently to each validation sorter.
    pub max_temporary_file_bytes_per_sorter: u64,
    /// Accounted memory ceiling for reconstructing retained reorg-undo effects.
    pub max_accounted_reorg_undo_bytes: u64,
}

/// Durable BUILDING wallet store and its lease-management boundary.
///
/// The value owns no open database handle. Each mutation cold-opens the
/// singleton control record, synchronously replaces it, and closes again, so
/// lease ownership survives process restarts and no caller can retain an
/// untracked mutable database handle.
#[derive(Clone, Debug)]
pub struct RocksDbWalletBuildStore {
    store_path: std::path::PathBuf,
    resource_budget: RocksDbResourceBudget,
    network: Network,
}

pub(crate) const TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY: &str = "transparent_unspent_output";
pub(crate) const TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY: &str =
    "transparent_unspent_output_by_address";
pub(crate) const TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY: &str = "transparent_spent_output";
pub(crate) const TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY: &str =
    "transparent_address_transaction";
pub(crate) const TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY: &str = "transparent_address_balance";
pub(crate) const REORG_UNDO_COLUMN_FAMILY: &str = "reorg_undo";
pub(crate) const BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY: &str = "block_hash_by_height";

pub(crate) const WALLET_DATA_COLUMN_FAMILIES: [(&str, WalletProjectionRowFamily); 7] = [
    (
        TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY,
        WalletProjectionRowFamily::TransparentUnspentOutput,
    ),
    (
        TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
        WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
    ),
    (
        TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY,
        WalletProjectionRowFamily::TransparentSpentOutput,
    ),
    (
        TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY,
        WalletProjectionRowFamily::TransparentAddressTransaction,
    ),
    (
        TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY,
        WalletProjectionRowFamily::TransparentAddressBalance,
    ),
    (
        REORG_UNDO_COLUMN_FAMILY,
        WalletProjectionRowFamily::ReorgUndo,
    ),
    (
        BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY,
        WalletProjectionRowFamily::BlockHashByHeight,
    ),
];
/// Bloom-equivalent bits per key of the point-lookup filters, about a 1%
/// false-positive rate.
const POINT_LOOKUP_FILTER_BITS_PER_KEY: f64 = 10.0;
/// Flushed and L0 files keep Bloom filters, which build faster; files below L0,
/// including bulk-built ones, use Ribbon, which needs about 30% less memory.
const POINT_LOOKUP_FILTER_BLOOM_BEFORE_LEVEL: i32 = 1;
pub(crate) const ADDRESS_UNSPENT_KEY_BYTES: usize = 72;

/// A fresh BUILDING wallet store that cannot be admitted by query processes.
pub(crate) struct RocksDbWalletBuilder {
    bounded_open: BoundedRocksDbOpen,
    store_path: std::path::PathBuf,
    resource_budget: RocksDbResourceBudget,
    control: WalletStoreControlRecord,
}

/// A cold-reopened BUILDING store whose rows have not yet been validated.
pub(crate) struct ColdRocksDbWalletBuild {
    bounded_open: BoundedRocksDbOpen,
    control: WalletStoreControlRecord,
}

/// A cold-validated BUILDING store carrying the evidence it may publish.
pub(crate) struct ValidatedRocksDbWalletBuild {
    bounded_open: BoundedRocksDbOpen,
    control: WalletStoreControlRecord,
    prefix: WalletProjectionReadyEvidence,
    validation_evidence: WalletColdValidationEvidence,
}

/// Explicit bounded resources for one cold digest and row-count readback.
#[derive(Clone, Copy)]
pub(crate) struct WalletColdValidationConfig<'progress> {
    pub(crate) max_accounted_reorg_undo_bytes: u64,
    /// Optional observer for the rows read back.
    pub(crate) progress: Option<&'progress BuildProgress<'progress>>,
    /// Requested hash-prefix key ranges the primary output and
    /// address-transaction families are each read back in, each on its own
    /// thread.
    pub(crate) family_scan_ranges: NonZeroU32,
    /// Fewest rows each requested scan range must cover; smaller stores use
    /// fewer ranges.
    pub(crate) min_rows_per_scan_range: NonZeroU64,
}

/// Fewest rows a production cold-validation scan range covers.
///
/// A family with fewer rows than this is read on one thread.
pub(crate) const MIN_ROWS_PER_SCAN_RANGE: NonZeroU64 = match NonZeroU64::new(1 << 16) {
    Some(rows) => rows,
    None => NonZeroU64::MIN,
};

/// Bounded work evidence from cold digest and row-count readback.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct WalletColdValidationEvidence {
    pub(crate) peak_accounted_reorg_undo_bytes: u64,
    pub(crate) max_accounted_reorg_undo_bytes: u64,
    pub(crate) random_read_count: u64,
    pub(crate) phase_durations: WalletColdValidationPhaseDurations,
}

const BLOCK_HASH_CACHE_CHUNK_SHIFT: u32 = 7;
const BLOCK_HASH_CACHE_CHUNK_LEN: usize = 1 << BLOCK_HASH_CACHE_CHUNK_SHIFT;

#[derive(Clone, Debug)]
struct BlockHashChunk {
    present: u128,
    hashes: [[u8; 32]; BLOCK_HASH_CACHE_CHUNK_LEN],
}

impl BlockHashChunk {
    const fn empty() -> Self {
        Self {
            present: 0,
            hashes: [[0_u8; 32]; BLOCK_HASH_CACHE_CHUNK_LEN],
        }
    }

    const fn chunk_id(height: BlockHeight) -> u32 {
        height.value() >> BLOCK_HASH_CACHE_CHUNK_SHIFT
    }

    fn offset(height: BlockHeight) -> usize {
        usize::try_from(height.value() & 0x7f).unwrap_or(0)
    }

    fn get(&self, height: BlockHeight) -> Option<BlockHash> {
        let offset = Self::offset(height);
        if (self.present & (1_u128 << offset)) == 0 {
            return None;
        }
        Some(BlockHash::from_bytes(self.hashes[offset]))
    }

    fn insert(&mut self, height: BlockHeight, hash: BlockHash) {
        let offset = Self::offset(height);
        self.present |= 1_u128 << offset;
        self.hashes[offset] = hash.as_bytes();
    }
}

/// Bounded LRU-evicting chunk cache of `block_hash_by_height` rows.
#[derive(Debug)]
pub(crate) struct BlockHashChunkCache {
    state: parking_lot::Mutex<LruCache<u32, Box<BlockHashChunk>>>,
}

impl BlockHashChunkCache {
    pub(crate) fn for_bounded_open(bounded_open: &BoundedRocksDbOpen) -> Self {
        let chunk_bytes = BLOCK_HASH_CACHE_CHUNK_LEN * 32 + size_of::<u128>();
        let cache_capacity = bounded_open.block_cache.get_capacity();
        let budget_bytes = (cache_capacity / 4).clamp(1024 * 1024, 128 * 1024 * 1024);
        let max_chunks = (budget_bytes / chunk_bytes).max(16);
        let capacity = NonZeroUsize::new(max_chunks).unwrap_or(NonZeroUsize::MIN);
        Self {
            state: parking_lot::Mutex::new(LruCache::new(capacity)),
        }
    }

    #[cfg(test)]
    fn with_max_chunks(max_chunks: usize) -> Self {
        let capacity = NonZeroUsize::new(max_chunks.max(1)).unwrap_or(NonZeroUsize::MIN);
        Self {
            state: parking_lot::Mutex::new(LruCache::new(capacity)),
        }
    }

    pub(crate) fn invalidate_from(&self, min_height: BlockHeight) {
        let first_invalid_chunk = BlockHashChunk::chunk_id(min_height);
        let mut guard = self.state.lock();
        let stale: Vec<u32> = guard
            .iter()
            .filter_map(|(&chunk_id, _)| (chunk_id >= first_invalid_chunk).then_some(chunk_id))
            .collect();
        for chunk_id in stale {
            let _ = guard.pop(&chunk_id);
        }
    }

    fn insert_chunk(&self, chunk_id: u32, chunk: Box<BlockHashChunk>) {
        let _ = self.state.lock().put(chunk_id, chunk);
    }
}

fn lookup_cached_block_hash(
    cache: &mut LruCache<u32, Box<BlockHashChunk>>,
    height: BlockHeight,
) -> Option<BlockHash> {
    let chunk_id = BlockHashChunk::chunk_id(height);
    cache.get(&chunk_id).and_then(|chunk| chunk.get(height))
}

/// One admitted READY wallet `RocksDB` store.
///
/// The private database handle prevents consumers from bypassing the wallet
/// row codecs or mutating a store after admission.
pub struct RocksDbWalletStore {
    pub(crate) bounded_open: Arc<BoundedRocksDbOpen>,
    pub(crate) io_mode: RocksDbIoMode,
    pub(crate) control: WalletStoreControlRecord,
    pub(crate) ready_evidence: WalletProjectionReadyEvidence,
    pub(crate) block_hash_cache: Arc<BlockHashChunkCache>,
    /// Writer generation of the READY publication whose durable undo suffix
    /// this handle verified, by reading every retained row or by publishing an
    /// append planned on a verified suffix. `None` until the handle's first
    /// transition reads the whole suffix.
    pub(crate) verified_undo_suffix_generation: Option<u64>,
    pub(crate) last_transition_footprint: Option<WalletTransitionFootprint>,
    /// Whether the write-ahead log holds a published transition this handle
    /// has not synced yet. At most one does: the next transition syncs it
    /// before it plans.
    pub(crate) transition_sync_pending: bool,
    /// Header this handle was admitted with.
    pub(crate) admitted_schema: AdmittedSchema,
    pub(crate) primary_publication: Option<crate::WalletPrimaryPublication>,
}

/// A cold-admitted READY wallet held only for canonical following.
///
/// Unlike [`RocksDbWalletStore`], this type intentionally cannot serve query
/// reads. It exposes the persisted source evidence and atomic following
/// transitions, then requires an exact source match through
/// [`Self::into_ready_store`] before it can become a query-serving store.
pub struct RocksDbWalletFollowingStore {
    pub(crate) store: RocksDbWalletStore,
}

/// What [`RocksDbWalletStore::open_resumable`] found at a wallet path.
pub enum ResumableWallet {
    /// A READY wallet, opened for following.
    Ready(Box<RocksDbWalletFollowingStore>),
    /// Nothing is stored there.
    Absent,
    /// An unfinished build was there and is removed, so nothing is stored
    /// there now.
    UnfinishedBuildDiscarded,
}

impl RocksDbWalletBuildStore {
    /// Creates a fresh, non-queryable BUILDING store.
    ///
    /// The store is initialized in a sibling directory and renamed into place
    /// after its unfinished header and BUILDING control record are durable.
    pub fn create_fresh(
        path: impl AsRef<Path>,
        network: Network,
        plan: WalletProjectionBuildPlan,
        supported_reorg_depth: u32,
        resource_budget: RocksDbResourceBudget,
    ) -> Result<Self, RocksDbWalletError> {
        let path = path.as_ref();
        validate_resource_budget(resource_budget)?;
        if path.symlink_metadata().is_ok() {
            return Err(RocksDbWalletError::PathNotFresh {
                path: path.to_path_buf(),
            });
        }
        let header = schema_open::fresh_header(path, network)?;
        let initialization_path = crate::build::store_initialization_path(path);
        create_fresh_directory(&initialization_path)?;
        crash_point("wallet_projection.build_store.after_initialization_directory");
        schema_open::record_header(&initialization_path, header, Rebuild::Unfinished)?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Primary {
                path: &initialization_path,
            },
            resource_budget,
            wallet_column_family_descriptors_at(header.schema()),
        )
        .map_err(|source| RocksDbWalletError::rocksdb("fresh build-store open", source))?;
        let control = WalletStoreControlRecord {
            network,
            supported_reorg_depth,
            writer_generation: 0,
            build_state: WalletProjectionBuildState::Building(plan),
        };
        write_control_sync(&bounded_open, &control)?;
        drop(bounded_open);
        crash_point("wallet_projection.build_store.before_wallet_path_rename");
        zinder_store::store_directory::install_staged_directory(&initialization_path, path)
            .map_err(|error| RocksDbWalletError::PathUnavailable {
                path: error.path,
                source: error.source,
            })?;
        let store_path =
            fs::canonicalize(path).map_err(|source| RocksDbWalletError::PathUnavailable {
                path: path.to_path_buf(),
                source,
            })?;
        Ok(Self {
            store_path,
            resource_budget,
            network,
        })
    }

    /// Reopens an existing unfinished build, as its header file records it.
    ///
    /// Returns [`RocksDbWalletError::SchemaAdmission`] for a finished wallet.
    pub fn open(
        path: impl AsRef<Path>,
        expected_network: Network,
        resource_budget: RocksDbResourceBudget,
    ) -> Result<Self, RocksDbWalletError> {
        validate_resource_budget(resource_budget)?;
        let path = path.as_ref();
        let store_path =
            fs::canonicalize(path).map_err(|source| RocksDbWalletError::PathUnavailable {
                path: path.to_path_buf(),
                source,
            })?;
        schema_open::unfinished_header(&store_path, expected_network)?;
        Ok(Self {
            store_path,
            resource_budget,
            network: expected_network,
        })
    }

    /// Removes an unfinished build and its owned staging files.
    ///
    /// The build lock excludes a builder that is still active on this path.
    /// The header file is removed last, so an interrupted removal still names
    /// an unfinished build that the next start can discard.
    pub fn discard_unpublished(self) -> Result<(), RocksDbWalletError> {
        let _build_lock = WalletBuildLock::acquire(&self.store_path)?;
        schema_open::unfinished_header(&self.store_path, self.network)?;

        let staging_path = crate::build::projection_staging_path(&self.store_path);
        if staging_path.exists() {
            fs::remove_dir_all(&staging_path).map_err(|source| {
                RocksDbWalletError::PathUnavailable {
                    path: staging_path,
                    source,
                }
            })?;
        }
        remove_store_directory(&self.store_path).map_err(|source| {
            RocksDbWalletError::PathUnavailable {
                path: self.store_path,
                source,
            }
        })
    }

    fn open_building_control(
        &self,
        role: RocksDbOpenRole<'_>,
    ) -> Result<(BoundedRocksDbOpen, WalletStoreControlRecord), RocksDbWalletError> {
        let schema = schema_open::unfinished_header(&self.store_path, self.network)?.schema();
        require_exact_column_families(&self.store_path, schema)?;
        let bounded_open = open_bounded_rocksdb(
            role,
            self.resource_budget,
            wallet_column_family_descriptors_at(schema),
        )
        .map_err(|source| RocksDbWalletError::rocksdb("building store open", source))?;
        let control = decode_only_control(&bounded_open)?;
        require_building_control(&control, &self.store_path, self.network)?;
        Ok((bounded_open, control))
    }
}

impl RocksDbWalletBuilder {
    pub(crate) fn create_fresh(
        build_store: RocksDbWalletBuildStore,
    ) -> Result<Self, RocksDbWalletError> {
        let (bounded_open, control) =
            build_store.open_building_control(RocksDbOpenRole::ExistingPrimary {
                path: &build_store.store_path,
            })?;
        Ok(Self {
            bounded_open,
            store_path: build_store.store_path,
            resource_budget: build_store.resource_budget,
            control,
        })
    }

    /// Returns column-family options identical to those used by the BUILDING store.
    pub(crate) fn column_family_options(&self) -> WalletColumnFamilyOptions {
        WalletColumnFamilyOptions::new(&self.bounded_open.block_cache, self.resource_budget)
    }

    #[cfg(test)]
    pub(crate) const fn test_bounded_open(&self) -> &BoundedRocksDbOpen {
        &self.bounded_open
    }

    pub(crate) fn ingest_projection_ssts(
        &self,
        prepared: &mut PreparedWalletProjectionLoad,
        progress: &BuildProgress<'_>,
    ) -> Result<(), RocksDbWalletError> {
        self.require_ingestion_plan(prepared)?;
        ingest_projection_families(
            &self.bounded_open,
            std::mem::take(&mut prepared.families),
            Some(progress),
        )?;
        #[cfg(any(test, zinder_migration_rehearsal))]
        crate::rehearsal_step::fill_fresh_build(&self.bounded_open)?;
        Ok(())
    }

    fn require_ingestion_plan(
        &self,
        prepared: &PreparedWalletProjectionLoad,
    ) -> Result<(), RocksDbWalletError> {
        let WalletProjectionBuildState::Building(plan) = &self.control.build_state else {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "projection SST ingestion requires a BUILDING control record",
            });
        };
        if prepared.network != self.control.network
            || prepared.supported_reorg_depth != self.control.supported_reorg_depth
            || prepared.tip != plan.settled_tip
        {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "prepared projection differs from the BUILDING plan",
            });
        }
        Ok(())
    }

    /// Flushes, closes, and cold-reopens a complete BUILDING store.
    pub(crate) fn reopen_for_validation(
        self,
    ) -> Result<(ColdRocksDbWalletBuild, WalletColdReopenPhaseDurations), RocksDbWalletError> {
        let close_started = Instant::now();
        flush_wallet_rows(&self.bounded_open)?;
        let database_identity = self
            .bounded_open
            .db
            .get_db_identity()
            .map_err(|source| RocksDbWalletError::rocksdb("database identity read", source))?;
        let store_path = self.store_path.clone();
        let resource_budget = self.resource_budget;
        let expected_control = self.control.clone();
        drop(self);
        let flush_and_close = close_started.elapsed();

        let reopen_started = Instant::now();
        let schema =
            schema_open::unfinished_header(&store_path, expected_control.network)?.schema();
        require_exact_column_families(&store_path, schema)?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path: &store_path },
            resource_budget,
            wallet_column_family_descriptors_at(schema),
        )
        .map_err(|source| RocksDbWalletError::rocksdb("cold publication reopen", source))?;
        let reopened_identity = bounded_open.db.get_db_identity().map_err(|source| {
            RocksDbWalletError::rocksdb("reopened database identity read", source)
        })?;
        if reopened_identity != database_identity {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "database identity changed before cold publication validation",
            });
        }
        let reopened_control = decode_only_control(&bounded_open)?;
        if reopened_control != expected_control {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "BUILDING control changed before cold publication validation",
            });
        }
        Ok((
            ColdRocksDbWalletBuild {
                bounded_open,
                control: reopened_control,
            },
            WalletColdReopenPhaseDurations {
                flush_and_close,
                cold_reopen: reopen_started.elapsed(),
            },
        ))
    }
}

impl ColdRocksDbWalletBuild {
    pub(crate) fn validate_rows(
        self,
        prefix: WalletProjectionReadyEvidence,
        config: WalletColdValidationConfig<'_>,
    ) -> Result<ValidatedRocksDbWalletBuild, RocksDbWalletError> {
        let WalletProjectionBuildState::Building(plan) = self.control.build_state else {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "cold validation requires a BUILDING control record",
            });
        };
        if plan.settled_tip != prefix.source_position.tip {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "cold validation evidence differs from the BUILDING plan",
            });
        }
        let validation_evidence = validate_ready_rows_by_readback(
            &self.bounded_open,
            self.control.network,
            &prefix,
            config,
        )?;
        Ok(ValidatedRocksDbWalletBuild {
            bounded_open: self.bounded_open,
            control: self.control,
            prefix,
            validation_evidence,
        })
    }
}

impl ValidatedRocksDbWalletBuild {
    pub(crate) const fn validation_evidence(&self) -> WalletColdValidationEvidence {
        self.validation_evidence
    }

    pub(crate) fn publish_tail<I>(
        self,
        target: WalletCanonicalSourceIdentity,
        replay: (BlockHeightRange, I),
        max_undo_bytes: u64,
        cancelled: impl FnOnce() -> bool,
    ) -> Result<(RocksDbWalletStore, u64), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
    {
        let limit = NonZeroU64::MIN
            .saturating_add(crate::MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES - 1);
        let planned = crate::transition::plan_projection_advance(
            (&self.bounded_open, &self.control),
            &self.prefix,
            crate::transition::ProjectionAdvanceBudgets {
                max_logical_bytes: limit,
                max_undo_bytes,
            },
            replay,
            target.settled_tip(),
        )?;
        if planned.tip != target.source_position().tip
            || planned.source_sequence_digest != target.source_sequence_digest()
        {
            return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
                reason: "cold-build tail differs from the target canonical fence",
            });
        }
        let undo_bytes = planned.peak_undo_bytes;
        let ready = WalletProjectionReadyEvidence {
            source_position: target.source_position(),
            settled_tip: planned.settled_tip,
            source_sequence_digest: planned.source_sequence_digest,
            row_counts: planned.row_counts,
            projection_digest: planned.projection_digest,
            projection_accumulator: planned.projection_accumulator.clone(),
            utxo_summary: planned.utxo_summary.clone(),
        };
        let next_control = self.ready_control(ready.clone());
        let publication = crate::transition::prepare_projection_advance(
            &self.bounded_open,
            &self.control,
            planned,
            &next_control,
        )?;
        if cancelled() {
            return Err(RocksDbWalletError::ProjectionBuildCancelled);
        }
        publication.write()?;
        Ok((self.into_store(next_control, ready)?, undo_bytes))
    }

    #[cfg(test)]
    pub(crate) fn publish_ready(self) -> Result<RocksDbWalletStore, RocksDbWalletError> {
        let ready = self.prefix.clone();
        let next_control = self.ready_control(ready.clone());
        crate::transition::prepare_control_only(
            &self.bounded_open,
            &self.control,
            &next_control,
            NonZeroU64::MIN
                .saturating_add(crate::MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES - 1),
        )?
        .write()?;
        self.into_store(next_control, ready)
    }

    fn ready_control(&self, evidence: WalletProjectionReadyEvidence) -> WalletStoreControlRecord {
        WalletStoreControlRecord {
            network: self.control.network,
            supported_reorg_depth: self.control.supported_reorg_depth,
            writer_generation: self.control.writer_generation,
            build_state: WalletProjectionBuildState::Ready(evidence),
        }
    }

    /// Records the durable READY publication as finished in the header file,
    /// which is what lets any later open admit the wallet.
    fn into_store(
        self,
        control: WalletStoreControlRecord,
        ready_evidence: WalletProjectionReadyEvidence,
    ) -> Result<RocksDbWalletStore, RocksDbWalletError> {
        let path = self.bounded_open.db.path();
        let header = schema_open::unfinished_header(path, control.network)?;
        schema_open::record_header(path, header, Rebuild::Finished)?;
        crash_point("wallet_projection.build_publication.after_finished_header");
        let admitted_schema = schema_open::admit(path, control.network, AdmissionRole::Writer)?;
        let block_hash_cache = BlockHashChunkCache::for_bounded_open(&self.bounded_open);
        Ok(RocksDbWalletStore {
            io_mode: self.bounded_open.io_mode,
            bounded_open: Arc::new(self.bounded_open),
            control,
            ready_evidence,
            block_hash_cache: Arc::new(block_hash_cache),
            verified_undo_suffix_generation: None,
            transition_sync_pending: false,
            last_transition_footprint: None,
            admitted_schema,
            primary_publication: None,
        })
    }
}

impl RocksDbWalletStore {
    /// Opens an existing READY store after exact schema and control admission.
    pub fn open_ready(
        path: impl AsRef<Path>,
        expected_network: Network,
        expected_source: WalletCanonicalSourceIdentity,
        resource_budget: RocksDbResourceBudget,
    ) -> Result<Self, RocksDbWalletError> {
        Self::open_ready_for_following(path, expected_network, resource_budget)?
            .into_ready_store(expected_source)
    }

    /// Cold-opens READY state for canonical following without serving it.
    ///
    /// This path performs the same exact on-disk schema, singleton-control,
    /// network, READY lifecycle, and serialized-accumulator decoding as
    /// [`Self::open_ready`], but deliberately does not compare the persisted
    /// source fence with a potentially newer canonical writer. It does not
    /// rescan the row families; full row-to-accumulator validation remains the
    /// bounded BUILDING-to-READY publication check. The first transition on
    /// the returned handle reads and decodes every retained undo row before
    /// it publishes, and a missing, corrupt, or disconnected row fails it.
    ///
    /// The returned [`RocksDbWalletFollowingStore`] exposes no query methods;
    /// callers must converge it through retained canonical events and then
    /// call [`RocksDbWalletFollowingStore::into_ready_store`] with an exact
    /// source identity before serving queries.
    pub fn open_ready_for_following(
        path: impl AsRef<Path>,
        expected_network: Network,
        resource_budget: RocksDbResourceBudget,
    ) -> Result<RocksDbWalletFollowingStore, RocksDbWalletError> {
        Self::open_ready_for_following_with_resources(path, expected_network, resource_budget)
    }

    /// Opens a READY wallet store for following using explicit open resources
    /// (for example, a shared block cache in single-process `zinder serve`).
    pub fn open_ready_for_following_with_resources(
        path: impl AsRef<Path>,
        expected_network: Network,
        resources: impl Into<zinder_store::RocksDbOpenResources>,
    ) -> Result<RocksDbWalletFollowingStore, RocksDbWalletError> {
        let resources = resources.into();
        resources
            .validate()
            .map_err(|reason| RocksDbWalletError::InvalidResourceBudget { reason })?;
        let path = path.as_ref();
        let store_path =
            fs::canonicalize(path).map_err(|source| RocksDbWalletError::PathUnavailable {
                path: path.to_path_buf(),
                source,
            })?;
        let admitted_schema =
            schema_open::admit(&store_path, expected_network, AdmissionRole::Writer)?;
        let schema = admitted_schema.store().schema();
        require_exact_column_families(&store_path, schema)?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path: &store_path },
            resources,
            wallet_column_family_descriptors_at(schema),
        )
        .map_err(|source| RocksDbWalletError::rocksdb("ready open", source))?;
        schema_open::recheck(
            &store_path,
            expected_network,
            admitted_schema,
            OpenedSchemaCheck::Writer,
        )?;
        require_exact_open_column_families(&bounded_open.db, schema)?;
        let control = decode_only_control(&bounded_open)?;
        let ready_evidence = ready_evidence_from_control(&control, &store_path, expected_network)?;
        let block_hash_cache = BlockHashChunkCache::for_bounded_open(&bounded_open);
        Ok(RocksDbWalletFollowingStore {
            store: Self {
                io_mode: bounded_open.io_mode,
                bounded_open: Arc::new(bounded_open),
                ready_evidence,
                control,
                block_hash_cache: Arc::new(block_hash_cache),
                verified_undo_suffix_generation: None,
                transition_sync_pending: false,
                last_transition_footprint: None,
                admitted_schema,
                primary_publication: None,
            },
        })
    }

    /// Opens the wallet at `path` to resume following it, or removes the
    /// build an earlier start left unfinished there.
    ///
    /// The projector calls this at every start, after
    /// [`Self::upgrade_schema`]. Only a wallet whose header file records an
    /// unfinished build is removed. A finished wallet that a schema step has
    /// to upgrade, or that stopped inside one, is
    /// [`RocksDbWalletError::SchemaStepPending`]: it keeps every row, and the
    /// caller must not build over it.
    ///
    /// # Errors
    ///
    /// Returns every refusal of [`Self::open_ready_for_following`] other
    /// than [`RocksDbWalletError::StoreNotReady`], and any failure to remove
    /// the unfinished build. A wallet path that is a mount point and holds
    /// an unfinished build, or no wallet header at all (such as a fresh volume
    /// with only `lost+found`), is
    /// [`RocksDbWalletError::WalletPathIsMountPoint`], and is left unchanged.
    /// On Linux, such a path is [`RocksDbWalletError::MountTableUnavailable`]
    /// when `/proc/self/mountinfo` cannot be read.
    pub fn open_resumable(
        path: impl AsRef<Path>,
        expected_network: Network,
        resource_budget: RocksDbResourceBudget,
    ) -> Result<ResumableWallet, RocksDbWalletError> {
        Self::open_resumable_with_resources(path, expected_network, resource_budget)
    }

    /// Opens the wallet at `path` using explicit open resources (for example,
    /// a shared block cache in single-process `zinder serve`).
    ///
    /// # Errors
    ///
    /// Refuses exactly what [`Self::open_resumable`] refuses, including a
    /// mount point.
    pub fn open_resumable_with_resources(
        path: impl AsRef<Path>,
        expected_network: Network,
        resources: impl Into<zinder_store::RocksDbOpenResources>,
    ) -> Result<ResumableWallet, RocksDbWalletError> {
        Self::open_resumable_with(path.as_ref(), expected_network, resources, &SystemMounts)
    }

    /// Opens as [`Self::open_resumable_with_resources`] does, reading mount
    /// points from `mounts`.
    ///
    /// A READY wallet at a mount point still opens. An unfinished build or a
    /// location with no wallet header there is refused unchanged, because no
    /// build could replace it.
    pub(crate) fn open_resumable_with(
        path: &Path,
        expected_network: Network,
        resources: impl Into<zinder_store::RocksDbOpenResources>,
        mounts: &dyn MountTable,
    ) -> Result<ResumableWallet, RocksDbWalletError> {
        let resources = resources.into();
        let resource_budget = resources.budget();
        if !path.exists() {
            return Ok(ResumableWallet::Absent);
        }
        match Self::open_ready_for_following_with_resources(path, expected_network, resources) {
            Ok(wallet) => Ok(ResumableWallet::Ready(Box::new(wallet))),
            Err(RocksDbWalletError::StoreNotReady { .. }) => {
                refuse_mount_root(path, mounts)?;
                RocksDbWalletBuildStore::open(path, expected_network, resource_budget)?
                    .discard_unpublished()?;
                Ok(ResumableWallet::UnfinishedBuildDiscarded)
            }
            // A fresh volume holds `lost+found` and no wallet header. No build
            // can replace its mount point either, so that is the refusal.
            Err(error) if schema_open::is_unrecognized_location(&error) => {
                refuse_mount_root(path, mounts)?;
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    /// Flushes wallet rows to SST files and synchronizes the write-ahead log.
    ///
    /// Call this before measuring SST footprint after a build or transition.
    pub fn flush(&self) -> Result<(), RocksDbWalletError> {
        flush_wallet_rows(&self.bounded_open)
    }

    /// Returns the decoded READY evidence that admitted this store.
    #[must_use]
    pub const fn ready_evidence(&self) -> &WalletProjectionReadyEvidence {
        &self.ready_evidence
    }

    /// Returns the size of the last transition this handle published, or
    /// `None` before its first.
    #[must_use]
    pub const fn last_transition_footprint(&self) -> Option<WalletTransitionFootprint> {
        self.last_transition_footprint
    }

    /// Returns the store's immutable network.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.control.network
    }

    /// Returns one current output by exact outpoint.
    pub fn find_unspent_output(
        &self,
        outpoint: TransparentOutPoint,
    ) -> Result<Option<WalletUnspentOutput>, RocksDbWalletError> {
        let key = WalletOutpointKey::new(outpoint);
        let Some(stored) = self.read_optional(
            TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY,
            key.as_bytes(),
            |encoded| StoredWalletUnspentOutput::decode_value(key, encoded),
        )?
        else {
            return Ok(None);
        };
        let block_hash = self.require_block_hash(stored.created_at.block_height)?;
        Ok(Some(stored.into_unspent(block_hash)))
    }

    /// Returns one historical spent output by exact outpoint.
    pub fn find_spent_output(
        &self,
        outpoint: TransparentOutPoint,
    ) -> Result<Option<WalletSpentOutput>, RocksDbWalletError> {
        let key = WalletOutpointKey::new(outpoint);
        let Some(stored) = self.read_optional(
            TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY,
            key.as_bytes(),
            StoredWalletSpentOutput::decode_value,
        )?
        else {
            return Ok(None);
        };
        let spent_hash = self.require_block_hash(stored.spent_at.block_height)?;
        Ok(Some(stored.into_spent(spent_hash)))
    }

    /// Returns spend statuses for `outpoints` in input order using batched
    /// `RocksDB` `MultiGet` lookups.
    ///
    /// Unspent rows are validated without looking up `block_hash_by_height`.
    /// When `stop_at_first_not_found` is `true`, evaluation stops at the first
    /// absent outpoint (inclusive), preserving serial first-not-found and
    /// error-ordering semantics.
    pub fn outpoint_spend_statuses(
        &self,
        outpoints: &[TransparentOutPoint],
        stop_at_first_not_found: bool,
    ) -> Result<Vec<TransparentOutpointSpendStatus>, RocksDbWalletError> {
        if outpoints.is_empty() {
            return Ok(Vec::new());
        }
        let unspent_family =
            column_family(&self.bounded_open, TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY)?;
        let keys: Vec<WalletOutpointKey> = outpoints
            .iter()
            .copied()
            .map(WalletOutpointKey::new)
            .collect();
        let unspent_rows = self.bounded_open.db.batched_multi_get_cf(
            &unspent_family,
            keys.iter().map(WalletOutpointKey::as_bytes),
            false,
        );
        let mut not_unspent_indices = Vec::new();
        for (index, row) in unspent_rows.iter().enumerate() {
            if matches!(row, Ok(None)) {
                not_unspent_indices.push(index);
            }
        }
        let spent_rows = if not_unspent_indices.is_empty() {
            Vec::new()
        } else {
            let spent_family =
                column_family(&self.bounded_open, TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY)?;
            self.bounded_open.db.batched_multi_get_cf(
                &spent_family,
                not_unspent_indices
                    .iter()
                    .map(|&index| keys[index].as_bytes()),
                false,
            )
        };
        let mut spent_iter = spent_rows.into_iter();
        let mut statuses = Vec::with_capacity(outpoints.len());
        let mut spent_heights = Vec::new();

        for (index, unspent_row) in unspent_rows.into_iter().enumerate() {
            let unspent_encoded = unspent_row.map_err(|source| {
                RocksDbWalletError::rocksdb("batched unspent spend-status read", source)
            })?;
            if let Some(encoded) = unspent_encoded {
                let _ = StoredWalletUnspentOutput::decode_value(keys[index], &encoded)?;
                statuses.push(TransparentOutpointSpendStatus::Unspent);
                continue;
            }
            let spent_encoded = spent_iter
                .next()
                .ok_or(RocksDbWalletError::AdmissionChanged {
                    reason: "batched spent spend-status result count mismatch",
                })?
                .map_err(|source| {
                    RocksDbWalletError::rocksdb("batched spent spend-status read", source)
                })?;
            if let Some(encoded) = spent_encoded {
                let stored = StoredWalletSpentOutput::decode_value(&encoded)?;
                let status_index = statuses.len();
                spent_heights.push((status_index, stored.spent_at.block_height));
                statuses.push(TransparentOutpointSpendStatus::SpentBy {
                    transaction_id: stored.spent_at.transaction_id,
                    input_kind: stored.input_kind,
                    input_index: stored.input_index,
                    block: BlockId::new(
                        stored.spent_at.block_height,
                        BlockHash::from_bytes([0_u8; 32]),
                    ),
                });
            } else {
                statuses.push(TransparentOutpointSpendStatus::NotFound);
                if stop_at_first_not_found {
                    break;
                }
            }
        }

        if !spent_heights.is_empty() {
            self.resolve_spent_status_block_hashes(&mut statuses, &spent_heights)?;
        }

        Ok(statuses)
    }

    fn resolve_spent_status_block_hashes(
        &self,
        statuses: &mut [TransparentOutpointSpendStatus],
        spent_heights: &[(usize, BlockHeight)],
    ) -> Result<(), RocksDbWalletError> {
        let mut unresolved = Vec::new();
        {
            let mut cache_guard = self.block_hash_cache.state.lock();
            for &(status_index, height) in spent_heights {
                if let Some(block_hash) = lookup_cached_block_hash(&mut cache_guard, height) {
                    if let TransparentOutpointSpendStatus::SpentBy { block, .. } =
                        &mut statuses[status_index]
                    {
                        block.hash = block_hash;
                    }
                } else {
                    unresolved.push((status_index, height));
                }
            }
        }
        if !unresolved.is_empty() {
            self.resolve_missing_block_hashes(&mut unresolved, |status_index, hash| {
                if let TransparentOutpointSpendStatus::SpentBy { block, .. } =
                    &mut statuses[status_index]
                {
                    block.hash = hash;
                }
            })?;
        }
        Ok(())
    }

    /// Returns one bounded page of current outputs for an address.
    ///
    /// Rows are ordered by creation height and outpoint. `after` is exclusive:
    /// pass the prior page's `next_page_after` unchanged to continue without
    /// repeating or skipping a row. The non-zero 16-bit page size bounds both
    /// work and returned memory to at most 65,535 outputs.
    pub fn address_unspent_outputs_page(
        &self,
        lock_hash: TransparentLockHash,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, RocksDbWalletError> {
        self.address_unspent_outputs_page_from_height(
            lock_hash,
            BlockHeight::new(0),
            after,
            page_size,
        )
    }

    /// Returns one bounded page of current outputs for an address at or above
    /// `start_height`.
    ///
    /// The page walks the address index first and then reads every primary
    /// row it names in one batched lookup, so a page costs one sequential
    /// index scan plus one multi-get rather than one point read per output.
    pub fn address_unspent_outputs_page_from_height(
        &self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, RocksDbWalletError> {
        if after.is_some_and(|key| key.lock_hash() != lock_hash) {
            return Err(RocksDbWalletError::ContinuationAddressMismatch {
                index: TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
            });
        }
        let (index_keys, more_rows) =
            self.address_unspent_index_page(lock_hash, start_height, after, page_size)?;
        let outputs = self.unspent_outputs_for_index_keys(lock_hash, &index_keys)?;
        Ok(WalletAddressUnspentOutputsPage {
            outputs,
            next_page_after: if more_rows {
                index_keys.last().copied()
            } else {
                None
            },
        })
    }

    /// Returns the first bounded page of current outputs at or above
    /// `start_height` for each address in `lock_hashes`, in request order.
    ///
    /// Walks each address's bounded prefix index first, then reads every
    /// collected primary output across the batch in one `RocksDB` multi-get.
    pub fn addresses_unspent_outputs_first_pages_from_height(
        &self,
        lock_hashes: &[TransparentLockHash],
        start_height: BlockHeight,
        page_size: NonZeroU16,
    ) -> Result<Vec<WalletAddressUnspentOutputsPage>, RocksDbWalletError> {
        if lock_hashes.is_empty() {
            return Ok(Vec::new());
        }
        let mut per_address = Vec::with_capacity(lock_hashes.len());
        let mut flat_entries = Vec::new();
        for &lock_hash in lock_hashes {
            let (index_keys, more_rows) =
                self.address_unspent_index_page(lock_hash, start_height, None, page_size)?;
            let next_page_after = if more_rows {
                index_keys.last().copied()
            } else {
                None
            };
            per_address.push((index_keys.len(), next_page_after));
            for index_key in index_keys {
                flat_entries.push((lock_hash, index_key));
            }
        }
        let mut flat_outputs = self
            .unspent_outputs_for_batched_index_keys(&flat_entries)?
            .into_iter();
        let mut pages = Vec::with_capacity(lock_hashes.len());
        for (output_count, next_page_after) in per_address {
            let mut outputs = Vec::with_capacity(output_count);
            for _ in 0..output_count {
                if let Some(output) = flat_outputs.next() {
                    outputs.push(output);
                }
            }
            pages.push(WalletAddressUnspentOutputsPage {
                outputs,
                next_page_after,
            });
        }
        Ok(pages)
    }

    /// Reads the primary output each `(lock_hash, index_key)` pair names in
    /// one batched `RocksDB` multi-get.
    #[allow(
        clippy::significant_drop_tightening,
        reason = "holds one shared block-hash read lock across the chunk batch to avoid relocking per output"
    )]
    fn unspent_outputs_for_batched_index_keys(
        &self,
        entries: &[(TransparentLockHash, WalletAddressUnspentOutputKey)],
    ) -> Result<Vec<WalletUnspentOutput>, RocksDbWalletError> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let family = column_family(&self.bounded_open, TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY)?;
        let outpoint_keys: Vec<WalletOutpointKey> = entries
            .iter()
            .map(|(_, key)| WalletOutpointKey::new(key.outpoint()))
            .collect();
        let rows = self.bounded_open.db.batched_multi_get_cf(
            &family,
            outpoint_keys.iter().map(WalletOutpointKey::as_bytes),
            false,
        );
        let mut outputs = Vec::with_capacity(entries.len());
        let mut unresolved = Vec::new();
        {
            let mut cache_guard = self.block_hash_cache.state.lock();
            for (((lock_hash, index_key), outpoint_key), row) in
                entries.iter().zip(&outpoint_keys).zip(rows)
            {
                let encoded = row
                    .map_err(|source| {
                        RocksDbWalletError::rocksdb("address unspent batch primary read", source)
                    })?
                    .ok_or(RocksDbWalletError::AdmissionChanged {
                        reason: "address unspent index references a missing primary output",
                    })?;
                let output = StoredWalletUnspentOutput::decode_value(*outpoint_key, &encoded)?;
                if output.lock_hash() != *lock_hash
                    || output.created_at.block_height != index_key.creation_height()
                {
                    return Err(RocksDbWalletError::AdmissionChanged {
                        reason: "address unspent index does not match its primary output",
                    });
                }
                let height = output.created_at.block_height;
                let block_hash =
                    lookup_cached_block_hash(&mut cache_guard, height).unwrap_or_else(|| {
                        unresolved.push((outputs.len(), height));
                        BlockHash::from_bytes([0_u8; 32])
                    });
                outputs.push(output.into_unspent(block_hash));
            }
        }
        if !unresolved.is_empty() {
            self.resolve_missing_block_hashes(&mut unresolved, |index, hash| {
                outputs[index].created_at.block.hash = hash;
            })?;
        }
        Ok(outputs)
    }

    /// Returns up to `page_size` address-index keys after `after`, and whether
    /// the address has more rows beyond them.
    fn address_unspent_index_page(
        &self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<(Vec<WalletAddressUnspentOutputKey>, bool), RocksDbWalletError> {
        let family = column_family(
            &self.bounded_open,
            TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
        )?;
        let address_prefix = lock_hash.as_bytes();
        let lower_bound = WalletAddressUnspentOutputKey::first_at_or_after(lock_hash, start_height);
        let start = after
            .as_ref()
            .map_or(lower_bound.as_bytes().as_slice(), |key| {
                key.as_bytes().as_slice()
            });
        // Every index key of the address sorts below its prefix followed by
        // more 0xFF bytes than a key carries after the prefix, so the scan
        // stops at the address boundary instead of stepping over the deleted
        // rows of the addresses after it.
        let mut read_options = address_prefix_read_options();
        read_options.set_iterate_upper_bound(
            [
                address_prefix.as_slice(),
                &[u8::MAX; ADDRESS_UNSPENT_KEY_BYTES],
            ]
            .concat(),
        );
        let mut index_keys = Vec::with_capacity(usize::from(page_size.get()));
        for row in self.bounded_open.db.iterator_cf_opt(
            &family,
            read_options,
            IteratorMode::From(start, Direction::Forward),
        ) {
            let (key_bytes, encoded_index) = row.map_err(|source| {
                RocksDbWalletError::rocksdb("address unspent page scan", source)
            })?;
            if !key_bytes.starts_with(&address_prefix) {
                break;
            }
            if after.is_some_and(|key| key_bytes.as_ref() <= key.as_bytes().as_slice()) {
                continue;
            }
            if index_keys.len() == usize::from(page_size.get()) {
                return Ok((index_keys, true));
            }
            let key = WalletAddressUnspentOutputKey::decode(&key_bytes)?;
            if !encoded_index.is_empty() {
                return Err(RocksDbWalletError::AdmissionChanged {
                    reason: "address unspent index values must be empty",
                });
            }
            index_keys.push(key);
        }
        Ok((index_keys, false))
    }

    /// Reads the primary output each address-index key names, in index order.
    #[allow(
        clippy::significant_drop_tightening,
        reason = "holds one shared block-hash read lock across the page batch to avoid relocking per output"
    )]
    fn unspent_outputs_for_index_keys(
        &self,
        lock_hash: TransparentLockHash,
        index_keys: &[WalletAddressUnspentOutputKey],
    ) -> Result<Vec<WalletUnspentOutput>, RocksDbWalletError> {
        if index_keys.is_empty() {
            return Ok(Vec::new());
        }
        let family = column_family(&self.bounded_open, TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY)?;
        let outpoint_keys: Vec<WalletOutpointKey> = index_keys
            .iter()
            .map(|key| WalletOutpointKey::new(key.outpoint()))
            .collect();
        let rows = self.bounded_open.db.batched_multi_get_cf(
            &family,
            outpoint_keys.iter().map(WalletOutpointKey::as_bytes),
            false,
        );
        let mut outputs = Vec::with_capacity(index_keys.len());
        let mut unresolved = Vec::new();
        {
            let mut cache_guard = self.block_hash_cache.state.lock();
            for ((index_key, outpoint_key), row) in index_keys.iter().zip(&outpoint_keys).zip(rows)
            {
                let encoded = row
                    .map_err(|source| {
                        RocksDbWalletError::rocksdb("address unspent primary read", source)
                    })?
                    .ok_or(RocksDbWalletError::AdmissionChanged {
                        reason: "address unspent index references a missing primary output",
                    })?;
                let output = StoredWalletUnspentOutput::decode_value(*outpoint_key, &encoded)?;
                if output.lock_hash() != lock_hash
                    || output.created_at.block_height != index_key.creation_height()
                {
                    return Err(RocksDbWalletError::AdmissionChanged {
                        reason: "address unspent index does not match its primary output",
                    });
                }
                let height = output.created_at.block_height;
                let block_hash =
                    lookup_cached_block_hash(&mut cache_guard, height).unwrap_or_else(|| {
                        unresolved.push((outputs.len(), height));
                        BlockHash::from_bytes([0_u8; 32])
                    });
                outputs.push(output.into_unspent(block_hash));
            }
        }
        if !unresolved.is_empty() {
            self.resolve_missing_block_hashes(&mut unresolved, |index, hash| {
                outputs[index].created_at.block.hash = hash;
            })?;
        }
        Ok(outputs)
    }

    /// Returns one bounded page of transaction history for an address.
    ///
    /// Rows are ordered by block height and block-local transaction index.
    /// `after` is exclusive: pass the prior page's `next_page_after` unchanged
    /// to continue without repeating or skipping a row. The non-zero 16-bit
    /// page size bounds both work and returned memory to at most 65,535 rows.
    pub fn address_transaction_history_page(
        &self,
        lock_hash: TransparentLockHash,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, RocksDbWalletError> {
        self.address_transaction_history_range_page(
            lock_hash,
            BlockHeightRange::inclusive(BlockHeight::new(0), BlockHeight::new(u32::MAX)),
            after,
            page_size,
        )
    }

    /// Returns one bounded page of address-touching transactions within an
    /// inclusive height range.
    #[allow(
        clippy::significant_drop_tightening,
        reason = "holds one shared block-hash read lock across the page scan to avoid relocking per transaction"
    )]
    pub fn address_transaction_history_range_page(
        &self,
        lock_hash: TransparentLockHash,
        height_range: BlockHeightRange,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, RocksDbWalletError> {
        if after.is_some_and(|key| key.lock_hash() != lock_hash) {
            return Err(RocksDbWalletError::ContinuationAddressMismatch {
                index: TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY,
            });
        }
        let family = column_family(
            &self.bounded_open,
            TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY,
        )?;
        let address_prefix = lock_hash.as_bytes();
        let lower_bound =
            WalletAddressTransactionKey::first_at_or_after(lock_hash, height_range.start);
        let upper_bound = WalletAddressTransactionKey::new(lock_hash, height_range.end, u32::MAX);
        let start = after
            .as_ref()
            .map_or(lower_bound.as_bytes().as_slice(), |key| {
                key.as_bytes().as_slice()
            });
        let mut transactions = Vec::with_capacity(usize::from(page_size.get()));
        let mut unresolved = Vec::new();
        let mut last_key = None;
        let mut has_more = false;
        for row in self.bounded_open.db.iterator_cf_opt(
            &family,
            address_prefix_read_options(),
            IteratorMode::From(start, Direction::Forward),
        ) {
            let (key_bytes, encoded_transaction) = row.map_err(|source| {
                RocksDbWalletError::rocksdb("address transaction history page scan", source)
            })?;
            if !key_bytes.starts_with(&address_prefix)
                || key_bytes.as_ref() > upper_bound.as_bytes().as_slice()
            {
                break;
            }
            if after.is_some_and(|key| key_bytes.as_ref() <= key.as_bytes().as_slice()) {
                continue;
            }
            if transactions.len() == usize::from(page_size.get()) {
                has_more = true;
                break;
            }
            let key = WalletAddressTransactionKey::decode(&key_bytes)?;
            let transaction_id =
                WalletAddressTransaction::decode_stored_value(key, &encoded_transaction)?;
            transactions.push(WalletAddressTransaction::new(
                key,
                transaction_id,
                BlockHash::from_bytes([0_u8; 32]),
            ));
            last_key = Some(key);
        }
        if !transactions.is_empty() {
            let mut cache_guard = self.block_hash_cache.state.lock();
            for (index, tx) in transactions.iter_mut().enumerate() {
                let height = tx.key.block_height();
                if let Some(block_hash) = lookup_cached_block_hash(&mut cache_guard, height) {
                    tx.block_hash = block_hash;
                } else {
                    unresolved.push((index, height));
                }
            }
        }
        if !unresolved.is_empty() {
            self.resolve_missing_block_hashes(&mut unresolved, |index, hash| {
                transactions[index].block_hash = hash;
            })?;
        }
        Ok(WalletAddressTransactionHistoryPage {
            transactions,
            next_page_after: if has_more { last_key } else { None },
        })
    }

    /// Returns one exact retained reorg-undo record by block height.
    pub fn find_reorg_undo(
        &self,
        block_height: BlockHeight,
    ) -> Result<Option<WalletReorgUndo>, RocksDbWalletError> {
        let key = block_height.value().to_be_bytes();
        self.read_optional(REORG_UNDO_COLUMN_FAMILY, &key, |encoded| {
            WalletReorgUndo::decode(&key, encoded)
        })
    }

    /// Returns the DB-wide `RocksDB` statistics ticker count since this
    /// handle opened, or zero when the resource budget turned statistics off.
    #[must_use]
    pub fn rocksdb_ticker_count(&self, ticker: rust_rocksdb::statistics::Ticker) -> u64 {
        self.bounded_open.statistics.get_ticker_count(ticker)
    }

    /// Returns one address's current balance, with an absent row represented as zero.
    pub fn address_balance(
        &self,
        lock_hash: TransparentLockHash,
    ) -> Result<u64, RocksDbWalletError> {
        let key = lock_hash.as_bytes();
        Ok(self
            .read_optional(TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY, &key, |encoded| {
                WalletAddressBalance::decode(&key, encoded)
            })?
            .map_or(0, |balance| balance.balance_zat))
    }

    /// Returns current balances for `lock_hashes` in input order using one
    /// batched `RocksDB` `MultiGet` lookup, with absent rows represented as zero.
    pub fn address_balances(
        &self,
        lock_hashes: &[TransparentLockHash],
    ) -> Result<Vec<u64>, RocksDbWalletError> {
        if lock_hashes.is_empty() {
            return Ok(Vec::new());
        }
        let family = column_family(
            &self.bounded_open,
            TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY,
        )?;
        let keys: Vec<[u8; 32]> = lock_hashes
            .iter()
            .copied()
            .map(TransparentLockHash::as_bytes)
            .collect();
        let rows = self.bounded_open.db.batched_multi_get_cf(
            &family,
            keys.iter().map(<[u8; 32]>::as_slice),
            false,
        );
        let mut balances = Vec::with_capacity(lock_hashes.len());
        for (key, row) in keys.iter().zip(rows) {
            let encoded = row.map_err(|source| {
                RocksDbWalletError::rocksdb("batched address balance read", source)
            })?;
            let balance_zat = match encoded {
                Some(bytes) => WalletAddressBalance::decode(key, &bytes)?.balance_zat,
                None => 0,
            };
            balances.push(balance_zat);
        }
        Ok(balances)
    }

    /// Returns the complete current UTXO aggregate committed by READY.
    #[must_use]
    pub const fn utxo_summary(&self) -> &WalletUtxoSetSummary {
        &self.ready_evidence.utxo_summary
    }

    /// Returns the bounded store I/O mode selected at open.
    #[must_use]
    pub const fn io_mode(&self) -> RocksDbIoMode {
        self.io_mode
    }

    fn read_optional<Row>(
        &self,
        family_name: &'static str,
        key: &[u8],
        decode: impl FnOnce(
            &[u8],
        )
            -> Result<Row, zinder_wallet_projection::WalletProjectionContractError>,
    ) -> Result<Option<Row>, RocksDbWalletError> {
        let family = column_family(&self.bounded_open, family_name)?;
        self.bounded_open
            .db
            .get_cf(&family, key)
            .map_err(|source| RocksDbWalletError::rocksdb("query read", source))?
            .map(|encoded| decode(&encoded).map_err(RocksDbWalletError::from))
            .transpose()
    }

    fn require_block_hash(&self, height: BlockHeight) -> Result<BlockHash, RocksDbWalletError> {
        let chunk_id = BlockHashChunk::chunk_id(height);
        let cached = self
            .block_hash_cache
            .state
            .lock()
            .get(&chunk_id)
            .and_then(|chunk| chunk.get(height));
        if let Some(hash) = cached {
            return Ok(hash);
        }
        let chunk = self.load_block_hash_chunk(chunk_id)?;
        let hash = chunk
            .get(height)
            .ok_or(RocksDbWalletError::AdmissionChanged {
                reason: "wallet block hash is absent for indexed height",
            })?;
        self.block_hash_cache.insert_chunk(chunk_id, chunk);
        Ok(hash)
    }

    fn load_block_hash_chunk(
        &self,
        chunk_id: u32,
    ) -> Result<Box<BlockHashChunk>, RocksDbWalletError> {
        let start_height = chunk_id << BLOCK_HASH_CACHE_CHUNK_SHIFT;
        let end_height = start_height.saturating_add((1_u32 << BLOCK_HASH_CACHE_CHUNK_SHIFT) - 1);
        let family = column_family(&self.bounded_open, BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?;
        let start_key = start_height.to_be_bytes();
        let mut read_options = ReadOptions::default();
        if let Some(upper_height) = end_height.checked_add(1) {
            read_options.set_iterate_upper_bound(upper_height.to_be_bytes());
        }
        let mut chunk = Box::new(BlockHashChunk::empty());
        for row in self.bounded_open.db.iterator_cf_opt(
            &family,
            read_options,
            IteratorMode::From(&start_key, Direction::Forward),
        ) {
            let (key_bytes, value_bytes) =
                row.map_err(|source| RocksDbWalletError::rocksdb("block hash chunk scan", source))?;
            let decoded = WalletBlockHash::decode(&key_bytes, &value_bytes)?;
            if decoded.block.height.value() > end_height {
                break;
            }
            chunk.insert(decoded.block.height, decoded.block.hash);
        }
        Ok(chunk)
    }

    fn resolve_missing_block_hashes(
        &self,
        missing: &mut [(usize, BlockHeight)],
        mut assign: impl FnMut(usize, BlockHash),
    ) -> Result<(), RocksDbWalletError> {
        missing.sort_unstable_by_key(|&(_, height)| height);
        let mut cursor = 0_usize;
        while cursor < missing.len() {
            let chunk_id = BlockHashChunk::chunk_id(missing[cursor].1);
            let mut end = cursor + 1;
            while end < missing.len() && BlockHashChunk::chunk_id(missing[end].1) == chunk_id {
                end += 1;
            }
            if !self.resolve_group_from_cache(chunk_id, &missing[cursor..end], &mut assign)? {
                let chunk = self.load_block_hash_chunk(chunk_id)?;
                for &(index, height) in &missing[cursor..end] {
                    let hash = chunk
                        .get(height)
                        .ok_or(RocksDbWalletError::AdmissionChanged {
                            reason: "wallet block hash is absent for indexed height",
                        })?;
                    assign(index, hash);
                }
                self.block_hash_cache.insert_chunk(chunk_id, chunk);
            }
            cursor = end;
        }
        Ok(())
    }

    #[allow(
        clippy::significant_drop_tightening,
        reason = "holds one short mutex lock across all heights in the cached chunk group"
    )]
    fn resolve_group_from_cache(
        &self,
        chunk_id: u32,
        group: &[(usize, BlockHeight)],
        assign: &mut impl FnMut(usize, BlockHash),
    ) -> Result<bool, RocksDbWalletError> {
        let mut guard = self.block_hash_cache.state.lock();
        let Some(chunk) = guard.get(&chunk_id) else {
            return Ok(false);
        };
        for &(index, height) in group {
            let hash = chunk
                .get(height)
                .ok_or(RocksDbWalletError::AdmissionChanged {
                    reason: "wallet block hash is absent for indexed height",
                })?;
            assign(index, hash);
        }
        Ok(true)
    }
}

impl RocksDbWalletFollowingStore {
    /// Cold-admits a restored READY wallet checkpoint without granting serving
    /// or mutation authority.
    ///
    /// This recovery-only boundary opens the checkpoint under the caller's
    /// bounded `RocksDB` budget, reads its physical database identity, and
    /// performs the complete semantic row scan against its persisted READY
    /// evidence. Callers must still compare the returned evidence with their
    /// admitted recovery manifest before any restore, following, or promotion
    /// transition.
    pub fn cold_admit_recovery_checkpoint(
        target: impl AsRef<Path>,
        expected_network: Network,
        config: WalletRecoveryAdmissionConfig<'_>,
    ) -> Result<WalletOwnerCheckpointEvidence, RocksDbWalletError> {
        validate_resource_budget(config.resource_budget)?;
        let target = target.as_ref();
        let schema = schema_open::admit(target, expected_network, AdmissionRole::Reader)?
            .store()
            .schema();
        require_exact_column_families(target, schema)?;
        let opened = open_bounded_rocksdb(
            RocksDbOpenRole::ReadOnlyProbe { path: target },
            config.resource_budget,
            wallet_column_family_descriptors_at(schema),
        )
        .map_err(|source| RocksDbWalletError::rocksdb("recovery read-only open", source))?;
        let expected_control = decode_only_control(&opened)?;
        if expected_control.network != expected_network {
            return Err(RocksDbWalletError::NetworkMismatch {
                expected: expected_network,
                observed: expected_control.network,
            });
        }
        let WalletProjectionBuildState::Ready(ready_evidence) = &expected_control.build_state
        else {
            return Err(RocksDbWalletError::StoreNotReady {
                path: target.to_path_buf(),
            });
        };
        let database_identity =
            opened
                .db
                .get_db_identity()
                .map_err(|source| RocksDbWalletError::CheckpointFailed {
                    path: target.to_path_buf(),
                    source,
                })?;
        validate_ready_rows_by_semantic_rederivation(
            &opened,
            expected_network,
            ready_evidence,
            config,
        )?;
        let observed_control = decode_only_control(&opened)?;
        let observed_identity =
            opened
                .db
                .get_db_identity()
                .map_err(|source| RocksDbWalletError::CheckpointFailed {
                    path: target.to_path_buf(),
                    source,
                })?;
        if observed_control != expected_control || observed_identity != database_identity {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet checkpoint changed during recovery cold admission",
            });
        }
        Ok(WalletOwnerCheckpointEvidence {
            database_identity,
            store_identity: WALLET_PROJECTION_STORE_IDENTITY,
            schema_version: schema.get(),
            network: expected_network,
            ready_evidence: ready_evidence.clone(),
        })
    }

    /// Creates and cold-admits one physical checkpoint from this wallet owner.
    ///
    /// `target` must not exist. The returned identity and READY evidence are
    /// read through exact cold admission of the completed checkpoint, never
    /// copied from this live handle. This operation exists only on the
    /// non-serving following owner; serving stores and secondaries expose no
    /// checkpoint operation.
    pub fn create_owner_checkpoint(
        &mut self,
        target: impl AsRef<Path>,
        admission_resource_budget: RocksDbResourceBudget,
    ) -> Result<WalletOwnerCheckpointEvidence, RocksDbWalletError> {
        let target = target.as_ref();
        let admission = self.create_owner_checkpoint_physical(target)?;
        Self::cold_admit_owner_checkpoint(target, &admission, admission_resource_budget)
    }

    /// Creates the physical checkpoint while this following owner holds its
    /// primary handle, then returns immutable cold-admission context.
    ///
    /// The context captures the source database identity before `RocksDB` starts
    /// checkpoint creation. Callers that separate physical capture from cold
    /// validation must retain this context and invoke
    /// [`Self::cold_admit_owner_checkpoint`] for the same target.
    pub fn create_owner_checkpoint_physical(
        &mut self,
        target: impl AsRef<Path>,
    ) -> Result<WalletOwnerCheckpointAdmission, RocksDbWalletError> {
        let target = target.as_ref();
        require_absent_checkpoint_target(target)?;
        let database_identity = self
            .store
            .bounded_open
            .db
            .get_db_identity()
            .map_err(|source| RocksDbWalletError::CheckpointFailed {
                path: target.to_path_buf(),
                source,
            })?;
        let checkpoint = Checkpoint::new(&self.store.bounded_open.db).map_err(|source| {
            RocksDbWalletError::CheckpointFailed {
                path: target.to_path_buf(),
                source,
            }
        })?;
        checkpoint.create_checkpoint(target).map_err(|source| {
            RocksDbWalletError::CheckpointFailed {
                path: target.to_path_buf(),
                source,
            }
        })?;
        // Last, so an interrupted checkpoint is never admitted.
        schema_open::record_header(
            target,
            self.store.admitted_schema.store(),
            Rebuild::Finished,
        )?;
        Ok(WalletOwnerCheckpointAdmission {
            network: self.network(),
            database_identity,
        })
    }

    /// Cold-admits one physical wallet checkpoint against immutable owner
    /// context without reopening or retaining the source primary.
    ///
    /// The target's `RocksDB` database identity must exactly match the identity
    /// captured before physical checkpoint creation. A replacement with equal
    /// wallet READY evidence is therefore refused instead of being admitted.
    pub fn cold_admit_owner_checkpoint(
        target: impl AsRef<Path>,
        admission: &WalletOwnerCheckpointAdmission,
        admission_resource_budget: RocksDbResourceBudget,
    ) -> Result<WalletOwnerCheckpointEvidence, RocksDbWalletError> {
        validate_resource_budget(admission_resource_budget)?;
        let target = target.as_ref();
        let cold_checkpoint = RocksDbWalletStore::open_ready_for_following(
            target,
            admission.network,
            admission_resource_budget,
        )?;
        let cold_database_identity = cold_checkpoint
            .store
            .bounded_open
            .db
            .get_db_identity()
            .map_err(|source| RocksDbWalletError::CheckpointFailed {
                path: target.to_path_buf(),
                source,
            })?;
        if cold_database_identity != admission.database_identity {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "checkpoint database identity differs from the physical owner checkpoint",
            });
        }
        Ok(WalletOwnerCheckpointEvidence {
            database_identity: cold_database_identity,
            store_identity: WALLET_PROJECTION_STORE_IDENTITY,
            schema_version: cold_checkpoint.store.admitted_schema.store().schema().get(),
            network: cold_checkpoint.network(),
            ready_evidence: cold_checkpoint.ready_evidence().clone(),
        })
    }

    /// Returns the persisted READY evidence that must be converged before serving.
    #[must_use]
    pub const fn ready_evidence(&self) -> &WalletProjectionReadyEvidence {
        self.store.ready_evidence()
    }

    /// Returns the physical `RocksDB` database identity of this wallet store.
    pub fn database_identity(&self) -> Result<Vec<u8>, RocksDbWalletError> {
        self.store
            .bounded_open
            .db
            .get_db_identity()
            .map_err(|source| RocksDbWalletError::rocksdb("read database identity", source))
    }

    /// Returns the size of the last transition this handle published, or
    /// `None` before its first.
    #[must_use]
    pub const fn last_transition_footprint(&self) -> Option<WalletTransitionFootprint> {
        self.store.last_transition_footprint()
    }

    /// Waits until the transitions this handle published are on the disk.
    ///
    /// See [`RocksDbWalletStore::sync_published_transitions`].
    pub fn sync_published_transitions(&mut self) -> Result<(), RocksDbWalletError> {
        self.store.sync_published_transitions()
    }

    /// Returns the immutable network admitted from the persisted wallet control.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.store.network()
    }

    /// Returns the maximum rollback depth the retained undo rows support.
    #[must_use]
    pub const fn supported_reorg_depth(&self) -> u32 {
        self.store.control.supported_reorg_depth
    }

    /// Publishes throttled resource gauges for the wallet writer.
    pub fn record_resource_gauges(&self) {
        self.store.bounded_open.record_resource_gauges(
            zinder_store::StoreRole::WalletPrimary,
            &WALLET_DATA_COLUMN_FAMILIES.map(|(name, _)| name),
        );
    }

    /// Returns the DB-wide `RocksDB` statistics ticker count since this
    /// handle opened, or zero when the resource budget turned statistics off.
    #[must_use]
    pub fn rocksdb_ticker_count(&self, ticker: rust_rocksdb::statistics::Ticker) -> u64 {
        self.store.bounded_open.statistics.get_ticker_count(ticker)
    }

    /// Durably raises the supported rollback depth to the canonical store's
    /// effective reorg window.
    ///
    /// Undo rows always cover exactly the canonical unsettled suffix. A
    /// canonical raise holds the settled tip, so retained rows grow with new
    /// blocks and no row is backfilled. A smaller depth is refused because
    /// pruned rows cannot be recovered without a rebuild; an equal depth is a
    /// no-op.
    pub fn raise_supported_reorg_depth(
        &mut self,
        supported_reorg_depth: u32,
    ) -> Result<(), RocksDbWalletError> {
        let current = self.store.control.supported_reorg_depth;
        if supported_reorg_depth == current {
            return Ok(());
        }
        if supported_reorg_depth < current {
            return Err(RocksDbWalletError::WalletProjectionRebuildRequired {
                reason: "configured reorg window is below the wallet's supported reorg depth; a depth is never lowered in place",
            });
        }
        let mut next_control = self.store.control.clone();
        next_control.supported_reorg_depth = supported_reorg_depth;
        write_control_sync(&self.store.bounded_open, &next_control)?;
        if decode_only_control(&self.store.bounded_open)? != next_control {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet supported reorg depth readback differs from the raised control",
            });
        }
        self.store.control = next_control;
        Ok(())
    }

    /// Returns one retained undo record so a follower can verify its common ancestor.
    ///
    /// This narrow inspection surface exposes no query reads or arbitrary row
    /// access; it is only sufficient for a follower to choose the explicit
    /// durable rollback suffix required by atomic reconciliation.
    pub fn find_reorg_undo(
        &self,
        block_height: BlockHeight,
    ) -> Result<Option<WalletReorgUndo>, RocksDbWalletError> {
        self.store.find_reorg_undo(block_height)
    }

    /// Applies one exact canonical event while this handle remains non-serving.
    #[allow(
        clippy::too_many_arguments,
        reason = "the following API keeps its authenticated source, fence, settlement, budget, and replay input explicit"
    )]
    pub fn apply_canonical_event_range<I>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        event: CanonicalRetainedEvent,
        resulting_fence: CanonicalEventFence,
        resulting_settled_tip: BlockId,
        max_logical_bytes: NonZeroU64,
        replay_rows: I,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
    {
        self.store.apply_canonical_event_range(
            expected_source,
            event,
            resulting_fence,
            resulting_settled_tip,
            max_logical_bytes,
            replay_rows,
        )
    }

    /// Applies one canonical event and abandons it before its atomic write on cancellation.
    #[allow(
        clippy::too_many_arguments,
        reason = "the following API keeps its authenticated source, fence, settlement, budget, replay, and cancellation inputs explicit"
    )]
    pub fn apply_canonical_event_range_cancellable<I, Cancel>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        event: CanonicalRetainedEvent,
        resulting_fence: CanonicalEventFence,
        resulting_settled_tip: BlockId,
        max_logical_bytes: NonZeroU64,
        replay_rows: I,
        cancelled_before_write: Cancel,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
        Cancel: FnOnce() -> bool,
    {
        self.store.apply_canonical_event_range_cancellable(
            expected_source,
            event,
            resulting_fence,
            resulting_settled_tip,
            max_logical_bytes,
            replay_rows,
            cancelled_before_write,
        )
    }

    /// Reconciles this non-serving wallet directly to a current canonical fence.
    ///
    /// See [`RocksDbWalletStore::reconcile_canonical_event_sequence`] for the
    /// retained-history, verified-ancestor, bounded-current-replay, and atomic
    /// publication contract.
    #[allow(
        clippy::too_many_arguments,
        reason = "the following API keeps retained history, authenticated target, settlement, rollback, and replay inputs explicit"
    )]
    pub fn reconcile_canonical_event_sequence<I>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        retained_events: &[CanonicalRetainedEvent],
        target_fence: CanonicalEventFence,
        target_settled_tip: BlockId,
        rollback_range: Option<BlockHeightRange>,
        replay_range: BlockHeightRange,
        max_logical_bytes: NonZeroU64,
        replay_rows: I,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
    {
        self.store.reconcile_canonical_event_sequence(
            expected_source,
            retained_events,
            target_fence,
            target_settled_tip,
            rollback_range,
            replay_range,
            max_logical_bytes,
            replay_rows,
        )
    }

    /// Reconciles this non-serving wallet and abandons before the atomic write on cancellation.
    #[allow(
        clippy::too_many_arguments,
        reason = "the following API keeps retained history, authenticated target, settlement, rollback, replay, and cancellation inputs explicit"
    )]
    pub fn reconcile_canonical_event_sequence_cancellable<I, Cancel>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        retained_events: &[CanonicalRetainedEvent],
        target_fence: CanonicalEventFence,
        target_settled_tip: BlockId,
        rollback_range: Option<BlockHeightRange>,
        replay_range: BlockHeightRange,
        max_logical_bytes: NonZeroU64,
        replay_rows: I,
        cancelled_before_write: Cancel,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
        Cancel: FnOnce() -> bool,
    {
        self.store.reconcile_canonical_event_sequence_cancellable(
            expected_source,
            retained_events,
            target_fence,
            target_settled_tip,
            rollback_range,
            replay_range,
            max_logical_bytes,
            replay_rows,
            cancelled_before_write,
        )
    }

    /// Converts this following-only handle into a query-serving READY store.
    ///
    /// The caller supplies the canonical source identity it has independently
    /// converged to. A mismatch fails closed and leaves no serving handle.
    pub fn into_ready_store(
        self,
        expected_source: WalletCanonicalSourceIdentity,
    ) -> Result<RocksDbWalletStore, RocksDbWalletError> {
        let observed_source =
            WalletCanonicalSourceIdentity::from_ready_evidence(self.store.ready_evidence());
        if observed_source != expected_source {
            return Err(RocksDbWalletError::CanonicalSourceMismatch {
                expected: Box::new(expected_source),
                observed: Box::new(observed_source),
            });
        }
        Ok(self.store)
    }
}

fn require_absent_checkpoint_target(path: &Path) -> Result<(), RocksDbWalletError> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(RocksDbWalletError::CheckpointTargetExists {
            path: path.to_path_buf(),
        }),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(RocksDbWalletError::PathUnavailable {
            path: path.to_path_buf(),
            source,
        }),
    }
}

/// Describes the data families of a wallet store at this binary's schema.
#[cfg(test)]
pub(crate) fn wallet_column_family_descriptors(
    block_cache: &Cache,
    resource_budget: RocksDbResourceBudget,
) -> Vec<ColumnFamilyDescriptor> {
    wallet_column_family_descriptors_at(RocksDbWalletStore::schema_support().schema())(
        block_cache,
        resource_budget,
    )
}

/// Describes the data families of a wallet store at `schema`, which is what
/// an open of that store passes to `RocksDB`.
pub(crate) fn wallet_column_family_descriptors_at(
    schema: SchemaVersion,
) -> impl Fn(&Cache, RocksDbResourceBudget) -> Vec<ColumnFamilyDescriptor> {
    move |block_cache, resource_budget| {
        let options = WalletColumnFamilyOptions::new(block_cache, resource_budget);
        crate::schema_upgrade::data_families_at(schema)
            .into_iter()
            .map(|name| ColumnFamilyDescriptor::new(name, options.for_family_name(name).clone()))
            .collect()
    }
}

const ADDRESS_RANGE_BLOCK_SIZE_BYTES: usize = 16 * 1024;
const OUTPOINT_POINT_LOOKUP_BLOCK_SIZE_BYTES: usize = 8 * 1024;
const COMPACT_UNFILTERED_BLOCK_SIZE_BYTES: usize = 4 * 1024;
const ZSTD_COMPRESSION_WINDOW_BITS: i32 = -14;
const ZSTD_COMPRESSION_LEVEL: i32 = 3;

/// `RocksDB` options for every wallet data family, all charged to one block cache.
///
/// Every open path and the bulk-build SST writer take a family's options from
/// here, so files written by a rebuild and by following carry matching block,
/// filter, and compression tuning.
pub(crate) struct WalletColumnFamilyOptions {
    address_range: Options,
    address_range_bulk_sst: Options,
    outpoint_point_lookup: Options,
    outpoint_point_lookup_bulk_sst: Options,
    compact_unfiltered: Options,
    compact_unfiltered_bulk_sst: Options,
    block_hash_lookup: Options,
}

impl WalletColumnFamilyOptions {
    pub(crate) fn new(block_cache: &Cache, resource_budget: RocksDbResourceBudget) -> Self {
        let (mut address_range, mut address_range_bulk_sst) = wallet_compressed_options(
            &point_lookup_table_options(block_cache, ADDRESS_RANGE_BLOCK_SIZE_BYTES),
            resource_budget,
        );
        for options in [&mut address_range, &mut address_range_bulk_sst] {
            set_address_prefix_extractor(options);
        }
        let (outpoint_point_lookup, outpoint_point_lookup_bulk_sst) = wallet_compressed_options(
            &point_lookup_table_options(block_cache, OUTPOINT_POINT_LOOKUP_BLOCK_SIZE_BYTES),
            resource_budget,
        );
        let (compact_unfiltered, compact_unfiltered_bulk_sst) = wallet_compressed_options(
            &unfiltered_table_options(block_cache, COMPACT_UNFILTERED_BLOCK_SIZE_BYTES),
            resource_budget,
        );
        let block_hash_lookup = wallet_uncompressed_options(
            &unfiltered_table_options(block_cache, COMPACT_UNFILTERED_BLOCK_SIZE_BYTES),
            resource_budget,
        );
        Self {
            address_range,
            address_range_bulk_sst,
            outpoint_point_lookup,
            outpoint_point_lookup_bulk_sst,
            compact_unfiltered,
            compact_unfiltered_bulk_sst,
            block_hash_lookup,
        }
    }

    /// Returns the live column-family options for `family`.
    pub(crate) const fn for_family(&self, family: WalletProjectionRowFamily) -> &Options {
        match family {
            WalletProjectionRowFamily::TransparentUnspentOutput
            | WalletProjectionRowFamily::TransparentSpentOutput => &self.outpoint_point_lookup,
            WalletProjectionRowFamily::TransparentUnspentOutputByAddress
            | WalletProjectionRowFamily::TransparentAddressTransaction => &self.address_range,
            WalletProjectionRowFamily::TransparentAddressBalance
            | WalletProjectionRowFamily::ReorgUndo => &self.compact_unfiltered,
            WalletProjectionRowFamily::BlockHashByHeight => &self.block_hash_lookup,
        }
    }

    /// Returns the live column-family options for the family named `name`.
    ///
    /// A family that a schema step added holds no projection row family, and
    /// opens with the compact options.
    pub(crate) fn for_family_name(&self, name: &str) -> &Options {
        WALLET_DATA_COLUMN_FAMILIES
            .into_iter()
            .find(|(family_name, _)| *family_name == name)
            .map_or(&self.compact_unfiltered, |(_, family)| {
                self.for_family(family)
            })
    }

    /// Returns the bulk-build `SstFileWriter` options for `family`, writing
    /// Zstd level-3 data blocks directly on ingestion for compressible families.
    pub(crate) const fn for_bulk_sst(&self, family: WalletProjectionRowFamily) -> &Options {
        match family {
            WalletProjectionRowFamily::TransparentUnspentOutput
            | WalletProjectionRowFamily::TransparentSpentOutput => {
                &self.outpoint_point_lookup_bulk_sst
            }
            WalletProjectionRowFamily::TransparentUnspentOutputByAddress
            | WalletProjectionRowFamily::TransparentAddressTransaction => {
                &self.address_range_bulk_sst
            }
            WalletProjectionRowFamily::TransparentAddressBalance
            | WalletProjectionRowFamily::ReorgUndo => &self.compact_unfiltered_bulk_sst,
            WalletProjectionRowFamily::BlockHashByHeight => &self.block_hash_lookup,
        }
    }
}

fn point_lookup_table_options(block_cache: &Cache, block_size: usize) -> BlockBasedOptions {
    let mut table = build_block_based_table_factory(block_cache);
    table.set_block_size(block_size);
    table.set_hybrid_ribbon_filter(
        POINT_LOOKUP_FILTER_BITS_PER_KEY,
        POINT_LOOKUP_FILTER_BLOOM_BEFORE_LEVEL,
    );
    // Partitioned filters require the two-level index. Together they cache
    // filter and index data in small partitions instead of one block per file,
    // and pinning only the top-level directory keeps deep point lookups fast.
    table.set_index_type(BlockBasedIndexType::TwoLevelIndexSearch);
    table.set_partition_filters(true);
    table.set_pin_top_level_index_and_filter(true);
    table
}

fn unfiltered_table_options(block_cache: &Cache, block_size: usize) -> BlockBasedOptions {
    let mut table = build_block_based_table_factory(block_cache);
    table.set_block_size(block_size);
    table
}

fn wallet_compressed_options(
    table_options: &BlockBasedOptions,
    resource_budget: RocksDbResourceBudget,
) -> (Options, Options) {
    let mut live = wallet_base_options(table_options, resource_budget);
    live.set_compression_type(DBCompressionType::Lz4);
    live.set_bottommost_compression_type(DBCompressionType::Zstd);
    live.set_bottommost_compression_options(
        ZSTD_COMPRESSION_WINDOW_BITS,
        ZSTD_COMPRESSION_LEVEL,
        0,
        0,
        true,
    );
    let mut bulk = live.clone();
    bulk.set_compression_type(DBCompressionType::Zstd);
    bulk.set_compression_options(ZSTD_COMPRESSION_WINDOW_BITS, ZSTD_COMPRESSION_LEVEL, 0, 0);
    (live, bulk)
}

/// Bytes of the lock hash every key of the two address-index families
/// starts with.
const ADDRESS_INDEX_PREFIX_BYTES: usize = 32;

/// Makes an address-index family's filters record each key's lock hash.
///
/// The filters keep the 32-byte lock hash prefix of every key beside the whole
/// key, so a seek for an address that a file does not hold skips that file
/// without reading a data block.
///
/// `RocksDB` stores the extractor in each file's properties and uses a prefix
/// filter only in files built with the same extractor, so files written
/// before the setting was turned on keep answering as they did. Whole-key
/// filtering stays on, so point reads are unchanged.
fn set_address_prefix_extractor(options: &mut Options) {
    options.set_prefix_extractor(rust_rocksdb::SliceTransform::create_fixed_prefix(
        ADDRESS_INDEX_PREFIX_BYTES,
    ));
}

/// Read options for a scan that stays inside one address's key prefix: it
/// may use the family's prefix filters, when they exist, to skip files.
pub(crate) fn address_prefix_read_options() -> ReadOptions {
    let mut options = ReadOptions::default();
    options.set_prefix_same_as_start(true);
    options
}

fn wallet_uncompressed_options(
    table_options: &BlockBasedOptions,
    resource_budget: RocksDbResourceBudget,
) -> Options {
    let mut options = wallet_base_options(table_options, resource_budget);
    options.set_compression_type(DBCompressionType::None);
    options
}

fn wallet_base_options(
    table_options: &BlockBasedOptions,
    resource_budget: RocksDbResourceBudget,
) -> Options {
    let mut options = Options::default();
    options.set_block_based_table_factory(table_options);
    options.set_write_buffer_size(
        usize::try_from(resource_budget.write_buffer_bytes).unwrap_or(usize::MAX),
    );
    options.set_max_write_buffer_number(resource_budget.max_write_buffer_count);
    keep_blocks_of_dropped_table_files(&mut options);
    options
}

pub(crate) fn validate_resource_budget(
    resource_budget: RocksDbResourceBudget,
) -> Result<(), RocksDbWalletError> {
    resource_budget
        .validate()
        .map_err(|reason| RocksDbWalletError::InvalidResourceBudget { reason })
}

/// Removes the store directory `path`, and its header file after every other
/// entry.
fn remove_store_directory(path: &Path) -> std::io::Result<()> {
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_name() == STORE_HEADER_FILE_NAME {
            continue;
        }
        if entry.file_type()?.is_dir() {
            fs::remove_dir_all(entry.path())?;
        } else {
            fs::remove_file(entry.path())?;
        }
    }
    fs::File::open(path)?.sync_all()?;
    fs::remove_dir_all(path)
}

fn create_fresh_directory(path: &Path) -> Result<(), RocksDbWalletError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        zinder_store::store_directory::create_directory_all_durably(parent).map_err(|error| {
            RocksDbWalletError::PathUnavailable {
                path: error.path,
                source: error.source,
            }
        })?;
    }
    match fs::create_dir(path) {
        Ok(()) => Ok(()),
        Err(source) if source.kind() == std::io::ErrorKind::AlreadyExists => {
            Err(RocksDbWalletError::PathNotFresh {
                path: path.to_path_buf(),
            })
        }
        Err(source) => Err(RocksDbWalletError::PathUnavailable {
            path: path.to_path_buf(),
            source,
        }),
    }
}

/// The column families a wallet store at `schema` holds: the default one,
/// the baseline data families, and the family of every schema step up to
/// `schema`.
pub(crate) fn required_column_family_names(schema: SchemaVersion) -> Vec<String> {
    std::iter::once(DEFAULT_COLUMN_FAMILY_NAME)
        .chain(crate::schema_upgrade::data_families_at(schema))
        .map(str::to_owned)
        .collect()
}

/// Requires the closed store at `path` to hold exactly the wallet column
/// families of `schema`, the schema its header records.
pub(crate) fn require_exact_column_families(
    path: &Path,
    schema: SchemaVersion,
) -> Result<(), RocksDbWalletError> {
    let observed = rust_rocksdb::DB::list_cf(&Options::default(), path)
        .map_err(|source| RocksDbWalletError::rocksdb("column-family admission", source))?;
    require_exact_column_family_names(observed, schema)
}

/// Requires an open store to hold exactly the wallet column families of
/// `schema`.
pub(crate) fn require_exact_open_column_families(
    db: &rust_rocksdb::DB,
    schema: SchemaVersion,
) -> Result<(), RocksDbWalletError> {
    require_exact_column_family_names(db.cf_names(), schema)
}

fn require_exact_column_family_names(
    mut observed: Vec<String>,
    schema: SchemaVersion,
) -> Result<(), RocksDbWalletError> {
    let mut expected = required_column_family_names(schema);
    expected.sort_unstable();
    observed.sort_unstable();
    if expected != observed {
        return Err(RocksDbWalletError::ColumnFamilyContractMismatch { expected, observed });
    }
    Ok(())
}

/// Returns the READY evidence of a control record for `expected_network`.
pub(crate) fn ready_evidence_from_control(
    control: &WalletStoreControlRecord,
    store_path: &Path,
    expected_network: Network,
) -> Result<WalletProjectionReadyEvidence, RocksDbWalletError> {
    if control.network != expected_network {
        return Err(RocksDbWalletError::NetworkMismatch {
            expected: expected_network,
            observed: control.network,
        });
    }
    let WalletProjectionBuildState::Ready(ready_evidence) = &control.build_state else {
        return Err(RocksDbWalletError::StoreNotReady {
            path: store_path.to_path_buf(),
        });
    };
    Ok(ready_evidence.clone())
}

fn require_building_control(
    control: &WalletStoreControlRecord,
    store_path: &Path,
    expected_network: Network,
) -> Result<(), RocksDbWalletError> {
    if control.network != expected_network {
        return Err(RocksDbWalletError::NetworkMismatch {
            expected: expected_network,
            observed: control.network,
        });
    }
    if !matches!(control.build_state, WalletProjectionBuildState::Building(_)) {
        return Err(RocksDbWalletError::StoreNotReady {
            path: store_path.to_path_buf(),
        });
    }
    Ok(())
}

/// SST files one ingestion call moves into a family.
///
/// A family's files hold disjoint, ascending key ranges, so ingesting them a
/// few at a time places every file exactly as one call would, and a build can
/// record progress between calls.
const SST_FILES_PER_INGESTION: usize = 16;

fn ingest_projection_families(
    bounded_open: &BoundedRocksDbOpen,
    families: Vec<crate::projection_load::PreparedWalletColumnFamily>,
    progress: Option<&BuildProgress<'_>>,
) -> Result<(), RocksDbWalletError> {
    let mut options = IngestExternalFileOptions::default();
    options.set_move_files(true);
    options.set_snapshot_consistency(true);
    options.set_allow_global_seqno(false);
    options.set_allow_blocking_flush(false);
    for family in families {
        if family.paths.is_empty() {
            continue;
        }
        let column_family = column_family(bounded_open, family.name)?;
        for files in family.paths.chunks(SST_FILES_PER_INGESTION) {
            check_build_cancelled(progress)?;
            bounded_open
                .db
                .ingest_external_file_cf_opts(&column_family, &options, files.to_vec())
                .map_err(|source| {
                    RocksDbWalletError::rocksdb("wallet projection external SST ingestion", source)
                })?;
            record_progress(progress);
        }
    }
    Ok(())
}

pub(crate) fn decode_only_control(
    bounded_open: &BoundedRocksDbOpen,
) -> Result<WalletStoreControlRecord, RocksDbWalletError> {
    let mut iterator = bounded_open.db.iterator(IteratorMode::Start);
    let Some(first) = iterator.next() else {
        return Err(RocksDbWalletError::StoreControlMissing);
    };
    let (key, encoded) =
        first.map_err(|source| RocksDbWalletError::rocksdb("control scan", source))?;
    if key.as_ref() != WALLET_STORE_CONTROL_KEY || iterator.next().is_some() {
        return Err(RocksDbWalletError::StoreControlCardinalityMismatch);
    }
    WalletStoreControlRecord::decode(&encoded).map_err(RocksDbWalletError::from)
}

fn write_control_sync(
    bounded_open: &BoundedRocksDbOpen,
    control: &WalletStoreControlRecord,
) -> Result<(), RocksDbWalletError> {
    let encoded = control.encode()?;
    let mut batch = WriteBatch::default();
    batch.put(WALLET_STORE_CONTROL_KEY, encoded);
    let mut write_options = WriteOptions::default();
    write_options.set_sync(true);
    bounded_open
        .db
        .write_opt(&batch, &write_options)
        .map_err(|source| RocksDbWalletError::rocksdb("control publication", source))
}

fn flush_wallet_rows(bounded_open: &BoundedRocksDbOpen) -> Result<(), RocksDbWalletError> {
    let mut families = Vec::with_capacity(WALLET_DATA_COLUMN_FAMILIES.len() + 1);
    for family_name in std::iter::once(DEFAULT_COLUMN_FAMILY_NAME)
        .chain(WALLET_DATA_COLUMN_FAMILIES.map(|(name, _)| name))
    {
        families.push(column_family(bounded_open, family_name)?);
    }
    // A family that a schema step added is flushed with the rest.
    for family_name in crate::schema_upgrade::step_families() {
        if let Some(family) = bounded_open.db.cf_handle(family_name) {
            families.push(family);
        }
    }
    let family_refs = families.iter().collect::<Vec<_>>();
    let mut options = FlushOptions::default();
    options.set_wait(true);
    bounded_open
        .db
        .flush_cfs_opt(&family_refs, &options)
        .map_err(|source| RocksDbWalletError::rocksdb("publication column-family flush", source))?;
    bounded_open
        .db
        .flush_wal(true)
        .map_err(|source| RocksDbWalletError::rocksdb("publication WAL sync", source))
}

#[derive(Debug, Default)]
struct ExpectedReorgUndoEffects {
    block: Option<zinder_core::BlockId>,
    created_outpoints: BTreeSet<WalletOutpointKey>,
    spent_outpoints: BTreeSet<WalletOutpointKey>,
    address_transaction_keys: BTreeSet<WalletAddressTransactionKey>,
}

#[derive(Debug)]
struct AccountedValidationReorgUndoMemory {
    limit: u64,
    current: u64,
    peak: u64,
}

impl AccountedValidationReorgUndoMemory {
    const fn new(limit: u64) -> Self {
        Self {
            limit,
            current: 0,
            peak: 0,
        }
    }

    fn reserve(&mut self, bytes: usize) -> Result<(), RocksDbWalletError> {
        let bytes = u64::try_from(bytes)
            .map_err(|_| RocksDbWalletError::WalletProjectionLoadAccountingOverflow)?;
        let required_bytes = self
            .current
            .checked_add(bytes)
            .ok_or(RocksDbWalletError::WalletProjectionLoadAccountingOverflow)?;
        if required_bytes > self.limit {
            return Err(RocksDbWalletError::AccountedReorgUndoMemoryLimit {
                limit_bytes: self.limit,
                required_bytes,
            });
        }
        self.current = required_bytes;
        self.peak = self.peak.max(required_bytes);
        Ok(())
    }
}

#[allow(
    clippy::set_contains_or_insert,
    reason = "the retained-key budget must be admitted only for absent keys and before insertion"
)]
fn insert_accounted_relation_key<Key: Ord>(
    keys: &mut BTreeSet<Key>,
    key: Key,
    memory: &mut AccountedValidationReorgUndoMemory,
) -> Result<(), RocksDbWalletError> {
    if keys.contains(&key) {
        return Ok(());
    }
    memory.reserve(size_of::<Key>())?;
    if !keys.insert(key) {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "validation reorg-undo key changed during single-threaded admission",
        });
    }
    Ok(())
}

#[derive(Debug)]
struct ExpectedReorgUndoSuffix {
    undo_by_height: BTreeMap<u32, ExpectedReorgUndoEffects>,
    memory: AccountedValidationReorgUndoMemory,
}

impl ExpectedReorgUndoSuffix {
    fn new(
        settled_tip: zinder_core::BlockId,
        undo_count: u64,
        max_accounted_bytes: u64,
    ) -> Result<Self, RocksDbWalletError> {
        let mut suffix = Self {
            undo_by_height: BTreeMap::new(),
            memory: AccountedValidationReorgUndoMemory::new(max_accounted_bytes),
        };
        let first_height = u64::from(settled_tip.height.value()).checked_add(1).ok_or(
            RocksDbWalletError::AdmissionChanged {
                reason: "reorg undo suffix falls outside the READY source range",
            },
        )?;
        for offset in 0..undo_count {
            let height =
                first_height
                    .checked_add(offset)
                    .ok_or(RocksDbWalletError::AdmissionChanged {
                        reason: "reorg undo suffix height overflow",
                    })?;
            let height =
                u32::try_from(height).map_err(|_| RocksDbWalletError::AdmissionChanged {
                    reason: "reorg undo suffix height exceeds u32::MAX",
                })?;
            suffix
                .memory
                .reserve(size_of::<(u32, ExpectedReorgUndoEffects)>())?;
            suffix
                .undo_by_height
                .insert(height, ExpectedReorgUndoEffects::default());
        }
        Ok(suffix)
    }

    fn observe_address_transaction(
        &mut self,
        key: WalletAddressTransactionKey,
        block: zinder_core::BlockId,
    ) -> Result<(), RocksDbWalletError> {
        if let Some(undo) = self.undo_by_height.get_mut(&block.height.value()) {
            remember_undo_block(undo, block)?;
            insert_accounted_relation_key(
                &mut undo.address_transaction_keys,
                key,
                &mut self.memory,
            )?;
        }
        Ok(())
    }

    fn observe_created(
        &mut self,
        outpoint: TransparentOutPoint,
        block: zinder_core::BlockId,
    ) -> Result<(), RocksDbWalletError> {
        let Some(undo) = self.undo_by_height.get_mut(&block.height.value()) else {
            return Ok(());
        };
        remember_undo_block(undo, block)?;
        let key = WalletOutpointKey::new(outpoint);
        insert_accounted_relation_key(&mut undo.created_outpoints, key, &mut self.memory)?;
        Ok(())
    }

    fn observe_spent(
        &mut self,
        outpoint: TransparentOutPoint,
        block: zinder_core::BlockId,
    ) -> Result<(), RocksDbWalletError> {
        let Some(undo) = self.undo_by_height.get_mut(&block.height.value()) else {
            return Ok(());
        };
        remember_undo_block(undo, block)?;
        let key = WalletOutpointKey::new(outpoint);
        insert_accounted_relation_key(&mut undo.spent_outpoints, key, &mut self.memory)?;
        Ok(())
    }
}

/// The expected reorg-undo suffix shared by concurrent primary-output scans.
///
/// The suffix's heights are fixed when it is created, so a row outside them
/// is skipped without taking the lock. Rows inside them update one suffix,
/// and because each key is admitted once whatever the order, the suffix ends
/// with the same keys and accounted bytes as after one serial scan.
#[derive(Debug)]
struct SharedExpectedReorgUndoSuffix {
    heights: Range<u64>,
    suffix: parking_lot::Mutex<ExpectedReorgUndoSuffix>,
}

impl SharedExpectedReorgUndoSuffix {
    fn new(suffix: ExpectedReorgUndoSuffix) -> Self {
        let heights = match (
            suffix.undo_by_height.first_key_value(),
            suffix.undo_by_height.last_key_value(),
        ) {
            (Some((first, _)), Some((last, _))) => u64::from(*first)..u64::from(*last) + 1,
            _ => 0..0,
        };
        Self {
            heights,
            suffix: parking_lot::Mutex::new(suffix),
        }
    }

    fn tracks(&self, height: BlockHeight) -> bool {
        self.heights.contains(&u64::from(height.value()))
    }

    fn observe_address_transaction(
        &self,
        key: WalletAddressTransactionKey,
        height: BlockHeight,
        unsettled_hashes: &BTreeMap<BlockHeight, BlockHash>,
    ) -> Result<(), RocksDbWalletError> {
        if !self.tracks(height) {
            return Ok(());
        }
        let block = unsettled_block_id(height, unsettled_hashes)?;
        self.suffix.lock().observe_address_transaction(key, block)
    }

    fn observe_created(
        &self,
        outpoint: TransparentOutPoint,
        height: BlockHeight,
        unsettled_hashes: &BTreeMap<BlockHeight, BlockHash>,
    ) -> Result<(), RocksDbWalletError> {
        if !self.tracks(height) {
            return Ok(());
        }
        let block = unsettled_block_id(height, unsettled_hashes)?;
        self.suffix.lock().observe_created(outpoint, block)
    }

    fn observe_spent(
        &self,
        outpoint: TransparentOutPoint,
        height: BlockHeight,
        unsettled_hashes: &BTreeMap<BlockHeight, BlockHash>,
    ) -> Result<(), RocksDbWalletError> {
        if !self.tracks(height) {
            return Ok(());
        }
        let block = unsettled_block_id(height, unsettled_hashes)?;
        self.suffix.lock().observe_spent(outpoint, block)
    }

    fn into_inner(self) -> ExpectedReorgUndoSuffix {
        self.suffix.into_inner()
    }
}

fn unsettled_block_id(
    height: BlockHeight,
    unsettled_hashes: &BTreeMap<BlockHeight, BlockHash>,
) -> Result<BlockId, RocksDbWalletError> {
    let hash =
        unsettled_hashes
            .get(&height)
            .copied()
            .ok_or(RocksDbWalletError::AdmissionChanged {
                reason: "unsettled block height is missing from block_hash_by_height",
            })?;
    Ok(BlockId::new(height, hash))
}

fn remember_undo_block(
    undo: &mut ExpectedReorgUndoEffects,
    block: zinder_core::BlockId,
) -> Result<(), RocksDbWalletError> {
    if undo.block.is_some_and(|observed| observed != block) {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "wallet effects disagree on their canonical block identity",
        });
    }
    undo.block = Some(block);
    Ok(())
}

fn require_address_index_covers_unspent_outputs(
    counts: &zinder_wallet_projection::WalletProjectionFamilyRowCounts,
) -> Result<(), RocksDbWalletError> {
    if counts.transparent_unspent_output_count != counts.transparent_unspent_output_by_address_count
    {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "address unspent index does not exactly cover every primary unspent output",
        });
    }
    Ok(())
}

fn require_ready_evidence_matches_rows(
    digest: WalletProjectionDigestBuilder,
    evidence: &WalletProjectionReadyEvidence,
    utxo_summary: &WalletUtxoSetSummary,
) -> Result<(), RocksDbWalletError> {
    let observed_row_counts = digest.row_counts();
    let observed_accumulator = digest.accumulator().clone();
    let observed_digest = digest.finish();
    if observed_row_counts != evidence.row_counts
        || observed_digest != evidence.projection_digest
        || observed_accumulator != evidence.projection_accumulator
        || *utxo_summary != evidence.utxo_summary
    {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "READY evidence differs from cold wallet rows",
        });
    }
    Ok(())
}

/// Reads the reopened BUILDING store back against the construction evidence.
///
/// Every family is scanned once in stored key order. The primary output
/// families, the address-ordered families, and the address-transaction family
/// are scanned on separate threads, with the primary output and
/// address-transaction families each split into hash-prefix key ranges with a
/// thread each. Each scan accumulates its own rows,
/// and the order-independent partial accumulators are then combined. The scan recomputes the
/// accumulator and the six row counts and compares them with the values
/// emitted while the SST files were written, so a row that was lost, altered,
/// duplicated, or added between SST writing and publication changes the
/// accumulator. The address-ordered families are not re-derived through a
/// second external sort. Cross-family consistency of the construction itself is
/// established by the construction tests and the serial oracle, and by the
/// semantic re-derivation that recovery admission still runs.
struct ValidatedBlockHashTable {
    digest: WalletProjectionDigestBuilder,
    retained_heights: BlockHeightRange,
    unsettled_hashes: BTreeMap<BlockHeight, BlockHash>,
}

fn validate_block_hash_rows(
    bounded_open: &BoundedRocksDbOpen,
    evidence: &WalletProjectionReadyEvidence,
    progress: Option<&BuildProgress<'_>>,
) -> Result<ValidatedBlockHashTable, RocksDbWalletError> {
    let settled_tip = evidence.settled_tip;
    let row_counts = evidence.row_counts;
    let projected_tip = evidence.source_position.tip;
    let family = column_family(bounded_open, BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?;
    let mut digest = WalletProjectionDigestBuilder::new();
    let mut digest_batcher = WalletProjectionDigestBatcher::new();
    let mut count = 0_u64;
    let mut first_height: Option<BlockHeight> = None;
    let mut previous_height: Option<BlockHeight> = None;
    let mut last_block: Option<BlockId> = None;
    let mut settled_hash: Option<BlockHash> = None;
    let mut unsettled_hashes = BTreeMap::new();
    for row in
        bounded_open
            .db
            .iterator_cf_opt(&family, validation_read_options(), IteratorMode::Start)
    {
        let (key_bytes, value_bytes) =
            row.map_err(|source| RocksDbWalletError::rocksdb("block hash readback scan", source))?;
        let decoded = WalletBlockHash::decode(&key_bytes, &value_bytes)?;
        let height = decoded.block.height;
        if previous_height.is_some_and(|prev| prev.next() != Some(height)) {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "block hash rows are not contiguous by height",
            });
        }
        first_height.get_or_insert(height);
        previous_height = Some(height);
        last_block = Some(decoded.block);
        if height == settled_tip.height {
            if decoded.block.hash != settled_tip.hash {
                return Err(RocksDbWalletError::AdmissionChanged {
                    reason: "settled block hash disagrees with READY settled tip",
                });
            }
            settled_hash = Some(decoded.block.hash);
        } else if height > settled_tip.height {
            let current = u64::try_from(unsettled_hashes.len()).unwrap_or(u64::MAX);
            if current >= row_counts.reorg_undo_count {
                return Err(RocksDbWalletError::AdmissionChanged {
                    reason: "block hash unsettled suffix does not match READY reorg-undo count",
                });
            }
            unsettled_hashes.insert(height, decoded.block.hash);
        }
        digest_batcher.push(
            &mut digest,
            WalletProjectionRowFamily::BlockHashByHeight,
            &key_bytes,
            &value_bytes,
        )?;
        count = increment_validation_count(count, "block hash row count overflow")?;
        record_progress_every_interval(progress, count);
    }
    digest_batcher.flush(&mut digest);
    let Some(first_h) = first_height else {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "block hash row count differs from READY evidence",
        });
    };
    if count != row_counts.block_hash_by_height_count || last_block != Some(projected_tip) {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "block hash row count or tip differs from READY evidence",
        });
    }
    if settled_tip.height >= first_h && settled_hash != Some(settled_tip.hash) {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "settled block hash disagrees with READY settled tip",
        });
    }
    if u64::try_from(unsettled_hashes.len()).ok() != Some(row_counts.reorg_undo_count) {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "block hash unsettled suffix does not match READY reorg-undo count",
        });
    }
    Ok(ValidatedBlockHashTable {
        digest,
        retained_heights: BlockHeightRange::inclusive(first_h, projected_tip.height),
        unsettled_hashes,
    })
}

fn validate_ready_rows_by_readback(
    bounded_open: &BoundedRocksDbOpen,
    network: Network,
    evidence: &WalletProjectionReadyEvidence,
    config: WalletColdValidationConfig<'_>,
) -> Result<WalletColdValidationEvidence, RocksDbWalletError> {
    let counts = evidence.row_counts;
    require_address_index_covers_unspent_outputs(&counts)?;
    let expected_undo = SharedExpectedReorgUndoSuffix::new(ExpectedReorgUndoSuffix::new(
        evidence.settled_tip,
        counts.reorg_undo_count,
        config.max_accounted_reorg_undo_bytes,
    )?);
    let readback_started = Instant::now();
    let block_hash_table = validate_block_hash_rows(bounded_open, evidence, config.progress)?;
    let ConcurrentFamilyReadback {
        mut digest,
        utxo_summary,
        primary_output_scan,
        address_index_and_balance_readback,
        address_transaction_readback,
    } = read_back_large_families(
        bounded_open,
        network,
        &counts,
        &expected_undo,
        ReadbackScanPlan {
            ranges: FamilyScanRanges {
                primary_output: primary_output_scan_range_count(&config, &counts),
                address_transaction: address_transaction_scan_range_count(&config, &counts),
            },
            validation_context: PrimaryValidationContext {
                retained_heights: block_hash_table.retained_heights,
                unsettled_hashes: &block_hash_table.unsettled_hashes,
                progress: config.progress,
            },
        },
    )?;
    digest.combine(&block_hash_table.digest)?;
    let concurrent_family_readback = readback_started.elapsed();
    let mut expected_undo = expected_undo.into_inner();

    let phase_started = Instant::now();
    validate_reorg_undo_rows(
        bounded_open,
        &mut digest,
        evidence,
        &mut expected_undo,
        PrimaryValidationContext {
            retained_heights: block_hash_table.retained_heights,
            unsettled_hashes: &block_hash_table.unsettled_hashes,
            progress: config.progress,
        },
    )?;
    let reorg_undo_readback = phase_started.elapsed();

    require_ready_evidence_matches_rows(digest, evidence, &utxo_summary)?;
    Ok(WalletColdValidationEvidence {
        peak_accounted_reorg_undo_bytes: expected_undo.memory.peak,
        max_accounted_reorg_undo_bytes: config.max_accounted_reorg_undo_bytes,
        random_read_count: 0,
        phase_durations: WalletColdValidationPhaseDurations {
            primary_output_scan,
            address_index_and_balance_readback,
            address_transaction_readback,
            concurrent_family_readback,
            reorg_undo_readback,
        },
    })
}

/// Partitioned scan range counts for the two largest readback families.
#[derive(Clone, Copy)]
struct FamilyScanRanges {
    primary_output: NonZeroU32,
    address_transaction: NonZeroU32,
}

#[derive(Clone, Copy)]
struct PrimaryValidationContext<'a> {
    retained_heights: BlockHeightRange,
    unsettled_hashes: &'a BTreeMap<BlockHeight, BlockHash>,
    progress: Option<&'a BuildProgress<'a>>,
}

#[derive(Clone, Copy)]
struct ReadbackScanPlan<'a> {
    ranges: FamilyScanRanges,
    validation_context: PrimaryValidationContext<'a>,
}

/// Combined result of the concurrent primary, address-index, and
/// address-transaction family scans.
struct ConcurrentFamilyReadback {
    digest: WalletProjectionDigestBuilder,
    utxo_summary: WalletUtxoSetSummary,
    primary_output_scan: Duration,
    address_index_and_balance_readback: Duration,
    address_transaction_readback: Duration,
}

/// Scans the three large families on separate threads and combines their
/// order-independent partial accumulators.
fn read_back_large_families(
    bounded_open: &BoundedRocksDbOpen,
    network: Network,
    counts: &zinder_wallet_projection::WalletProjectionFamilyRowCounts,
    expected_undo: &SharedExpectedReorgUndoSuffix,
    scan_plan: ReadbackScanPlan<'_>,
) -> Result<ConcurrentFamilyReadback, RocksDbWalletError> {
    let scan_ranges = scan_plan.ranges;
    let validation_context = scan_plan.validation_context;
    let (primary, address_index, address_transactions) = std::thread::scope(|scope| {
        let address_index_worker = spawn_validation_scan(scope, || {
            let started = Instant::now();
            let mut family_digest = WalletProjectionDigestBuilder::new();
            let balance_total_zat = read_back_address_index_and_balance_rows(
                bounded_open,
                &mut family_digest,
                counts,
                validation_context.progress,
            )?;
            Ok::<_, RocksDbWalletError>((family_digest, balance_total_zat, started.elapsed()))
        })?;
        let address_transaction_worker = spawn_validation_scan(scope, || {
            let started = Instant::now();
            let family_digest = read_back_address_transaction_rows_with_undo(
                bounded_open,
                counts.transparent_address_transaction_count,
                scan_ranges.address_transaction,
                validation_context,
                expected_undo,
            )?;
            Ok::<_, RocksDbWalletError>((family_digest, started.elapsed()))
        })?;
        let started = Instant::now();
        let primary = read_back_primary_output_rows(
            bounded_open,
            network,
            expected_undo,
            counts,
            ReadbackPrimaryPlan {
                ranges: scan_ranges.primary_output,
                context: validation_context,
            },
        )
        .map(|(family_digest, utxo_summary)| (family_digest, utxo_summary, started.elapsed()));
        Ok::<_, RocksDbWalletError>((
            primary,
            join_validation_scan(address_index_worker),
            join_validation_scan(address_transaction_worker),
        ))
    })?;
    let (mut digest, utxo_summary, primary_output_scan) = primary?;
    let (address_index_digest, indexed_balance_zat, address_index_and_balance_readback) =
        address_index?;
    let (address_transaction_digest, address_transaction_readback) = address_transactions?;
    if indexed_balance_zat != utxo_summary.total_value_zat {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "address balance rows differ from indexed unspent-output sums",
        });
    }
    digest.combine(&address_index_digest)?;
    digest.combine(&address_transaction_digest)?;
    Ok(ConcurrentFamilyReadback {
        digest,
        utxo_summary,
        primary_output_scan,
        address_index_and_balance_readback,
        address_transaction_readback,
    })
}

#[cfg(test)]
thread_local! {
    /// Tests set this to refuse a cold-validation thread started from this
    /// thread, as an operating system does when it has no thread left. It
    /// holds how many more starts succeed before the refused one.
    static REFUSED_VALIDATION_THREAD: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

/// Starts one cold-validation scan on its own thread in `scope`.
///
/// A refused thread start is an error, not a panic, so the build fails through
/// its ordinary error path and releases its lease.
fn spawn_validation_scan<'scope, T: Send + 'scope>(
    scope: &'scope std::thread::Scope<'scope, '_>,
    scan: impl FnOnce() -> T + Send + 'scope,
) -> Result<std::thread::ScopedJoinHandle<'scope, T>, RocksDbWalletError> {
    #[cfg(test)]
    match REFUSED_VALIDATION_THREAD.get() {
        Some(0) => {
            REFUSED_VALIDATION_THREAD.set(None);
            return Err(RocksDbWalletError::ColdValidationThreadUnavailable {
                reason: "thread start refused by the test".to_owned(),
            });
        }
        Some(remaining) => REFUSED_VALIDATION_THREAD.set(Some(remaining - 1)),
        None => {}
    }
    std::thread::Builder::new()
        .name("zinder-wallet-validate".to_owned())
        .spawn_scoped(scope, scan)
        .map_err(
            |source| RocksDbWalletError::ColdValidationThreadUnavailable {
                reason: source.to_string(),
            },
        )
}

fn join_validation_scan<T>(worker: std::thread::ScopedJoinHandle<'_, T>) -> T {
    worker
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

/// Re-derives the address-ordered families from the primary output rows through
/// bounded external sorts and compares them with the stored rows.
///
/// Recovery admission uses this stricter scan because a restored checkpoint
/// carries its READY evidence in the same untrusted store, so the evidence
/// cannot vouch for the rows.
fn validate_ready_rows_by_semantic_rederivation(
    bounded_open: &BoundedRocksDbOpen,
    network: Network,
    evidence: &WalletProjectionReadyEvidence,
    config: WalletRecoveryAdmissionConfig<'_>,
) -> Result<(), RocksDbWalletError> {
    let counts = evidence.row_counts;
    require_address_index_covers_unspent_outputs(&counts)?;
    let block_hash_table = validate_block_hash_rows(bounded_open, evidence, None)?;
    let mut sorters = AddressDerivationSorters {
        index: VariableValueSorter::<ADDRESS_UNSPENT_KEY_BYTES>::new(
            config.staging_path,
            "wallet-cold-validation-address-index",
            config.max_sort_memory_bytes_per_sorter,
            config.max_temporary_file_bytes_per_sorter,
        )?,
    };
    let expected_undo = SharedExpectedReorgUndoSuffix::new(ExpectedReorgUndoSuffix::new(
        evidence.settled_tip,
        counts.reorg_undo_count,
        config.max_accounted_reorg_undo_bytes,
    )?);
    let validation_context = PrimaryValidationContext {
        retained_heights: block_hash_table.retained_heights,
        unsettled_hashes: &block_hash_table.unsettled_hashes,
        progress: None,
    };
    let (mut digest, utxo_summary) = validate_primary_output_rows(
        bounded_open,
        network,
        Some(&mut sorters),
        &expected_undo,
        PrimaryOutputValidationTarget {
            counts: &counts,
            context: validation_context,
        },
    )?;
    digest.combine(&block_hash_table.digest)?;
    let mut sorted_address_index = sorters.index.finish()?;
    validate_address_index_and_balance_rows(
        bounded_open,
        &mut digest,
        &mut sorted_address_index,
        &counts,
    )?;
    digest.combine(&read_back_address_transaction_rows_with_undo(
        bounded_open,
        counts.transparent_address_transaction_count,
        NonZeroU32::MIN,
        validation_context,
        &expected_undo,
    )?)?;
    validate_reorg_undo_rows(
        bounded_open,
        &mut digest,
        evidence,
        &mut expected_undo.into_inner(),
        validation_context,
    )?;
    require_ready_evidence_matches_rows(digest, evidence, &utxo_summary)
}

/// Streams the stored address-unspent and address-balance families in key
/// order, appends them to the digest, and returns the total of the balance rows.
fn read_back_address_index_and_balance_rows(
    bounded_open: &BoundedRocksDbOpen,
    digest: &mut WalletProjectionDigestBuilder,
    counts: &zinder_wallet_projection::WalletProjectionFamilyRowCounts,
    progress: Option<&BuildProgress<'_>>,
) -> Result<u64, RocksDbWalletError> {
    let address_family = column_family(
        bounded_open,
        TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
    )?;
    let mut digest_batcher = WalletProjectionDigestBatcher::new();
    let mut address_count = 0u64;
    for row in bounded_open.db.iterator_cf_opt(
        &address_family,
        validation_read_options(),
        IteratorMode::Start,
    ) {
        let (key_bytes, value_bytes) = row.map_err(|source| {
            RocksDbWalletError::rocksdb("address unspent readback scan", source)
        })?;
        WalletAddressUnspentOutputKey::decode(&key_bytes)?;
        if !value_bytes.is_empty() {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "address unspent index does not exactly cover every primary unspent output",
            });
        }
        digest_batcher.push(
            digest,
            WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
            &key_bytes,
            &value_bytes,
        )?;
        address_count =
            increment_validation_count(address_count, "address unspent row count overflow")?;
        record_progress_every_interval(progress, address_count);
    }
    if address_count != counts.transparent_unspent_output_by_address_count {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "address unspent index does not exactly cover every primary unspent output",
        });
    }

    let balance_family = column_family(bounded_open, TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY)?;
    let mut balance_count = 0u64;
    let mut balance_total_zat = 0u64;
    for row in bounded_open.db.iterator_cf_opt(
        &balance_family,
        validation_read_options(),
        IteratorMode::Start,
    ) {
        let (key_bytes, value_bytes) = row.map_err(|source| {
            RocksDbWalletError::rocksdb("address balance readback scan", source)
        })?;
        let balance = WalletAddressBalance::decode(&key_bytes, &value_bytes)?;
        if balance.balance_zat == 0 {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "address balance rows do not exactly cover positive indexed addresses",
            });
        }
        balance_total_zat = balance_total_zat.checked_add(balance.balance_zat).ok_or(
            RocksDbWalletError::AdmissionChanged {
                reason: "address balance total overflow",
            },
        )?;
        digest_batcher.push(
            digest,
            WalletProjectionRowFamily::TransparentAddressBalance,
            &key_bytes,
            &value_bytes,
        )?;
        balance_count =
            increment_validation_count(balance_count, "address balance row count overflow")?;
        record_progress_every_interval(progress, balance_count);
    }
    digest_batcher.flush(digest);
    if balance_count != counts.transparent_address_balance_count {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "address balance rows do not exactly cover positive indexed addresses",
        });
    }
    Ok(balance_total_zat)
}

/// Partial accumulator and row count of the address-transaction rows in one
/// key range.
struct AddressTransactionTotals {
    digest: WalletProjectionDigestBuilder,
    row_count: u64,
}

impl AddressTransactionTotals {
    fn new() -> Self {
        Self {
            digest: WalletProjectionDigestBuilder::new(),
            row_count: 0,
        }
    }

    /// Checks the row count against READY evidence and returns the digest.
    fn finish(
        self,
        expected_count: u64,
    ) -> Result<WalletProjectionDigestBuilder, RocksDbWalletError> {
        if self.row_count != expected_count {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "address transaction row count differs from READY evidence",
            });
        }
        Ok(self.digest)
    }
}

/// Partial totals of one hash-prefix key range that combine with the totals
/// of a disjoint range.
trait HashPrefixRangeTotals: Send + Sized {
    /// Totals of a range with no rows.
    fn empty() -> Self;

    /// Adds the totals of a disjoint key range.
    fn combine(&mut self, other: &Self) -> Result<(), RocksDbWalletError>;
}

impl HashPrefixRangeTotals for AddressTransactionTotals {
    fn empty() -> Self {
        Self::new()
    }

    fn combine(&mut self, other: &Self) -> Result<(), RocksDbWalletError> {
        let row_count = self.row_count.checked_add(other.row_count).ok_or(
            RocksDbWalletError::AdmissionChanged {
                reason: "address transaction row count overflow",
            },
        )?;
        self.digest.combine(&other.digest)?;
        self.row_count = row_count;
        Ok(())
    }
}

impl HashPrefixRangeTotals for PrimaryOutputTotals {
    fn empty() -> Self {
        Self::new()
    }

    fn combine(&mut self, other: &Self) -> Result<(), RocksDbWalletError> {
        let overflow = |reason| RocksDbWalletError::AdmissionChanged { reason };
        let unspent_count = self
            .unspent_count
            .checked_add(other.unspent_count)
            .ok_or_else(|| overflow("unspent row count overflow"))?;
        let spent_count = self
            .spent_count
            .checked_add(other.spent_count)
            .ok_or_else(|| overflow("spent row count overflow"))?;
        let total_value_zat = self
            .total_value_zat
            .checked_add(other.total_value_zat)
            .ok_or_else(|| overflow("unspent value total overflow"))?;
        self.digest.combine(&other.digest)?;
        self.commitment.combine(&other.commitment)?;
        self.unspent_count = unspent_count;
        self.spent_count = spent_count;
        self.total_value_zat = total_value_zat;
        Ok(())
    }
}

/// Scans `ranges` hash-prefix key ranges, the first on the calling thread and
/// each other one on its own thread, and combines their totals.
///
/// `scan` returns `None` when it saw the stop flag. Once one range fails, or a
/// range thread cannot start, the others stop at their next row, and the
/// first failure is returned. A stopped range without a failing one returns
/// `stopped_reason`.
fn fold_hash_prefix_ranges<Totals: HashPrefixRangeTotals>(
    ranges: NonZeroU32,
    scan: impl Fn(&HashPrefixKeyRange, &AtomicBool) -> Result<Option<Totals>, RocksDbWalletError> + Sync,
    stopped_reason: &'static str,
) -> Result<Totals, RocksDbWalletError> {
    let ranges = hash_prefix_key_ranges(ranges);
    let stop = AtomicBool::new(false);
    let scan = |keys: &HashPrefixKeyRange| {
        let scanned = scan(keys, &stop);
        if scanned.is_err() {
            stop.store(true, Ordering::Relaxed);
        }
        scanned
    };
    let scanned = std::thread::scope(|scope| {
        let mut workers = Vec::with_capacity(ranges.len());
        let mut start_failure = None;
        for keys in ranges.iter().skip(1) {
            match spawn_validation_scan(scope, move || scan(keys)) {
                Ok(worker) => workers.push(worker),
                Err(error) => {
                    stop.store(true, Ordering::Relaxed);
                    start_failure = Some(error);
                    break;
                }
            }
        }
        let mut scanned = Vec::with_capacity(ranges.len());
        if start_failure.is_none() {
            scanned.push(
                ranges
                    .first()
                    .map_or_else(|| Ok(Some(Totals::empty())), scan),
            );
        }
        for worker in workers {
            scanned.push(join_validation_scan(worker));
        }
        start_failure.map_or(Ok(scanned), Err)
    })?;
    let mut totals = Totals::empty();
    let mut stopped = false;
    for range_totals in scanned {
        match range_totals? {
            Some(range_totals) => totals.combine(&range_totals)?,
            None => stopped = true,
        }
    }
    if stopped {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: stopped_reason,
        });
    }
    Ok(totals)
}

/// Reads the address-transaction family back in `ranges` hash-prefix key
/// ranges, each on its own thread, and combines their partial accumulators.
fn read_back_address_transaction_rows_with_undo(
    bounded_open: &BoundedRocksDbOpen,
    expected_count: u64,
    ranges: NonZeroU32,
    context: PrimaryValidationContext<'_>,
    expected_undo: &SharedExpectedReorgUndoSuffix,
) -> Result<WalletProjectionDigestBuilder, RocksDbWalletError> {
    fold_hash_prefix_ranges(
        ranges,
        |keys, stop| {
            scan_address_transaction_range(bounded_open, keys, context, expected_undo, stop)
        },
        "an address transaction scan range stopped without a failing range",
    )?
    .finish(expected_count)
}

/// Scans the address-transaction family over one key range, or returns `None`
/// when another range's failure stopped it first.
fn scan_address_transaction_range(
    bounded_open: &BoundedRocksDbOpen,
    keys: &HashPrefixKeyRange,
    context: PrimaryValidationContext<'_>,
    expected_undo: &SharedExpectedReorgUndoSuffix,
    stop: &AtomicBool,
) -> Result<Option<AddressTransactionTotals>, RocksDbWalletError> {
    let family = column_family(bounded_open, TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY)?;
    let mut totals = AddressTransactionTotals::new();
    let mut digest_batcher = WalletProjectionDigestBatcher::new();
    for row in bounded_open
        .db
        .iterator_cf_opt(&family, keys.read_options(), keys.start())
    {
        check_build_cancelled(context.progress)?;
        if stop.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let (key_bytes, value_bytes) = row.map_err(|source| {
            RocksDbWalletError::rocksdb("address transaction readback scan", source)
        })?;
        let key = WalletAddressTransactionKey::decode(&key_bytes)?;
        if key.block_height() < context.retained_heights.start
            || key.block_height() > context.retained_heights.end
        {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "address transaction references block height outside retained block hash table",
            });
        }
        WalletAddressTransaction::decode_stored_value(key, &value_bytes)?;
        expected_undo.observe_address_transaction(
            key,
            key.block_height(),
            context.unsettled_hashes,
        )?;
        digest_batcher.push(
            &mut totals.digest,
            WalletProjectionRowFamily::TransparentAddressTransaction,
            &key_bytes,
            &value_bytes,
        )?;
        totals.row_count =
            increment_validation_count(totals.row_count, "address transaction row count overflow")?;
        record_progress_every_interval(context.progress, totals.row_count);
    }
    digest_batcher.flush(&mut totals.digest);
    Ok(Some(totals))
}

/// External sorters that collect the address-ordered rows implied by the
/// primary output families during semantic re-derivation.
struct AddressDerivationSorters {
    index: VariableValueSorter<ADDRESS_UNSPENT_KEY_BYTES>,
}

/// One contiguous range of hash-prefixed keys, bounded by two-byte prefixes.
///
/// A missing bound leaves that end of the key space open. Both outpoint keys
/// (leading 32-byte transaction id) and address-transaction keys (leading
/// 32-byte lock hash) distribute uniformly across this prefix space.
#[derive(Clone, Debug, Eq, PartialEq)]
struct HashPrefixKeyRange {
    lower: Option<[u8; 2]>,
    upper: Option<[u8; 2]>,
}

impl HashPrefixKeyRange {
    const ALL: Self = Self {
        lower: None,
        upper: None,
    };

    fn read_options(&self) -> ReadOptions {
        let mut options = validation_read_options();
        if let Some(upper) = self.upper {
            options.set_iterate_upper_bound(upper.to_vec());
        }
        options
    }

    fn start(&self) -> IteratorMode<'_> {
        self.lower.as_ref().map_or(IteratorMode::Start, |lower| {
            IteratorMode::From(lower.as_slice(), Direction::Forward)
        })
    }
}

/// Splits a hash-prefixed key space into `count` contiguous ranges of equal
/// width by the keys' first two bytes, at most one range per prefix.
///
/// Keys start with a cryptographic hash (`txid` or `lock_hash`), so
/// the ranges hold about the same number of rows.
fn hash_prefix_key_ranges(count: NonZeroU32) -> Vec<HashPrefixKeyRange> {
    const PREFIXES: u64 = 1 << 16;
    let count = u64::from(count.get()).min(PREFIXES);
    let boundary = |index: u64| {
        let prefix = u16::try_from(index * PREFIXES / count).unwrap_or(u16::MAX);
        prefix.to_be_bytes()
    };
    (0..count)
        .map(|index| HashPrefixKeyRange {
            lower: (index > 0).then(|| boundary(index)),
            upper: (index + 1 < count).then(|| boundary(index + 1)),
        })
        .collect()
}

/// Accumulators and totals of the primary output rows in one key range.
struct PrimaryOutputTotals {
    digest: WalletProjectionDigestBuilder,
    unspent_count: u64,
    spent_count: u64,
    total_value_zat: u64,
    commitment: TransparentUtxoSetCommitment,
}

impl PrimaryOutputTotals {
    fn new() -> Self {
        Self {
            digest: WalletProjectionDigestBuilder::new(),
            unspent_count: 0,
            spent_count: 0,
            total_value_zat: 0,
            commitment: TransparentUtxoSetCommitment::empty(),
        }
    }

    /// Checks the row counts against the READY evidence and returns the
    /// digest and the UTXO set summary.
    fn finish(
        self,
        counts: &zinder_wallet_projection::WalletProjectionFamilyRowCounts,
    ) -> Result<(WalletProjectionDigestBuilder, WalletUtxoSetSummary), RocksDbWalletError> {
        if self.unspent_count != counts.transparent_unspent_output_count {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "unspent row count differs from READY evidence",
            });
        }
        if self.spent_count != counts.transparent_spent_output_count {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "spent row count differs from READY evidence",
            });
        }
        Ok((
            self.digest,
            WalletUtxoSetSummary {
                utxo_count: self.unspent_count,
                total_value_zat: self.total_value_zat,
                commitment: self.commitment,
            },
        ))
    }
}

#[derive(Clone, Copy)]
struct PrimaryOutputValidationTarget<'a> {
    counts: &'a zinder_wallet_projection::WalletProjectionFamilyRowCounts,
    context: PrimaryValidationContext<'a>,
}

#[derive(Clone, Copy)]
struct ReadbackPrimaryPlan<'a> {
    ranges: NonZeroU32,
    context: PrimaryValidationContext<'a>,
}

/// Validates both primary output families in one ordered merged scan and
/// re-derives their address rows into `address_sorters` when given.
fn validate_primary_output_rows(
    bounded_open: &BoundedRocksDbOpen,
    network: Network,
    address_sorters: Option<&mut AddressDerivationSorters>,
    expected_undo: &SharedExpectedReorgUndoSuffix,
    target: PrimaryOutputValidationTarget<'_>,
) -> Result<(WalletProjectionDigestBuilder, WalletUtxoSetSummary), RocksDbWalletError> {
    let range = PrimaryScanRange {
        keys: &HashPrefixKeyRange::ALL,
        stop: None,
        context: target.context,
    };
    scan_primary_output_range(bounded_open, network, range, address_sorters, expected_undo)?
        .ok_or(RocksDbWalletError::AdmissionChanged {
            reason: "an unstoppable primary output scan stopped",
        })?
        .finish(target.counts)
}

/// Returns how many hash-prefix key ranges cold validation uses for a family
/// with `row_count` rows.
///
/// The count is the requested one, at most
/// [`crate::MAX_ACCUMULATOR_HASHING_WORKERS`], and at most one range per
/// `min_rows_per_scan_range` rows, so a small store starts few threads
/// whatever the setting.
fn scan_range_count(
    requested_ranges: NonZeroU32,
    row_count: u64,
    min_rows_per_scan_range: NonZeroU64,
) -> NonZeroU32 {
    let ranges_by_rows = row_count / min_rows_per_scan_range;
    let ranges = u64::from(requested_ranges.get())
        .min(u64::from(crate::MAX_ACCUMULATOR_HASHING_WORKERS))
        .min(ranges_by_rows);
    NonZeroU32::new(u32::try_from(ranges).unwrap_or(u32::MAX)).unwrap_or(NonZeroU32::MIN)
}

/// Returns how many outpoint key ranges cold validation reads the primary
/// output families in.
fn primary_output_scan_range_count(
    config: &WalletColdValidationConfig<'_>,
    counts: &zinder_wallet_projection::WalletProjectionFamilyRowCounts,
) -> NonZeroU32 {
    let primary_rows = counts
        .transparent_unspent_output_count
        .saturating_add(counts.transparent_spent_output_count);
    scan_range_count(
        config.family_scan_ranges,
        primary_rows,
        config.min_rows_per_scan_range,
    )
}

/// Returns how many address-prefix key ranges cold validation reads the
/// address-transaction family in.
fn address_transaction_scan_range_count(
    config: &WalletColdValidationConfig<'_>,
    counts: &zinder_wallet_projection::WalletProjectionFamilyRowCounts,
) -> NonZeroU32 {
    scan_range_count(
        config.family_scan_ranges,
        counts.transparent_address_transaction_count,
        config.min_rows_per_scan_range,
    )
}

/// Reads both primary output families back in `ranges` outpoint key ranges,
/// each on its own thread, and combines their totals.
///
/// Both families share the outpoint key, so each range sees every row of an
/// outpoint and runs the same per-row checks as one scan of the whole store.
fn read_back_primary_output_rows(
    bounded_open: &BoundedRocksDbOpen,
    network: Network,
    expected_undo: &SharedExpectedReorgUndoSuffix,
    counts: &zinder_wallet_projection::WalletProjectionFamilyRowCounts,
    plan: ReadbackPrimaryPlan<'_>,
) -> Result<(WalletProjectionDigestBuilder, WalletUtxoSetSummary), RocksDbWalletError> {
    fold_hash_prefix_ranges(
        plan.ranges,
        |keys, stop| {
            let range = PrimaryScanRange {
                keys,
                stop: Some(stop),
                context: plan.context,
            };
            scan_primary_output_range(bounded_open, network, range, None, expected_undo)
        },
        "a primary output scan range stopped without a failing range",
    )?
    .finish(counts)
}

/// One key range of a primary output scan and the flag that stops it early.
#[derive(Clone, Copy)]
struct PrimaryScanRange<'scan> {
    keys: &'scan HashPrefixKeyRange,
    /// Set once another range has failed, so this one stops at its next row.
    stop: Option<&'scan AtomicBool>,
    context: PrimaryValidationContext<'scan>,
}

impl PrimaryScanRange<'_> {
    fn stopped(&self) -> bool {
        self.stop.is_some_and(|stop| stop.load(Ordering::Relaxed))
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "the ordered two-family merge keeps every derived relation tied to its decoded primary row"
)]
/// Scans both primary output families over one key range, or returns `None`
/// when another range's failure stopped it first.
fn scan_primary_output_range(
    bounded_open: &BoundedRocksDbOpen,
    network: Network,
    range: PrimaryScanRange<'_>,
    mut address_sorters: Option<&mut AddressDerivationSorters>,
    expected_undo: &SharedExpectedReorgUndoSuffix,
) -> Result<Option<PrimaryOutputTotals>, RocksDbWalletError> {
    let unspent_family = column_family(bounded_open, TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY)?;
    let spent_family = column_family(bounded_open, TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY)?;
    let mut unspent_rows = bounded_open.db.iterator_cf_opt(
        &unspent_family,
        range.keys.read_options(),
        range.keys.start(),
    );
    let mut spent_rows = bounded_open.db.iterator_cf_opt(
        &spent_family,
        range.keys.read_options(),
        range.keys.start(),
    );
    let mut next_unspent = next_validation_row(&mut unspent_rows, "unspent validation scan")?;
    let mut next_spent = next_validation_row(&mut spent_rows, "spent validation scan")?;
    let PrimaryOutputTotals {
        digest: mut range_digest,
        mut unspent_count,
        mut spent_count,
        mut total_value_zat,
        mut commitment,
    } = PrimaryOutputTotals::new();
    let digest = &mut range_digest;
    let mut digest_batcher = WalletProjectionDigestBatcher::new();
    let mut commitment_batcher = TransparentUtxoSetCommitmentBatcher::new();
    while next_unspent.is_some() || next_spent.is_some() {
        check_build_cancelled(range.context.progress)?;
        if range.stopped() {
            return Ok(None);
        }
        let take_unspent = match (&next_unspent, &next_spent) {
            (Some((unspent_key, _)), Some((spent_key, _))) => {
                match unspent_key.as_ref().cmp(spent_key.as_ref()) {
                    std::cmp::Ordering::Less => true,
                    std::cmp::Ordering::Greater => false,
                    std::cmp::Ordering::Equal => {
                        return Err(RocksDbWalletError::AdmissionChanged {
                            reason: "one outpoint appears in both unspent and spent output families",
                        });
                    }
                }
            }
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        if take_unspent {
            let (key_bytes, value_bytes) =
                next_unspent
                    .take()
                    .ok_or(RocksDbWalletError::AdmissionChanged {
                        reason: "unspent validation merge lost its current row",
                    })?;
            let key = WalletOutpointKey::decode(&key_bytes)?;
            let output = StoredWalletUnspentOutput::decode_value(key, &value_bytes)?;
            require_retained_height(
                output.created_at.block_height,
                range.context.retained_heights,
            )?;
            let address_key = output.address_unspent_output_key();
            if let Some(sorters) = address_sorters.as_deref_mut() {
                sorters
                    .index
                    .push(*address_key.as_bytes(), &output.value_zat.to_be_bytes())?;
            }
            expected_undo.observe_created(
                output.outpoint,
                output.created_at.block_height,
                range.context.unsettled_hashes,
            )?;
            digest_batcher.push(
                digest,
                WalletProjectionRowFamily::TransparentUnspentOutput,
                &key_bytes,
                &value_bytes,
            )?;
            unspent_count =
                increment_validation_count(unspent_count, "unspent row count overflow")?;
            record_progress_every_interval(range.context.progress, unspent_count);
            total_value_zat = total_value_zat.checked_add(output.value_zat).ok_or(
                RocksDbWalletError::AdmissionChanged {
                    reason: "unspent value total overflow",
                },
            )?;
            commitment_batcher.push(&mut commitment, &output.commitment_element(network));
            next_unspent = next_validation_row(&mut unspent_rows, "unspent validation scan")?;
        } else {
            let (key_bytes, value_bytes) =
                next_spent
                    .take()
                    .ok_or(RocksDbWalletError::AdmissionChanged {
                        reason: "spent validation merge lost its current row",
                    })?;
            let key = WalletOutpointKey::decode(&key_bytes)?;
            let spent = StoredWalletSpentOutput::decode_value(&value_bytes)?;
            require_retained_height(spent.spent_at.block_height, range.context.retained_heights)?;
            expected_undo.observe_spent(
                key.outpoint(),
                spent.spent_at.block_height,
                range.context.unsettled_hashes,
            )?;
            digest_batcher.push(
                digest,
                WalletProjectionRowFamily::TransparentSpentOutput,
                &key_bytes,
                &value_bytes,
            )?;
            spent_count = increment_validation_count(spent_count, "spent row count overflow")?;
            record_progress_every_interval(range.context.progress, spent_count);
            next_spent = next_validation_row(&mut spent_rows, "spent validation scan")?;
        }
    }
    digest_batcher.flush(digest);
    commitment_batcher.flush(&mut commitment);
    Ok(Some(PrimaryOutputTotals {
        digest: range_digest,
        unspent_count,
        spent_count,
        total_value_zat,
        commitment,
    }))
}

fn require_retained_height(
    height: BlockHeight,
    retained_heights: BlockHeightRange,
) -> Result<(), RocksDbWalletError> {
    if height < retained_heights.start || height > retained_heights.end {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "output references block height outside retained block hash table",
        });
    }
    Ok(())
}

#[allow(
    clippy::too_many_lines,
    reason = "the sequential index and balance comparison must retain one visible address-group state"
)]
fn validate_address_index_and_balance_rows(
    bounded_open: &BoundedRocksDbOpen,
    digest: &mut WalletProjectionDigestBuilder,
    expected_rows: &mut SortedVariableValues<ADDRESS_UNSPENT_KEY_BYTES>,
    counts: &zinder_wallet_projection::WalletProjectionFamilyRowCounts,
) -> Result<(), RocksDbWalletError> {
    let address_family = column_family(
        bounded_open,
        TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
    )?;
    let balance_family = column_family(bounded_open, TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY)?;
    let mut address_rows = bounded_open.db.iterator_cf_opt(
        &address_family,
        validation_read_options(),
        IteratorMode::Start,
    );
    let mut balance_rows = bounded_open.db.iterator_cf_opt(
        &balance_family,
        validation_read_options(),
        IteratorMode::Start,
    );
    let mut address_count = 0u64;
    let mut balance_count = 0u64;
    let mut current_address = None;
    let mut current_balance_zat = 0u64;
    let mut digest_batcher = WalletProjectionDigestBatcher::new();
    while let Some(expected) = expected_rows.next_record()? {
        let (key_bytes, value_bytes) = next_validation_row(
            &mut address_rows,
            "address unspent validation scan",
        )?
        .ok_or(RocksDbWalletError::AdmissionChanged {
            reason: "address unspent index does not exactly cover every primary unspent output",
        })?;
        if key_bytes.as_ref() != expected.key.as_slice() || !value_bytes.is_empty() {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "address unspent index does not exactly cover every primary unspent output",
            });
        }
        let address_key = WalletAddressUnspentOutputKey::decode(&expected.key)?;
        let value_zat =
            u64::from_be_bytes(expected.encoded_value.as_slice().try_into().map_err(|_| {
                RocksDbWalletError::AdmissionChanged {
                    reason: "cold validation address-index value is not an exact u64",
                }
            })?);
        let address = address_key.lock_hash();
        if current_address.is_some_and(|current| current != address) {
            validate_expected_balance(
                &mut balance_rows,
                digest,
                &mut digest_batcher,
                WalletAddressBalance {
                    lock_hash: current_address.ok_or(RocksDbWalletError::AdmissionChanged {
                        reason: "address unspent validation group disappeared",
                    })?,
                    balance_zat: current_balance_zat,
                },
                &mut balance_count,
            )?;
            current_balance_zat = 0;
        }
        current_address = Some(address);
        current_balance_zat = current_balance_zat.checked_add(value_zat).ok_or(
            RocksDbWalletError::AdmissionChanged {
                reason: "address unspent value total overflow",
            },
        )?;
        digest_batcher.push(
            digest,
            WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
            &key_bytes,
            &value_bytes,
        )?;
        address_count =
            increment_validation_count(address_count, "address unspent row count overflow")?;
    }
    if next_validation_row(&mut address_rows, "address unspent validation scan")?.is_some()
        || address_count != counts.transparent_unspent_output_by_address_count
    {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "address unspent index does not exactly cover every primary unspent output",
        });
    }
    if let Some(address) = current_address {
        validate_expected_balance(
            &mut balance_rows,
            digest,
            &mut digest_batcher,
            WalletAddressBalance {
                lock_hash: address,
                balance_zat: current_balance_zat,
            },
            &mut balance_count,
        )?;
    }
    digest_batcher.flush(digest);
    if next_validation_row(&mut balance_rows, "address balance validation scan")?.is_some()
        || balance_count != counts.transparent_address_balance_count
    {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "address balance rows do not exactly cover positive indexed addresses",
        });
    }
    Ok(())
}

fn validate_expected_balance<I, Key, Value>(
    balance_rows: &mut I,
    digest: &mut WalletProjectionDigestBuilder,
    digest_batcher: &mut WalletProjectionDigestBatcher,
    expected: WalletAddressBalance,
    balance_count: &mut u64,
) -> Result<(), RocksDbWalletError>
where
    I: Iterator<Item = Result<(Key, Value), rust_rocksdb::Error>>,
    Key: AsRef<[u8]>,
    Value: AsRef<[u8]>,
{
    if expected.balance_zat == 0 {
        return Ok(());
    }
    let (key_bytes, value_bytes) =
        next_validation_row(balance_rows, "address balance validation scan")?.ok_or(
            RocksDbWalletError::AdmissionChanged {
                reason: "address balance rows differ from indexed unspent-output sums",
            },
        )?;
    let observed = WalletAddressBalance::decode(key_bytes.as_ref(), value_bytes.as_ref())?;
    if observed != expected {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "address balance rows differ from indexed unspent-output sums",
        });
    }
    digest_batcher.push(
        digest,
        WalletProjectionRowFamily::TransparentAddressBalance,
        key_bytes.as_ref(),
        value_bytes.as_ref(),
    )?;
    *balance_count =
        increment_validation_count(*balance_count, "address balance row count overflow")?;
    Ok(())
}

fn next_validation_row<I, Key, Value>(
    rows: &mut I,
    operation: &'static str,
) -> Result<Option<(Key, Value)>, RocksDbWalletError>
where
    I: Iterator<Item = Result<(Key, Value), rust_rocksdb::Error>>,
{
    rows.next()
        .transpose()
        .map_err(|source| RocksDbWalletError::rocksdb(operation, source))
}

fn increment_validation_count(
    count: u64,
    overflow_reason: &'static str,
) -> Result<u64, RocksDbWalletError> {
    count
        .checked_add(1)
        .ok_or(RocksDbWalletError::AdmissionChanged {
            reason: overflow_reason,
        })
}

fn validate_reorg_undo_rows(
    bounded_open: &BoundedRocksDbOpen,
    digest: &mut WalletProjectionDigestBuilder,
    evidence: &WalletProjectionReadyEvidence,
    expected: &mut ExpectedReorgUndoSuffix,
    context: PrimaryValidationContext<'_>,
) -> Result<(), RocksDbWalletError> {
    let family = column_family(bounded_open, REORG_UNDO_COLUMN_FAMILY)?;
    let settled_tip = evidence.settled_tip;
    let mut next_block = evidence.source_position.tip;
    let mut next_digest = evidence.source_sequence_digest;
    let mut count = 0;
    let mut digest_batcher = WalletProjectionDigestBatcher::new();
    for row in
        bounded_open
            .db
            .iterator_cf_opt(&family, validation_read_options(), IteratorMode::End)
    {
        check_build_cancelled(context.progress)?;
        let (key, encoded) = row
            .map_err(|source| RocksDbWalletError::rocksdb("reorg undo validation scan", source))?;
        let undo = WalletReorgUndo::decode(&key, &encoded)?;
        if undo.block != next_block
            || undo.block.height <= settled_tip.height
            || context.unsettled_hashes.get(&undo.block.height) != Some(&undo.block.hash)
        {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "reorg undo rows are not the exact contiguous READY suffix",
            });
        }
        if undo.source_sequence_digest_after != next_digest {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "reorg undo rows have disconnected source sequence digests",
            });
        }
        validate_undo_effects(expected, context, &undo)?;
        digest_batcher.push(digest, WalletProjectionRowFamily::ReorgUndo, &key, &encoded)?;
        count = increment_validation_count(count, "reorg undo row count overflow")?;
        next_block = BlockId::new(
            BlockHeight::new(undo.block.height.value() - 1),
            undo.parent_hash,
        );
        next_digest = undo.source_sequence_digest_before;
    }
    digest_batcher.flush(digest);
    if count != evidence.row_counts.reorg_undo_count || next_block != settled_tip {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "reorg undo rows do not chain from the READY settled tip",
        });
    }
    Ok(())
}

fn validate_undo_effects(
    expected: &mut ExpectedReorgUndoSuffix,
    context: PrimaryValidationContext<'_>,
    undo: &WalletReorgUndo,
) -> Result<(), RocksDbWalletError> {
    let effects = expected
        .undo_by_height
        .get(&undo.block.height.value())
        .ok_or(RocksDbWalletError::AdmissionChanged {
            reason: "reorg undo row falls outside the reconstructed suffix",
        })?;
    let same_block_spends = effects.spent_outpoints.iter().filter(|key| {
        undo.displaced_outputs
            .binary_search_by_key(*key, |output| WalletOutpointKey::new(output.outpoint))
            .is_err()
    });
    let mut created_count = 0;
    if !effects
        .created_outpoints
        .iter()
        .chain(same_block_spends)
        .all(|key| {
            created_count += 1;
            undo.created_outpoints.binary_search(key).is_ok()
        })
        || created_count != undo.created_outpoints.len()
        || !undo
            .address_transaction_keys
            .iter()
            .eq(effects.address_transaction_keys.iter())
        || undo.displaced_outputs.iter().any(|output| {
            !effects
                .spent_outpoints
                .contains(&WalletOutpointKey::new(output.outpoint))
        })
    {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "reorg undo row differs from reconstructed wallet block effects",
        });
    }

    // Walking backward lets a later spend supply its creator's output to the
    // earlier block even though the primary spent row carries only spend coordinates.
    for output in &undo.displaced_outputs {
        let created_height = output.created_at.block_height;
        require_retained_height(created_height, context.retained_heights)?;
        if let Some(hash) = context.unsettled_hashes.get(&created_height) {
            expected.observe_created(output.outpoint, BlockId::new(created_height, *hash))?;
        }
    }
    Ok(())
}

pub(crate) fn column_family<'db>(
    bounded_open: &'db BoundedRocksDbOpen,
    name: &'static str,
) -> Result<Arc<BoundColumnFamily<'db>>, RocksDbWalletError> {
    bounded_open
        .db
        .cf_handle(name)
        .ok_or(RocksDbWalletError::ColumnFamilyUnavailable { name })
}

fn validation_read_options() -> ReadOptions {
    let mut options = ReadOptions::default();
    // Validation scans cross address prefixes, so they never consult the
    // address families' prefix filters.
    options.set_total_order_seek(true);
    options.fill_cache(false);
    options.set_readahead_size(2 * 1024 * 1024);
    options
}

#[cfg(test)]
mod tests {
    use std::{
        error::Error,
        sync::{Arc, atomic::AtomicU64},
    };

    use rust_rocksdb::statistics::Ticker;
    use tempfile::TempDir;
    use zinder_canonical_facts::{
        CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
    };
    use zinder_core::wire::UtxoSetCommitmentElement;
    use zinder_core::{
        BlockHash, BlockHeight, BlockId, ChainEpochId, TransactionId, TransparentInputKind,
        TransparentLock,
    };
    use zinder_wallet_projection::TransparentUtxoSetCommitment;
    use zinder_wallet_projection::{
        WalletProjectionDigest, WalletProjectionFamilyRowCounts, WalletProjectionSourcePosition,
        WalletTransactionPosition,
    };

    use super::*;

    const TEST_VALIDATION_SORT_MEMORY_BYTES: u64 = 16 * 1024 * 1024;
    const TEST_VALIDATION_TEMPORARY_FILE_BYTES: u64 = 256 * 1024 * 1024;
    const TEST_VALIDATION_REORG_UNDO_BYTES: u64 = 16 * 1024 * 1024;

    /// A wallet secondary may share its block cache with other wallet
    /// secondaries, so no data family erases the blocks of a file it drops.
    #[test]
    fn data_families_keep_the_blocks_of_dropped_table_files() {
        let options = WalletColumnFamilyOptions::new(
            &rust_rocksdb::Cache::new_lru_cache(1024 * 1024),
            RocksDbResourceBudget::for_local_tests(),
        );
        for (name, family) in WALLET_DATA_COLUMN_FAMILIES {
            assert_eq!(
                options.for_family(family).get_uncache_aggressiveness(),
                0,
                "{name}"
            );
        }
    }

    #[test]
    fn wallet_data_families_use_expected_compression_and_bulk_options()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let family_options = WalletColumnFamilyOptions::new(
            &Cache::new_lru_cache(1024 * 1024),
            RocksDbResourceBudget::for_local_tests(),
        );
        for (name, family) in WALLET_DATA_COLUMN_FAMILIES {
            let options = family_options.for_family(family);
            let bulk_options = family_options.for_bulk_sst(family);
            if matches!(family, WalletProjectionRowFamily::BlockHashByHeight) {
                assert_eq!(
                    options.get_compression_type(),
                    Some(DBCompressionType::None),
                    "{name}"
                );
                assert_eq!(options.get_bottommost_compression_type(), None, "{name}");
                assert_eq!(
                    bulk_options.get_compression_type(),
                    Some(DBCompressionType::None),
                    "{name}"
                );
            } else {
                assert_eq!(
                    options.get_compression_type(),
                    Some(DBCompressionType::Lz4),
                    "{name}"
                );
                assert_eq!(
                    options.get_bottommost_compression_type(),
                    Some(DBCompressionType::Zstd),
                    "{name}"
                );
                assert_eq!(
                    bulk_options.get_compression_type(),
                    Some(DBCompressionType::Zstd),
                    "{name}"
                );
            }
            let mut writer = zinder_rocksdb_bulk_load::OrderedSstWriter::new(
                temporary.path(),
                name,
                bulk_options,
                1024 * 1024,
            )?;
            for index in 0_u32..512 {
                writer.put(&index.to_be_bytes(), &[0x7b; 72])?;
            }
            let sst = writer.finish()?;
            if !matches!(family, WalletProjectionRowFamily::BlockHashByHeight) {
                assert!(sst.file_bytes < 512 * 72 / 2, "{name}");
            }
        }
        Ok(())
    }

    #[test]
    fn ingestion_moves_a_familys_files_a_batch_at_a_time_and_records_each_batch()
    -> Result<(), Box<dyn Error>> {
        let temporary = TempDir::new()?;
        let builder = fresh_builder(
            temporary.path().join("wallet"),
            Network::ZcashRegtest,
            source_position(),
            1,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let staging = temporary.path().join("staging");
        fs::create_dir(&staging)?;
        let options = builder.column_family_options();
        let mut writer = zinder_rocksdb_bulk_load::OrderedSstWriter::new(
            &staging,
            "block-hash",
            options.for_bulk_sst(WalletProjectionRowFamily::BlockHashByHeight),
            64,
        )?;
        let row_count = 40_u32;
        for height in 0..row_count {
            writer.put(&height.to_be_bytes(), &[0x5a; 64])?;
        }
        let files = writer.finish()?;
        let file_count = files.paths.len();
        assert!(
            file_count > 2 * SST_FILES_PER_INGESTION,
            "{file_count} files"
        );
        let records = Arc::new(AtomicU64::new(0));
        let progress = {
            let records = Arc::clone(&records);
            BuildProgress::observed_by(move |_| {
                records.fetch_add(1, Ordering::Relaxed);
            })
        };

        ingest_projection_families(
            builder.test_bounded_open(),
            vec![crate::projection_load::PreparedWalletColumnFamily {
                name: BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY,
                paths: files.paths,
            }],
            Some(&progress),
        )?;

        assert_eq!(
            records.load(Ordering::Relaxed),
            u64::try_from(file_count.div_ceil(SST_FILES_PER_INGESTION))?
        );
        let family = column_family(
            builder.test_bounded_open(),
            BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY,
        )?;
        let ingested = builder
            .test_bounded_open()
            .db
            .iterator_cf(&family, IteratorMode::Start)
            .map(|row| row.map(|(key, _)| key))
            .collect::<Result<Vec<_>, _>>()?;
        let expected = (0..row_count)
            .map(|height| height.to_be_bytes().to_vec().into_boxed_slice())
            .collect::<Vec<_>>();
        assert_eq!(ingested, expected);
        Ok(())
    }

    const fn validation_config() -> WalletColdValidationConfig<'static> {
        WalletColdValidationConfig {
            max_accounted_reorg_undo_bytes: TEST_VALIDATION_REORG_UNDO_BYTES,
            family_scan_ranges: NonZeroU32::MIN.saturating_add(1),
            min_rows_per_scan_range: NonZeroU64::MIN,
            progress: None,
        }
    }

    /// Key-range counts the readback tests cover: one range, two, and enough
    /// to put most fixture rows in ranges of their own.
    const PRIMARY_OUTPUT_SCAN_RANGES: [u32; 4] = [1, 2, 8, 64];

    fn validation_config_with_ranges(
        ranges: u32,
    ) -> Result<WalletColdValidationConfig<'static>, Box<dyn std::error::Error>> {
        Ok(WalletColdValidationConfig {
            family_scan_ranges: NonZeroU32::new(ranges).ok_or("zero scan ranges")?,
            ..validation_config()
        })
    }

    fn semantic_validation_config(staging_path: &Path) -> WalletRecoveryAdmissionConfig<'_> {
        WalletRecoveryAdmissionConfig {
            resource_budget: test_budget(),
            staging_path,
            max_sort_memory_bytes_per_sorter: TEST_VALIDATION_SORT_MEMORY_BYTES,
            max_temporary_file_bytes_per_sorter: TEST_VALIDATION_TEMPORARY_FILE_BYTES,
            max_accounted_reorg_undo_bytes: TEST_VALIDATION_REORG_UNDO_BYTES,
        }
    }

    #[derive(Clone)]
    struct FixtureSpentOutput {
        output: WalletUnspentOutput,
        spent_at: WalletTransactionPosition,
        input_index: u32,
    }

    impl FixtureSpentOutput {
        const fn new(
            output: WalletUnspentOutput,
            spent_at: WalletTransactionPosition,
            input_index: u32,
        ) -> Self {
            Self {
                output,
                spent_at,
                input_index,
            }
        }

        fn encode_value(&self) -> Vec<u8> {
            WalletSpentOutput::new(
                self.spent_at,
                TransparentInputKind::Script,
                self.input_index,
            )
            .encode_value()
        }
    }

    struct SemanticValidationFixture {
        supported_reorg_depth: u32,
        unspent_outputs: Vec<(WalletOutpointKey, WalletUnspentOutput)>,
        unspent_output_by_address: Vec<WalletAddressUnspentOutputKey>,
        spent_outputs: Vec<(WalletOutpointKey, FixtureSpentOutput)>,
        address_transactions: Vec<WalletAddressTransaction>,
        address_balances: Vec<WalletAddressBalance>,
        reorg_undo: Vec<WalletReorgUndo>,
        block_hashes: Vec<WalletBlockHash>,
        row_counts: WalletProjectionFamilyRowCounts,
        projection_digest: WalletProjectionDigest,
    }

    fn load_semantic_validation_fixture(
        builder: &RocksDbWalletBuilder,
        fixture: &SemanticValidationFixture,
    ) -> Result<(), RocksDbWalletError> {
        let mut batch = WriteBatch::default();
        let unspent_family = column_family(
            &builder.bounded_open,
            TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY,
        )?;
        for (key, output) in &fixture.unspent_outputs {
            batch.put_cf(&unspent_family, key.as_bytes(), output.encode_value()?);
        }
        let address_index_family = column_family(
            &builder.bounded_open,
            TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
        )?;
        for key in &fixture.unspent_output_by_address {
            batch.put_cf(&address_index_family, key.as_bytes(), []);
        }
        let spent_family = column_family(
            &builder.bounded_open,
            TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY,
        )?;
        for (key, output) in &fixture.spent_outputs {
            batch.put_cf(&spent_family, key.as_bytes(), output.encode_value());
        }
        let address_transaction_family = column_family(
            &builder.bounded_open,
            TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY,
        )?;
        for transaction in &fixture.address_transactions {
            batch.put_cf(
                &address_transaction_family,
                transaction.key.as_bytes(),
                transaction.encode_value(),
            );
        }
        let balance_family = column_family(
            &builder.bounded_open,
            TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY,
        )?;
        for balance in &fixture.address_balances {
            batch.put_cf(
                &balance_family,
                balance.encode_key(),
                balance.encode_value(),
            );
        }
        let undo_family = column_family(&builder.bounded_open, REORG_UNDO_COLUMN_FAMILY)?;
        for undo in &fixture.reorg_undo {
            batch.put_cf(&undo_family, undo.encode_key(), undo.encode_value()?);
        }
        let block_hash_family =
            column_family(&builder.bounded_open, BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?;
        for block_hash in &fixture.block_hashes {
            batch.put_cf(
                &block_hash_family,
                block_hash.encode_key(),
                block_hash.encode_value(),
            );
        }
        let mut write_options = WriteOptions::default();
        write_options.disable_wal(true);
        builder
            .bounded_open
            .db
            .write_opt(&batch, &write_options)
            .map_err(|source| RocksDbWalletError::rocksdb("semantic validation fixture", source))
    }

    fn source_position() -> WalletProjectionSourcePosition {
        WalletProjectionSourcePosition::new(
            ChainEpochId::new(1),
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x11; 32])),
            1,
        )
    }

    fn settled_tip() -> BlockId {
        BlockId::new(BlockHeight::new(0), Network::ZcashRegtest.genesis_hash())
    }

    fn source_identity() -> WalletCanonicalSourceIdentity {
        WalletCanonicalSourceIdentity::new(
            source_position(),
            CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                1,
                [0x77; 32],
            ),
            source_position().tip,
        )
    }

    fn valid_reorg_undo(block: BlockId) -> WalletReorgUndo {
        WalletReorgUndo {
            block,
            parent_hash: Network::ZcashRegtest.genesis_hash(),
            source_sequence_digest_before:
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                    0,
                    [0x76; 32],
                ),
            source_sequence_digest_after: source_identity().source_sequence_digest(),
            created_outpoints: Vec::new(),
            displaced_outputs: Vec::new(),
            address_transaction_keys: Vec::new(),
        }
    }

    fn fresh_builder(
        path: impl AsRef<Path>,
        network: Network,
        _target_source_position: WalletProjectionSourcePosition,
        supported_reorg_depth: u32,
        resource_budget: RocksDbResourceBudget,
    ) -> Result<RocksDbWalletBuilder, RocksDbWalletError> {
        let build_store = RocksDbWalletBuildStore::create_fresh(
            path,
            network,
            WalletProjectionBuildPlan::new(source_identity().settled_tip()),
            supported_reorg_depth,
            resource_budget,
        )?;
        RocksDbWalletBuilder::create_fresh(build_store)
    }

    fn sample_output(
        transaction_byte: u8,
        value_zat: u64,
    ) -> Result<WalletUnspentOutput, zinder_wallet_projection::WalletProjectionContractError> {
        let transaction_id = TransactionId::from_bytes([transaction_byte; 32]);
        WalletUnspentOutput::new(
            TransparentOutPoint::new(transaction_id, 0),
            TransparentLock::script([0x51, transaction_byte]),
            value_zat,
            WalletTransactionPosition::new(transaction_id, 0, source_position().tip),
        )
    }

    fn expected_address_transactions(
        unspent: &WalletUnspentOutput,
        spent: Option<&FixtureSpentOutput>,
    ) -> Vec<WalletAddressTransaction> {
        let mut positions = vec![(unspent.lock_hash(), unspent.created_at)];
        if let Some(spent) = spent {
            positions.push((spent.output.lock_hash(), spent.output.created_at));
            positions.push((spent.output.lock_hash(), spent.spent_at));
        }
        let mut transactions = positions
            .into_iter()
            .map(|(lock_hash, position)| {
                let key = WalletAddressTransactionKey::new(
                    lock_hash,
                    position.block.height,
                    position.tx_index_in_block,
                );
                WalletAddressTransaction::new(key, position.transaction_id, position.block.hash)
            })
            .collect::<Vec<_>>();
        transactions.sort_unstable_by_key(|transaction| transaction.key);
        transactions.dedup_by_key(|transaction| transaction.key);
        transactions
    }

    fn projection_evidence(
        unspent: &WalletUnspentOutput,
        spent: &FixtureSpentOutput,
        balance: WalletAddressBalance,
    ) -> Result<
        (
            zinder_wallet_projection::WalletProjectionAccumulator,
            WalletProjectionDigest,
        ),
        zinder_wallet_projection::WalletProjectionContractError,
    > {
        let mut digest = WalletProjectionDigestBuilder::new();
        let unspent_key = WalletOutpointKey::new(unspent.outpoint);
        digest.append_row(
            WalletProjectionRowFamily::TransparentUnspentOutput,
            unspent_key.as_bytes(),
            &unspent.encode_value()?,
        )?;
        let address_key = WalletAddressUnspentOutputKey::new(unspent);
        digest.append_row(
            WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
            address_key.as_bytes(),
            &[],
        )?;
        let spent_key = WalletOutpointKey::new(spent.output.outpoint);
        digest.append_row(
            WalletProjectionRowFamily::TransparentSpentOutput,
            spent_key.as_bytes(),
            &spent.encode_value(),
        )?;
        let address_transactions = expected_address_transactions(unspent, Some(spent));
        for transaction in address_transactions {
            digest.append_row(
                WalletProjectionRowFamily::TransparentAddressTransaction,
                transaction.key.as_bytes(),
                &transaction.encode_value(),
            )?;
        }
        digest.append_row(
            WalletProjectionRowFamily::TransparentAddressBalance,
            &balance.encode_key(),
            &balance.encode_value(),
        )?;
        let tip_hash = WalletBlockHash::new(source_position().tip);
        digest.append_row(
            WalletProjectionRowFamily::BlockHashByHeight,
            &tip_hash.encode_key(),
            &tip_hash.encode_value(),
        )?;
        Ok(digest.finish_with_accumulator())
    }

    fn ready_evidence(
        network: Network,
        unspent: &WalletUnspentOutput,
        spent: &FixtureSpentOutput,
        balance: WalletAddressBalance,
    ) -> Result<
        WalletProjectionReadyEvidence,
        zinder_wallet_projection::WalletProjectionContractError,
    > {
        let mut commitment = TransparentUtxoSetCommitment::empty();
        commitment.insert(&UtxoSetCommitmentElement {
            network_id: network.id(),
            outpoint: unspent.outpoint,
            value_zat: unspent.value_zat,
            lock: (&unspent.lock).into(),
            block_height: unspent.created_at.block.height,
        });
        let (projection_accumulator, projection_digest) =
            projection_evidence(unspent, spent, balance)?;
        Ok(WalletProjectionReadyEvidence {
            source_position: source_position(),
            source_sequence_digest:
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                    1,
                    [0x77; 32],
                ),
            settled_tip: source_position().tip,
            projection_digest,
            projection_accumulator,
            row_counts: WalletProjectionFamilyRowCounts {
                transparent_unspent_output_count: 1,
                transparent_unspent_output_by_address_count: 1,
                transparent_spent_output_count: 1,
                transparent_address_transaction_count: 3,
                transparent_address_balance_count: 1,
                reorg_undo_count: 0,
                block_hash_by_height_count: 1,
            },
            utxo_summary: WalletUtxoSetSummary {
                utxo_count: 1,
                total_value_zat: unspent.value_zat,
                commitment,
            },
        })
    }

    fn semantic_validation_fixture(
        network: Network,
        unspent: &WalletUnspentOutput,
        spent: &FixtureSpentOutput,
        balance: WalletAddressBalance,
    ) -> Result<SemanticValidationFixture, zinder_wallet_projection::WalletProjectionContractError>
    {
        let evidence = ready_evidence(network, unspent, spent, balance)?;
        Ok(SemanticValidationFixture {
            supported_reorg_depth: 0,
            unspent_outputs: vec![(WalletOutpointKey::new(unspent.outpoint), unspent.clone())],
            unspent_output_by_address: vec![WalletAddressUnspentOutputKey::new(unspent)],
            spent_outputs: vec![(WalletOutpointKey::new(spent.output.outpoint), spent.clone())],
            address_transactions: expected_address_transactions(unspent, Some(spent)),
            address_balances: vec![balance],
            reorg_undo: Vec::new(),
            block_hashes: vec![WalletBlockHash::new(source_position().tip)],
            row_counts: evidence.row_counts,
            projection_digest: evidence.projection_digest,
        })
    }

    fn zero_value_ready_evidence(
        network: Network,
        unspent: &WalletUnspentOutput,
    ) -> Result<
        WalletProjectionReadyEvidence,
        zinder_wallet_projection::WalletProjectionContractError,
    > {
        let unspent_key = WalletOutpointKey::new(unspent.outpoint);
        let address_key = WalletAddressUnspentOutputKey::new(unspent);
        let mut digest = WalletProjectionDigestBuilder::new();
        digest.append_row(
            WalletProjectionRowFamily::TransparentUnspentOutput,
            unspent_key.as_bytes(),
            &unspent.encode_value()?,
        )?;
        digest.append_row(
            WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
            address_key.as_bytes(),
            &[],
        )?;
        let address_transactions = expected_address_transactions(unspent, None);
        for transaction in address_transactions {
            digest.append_row(
                WalletProjectionRowFamily::TransparentAddressTransaction,
                transaction.key.as_bytes(),
                &transaction.encode_value(),
            )?;
        }
        let tip_hash = WalletBlockHash::new(source_position().tip);
        digest.append_row(
            WalletProjectionRowFamily::BlockHashByHeight,
            &tip_hash.encode_key(),
            &tip_hash.encode_value(),
        )?;

        let mut commitment = TransparentUtxoSetCommitment::empty();
        commitment.insert(&UtxoSetCommitmentElement {
            network_id: network.id(),
            outpoint: unspent.outpoint,
            value_zat: 0,
            lock: (&unspent.lock).into(),
            block_height: unspent.created_at.block.height,
        });
        let (projection_accumulator, projection_digest) = digest.finish_with_accumulator();
        Ok(WalletProjectionReadyEvidence {
            source_position: source_position(),
            source_sequence_digest: source_identity().source_sequence_digest(),
            settled_tip: source_position().tip,
            projection_digest,
            projection_accumulator,
            row_counts: WalletProjectionFamilyRowCounts {
                transparent_unspent_output_count: 1,
                transparent_unspent_output_by_address_count: 1,
                transparent_spent_output_count: 0,
                transparent_address_transaction_count: 1,
                transparent_address_balance_count: 0,
                reorg_undo_count: 0,
                block_hash_by_height_count: 1,
            },
            utxo_summary: WalletUtxoSetSummary {
                utxo_count: 1,
                total_value_zat: 0,
                commitment,
            },
        })
    }

    fn zero_value_semantic_validation_fixture(
        network: Network,
        unspent: &WalletUnspentOutput,
    ) -> Result<SemanticValidationFixture, zinder_wallet_projection::WalletProjectionContractError>
    {
        let evidence = zero_value_ready_evidence(network, unspent)?;
        Ok(SemanticValidationFixture {
            supported_reorg_depth: 0,
            unspent_outputs: vec![(WalletOutpointKey::new(unspent.outpoint), unspent.clone())],
            unspent_output_by_address: vec![WalletAddressUnspentOutputKey::new(unspent)],
            spent_outputs: Vec::new(),
            address_transactions: expected_address_transactions(unspent, None),
            address_balances: Vec::new(),
            reorg_undo: Vec::new(),
            block_hashes: vec![WalletBlockHash::new(source_position().tip)],
            row_counts: evidence.row_counts,
            projection_digest: evidence.projection_digest,
        })
    }

    #[derive(Clone, Copy, Debug)]
    enum SemanticTamper {
        OrphanAddressIndex,
        MissingAddressIndex,
        OverlappingOutputState,
        OutOfRangeBlockHeight,
        IncorrectBalance,
        IncorrectUndo,
    }

    impl SemanticTamper {
        /// Tampering that only changes an address-ordered family so that it
        /// disagrees with the primary output rows while its rows, counts, and
        /// the READY digest stay mutually consistent. Digest readback cannot
        /// see this; semantic re-derivation can.
        const fn is_visible_only_to_semantic_rederivation(self) -> bool {
            matches!(self, Self::OrphanAddressIndex)
        }

        const fn expected_reason(self) -> &'static str {
            match self {
                Self::OrphanAddressIndex | Self::MissingAddressIndex => {
                    "address unspent index does not exactly cover every primary unspent output"
                }
                Self::OverlappingOutputState => {
                    "one outpoint appears in both unspent and spent output families"
                }
                Self::OutOfRangeBlockHeight => {
                    "output references block height outside retained block hash table"
                }
                Self::IncorrectBalance => {
                    "address balance rows differ from indexed unspent-output sums"
                }
                Self::IncorrectUndo => {
                    "reorg undo row differs from reconstructed wallet block effects"
                }
            }
        }
    }

    fn refresh_prepared_evidence(
        prepared: &mut SemanticValidationFixture,
        evidence: &mut WalletProjectionReadyEvidence,
    ) -> Result<(), zinder_wallet_projection::WalletProjectionContractError> {
        let mut digest = WalletProjectionDigestBuilder::new();
        for (key, output) in &prepared.unspent_outputs {
            digest.append_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                key.as_bytes(),
                &output.encode_value()?,
            )?;
        }
        for key in &prepared.unspent_output_by_address {
            digest.append_row(
                WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
                key.as_bytes(),
                &[],
            )?;
        }
        for (key, spent) in &prepared.spent_outputs {
            digest.append_row(
                WalletProjectionRowFamily::TransparentSpentOutput,
                key.as_bytes(),
                &spent.encode_value(),
            )?;
        }
        for transaction in &prepared.address_transactions {
            digest.append_row(
                WalletProjectionRowFamily::TransparentAddressTransaction,
                transaction.key.as_bytes(),
                &transaction.encode_value(),
            )?;
        }
        for balance in &prepared.address_balances {
            digest.append_row(
                WalletProjectionRowFamily::TransparentAddressBalance,
                &balance.encode_key(),
                &balance.encode_value(),
            )?;
        }
        for undo in &prepared.reorg_undo {
            digest.append_row(
                WalletProjectionRowFamily::ReorgUndo,
                &undo.encode_key(),
                &undo.encode_value()?,
            )?;
        }
        for block_hash in &prepared.block_hashes {
            digest.append_row(
                WalletProjectionRowFamily::BlockHashByHeight,
                &block_hash.encode_key(),
                &block_hash.encode_value(),
            )?;
        }
        prepared.row_counts = digest.row_counts();
        let (projection_accumulator, projection_digest) = digest.finish_with_accumulator();
        prepared.projection_digest = projection_digest;
        evidence.row_counts = prepared.row_counts;
        evidence.projection_digest = prepared.projection_digest;
        evidence.projection_accumulator = projection_accumulator;
        Ok(())
    }

    fn apply_semantic_tamper(
        tamper: SemanticTamper,
        prepared: &mut SemanticValidationFixture,
        evidence: &mut WalletProjectionReadyEvidence,
    ) -> Result<(), Box<dyn std::error::Error>> {
        match tamper {
            SemanticTamper::OrphanAddressIndex => {
                let orphan = sample_output(0x99, 1)?;
                prepared.unspent_output_by_address =
                    vec![WalletAddressUnspentOutputKey::new(&orphan)];
            }
            SemanticTamper::MissingAddressIndex => {
                prepared.unspent_output_by_address.clear();
            }
            SemanticTamper::OverlappingOutputState => {
                let output = prepared.unspent_outputs[0].1.clone();
                let spent = FixtureSpentOutput::new(
                    output.clone(),
                    WalletTransactionPosition::new(
                        TransactionId::from_bytes([0x55; 32]),
                        1,
                        output.created_at.block,
                    ),
                    0,
                );
                prepared
                    .spent_outputs
                    .push((WalletOutpointKey::new(output.outpoint), spent));
                prepared.spent_outputs.sort_unstable_by_key(|(key, _)| *key);
            }
            SemanticTamper::OutOfRangeBlockHeight => {
                let spent = prepared.spent_outputs[0].1.clone();
                prepared.spent_outputs[0].1 = FixtureSpentOutput::new(
                    spent.output,
                    WalletTransactionPosition::new(
                        spent.spent_at.transaction_id,
                        spent.spent_at.tx_index_in_block,
                        BlockId::new(BlockHeight::new(99), BlockHash::from_bytes([0xaa; 32])),
                    ),
                    spent.input_index,
                );
            }
            SemanticTamper::IncorrectBalance => {
                prepared.address_balances[0].balance_zat = prepared.address_balances[0]
                    .balance_zat
                    .checked_add(1)
                    .ok_or("test balance overflow")?;
            }
            SemanticTamper::IncorrectUndo => {
                prepared.supported_reorg_depth = 1;
                prepared.reorg_undo = vec![valid_reorg_undo(source_position().tip)];
                evidence.settled_tip = settled_tip();
            }
        }
        refresh_prepared_evidence(prepared, evidence)?;
        Ok(())
    }

    #[test]
    fn building_store_refuses_ready_admission_and_nonfresh_reuse()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let path = temporary.path().join("wallet");
        assert!(!crate::RocksDbWalletSecondary::primary_is_ready(
            &path,
            Network::ZcashRegtest,
        )?);
        let builder = fresh_builder(
            &path,
            Network::ZcashRegtest,
            source_position(),
            0,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert!(path.join("CURRENT").is_file());
        assert!(!crate::RocksDbWalletSecondary::primary_is_ready(
            &path,
            Network::ZcashRegtest,
        )?);
        drop(builder);

        assert!(matches!(
            fresh_builder(
                &path,
                Network::ZcashRegtest,
                source_position(),
                0,
                RocksDbResourceBudget::for_local_tests(),
            ),
            Err(RocksDbWalletError::PathNotFresh { .. })
        ));
        assert!(matches!(
            RocksDbWalletStore::open_ready(
                &path,
                Network::ZcashRegtest,
                source_identity(),
                RocksDbResourceBudget::for_local_tests(),
            ),
            Err(RocksDbWalletError::StoreNotReady { .. })
        ));
        Ok(())
    }

    fn create_test_build_store(path: &Path) -> Result<RocksDbWalletBuildStore, RocksDbWalletError> {
        RocksDbWalletBuildStore::create_fresh(
            path,
            Network::ZcashRegtest,
            WalletProjectionBuildPlan::new(source_identity().settled_tip()),
            0,
            RocksDbResourceBudget::for_local_tests(),
        )
    }

    #[cfg(unix)]
    const BUILD_STORE_CREATION_CRASH_CHILD: &str = "store::tests::build_store_creation_crash_child";

    #[test]
    fn build_store_creation_crash_child() -> Result<(), Box<dyn std::error::Error>> {
        let Some(child) = zinder_testkit::process_crash::crash_child() else {
            return Ok(());
        };
        create_test_build_store(&child.store_path().join("wallet"))?;
        Err("build-store creation returned without reaching its crash point".into())
    }

    #[cfg(unix)]
    #[test]
    fn interrupted_build_store_creation_leaves_the_wallet_path_absent_across_process_abort()
    -> Result<(), Box<dyn std::error::Error>> {
        for crash_point in [
            "wallet_projection.build_store.after_initialization_directory",
            "wallet_projection.build_store.before_wallet_path_rename",
        ] {
            let temporary = TempDir::new()?;
            let wallet_path = temporary.path().join("wallet");
            zinder_testkit::process_crash::run_crash_child(
                BUILD_STORE_CREATION_CRASH_CHILD,
                temporary.path(),
                crash_point,
            )?;

            assert!(!wallet_path.exists(), "{crash_point} exposed a wallet path");
            assert!(crate::build::store_initialization_path(&wallet_path).is_dir());
            assert!(matches!(
                create_test_build_store(&wallet_path),
                Err(RocksDbWalletError::PathNotFresh { .. })
            ));
            let build_lock = WalletBuildLock::acquire(&wallet_path)?;
            crate::build::remove_abandoned_build_paths(&wallet_path, &build_lock)?;
            drop(create_test_build_store(&wallet_path)?);
            drop(RocksDbWalletBuildStore::open(
                &wallet_path,
                Network::ZcashRegtest,
                RocksDbResourceBudget::for_local_tests(),
            )?);
        }
        Ok(())
    }

    #[test]
    fn resuming_a_mounted_wallet_path_without_a_ready_wallet_is_refused_unchanged()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let root = fs::canonicalize(temporary.path())?;
        let empty_volume = root.join("empty-volume");
        fs::create_dir(&empty_volume)?;
        let unfinished_build = root.join("unfinished-build");
        drop(create_test_build_store(&unfinished_build)?);
        let entries_before = crate::mount_root::entry_names(&root)?;

        for wallet_path in [&empty_volume, &unfinished_build] {
            assert!(matches!(
                RocksDbWalletStore::open_resumable_with(
                    wallet_path,
                    Network::ZcashRegtest,
                    RocksDbResourceBudget::for_local_tests(),
                    &crate::mount_root::SimulatedMount::Separate(wallet_path.clone()),
                ),
                Err(RocksDbWalletError::WalletPathIsMountPoint { .. })
            ));
        }
        assert_eq!(crate::mount_root::entry_names(&root)?, entries_before);
        assert!(crate::mount_root::entry_names(&empty_volume)?.is_empty());
        drop(RocksDbWalletBuildStore::open(
            &unfinished_build,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?);
        Ok(())
    }

    #[test]
    fn resuming_a_fresh_mounted_volume_with_lost_and_found_is_refused_unchanged()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let root = fs::canonicalize(temporary.path())?;
        let fresh_volume = root.join("fresh-volume");
        fs::create_dir_all(fresh_volume.join("lost+found"))?;
        let open = |mounts: &crate::mount_root::SimulatedMount| {
            RocksDbWalletStore::open_resumable_with(
                &fresh_volume,
                Network::ZcashRegtest,
                RocksDbResourceBudget::for_local_tests(),
                mounts,
            )
        };

        let refusal = open(&crate::mount_root::SimulatedMount::Separate(
            fresh_volume.clone(),
        ));
        assert!(
            matches!(
                refusal,
                Err(RocksDbWalletError::WalletPathIsMountPoint { .. })
            ),
            "{:?}",
            refusal.err()
        );
        assert_eq!(
            crate::mount_root::entry_names(&fresh_volume)?,
            [std::ffi::OsString::from("lost+found")].into()
        );
        // The same directory under a mounted parent keeps its own refusal.
        assert!(matches!(
            open(&crate::mount_root::SimulatedMount::Separate(root)),
            Err(RocksDbWalletError::SchemaAdmission(_))
        ));
        Ok(())
    }

    #[test]
    fn a_running_build_of_the_path_refuses_discard_for_any_owner()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let wallet_path = temporary.path().join("wallet");
        drop(create_test_build_store(&wallet_path)?);
        let open_build = || {
            RocksDbWalletBuildStore::open(
                &wallet_path,
                Network::ZcashRegtest,
                RocksDbResourceBudget::for_local_tests(),
            )
        };
        let running_build = WalletBuildLock::acquire(&wallet_path)?;

        assert!(matches!(
            open_build()?.discard_unpublished(),
            Err(RocksDbWalletError::WalletBuildInProgress { .. })
        ));
        assert!(wallet_path.exists());
        drop(running_build);
        open_build()?.discard_unpublished()?;
        assert!(!wallet_path.exists());
        Ok(())
    }

    fn admission_reason<Admitted>(
        result: Result<Admitted, RocksDbWalletError>,
    ) -> Result<&'static str, Box<dyn std::error::Error>> {
        match result {
            Ok(_) => Err("tampered wallet store was admitted".into()),
            Err(RocksDbWalletError::AdmissionChanged { reason }) => Ok(reason),
            Err(error) => Err(std::io::Error::other(error.to_string()).into()),
        }
    }

    #[test]
    fn cold_semantic_rederivation_rejects_cross_family_tampering_with_matching_digest()
    -> Result<(), Box<dyn std::error::Error>> {
        for (index, tamper) in [
            SemanticTamper::OrphanAddressIndex,
            SemanticTamper::MissingAddressIndex,
            SemanticTamper::OverlappingOutputState,
            SemanticTamper::OutOfRangeBlockHeight,
            SemanticTamper::IncorrectBalance,
            SemanticTamper::IncorrectUndo,
        ]
        .into_iter()
        .enumerate()
        {
            let temporary = TempDir::new()?;
            let network = Network::ZcashRegtest;
            let unspent = sample_output(0x22, 12_345)?;
            let spent_source = sample_output(0x33, 45_678)?;
            let spent = FixtureSpentOutput::new(
                spent_source,
                WalletTransactionPosition::new(
                    TransactionId::from_bytes([0x44; 32]),
                    1,
                    source_position().tip,
                ),
                0,
            );
            let balance = WalletAddressBalance {
                lock_hash: unspent.lock_hash(),
                balance_zat: unspent.value_zat,
            };
            let mut prepared = semantic_validation_fixture(network, &unspent, &spent, balance)?;
            let mut evidence = ready_evidence(network, &unspent, &spent, balance)?;
            apply_semantic_tamper(tamper, &mut prepared, &mut evidence)?;
            let path = temporary.path().join(format!("wallet-{index}"));
            let builder = fresh_builder(
                path,
                network,
                source_position(),
                prepared.supported_reorg_depth,
                RocksDbResourceBudget::for_local_tests(),
            )?;
            load_semantic_validation_fixture(&builder, &prepared)?;
            let (cold, _) = builder.reopen_for_validation()?;

            let semantic = validate_ready_rows_by_semantic_rederivation(
                &cold.bounded_open,
                network,
                &evidence,
                semantic_validation_config(temporary.path()),
            );
            assert_eq!(admission_reason(semantic)?, tamper.expected_reason());

            for ranges in PRIMARY_OUTPUT_SCAN_RANGES {
                let readback = validate_ready_rows_by_readback(
                    &cold.bounded_open,
                    network,
                    &evidence,
                    validation_config_with_ranges(ranges)?,
                );
                if tamper.is_visible_only_to_semantic_rederivation() {
                    readback?;
                } else {
                    assert_eq!(
                        admission_reason(readback)?,
                        tamper.expected_reason(),
                        "{tamper:?} with {ranges} ranges"
                    );
                }
            }
        }
        Ok(())
    }

    /// Builds a store with several addresses, shared transactions, and a mix of
    /// unspent and spent outputs, plus the exact READY evidence of its rows.
    fn multi_address_fixture(
        retain_tip_undo: bool,
    ) -> Result<
        (SemanticValidationFixture, WalletProjectionReadyEvidence),
        Box<dyn std::error::Error>,
    > {
        let transaction_ids = (0u8..40)
            .map(|index| TransactionId::from_bytes([index + 1; 32]))
            .collect::<Vec<_>>();
        fixture_for_transactions(retain_tip_undo, &transaction_ids)
    }

    #[allow(
        clippy::too_many_lines,
        reason = "one fixture keeps every derived family and the READY evidence visibly consistent"
    )]
    /// Builds a valid store over `transaction_ids`: every fourth transaction
    /// has two outputs, and the first output of every third is spent.
    fn fixture_for_transactions(
        retain_tip_undo: bool,
        transaction_ids: &[TransactionId],
    ) -> Result<
        (SemanticValidationFixture, WalletProjectionReadyEvidence),
        Box<dyn std::error::Error>,
    > {
        let tip = source_position().tip;
        let mut unspent_outputs = Vec::new();
        let mut spent_outputs = Vec::new();
        let mut address_transactions = Vec::new();
        let mut balance_by_address = BTreeMap::<TransparentLockHash, u64>::new();
        let mut commitment = TransparentUtxoSetCommitment::empty();
        let mut total_value_zat = 0u64;
        for (index, transaction_id) in transaction_ids.iter().copied().enumerate() {
            let index = u32::try_from(index)?;
            let address_byte = u8::try_from(index % 5 + 1)?;
            let script = [0x51, address_byte];
            let address = TransparentLockHash::of_script_pub_key(&script);
            let created_at = WalletTransactionPosition::new(transaction_id, index, tip);
            let output_count = if index % 4 == 0 { 2 } else { 1 };
            for output_index in 0..output_count {
                let output = WalletUnspentOutput::new(
                    TransparentOutPoint::new(transaction_id, output_index),
                    TransparentLock::script(script),
                    1_000 + u64::from(index) + u64::from(output_index),
                    created_at,
                )?;
                let outpoint_key = WalletOutpointKey::new(output.outpoint);
                if index % 3 == 0 && output_index == 0 {
                    let spent = FixtureSpentOutput::new(
                        output.clone(),
                        WalletTransactionPosition::new(
                            TransactionId::from_bytes(spending_transaction_bytes(index)),
                            index + 100,
                            tip,
                        ),
                        0,
                    );
                    address_transactions
                        .extend(expected_address_transactions(&output, Some(&spent)));
                    spent_outputs.push((outpoint_key, spent));
                } else {
                    address_transactions.extend(expected_address_transactions(&output, None));
                    commitment.insert(&UtxoSetCommitmentElement {
                        network_id: Network::ZcashRegtest.id(),
                        outpoint: output.outpoint,
                        value_zat: output.value_zat,
                        lock: (&output.lock).into(),
                        block_height: output.created_at.block.height,
                    });
                    total_value_zat += output.value_zat;
                    *balance_by_address.entry(address).or_default() += output.value_zat;
                    unspent_outputs.push((outpoint_key, output));
                }
            }
        }
        unspent_outputs.sort_unstable_by_key(|(key, _)| *key);
        spent_outputs.sort_unstable_by_key(|(key, _)| *key);
        address_transactions.sort_unstable_by_key(|transaction| transaction.key);
        address_transactions.dedup_by_key(|transaction| transaction.key);
        let mut unspent_output_by_address = unspent_outputs
            .iter()
            .map(|(_, output)| WalletAddressUnspentOutputKey::new(output))
            .collect::<Vec<_>>();
        unspent_output_by_address.sort_unstable_by_key(|key| *key.as_bytes());
        let address_balances = balance_by_address
            .into_iter()
            .map(|(lock_hash, balance_zat)| WalletAddressBalance {
                lock_hash,
                balance_zat,
            })
            .collect::<Vec<_>>();
        let mut evidence = WalletProjectionReadyEvidence {
            source_position: source_position(),
            source_sequence_digest: source_identity().source_sequence_digest(),
            settled_tip: source_position().tip,
            projection_digest: WalletProjectionDigest::from_bytes([0; 32]),
            projection_accumulator: zinder_wallet_projection::WalletProjectionAccumulator::empty(),
            row_counts: WalletProjectionFamilyRowCounts::default(),
            utxo_summary: WalletUtxoSetSummary {
                utxo_count: u64::try_from(unspent_outputs.len())?,
                total_value_zat,
                commitment,
            },
        };
        let mut reorg_undo = Vec::new();
        if retain_tip_undo {
            let mut undo = valid_reorg_undo(tip);
            undo.created_outpoints = unspent_outputs
                .iter()
                .map(|(key, _)| *key)
                .chain(spent_outputs.iter().map(|(key, _)| *key))
                .collect();
            undo.created_outpoints.sort_unstable();
            undo.address_transaction_keys = address_transactions
                .iter()
                .map(|transaction| transaction.key)
                .collect();
            reorg_undo.push(undo);
            evidence.settled_tip = settled_tip();
        }
        let mut fixture = SemanticValidationFixture {
            supported_reorg_depth: u32::from(retain_tip_undo),
            unspent_outputs,
            unspent_output_by_address,
            spent_outputs,
            address_transactions,
            address_balances,
            reorg_undo,
            block_hashes: vec![WalletBlockHash::new(tip)],
            row_counts: WalletProjectionFamilyRowCounts::default(),
            projection_digest: WalletProjectionDigest::from_bytes([0; 32]),
        };
        refresh_prepared_evidence(&mut fixture, &mut evidence)?;
        Ok((fixture, evidence))
    }

    /// Spending transaction of the fixture output at `index`. Indexes that fit
    /// a byte keep the `[byte; 32]` ids the small fixtures were written with.
    fn spending_transaction_bytes(index: u32) -> [u8; 32] {
        let spending_index = index + 100;
        u8::try_from(spending_index).map_or_else(
            |_| {
                let mut bytes = [0xee; 32];
                bytes[..4].copy_from_slice(&spending_index.to_be_bytes());
                bytes
            },
            |byte| [byte; 32],
        )
    }

    fn cold_store_for(
        path: impl AsRef<Path>,
        fixture: &SemanticValidationFixture,
    ) -> Result<RocksDbWalletBuilder, Box<dyn std::error::Error>> {
        let builder = fresh_builder(
            path,
            Network::ZcashRegtest,
            source_position(),
            fixture.supported_reorg_depth,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        load_semantic_validation_fixture(&builder, fixture)?;
        Ok(builder)
    }

    #[test]
    fn cold_readback_and_semantic_rederivation_agree_on_valid_stores()
    -> Result<(), Box<dyn std::error::Error>> {
        let network = Network::ZcashRegtest;
        let unspent = sample_output(0x22, 12_345)?;
        let spent = FixtureSpentOutput::new(
            sample_output(0x33, 45_678)?,
            WalletTransactionPosition::new(
                TransactionId::from_bytes([0x44; 32]),
                1,
                source_position().tip,
            ),
            0,
        );
        let balance = WalletAddressBalance {
            lock_hash: unspent.lock_hash(),
            balance_zat: unspent.value_zat,
        };
        let small = (
            semantic_validation_fixture(network, &unspent, &spent, balance)?,
            ready_evidence(network, &unspent, &spent, balance)?,
        );
        let zero_value = (
            zero_value_semantic_validation_fixture(network, &sample_output(0x22, 0)?)?,
            zero_value_ready_evidence(network, &sample_output(0x22, 0)?)?,
        );
        for (index, (fixture, evidence)) in [
            small,
            zero_value,
            multi_address_fixture(false)?,
            multi_address_fixture(true)?,
        ]
        .into_iter()
        .enumerate()
        {
            let temporary = TempDir::new()?;
            let builder =
                cold_store_for(temporary.path().join(format!("wallet-{index}")), &fixture)?;
            let (cold, _) = builder.reopen_for_validation()?;

            validate_ready_rows_by_semantic_rederivation(
                &cold.bounded_open,
                network,
                &evidence,
                semantic_validation_config(temporary.path()),
            )?;
            let readback = validate_ready_rows_by_readback(
                &cold.bounded_open,
                network,
                &evidence,
                validation_config(),
            )?;
            assert_eq!(readback.random_read_count, 0);
            assert_eq!(
                readback.peak_accounted_reorg_undo_bytes > 0,
                !fixture.reorg_undo.is_empty()
            );
            let validated = cold.validate_rows(evidence.clone(), validation_config())?;
            if fixture.reorg_undo.is_empty() {
                let published = validated.publish_ready()?;
                assert_eq!(published.ready_evidence(), &evidence);
            }
        }
        Ok(())
    }

    #[derive(Clone, Copy, Debug)]
    enum StoredRowCorruption {
        DeleteFirst,
        FlipLastValueByte,
        InsertOrphanAddressIndex,
    }

    fn corrupt_stored_family(
        builder: &RocksDbWalletBuilder,
        family_name: &'static str,
        corruption: StoredRowCorruption,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let family = column_family(&builder.bounded_open, family_name)?;
        let db = &builder.bounded_open.db;
        if matches!(corruption, StoredRowCorruption::InsertOrphanAddressIndex) {
            let orphan = WalletAddressUnspentOutputKey::new(&sample_output(0x99, 1)?);
            db.put_cf(&family, orphan.as_bytes(), [])?;
            return Ok(());
        }
        let (key, value) = db
            .iterator_cf(&family, IteratorMode::Start)
            .next()
            .ok_or("corrupted family has no rows")??;
        match corruption {
            StoredRowCorruption::DeleteFirst => db.delete_cf(&family, &key)?,
            StoredRowCorruption::FlipLastValueByte => {
                let mut corrupted = value.to_vec();
                *corrupted.last_mut().ok_or("corrupted row has no value")? ^= 1;
                db.put_cf(&family, &key, corrupted)?;
            }
            StoredRowCorruption::InsertOrphanAddressIndex => {}
        }
        Ok(())
    }

    #[test]
    #[allow(
        clippy::too_many_lines,
        reason = "the corruption table pairs each family mutation with its exact rejection reason"
    )]
    fn cold_readback_rejects_rows_corrupted_after_construction()
    -> Result<(), Box<dyn std::error::Error>> {
        const INDEX_COVERAGE: &str =
            "address unspent index does not exactly cover every primary unspent output";
        const BALANCE_SUMS: &str = "address balance rows differ from indexed unspent-output sums";
        const BALANCE_COVERAGE: &str =
            "address balance rows do not exactly cover positive indexed addresses";
        const TRANSACTION_COVERAGE: &str =
            "address transaction row count differs from READY evidence";
        const DIGEST_MISMATCH: &str = "READY evidence differs from cold wallet rows";

        let network = Network::ZcashRegtest;
        let cases: [(&'static str, StoredRowCorruption, Option<&'static str>); 13] = [
            (
                TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY,
                StoredRowCorruption::DeleteFirst,
                Some("unspent row count differs from READY evidence"),
            ),
            (
                TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY,
                StoredRowCorruption::FlipLastValueByte,
                None,
            ),
            (
                TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY,
                StoredRowCorruption::DeleteFirst,
                Some("spent row count differs from READY evidence"),
            ),
            (
                TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY,
                StoredRowCorruption::FlipLastValueByte,
                None,
            ),
            (
                TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
                StoredRowCorruption::DeleteFirst,
                Some(INDEX_COVERAGE),
            ),
            (
                TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
                StoredRowCorruption::InsertOrphanAddressIndex,
                Some(INDEX_COVERAGE),
            ),
            (
                TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY,
                StoredRowCorruption::DeleteFirst,
                Some(TRANSACTION_COVERAGE),
            ),
            (
                TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY,
                StoredRowCorruption::FlipLastValueByte,
                Some(DIGEST_MISMATCH),
            ),
            (
                TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY,
                StoredRowCorruption::DeleteFirst,
                Some(BALANCE_COVERAGE),
            ),
            (
                TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY,
                StoredRowCorruption::FlipLastValueByte,
                Some(BALANCE_SUMS),
            ),
            (
                REORG_UNDO_COLUMN_FAMILY,
                StoredRowCorruption::FlipLastValueByte,
                None,
            ),
            (
                BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY,
                StoredRowCorruption::DeleteFirst,
                Some("block hash row count differs from READY evidence"),
            ),
            (
                BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY,
                StoredRowCorruption::FlipLastValueByte,
                Some("block hash row count or tip differs from READY evidence"),
            ),
        ];
        for (index, (family_name, corruption, expected_reason)) in cases.into_iter().enumerate() {
            let temporary = TempDir::new()?;
            let (fixture, evidence) = multi_address_fixture(true)?;
            let builder =
                cold_store_for(temporary.path().join(format!("wallet-{index}")), &fixture)?;
            corrupt_stored_family(&builder, family_name, corruption)?;
            let (cold, _) = builder.reopen_for_validation()?;

            let semantic = validate_ready_rows_by_semantic_rederivation(
                &cold.bounded_open,
                network,
                &evidence,
                semantic_validation_config(temporary.path()),
            );
            assert!(
                semantic.is_err(),
                "semantic re-derivation admitted {family_name} {corruption:?}"
            );
            for ranges in PRIMARY_OUTPUT_SCAN_RANGES {
                let readback = validate_ready_rows_by_readback(
                    &cold.bounded_open,
                    network,
                    &evidence,
                    validation_config_with_ranges(ranges)?,
                );
                match expected_reason {
                    Some(reason) => assert_eq!(
                        admission_reason(readback)?,
                        reason,
                        "{family_name} {corruption:?} with {ranges} ranges"
                    ),
                    None => assert!(
                        readback.is_err(),
                        "digest readback admitted {family_name} {corruption:?} with {ranges} ranges"
                    ),
                }
            }
        }
        Ok(())
    }

    #[test]
    fn a_refused_range_thread_fails_validation_with_a_typed_error()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let (fixture, evidence) = multi_address_fixture(true)?;
        let builder = cold_store_for(temporary.path().join("wallet"), &fixture)?;
        let (cold, _) = builder.reopen_for_validation()?;
        // The two address-family threads start first; the fifth start is the
        // third primary range thread.
        for refused_start in [2, 4] {
            REFUSED_VALIDATION_THREAD.set(Some(refused_start));
            let refused = validate_ready_rows_by_readback(
                &cold.bounded_open,
                Network::ZcashRegtest,
                &evidence,
                validation_config_with_ranges(8)?,
            );
            REFUSED_VALIDATION_THREAD.set(None);
            assert!(
                matches!(
                    refused,
                    Err(RocksDbWalletError::ColdValidationThreadUnavailable { .. })
                ),
                "refused start {refused_start}"
            );
        }
        validate_ready_rows_by_readback(
            &cold.bounded_open,
            Network::ZcashRegtest,
            &evidence,
            validation_config_with_ranges(8)?,
        )?;
        Ok(())
    }

    /// Transaction ids whose outpoint keys sit at the ends of the key space
    /// and just below, at, and above the two-range split and the first
    /// eight-range split.
    fn split_boundary_transactions() -> Vec<TransactionId> {
        let mut ids = Vec::new();
        for (prefix, fill) in [
            ([0x00, 0x00], 0x00),
            ([0x1f, 0xff], 0xff),
            ([0x20, 0x00], 0x00),
            ([0x20, 0x00], 0x01),
            ([0x7f, 0xff], 0xff),
            ([0x7f, 0xff], 0xfe),
            ([0x80, 0x00], 0x01),
            ([0x80, 0x00], 0x00),
            ([0x80, 0x01], 0x00),
            ([0xff, 0xff], 0xff),
            ([0xff, 0xff], 0xfe),
            ([0x40, 0x00], 0x00),
        ] {
            let mut id = [fill; 32];
            id[..2].copy_from_slice(&prefix);
            ids.push(TransactionId::from_bytes(id));
        }
        ids
    }

    #[test]
    fn readback_counts_every_key_at_and_around_range_splits()
    -> Result<(), Box<dyn std::error::Error>> {
        let network = Network::ZcashRegtest;
        let (fixture, evidence) = fixture_for_transactions(true, &split_boundary_transactions())?;
        assert!(fixture.spent_outputs.len() >= 3);
        assert!(fixture.unspent_outputs.len() >= 8);
        let temporary = TempDir::new()?;
        let builder = cold_store_for(temporary.path().join("wallet"), &fixture)?;
        let (cold, _) = builder.reopen_for_validation()?;
        let single = validate_ready_rows_by_readback(
            &cold.bounded_open,
            network,
            &evidence,
            validation_config_with_ranges(1)?,
        )?;
        for ranges in [2, 3, 8, 64] {
            let partitioned = validate_ready_rows_by_readback(
                &cold.bounded_open,
                network,
                &evidence,
                validation_config_with_ranges(ranges)?,
            )?;
            assert_eq!(
                partitioned.peak_accounted_reorg_undo_bytes, single.peak_accounted_reorg_undo_bytes,
                "{ranges} ranges"
            );
        }
        Ok(())
    }

    #[test]
    fn an_overlap_at_the_range_split_is_rejected_with_matching_evidence()
    -> Result<(), Box<dyn std::error::Error>> {
        let network = Network::ZcashRegtest;
        let (mut fixture, mut evidence) =
            fixture_for_transactions(false, &split_boundary_transactions())?;
        // The unspent output keyed exactly at the two-range split prefix.
        let split_key = fixture
            .unspent_outputs
            .iter()
            .position(|(key, _)| key.as_bytes().starts_with(&[0x80, 0x00, 0x00]))
            .ok_or("the fixture needs an unspent output at the split")?;
        let output = fixture.unspent_outputs[split_key].1.clone();
        let spent = FixtureSpentOutput::new(
            output.clone(),
            WalletTransactionPosition::new(
                TransactionId::from_bytes([0x55; 32]),
                u32::MAX,
                output.created_at.block,
            ),
            0,
        );
        fixture
            .spent_outputs
            .push((WalletOutpointKey::new(output.outpoint), spent));
        fixture.spent_outputs.sort_unstable_by_key(|(key, _)| *key);
        refresh_prepared_evidence(&mut fixture, &mut evidence)?;
        let temporary = TempDir::new()?;
        let builder = cold_store_for(temporary.path().join("wallet"), &fixture)?;
        let (cold, _) = builder.reopen_for_validation()?;
        for ranges in [1, 2, 8] {
            let readback = validate_ready_rows_by_readback(
                &cold.bounded_open,
                network,
                &evidence,
                validation_config_with_ranges(ranges)?,
            );
            assert_eq!(
                admission_reason(readback)?,
                "one outpoint appears in both unspent and spent output families",
                "{ranges} ranges"
            );
        }
        Ok(())
    }

    #[test]
    fn a_commitment_only_change_to_ready_evidence_is_rejected()
    -> Result<(), Box<dyn std::error::Error>> {
        let network = Network::ZcashRegtest;
        let (fixture, mut evidence) =
            fixture_for_transactions(false, &split_boundary_transactions())?;
        let mut altered = evidence.utxo_summary.commitment.accumulator().to_vec();
        altered[2047] ^= 1;
        evidence.utxo_summary.commitment = TransparentUtxoSetCommitment::from_parts(
            evidence.utxo_summary.commitment.scheme(),
            &altered,
        )
        .ok_or("the altered commitment keeps its length")?;
        let temporary = TempDir::new()?;
        let builder = cold_store_for(temporary.path().join("wallet"), &fixture)?;
        let (cold, _) = builder.reopen_for_validation()?;
        for ranges in [1, 2, 8] {
            let readback = validate_ready_rows_by_readback(
                &cold.bounded_open,
                network,
                &evidence,
                validation_config_with_ranges(ranges)?,
            );
            assert_eq!(
                admission_reason(readback)?,
                "READY evidence differs from cold wallet rows",
                "{ranges} ranges"
            );
        }
        Ok(())
    }

    #[test]
    fn partitioned_readback_refuses_an_undo_suffix_over_its_budget()
    -> Result<(), Box<dyn std::error::Error>> {
        let (fixture, evidence) = multi_address_fixture(true)?;
        let temporary = TempDir::new()?;
        let builder = cold_store_for(temporary.path().join("wallet"), &fixture)?;
        let (cold, _) = builder.reopen_for_validation()?;
        // Room for the suffix entry and one key, while the ranges observe many
        // distinct created outpoints and address-history keys.
        let limit = u64::try_from(
            size_of::<(u32, ExpectedReorgUndoEffects)>() + size_of::<WalletOutpointKey>(),
        )?;
        for ranges in [1, 2, 8] {
            let readback = validate_ready_rows_by_readback(
                &cold.bounded_open,
                Network::ZcashRegtest,
                &evidence,
                WalletColdValidationConfig {
                    max_accounted_reorg_undo_bytes: limit,
                    ..validation_config_with_ranges(ranges)?
                },
            );
            assert!(
                matches!(
                    readback,
                    Err(RocksDbWalletError::AccountedReorgUndoMemoryLimit { limit_bytes, .. })
                        if limit_bytes == limit
                ),
                "{ranges} ranges"
            );
        }
        Ok(())
    }

    #[test]
    fn scan_ranges_are_capped_by_the_maximum_and_the_row_count() {
        let primary_ranges = |requested: u32, primary_rows: u64, min_rows: u64| {
            let config = WalletColdValidationConfig {
                max_accounted_reorg_undo_bytes: TEST_VALIDATION_REORG_UNDO_BYTES,
                family_scan_ranges: NonZeroU32::new(requested).unwrap_or(NonZeroU32::MIN),
                min_rows_per_scan_range: NonZeroU64::new(min_rows).unwrap_or(NonZeroU64::MIN),
                progress: None,
            };
            let counts = WalletProjectionFamilyRowCounts {
                transparent_unspent_output_count: primary_rows / 2,
                transparent_spent_output_count: primary_rows - primary_rows / 2,
                ..WalletProjectionFamilyRowCounts::default()
            };
            primary_output_scan_range_count(&config, &counts).get()
        };
        let address_tx_ranges = |requested: u32, address_tx_rows: u64, min_rows: u64| {
            let config = WalletColdValidationConfig {
                max_accounted_reorg_undo_bytes: TEST_VALIDATION_REORG_UNDO_BYTES,
                family_scan_ranges: NonZeroU32::new(requested).unwrap_or(NonZeroU32::MIN),
                min_rows_per_scan_range: NonZeroU64::new(min_rows).unwrap_or(NonZeroU64::MIN),
                progress: None,
            };
            let counts = WalletProjectionFamilyRowCounts {
                transparent_address_transaction_count: address_tx_rows,
                ..WalletProjectionFamilyRowCounts::default()
            };
            address_transaction_scan_range_count(&config, &counts).get()
        };
        let production = MIN_ROWS_PER_SCAN_RANGE.get();
        assert_eq!(primary_ranges(4, 17_086_503, production), 4);
        assert_eq!(primary_ranges(64, 10, production), 1);
        assert_eq!(primary_ranges(64, 0, production), 1);
        assert_eq!(primary_ranges(64, 3 * production, production), 3);
        assert_eq!(primary_ranges(64, u64::MAX, production), 64);
        assert_eq!(
            primary_ranges(u32::MAX, u64::MAX, 1),
            crate::MAX_ACCUMULATOR_HASHING_WORKERS
        );
        assert_eq!(primary_ranges(8, 3, 1), 3);
        assert_eq!(address_tx_ranges(4, 290_117_445, production), 4);
        assert_eq!(address_tx_ranges(64, 10, production), 1);
        assert_eq!(address_tx_ranges(64, 0, production), 1);
        assert_eq!(address_tx_ranges(64, 3 * production, production), 3);
        assert_eq!(
            address_tx_ranges(u32::MAX, u64::MAX, 1),
            crate::MAX_ACCUMULATOR_HASHING_WORKERS
        );
        assert_eq!(address_tx_ranges(8, 3, 1), 3);
    }

    fn test_budget() -> RocksDbResourceBudget {
        RocksDbResourceBudget::for_local_tests()
    }

    #[test]
    fn hash_prefix_key_ranges_cover_the_key_space_once() -> Result<(), Box<dyn std::error::Error>> {
        for count in [1, 2, 3, 7, 64, 65_536, 70_000] {
            let ranges = hash_prefix_key_ranges(NonZeroU32::new(count).ok_or("zero ranges")?);
            assert_eq!(ranges.len(), usize::try_from(count.min(65_536))?);
            assert_eq!(ranges.first().and_then(|range| range.lower), None);
            assert_eq!(ranges.last().and_then(|range| range.upper), None);
            for pair in ranges.windows(2) {
                let [current, next] = pair else {
                    return Err("windows of two".into());
                };
                assert!(current.upper.is_some(), "{count} ranges");
                assert_eq!(current.upper, next.lower, "{count} ranges");
                if let (Some(lower), Some(upper)) = (current.lower, current.upper) {
                    assert!(lower < upper, "{count} ranges");
                }
            }
        }
        assert_eq!(
            hash_prefix_key_ranges(NonZeroU32::MIN.saturating_add(1)),
            vec![
                HashPrefixKeyRange {
                    lower: None,
                    upper: Some([0x80, 0x00]),
                },
                HashPrefixKeyRange {
                    lower: Some([0x80, 0x00]),
                    upper: None,
                },
            ]
        );
        Ok(())
    }

    fn read_back_address_transaction_rows(
        bounded_open: &BoundedRocksDbOpen,
        expected_count: u64,
        retained_heights: BlockHeightRange,
        ranges: NonZeroU32,
        progress: Option<&BuildProgress<'_>>,
    ) -> Result<WalletProjectionDigestBuilder, RocksDbWalletError> {
        read_back_address_transaction_rows_with_undo(
            bounded_open,
            expected_count,
            ranges,
            PrimaryValidationContext {
                retained_heights,
                unsettled_hashes: &BTreeMap::new(),
                progress,
            },
            &SharedExpectedReorgUndoSuffix::new(ExpectedReorgUndoSuffix::new(settled_tip(), 0, 0)?),
        )
    }

    #[test]
    fn address_transaction_readback_refuses_heights_outside_the_retained_range()
    -> Result<(), Box<dyn Error>> {
        let temporary = TempDir::new()?;
        let builder = RocksDbWalletBuilder::create_fresh(create_test_build_store(
            &temporary.path().join("wallet"),
        )?)?;
        let family = column_family(
            &builder.bounded_open,
            TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY,
        )?;
        let retained = BlockHeight::new(2);
        for height in [BlockHeight::new(1), BlockHeight::new(3)] {
            let row = WalletAddressTransaction {
                key: WalletAddressTransactionKey::new(
                    TransparentLockHash::from_bytes([0x11; 32]),
                    height,
                    0,
                ),
                transaction_id: TransactionId::from_bytes([0x22; 32]),
                block_hash: BlockHash::from_bytes([0x33; 32]),
            };
            builder
                .bounded_open
                .db
                .put_cf(&family, row.key.as_bytes(), row.encode_value())?;
            assert!(matches!(
                read_back_address_transaction_rows(
                    &builder.bounded_open,
                    1,
                    BlockHeightRange::inclusive(retained, retained),
                    NonZeroU32::MIN,
                    None,
                ),
                Err(RocksDbWalletError::AdmissionChanged {
                    reason: "address transaction references block height outside retained block hash table",
                })
            ));
            builder
                .bounded_open
                .db
                .delete_cf(&family, row.key.as_bytes())?;
        }
        Ok(())
    }

    #[test]
    fn primary_output_scan_stops_before_counting_rows_after_a_sibling_failure()
    -> Result<(), Box<dyn Error>> {
        let temporary = TempDir::new()?;
        let builder = RocksDbWalletBuilder::create_fresh(create_test_build_store(
            &temporary.path().join("wallet"),
        )?)?;
        let output = sample_output(0x22, 100)?;
        let family = column_family(
            &builder.bounded_open,
            TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY,
        )?;
        let key = WalletOutpointKey::new(output.outpoint);
        builder
            .bounded_open
            .db
            .put_cf(&family, key.as_bytes(), output.encode_value()?)?;

        let height = output.created_at.block.height;
        let stop = AtomicBool::new(true);
        let scanned = scan_primary_output_range(
            &builder.bounded_open,
            Network::ZcashRegtest,
            PrimaryScanRange {
                keys: &HashPrefixKeyRange::ALL,
                stop: Some(&stop),
                context: PrimaryValidationContext {
                    retained_heights: BlockHeightRange::inclusive(height, height),
                    unsettled_hashes: &BTreeMap::new(),
                    progress: None,
                },
            },
            None,
            &SharedExpectedReorgUndoSuffix::new(ExpectedReorgUndoSuffix::new(settled_tip(), 0, 0)?),
        )?;
        assert!(scanned.is_none());
        Ok(())
    }

    #[test]
    fn a_refused_address_transaction_range_thread_fails_validation_with_a_typed_error()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let (fixture, evidence) = multi_address_fixture(true)?;
        let builder = cold_store_for(temporary.path().join("wallet"), &fixture)?;
        let (cold, _) = builder.reopen_for_validation()?;
        let expected_count = evidence.row_counts.transparent_address_transaction_count;
        let retained_heights =
            BlockHeightRange::inclusive(source_position().tip.height, source_position().tip.height);
        let eight = NonZeroU32::new(8).ok_or("zero scan ranges")?;
        for refused_start in [0, 2, 6] {
            REFUSED_VALIDATION_THREAD.set(Some(refused_start));
            let refused = read_back_address_transaction_rows(
                &cold.bounded_open,
                expected_count,
                retained_heights,
                eight,
                None,
            );
            REFUSED_VALIDATION_THREAD.set(None);
            assert!(
                matches!(
                    refused,
                    Err(RocksDbWalletError::ColdValidationThreadUnavailable { .. })
                ),
                "refused start {refused_start}"
            );
        }
        let digest = read_back_address_transaction_rows(
            &cold.bounded_open,
            expected_count,
            retained_heights,
            eight,
            None,
        )?;
        assert_eq!(
            digest.row_counts().transparent_address_transaction_count,
            expected_count
        );
        Ok(())
    }

    /// Address-transaction rows placed at the ends of the address-hash key
    /// space and just below, at, and above the two-range and eight-range splits.
    fn split_boundary_address_transactions() -> Vec<WalletAddressTransaction> {
        let tip = source_position().tip;
        [
            ([0x00, 0x00], 0x00),
            ([0x1f, 0xff], 0xff),
            ([0x20, 0x00], 0x00),
            ([0x20, 0x00], 0x01),
            ([0x7f, 0xff], 0xff),
            ([0x7f, 0xff], 0xfe),
            ([0x80, 0x00], 0x00),
            ([0x80, 0x00], 0x01),
            ([0x80, 0x01], 0x00),
            ([0xff, 0xff], 0xfe),
            ([0xff, 0xff], 0xff),
            ([0x40, 0x00], 0x00),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (prefix, fill))| {
            let mut hash = [fill; 32];
            hash[..2].copy_from_slice(&prefix);
            let tx_index = u32::try_from(index).unwrap_or(u32::MAX);
            WalletAddressTransaction {
                key: WalletAddressTransactionKey::new(
                    TransparentLockHash::from_bytes(hash),
                    tip.height,
                    tx_index,
                ),
                transaction_id: TransactionId::from_bytes(hash),
                block_hash: tip.hash,
            }
        })
        .collect()
    }

    #[test]
    fn readback_counts_every_address_transaction_at_and_around_range_splits()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut fixture, mut evidence) = multi_address_fixture(false)?;
        fixture.address_transactions = split_boundary_address_transactions();
        fixture
            .address_transactions
            .sort_unstable_by_key(|row| *row.key.as_bytes());
        refresh_prepared_evidence(&mut fixture, &mut evidence)?;
        let temporary = TempDir::new()?;
        let builder = cold_store_for(temporary.path().join("wallet"), &fixture)?;
        let (cold, _) = builder.reopen_for_validation()?;
        let expected_count = evidence.row_counts.transparent_address_transaction_count;
        let retained_heights =
            BlockHeightRange::inclusive(source_position().tip.height, source_position().tip.height);
        let single = read_back_address_transaction_rows(
            &cold.bounded_open,
            expected_count,
            retained_heights,
            NonZeroU32::MIN,
            None,
        )?;
        for ranges in [2, 3, 8, 64] {
            let partitioned = read_back_address_transaction_rows(
                &cold.bounded_open,
                expected_count,
                retained_heights,
                NonZeroU32::new(ranges).ok_or("zero ranges")?,
                None,
            )?;
            assert_eq!(partitioned.row_counts(), single.row_counts(), "{ranges}");
            assert_eq!(partitioned.accumulator(), single.accumulator(), "{ranges}");
            validate_ready_rows_by_readback(
                &cold.bounded_open,
                Network::ZcashRegtest,
                &evidence,
                validation_config_with_ranges(ranges)?,
            )?;
        }
        // Row-count mismatch must be caught for every range count.
        for ranges in [1, 2, 8] {
            let wrong_count = read_back_address_transaction_rows(
                &cold.bounded_open,
                expected_count.saturating_add(1),
                retained_heights,
                NonZeroU32::new(ranges).ok_or("zero ranges")?,
                None,
            );
            assert_eq!(
                admission_reason(wrong_count)?,
                "address transaction row count differs from READY evidence",
                "{ranges} ranges"
            );
        }
        Ok(())
    }

    #[test]
    fn a_corrupt_address_transaction_at_the_range_split_is_rejected()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut fixture, mut evidence) = multi_address_fixture(false)?;
        fixture.address_transactions = split_boundary_address_transactions();
        fixture
            .address_transactions
            .sort_unstable_by_key(|row| *row.key.as_bytes());
        refresh_prepared_evidence(&mut fixture, &mut evidence)?;
        let split_key = fixture
            .address_transactions
            .iter()
            .find(|row| row.key.as_bytes().starts_with(&[0x80, 0x00, 0x00]))
            .ok_or("the fixture needs an address transaction at the split")?
            .key;
        let temporary = TempDir::new()?;
        let builder = cold_store_for(temporary.path().join("wallet"), &fixture)?;
        {
            let family = column_family(
                &builder.bounded_open,
                TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY,
            )?;
            builder
                .bounded_open
                .db
                .put_cf(&family, split_key.as_bytes(), [0xFF_u8; 3])
                .map_err(|source| RocksDbWalletError::rocksdb("corrupt split row", source))?;
        }
        let (cold, _) = builder.reopen_for_validation()?;
        for ranges in [1, 2, 8] {
            let readback = validate_ready_rows_by_readback(
                &cold.bounded_open,
                Network::ZcashRegtest,
                &evidence,
                validation_config_with_ranges(ranges)?,
            );
            assert!(
                matches!(readback, Err(RocksDbWalletError::Contract(_))),
                "{ranges} ranges: {readback:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn partitioned_readback_matches_one_range_on_valid_stores()
    -> Result<(), Box<dyn std::error::Error>> {
        let network = Network::ZcashRegtest;
        for retain_tip_undo in [false, true] {
            let temporary = TempDir::new()?;
            let (fixture, evidence) = multi_address_fixture(retain_tip_undo)?;
            let builder = cold_store_for(temporary.path().join("wallet"), &fixture)?;
            let (cold, _) = builder.reopen_for_validation()?;
            let single = validate_ready_rows_by_readback(
                &cold.bounded_open,
                network,
                &evidence,
                validation_config_with_ranges(1)?,
            )?;
            assert_eq!(single.peak_accounted_reorg_undo_bytes > 0, retain_tip_undo);
            for ranges in [2, 3, 8, 64, 256] {
                let partitioned = validate_ready_rows_by_readback(
                    &cold.bounded_open,
                    network,
                    &evidence,
                    validation_config_with_ranges(ranges)?,
                )?;
                assert_eq!(
                    partitioned.peak_accounted_reorg_undo_bytes,
                    single.peak_accounted_reorg_undo_bytes,
                    "{ranges} ranges"
                );
                assert_eq!(partitioned.random_read_count, 0);
            }
        }
        Ok(())
    }

    #[test]
    fn shared_undo_suffix_admits_each_key_once_across_scans()
    -> Result<(), Box<dyn std::error::Error>> {
        let admitted_bytes = size_of::<(u32, ExpectedReorgUndoEffects)>()
            .checked_add(size_of::<WalletOutpointKey>())
            .ok_or("test reorg undo memory overflow")?;
        let memory_limit = u64::try_from(admitted_bytes)?;
        let shared = SharedExpectedReorgUndoSuffix::new(ExpectedReorgUndoSuffix::new(
            settled_tip(),
            1,
            memory_limit,
        )?);
        let output = sample_output(0x22, 12_345)?;
        let unsettled_hashes =
            BTreeMap::from([(source_position().tip.height, source_position().tip.hash)]);
        std::thread::scope(|scope| {
            let observers = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        shared.observe_created(
                            output.outpoint,
                            output.created_at.block.height,
                            &unsettled_hashes,
                        )
                    })
                })
                .collect::<Vec<_>>();
            observers
                .into_iter()
                .map(|observer| {
                    observer
                        .join()
                        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                })
                .collect::<Result<Vec<_>, _>>()
        })?;
        let outside = sample_output(0x23, 1)?;
        let mut outside = outside;
        outside.created_at =
            WalletTransactionPosition::new(outside.created_at.transaction_id, 0, settled_tip());
        shared.observe_created(
            outside.outpoint,
            outside.created_at.block.height,
            &unsettled_hashes,
        )?;

        let suffix = shared.into_inner();
        let undo = suffix
            .undo_by_height
            .get(&source_position().tip.height.value())
            .ok_or("test undo suffix disappeared")?;
        assert_eq!(undo.created_outpoints.len(), 1);
        assert_eq!(suffix.memory.current, memory_limit);
        assert_eq!(suffix.memory.peak, memory_limit);
        Ok(())
    }

    #[test]
    fn reorg_undo_memory_admission_precedes_set_insertion() -> Result<(), Box<dyn std::error::Error>>
    {
        let admitted_bytes = size_of::<(u32, ExpectedReorgUndoEffects)>();
        let memory_limit = u64::try_from(admitted_bytes)?;
        let mut suffix = ExpectedReorgUndoSuffix::new(settled_tip(), 1, memory_limit)?;
        let output = sample_output(0x22, 12_345)?;

        assert!(matches!(
            suffix.observe_created(output.outpoint, output.created_at.block),
            Err(RocksDbWalletError::AccountedReorgUndoMemoryLimit { .. })
        ));
        let undo = suffix
            .undo_by_height
            .get(&source_position().tip.height.value())
            .ok_or("test undo suffix disappeared")?;
        assert!(undo.created_outpoints.is_empty());
        Ok(())
    }

    #[test]
    fn duplicate_reorg_undo_keys_need_no_additional_admission()
    -> Result<(), Box<dyn std::error::Error>> {
        let admitted_bytes = size_of::<(u32, ExpectedReorgUndoEffects)>()
            .checked_add(size_of::<WalletOutpointKey>())
            .ok_or("test reorg undo memory overflow")?;
        let memory_limit = u64::try_from(admitted_bytes)?;
        let mut suffix = ExpectedReorgUndoSuffix::new(settled_tip(), 1, memory_limit)?;
        let output = sample_output(0x22, 12_345)?;

        suffix.observe_created(output.outpoint, output.created_at.block)?;
        suffix.observe_created(output.outpoint, output.created_at.block)?;

        let undo = suffix
            .undo_by_height
            .get(&source_position().tip.height.value())
            .ok_or("test undo suffix disappeared")?;
        assert_eq!(undo.created_outpoints.len(), 1);
        assert_eq!(suffix.memory.current, memory_limit);
        assert_eq!(suffix.memory.peak, memory_limit);
        Ok(())
    }

    #[test]
    fn cold_validation_refuses_before_crossing_its_accounted_memory_limit()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let network = Network::ZcashRegtest;
        let unspent = sample_output(0x22, 12_345)?;
        let spent_source = sample_output(0x33, 45_678)?;
        let spent = FixtureSpentOutput::new(
            spent_source,
            WalletTransactionPosition::new(
                TransactionId::from_bytes([0x44; 32]),
                1,
                source_position().tip,
            ),
            0,
        );
        let balance = WalletAddressBalance {
            lock_hash: unspent.lock_hash(),
            balance_zat: unspent.value_zat,
        };
        let mut prepared = semantic_validation_fixture(network, &unspent, &spent, balance)?;
        let mut evidence = ready_evidence(network, &unspent, &spent, balance)?;
        prepared.supported_reorg_depth = 1;
        prepared.reorg_undo = vec![valid_reorg_undo(source_position().tip)];
        evidence.settled_tip = settled_tip();
        refresh_prepared_evidence(&mut prepared, &mut evidence)?;
        let builder = fresh_builder(
            temporary.path().join("wallet"),
            network,
            source_position(),
            1,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        load_semantic_validation_fixture(&builder, &prepared)?;

        let mut config = validation_config();
        config.max_accounted_reorg_undo_bytes = 0;
        assert!(matches!(
            builder
                .reopen_for_validation()?
                .0
                .validate_rows(evidence, config),
            Err(RocksDbWalletError::AccountedReorgUndoMemoryLimit { .. })
        ));
        Ok(())
    }

    #[test]
    fn ready_store_serves_exact_version_two_rows() -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let path = temporary.path().join("wallet");
        let network = Network::ZcashRegtest;
        let unspent = sample_output(0x22, 12_345)?;
        let spent_source = sample_output(0x33, 45_678)?;
        let spent = FixtureSpentOutput::new(
            spent_source,
            WalletTransactionPosition::new(
                TransactionId::from_bytes([0x44; 32]),
                1,
                source_position().tip,
            ),
            0,
        );
        let balance = WalletAddressBalance {
            lock_hash: unspent.lock_hash(),
            balance_zat: unspent.value_zat,
        };
        let builder = fresh_builder(
            &path,
            network,
            source_position(),
            0,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let prepared = semantic_validation_fixture(network, &unspent, &spent, balance)?;
        load_semantic_validation_fixture(&builder, &prepared)?;
        let evidence = ready_evidence(network, &unspent, &spent, balance)?;
        let store = builder
            .reopen_for_validation()?
            .0
            .validate_rows(evidence.clone(), validation_config())?
            .publish_ready()?;

        assert!(crate::RocksDbWalletSecondary::primary_is_ready(
            &path, network,
        )?);
        assert!(matches!(
            crate::RocksDbWalletSecondary::primary_is_ready(&path, Network::ZcashMainnet),
            Err(RocksDbWalletError::NetworkMismatch { .. })
        ));
        assert_eq!(store.ready_evidence(), &evidence);
        assert_eq!(
            store.find_unspent_output(unspent.outpoint)?,
            Some(unspent.clone())
        );
        assert_eq!(
            store.find_spent_output(spent.output.outpoint)?,
            Some(WalletSpentOutput::new(
                spent.spent_at,
                TransparentInputKind::Script,
                spent.input_index
            ))
        );
        assert_eq!(
            store.address_balance(unspent.lock_hash())?,
            unspent.value_zat
        );
        assert_eq!(store.utxo_summary(), &evidence.utxo_summary);
        drop(store);

        let reopened = RocksDbWalletStore::open_ready(
            &path,
            network,
            source_identity(),
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(reopened.ready_evidence(), &evidence);
        Ok(())
    }

    #[test]
    fn recovery_cold_admission_requires_ready_rows_to_match_persisted_evidence()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let checkpoint_path = temporary.path().join("wallet-checkpoint");
        let network = Network::ZcashRegtest;
        let unspent = sample_output(0x22, 12_345)?;
        let spent_source = sample_output(0x33, 45_678)?;
        let spent = FixtureSpentOutput::new(
            spent_source,
            WalletTransactionPosition::new(
                TransactionId::from_bytes([0x44; 32]),
                1,
                source_position().tip,
            ),
            0,
        );
        let balance = WalletAddressBalance {
            lock_hash: unspent.lock_hash(),
            balance_zat: unspent.value_zat,
        };
        let source_path = temporary.path().join("wallet-source");
        let builder = fresh_builder(
            &source_path,
            network,
            source_position(),
            0,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let prepared = semantic_validation_fixture(network, &unspent, &spent, balance)?;
        load_semantic_validation_fixture(&builder, &prepared)?;
        let ready = ready_evidence(network, &unspent, &spent, balance)?;
        drop(
            builder
                .reopen_for_validation()?
                .0
                .validate_rows(ready, validation_config())?
                .publish_ready()?,
        );
        let mut owner = RocksDbWalletStore::open_ready_for_following(
            &source_path,
            network,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let checkpoint = owner
            .create_owner_checkpoint(&checkpoint_path, RocksDbResourceBudget::for_local_tests())?;
        drop(owner);

        let recovery_config = WalletRecoveryAdmissionConfig {
            resource_budget: RocksDbResourceBudget::for_local_tests(),
            staging_path: temporary.path(),
            max_sort_memory_bytes_per_sorter: TEST_VALIDATION_SORT_MEMORY_BYTES,
            max_temporary_file_bytes_per_sorter: TEST_VALIDATION_TEMPORARY_FILE_BYTES,
            max_accounted_reorg_undo_bytes: TEST_VALIDATION_REORG_UNDO_BYTES,
        };
        let admitted = RocksDbWalletFollowingStore::cold_admit_recovery_checkpoint(
            &checkpoint_path,
            network,
            recovery_config,
        )?;
        assert_eq!(admitted, checkpoint);

        delete_recovery_address_index_row(
            &checkpoint_path,
            prepared.unspent_output_by_address[0].as_bytes(),
        )?;

        assert!(matches!(
            RocksDbWalletFollowingStore::cold_admit_recovery_checkpoint(
                &checkpoint_path,
                network,
                recovery_config,
            ),
            Err(RocksDbWalletError::AdmissionChanged {
                reason: "address unspent index does not exactly cover every primary unspent output"
            })
        ));
        Ok(())
    }

    fn delete_recovery_address_index_row(
        checkpoint_path: &Path,
        address_index_key: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary {
                path: checkpoint_path,
            },
            RocksDbResourceBudget::for_local_tests(),
            wallet_column_family_descriptors,
        )?;
        let address_index = column_family(
            &bounded_open,
            TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
        )?;
        bounded_open
            .db
            .delete_cf(&address_index, address_index_key)?;
        drop(address_index);
        Ok(())
    }

    #[test]
    fn ready_store_refuses_stale_source_position_or_digest()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let path = temporary.path().join("wallet");
        let network = Network::ZcashRegtest;
        let unspent = sample_output(0x22, 12_345)?;
        let spent_source = sample_output(0x33, 45_678)?;
        let spent = FixtureSpentOutput::new(
            spent_source,
            WalletTransactionPosition::new(
                TransactionId::from_bytes([0x44; 32]),
                1,
                source_position().tip,
            ),
            0,
        );
        let balance = WalletAddressBalance {
            lock_hash: unspent.lock_hash(),
            balance_zat: unspent.value_zat,
        };
        let builder = fresh_builder(
            &path,
            network,
            source_position(),
            0,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let prepared = semantic_validation_fixture(network, &unspent, &spent, balance)?;
        load_semantic_validation_fixture(&builder, &prepared)?;
        let evidence = ready_evidence(network, &unspent, &spent, balance)?;
        drop(
            builder
                .reopen_for_validation()?
                .0
                .validate_rows(evidence.clone(), validation_config())?
                .publish_ready()?,
        );
        let stale_position = WalletCanonicalSourceIdentity::new(
            WalletProjectionSourcePosition::new(
                ChainEpochId::new(2),
                BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([0x55; 32])),
                2,
            ),
            evidence.source_sequence_digest,
            evidence.settled_tip,
        );
        assert!(matches!(
            RocksDbWalletStore::open_ready(
                &path,
                network,
                stale_position,
                RocksDbResourceBudget::for_local_tests(),
            ),
            Err(RocksDbWalletError::CanonicalSourceMismatch { .. })
        ));
        let stale_digest = WalletCanonicalSourceIdentity::new(
            evidence.source_position,
            CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                1,
                [0x88; 32],
            ),
            evidence.settled_tip,
        );
        assert!(matches!(
            RocksDbWalletStore::open_ready(
                &path,
                network,
                stale_digest,
                RocksDbResourceBudget::for_local_tests(),
            ),
            Err(RocksDbWalletError::CanonicalSourceMismatch { .. })
        ));
        Ok(())
    }

    #[test]
    fn ready_store_retains_zero_value_utxo_without_balance_row()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let network = Network::ZcashRegtest;
        let unspent = sample_output(0x66, 0)?;
        let builder = fresh_builder(
            temporary.path().join("wallet"),
            network,
            source_position(),
            0,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let prepared = zero_value_semantic_validation_fixture(network, &unspent)?;
        load_semantic_validation_fixture(&builder, &prepared)?;
        let evidence = zero_value_ready_evidence(network, &unspent)?;
        let store = builder
            .reopen_for_validation()?
            .0
            .validate_rows(evidence.clone(), validation_config())?
            .publish_ready()?;

        assert_eq!(store.find_unspent_output(unspent.outpoint)?, Some(unspent));
        assert_eq!(
            store.address_balance(prepared.unspent_outputs[0].1.lock_hash())?,
            0
        );
        assert_eq!(evidence.row_counts.transparent_address_balance_count, 0);
        assert_eq!(store.utxo_summary().utxo_count, 1);
        Ok(())
    }

    #[test]
    fn flushed_hash_keyed_families_carry_partitioned_filters_and_the_rest_do_not()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Primary {
                path: temporary.path(),
            },
            RocksDbResourceBudget::for_local_tests(),
            wallet_column_family_descriptors,
        )?;
        bounded_open.db.put(b"control", b"row")?;
        for (name, _) in WALLET_DATA_COLUMN_FAMILIES {
            let family = column_family(&bounded_open, name)?;
            bounded_open.db.put_cf(&family, [0x5a; 36], b"row")?;
        }
        flush_wallet_rows(&bounded_open)?;

        for (name, expected_filter_entries) in [
            (TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY, Some(1)),
            (TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY, Some(2)),
            (TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY, Some(1)),
            (TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY, Some(2)),
            (TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY, None),
            (REORG_UNDO_COLUMN_FAMILY, None),
            (BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY, None),
            (DEFAULT_COLUMN_FAMILY_NAME, None),
        ] {
            let property = |field| aggregated_table_property(&bounded_open, name, field);
            assert_eq!(property("# entries")?, Some(1), "{name} was not flushed");
            if let Some(expected_entries) = expected_filter_entries {
                assert!(property("filter block size")? > Some(0), "{name}");
                assert_eq!(
                    property("# entries for filter")?,
                    Some(expected_entries),
                    "{name}"
                );
                assert!(property("# index partitions")? > Some(0), "{name}");
            } else {
                assert_eq!(property("filter block size")?, Some(0), "{name}");
                assert_eq!(property("# entries for filter")?, Some(0), "{name}");
                assert_eq!(property("# index partitions")?, None, "{name}");
            }
        }
        Ok(())
    }

    #[test]
    fn absent_spent_output_reads_stop_at_the_filter_before_any_data_block()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Primary {
                path: temporary.path(),
            },
            RocksDbResourceBudget::for_local_tests(),
            wallet_column_family_descriptors,
        )?;
        let spent_family = column_family(&bounded_open, TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY)?;
        let outpoint_key = |transaction_byte| {
            WalletOutpointKey::new(TransparentOutPoint::new(
                TransactionId::from_bytes([transaction_byte; 32]),
                0,
            ))
        };
        // The absent key sorts between the stored keys, so RocksDB cannot skip
        // the file on its key range and must consult the filter.
        for transaction_byte in [0x11, 0xee] {
            bounded_open.db.put_cf(
                &spent_family,
                outpoint_key(transaction_byte).as_bytes(),
                b"spent",
            )?;
        }
        flush_wallet_rows(&bounded_open)?;
        let statistics = &bounded_open.statistics;
        let useful_before = statistics.get_ticker_count(Ticker::BloomFilterUseful);
        let data_misses_before = statistics.get_ticker_count(Ticker::BlockCacheDataMiss);

        let observed = bounded_open
            .db
            .get_cf(&spent_family, outpoint_key(0x80).as_bytes())?;

        assert_eq!(observed, None);
        assert!(statistics.get_ticker_count(Ticker::BloomFilterUseful) > useful_before);
        assert_eq!(
            statistics.get_ticker_count(Ticker::BlockCacheDataMiss),
            data_misses_before
        );
        Ok(())
    }

    /// Reads one numeric field of the family's `rocksdb.aggregated-table-properties`.
    ///
    /// The aggregate sums the family's live SST files and never carries a
    /// filter policy name, and `# index partitions` appears only when nonzero.
    fn aggregated_table_property(
        bounded_open: &BoundedRocksDbOpen,
        family_name: &'static str,
        field: &str,
    ) -> Result<Option<u64>, Box<dyn std::error::Error>> {
        let family = column_family(bounded_open, family_name)?;
        let properties = bounded_open
            .db
            .property_value_cf(&family, "rocksdb.aggregated-table-properties")?
            .ok_or("aggregated table properties are unavailable")?;
        for entry in properties.split("; ") {
            if let Some((name, number)) = entry.split_once('=')
                && name.trim() == field
            {
                return Ok(Some(number.trim().parse()?));
            }
        }
        Ok(None)
    }

    fn publish_minimal_ready_wallet(wallet_path: &Path) -> Result<(), Box<dyn std::error::Error>> {
        let network = Network::ZcashRegtest;
        let unspent = sample_output(0x22, 12_345)?;
        let spent_source = sample_output(0x33, 45_678)?;
        let spent = FixtureSpentOutput::new(
            spent_source,
            WalletTransactionPosition::new(
                TransactionId::from_bytes([0x44; 32]),
                1,
                source_position().tip,
            ),
            0,
        );
        let balance = WalletAddressBalance {
            lock_hash: unspent.lock_hash(),
            balance_zat: unspent.value_zat,
        };
        let builder = fresh_builder(
            wallet_path,
            network,
            source_position(),
            0,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let prepared = semantic_validation_fixture(network, &unspent, &spent, balance)?;
        load_semantic_validation_fixture(&builder, &prepared)?;
        let evidence = ready_evidence(network, &unspent, &spent, balance)?;
        let ready_store = builder
            .reopen_for_validation()?
            .0
            .validate_rows(evidence, validation_config())?
            .publish_ready()?;
        drop(ready_store);
        Ok(())
    }

    fn rewrite_control_header_version(
        wallet_path: &Path,
        byte_offset: usize,
        expected_current: u16,
        replacement: u16,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path: wallet_path },
            RocksDbResourceBudget::for_local_tests(),
            wallet_column_family_descriptors,
        )?;
        let mut control_bytes = bounded_open
            .db
            .get(WALLET_STORE_CONTROL_KEY)?
            .ok_or("missing wallet store_control")?;
        let slice = control_bytes
            .get_mut(byte_offset..byte_offset + 2)
            .ok_or("control header byte offset out of range")?;
        if slice != expected_current.to_be_bytes() {
            return Err("unexpected current control header version".into());
        }
        slice.copy_from_slice(&replacement.to_be_bytes());
        bounded_open
            .db
            .put(WALLET_STORE_CONTROL_KEY, &control_bytes)?;
        Ok(())
    }

    fn assert_all_ready_entry_points_reject<F>(
        wallet_path: &Path,
        check_label: &str,
        matches_expected: F,
    ) -> Result<(), Box<dyn std::error::Error>>
    where
        F: Fn(&RocksDbWalletError) -> bool,
    {
        let network = Network::ZcashRegtest;
        let budget = RocksDbResourceBudget::for_local_tests();
        let secondary_dir = TempDir::new()?;
        let recovery_dir = TempDir::new()?;
        let recovery_config = WalletRecoveryAdmissionConfig {
            resource_budget: budget,
            staging_path: recovery_dir.path(),
            max_sort_memory_bytes_per_sorter: TEST_VALIDATION_SORT_MEMORY_BYTES,
            max_temporary_file_bytes_per_sorter: TEST_VALIDATION_TEMPORARY_FILE_BYTES,
            max_accounted_reorg_undo_bytes: TEST_VALIDATION_REORG_UNDO_BYTES,
        };
        let Err(open_err) =
            RocksDbWalletStore::open_ready(wallet_path, network, source_identity(), budget)
        else {
            return Err(format!("{check_label}: open_ready unexpectedly succeeded").into());
        };
        assert!(
            matches_expected(&open_err),
            "{check_label} open_ready: {open_err}"
        );

        let Err(follow_err) =
            RocksDbWalletStore::open_ready_for_following(wallet_path, network, budget)
        else {
            return Err(
                format!("{check_label}: open_ready_for_following unexpectedly succeeded").into(),
            );
        };
        assert!(
            matches_expected(&follow_err),
            "{check_label} following: {follow_err}"
        );

        let Err(secondary_err) = crate::RocksDbWalletSecondary::open_ready(
            wallet_path,
            secondary_dir.path(),
            network,
            budget,
        ) else {
            return Err(format!("{check_label}: secondary unexpectedly succeeded").into());
        };
        assert!(
            matches_expected(&secondary_err),
            "{check_label} secondary: {secondary_err}"
        );

        let Err(recovery_err) = RocksDbWalletFollowingStore::cold_admit_recovery_checkpoint(
            wallet_path,
            network,
            recovery_config,
        ) else {
            return Err(format!("{check_label}: recovery unexpectedly succeeded").into());
        };
        assert!(
            matches_expected(&recovery_err),
            "{check_label} recovery: {recovery_err}"
        );
        Ok(())
    }

    #[test]
    fn ready_entry_points_refuse_six_family_store_missing_block_hash_by_height()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let wallet_path = temporary.path().join("wallet-v1-families");
        publish_minimal_ready_wallet(&wallet_path)?;
        {
            let bounded_open = open_bounded_rocksdb(
                RocksDbOpenRole::ExistingPrimary { path: &wallet_path },
                RocksDbResourceBudget::for_local_tests(),
                wallet_column_family_descriptors,
            )?;
            bounded_open
                .db
                .drop_cf(BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?;
        }
        assert_all_ready_entry_points_reject(
            &wallet_path,
            "missing block_hash_by_height",
            |error| {
                matches!(
                    error,
                    RocksDbWalletError::ColumnFamilyContractMismatch { expected, observed }
                        if expected.iter().any(|name| name == BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)
                            && !observed.iter().any(|name| name == BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)
                )
            },
        )
    }

    #[test]
    fn ready_entry_points_refuse_unsupported_schema_versions()
    -> Result<(), Box<dyn std::error::Error>> {
        for unsupported_version in [
            WALLET_PROJECTION_SCHEMA_VERSION - 1,
            WALLET_PROJECTION_SCHEMA_VERSION + 1,
        ] {
            let temporary = TempDir::new()?;
            let wallet_path = temporary
                .path()
                .join(format!("wallet-schema-{unsupported_version}"));
            publish_minimal_ready_wallet(&wallet_path)?;
            rewrite_control_header_version(
                &wallet_path,
                WALLET_PROJECTION_STORE_IDENTITY.len(),
                WALLET_PROJECTION_SCHEMA_VERSION,
                unsupported_version,
            )?;
            assert_all_ready_entry_points_reject(
                &wallet_path,
                &format!("schema v{unsupported_version}"),
                |error| {
                    matches!(
                        error,
                        RocksDbWalletError::Contract(
                            zinder_wallet_projection::WalletProjectionContractError::UnsupportedWalletProjectionSchemaVersion {
                                encoded,
                                supported: WALLET_PROJECTION_SCHEMA_VERSION,
                            }
                        ) if *encoded == u64::from(unsupported_version)
                    )
                },
            )?;
        }
        Ok(())
    }

    #[test]
    fn ready_entry_points_refuse_unsupported_value_encoding_versions()
    -> Result<(), Box<dyn std::error::Error>> {
        for unsupported_version in [3_u16, 5_u16] {
            let temporary = TempDir::new()?;
            let wallet_path = temporary
                .path()
                .join(format!("wallet-encoding-{unsupported_version}"));
            publish_minimal_ready_wallet(&wallet_path)?;
            rewrite_control_header_version(
                &wallet_path,
                WALLET_PROJECTION_STORE_IDENTITY.len() + 2,
                zinder_wallet_projection::WALLET_PROJECTION_VALUE_ENCODING_VERSION,
                unsupported_version,
            )?;
            assert_all_ready_entry_points_reject(
                &wallet_path,
                &format!("value encoding v{unsupported_version}"),
                |error| {
                    matches!(
                        error,
                        RocksDbWalletError::Contract(
                            zinder_wallet_projection::WalletProjectionContractError::UnsupportedEncodedValue {
                                field: "wallet projection value encoding version",
                                encoded,
                            }
                        ) if *encoded == u64::from(unsupported_version)
                    )
                },
            )?;
        }
        Ok(())
    }

    #[test]
    fn block_hash_chunk_cache_evicts_oldest_chunk_and_resolves_multi_chunk_misses()
    -> Result<(), Box<dyn std::error::Error>> {
        let bounded = BlockHashChunkCache::with_max_chunks(1);
        let mut chunk_zero = Box::new(BlockHashChunk::empty());
        chunk_zero.insert(BlockHeight::new(1), BlockHash::from_bytes([0x11; 32]));
        bounded.insert_chunk(0, chunk_zero);
        let mut chunk_one = Box::new(BlockHashChunk::empty());
        chunk_one.insert(BlockHeight::new(129), BlockHash::from_bytes([0x22; 32]));
        bounded.insert_chunk(1, chunk_one);
        {
            let guard = bounded.state.lock();
            let (len, has_zero, has_one) = (guard.len(), guard.contains(&0), guard.contains(&1));
            drop(guard);
            assert_eq!(len, 1);
            assert!(!has_zero);
            assert!(has_one);
        }

        let two_chunks = BlockHashChunkCache::with_max_chunks(2);
        let mut c0 = Box::new(BlockHashChunk::empty());
        c0.insert(BlockHeight::new(1), BlockHash::from_bytes([0x11; 32]));
        two_chunks.insert_chunk(0, c0);
        let mut c1 = Box::new(BlockHashChunk::empty());
        c1.insert(BlockHeight::new(129), BlockHash::from_bytes([0x22; 32]));
        two_chunks.insert_chunk(1, c1);
        two_chunks.invalidate_from(BlockHeight::new(128));
        {
            let guard = two_chunks.state.lock();
            let (len, has_zero, has_one) = (guard.len(), guard.contains(&0), guard.contains(&1));
            drop(guard);
            assert!(has_zero);
            assert!(!has_one);
            assert_eq!(len, 1);
        }

        let temporary = TempDir::new()?;
        let wallet_path = temporary.path().join("wallet-cache");
        publish_minimal_ready_wallet(&wallet_path)?;
        let mut store = RocksDbWalletStore::open_ready(
            &wallet_path,
            Network::ZcashRegtest,
            source_identity(),
            RocksDbResourceBudget::for_local_tests(),
        )?;
        store.block_hash_cache = std::sync::Arc::new(BlockHashChunkCache::with_max_chunks(1));
        let extra_row = WalletBlockHash::new(BlockId::new(
            BlockHeight::new(200),
            BlockHash::from_bytes([0x77; 32]),
        ));
        {
            let family = column_family(&store.bounded_open, BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?;
            store.bounded_open.db.put_cf(
                &family,
                extra_row.encode_key(),
                extra_row.encode_value(),
            )?;
        }
        let mut resolved = [BlockHash::from_bytes([0; 32]); 2];
        let mut missing = [(1, BlockHeight::new(200)), (0, BlockHeight::new(1))];
        store.resolve_missing_block_hashes(&mut missing, |index, hash| {
            resolved[index] = hash;
        })?;
        assert_eq!(resolved[0], source_position().tip.hash);
        assert_eq!(resolved[1], extra_row.block.hash);
        assert_eq!(store.block_hash_cache.state.lock().len(), 1);
        Ok(())
    }

    #[test]
    fn block_hash_chunk_cache_evicts_least_recently_used_chunk() {
        let cache = BlockHashChunkCache::with_max_chunks(2);
        let mut chunk_a = Box::new(BlockHashChunk::empty());
        let height_a = BlockHeight::new(1);
        let hash_a = BlockHash::from_bytes([0x11; 32]);
        chunk_a.insert(height_a, hash_a);
        let mut chunk_b = Box::new(BlockHashChunk::empty());
        let height_b = BlockHeight::new(1 << BLOCK_HASH_CACHE_CHUNK_SHIFT);
        let hash_b = BlockHash::from_bytes([0x22; 32]);
        chunk_b.insert(height_b, hash_b);
        let mut chunk_c = Box::new(BlockHashChunk::empty());
        let height_c = BlockHeight::new(2 << BLOCK_HASH_CACHE_CHUNK_SHIFT);
        let hash_c = BlockHash::from_bytes([0x33; 32]);
        chunk_c.insert(height_c, hash_c);

        cache.insert_chunk(BlockHashChunk::chunk_id(height_a), chunk_a);
        cache.insert_chunk(BlockHashChunk::chunk_id(height_b), chunk_b);
        // Promote chunk A on read so chunk B becomes least recently used.
        assert_eq!(
            lookup_cached_block_hash(&mut cache.state.lock(), height_a),
            Some(hash_a)
        );
        cache.insert_chunk(BlockHashChunk::chunk_id(height_c), chunk_c);

        let mut guard = cache.state.lock();
        assert_eq!(guard.len(), 2);
        assert_eq!(lookup_cached_block_hash(&mut guard, height_a), Some(hash_a));
        assert_eq!(lookup_cached_block_hash(&mut guard, height_b), None);
        assert_eq!(lookup_cached_block_hash(&mut guard, height_c), Some(hash_c));
    }

    #[test]
    fn batched_address_balances_handles_present_absent_and_corrupt_rows()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let wallet_path = temporary.path().join("wallet-batched-balances");
        publish_minimal_ready_wallet(&wallet_path)?;
        let store = RocksDbWalletStore::open_ready(
            &wallet_path,
            Network::ZcashRegtest,
            source_identity(),
            RocksDbResourceBudget::for_local_tests(),
        )?;

        assert_eq!(store.address_balances(&[])?, Vec::<u64>::new());

        let addr_a = TransparentLockHash::from_bytes([0x11; 32]);
        let addr_b = TransparentLockHash::from_bytes([0x22; 32]);
        let addr_c = TransparentLockHash::from_bytes([0x33; 32]);
        let balance_family = column_family(
            &store.bounded_open,
            TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY,
        )?;
        let row_a = WalletAddressBalance {
            lock_hash: addr_a,
            balance_zat: 123_456,
        };
        let row_c = WalletAddressBalance {
            lock_hash: addr_c,
            balance_zat: 987_654,
        };
        store
            .bounded_open
            .db
            .put_cf(&balance_family, row_a.encode_key(), row_a.encode_value())?;
        store
            .bounded_open
            .db
            .put_cf(&balance_family, row_c.encode_key(), row_c.encode_value())?;

        assert_eq!(
            store.address_balances(&[addr_a, addr_b, addr_c, addr_a])?,
            vec![123_456, 0, 987_654, 123_456]
        );

        let corrupt_addr = TransparentLockHash::from_bytes([0x44; 32]);
        store
            .bounded_open
            .db
            .put_cf(&balance_family, corrupt_addr.as_bytes(), [0xFF; 3])?;
        assert!(store.address_balances(&[addr_a, corrupt_addr]).is_err());
        Ok(())
    }

    fn seed_spend_status_fixture(
        store: &RocksDbWalletStore,
    ) -> Result<
        ([TransparentOutPoint; 4], TransparentOutpointSpendStatus),
        Box<dyn std::error::Error>,
    > {
        use zinder_core::{TransactionId, TransparentInputKind, TransparentLock};
        use zinder_wallet_projection::WalletStoredTransactionPosition;

        let unspent = TransparentOutPoint::new(TransactionId::from_bytes([0xAA; 32]), 0);
        let unspent_row = StoredWalletUnspentOutput {
            outpoint: unspent,
            lock: TransparentLock::script(vec![0x51]),
            value_zat: 50_000,
            created_at: WalletStoredTransactionPosition {
                block_height: BlockHeight::new(999),
                transaction_id: TransactionId::from_bytes([0xAA; 32]),
                tx_index_in_block: 0,
            },
        };
        let spent = TransparentOutPoint::new(TransactionId::from_bytes([0xBB; 32]), 1);
        let spending_txid = TransactionId::from_bytes([0xCC; 32]);
        let spent_row = StoredWalletSpentOutput {
            spent_at: WalletStoredTransactionPosition {
                block_height: BlockHeight::new(1),
                transaction_id: spending_txid,
                tx_index_in_block: 2,
            },
            input_kind: TransparentInputKind::Script,
            input_index: 3,
        };
        let missing = TransparentOutPoint::new(TransactionId::from_bytes([0xDD; 32]), 0);
        let corrupt = TransparentOutPoint::new(TransactionId::from_bytes([0xEE; 32]), 0);
        let unspent_cf = column_family(
            &store.bounded_open,
            TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY,
        )?;
        let spent_cf = column_family(&store.bounded_open, TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY)?;
        store.bounded_open.db.put_cf(
            &unspent_cf,
            WalletOutpointKey::new(unspent).as_bytes(),
            unspent_row.encode_value()?,
        )?;
        store.bounded_open.db.put_cf(
            &spent_cf,
            WalletOutpointKey::new(spent).as_bytes(),
            spent_row.encode_value(),
        )?;
        store.bounded_open.db.put_cf(
            &unspent_cf,
            WalletOutpointKey::new(corrupt).as_bytes(),
            [0xFF; 2],
        )?;
        let expected_spent = TransparentOutpointSpendStatus::SpentBy {
            transaction_id: spending_txid,
            input_kind: TransparentInputKind::Script,
            input_index: 3,
            block: source_position().tip,
        };
        Ok(([unspent, spent, missing, corrupt], expected_spent))
    }

    #[test]
    fn batched_outpoint_spend_statuses_preserves_semantics_and_skips_unspent_block_hash_lookup()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let wallet_path = temporary.path().join("wallet-batched-spend-statuses");
        publish_minimal_ready_wallet(&wallet_path)?;
        let store = RocksDbWalletStore::open_ready(
            &wallet_path,
            Network::ZcashRegtest,
            source_identity(),
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(store.outpoint_spend_statuses(&[], false)?, Vec::new());

        let ([unspent, spent, missing, corrupt], expected_spent) =
            seed_spend_status_fixture(&store)?;
        assert_eq!(
            store.outpoint_spend_statuses(&[unspent, missing, spent], false)?,
            vec![
                TransparentOutpointSpendStatus::Unspent,
                TransparentOutpointSpendStatus::NotFound,
                expected_spent,
            ],
        );
        assert_eq!(
            store.outpoint_spend_statuses(&[unspent, missing, corrupt], true)?,
            vec![
                TransparentOutpointSpendStatus::Unspent,
                TransparentOutpointSpendStatus::NotFound,
            ],
        );
        assert!(
            store
                .outpoint_spend_statuses(&[unspent, corrupt], true)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn block_hash_chunk_cache_fails_closed_on_absent_height()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let wallet_path = temporary.path().join("wallet-absent-hash");
        publish_minimal_ready_wallet(&wallet_path)?;
        let store = RocksDbWalletStore::open_ready(
            &wallet_path,
            Network::ZcashRegtest,
            source_identity(),
            RocksDbResourceBudget::for_local_tests(),
        )?;
        {
            let family = column_family(&store.bounded_open, BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?;
            store
                .bounded_open
                .db
                .delete_cf(&family, BlockHeight::new(1).value().to_be_bytes())?;
        }
        let address = sample_output(0x22, 12_345)?.lock_hash();
        assert!(matches!(
            store.require_block_hash(BlockHeight::new(1)),
            Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet block hash is absent for indexed height",
            })
        ));
        assert!(matches!(
            store.address_transaction_history_page(address, None, NonZeroU16::MIN),
            Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet block hash is absent for indexed height",
            })
        ));
        assert!(matches!(
            store.address_unspent_outputs_page(address, None, NonZeroU16::MIN),
            Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet block hash is absent for indexed height",
            })
        ));
        Ok(())
    }

    #[test]
    fn addresses_unspent_outputs_first_pages_matches_single_address_reads()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let wallet_path = temporary.path().join("wallet-batched-first-pages");
        publish_minimal_ready_wallet(&wallet_path)?;
        let store = RocksDbWalletStore::open_ready(
            &wallet_path,
            Network::ZcashRegtest,
            source_identity(),
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let (empty_addr, single_addr, multi_addr, other_addr) =
            seed_batched_first_pages_fixture(&store)?;
        assert_eq!(
            store.addresses_unspent_outputs_first_pages_from_height(
                &[],
                BlockHeight::new(0),
                NonZeroU16::MIN,
            )?,
            Vec::new(),
        );
        let selectors = [
            empty_addr,
            single_addr,
            multi_addr,
            multi_addr,
            other_addr,
            single_addr,
        ];
        for start in [0_u32, 1, 2, 3, 4] {
            let start_height = BlockHeight::new(start);
            for raw_page_size in [1_u16, 2, 3, 10] {
                let page_size = NonZeroU16::new(raw_page_size).ok_or("non-zero page size")?;
                let batched = store.addresses_unspent_outputs_first_pages_from_height(
                    &selectors,
                    start_height,
                    page_size,
                )?;
                let mut expected = Vec::with_capacity(selectors.len());
                for lock_hash in selectors {
                    expected.push(store.address_unspent_outputs_page_from_height(
                        lock_hash,
                        start_height,
                        None,
                        page_size,
                    )?);
                }
                assert_eq!(batched, expected);
            }
        }
        Ok(())
    }

    fn seed_batched_first_pages_fixture(
        store: &RocksDbWalletStore,
    ) -> Result<
        (
            TransparentLockHash,
            TransparentLockHash,
            TransparentLockHash,
            TransparentLockHash,
        ),
        Box<dyn std::error::Error>,
    > {
        use zinder_core::{TransactionId, TransparentLock};
        use zinder_wallet_projection::WalletStoredTransactionPosition;

        let hash_cf = column_family(&store.bounded_open, BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?;
        for height in 1_u32..=3 {
            let mut hash_bytes = [0_u8; 32];
            hash_bytes[0] = u8::try_from(height)?;
            store
                .bounded_open
                .db
                .put_cf(&hash_cf, height.to_be_bytes(), hash_bytes)?;
        }
        let primary_cf = column_family(
            &store.bounded_open,
            TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY,
        )?;
        let index_cf = column_family(
            &store.bounded_open,
            TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
        )?;
        let empty_addr = TransparentLockHash::of_script_pub_key(&[0x51, 0x00]);
        let single_script = vec![0x51, 0x01];
        let multi_script = vec![0x51, 0x02];
        let other_script = vec![0x51, 0x03];
        let entries: &[(&[u8], u32, u8, u32, u64)] = &[
            (&single_script, 1, 0x11, 0, 1_000),
            (&single_script, 2, 0x12, 0, 2_000),
            (&multi_script, 1, 0x21, 0, 3_000),
            (&multi_script, 1, 0x21, 1, 4_000),
            (&multi_script, 2, 0x22, 0, 5_000),
            (&multi_script, 3, 0x23, 0, 6_000),
            (&multi_script, 3, 0x24, 0, 7_000),
            (&other_script, 2, 0x31, 0, 8_000),
            (&other_script, 3, 0x32, 0, 9_000),
        ];
        for &(script, height, tx_tag, output_index, zatoshis) in entries {
            let outpoint =
                TransparentOutPoint::new(TransactionId::from_bytes([tx_tag; 32]), output_index);
            let row = StoredWalletUnspentOutput {
                outpoint,
                lock: TransparentLock::script(script.to_vec()),
                value_zat: zatoshis,
                created_at: WalletStoredTransactionPosition {
                    block_height: BlockHeight::new(height),
                    transaction_id: TransactionId::from_bytes([tx_tag; 32]),
                    tx_index_in_block: output_index,
                },
            };
            let primary_key = WalletOutpointKey::new(outpoint);
            store.bounded_open.db.put_cf(
                &primary_cf,
                primary_key.as_bytes(),
                row.encode_value()?,
            )?;
            let index_key = WalletAddressUnspentOutputKey::from_parts(
                row.lock_hash(),
                BlockHeight::new(height),
                outpoint,
            );
            store
                .bounded_open
                .db
                .put_cf(&index_cf, index_key.as_bytes(), [])?;
        }
        Ok((
            empty_addr,
            TransparentLockHash::of_script_pub_key(&single_script),
            TransparentLockHash::of_script_pub_key(&multi_script),
            TransparentLockHash::of_script_pub_key(&other_script),
        ))
    }
}
