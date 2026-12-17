mod properties;

use std::{
    fs,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use rust_rocksdb::{
    BlockBasedIndexType, BlockBasedOptions, Cache, ColumnFamilyDescriptor, DB, DBCompressionType,
    DBRecoveryMode, DEFAULT_COLUMN_FAMILY_NAME, LruCacheOptions, Options, WriteBufferManager,
    statistics::{StatsLevel, Ticker},
};

use self::properties::{record_cache_entries, record_level_gauges};
use crate::{
    RocksDbResourceBudget, RocksDbStatisticsLevel,
    canonical_store::settled_segments::cache::SharedSettledSegmentReaders,
};

const DIRECT_IO_COMPACTION_READAHEAD_BYTES: usize = 2 * 1024 * 1024;
const NON_PRIMARY_MAX_FILE_OPENING_THREADS: i32 = 1;
const POINT_LOOKUP_FILTER_BITS_PER_KEY: f64 = 10.0;
const POINT_LOOKUP_FILTER_BLOOM_BEFORE_LEVEL: i32 = 1;

/// Filesystem I/O mode of a `RocksDB` instance: the mode a resource budget
/// requests, or the mode an open resolved to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RocksDbIoMode {
    /// Direct reads, and for primary stores direct flush and compaction I/O.
    /// If this open fails, the next attempt uses [`Self::Buffered`].
    Direct,
    /// Buffered filesystem I/O through the page cache. An open resolves to it
    /// when the budget requests it or a buffered retry succeeds.
    Buffered,
}

impl RocksDbIoMode {
    /// Stable label used in logs and metrics.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Buffered => "buffered",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RocksDbOpenPosture {
    Primary,
    Secondary,
    ReadOnlyProbe,
}

impl RocksDbOpenPosture {
    const fn effective_max_background_jobs(
        self,
        resource_budget: RocksDbResourceBudget,
    ) -> Option<i32> {
        match self {
            Self::Primary => Some(resource_budget.max_background_jobs),
            Self::Secondary | Self::ReadOnlyProbe => None,
        }
    }

    const fn effective_max_file_opening_threads(self) -> Option<i32> {
        match self {
            Self::Primary => None,
            Self::Secondary | Self::ReadOnlyProbe => Some(NON_PRIMARY_MAX_FILE_OPENING_THREADS),
        }
    }
}

/// Store domain and open posture used to label `RocksDB` resource gauges.
///
/// The canonical chain store and the materialized-view store share one process, so the
/// cache, memtable, WAL, and per-CF gauges carry a `store_role` label to keep
/// their resident footprints distinguishable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreRole {
    /// Canonical chain store opened as the primary writer.
    CanonicalPrimary,
    /// Canonical chain store opened as a secondary reader.
    CanonicalSecondary,
    /// Canonical secondary dedicated to verifying settled tree-state checkpoints.
    TreeStateVerificationSecondary,
    /// Wallet-projection store opened as the primary writer.
    WalletPrimary,
    /// Materialized-view store opened as the primary writer.
    MaterializedViewPrimary,
    /// Materialized-view store opened as a secondary reader.
    MaterializedViewSecondary,
    /// Wallet-projection store opened as a secondary reader.
    WalletSecondary,
}

impl StoreRole {
    /// Stable label used in metrics.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CanonicalPrimary => "canonical_primary",
            Self::CanonicalSecondary => "canonical_secondary",
            Self::MaterializedViewPrimary => "materialized_view_primary",
            Self::MaterializedViewSecondary => "materialized_view_secondary",
            Self::TreeStateVerificationSecondary => "tree_state_verification_secondary",
            Self::WalletPrimary => "wallet_primary",
            Self::WalletSecondary => "wallet_secondary",
        }
    }

    const fn open_posture(self) -> RocksDbOpenPosture {
        match self {
            Self::CanonicalPrimary | Self::MaterializedViewPrimary | Self::WalletPrimary => {
                RocksDbOpenPosture::Primary
            }
            Self::CanonicalSecondary
            | Self::TreeStateVerificationSecondary
            | Self::MaterializedViewSecondary
            | Self::WalletSecondary => RocksDbOpenPosture::Secondary,
        }
    }
}

/// A bounded LRU block cache that several `RocksDB` instances of one store
/// read through.
///
/// `RocksDB` keys a cached block by the identity of the table file that holds
/// it, so instances that follow one primary share the cached blocks of every
/// file they both reference. Cloning the handle shares the cache, and the
/// cache lives until the last handle and the last instance opened on it drop.
///
/// The capacity is a target, not a hard limit. Index and filter blocks that
/// open table readers pin can take usage past it; a strict limit would fail
/// reads and table opens instead.
#[derive(Clone)]
pub struct SharedBlockCache {
    cache: Cache,
}

impl SharedBlockCache {
    /// Builds a cache of `capacity_bytes`.
    #[must_use]
    pub fn new(capacity_bytes: u64) -> Self {
        Self {
            cache: build_block_cache(capacity_bytes),
        }
    }

    /// Returns the capacity the cache evicts toward, in bytes.
    #[must_use]
    pub fn capacity_bytes(&self) -> u64 {
        usize_to_u64(self.cache.get_capacity())
    }

    /// Returns the bytes the cache holds, pinned entries included.
    #[must_use]
    pub fn usage_bytes(&self) -> u64 {
        usize_to_u64(self.cache.get_usage())
    }

    /// Returns the bytes of entries that an open instance currently holds.
    #[must_use]
    pub fn pinned_usage_bytes(&self) -> u64 {
        usize_to_u64(self.cache.get_pinned_usage())
    }

    fn has_capacity(&self, capacity_bytes: u64) -> bool {
        self.cache.get_capacity() == block_cache_capacity(capacity_bytes)
    }
}

impl std::fmt::Debug for SharedBlockCache {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedBlockCache")
            .field("capacity_bytes", &self.capacity_bytes())
            .field("usage_bytes", &self.usage_bytes())
            .finish()
    }
}

/// The caches and cumulative statistics shared by secondary generations of one store.
///
/// On Unix, canonical secondaries can reuse settled segment readers when
/// the store, measured prefix, and memory budget still match.
#[derive(Clone)]
pub struct SharedSecondaryResources {
    budget: RocksDbResourceBudget,
    block_cache: SharedBlockCache,
    options: Arc<Options>,
    settled_segment_readers: SharedSettledSegmentReaders,
}

impl SharedSecondaryResources {
    /// Allocates a cache and applies the store's statistics level once for all generations.
    #[must_use]
    pub fn new(budget: RocksDbResourceBudget) -> Self {
        let block_cache = SharedBlockCache::new(budget.block_cache_bytes);
        let options = build_secondary_db_options(None, budget, &block_cache.cache);
        Self {
            budget,
            block_cache,
            options: Arc::new(options),
            settled_segment_readers: SharedSettledSegmentReaders::default(),
        }
    }

    /// Returns the block cache used by every generation.
    #[must_use]
    pub const fn block_cache(&self) -> &SharedBlockCache {
        &self.block_cache
    }

    /// Publishes the cache footprint and cumulative tickers across generations.
    pub fn record_resource_gauges(&self, store_role: StoreRole) {
        record_shared_block_cache_gauges(store_role, &self.block_cache);
        if self.budget.statistics_level != RocksDbStatisticsLevel::Off {
            record_rocksdb_ticker_gauges(&self.options, store_role.as_str());
        }
    }
}

#[derive(Clone, Debug)]
enum BlockCacheSource {
    Private,
    SpentOutputRecording,
    Shared(SharedBlockCache),
}

/// The bounded resources one `RocksDB` open applies.
///
/// A [`RocksDbResourceBudget`] converts into resources whose open builds a
/// block cache of its own. [`Self::with_shared_block_cache`] instead opens the
/// instance on a cache that other instances of the same store read through.
/// [`Self::for_spent_output_recording`] opens the spent-output recorder's
/// secondary with a private block cache sized for settled header indexes.
/// A serving publisher passes a reference to its [`SharedSecondaryResources`]
/// to share both the cache and statistics across secondary opens.
#[derive(Clone)]
pub struct RocksDbOpenResources {
    budget: RocksDbResourceBudget,
    block_cache: BlockCacheSource,
    secondary_options: Option<Arc<Options>>,
    settled_segment_readers: Option<SharedSettledSegmentReaders>,
    schema_inspection: bool,
}

impl RocksDbOpenResources {
    /// Resources for a read-only probe that inspects a store's schema records.
    ///
    /// The probe fails on a damaged record in the middle of a write-ahead
    /// log instead of replaying only the records before it, as `RocksDB`'s
    /// default point-in-time recovery does. An incomplete record at the end
    /// of any log file still ends that file's replay, because a live writer
    /// may be appending it or an unclean stop may have torn it, so a record
    /// cut short there is observed as absent. Absolute consistency would
    /// refuse that torn tail, and a writer that recovered with it could
    /// never reopen a store a crash left mid-append.
    ///
    /// The open also checks the write-ahead logs it can check. A store with
    /// no log file is corruption, because every writer keeps its current
    /// log, closed or not, and so does a checkpoint. A log a later log
    /// records as its predecessor (`track_and_verify_wals`) is corruption
    /// when it is missing, unless the manifest already marks it obsolete,
    /// or when its size or last sequence number differs from the record. A
    /// closed log the manifest records with a synced size
    /// (`track_and_verify_wals_in_manifest`) is corruption when it is
    /// missing or shorter than that size; a longer log passes. Zinder's
    /// writers record neither, and no writer setting records the newest
    /// log, so while another log file remains, the loss of an untracked log
    /// is not detected. The open skips loading table-file properties for
    /// compaction statistics, which a probe never uses.
    ///
    /// Other bounded opens of an existing store list its column families
    /// with a separate call before the open. A read-only probe of a
    /// directory with these resources skips that call, with its extra
    /// manifest scan and its vector of every family name. The open itself
    /// still reads the manifest, and the pinned `RocksDB` keeps the name of
    /// every family the manifest records, including families the probe does
    /// not open, so the probe's memory still follows the manifest's size. A
    /// failed direct open that retries with buffered I/O can repeat that
    /// work. The open reports a directory that holds no store or a corrupt
    /// one itself. At a path that is not a directory, including a missing
    /// one, the probe still lists first, so the listing fails before
    /// `rust-rocksdb` could create a directory there. Other opens ignore this
    /// setting.
    #[must_use]
    pub(crate) fn for_schema_inspection(budget: RocksDbResourceBudget) -> Self {
        Self {
            schema_inspection: true,
            ..Self::from(budget)
        }
    }

    /// Resources that open an instance on `block_cache` instead of a cache of
    /// its own.
    ///
    /// The budget's [`RocksDbResourceBudget::block_cache_bytes`] must equal
    /// the cache's capacity; [`Self::validate`] rejects the resources
    /// otherwise.
    #[must_use]
    pub fn with_shared_block_cache(
        budget: RocksDbResourceBudget,
        block_cache: &SharedBlockCache,
    ) -> Self {
        Self {
            block_cache: BlockCacheSource::Shared(block_cache.clone()),
            ..Self::from(budget)
        }
    }

    /// Opens the recorder's secondary with a private cache whose shards can
    /// retain settled header indexes within the existing block cache budget.
    #[must_use]
    pub fn for_spent_output_recording(budget: RocksDbResourceBudget) -> Self {
        Self {
            block_cache: BlockCacheSource::SpentOutputRecording,
            ..Self::from(budget)
        }
    }

    /// Returns the bounded resource budget.
    #[must_use]
    pub const fn budget(&self) -> RocksDbResourceBudget {
        self.budget
    }

    /// Returns the settled segment reader cache shared across secondary
    /// generations, when these resources come from
    /// [`SharedSecondaryResources`].
    pub(crate) const fn settled_segment_readers(&self) -> Option<&SharedSettledSegmentReaders> {
        self.settled_segment_readers.as_ref()
    }

    /// Validates the budget and, for a shared block cache, that the budget
    /// names the cache's capacity.
    pub fn validate(&self) -> Result<(), &'static str> {
        self.budget.validate()?;
        if let BlockCacheSource::Shared(block_cache) = &self.block_cache
            && !block_cache.has_capacity(self.budget.block_cache_bytes)
        {
            return Err(
                "rocksdb_resource_budget.block_cache_bytes must equal the capacity of the shared block cache",
            );
        }
        Ok(())
    }
}

impl std::fmt::Debug for RocksDbOpenResources {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RocksDbOpenResources")
            .field("budget", &self.budget)
            .field("block_cache", &self.block_cache)
            .finish_non_exhaustive()
    }
}

impl From<&SharedSecondaryResources> for RocksDbOpenResources {
    fn from(resources: &SharedSecondaryResources) -> Self {
        Self {
            budget: resources.budget,
            block_cache: BlockCacheSource::Shared(resources.block_cache.clone()),
            secondary_options: Some(Arc::clone(&resources.options)),
            settled_segment_readers: Some(resources.settled_segment_readers.clone()),
            schema_inspection: false,
        }
    }
}

impl From<RocksDbResourceBudget> for RocksDbOpenResources {
    fn from(budget: RocksDbResourceBudget) -> Self {
        Self {
            budget,
            block_cache: BlockCacheSource::Private,
            secondary_options: None,
            settled_segment_readers: None,
            schema_inspection: false,
        }
    }
}

/// Memory one `RocksDB` instance holds outside its block cache.
///
/// Several instances that share one block cache each keep their own
/// memtables and table readers, so a process sums these over its instances to
/// separate them from the cache.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RocksDbInstanceMemory {
    /// Memtable budget of the instance's write-buffer manager.
    pub memtable_budget_bytes: u64,
    /// Memtable memory the write-buffer manager records.
    pub memtable_usage_bytes: u64,
    /// Table-reader memory not charged to the block cache, summed over the
    /// instance's column families (`rocksdb.estimate-table-readers-mem`).
    pub table_reader_bytes: u64,
}

impl std::iter::Sum for RocksDbInstanceMemory {
    fn sum<I: Iterator<Item = Self>>(instances: I) -> Self {
        instances.fold(Self::default(), |total, instance| Self {
            memtable_budget_bytes: total
                .memtable_budget_bytes
                .saturating_add(instance.memtable_budget_bytes),
            memtable_usage_bytes: total
                .memtable_usage_bytes
                .saturating_add(instance.memtable_usage_bytes),
            table_reader_bytes: total
                .table_reader_bytes
                .saturating_add(instance.table_reader_bytes),
        })
    }
}

/// Open role and filesystem paths for a bounded `RocksDB` instance.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RocksDbOpenRole<'path> {
    /// Primary writer opening its owned store path.
    Primary {
        /// Primary store path.
        path: &'path Path,
    },
    /// Primary writer opening a path whose identity and exact column-family
    /// contract were already admitted.
    ExistingPrimary {
        /// Previously admitted primary store path.
        path: &'path Path,
    },
    /// Secondary reader opening a writer-owned primary path plus its own
    /// reader-local metadata path.
    Secondary {
        /// Writer-owned primary store path.
        primary_path: &'path Path,
        /// Reader-local secondary metadata path.
        secondary_path: &'path Path,
    },
    /// Short-lived read-only admission probe opening an existing store path
    /// without creating files or acquiring a writer lock.
    ReadOnlyProbe {
        /// Existing store path inspected read-only.
        path: &'path Path,
    },
}

impl<'path> RocksDbOpenRole<'path> {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Primary { .. } => "primary",
            Self::ExistingPrimary { .. } => "existing_primary",
            Self::Secondary { .. } => "secondary",
            Self::ReadOnlyProbe { .. } => "read_only_probe",
        }
    }

    const fn store_path(self) -> &'path Path {
        match self {
            Self::Primary { path }
            | Self::ExistingPrimary { path }
            | Self::ReadOnlyProbe { path } => path,
            Self::Secondary { primary_path, .. } => primary_path,
        }
    }

    const fn is_primary(self) -> bool {
        matches!(self, Self::Primary { .. } | Self::ExistingPrimary { .. })
    }

    const fn open_posture(self) -> RocksDbOpenPosture {
        match self {
            Self::Primary { .. } | Self::ExistingPrimary { .. } => RocksDbOpenPosture::Primary,
            Self::Secondary { .. } => RocksDbOpenPosture::Secondary,
            Self::ReadOnlyProbe { .. } => RocksDbOpenPosture::ReadOnlyProbe,
        }
    }

    const fn effective_block_cache_bytes(self, budget: RocksDbResourceBudget) -> u64 {
        match self {
            Self::Primary { .. } | Self::ExistingPrimary { .. } | Self::Secondary { .. } => {
                budget.block_cache_bytes
            }
            Self::ReadOnlyProbe { .. } => RocksDbResourceBudget::MIN_BLOCK_CACHE_BYTES,
        }
    }
}

/// Opened `RocksDB` handle plus the resource handles that must outlive it.
pub struct BoundedRocksDbOpen {
    /// Opened database handle.
    pub db: DB,
    /// Block cache every column family reads through, retained for the
    /// database lifetime: the instance's own, or one it shares with other
    /// instances of the same store.
    pub block_cache: Cache,
    /// Shared write-buffer manager retained for the database lifetime.
    pub write_buffer_manager: WriteBufferManager,
    /// Resolved filesystem I/O mode.
    pub io_mode: RocksDbIoMode,
    /// Open options retained so the DB-wide statistics tickers stay readable
    /// for metric export.
    pub statistics: Arc<Options>,
    resource_budget: RocksDbResourceBudget,
    resource_gauge_throttle: ResourceGaugeThrottle,
    wal_size_throttle: ResourceGaugeThrottle,
}

impl BoundedRocksDbOpen {
    /// Publishes resource gauges for a single-instance role at most once per second.
    pub fn record_resource_gauges(&self, role: StoreRole, families: &[&'static str]) {
        if !self.resource_gauge_throttle.should_sample() {
            return;
        }
        let inputs = RocksDbResourceGaugeInputs {
            db: &self.db,
            store_role: role,
            column_family_names: families,
            block_cache: &self.block_cache,
            write_buffer_manager: &self.write_buffer_manager,
            statistics: &self.statistics,
            io_mode: self.io_mode,
            resource_budget: self.resource_budget,
        };
        record_single_instance_resource_gauges(&inputs, self.wal_size_throttle.should_sample());
    }

    /// Scans the cache for entry counts and charges.
    /// Serving publishers call this on the blocking pool, once per shared cache
    /// at the instance-memory cadence.
    pub fn record_block_cache_entry_gauges(&self, role: StoreRole) {
        record_cache_entries(&self.db, role);
    }

    /// Publishes per-column-family integer properties and level file counts
    /// without sampling per-file estimates, block cache, tickers, or WAL.
    ///
    /// Serving publishers call this on the blocking pool for the single newest
    /// active generation at the instance-memory cadence, so per-family SST size
    /// and compaction properties stay observable without duplicating shared
    /// cache or ticker gauges or triggering per-file scans.
    pub fn record_column_family_property_gauges(&self, role: StoreRole, families: &[&'static str]) {
        record_cf_property_gauges(&self.db, role, families, &[]);
    }

    /// Samples the memory this instance holds outside its block cache.
    ///
    /// The table-reader estimate looks up the reader of every table file in
    /// the instance's table cache, which costs time in proportion to the file
    /// count and marks every resident reader as recently used. A caller that
    /// samples periodically gates it with
    /// [`ResourceGaugeThrottle::for_instance_memory`] and runs it on a
    /// blocking thread.
    #[must_use]
    pub fn instance_memory(&self) -> RocksDbInstanceMemory {
        let table_reader_bytes = self
            .db
            .cf_names()
            .iter()
            .filter_map(|name| self.db.cf_handle(name))
            .filter_map(|column_family| {
                self.db
                    .property_int_value_cf(&column_family, TABLE_READERS_MEMORY_PROPERTY)
                    .ok()
                    .flatten()
            })
            .fold(0, u64::saturating_add);
        RocksDbInstanceMemory {
            memtable_budget_bytes: usize_to_u64(self.write_buffer_manager.get_buffer_size()),
            memtable_usage_bytes: usize_to_u64(self.write_buffer_manager.get_usage()),
            table_reader_bytes,
        }
    }
}

/// Opens a bounded `RocksDB` instance with direct I/O when the platform supports it.
///
/// The open builds a block cache of its own unless `resources` name a
/// [`SharedBlockCache`]. The column-family descriptors are rebuilt for each
/// open attempt because their options hold references to that cache. On
/// a failed direct open, the function logs the error and retries with
/// the same bounded resource budget under buffered I/O. A budget whose
/// [`RocksDbResourceBudget::preferred_io_mode`] is [`RocksDbIoMode::Buffered`]
/// skips the direct attempt.
pub fn open_bounded_rocksdb(
    role: RocksDbOpenRole<'_>,
    resources: impl Into<RocksDbOpenResources>,
    build_column_families: impl Fn(&Cache, RocksDbResourceBudget) -> Vec<ColumnFamilyDescriptor>,
) -> Result<BoundedRocksDbOpen, rust_rocksdb::Error> {
    open_bounded_rocksdb_with(
        role,
        resources.into(),
        &build_column_families,
        false,
        open_with_preferred_io_mode,
    )
}

/// Failure of [`open_bounded_rocksdb_fresh_primary`].
#[derive(Debug, thiserror::Error)]
pub(crate) enum FreshRocksDbOpenError {
    /// The directory held an entry before the engine was created in it.
    #[error("fresh RocksDB directory {path:?} holds entries before its engine is created")]
    NotEmpty {
        /// Directory that was not empty.
        path: std::path::PathBuf,
    },
    /// The directory could not be listed.
    #[error("fresh RocksDB directory {path:?} cannot be listed")]
    Unlisted {
        /// Directory being listed.
        path: std::path::PathBuf,
        /// Underlying filesystem failure.
        #[source]
        source: std::io::Error,
    },
    /// The direct I/O check could not create or remove its own file in the
    /// directory. A probe file another actor replaced is left in place.
    #[cfg(target_os = "linux")]
    #[error("direct I/O check file {path:?} cannot be created or removed")]
    DirectIoProbe {
        /// The check's own file.
        path: std::path::PathBuf,
        /// Underlying filesystem failure.
        #[source]
        source: std::io::Error,
    },
    /// A failed direct-I/O attempt left entries in the directory, so the
    /// buffered attempt is not made: it could not tell those entries from a
    /// store that raced in, and it would refuse them as existing anyway.
    #[error(
        "direct I/O open of fresh RocksDB directory {path:?} failed and left entries there; no buffered attempt was made"
    )]
    DirectAttemptLeftEntries {
        /// Directory the direct attempt left entries in.
        path: std::path::PathBuf,
        /// Error of the direct attempt.
        #[source]
        source: rust_rocksdb::Error,
    },
    /// The engine refused the open, as it does for a store that already
    /// exists at the path.
    #[error(transparent)]
    Open(#[from] rust_rocksdb::Error),
}

/// Opens a new bounded primary `RocksDB` instance in `path`, an empty
/// directory the caller created, with the column families
/// `build_column_families` describes.
///
/// It never opens a store that already exists. The directory must be empty
/// before the engine is created, and every attempt, direct or buffered,
/// sets `error_if_exists`, so a store that appears after that check is
/// refused by `RocksDB` instead of opened. Such a refused attempt leaves the
/// store's data files alone, but `RocksDB` still rotates its info `LOG` to
/// `LOG.old.<micros>` and opens its `LOCK` file before it finds `CURRENT`.
///
/// With a direct preference it first checks, before the engine creates
/// anything, that the directory's filesystem accepts direct I/O (see
/// [`fresh_directory_io_mode`]), and opens with buffered I/O, under the same
/// budget, when it does not. A direct attempt that still fails after
/// creating any entry is reported as
/// [`FreshRocksDbOpenError::DirectAttemptLeftEntries`] without a buffered
/// retry, and nothing it created is removed.
pub(crate) fn open_bounded_rocksdb_fresh_primary(
    path: &Path,
    resources: impl Into<RocksDbOpenResources>,
    build_column_families: impl Fn(&Cache, RocksDbResourceBudget) -> Vec<ColumnFamilyDescriptor>,
) -> Result<BoundedRocksDbOpen, FreshRocksDbOpenError> {
    require_empty_directory(path)?;
    let resources = resources.into();
    let preferred_io_mode = fresh_directory_io_mode(path, resources.budget.preferred_io_mode)?;
    require_empty_directory(path)?;
    open_bounded_rocksdb_with(
        RocksDbOpenRole::Primary { path },
        resources,
        &build_column_families,
        true,
        |open_attempt| {
            open_fresh_with_preferred_io_mode(path, preferred_io_mode, |io_mode| {
                open_bounded_rocksdb_once(open_attempt, io_mode)
            })
            .map(|((db, statistics), io_mode)| (db, statistics, io_mode))
        },
    )
}

/// Name of the file [`fresh_directory_io_mode`] creates, and removes, in a
/// fresh store directory. `RocksDB` never names a file this way.
#[cfg(target_os = "linux")]
const DIRECT_IO_PROBE_FILE_NAME: &str = ".zinder-direct-io-probe";

/// The I/O mode a new store in `path`, an empty directory, opens with first.
///
/// `RocksDB` checks direct I/O only after it has created a new store: it
/// opens `CURRENT` for direct reads, and fails the open when only a
/// buffered open succeeds, so an unsupported filesystem leaves the store's
/// first files behind and a fresh-only open cannot retry. On Linux this
/// makes the same check before the engine runs. It creates its own file in
/// `path` exclusively, opens it read-only and write-only with `O_DIRECT`,
/// which covers direct reads and direct flush and compaction writes, and
/// removes it again, but only while it is still the file it created. A
/// `preferred` direct mode whose check fails is logged and becomes
/// buffered. A buffered preference skips the check, and other platforms
/// keep `preferred` and leave the check to the engine.
fn fresh_directory_io_mode(
    path: &Path,
    preferred: RocksDbIoMode,
) -> Result<RocksDbIoMode, FreshRocksDbOpenError> {
    if preferred != RocksDbIoMode::Direct {
        return Ok(preferred);
    }
    // Elsewhere the engine makes the check itself.
    #[cfg(target_os = "linux")]
    let support = probe_direct_io(path)?;
    #[cfg(not(target_os = "linux"))]
    let support: std::io::Result<()> = Ok(());
    match support {
        Ok(()) => Ok(RocksDbIoMode::Direct),
        Err(refusal) => {
            tracing::warn!(
                target: "zinder::store",
                event = "rocksdb_direct_io_unsupported",
                store_path = %path.display(),
                role = "fresh_primary",
                error = %refusal,
                "filesystem refused a direct I/O open before the RocksDB store was created; creating it with buffered I/O"
            );
            Ok(RocksDbIoMode::Buffered)
        }
    }
}

/// Checks that `directory`'s filesystem accepts direct I/O through a file
/// this creates and removes. The outer error is a failure to manage that
/// file; the inner one is the refused direct open.
#[cfg(target_os = "linux")]
fn probe_direct_io(directory: &Path) -> Result<std::io::Result<()>, FreshRocksDbOpenError> {
    use rustix::fs::{Mode, OFlags, open};

    let probe_path = directory.join(DIRECT_IO_PROBE_FILE_NAME);
    let probe_error = |source: std::io::Error| FreshRocksDbOpenError::DirectIoProbe {
        path: probe_path.clone(),
        source,
    };
    let created = match open(
        &probe_path,
        OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    ) {
        Ok(created) => fs::File::from(created),
        Err(rustix::io::Errno::EXIST) => {
            return Err(FreshRocksDbOpenError::NotEmpty {
                path: directory.to_path_buf(),
            });
        }
        Err(errno) => return Err(probe_error(errno.into())),
    };
    let created = created.metadata().map_err(&probe_error)?;
    let support = [OFlags::RDONLY, OFlags::WRONLY]
        .into_iter()
        .try_for_each(|access| open_direct(&probe_path, access).map(drop));
    remove_own_probe_file(&probe_path, &created).map_err(&probe_error)?;
    Ok(support)
}

#[cfg(target_os = "linux")]
fn open_direct(path: &Path, access: rustix::fs::OFlags) -> std::io::Result<std::os::fd::OwnedFd> {
    use rustix::fs::{Mode, OFlags, open};

    #[cfg(test)]
    if direct_io_refusal::is_refused() {
        return Err(rustix::io::Errno::INVAL.into());
    }
    Ok(open(
        path,
        access | OFlags::DIRECT | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?)
}

/// Removes the probe file at `probe_path` only while it is still the file
/// whose metadata `created` holds.
#[cfg(target_os = "linux")]
fn remove_own_probe_file(probe_path: &Path, created: &fs::Metadata) -> std::io::Result<()> {
    use std::os::unix::fs::MetadataExt;

    let current = fs::symlink_metadata(probe_path)?;
    if (current.dev(), current.ino()) != (created.dev(), created.ino()) {
        return Err(std::io::Error::other(
            "the direct I/O check file was replaced, so it is left in place",
        ));
    }
    fs::remove_file(probe_path)
}

/// A test seam that makes this thread's direct I/O check fail its direct
/// opens with `EINVAL`, as a filesystem without `O_DIRECT` does.
#[cfg(all(test, target_os = "linux"))]
pub(crate) mod direct_io_refusal {
    use std::cell::Cell;

    thread_local! {
        static REFUSED: Cell<bool> = const { Cell::new(false) };
    }

    /// Refuses this thread's direct I/O check until the guard drops.
    pub(crate) fn refuse() -> Refusal {
        REFUSED.with(|refused| refused.set(true));
        Refusal(())
    }

    pub(super) fn is_refused() -> bool {
        REFUSED.with(Cell::get)
    }

    /// Ends the refusal [`refuse`] started when dropped.
    pub(crate) struct Refusal(());

    impl Drop for Refusal {
        fn drop(&mut self) {
            REFUSED.with(|refused| refused.set(false));
        }
    }
}

fn open_bounded_rocksdb_with<BuildColumnFamilies, OpenError>(
    role: RocksDbOpenRole<'_>,
    resources: RocksDbOpenResources,
    build_column_families: &BuildColumnFamilies,
    fresh_only: bool,
    open: impl FnOnce(
        &BoundedRocksDbOpenAttempt<'_, '_, BuildColumnFamilies>,
    ) -> Result<(DB, Options, RocksDbIoMode), OpenError>,
) -> Result<BoundedRocksDbOpen, OpenError>
where
    BuildColumnFamilies: Fn(&Cache, RocksDbResourceBudget) -> Vec<ColumnFamilyDescriptor>,
    OpenError: From<rust_rocksdb::Error>,
{
    let RocksDbOpenResources {
        budget: rocksdb_resource_budget,
        block_cache,
        secondary_options,
        settled_segment_readers: _,
        schema_inspection,
    } = resources;
    // `rust-rocksdb` creates the store directory before every open except a
    // read-only one, which the vendored copy leaves alone (vendor/README.md).
    // Listing the families first fails on a path that holds no store, so an
    // existing primary never creates a directory there, and neither open
    // logs a direct-I/O fallback for it. A schema inspection's read-only
    // probe lists only when the path is not a directory: its caller already
    // found a `RocksDB` directory there, and skipping the listing saves its
    // extra manifest scan and its vector of family names. The open still
    // reads the manifest and reports a missing or corrupt store itself, so a
    // directory without a usable store can log a direct-I/O fallback before
    // the buffered attempt fails too.
    let schema_inspection_of_a_directory = schema_inspection
        && matches!(role, RocksDbOpenRole::ReadOnlyProbe { .. })
        && role.store_path().is_dir();
    if matches!(
        role,
        RocksDbOpenRole::ExistingPrimary { .. } | RocksDbOpenRole::ReadOnlyProbe { .. }
    ) && !schema_inspection_of_a_directory
    {
        list_rocksdb_column_families(role.store_path())?;
    }
    let capacity_bytes = role.effective_block_cache_bytes(rocksdb_resource_budget);
    let block_cache = match block_cache {
        BlockCacheSource::Private => build_block_cache(capacity_bytes),
        BlockCacheSource::SpentOutputRecording => build_recording_block_cache(capacity_bytes),
        BlockCacheSource::Shared(shared) => shared.cache,
    };
    let write_buffer_manager =
        build_write_buffer_manager(rocksdb_resource_budget.memtable_budget_bytes);
    let open_attempt = BoundedRocksDbOpenAttempt {
        role,
        rocksdb_resource_budget,
        block_cache: &block_cache,
        write_buffer_manager: &write_buffer_manager,
        build_column_families,
        secondary_options: secondary_options.as_deref(),
        schema_inspection,
        fresh_only,
    };
    let (db, statistics, io_mode) = open(&open_attempt)?;
    record_rocksdb_io_mode(role, io_mode);
    Ok(BoundedRocksDbOpen {
        db,
        block_cache,
        write_buffer_manager,
        io_mode,
        statistics: Arc::new(statistics),
        resource_budget: rocksdb_resource_budget,
        resource_gauge_throttle: ResourceGaugeThrottle::default(),
        wal_size_throttle: ResourceGaugeThrottle::for_instance_memory(),
    })
}

/// Opens an existing `RocksDB` store read-only for a short-lived admission
/// probe, bounding open files, block cache, and direct reads.
///
/// Every column family in `column_family_names` opens with a
/// [`build_block_based_table_factory`] descriptor bound to the probe's block
/// cache so index and filter blocks charge against that cache instead of
/// accumulating in uncached table-reader memory. When `resources` do not
/// supply a [`SharedBlockCache`], the probe allocates a block cache of
/// [`RocksDbResourceBudget::MIN_BLOCK_CACHE_BYTES`] (4 MiB) rather than the
/// caller's full writer or reader cache. Table-file opens are serialized to
/// one thread and capped by `max_open_files`, and direct reads fall back to
/// buffered I/O when the filesystem rejects direct I/O.
///
/// Neither attempt creates a directory, so a store removed or moved away
/// while the probe opens it, or a parent of it, stays missing and the open
/// fails. The probe reads `path` by name: it does not hold the directory it
/// checked, so a store swapped in at `path` during the open is the one read.
pub fn open_bounded_rocksdb_read_only_probe<S>(
    path: &Path,
    column_family_names: &[S],
    resources: impl Into<RocksDbOpenResources>,
) -> Result<BoundedRocksDbOpen, rust_rocksdb::Error>
where
    S: AsRef<str>,
{
    open_bounded_rocksdb(
        RocksDbOpenRole::ReadOnlyProbe { path },
        resources,
        |cache, _| {
            column_family_names
                .iter()
                .map(AsRef::as_ref)
                .filter(|name| *name != DEFAULT_COLUMN_FAMILY_NAME)
                .map(|name| {
                    let mut options = Options::default();
                    options.set_block_based_table_factory(&build_block_based_table_factory(cache));
                    keep_blocks_of_dropped_table_files(&mut options);
                    ColumnFamilyDescriptor::new(name, options)
                })
                .collect()
        },
    )
}

fn open_with_preferred_io_mode<BuildColumnFamilies>(
    open_attempt: &BoundedRocksDbOpenAttempt<'_, '_, BuildColumnFamilies>,
) -> Result<(DB, Options, RocksDbIoMode), rust_rocksdb::Error>
where
    BuildColumnFamilies: Fn(&Cache, RocksDbResourceBudget) -> Vec<ColumnFamilyDescriptor>,
{
    if open_attempt.rocksdb_resource_budget.preferred_io_mode == RocksDbIoMode::Direct {
        match open_bounded_rocksdb_once(open_attempt, RocksDbIoMode::Direct) {
            Ok((db, statistics)) => return Ok((db, statistics, RocksDbIoMode::Direct)),
            Err(direct_error) => {
                tracing::warn!(
                    target: "zinder::store",
                    event = "rocksdb_direct_io_open_failed",
                    store_path = %open_attempt.role.store_path().display(),
                    role = open_attempt.role.as_str(),
                    error = %direct_error,
                    "RocksDB direct I/O open failed; retrying with buffered I/O"
                );
            }
        }
    }
    let (db, statistics) = open_bounded_rocksdb_once(open_attempt, RocksDbIoMode::Buffered)?;
    Ok((db, statistics, RocksDbIoMode::Buffered))
}

/// Runs `attempt` in `preferred` mode, falling back to buffered I/O only
/// while `path` is still empty after a failed direct attempt.
fn open_fresh_with_preferred_io_mode<Opened>(
    path: &Path,
    preferred: RocksDbIoMode,
    mut attempt: impl FnMut(RocksDbIoMode) -> Result<Opened, rust_rocksdb::Error>,
) -> Result<(Opened, RocksDbIoMode), FreshRocksDbOpenError> {
    if preferred == RocksDbIoMode::Direct {
        match attempt(RocksDbIoMode::Direct) {
            Ok(opened) => return Ok((opened, RocksDbIoMode::Direct)),
            Err(direct_error) => {
                tracing::warn!(
                    target: "zinder::store",
                    event = "rocksdb_direct_io_open_failed",
                    store_path = %path.display(),
                    role = "fresh_primary",
                    error = %direct_error,
                    "RocksDB direct I/O open failed; retrying with buffered I/O only if the directory is still empty"
                );
                match require_empty_directory(path) {
                    Ok(()) => {}
                    Err(FreshRocksDbOpenError::NotEmpty { path }) => {
                        return Err(FreshRocksDbOpenError::DirectAttemptLeftEntries {
                            path,
                            source: direct_error,
                        });
                    }
                    Err(other) => return Err(other),
                }
            }
        }
    }
    let opened = attempt(RocksDbIoMode::Buffered)?;
    Ok((opened, RocksDbIoMode::Buffered))
}

fn require_empty_directory(path: &Path) -> Result<(), FreshRocksDbOpenError> {
    let mut entries = fs::read_dir(path).map_err(|source| FreshRocksDbOpenError::Unlisted {
        path: path.to_path_buf(),
        source,
    })?;
    match entries.next() {
        None => Ok(()),
        Some(Ok(_)) => Err(FreshRocksDbOpenError::NotEmpty {
            path: path.to_path_buf(),
        }),
        Some(Err(source)) => Err(FreshRocksDbOpenError::Unlisted {
            path: path.to_path_buf(),
            source,
        }),
    }
}

struct BoundedRocksDbOpenAttempt<'attempt, 'path, BuildColumnFamilies>
where
    BuildColumnFamilies: Fn(&Cache, RocksDbResourceBudget) -> Vec<ColumnFamilyDescriptor>,
{
    role: RocksDbOpenRole<'path>,
    secondary_options: Option<&'attempt Options>,
    rocksdb_resource_budget: RocksDbResourceBudget,
    block_cache: &'attempt Cache,
    write_buffer_manager: &'attempt WriteBufferManager,
    build_column_families: &'attempt BuildColumnFamilies,
    schema_inspection: bool,
    /// Sets `error_if_exists` on the attempt, so it only ever creates a
    /// store. Only a [`RocksDbOpenRole::Primary`] open sets it.
    fresh_only: bool,
}

/// The role's base options for one attempt, before its I/O mode and
/// shared resource settings are applied.
fn role_db_options<BuildColumnFamilies>(
    open_attempt: &BoundedRocksDbOpenAttempt<'_, '_, BuildColumnFamilies>,
) -> Options
where
    BuildColumnFamilies: Fn(&Cache, RocksDbResourceBudget) -> Vec<ColumnFamilyDescriptor>,
{
    match open_attempt.role {
        RocksDbOpenRole::Primary { .. } => build_primary_db_options(
            open_attempt.rocksdb_resource_budget,
            open_attempt.block_cache,
            if open_attempt.fresh_only {
                PrimaryCreation::FreshOnly
            } else {
                PrimaryCreation::CreateMissing
            },
        ),
        RocksDbOpenRole::ExistingPrimary { .. } => build_primary_db_options(
            open_attempt.rocksdb_resource_budget,
            open_attempt.block_cache,
            PrimaryCreation::ExistingOnly,
        ),
        RocksDbOpenRole::Secondary { .. } => build_secondary_db_options(
            open_attempt.secondary_options,
            open_attempt.rocksdb_resource_budget,
            open_attempt.block_cache,
        ),
        RocksDbOpenRole::ReadOnlyProbe { .. } => build_read_only_probe_db_options(
            open_attempt.rocksdb_resource_budget,
            open_attempt.block_cache,
            open_attempt.schema_inspection,
        ),
    }
}

fn open_bounded_rocksdb_once<BuildColumnFamilies>(
    open_attempt: &BoundedRocksDbOpenAttempt<'_, '_, BuildColumnFamilies>,
    io_mode: RocksDbIoMode,
) -> Result<(DB, Options), rust_rocksdb::Error>
where
    BuildColumnFamilies: Fn(&Cache, RocksDbResourceBudget) -> Vec<ColumnFamilyDescriptor>,
{
    let mut db_options = role_db_options(open_attempt);
    if let Some(max_background_jobs) = open_attempt
        .role
        .open_posture()
        .effective_max_background_jobs(open_attempt.rocksdb_resource_budget)
    {
        db_options.set_max_background_jobs(max_background_jobs);
    }
    if let Some(max_file_opening_threads) = open_attempt
        .role
        .open_posture()
        .effective_max_file_opening_threads()
    {
        db_options.set_max_file_opening_threads(max_file_opening_threads);
    }
    db_options.set_write_buffer_manager(open_attempt.write_buffer_manager);
    if io_mode == RocksDbIoMode::Direct {
        db_options.set_use_direct_reads(true);
        if open_attempt.role.is_primary() {
            db_options.set_use_direct_io_for_flush_and_compaction(true);
            db_options.set_compaction_readahead_size(DIRECT_IO_COMPACTION_READAHEAD_BYTES);
        }
    }
    let mut column_families = (open_attempt.build_column_families)(
        open_attempt.block_cache,
        open_attempt.rocksdb_resource_budget,
    );
    if !column_families
        .iter()
        .any(|family| family.name() == DEFAULT_COLUMN_FAMILY_NAME)
    {
        column_families.push(ColumnFamilyDescriptor::new(
            DEFAULT_COLUMN_FAMILY_NAME,
            default_column_family_options(
                open_attempt.block_cache,
                open_attempt.rocksdb_resource_budget,
            ),
        ));
    }

    let db = match open_attempt.role {
        RocksDbOpenRole::Primary { path } | RocksDbOpenRole::ExistingPrimary { path } => {
            DB::open_cf_descriptors(&db_options, path, column_families)
        }
        RocksDbOpenRole::Secondary {
            primary_path,
            secondary_path,
        } => DB::open_cf_descriptors_as_secondary(
            &db_options,
            primary_path,
            secondary_path,
            column_families,
        ),
        RocksDbOpenRole::ReadOnlyProbe { path } => {
            DB::open_cf_descriptors_read_only(&db_options, path, column_families, false)
        }
    }?;
    Ok((db, db_options))
}

/// Options for the `default` family, which holds the canonical and wallet
/// control rows.
///
/// Without a descriptor of its own, `rust-rocksdb` opens this family with
/// `Options::default()`, whose compression `RocksDB` 11.5 changed from Snappy
/// to LZ4 and whose table factory builds a 32 MiB block cache for each
/// instance. Pinning Snappy keeps new control-row files in the codec that
/// existing stores already hold, and the shared table factory makes the
/// family read through `cache`, so the configured cache bounds every family.
fn default_column_family_options(cache: &Cache, budget: RocksDbResourceBudget) -> Options {
    let mut options = Options::default();
    options.set_compression_type(DBCompressionType::Snappy);
    options.set_block_based_table_factory(&build_block_based_table_factory(cache));
    options.set_write_buffer_size(usize::try_from(budget.write_buffer_bytes).unwrap_or(usize::MAX));
    options.set_max_write_buffer_number(budget.max_write_buffer_count);
    keep_blocks_of_dropped_table_files(&mut options);
    options
}

fn record_rocksdb_io_mode(role: RocksDbOpenRole<'_>, io_mode: RocksDbIoMode) {
    tracing::info!(
        target: "zinder::store",
        event = "rocksdb_io_mode",
        store_path = %role.store_path().display(),
        role = role.as_str(),
        mode = io_mode.as_str(),
        "RocksDB I/O mode resolved"
    );
}

/// Inputs for [`record_rocksdb_resource_gauges`].
pub struct RocksDbResourceGaugeInputs<'sample> {
    /// Opened database whose properties are sampled.
    pub db: &'sample DB,
    /// Store domain and open posture, emitted as the `store_role` label.
    pub store_role: StoreRole,
    /// Column families to probe for table and level properties.
    pub column_family_names: &'sample [&'static str],
    /// Shared block cache retained for the database lifetime.
    pub block_cache: &'sample Cache,
    /// Shared write-buffer manager retained for the database lifetime.
    pub write_buffer_manager: &'sample WriteBufferManager,
    /// Statistics-bearing open options whose DB-wide tickers are exported.
    pub statistics: &'sample Options,
    /// Resolved filesystem I/O mode.
    pub io_mode: RocksDbIoMode,
    /// Bounded resource budget applied at open.
    pub resource_budget: RocksDbResourceBudget,
}

/// Walks the on-disk WAL files and returns their combined size in bytes.
///
/// Returns `None` when the store path is unreadable; the metric scrape treats
/// that as "no sample" rather than failing closed.
fn wal_size_bytes(db: &DB) -> Option<u64> {
    let entries = fs::read_dir(db.path()).ok()?;
    let mut total_bytes = 0_u64;
    for entry in entries.flatten() {
        let entry_path = entry.path();
        let Some(extension) = entry_path.extension().and_then(|ext| ext.to_str()) else {
            continue;
        };
        if !extension.eq_ignore_ascii_case("log") {
            continue;
        }
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        total_bytes = total_bytes.saturating_add(metadata.len());
    }
    Some(total_bytes)
}

/// Publishes the bounded-`RocksDB` resource gauges under a `store_role` label.
///
/// Each single-instance role reports its own cache, memtables, WAL, column
/// families, and DB-wide statistics. Primary roles also report writer controls.
pub fn record_rocksdb_resource_gauges(inputs: &RocksDbResourceGaugeInputs<'_>) {
    record_single_instance_resource_gauges(inputs, true);
}

fn record_cf_property_gauges(
    db: &DB,
    role: StoreRole,
    families: &[&'static str],
    per_file_properties: &[&'static str],
) {
    let store_role = role.as_str();
    for cf_name in families {
        let Some(column_family) = db.cf_handle(cf_name) else {
            continue;
        };
        record_level_gauges(db, role, cf_name, &column_family);
        for &property in PER_CF_INT_PROPERTIES.iter().chain(per_file_properties) {
            let Ok(Some(property_sample)) = db.property_int_value_cf(&column_family, property)
            else {
                continue;
            };
            metrics::gauge!(
                "zinder_store_rocksdb_property",
                "property" => property,
                "cf" => *cf_name,
                "store_role" => store_role
            )
            .set(u64_to_f64(property_sample));
        }
    }
}

fn record_single_instance_resource_gauges(
    inputs: &RocksDbResourceGaugeInputs<'_>,
    sample_wal: bool,
) {
    let store_role = inputs.store_role.as_str();
    // Replay and materialized views already expose these file-by-file estimates.
    // Adding them to a writer commit would make sampling scale with its SST count.
    let per_file_properties: &[&'static str] = match inputs.store_role {
        StoreRole::CanonicalSecondary
        | StoreRole::MaterializedViewPrimary
        | StoreRole::MaterializedViewSecondary => &PER_FILE_PROPERTIES,
        StoreRole::CanonicalPrimary
        | StoreRole::WalletPrimary
        | StoreRole::WalletSecondary
        | StoreRole::TreeStateVerificationSecondary => &[],
    };
    record_cf_property_gauges(
        inputs.db,
        inputs.store_role,
        inputs.column_family_names,
        per_file_properties,
    );
    for property in DB_INT_PROPERTIES {
        let Ok(Some(property_sample)) = inputs.db.property_int_value(property) else {
            continue;
        };
        metrics::gauge!(
            "zinder_store_rocksdb_property",
            "property" => property,
            "cf" => DB_LEVEL_PROPERTY_CF,
            "store_role" => store_role
        )
        .set(u64_to_f64(property_sample));
    }
    if sample_wal && let Some(wal_bytes) = wal_size_bytes(inputs.db) {
        metrics::gauge!("zinder_store_wal_bytes", "store_role" => store_role)
            .set(u64_to_f64(wal_bytes));
    }
    metrics::gauge!("zinder_store_wal_bytes_limit", "store_role" => store_role)
        .set(u64_to_f64(inputs.resource_budget.max_wal_bytes));
    if let Some(max_background_jobs) = inputs
        .store_role
        .open_posture()
        .effective_max_background_jobs(inputs.resource_budget)
    {
        metrics::gauge!("zinder_store_max_background_jobs", "store_role" => store_role)
            .set(f64::from(max_background_jobs));
    }
    record_block_cache_gauges(store_role, inputs.block_cache);
    if inputs.resource_budget.statistics_level != RocksDbStatisticsLevel::Off {
        record_rocksdb_ticker_gauges(inputs.statistics, store_role);
    }
    metrics::gauge!("zinder_store_memtable_budget_bytes", "store_role" => store_role)
        .set(usize_to_f64(inputs.write_buffer_manager.get_buffer_size()));
    metrics::gauge!("zinder_store_memtable_budget_usage_bytes", "store_role" => store_role)
        .set(usize_to_f64(inputs.write_buffer_manager.get_usage()));
    metrics::gauge!(
        "zinder_store_rocksdb_io_mode",
        "mode" => inputs.io_mode.as_str(),
        "store_role" => store_role
    )
    .set(1.0);
}

/// Publishes one shared block cache under `store_role`.
///
/// The gauges describe the one cache, however many instances share it.
/// [`SharedSecondaryResources::record_resource_gauges`] also publishes the
/// tickers collected across those instances.
pub fn record_shared_block_cache_gauges(store_role: StoreRole, block_cache: &SharedBlockCache) {
    record_block_cache_gauges(store_role.as_str(), &block_cache.cache);
}

/// Publishes the memory that the instances sharing one block cache hold
/// outside it, under `store_role`.
///
/// `instances` is the sum of every open instance's [`RocksDbInstanceMemory`],
/// so the memtable and table-reader gauges count each instance once.
pub fn record_instance_memory_gauges(store_role: StoreRole, instances: RocksDbInstanceMemory) {
    let store_role = store_role.as_str();
    metrics::gauge!("zinder_store_memtable_budget_bytes", "store_role" => store_role)
        .set(u64_to_f64(instances.memtable_budget_bytes));
    metrics::gauge!("zinder_store_memtable_budget_usage_bytes", "store_role" => store_role)
        .set(u64_to_f64(instances.memtable_usage_bytes));
    metrics::gauge!("zinder_store_table_reader_memory_bytes", "store_role" => store_role)
        .set(u64_to_f64(instances.table_reader_bytes));
}

fn record_block_cache_gauges(store_role: &'static str, block_cache: &Cache) {
    metrics::gauge!("zinder_store_block_cache_capacity_bytes", "store_role" => store_role)
        .set(usize_to_f64(block_cache.get_capacity()));
    metrics::gauge!("zinder_store_block_cache_usage_bytes", "store_role" => store_role)
        .set(usize_to_f64(block_cache.get_usage()));
    metrics::gauge!("zinder_store_block_cache_pinned_usage_bytes", "store_role" => store_role)
        .set(usize_to_f64(block_cache.get_pinned_usage()));
}

/// DB-wide `RocksDB` statistics tickers exported as monotonic gauges.
///
/// Every ticker is aggregated across all column families of one store. The
/// wallet's filtered families contribute Bloom tickers. Canonical and wallet
/// serving secondaries retain their counters across recycled generations.
const EXPORTED_TICKERS: &[Ticker] = &[
    Ticker::BloomFilterUseful,
    Ticker::BloomFilterFullPositive,
    Ticker::BloomFilterFullTruePositive,
    Ticker::BlockCacheDataHit,
    Ticker::BlockCacheDataMiss,
    Ticker::BlockCacheIndexHit,
    Ticker::BlockCacheIndexMiss,
    Ticker::BlockCacheFilterHit,
    Ticker::BlockCacheFilterMiss,
    Ticker::NumberMultigetCalls,
    Ticker::NumberMultigetKeysRead,
    Ticker::NumberMultigetBytesRead,
    Ticker::NoFileOpens,
    Ticker::NoFileErrors,
    Ticker::BlockCacheBytesRead,
    Ticker::MemtableHit,
    Ticker::GetHitL0,
    Ticker::GetHitL1,
    Ticker::GetHitL2AndUp,
    Ticker::NumberDbSeek,
    Ticker::NumberDbNext,
    Ticker::IterBytesRead,
    Ticker::PrefetchBytes,
    Ticker::PrefetchBytesUseful,
    Ticker::ReadaheadTrimmed,
    Ticker::BytesRead,
    Ticker::BytesWritten,
    Ticker::WalFileBytes,
    Ticker::FlushWriteBytes,
    Ticker::StallMicros,
    Ticker::MemtablePayloadBytesAtFlush,
    Ticker::MemtableGarbageBytesAtFlush,
    Ticker::CompactReadBytes,
    Ticker::CompactWriteBytes,
];

/// Publishes [`EXPORTED_TICKERS`] under `zinder_store_rocksdb_ticker`, keyed by
/// the upstream `RocksDB` ticker name and the store role.
fn record_rocksdb_ticker_gauges(statistics: &Options, store_role: &'static str) {
    for ticker in EXPORTED_TICKERS {
        metrics::gauge!(
            "zinder_store_rocksdb_ticker",
            "ticker" => ticker.name(),
            "store_role" => store_role
        )
        .set(u64_to_f64(statistics.get_ticker_count(*ticker)));
    }
}

/// Sampling cadence for the resource-gauge sweep on the write path.
///
/// Sits below the 15s Prometheus scrape interval so scrapes always read a
/// fresh sample while a commit burst probes the sweep at most once per second.
const RESOURCE_GAUGE_SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

/// Sampling cadence for [`BoundedRocksDbOpen::instance_memory`] over a serving
/// process's open instances.
///
/// Matches the 15s Prometheus scrape interval: a scrape reads a sample at most
/// one interval old, while the table-cache lookups the sample makes run once
/// per scrape instead of on every catch-up.
const INSTANCE_MEMORY_SAMPLE_INTERVAL: Duration = Duration::from_secs(15);

/// Rate-limits the `RocksDB` resource-gauge sweep so a burst of small commits
/// probes every property at most once per interval instead of once per write.
///
/// The sweep in [`record_rocksdb_resource_gauges`] acquires the `RocksDB` DB
/// mutex for per-column-family properties and reads the WAL directory, so
/// running it per commit couples that cost to write rate on a store whose
/// smallest write unit is a single mempool event.
pub struct ResourceGaugeThrottle {
    interval: Duration,
    last_sampled_at: Mutex<Option<Instant>>,
}

impl ResourceGaugeThrottle {
    /// Builds a throttle that admits one sample per `interval`.
    #[must_use]
    pub fn new(interval: Duration) -> Self {
        Self {
            interval,
            last_sampled_at: Mutex::new(None),
        }
    }

    /// Builds a throttle for periodic [`BoundedRocksDbOpen::instance_memory`]
    /// samples, which admits one sample per Prometheus scrape interval.
    #[must_use]
    pub fn for_instance_memory() -> Self {
        Self::new(INSTANCE_MEMORY_SAMPLE_INTERVAL)
    }

    /// Returns `true` when a sweep is due, recording the sample instant.
    ///
    /// The first call always admits; a later call admits only once `interval`
    /// has elapsed since the last admitted sample.
    pub fn should_sample(&self) -> bool {
        let now = Instant::now();
        let mut last_sampled_at = self.last_sampled_at.lock();
        if last_sampled_at.is_some_and(|previous| now.duration_since(previous) < self.interval) {
            return false;
        }
        *last_sampled_at = Some(now);
        true
    }
}

impl Default for ResourceGaugeThrottle {
    fn default() -> Self {
        Self::new(RESOURCE_GAUGE_SAMPLE_INTERVAL)
    }
}

/// Builds the base options for a store's [`RocksDbResourceBudget::statistics_level`].
///
/// `RocksDbStatisticsLevel::Off` skips `enable_statistics()` entirely, so
/// `db_options.get_ticker_count` reads a null statistics pointer and
/// returns `0` rather than erroring; [`record_rocksdb_resource_gauges`]
/// still skips the ticker export at this level so the exported series
/// stays absent rather than reporting fabricated zeros.
fn statistics_options(level: RocksDbStatisticsLevel) -> Options {
    let mut db_options = Options::default();
    match level {
        RocksDbStatisticsLevel::Off => {}
        RocksDbStatisticsLevel::Tickers => {
            db_options.enable_statistics();
            db_options.set_statistics_level(StatsLevel::ExceptHistogramOrTimers);
        }
        RocksDbStatisticsLevel::Full => db_options.enable_statistics(),
    }
    db_options
}

/// What a primary open may create.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PrimaryCreation {
    /// Opens or creates the store and any missing column family.
    CreateMissing,
    /// Opens only an existing store with its existing column families.
    ExistingOnly,
    /// Creates a new store and its column families, and refuses one that
    /// already exists (`error_if_exists`).
    FreshOnly,
}

/// Builds `RocksDB` options for any writer-posture instance in the workspace.
///
/// The canonical chain store and the materialized-view store both route through this
/// factory; ADR-0005 describes the bounded resource budget applied here.
///
/// Locked invariants applied here are non-tunable: write-ahead logging on
/// (`disable_wal=false`), point-in-time recovery on (`RocksDB` default),
/// atomic cross-CF flush on (`set_atomic_flush(true)`), and ordered
/// writes on (`unordered_write=false`). See
/// [ADR-0005](../../../docs/adrs/0005-bounded-process-memory.md)
/// for the full design.
#[must_use]
fn build_primary_db_options(
    rocksdb_resource_budget: RocksDbResourceBudget,
    cache: &Cache,
    creation: PrimaryCreation,
) -> Options {
    let mut db_options = statistics_options(rocksdb_resource_budget.statistics_level);
    let create_missing = creation != PrimaryCreation::ExistingOnly;
    db_options.create_if_missing(create_missing);
    db_options.create_missing_column_families(create_missing);
    db_options.set_error_if_exists(creation == PrimaryCreation::FreshOnly);
    db_options.set_max_total_wal_size(rocksdb_resource_budget.max_wal_bytes);
    db_options.set_max_open_files(rocksdb_resource_budget.max_open_files);
    db_options.set_atomic_flush(true);
    db_options.set_block_based_table_factory(&build_block_based_table_factory(cache));
    db_options
}

/// Builds `RocksDB` options for a secondary replica from the uniform bounded
/// resource-budget type.
///
/// Secondaries replay the writer's WAL but do not generate one, so the WAL
/// ceiling and atomic-flush flag are not applied here. `OpenAsSecondary` also
/// disables automatic flushes and compactions, so the primary-only background
/// job limit is not applied. Secondary catch-up serializes table-handler loads
/// because `RocksDB` otherwise creates and joins a fresh thread group for every
/// column family on every catch-up. The block-cache and open-file caps still
/// bound the secondary's open-time RAM peak as the store grows, and the table
/// cache uses [`RocksDbResourceBudget::SECONDARY_TABLE_CACHE_SHARD_BITS`] (4
/// shards) so hash skew cannot evict live SST table readers while total
/// table-cache capacity remains available.
#[must_use]
fn build_secondary_db_options(
    base: Option<&Options>,
    rocksdb_resource_budget: RocksDbResourceBudget,
    cache: &Cache,
) -> Options {
    if let Some(base) = base {
        // Copying Options preserves RocksDB's shared Statistics pointer.
        return base.clone();
    }
    let mut db_options = statistics_options(rocksdb_resource_budget.statistics_level);
    db_options.create_if_missing(false);
    db_options.create_missing_column_families(false);
    db_options.set_max_open_files(rocksdb_resource_budget.max_open_files);
    db_options
        .set_table_cache_num_shard_bits(RocksDbResourceBudget::SECONDARY_TABLE_CACHE_SHARD_BITS);
    db_options.set_block_based_table_factory(&build_block_based_table_factory(cache));
    db_options
}

/// Options for a read-only probe. A schema inspection fails on a damaged
/// write-ahead log record; see [`RocksDbOpenResources::for_schema_inspection`].
fn build_read_only_probe_db_options(
    rocksdb_resource_budget: RocksDbResourceBudget,
    cache: &Cache,
    schema_inspection: bool,
) -> Options {
    let mut options = build_secondary_db_options(None, rocksdb_resource_budget, cache);
    if schema_inspection {
        // Point-in-time recovery would stop at a damaged record and open the
        // store without it. This mode still treats an incomplete record at
        // the end of each log file as that file's end, so a torn record there
        // reads as absent.
        options.set_wal_recovery_mode(DBRecoveryMode::TolerateCorruptedTailRecords);
        options.set_skip_stats_update_on_db_open(true);
        // A store with no write-ahead log fails as corruption instead of
        // opening with only its flushed records, and a log that a successor
        // records as its predecessor must, unless the manifest marks it
        // obsolete, be present with the recorded size and last sequence
        // number. Neither writes to the store or needs the writer to set it.
        options.set_track_and_verify_wals(true);
        // A log the manifest records with a synced size must be present and
        // at least that long; a log recorded without one is not checked.
        // Without it, a read-only open of a store whose writer recorded logs
        // there crashes the process instead of failing.
        options.set_track_and_verify_wals_in_manifest(true);
    }
    options
}

#[cfg(test)]
thread_local! {
    /// How many explicit column-family listings this thread made through
    /// [`list_rocksdb_column_families`]. Only test builds count. Each thread
    /// has its own counter, which a Unix test may share with another thread
    /// through `column_family_listing_counter` to watch it.
    static COLUMN_FAMILY_LISTINGS: Arc<std::sync::atomic::AtomicU64> =
        Arc::new(std::sync::atomic::AtomicU64::new(0));
}

/// Lists the column families of the `RocksDB` store at `path`.
///
/// Every explicit listing the bounded open and the schema probe make goes
/// through here, so test builds count each one. The count does not include
/// the manifest reads a `RocksDB` open makes itself. `RocksDB` reads all of
/// `CURRENT` and every record of the manifest it names to list the families.
pub(crate) fn list_rocksdb_column_families(
    path: &Path,
) -> Result<Vec<String>, rust_rocksdb::Error> {
    #[cfg(test)]
    COLUMN_FAMILY_LISTINGS.with(|listings| {
        listings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });
    DB::list_cf(&Options::default(), path)
}

/// Returns how many explicit column-family listings the current thread made
/// through [`list_rocksdb_column_families`], not counting the manifest reads
/// of a `RocksDB` open.
#[cfg(test)]
pub(crate) fn column_family_listings() -> u64 {
    COLUMN_FAMILY_LISTINGS.with(|listings| listings.load(std::sync::atomic::Ordering::SeqCst))
}

/// Returns the current thread's listing counter, so another thread can watch
/// how many times this one listed a store's column families.
#[cfg(all(test, unix))]
pub(crate) fn column_family_listing_counter() -> Arc<std::sync::atomic::AtomicU64> {
    COLUMN_FAMILY_LISTINGS.with(Arc::clone)
}

/// Allocates the bounded LRU block cache shared by every column family.
///
/// The cache holds data and index blocks, plus filter blocks for any family
/// that configures a filter, so total resident metadata stays bounded by
/// `capacity_bytes`. Cloning the returned handle shares the underlying
/// allocation (`RocksDB`'s `Cache` is reference counted); [`SharedBlockCache`]
/// carries one cache across several opens.
#[must_use]
fn build_block_cache(capacity_bytes: u64) -> Cache {
    Cache::new_lru_cache(block_cache_capacity(capacity_bytes))
}

// RocksDB evicts an entry larger than its shard on release. Mainnet header
// indexes exceed the 1 MiB default shard in the recorder's 64 MiB cache.
fn recording_cache_shard_bits(capacity_bytes: usize) -> i32 {
    const MIN_SHARD_BYTES: usize = 4 * 1024 * 1024;
    let shards = (capacity_bytes / MIN_SHARD_BYTES).clamp(1, 64);
    i32::try_from(shards.ilog2()).unwrap_or_default()
}

fn build_recording_block_cache(capacity_bytes: u64) -> Cache {
    let capacity = block_cache_capacity(capacity_bytes);
    let mut options = LruCacheOptions::default();
    options.set_capacity(capacity);
    options.set_num_shard_bits(recording_cache_shard_bits(capacity));
    Cache::new_lru_cache_opts(&options)
}

fn block_cache_capacity(capacity_bytes: u64) -> usize {
    usize::try_from(capacity_bytes).unwrap_or(usize::MAX)
}

fn build_write_buffer_manager(memtable_budget_bytes: u64) -> WriteBufferManager {
    let capacity = usize::try_from(memtable_budget_bytes).unwrap_or(usize::MAX);
    WriteBufferManager::new_write_buffer_manager(capacity, false)
}

/// Builds the shared `BlockBasedOptions` every column family routes through.
///
/// Index and filter blocks are accounted to `cache` so the at-rest
/// metadata budget stays bounded by [`RocksDbResourceBudget::block_cache_bytes`].
/// The factory sets no filter policy; point-lookup families that need one use
/// [`build_point_lookup_block_based_table_factory`] or add one to the
/// returned options. Public because the materialized-view and wallet stores
/// re-use the same factory; see
/// [ADR-0005](../../../docs/adrs/0005-bounded-process-memory.md).
#[must_use]
pub fn build_block_based_table_factory(cache: &Cache) -> BlockBasedOptions {
    let mut bbt = BlockBasedOptions::default();
    // Keep the bundled engine's current SST format when upstream changes its default.
    bbt.set_format_version(7);
    bbt.set_block_cache(cache);
    bbt.set_cache_index_and_filter_blocks(true);
    bbt.set_pin_l0_filter_and_index_blocks_in_cache(true);
    bbt
}

/// Bounds the size of each cached index block even when a file spans many heights.
pub(crate) fn build_partitioned_block_based_table_factory(cache: &Cache) -> BlockBasedOptions {
    let mut bbt = build_block_based_table_factory(cache);
    bbt.set_index_type(BlockBasedIndexType::TwoLevelIndexSearch);
    bbt.set_pin_top_level_index_and_filter(true);
    bbt
}

/// Builds `BlockBasedOptions` for point-lookup column families with a
/// partitioned hybrid Ribbon filter and two-level index.
///
/// Extends [`build_block_based_table_factory`] with a 10-bits-per-key hybrid
/// Ribbon filter (Bloom filters before level 1, Ribbon filters at deeper
/// levels), [`BlockBasedIndexType::TwoLevelIndexSearch`], partitioned filters,
/// and pinned top-level index and filter blocks in `cache`. Pinning only the
/// small top-level partition directory avoids re-reading index/filter headers
/// on deep lookups while leaving partition leaf blocks evictable inside
/// `cache`.
#[must_use]
pub fn build_point_lookup_block_based_table_factory(cache: &Cache) -> BlockBasedOptions {
    let mut bbt = build_partitioned_block_based_table_factory(cache);
    bbt.set_hybrid_ribbon_filter(
        POINT_LOOKUP_FILTER_BITS_PER_KEY,
        POINT_LOOKUP_FILTER_BLOOM_BEFORE_LEVEL,
    );
    bbt.set_partition_filters(true);
    bbt
}

/// Builds `BlockBasedOptions` that read through no block cache.
///
/// A read through a block cache takes a block another read cached without
/// reading the file again, so it cannot see damage done to the file since,
/// whatever its `ReadOptions` set. A family opened with these options reads
/// every data block from the file and checks its checksum. Index and filter
/// blocks stay in table-reader memory instead of a cache.
#[must_use]
pub(crate) fn build_uncached_block_based_table_factory() -> BlockBasedOptions {
    let mut bbt = BlockBasedOptions::default();
    bbt.disable_cache();
    bbt
}

/// Keeps the cached blocks of a table file the instance stops referencing.
///
/// Serving processes open several secondaries of one store on one
/// [`SharedBlockCache`], and a file one of them drops at catch-up is still
/// read through the others. A non-zero `uncache_aggressiveness` erases that
/// file's blocks, pinned ones included, and `RocksDB` documents that its
/// default of 0 will likely change to about 300. Pinning 0 leaves unused
/// blocks to age out of the LRU instead. Apply it to every column family that
/// reads through a block cache that may be shared.
pub fn keep_blocks_of_dropped_table_files(column_family_options: &mut Options) {
    column_family_options.set_uncache_aggressiveness(0);
}

/// Reports whether `error` says a table file the failing handle still names is
/// absent from disk.
///
/// A secondary instance does not keep the primary's table files alive. Once
/// the primary's compaction deletes a file, a secondary read that has to
/// reopen it fails this way until the secondary catches up past the deletion
/// or is reopened. Corruption, a missing MANIFEST or WAL, and every other
/// failure return `false`. `rust-rocksdb` exposes only the status text, so
/// the check matches the I/O status `RocksDB` builds for an absent file and
/// requires the path it reports to end in a numbered table file name, such as
/// `000199.sst`. A directory name that merely contains `.sst` does not count.
#[must_use]
pub fn is_missing_table_file_error(error: &rust_rocksdb::Error) -> bool {
    is_missing_table_file_status(&error.kind(), error.as_ref())
}

fn is_missing_table_file_status(kind: &rust_rocksdb::ErrorKind, message: &str) -> bool {
    is_missing_file_status(kind, message, names_table_file)
}

/// Reports whether a `RocksDB` status says a numbered `MANIFEST-*`, table, or
/// write-ahead log file is absent from disk.
///
/// A table counts by either name the engine reads it under: `<n>.sst`, and
/// `<n>.ldb`, which it tries when the `.sst` is missing. The pinned engine
/// reports a table missing under both names by its `.sst` path, so
/// [`is_missing_table_file_error`] keeps that name alone.
///
/// A live writer deletes its previous manifest once `CURRENT` names the next
/// one, deletes the table files its compaction replaced, and deletes a
/// write-ahead log once a flush covers it, so a read-only open that listed
/// the older file can find it gone. The same status reports a file that is
/// lost for good; the text cannot tell the two apart. `CURRENT` and every
/// other file return `false`, as do statuses other than an absent file.
pub(crate) fn is_missing_rotated_file_status(
    kind: &rust_rocksdb::ErrorKind,
    message: &str,
) -> bool {
    is_missing_file_status(kind, message, |status_part| {
        names_table_file(status_part)
            || names_numbered_file(status_part, ".ldb")
            || names_manifest_file(status_part)
            || names_numbered_file(status_part, ".log")
    })
}

/// Matches the I/O status `RocksDB` builds for an absent file whose reported
/// path satisfies `names_file`.
fn is_missing_file_status(
    kind: &rust_rocksdb::ErrorKind,
    message: &str,
    names_file: impl Fn(&str) -> bool,
) -> bool {
    matches!(
        kind,
        rust_rocksdb::ErrorKind::IOError | rust_rocksdb::ErrorKind::NotFound
    ) && message.contains("No such file or directory")
        && message.split(": ").any(names_file)
}

/// Reports whether `status_part` is a path whose file name is a numbered
/// manifest, such as `MANIFEST-000123`.
fn names_manifest_file(status_part: &str) -> bool {
    Path::new(status_part)
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .and_then(|file_name| file_name.strip_prefix("MANIFEST-"))
        .is_some_and(|file_number| {
            !file_number.is_empty() && file_number.bytes().all(|byte| byte.is_ascii_digit())
        })
}

/// Reports whether `status_part`, one `": "`-separated part of a `RocksDB`
/// status, is a path whose file name is a table file `RocksDB` numbered.
fn names_table_file(status_part: &str) -> bool {
    names_numbered_file(status_part, ".sst")
}

/// Reports whether `status_part` is a path whose file name is a number
/// followed by `suffix`, such as `000124.log`.
fn names_numbered_file(status_part: &str, suffix: &str) -> bool {
    Path::new(status_part)
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .and_then(|file_name| file_name.strip_suffix(suffix))
        .is_some_and(|file_number| {
            !file_number.is_empty() && file_number.bytes().all(|byte| byte.is_ascii_digit())
        })
}

const PER_FILE_PROPERTIES: [&str; 3] = [
    "rocksdb.estimate-live-data-size",
    "rocksdb.total-sst-files-size",
    TABLE_READERS_MEMORY_PROPERTY,
];

const PER_CF_INT_PROPERTIES: [&str; 10] = [
    "rocksdb.size-all-mem-tables",
    "rocksdb.cur-size-active-mem-table",
    "rocksdb.estimate-pending-compaction-bytes",
    "rocksdb.num-running-compactions",
    "rocksdb.num-immutable-mem-table",
    "rocksdb.mem-table-flush-pending",
    "rocksdb.num-running-flushes",
    "rocksdb.compaction-pending",
    "rocksdb.base-level",
    "rocksdb.live-sst-files-size",
];

/// Write-controller properties reported by the whole database instance rather
/// than per column family.
const DB_INT_PROPERTIES: [&str; 2] = [
    "rocksdb.actual-delayed-write-rate",
    "rocksdb.is-write-stopped",
];

/// `cf` label value for DB-level properties, which have no owning column family.
const DB_LEVEL_PROPERTY_CF: &str = "__db__";

/// Per-family table-reader memory that the block cache does not account for.
const TABLE_READERS_MEMORY_PROPERTY: &str = "rocksdb.estimate-table-readers-mem";

#[allow(
    clippy::cast_precision_loss,
    reason = "Prometheus gauges use f64 samples; RocksDB property values are diagnostic magnitudes"
)]
fn u64_to_f64(sample: u64) -> f64 {
    sample as f64
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Prometheus gauges use f64 samples; block cache sizes are diagnostic magnitudes"
)]
fn usize_to_f64(sample: usize) -> f64 {
    sample as f64
}

fn usize_to_u64(bytes: usize) -> u64 {
    u64::try_from(bytes).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    mod fresh_open;
    mod read_only_open;

    use rust_rocksdb::statistics::Histogram;

    use super::*;

    #[test]
    fn resource_gauge_throttle_admits_first_sample_then_holds_within_interval() {
        let throttle = ResourceGaugeThrottle::new(Duration::from_hours(1));
        assert!(throttle.should_sample());
        assert!(!throttle.should_sample());
        assert!(!throttle.should_sample());
    }

    #[test]
    fn only_an_absent_table_file_is_a_missing_table_file() {
        assert!(is_missing_table_file_status(
            &rust_rocksdb::ErrorKind::IOError,
            "IO error: No such file or directory: While open a file for random read: \
             /canonical/000199.sst: No such file or directory"
        ));
        assert!(is_missing_table_file_status(
            &rust_rocksdb::ErrorKind::IOError,
            "IO error: No such file or directory: While open a file for random read: \
             /data/wallet.sst/1234567.sst: No such file or directory"
        ));
        assert!(!is_missing_table_file_status(
            &rust_rocksdb::ErrorKind::IOError,
            "IO error: No such file or directory: /canonical/MANIFEST-000123"
        ));
        // A directory whose name contains `.sst` does not make its MANIFEST or
        // WAL a table file.
        assert!(!is_missing_table_file_status(
            &rust_rocksdb::ErrorKind::IOError,
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /data/wallet.sst/MANIFEST-000123: No such file or directory"
        ));
        assert!(!is_missing_table_file_status(
            &rust_rocksdb::ErrorKind::IOError,
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /data/000123.sst/000124.log: No such file or directory"
        ));
        // Only the status kind rejects this one.
        assert!(!is_missing_table_file_status(
            &rust_rocksdb::ErrorKind::Corruption,
            "IO error: No such file or directory: While open a file for random read: \
             /canonical/000199.sst: No such file or directory"
        ));
        assert!(!is_missing_table_file_status(
            &rust_rocksdb::ErrorKind::Corruption,
            "Corruption: block checksum mismatch: stored = 1, computed = 2 \
             in /canonical/000199.sst offset 0 size 64"
        ));
        assert!(!is_missing_table_file_status(
            &rust_rocksdb::ErrorKind::IOError,
            "IO error: Input/output error: While pread offset 0 len 64: /canonical/000199.sst"
        ));
    }

    #[test]
    fn only_an_absent_manifest_table_or_log_file_is_a_missing_rotated_file() {
        let missing =
            |message| is_missing_rotated_file_status(&rust_rocksdb::ErrorKind::IOError, message);
        assert!(missing(
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /canonical/MANIFEST-000123: No such file or directory"
        ));
        assert!(missing(
            "IO error: No such file or directory: While open a file for random read: \
             /canonical/000199.sst: No such file or directory"
        ));
        assert!(missing(
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /canonical/000124.log: No such file or directory"
        ));
        // The `.ldb` name the engine tries when a table's `.sst` is missing.
        assert!(missing(
            "IO error: No such file or directory: While open a file for random read: \
             /canonical/000199.ldb: No such file or directory"
        ));
        assert!(missing(
            "IO error: No such file or directory: While open a file for random read: \
             /data/wallet.ldb/1234567.ldb: No such file or directory"
        ));
        for message in [
            "IO error: No such file or directory: While open a file for random read: \
             /canonical/server.ldb: No such file or directory",
            "IO error: No such file or directory: While open a file for random read: \
             /canonical/.ldb: No such file or directory",
            "IO error: No such file or directory: While open a file for random read: \
             /canonical/12a.ldb: No such file or directory",
            "IO error: No such file or directory: While open a file for random read: \
             /canonical/000199.ldb.tmp: No such file or directory",
            // A directory named as a table does not make its other files tables.
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /data/000123.ldb/OPTIONS-000007: No such file or directory",
            "IO error: Input/output error: While pread offset 0 len 64: /canonical/000199.ldb",
            "IO error: While open a file for random read: /canonical/000199.ldb: \
             Permission denied",
        ] {
            assert!(!missing(message), "{message}");
        }
        assert!(!is_missing_rotated_file_status(
            &rust_rocksdb::ErrorKind::Corruption,
            "Corruption: No such file or directory: /canonical/000199.ldb"
        ));
        assert!(!is_missing_rotated_file_status(
            &rust_rocksdb::ErrorKind::Corruption,
            "Corruption: block checksum mismatch: stored = 1, computed = 2 \
             in /canonical/000199.ldb offset 0 size 64"
        ));
        // The pinned engine reports a table missing by both names with its
        // `.sst` path, so the secondary's table check keeps that name only.
        assert!(!is_missing_table_file_status(
            &rust_rocksdb::ErrorKind::IOError,
            "IO error: No such file or directory: While open a file for random read: \
             /canonical/000199.ldb: No such file or directory"
        ));
        for message in [
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /canonical/CURRENT: No such file or directory",
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /canonical/server.log: No such file or directory",
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /canonical/.log: No such file or directory",
            "IO error: No such file or directory: While opening a file for sequentially \
             reading: /canonical/MANIFEST-: No such file or directory",
            "IO error: No such file or directory: /data/MANIFEST-000123/OPTIONS-000007",
            "IO error: While opening a file for sequentially reading: \
             /canonical/MANIFEST-000123: Permission denied",
        ] {
            assert!(!missing(message), "{message}");
        }
        assert!(!is_missing_rotated_file_status(
            &rust_rocksdb::ErrorKind::Corruption,
            "Corruption: No such file or directory: /canonical/MANIFEST-000123"
        ));
    }

    #[test]
    fn resource_gauge_throttle_readmits_after_interval() {
        let throttle = ResourceGaugeThrottle::new(Duration::ZERO);
        assert!(throttle.should_sample());
        assert!(throttle.should_sample());
    }

    #[test]
    fn ticker_export_covers_flush_efficiency() {
        for ticker in [
            Ticker::FlushWriteBytes,
            Ticker::MemtablePayloadBytesAtFlush,
            Ticker::MemtableGarbageBytesAtFlush,
        ] {
            assert!(EXPORTED_TICKERS.contains(&ticker));
        }
    }

    #[test]
    fn ticker_export_names_each_ticker_once() {
        let mut names = EXPORTED_TICKERS
            .iter()
            .map(Ticker::name)
            .collect::<Vec<_>>();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), EXPORTED_TICKERS.len());
    }

    #[test]
    fn property_export_covers_flush_and_compaction_pressure() {
        for property in [
            "rocksdb.num-immutable-mem-table",
            "rocksdb.mem-table-flush-pending",
            "rocksdb.num-running-flushes",
            "rocksdb.compaction-pending",
            "rocksdb.estimate-pending-compaction-bytes",
            "rocksdb.num-running-compactions",
            "rocksdb.base-level",
            "rocksdb.live-sst-files-size",
        ] {
            assert!(PER_CF_INT_PROPERTIES.contains(&property));
        }
    }

    #[test]
    fn background_job_limit_is_effective_only_for_primary_posture() {
        let mut budget = RocksDbResourceBudget::for_local_tests();
        budget.max_background_jobs = 6;

        let primary_open = RocksDbOpenRole::Primary {
            path: Path::new("primary"),
        };
        let existing_primary_open = RocksDbOpenRole::ExistingPrimary {
            path: Path::new("primary"),
        };
        let secondary_open = RocksDbOpenRole::Secondary {
            primary_path: Path::new("primary"),
            secondary_path: Path::new("secondary"),
        };
        let probe_open = RocksDbOpenRole::ReadOnlyProbe {
            path: Path::new("primary"),
        };
        assert_eq!(
            primary_open
                .open_posture()
                .effective_max_background_jobs(budget),
            Some(6)
        );
        assert_eq!(
            existing_primary_open
                .open_posture()
                .effective_max_background_jobs(budget),
            Some(6)
        );
        assert_eq!(
            secondary_open
                .open_posture()
                .effective_max_background_jobs(budget),
            None
        );
        assert_eq!(
            probe_open
                .open_posture()
                .effective_max_background_jobs(budget),
            None
        );

        for role in [
            StoreRole::CanonicalPrimary,
            StoreRole::WalletPrimary,
            StoreRole::MaterializedViewPrimary,
        ] {
            assert_eq!(
                role.open_posture().effective_max_background_jobs(budget),
                Some(6)
            );
        }
        for role in [
            StoreRole::CanonicalSecondary,
            StoreRole::TreeStateVerificationSecondary,
            StoreRole::MaterializedViewSecondary,
            StoreRole::WalletSecondary,
        ] {
            assert_eq!(
                role.open_posture().effective_max_background_jobs(budget),
                None
            );
        }
    }

    #[test]
    fn secondary_open_serializes_table_handler_loading() {
        let primary_open = RocksDbOpenRole::Primary {
            path: Path::new("primary"),
        };
        let existing_primary_open = RocksDbOpenRole::ExistingPrimary {
            path: Path::new("primary"),
        };
        let secondary_open = RocksDbOpenRole::Secondary {
            primary_path: Path::new("primary"),
            secondary_path: Path::new("secondary"),
        };
        let probe_open = RocksDbOpenRole::ReadOnlyProbe {
            path: Path::new("primary"),
        };

        assert_eq!(
            primary_open
                .open_posture()
                .effective_max_file_opening_threads(),
            None
        );
        assert_eq!(
            existing_primary_open
                .open_posture()
                .effective_max_file_opening_threads(),
            None
        );
        assert_eq!(
            secondary_open
                .open_posture()
                .effective_max_file_opening_threads(),
            Some(1)
        );
        assert_eq!(
            probe_open
                .open_posture()
                .effective_max_file_opening_threads(),
            Some(1)
        );
    }

    #[test]
    fn shared_cache_resources_require_the_budget_to_name_the_cache_capacity() {
        let budget = RocksDbResourceBudget::for_local_tests();
        let matching = SharedBlockCache::new(budget.block_cache_bytes);
        assert_eq!(matching.capacity_bytes(), budget.block_cache_bytes);
        assert_eq!(
            RocksDbOpenResources::with_shared_block_cache(budget, &matching).validate(),
            Ok(())
        );
        let larger = SharedBlockCache::new(budget.block_cache_bytes * 2);
        assert!(matches!(
            RocksDbOpenResources::with_shared_block_cache(budget, &larger).validate(),
            Err(reason) if reason.contains("shared block cache")
        ));
        assert_eq!(RocksDbOpenResources::from(budget).validate(), Ok(()));
    }

    #[test]
    fn dropped_table_file_blocks_stay_cached_whatever_the_default() {
        let mut options = Options::default();
        options.set_uncache_aggressiveness(300);
        keep_blocks_of_dropped_table_files(&mut options);
        assert_eq!(options.get_uncache_aggressiveness(), 0);
    }

    #[test]
    fn an_open_on_a_shared_cache_reads_through_that_cache() -> Result<(), Box<dyn std::error::Error>>
    {
        let store_dir = tempfile::tempdir()?;
        let budget = RocksDbResourceBudget::for_local_tests();
        let shared = SharedBlockCache::new(budget.block_cache_bytes);
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Primary {
                path: store_dir.path(),
            },
            RocksDbOpenResources::with_shared_block_cache(budget, &shared),
            |cache, _| {
                let mut options = Options::default();
                options.set_block_based_table_factory(&build_block_based_table_factory(cache));
                vec![ColumnFamilyDescriptor::new("rows", options)]
            },
        )?;
        let rows = bounded_open.db.cf_handle("rows").ok_or("rows must open")?;
        bounded_open.db.put_cf(&rows, b"key", vec![7_u8; 4096])?;
        bounded_open.db.flush_cf(&rows)?;
        let cached_before_read = shared.usage_bytes();
        assert_eq!(
            bounded_open.db.get_cf(&rows, b"key")?.map(|row| row.len()),
            Some(4096)
        );
        assert!(shared.usage_bytes() >= cached_before_read + 4096);
        assert_eq!(
            bounded_open.block_cache.get_usage(),
            usize::try_from(shared.usage_bytes())?
        );
        Ok(())
    }

    /// The `default` family, which holds the control rows, reads through the
    /// configured cache instead of a cache `RocksDB` builds for the instance.
    #[test]
    fn the_default_family_reads_through_the_configured_cache()
    -> Result<(), Box<dyn std::error::Error>> {
        let store_dir = tempfile::tempdir()?;
        let budget = RocksDbResourceBudget::for_local_tests();
        let shared = SharedBlockCache::new(budget.block_cache_bytes);
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Primary {
                path: store_dir.path(),
            },
            RocksDbOpenResources::with_shared_block_cache(budget, &shared),
            |_, _| Vec::new(),
        )?;
        bounded_open.db.put(b"control", vec![7_u8; 4096])?;
        bounded_open.db.flush()?;
        let cached_before_read = shared.usage_bytes();
        assert_eq!(
            bounded_open.db.get(b"control")?.map(|row| row.len()),
            Some(4096)
        );
        assert!(shared.usage_bytes() >= cached_before_read + 4096);
        Ok(())
    }

    #[test]
    fn instance_memory_samples_once_per_scrape_interval() {
        let throttle = ResourceGaugeThrottle::for_instance_memory();
        assert_eq!(throttle.interval, Duration::from_secs(15));
        assert!(throttle.should_sample());
        assert!(!throttle.should_sample());
    }

    /// Bytes of each row the shared-cache isolation tests write, large enough
    /// that a read loads a data block of its own.
    const ISOLATION_ROW_BYTES: usize = 64 * 1024;

    fn rows_family(cache: &Cache, _: RocksDbResourceBudget) -> Vec<ColumnFamilyDescriptor> {
        let mut options = Options::default();
        options.set_block_based_table_factory(&build_block_based_table_factory(cache));
        keep_blocks_of_dropped_table_files(&mut options);
        vec![ColumnFamilyDescriptor::new("rows", options)]
    }

    fn open_rows_primary(path: &Path) -> Result<BoundedRocksDbOpen, rust_rocksdb::Error> {
        open_bounded_rocksdb(
            RocksDbOpenRole::Primary { path },
            RocksDbResourceBudget::for_local_tests(),
            rows_family,
        )
    }

    fn open_rows_secondary(
        primary_path: &Path,
        secondary_path: &Path,
        cache: &SharedBlockCache,
    ) -> Result<BoundedRocksDbOpen, rust_rocksdb::Error> {
        open_bounded_rocksdb(
            RocksDbOpenRole::Secondary {
                primary_path,
                secondary_path,
            },
            RocksDbOpenResources::with_shared_block_cache(
                RocksDbResourceBudget::for_local_tests(),
                cache,
            ),
            rows_family,
        )
    }

    /// Writes `fill` repeated as the row under `key` and flushes it to a
    /// table file.
    fn write_row(open: &BoundedRocksDbOpen, fill: u8) -> Result<(), Box<dyn std::error::Error>> {
        let rows = open.db.cf_handle("rows").ok_or("rows must open")?;
        open.db
            .put_cf(&rows, b"key", vec![fill; ISOLATION_ROW_BYTES])?;
        open.db.flush_cf(&rows)?;
        Ok(())
    }

    /// The outcome of one row read, apart from a missing family.
    type RowRead = Result<Option<Vec<u8>>, rust_rocksdb::Error>;

    /// Reads the row under `key`, keeping the read's own error apart from a
    /// missing family.
    fn read_row(open: &BoundedRocksDbOpen) -> Result<RowRead, Box<dyn std::error::Error>> {
        let rows = open.db.cf_handle("rows").ok_or("rows must open")?;
        Ok(open.db.get_cf(&rows, b"key"))
    }

    #[test]
    fn shared_secondary_tickers_include_retired_generations()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let primary_path = root.path().join("primary");
        let primary = open_rows_primary(&primary_path)?;
        write_row(&primary, 1)?;
        let shared = SharedSecondaryResources::new(RocksDbResourceBudget::for_local_tests());
        let generation = |path: &Path| {
            open_bounded_rocksdb(
                RocksDbOpenRole::Secondary {
                    primary_path: &primary_path,
                    secondary_path: path,
                },
                &shared,
                rows_family,
            )
        };
        let first = generation(&root.path().join("first"))?;
        let second = generation(&root.path().join("second"))?;
        let ticker = Ticker::NumberKeysRead;
        let before = second.statistics.get_ticker_count(ticker);
        assert!(read_row(&first)??.is_some());
        assert!(read_row(&second)??.is_some());
        assert_eq!(first.statistics.get_ticker_count(ticker), before + 2);
        drop(first);
        assert_eq!(second.statistics.get_ticker_count(ticker), before + 2);
        assert!(read_row(&second)??.is_some());
        assert_eq!(second.statistics.get_ticker_count(ticker), before + 3);
        drop(second);
        assert_eq!(shared.options.get_ticker_count(ticker), before + 3);
        let reopened = generation(&root.path().join("second"))?;
        assert!(read_row(&reopened)??.is_some());
        assert_eq!(shared.options.get_ticker_count(ticker), before + 4);
        Ok(())
    }

    #[test]
    fn statistics_off_omits_shared_tickers() -> Result<(), Box<dyn std::error::Error>> {
        let mut budget = RocksDbResourceBudget::for_local_tests();
        budget.statistics_level = RocksDbStatisticsLevel::Off;
        let root = tempfile::tempdir()?;
        let primary_path = root.path().join("primary");
        let primary = open_rows_primary(&primary_path)?;
        write_row(&primary, 1)?;
        let shared = SharedSecondaryResources::new(budget);
        let secondary = open_bounded_rocksdb(
            RocksDbOpenRole::Secondary {
                primary_path: &primary_path,
                secondary_path: &root.path().join("secondary"),
            },
            &shared,
            rows_family,
        )?;
        assert!(read_row(&secondary)??.is_some());
        assert_eq!(
            secondary
                .statistics
                .get_ticker_count(Ticker::NumberKeysRead),
            0
        );
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        metrics::with_local_recorder(&recorder, || {
            shared.record_resource_gauges(StoreRole::WalletSecondary);
        });
        let exposition = recorder.handle().render();
        assert!(exposition.contains("zinder_store_block_cache_capacity_bytes"));
        assert!(!exposition.contains("zinder_store_rocksdb_ticker"));
        Ok(())
    }

    // Both primary metrics tests share occupancy state for canonical_primary/rows.
    static PRIMARY_LEVEL_GAUGE_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn primary_reports_level_counts_without_expensive_properties()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let mut primary = open_rows_primary(root.path())?;
        primary.resource_gauge_throttle = ResourceGaugeThrottle::new(Duration::ZERO);
        write_row(&primary, 7)?;
        assert!(read_row(&primary)??.is_some());
        let _level_gauge_guard = PRIMARY_LEVEL_GAUGE_TEST_LOCK.lock();
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        let record = || primary.record_resource_gauges(StoreRole::CanonicalPrimary, &["rows"]);
        record();
        let first = recorder.handle().render();
        let property = |exposition: &str, label: &str| {
            primary_gauge(exposition, "zinder_store_rocksdb_property{", label)
        };
        assert_eq!(property(&first, "rocksdb.num-files-at-level0"), Some(1.0));
        assert_eq!(property(&first, "rocksdb.num-files-at-level1"), None);
        for per_file_property in super::PER_FILE_PROPERTIES {
            assert_eq!(property(&first, per_file_property), None);
        }
        assert!(!first.contains("compression-ratio-at-level"));
        assert!(!first.contains("zinder_store_table_metadata_bytes"));
        assert!(first.contains("zinder_store_block_cache_usage_bytes"));
        assert!(!first.contains("zinder_store_block_cache_entries"));
        assert!(!first.contains("zinder_store_block_cache_entry_bytes"));
        let rows = primary.db.cf_handle("rows").ok_or("rows must open")?;
        primary
            .db
            .compact_range_cf(&rows, None::<&[u8]>, None::<&[u8]>);
        record();
        let compacted = recorder.handle().render();
        assert_eq!(
            property(&compacted, "rocksdb.num-files-at-level0"),
            Some(0.0)
        );
        let occupied_property = (1..=6)
            .map(|level| format!("rocksdb.num-files-at-level{level}"))
            .find(|name| property(&compacted, name) == Some(1.0))
            .ok_or("compaction must move the SST above level 0")?;
        drop(rows);
        drop(primary);

        let empty = tempfile::tempdir()?;
        let reopened = open_rows_primary(empty.path())?;
        reopened.record_resource_gauges(StoreRole::CanonicalPrimary, &["rows"]);
        let after_reopen = recorder.handle().render();
        assert_eq!(property(&after_reopen, &occupied_property), Some(0.0));
        Ok(())
    }

    #[test]
    fn secondary_exports_cache_composition_on_explicit_sample()
    -> Result<(), Box<dyn std::error::Error>> {
        let primary_dir = tempfile::tempdir()?;
        let secondary_dir = tempfile::tempdir()?;
        let primary = open_rows_primary(primary_dir.path())?;
        write_row(&primary, 7)?;
        let budget = RocksDbResourceBudget::for_local_tests();
        let cache = SharedBlockCache::new(budget.block_cache_bytes);
        let secondary = open_rows_secondary(primary_dir.path(), secondary_dir.path(), &cache)?;
        assert!(read_row(&secondary)??.is_some());

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        secondary.record_block_cache_entry_gauges(StoreRole::CanonicalSecondary);
        let exposition = recorder.handle().render();
        assert!(exposition.lines().any(|line| {
            line.starts_with("zinder_store_block_cache_entries{")
                && line.contains("entry_role=\"Misc\"")
                && line.contains("store_role=\"canonical_secondary\"")
                && line
                    .rsplit_once(' ')
                    .is_some_and(|(_, count)| count.parse::<f64>().is_ok_and(|count| count > 0.0))
        }));
        assert!(exposition.contains("zinder_store_block_cache_entry_bytes"));
        Ok(())
    }

    #[test]
    fn primary_reports_live_sst_files_size_for_flushed_column_families()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let mut primary = open_bounded_rocksdb(
            RocksDbOpenRole::Primary { path: root.path() },
            RocksDbResourceBudget::for_local_tests(),
            |cache, _| {
                ["rows", "empty"]
                    .into_iter()
                    .map(|name| {
                        let mut options = Options::default();
                        options
                            .set_block_based_table_factory(&build_block_based_table_factory(cache));
                        keep_blocks_of_dropped_table_files(&mut options);
                        ColumnFamilyDescriptor::new(name, options)
                    })
                    .collect()
            },
        )?;
        primary.resource_gauge_throttle = ResourceGaugeThrottle::new(Duration::ZERO);
        write_row(&primary, 7)?;
        let rows = primary.db.cf_handle("rows").ok_or("rows must open")?;
        let expected_bytes = primary
            .db
            .property_int_value_cf(&rows, "rocksdb.live-sst-files-size")?
            .ok_or("flushed column family must report live SST size")?;
        assert!(expected_bytes > 0);
        drop(rows);

        let _level_gauge_guard = PRIMARY_LEVEL_GAUGE_TEST_LOCK.lock();
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        primary.record_resource_gauges(StoreRole::CanonicalPrimary, &["rows", "empty"]);
        let exposition = recorder.handle().render();
        assert_eq!(
            cf_property_gauge(
                &exposition,
                "canonical_primary",
                "rows",
                "rocksdb.live-sst-files-size"
            ),
            Some(u64_to_f64(expected_bytes))
        );
        assert_eq!(
            cf_property_gauge(
                &exposition,
                "canonical_primary",
                "empty",
                "rocksdb.live-sst-files-size"
            ),
            Some(0.0)
        );
        for per_file_property in super::PER_FILE_PROPERTIES {
            assert_eq!(
                cf_property_gauge(&exposition, "canonical_primary", "rows", per_file_property),
                None
            );
        }
        Ok(())
    }

    #[test]
    fn secondary_column_family_property_gauges_report_live_sst_size_without_cache_or_tickers()
    -> Result<(), Box<dyn std::error::Error>> {
        let primary_dir = tempfile::tempdir()?;
        let secondary_dir = tempfile::tempdir()?;
        let primary = open_rows_primary(primary_dir.path())?;
        write_row(&primary, 7)?;
        let budget = RocksDbResourceBudget::for_local_tests();
        let shared = SharedSecondaryResources::new(budget);
        let secondary = open_bounded_rocksdb(
            RocksDbOpenRole::Secondary {
                primary_path: primary_dir.path(),
                secondary_path: secondary_dir.path(),
            },
            &shared,
            rows_family,
        )?;
        let rows = secondary.db.cf_handle("rows").ok_or("rows must open")?;
        let expected_bytes = secondary
            .db
            .property_int_value_cf(&rows, "rocksdb.live-sst-files-size")?
            .ok_or("secondary must report live SST size")?;
        assert!(expected_bytes > 0);
        drop(rows);

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        secondary.record_column_family_property_gauges(StoreRole::CanonicalSecondary, &["rows"]);
        let exposition = recorder.handle().render();
        assert_eq!(
            cf_property_gauge(
                &exposition,
                "canonical_secondary",
                "rows",
                "rocksdb.live-sst-files-size"
            ),
            Some(u64_to_f64(expected_bytes))
        );
        assert_eq!(
            cf_property_gauge(
                &exposition,
                "canonical_secondary",
                "rows",
                "rocksdb.num-files-at-level0"
            ),
            Some(1.0)
        );
        for per_file_property in super::PER_FILE_PROPERTIES {
            assert_eq!(
                cf_property_gauge(
                    &exposition,
                    "canonical_secondary",
                    "rows",
                    per_file_property
                ),
                None
            );
        }
        assert!(!exposition.contains("zinder_store_block_cache_"));
        assert!(!exposition.contains("zinder_store_rocksdb_ticker"));
        assert!(!exposition.contains("zinder_store_wal_bytes"));
        Ok(())
    }

    fn cf_property_gauge(
        exposition: &str,
        store_role: &str,
        cf: &str,
        property: &str,
    ) -> Option<f64> {
        let role_label = format!("store_role=\"{store_role}\"");
        let cf_label = format!("cf=\"{cf}\"");
        let property_label = format!("property=\"{property}\"");
        let line = exposition.lines().find(|line| {
            line.starts_with("zinder_store_rocksdb_property{")
                && line.contains(&role_label)
                && line.contains(&cf_label)
                && line.contains(&property_label)
        })?;
        line.rsplit_once(' ')?.1.parse().ok()
    }

    fn primary_gauge(exposition: &str, metric: &str, label: &str) -> Option<f64> {
        let line = exposition.lines().find(|line| {
            line.starts_with(metric)
                && line.contains(label)
                && line.contains("store_role=\"canonical_primary\"")
        })?;
        line.rsplit_once(' ')?.1.parse().ok()
    }

    fn table_file_names(store: &Path) -> Result<Vec<String>, std::io::Error> {
        let mut names = fs::read_dir(store)?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.extension().is_some_and(|extension| extension == "sst"))
            .filter_map(|path| Some(path.file_name()?.to_string_lossy().into_owned()))
            .collect::<Vec<_>>();
        names.sort_unstable();
        Ok(names)
    }

    /// A secondary frozen at an older epoch never reads a newer epoch's row
    /// through the shared cache.
    ///
    /// It keeps reading its own row after a sibling on the same cache loads
    /// the newer version of that row. After compaction deletes its file, it
    /// reads its own row or fails with a missing table file.
    #[test]
    fn a_frozen_secondary_never_reads_a_newer_epoch_through_the_shared_cache()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let primary_path = root.path().join("primary");
        let primary = open_rows_primary(&primary_path)?;
        write_row(&primary, 1)?;
        let cache =
            SharedBlockCache::new(RocksDbResourceBudget::for_local_tests().block_cache_bytes);
        let frozen = open_rows_secondary(&primary_path, &root.path().join("frozen"), &cache)?;
        let current = open_rows_secondary(&primary_path, &root.path().join("current"), &cache)?;
        assert_eq!(read_row(&frozen)??, Some(vec![1; ISOLATION_ROW_BYTES]));
        assert_eq!(read_row(&current)??, Some(vec![1; ISOLATION_ROW_BYTES]));

        write_row(&primary, 2)?;
        current.db.try_catch_up_with_primary()?;
        assert_eq!(read_row(&current)??, Some(vec![2; ISOLATION_ROW_BYTES]));
        assert_eq!(read_row(&frozen)??, Some(vec![1; ISOLATION_ROW_BYTES]));
        assert_eq!(read_row(&current)??, Some(vec![2; ISOLATION_ROW_BYTES]));

        {
            let rows = primary.db.cf_handle("rows").ok_or("rows must open")?;
            primary
                .db
                .compact_range_cf(&rows, None::<&[u8]>, None::<&[u8]>);
        }
        current.db.try_catch_up_with_primary()?;
        assert_eq!(read_row(&current)??, Some(vec![2; ISOLATION_ROW_BYTES]));
        match read_row(&frozen)? {
            Ok(found) => assert_eq!(found, Some(vec![1; ISOLATION_ROW_BYTES])),
            Err(error) => assert!(is_missing_table_file_error(&error), "{error}"),
        }
        Ok(())
    }

    /// A secondary of a recreated store never reads the old store's blocks.
    ///
    /// The store recreated at the same path reuses the old table-file
    /// numbers, and a secondary of the new store on the warm cache still
    /// reads the new store's row.
    #[test]
    fn a_recreated_store_never_reads_the_old_stores_blocks()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let primary_path = root.path().join("primary");
        let secondary_path = root.path().join("secondary");
        let cache =
            SharedBlockCache::new(RocksDbResourceBudget::for_local_tests().block_cache_bytes);
        let old_files = {
            let primary = open_rows_primary(&primary_path)?;
            write_row(&primary, 1)?;
            let secondary = open_rows_secondary(&primary_path, &secondary_path, &cache)?;
            assert_eq!(read_row(&secondary)??, Some(vec![1; ISOLATION_ROW_BYTES]));
            table_file_names(&primary_path)?
        };
        let cached_old = cache.usage_bytes();
        fs::remove_dir_all(&primary_path)?;
        fs::remove_dir_all(&secondary_path)?;

        let primary = open_rows_primary(&primary_path)?;
        write_row(&primary, 2)?;
        assert_eq!(
            table_file_names(&primary_path)?,
            old_files,
            "the recreated store must reuse the old table-file numbers"
        );
        let secondary = open_rows_secondary(&primary_path, &secondary_path, &cache)?;
        assert_eq!(read_row(&secondary)??, Some(vec![2; ISOLATION_ROW_BYTES]));
        assert!(cache.usage_bytes() > cached_old);
        Ok(())
    }

    #[test]
    fn existing_primary_never_creates_a_missing_store() -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempfile::TempDir::new()?;
        let path = temporary.path().join("missing-store");
        let result = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path: &path },
            RocksDbResourceBudget::for_local_tests(),
            |_, _| Vec::new(),
        );
        assert!(result.is_err());
        assert!(!path.exists());
        Ok(())
    }

    #[test]
    fn buffered_preference_skips_the_direct_attempt() -> Result<(), Box<dyn std::error::Error>> {
        let store_dir = tempfile::tempdir()?;
        let mut budget = RocksDbResourceBudget::for_local_tests();
        budget.preferred_io_mode = RocksDbIoMode::Buffered;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Primary {
                path: store_dir.path(),
            },
            budget,
            |_, _| Vec::new(),
        )?;
        assert_eq!(bounded_open.io_mode, RocksDbIoMode::Buffered);
        Ok(())
    }

    #[test]
    fn read_only_probe_never_creates_a_missing_store() -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempfile::TempDir::new()?;
        let path = temporary.path().join("missing-probe-store");
        let outcome = open_bounded_rocksdb_read_only_probe(
            &path,
            &[DEFAULT_COLUMN_FAMILY_NAME],
            RocksDbResourceBudget::read_only_probe_defaults(),
        );
        assert!(outcome.is_err());
        assert!(!path.exists());
        Ok(())
    }

    #[test]
    fn only_a_schema_inspection_of_a_directory_skips_the_listing_before_a_probe_open()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempfile::tempdir()?;
        let store = temporary.path().join("store");
        drop(open_rows_primary(&store)?);
        let budget = RocksDbResourceBudget::read_only_probe_defaults;

        let before = column_family_listings();
        drop(open_bounded_rocksdb_read_only_probe(
            &store,
            &[DEFAULT_COLUMN_FAMILY_NAME],
            budget(),
        )?);
        assert_eq!(column_family_listings() - before, 1);
        let before = column_family_listings();
        drop(open_bounded_rocksdb_read_only_probe(
            &store,
            &[DEFAULT_COLUMN_FAMILY_NAME],
            RocksDbOpenResources::for_schema_inspection(budget()),
        )?);
        assert_eq!(column_family_listings() - before, 0);

        // An existing primary open lists even with these resources.
        let before = column_family_listings();
        drop(open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path: &store },
            RocksDbOpenResources::for_schema_inspection(RocksDbResourceBudget::for_local_tests()),
            rows_family,
        )?);
        assert_eq!(column_family_listings() - before, 1);

        // Neither probe creates anything at a missing path, a dangling link,
        // or a path below a dangling link, such as `volume/store` and
        // `volume/nested/store` while `volume` is unmounted: the inspection
        // lists there too, and the listing fails.
        let missing = temporary.path().join("missing");
        let dangling = temporary.path().join("dangling");
        let unmounted = temporary.path().join("unmounted");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&unmounted, &dangling)?;
        let below_dangling = dangling.join("store");
        let nested_below_dangling = dangling.join("nested").join("store");
        for path in [&missing, &dangling, &below_dangling, &nested_below_dangling] {
            for resources in [
                RocksDbOpenResources::from(budget()),
                RocksDbOpenResources::for_schema_inspection(budget()),
            ] {
                let before = column_family_listings();
                assert!(
                    open_bounded_rocksdb_read_only_probe(
                        path,
                        &[DEFAULT_COLUMN_FAMILY_NAME],
                        resources
                    )
                    .is_err()
                );
                assert_eq!(column_family_listings() - before, 1);
                assert!(!missing.exists());
                assert!(!unmounted.exists());
            }
        }
        Ok(())
    }

    #[test]
    fn a_schema_inspection_of_a_directory_without_a_store_fails_unchanged()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempfile::tempdir()?;
        let empty = temporary.path().join("empty");
        fs::create_dir(&empty)?;
        let without_current = temporary.path().join("without-current");
        drop(open_rows_primary(&without_current)?);
        fs::remove_file(without_current.join("CURRENT"))?;
        let garbled_current = temporary.path().join("garbled-current");
        drop(open_rows_primary(&garbled_current)?);
        fs::write(garbled_current.join("CURRENT"), b"not a manifest name\n")?;
        for path in [&empty, &without_current, &garbled_current] {
            let entries = |path: &Path| -> std::io::Result<Vec<(std::ffi::OsString, u64)>> {
                let mut entries = fs::read_dir(path)?
                    .map(|entry| {
                        let entry = entry?;
                        Ok((entry.file_name(), entry.metadata()?.len()))
                    })
                    .collect::<std::io::Result<Vec<_>>>()?;
                entries.sort_unstable();
                Ok(entries)
            };
            let before = entries(path)?;
            let listings = column_family_listings();
            let outcome = open_bounded_rocksdb_read_only_probe(
                path,
                &[DEFAULT_COLUMN_FAMILY_NAME],
                RocksDbOpenResources::for_schema_inspection(
                    RocksDbResourceBudget::read_only_probe_defaults(),
                ),
            );
            let error = outcome
                .err()
                .ok_or_else(|| format!("{} must not open", path.display()))?;
            assert_eq!(column_family_listings() - listings, 0);
            assert!(
                matches!(
                    error.kind(),
                    rust_rocksdb::ErrorKind::IOError | rust_rocksdb::ErrorKind::Corruption
                ),
                "{}: {error}",
                path.display()
            );
            assert_eq!(entries(path)?, before, "{} changed", path.display());
        }
        Ok(())
    }

    #[test]
    fn read_only_probe_uses_minimum_cache_unless_shared_cache_is_supplied()
    -> Result<(), Box<dyn std::error::Error>> {
        let store_dir = tempfile::tempdir()?;
        {
            let primary = open_rows_primary(store_dir.path())?;
            write_row(&primary, 9)?;
        }
        let column_families = DB::list_cf(&Options::default(), store_dir.path())?;
        let writer_budget = RocksDbResourceBudget::canonical_writer_defaults();
        let private_probe = open_bounded_rocksdb_read_only_probe(
            store_dir.path(),
            &column_families,
            writer_budget,
        )?;
        assert_eq!(
            usize_to_u64(private_probe.block_cache.get_capacity()),
            RocksDbResourceBudget::MIN_BLOCK_CACHE_BYTES
        );
        drop(private_probe);

        let local_budget = RocksDbResourceBudget::for_local_tests();
        let resources = SharedSecondaryResources::new(local_budget);
        let shared = resources.block_cache();
        let shared_probe =
            open_bounded_rocksdb_read_only_probe(store_dir.path(), &column_families, &resources)?;
        assert_eq!(
            usize_to_u64(shared_probe.block_cache.get_capacity()),
            shared.capacity_bytes()
        );
        let cached_before = shared.usage_bytes();
        assert_eq!(
            read_row(&shared_probe)??,
            Some(vec![9; ISOLATION_ROW_BYTES])
        );
        assert!(shared.usage_bytes() >= cached_before + u64::try_from(ISOLATION_ROW_BYTES)?);
        assert_eq!(
            resources.options.get_ticker_count(Ticker::NumberKeysRead),
            0
        );
        Ok(())
    }

    #[test]
    fn read_only_probe_buffered_preference_skips_direct_io()
    -> Result<(), Box<dyn std::error::Error>> {
        let store_dir = tempfile::tempdir()?;
        {
            let primary = open_rows_primary(store_dir.path())?;
            write_row(&primary, 3)?;
        }
        let column_families = DB::list_cf(&Options::default(), store_dir.path())?;
        let mut budget = RocksDbResourceBudget::read_only_probe_defaults();
        budget.preferred_io_mode = RocksDbIoMode::Buffered;
        let probe =
            open_bounded_rocksdb_read_only_probe(store_dir.path(), &column_families, budget)?;
        assert_eq!(probe.io_mode, RocksDbIoMode::Buffered);
        Ok(())
    }

    fn build_store_with_many_ssts(
        path: &Path,
        payload_table_count: u32,
    ) -> Result<usize, Box<dyn std::error::Error>> {
        let primary = open_bounded_rocksdb(
            RocksDbOpenRole::Primary { path },
            RocksDbResourceBudget::for_local_tests(),
            |cache, _| {
                let mut options = Options::default();
                options.set_block_based_table_factory(&build_block_based_table_factory(cache));
                options.set_disable_auto_compactions(true);
                vec![ColumnFamilyDescriptor::new("payload", options)]
            },
        )?;
        primary.db.put(b"control", b"ready")?;
        primary.db.flush()?;
        let payload_cf = primary.db.cf_handle("payload").ok_or("payload must open")?;
        let mut flush = rust_rocksdb::FlushOptions::default();
        flush.set_allow_write_stall(true);
        for batch_index in 0..payload_table_count {
            for row_offset in 0_u32..8 {
                let key = (batch_index * 8 + row_offset).to_be_bytes();
                primary.db.put_cf(&payload_cf, key, vec![0x5A_u8; 2048])?;
            }
            primary.db.flush_cf_opt(&payload_cf, &flush)?;
        }
        drop(payload_cf);
        drop(primary);
        Ok(table_file_names(path)?.len())
    }

    #[test]
    fn read_only_probe_bounds_table_opens_and_table_reader_memory_when_ssts_exceed_max_open_files()
    -> Result<(), Box<dyn std::error::Error>> {
        let store_dir = tempfile::tempdir()?;
        let probe_budget = RocksDbResourceBudget::read_only_probe_defaults();
        let payload_table_count = u32::try_from(probe_budget.max_open_files)? + 16;
        let sst_count = build_store_with_many_ssts(store_dir.path(), payload_table_count)?;
        assert!(sst_count > usize::try_from(probe_budget.max_open_files)?);

        let column_families = DB::list_cf(&Options::default(), store_dir.path())?;
        let bounded_probe =
            open_bounded_rocksdb_read_only_probe(store_dir.path(), &column_families, probe_budget)?;
        assert_eq!(bounded_probe.db.get(b"control")?, Some(b"ready".to_vec()));
        let bounded_file_opens = bounded_probe
            .statistics
            .get_ticker_count(Ticker::NoFileOpens);
        let bounded_table_reader_bytes = bounded_probe.instance_memory().table_reader_bytes;
        assert!(bounded_file_opens > 0);
        assert!(
            bounded_file_opens < u64::try_from(probe_budget.max_open_files)?,
            "bounded probe opened {bounded_file_opens} tables with max_open_files={} across {sst_count} SSTs",
            probe_budget.max_open_files
        );
        drop(bounded_probe);

        let mut unbounded_options = Options::default();
        unbounded_options.enable_statistics();
        let unbounded_db = DB::open_cf_for_read_only(
            &unbounded_options,
            store_dir.path(),
            &column_families,
            false,
        )?;
        let unbounded_file_opens = unbounded_options.get_ticker_count(Ticker::NoFileOpens);
        let unbounded_table_reader_bytes = column_families
            .iter()
            .filter_map(|name| unbounded_db.cf_handle(name))
            .filter_map(|handle| {
                unbounded_db
                    .property_int_value_cf(&handle, TABLE_READERS_MEMORY_PROPERTY)
                    .ok()
                    .flatten()
            })
            .fold(0_u64, u64::saturating_add);
        assert!(unbounded_file_opens >= u64::from(payload_table_count));
        assert!(bounded_file_opens < unbounded_file_opens);
        assert!(
            bounded_table_reader_bytes < unbounded_table_reader_bytes,
            "bounded table_reader_bytes={bounded_table_reader_bytes} must stay below unbounded={unbounded_table_reader_bytes}"
        );
        Ok(())
    }

    #[test]
    fn ticker_export_runs_on_an_open_store() -> Result<(), Box<dyn std::error::Error>> {
        record_gauges_on_fresh_store(RocksDbResourceBudget::for_local_tests())
    }

    #[test]
    fn ticker_export_runs_on_an_open_store_with_statistics_off()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut budget = RocksDbResourceBudget::for_local_tests();
        budget.statistics_level = RocksDbStatisticsLevel::Off;
        record_gauges_on_fresh_store(budget)
    }

    #[test]
    fn the_capacity_gauge_reports_the_cache_the_instance_reads_through()
    -> Result<(), Box<dyn std::error::Error>> {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let rendered_metrics = recorder.handle();
        let store_dir = tempfile::tempdir()?;
        let budget = RocksDbResourceBudget::for_local_tests();
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Primary {
                path: store_dir.path(),
            },
            budget,
            |_, _| Vec::new(),
        )?;
        let mut stated_budget = budget;
        stated_budget.block_cache_bytes = budget.block_cache_bytes * 2;
        metrics::with_local_recorder(&recorder, || {
            record_rocksdb_resource_gauges(&RocksDbResourceGaugeInputs {
                db: &bounded_open.db,
                store_role: StoreRole::CanonicalPrimary,
                column_family_names: &["default"],
                block_cache: &bounded_open.block_cache,
                write_buffer_manager: &bounded_open.write_buffer_manager,
                statistics: &bounded_open.statistics,
                io_mode: bounded_open.io_mode,
                resource_budget: stated_budget,
            });
        });
        let capacity = rendered_metrics.render().lines().find_map(|line| {
            line.strip_prefix(
                "zinder_store_block_cache_capacity_bytes{store_role=\"canonical_primary\"} ",
            )?
            .parse::<f64>()
            .ok()
        });
        assert_eq!(
            capacity,
            Some(f64::from(u32::try_from(budget.block_cache_bytes)?))
        );
        Ok(())
    }

    #[test]
    fn tickers_statistics_level_collects_no_histograms() -> Result<(), Box<dyn std::error::Error>> {
        let mut budget = RocksDbResourceBudget::for_local_tests();
        budget.statistics_level = RocksDbStatisticsLevel::Tickers;
        assert_eq!(write_one_key_and_count_statistics(budget)?, (1, 0));
        Ok(())
    }

    #[test]
    fn full_statistics_level_collects_histograms() -> Result<(), Box<dyn std::error::Error>> {
        let mut budget = RocksDbResourceBudget::for_local_tests();
        budget.statistics_level = RocksDbStatisticsLevel::Full;
        assert_eq!(write_one_key_and_count_statistics(budget)?, (1, 1));
        Ok(())
    }

    /// Writes one key and returns the keys-written ticker and the number of
    /// samples in the bytes-per-write histogram.
    fn write_one_key_and_count_statistics(
        budget: RocksDbResourceBudget,
    ) -> Result<(u64, u64), Box<dyn std::error::Error>> {
        let store_dir = tempfile::tempdir()?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Primary {
                path: store_dir.path(),
            },
            budget,
            |_, _| Vec::new(),
        )?;
        bounded_open.db.put(b"key", b"row")?;
        let statistics = &bounded_open.statistics;
        Ok((
            statistics.get_ticker_count(Ticker::NumberKeysWritten),
            statistics
                .get_histogram_data(Histogram::BytesPerWrite)
                .count(),
        ))
    }

    #[test]
    fn bounded_writer_reads_an_older_table_and_flushes_format_seven()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::{Read, Seek, SeekFrom};

        let store_dir = tempfile::tempdir()?;
        let mut older_table = BlockBasedOptions::default();
        older_table.set_format_version(6);
        let mut options = Options::default();
        options.create_if_missing(true);
        options.set_block_based_table_factory(&older_table);
        {
            let db = DB::open(&options, store_dir.path())?;
            db.put(b"existing", b"old row")?;
            db.flush()?;
        }
        let opened = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary {
                path: store_dir.path(),
            },
            RocksDbResourceBudget::for_local_tests(),
            |_, _| Vec::new(),
        )?;
        assert_eq!(
            opened.db.get(b"existing")?.as_deref(),
            Some(b"old row".as_slice())
        );
        opened.db.put(b"new", b"new row")?;
        opened.db.flush()?;

        let mut versions = Vec::new();
        for table in opened.db.live_files()? {
            let mut sst =
                fs::File::open(store_dir.path().join(table.name.trim_start_matches('/')))?;
            // The block-based footer ends with a little-endian u32 version and u64 magic.
            sst.seek(SeekFrom::End(-12))?;
            let mut version = [0; 4];
            let mut magic = [0; 8];
            sst.read_exact(&mut version)?;
            sst.read_exact(&mut magic)?;
            assert_eq!(u64::from_le_bytes(magic), 0x88e2_41b7_85f4_cff7);
            versions.push(u32::from_le_bytes(version));
        }
        versions.sort_unstable();
        assert_eq!(versions, [6, 7]);
        Ok(())
    }

    #[test]
    fn a_failed_direct_open_logs_the_error_and_retries_buffered()
    -> Result<(), Box<dyn std::error::Error>> {
        let file = tempfile::NamedTempFile::new()?;
        let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
        let attempts = std::cell::Cell::new(0);
        let opened = open_bounded_rocksdb(
            RocksDbOpenRole::Primary { path: file.path() },
            RocksDbResourceBudget::for_local_tests(),
            |_, _| {
                attempts.set(attempts.get() + 1);
                Vec::new()
            },
        );
        assert!(opened.is_err());
        assert_eq!(attempts.get(), 2);
        assert!(capture.any(|event| {
            event.field("event") == Some("rocksdb_direct_io_open_failed")
                && event.field("error").is_some()
        }));
        Ok(())
    }

    #[test]
    fn default_family_uses_snappy_and_the_configured_write_buffers()
    -> Result<(), Box<dyn std::error::Error>> {
        let store_dir = tempfile::tempdir()?;
        let mut budget = RocksDbResourceBudget::for_local_tests();
        budget.max_write_buffer_count = 3;
        let _bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Primary {
                path: store_dir.path(),
            },
            budget,
            |_, _| vec![ColumnFamilyDescriptor::new("rows", Options::default())],
        )?;
        let options = persisted_family_options(store_dir.path(), DEFAULT_COLUMN_FAMILY_NAME)?;
        for (name, expected) in [
            ("compression", "kSnappyCompression".to_owned()),
            ("write_buffer_size", budget.write_buffer_bytes.to_string()),
            (
                "max_write_buffer_number",
                budget.max_write_buffer_count.to_string(),
            ),
        ] {
            assert_eq!(options.get(name), Some(&expected), "{name}");
        }
        Ok(())
    }

    /// Reads the settings for `family` from the newest `OPTIONS-*` file, which
    /// `RocksDB` writes on every open from the options it applied.
    fn persisted_family_options(
        store: &Path,
        family: &str,
    ) -> Result<std::collections::BTreeMap<String, String>, Box<dyn std::error::Error>> {
        let mut newest: Option<(u64, String)> = None;
        for entry in fs::read_dir(store)? {
            let file_name = entry?
                .file_name()
                .into_string()
                .map_err(|_| "store file name is not UTF-8")?;
            let Some(number) = file_name.strip_prefix("OPTIONS-") else {
                continue;
            };
            let number = number.parse::<u64>()?;
            if newest
                .as_ref()
                .is_none_or(|(newest_number, _)| number > *newest_number)
            {
                newest = Some((number, file_name));
            }
        }
        let (_, file_name) = newest.ok_or("store has no OPTIONS file")?;
        let options_text = fs::read_to_string(store.join(file_name))?;
        let section = format!("[CFOptions \"{family}\"]");
        Ok(options_text
            .lines()
            .skip_while(|line| *line != section)
            .skip(1)
            .take_while(|line| !line.starts_with('['))
            .filter_map(|line| line.trim().split_once('='))
            .map(|(name, setting)| (name.to_owned(), setting.to_owned()))
            .collect())
    }

    fn record_gauges_on_fresh_store(
        budget: RocksDbResourceBudget,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let store_dir = tempfile::tempdir()?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Primary {
                path: store_dir.path(),
            },
            budget,
            |_, _| Vec::new(),
        )?;
        record_rocksdb_resource_gauges(&RocksDbResourceGaugeInputs {
            db: &bounded_open.db,
            store_role: StoreRole::CanonicalPrimary,
            column_family_names: &["default"],
            block_cache: &bounded_open.block_cache,
            write_buffer_manager: &bounded_open.write_buffer_manager,
            statistics: &bounded_open.statistics,
            io_mode: bounded_open.io_mode,
            resource_budget: budget,
        });
        Ok(())
    }

    #[test]
    fn recording_cache_fits_header_indexes_at_smaller_budgets() {
        const MIB: usize = 1024 * 1024;
        for (capacity, bits) in [(4, 0), (7, 0), (8, 1), (12, 1), (64, 4), (256, 6), (512, 6)] {
            assert_eq!(recording_cache_shard_bits(capacity * MIB), bits);
        }
    }

    #[test]
    fn recording_secondary_retains_blocks_larger_than_one_default_shard()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let primary_path = root.path().join("primary");
        let primary = open_rows_primary(&primary_path)?;
        let rows = primary.db.cf_handle("rows").ok_or("rows must open")?;
        let payload = vec![5; 2 * 1024 * 1024];
        primary.db.put_cf(&rows, b"key", &payload)?;
        primary.db.flush_cf(&rows)?;

        let mut budget = RocksDbResourceBudget::for_local_tests();
        budget.block_cache_bytes = 64 * 1024 * 1024;
        for (name, resources, expected_hits) in [
            ("default", RocksDbOpenResources::from(budget), 0),
            (
                "recorder",
                RocksDbOpenResources::for_spent_output_recording(budget),
                1,
            ),
        ] {
            let secondary = open_bounded_rocksdb(
                RocksDbOpenRole::Secondary {
                    primary_path: &primary_path,
                    secondary_path: &root.path().join(name),
                },
                resources,
                rows_family,
            )?;
            assert_eq!(
                usize_to_u64(secondary.block_cache.get_capacity()),
                budget.block_cache_bytes
            );
            let hits = || {
                secondary
                    .statistics
                    .get_ticker_count(Ticker::BlockCacheDataHit)
            };
            assert_eq!(read_row(&secondary)??.as_ref(), Some(&payload));
            let hits_before = hits();
            assert_eq!(read_row(&secondary)??.as_ref(), Some(&payload));
            assert_eq!(hits() - hits_before, expected_hits, "{name}");
        }
        Ok(())
    }
}
