//! `RocksDB` wrapper for the materialized-view plane.
//!
//! `MaterializedViewStore` is intentionally separate from `zinder_store::RocksDbCanonicalStore`:
//! it lives in its own filesystem path, has its own column families, and uses
//! its own schema version. The two stores never share keys.
//!
//! Both stores share one source of truth for `RocksDB` option choices:
//! [`zinder_store::open_bounded_rocksdb`] from
//! [ADR-0005](../../../../docs/adrs/0005-bounded-process-memory.md).
//! That keeps the bulk-catchup-OOM trap, which is a property of unbounded
//! `RocksDB` defaults rather than the canonical store's specific layout,
//! impossible to recur in the materialized-view plane.

mod repair;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt,
    hash::BuildHasher,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use parking_lot::{Mutex, RwLock, RwLockReadGuard};
use rust_rocksdb::{
    BottommostLevelCompaction, Cache, ColumnFamilyDescriptor, CompactOptions, DB,
    DBCompressionType, IteratorMode, Options, ReadOptions, Snapshot, WriteBatch, WriteOptions,
    checkpoint::Checkpoint,
};
use zinder_core::wire::encode_height_key_ascending;
use zinder_core::{BlockHash, BlockHeight, BlockId, ChainEpoch, ChainEpochId};
use zinder_store::{
    CanonicalReorgPolicy, ChainEvent, ResourceGaugeThrottle, RocksDbIoMode, RocksDbOpenRole,
    RocksDbResourceBudget, RocksDbResourceGaugeInputs, StoreRole, build_block_based_table_factory,
    keep_blocks_of_dropped_table_files, open_bounded_rocksdb, open_bounded_rocksdb_read_only_probe,
    record_rocksdb_resource_gauges,
};

use crate::{
    consumer::{
        BlockCommitContext, BlockKeyedConsumer, ChainCommittedEvent, ChainReorgedEvent,
        CommittedRange, MaterializedViewBlockCheckpoint, MaterializedViewConsumer,
        MaterializedViewConsumerCtx, MaterializedViewConsumerName, MaterializedViewConsumerSchema,
        MaterializedViewMempoolConsumer, RevertedRange, apply_chain_committed_in_memory,
        apply_chain_reorged_in_memory,
    },
    consumer_registry::RegistrySelection,
    error::{MaterializedViewError, MaterializedViewStoreColumnFamily, MaterializedViewStoreError},
};

#[cfg(test)]
use zinder_testkit::process_crash::crash_point;

#[cfg(not(test))]
const fn crash_point(_name: &str) {}

/// Conventional subdirectory of the canonical store path where the
/// materialized-view `RocksDB` instance lives.
///
/// A separately composed replay host and any reader process opening the store
/// in secondary mode resolve the materialized-view store with
/// [`MaterializedViewStore::path_for_canonical`], so operators only configure
/// one `storage.path` per service.
pub const MATERIALIZED_VIEW_STORE_SUBDIR: &str = "materialized-views";

/// Physical version of the shared container. Consumer row layouts are versioned separately.
pub const MATERIALIZED_VIEW_STORE_FORMAT_VERSION: u16 = 1;

const VIEWS_HEADER: zinder_store::StoreHeader = zinder_store::StoreHeader {
    identity: MATERIALIZED_VIEW_STORE_SUBDIR.as_bytes(),
    schema_version: MATERIALIZED_VIEW_STORE_FORMAT_VERSION,
    compat_floor: 1,
};

fn admit_header(db: &DB) -> Result<u16, MaterializedViewStoreError> {
    VIEWS_HEADER.admit_rocksdb_with_journal(db, repair::journal_header, |source| {
        MaterializedViewStoreError::Open {
            path: db.path().to_path_buf(),
            source,
        }
    })
}

/// Total attempts used to cross a primary-compaction race while a secondary
/// catches up and validates its newly replayed manifest.
const MISSING_SST_ATTEMPTS: u32 = 3;

const MATERIALIZED_VIEW_STATUS_KEY: &[u8] = b"\x00\x02materialized_view_status";
const CONSUMER_SCHEMA_KEY_PREFIX: &[u8] = b"\x00\x03consumer_schema:";
const MATERIALIZED_VIEW_STATE_KEY_PREFIX: &[u8] = b"\x00\x04consumer_state:";
const MATERIALIZED_VIEW_STATE_VERSION: u8 = 1;
const MATERIALIZED_VIEW_STATE_LEN: usize = 94;
const CHAIN_EVENT_TRANSITION_KEY: &[u8] = b"\x00\x05chain_event_transition";
const REPLAY_STOP_KEY: &[u8] = b"\x00\x06materialized_view_replay_stop";
/// Longest a reader waits for an in-progress secondary catch-up.
///
/// Past it the reader treats the views as unsettled instead of blocking its
/// thread, and a catch-up still running counts as stalled.
pub const MATERIALIZED_VIEW_CATCH_UP_SETTLE_WAIT: Duration = Duration::from_millis(100);
const CATCH_UP_SETTLE_WAIT: Duration = MATERIALIZED_VIEW_CATCH_UP_SETTLE_WAIT;
/// Revision of the view data, which every commit but a status refresh moves
/// in the same batch, so a reader can tell whether its reads spanned a write.
const VIEW_DATA_REVISION_KEY: &[u8] = b"\x00\x07view_data_revision";
const REPLAY_STOP_VERSION: u8 = 1;
const CHAIN_EVENT_TRANSITION_VERSION: u8 = 1;
const MATERIALIZED_VIEW_ROCKSDB_PROPERTIES: [&str; 7] = [
    "rocksdb.estimate-live-data-size",
    "rocksdb.total-sst-files-size",
    "rocksdb.size-all-mem-tables",
    "rocksdb.cur-size-active-mem-table",
    "rocksdb.estimate-table-readers-mem",
    "rocksdb.estimate-pending-compaction-bytes",
    "rocksdb.num-running-compactions",
];

/// Per-consumer work staged into one successful atomic materialized-view commit.
///
/// Measurements use the stable consumer identity rather than its owned
/// column-family names. The replay scheduler turns these values into replay
/// and write metrics only after the shared batch commits successfully.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MaterializedViewWriteMeasurement {
    /// Stable consumer identity that staged the writes.
    pub consumer: MaterializedViewConsumerName,
    /// Number of puts, deletes, and merges staged by this consumer.
    pub operations: u64,
    /// Serialized write-batch bytes attributable to this consumer.
    pub logical_bytes: u64,
    /// Time spent applying the event and staging consumer-owned rows.
    pub dispatch_duration: Duration,
}

impl MaterializedViewWriteMeasurement {
    fn from_batch_delta(
        consumer: MaterializedViewConsumerName,
        before: WriteBatchSize,
        batch: &WriteBatch,
        dispatch_duration: Duration,
    ) -> Self {
        let after = WriteBatchSize::capture(batch);
        Self {
            consumer,
            operations: usize_to_u64_saturating(after.operations.saturating_sub(before.operations)),
            logical_bytes: usize_to_u64_saturating(
                after.logical_bytes.saturating_sub(before.logical_bytes),
            ),
            dispatch_duration,
        }
    }

    fn add_batch_delta(&mut self, before: WriteBatchSize, batch: &WriteBatch) {
        let after = WriteBatchSize::capture(batch);
        self.operations = self.operations.saturating_add(usize_to_u64_saturating(
            after.operations.saturating_sub(before.operations),
        ));
        self.logical_bytes = self.logical_bytes.saturating_add(usize_to_u64_saturating(
            after.logical_bytes.saturating_sub(before.logical_bytes),
        ));
    }
}

#[derive(Clone, Copy)]
struct WriteBatchSize {
    operations: usize,
    logical_bytes: usize,
}

impl WriteBatchSize {
    fn capture(batch: &WriteBatch) -> Self {
        Self {
            operations: batch.len(),
            logical_bytes: batch.size_in_bytes(),
        }
    }
}
const ROCKSDB_DEFAULT_COLUMN_FAMILY: &str = "default";

const BUNDLED_CONSUMER_COUNT: usize = RegistrySelection::Bundled.count();
const BUNDLED_CONSUMERS: [MaterializedViewConsumerSchema; BUNDLED_CONSUMER_COUNT] =
    RegistrySelection::Bundled.schemas();
const BUNDLED_CHAIN_EVENT_CONSUMER_COUNT: usize = RegistrySelection::ChainEventBlocks.count();
const BUNDLED_CHAIN_EVENT_CONSUMER_NAMES: [MaterializedViewConsumerName;
    BUNDLED_CHAIN_EVENT_CONSUMER_COUNT] = RegistrySelection::ChainEventBlocks.names();
const BUNDLED_EVENT_ONLY_CHAIN_EVENT_CONSUMER_COUNT: usize =
    RegistrySelection::ChainEventEnvelope.count();
const BUNDLED_EVENT_ONLY_CHAIN_EVENT_CONSUMER_NAMES: [MaterializedViewConsumerName;
    BUNDLED_EVENT_ONLY_CHAIN_EVENT_CONSUMER_COUNT] = RegistrySelection::ChainEventEnvelope.names();

/// Which recorded consumer identities an opener accepts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ManifestAdmission {
    /// Accept any recorded manifest whose declared consumers validate.
    DeclaredConsumers,
    /// Require exactly the bundled Explorer view manifest before opening.
    ExactBundled,
    /// Replace incompatible entries only on explicit request from the materializer.
    RepairBundled,
}

/// Per-column-family options the materialized-view plane tunes at open time.
///
/// Every family shares one block-based table factory bound to the shared
/// block cache, and takes its write-buffer size and count from the resource
/// budget so one buffer can rotate to immutable while another keeps absorbing
/// puts during compaction.
///
/// Every level compresses with ZSTD. View rows carry binary transaction IDs and
/// repeated address prefixes that ZSTD's entropy coding shrinks and the
/// earlier Snappy default did not, and smaller files also cut the bytes each
/// compaction rewrites. View writes are a small share of replay time, so the
/// extra compression CPU does not slow replay. Each SST file records its own
/// compression, so a store written under other settings opens unchanged and
/// adopts this one as compaction rewrites its files.
fn column_family_options(cache: &Cache, rocksdb_resource_budget: RocksDbResourceBudget) -> Options {
    let mut options = Options::default();
    options.set_block_based_table_factory(&build_block_based_table_factory(cache));
    options.set_write_buffer_size(
        usize::try_from(rocksdb_resource_budget.write_buffer_bytes).unwrap_or(usize::MAX),
    );
    options.set_max_write_buffer_number(rocksdb_resource_budget.max_write_buffer_count);
    keep_blocks_of_dropped_table_files(&mut options);
    options.set_compression_type(DBCompressionType::Zstd);
    options
}

/// Names the column families a fresh store creates: every store family and
/// every declared consumer family.
fn fresh_column_family_names(consumers: &[MaterializedViewConsumerSchema]) -> Vec<String> {
    let mut names = BTreeSet::<String>::new();
    for table in MaterializedViewStoreTable::all() {
        names.insert(table.column_family_name().to_owned());
    }
    for consumer in consumers {
        for &name in consumer.column_families {
            names.insert(name.to_owned());
        }
    }
    names.remove(ROCKSDB_DEFAULT_COLUMN_FAMILY);
    names.into_iter().collect()
}

fn existing_column_family_descriptors(
    cache: &Cache,
    rocksdb_resource_budget: RocksDbResourceBudget,
    existing_column_families: &[String],
) -> Vec<ColumnFamilyDescriptor> {
    existing_column_families
        .iter()
        .filter(|name| name.as_str() != ROCKSDB_DEFAULT_COLUMN_FAMILY)
        .map(|name| {
            ColumnFamilyDescriptor::new(
                name.clone(),
                column_family_options(cache, rocksdb_resource_budget),
            )
        })
        .collect()
}

fn active_view_path(root: &Path) -> Result<PathBuf, MaterializedViewStoreError> {
    zinder_store::DerivedStoreRebuild::active_path(root)
        .map_err(MaterializedViewStoreError::Generation)
}

/// Lists the column families already present at `path`, or an empty list when
/// the path holds no `RocksDB` store yet.
///
/// A path with a `CURRENT` file whose column families cannot be listed is an
/// error, never a fresh store, so an unreadable store is not reinitialized.
fn existing_column_family_names(path: &Path) -> Result<Vec<String>, MaterializedViewStoreError> {
    if !path.join("CURRENT").is_file() {
        return Ok(Vec::new());
    }
    DB::list_cf(&Options::default(), path).map_err(|source| MaterializedViewStoreError::Open {
        path: path.to_path_buf(),
        source,
    })
}

fn validate_column_family_identity(
    persisted: &[String],
    consumers: &[MaterializedViewConsumerSchema],
) -> Result<(), MaterializedViewStoreError> {
    let expected = std::iter::once(ROCKSDB_DEFAULT_COLUMN_FAMILY.to_owned())
        .chain(
            MaterializedViewStoreTable::all()
                .into_iter()
                .map(|table| table.column_family_name().to_owned()),
        )
        .chain(consumers.iter().flat_map(|consumer| {
            consumer
                .column_families
                .iter()
                .map(|name| (*name).to_owned())
        }))
        .collect::<BTreeSet<_>>();
    let persisted = persisted.iter().cloned().collect::<BTreeSet<_>>();
    if persisted == expected {
        return Ok(());
    }
    Err(MaterializedViewStoreError::ColumnFamilyIdentityMismatch {
        persisted: persisted.into_iter().collect(),
        expected: expected.into_iter().collect(),
    })
}

/// Rejects consumer declarations whose column families collide.
///
/// Every declared column family must be unique across consumers and must not
/// reuse a store-table name or the `RocksDB` default family. A name shared by
/// two declarations would make the persisted schema identity ambiguous, so
/// rejecting it at open time keeps the manifest unambiguous.
fn validate_consumer_declarations(
    consumers: &[MaterializedViewConsumerSchema],
) -> Result<(), MaterializedViewStoreError> {
    let mut declared = BTreeSet::<&'static str>::new();
    for consumer in consumers {
        for &name in consumer.column_families {
            let reserved = name == ROCKSDB_DEFAULT_COLUMN_FAMILY
                || MaterializedViewStoreTable::all()
                    .iter()
                    .any(|table| table.column_family_name() == name);
            if reserved || !declared.insert(name) {
                return Err(MaterializedViewStoreError::ConsumerColumnFamilyConflict { name });
            }
        }
        if let Some(name) = consumer.height_undo_index
            && !consumer.column_families.contains(&name)
        {
            return Err(MaterializedViewStoreError::UndeclaredHeightUndoIndex {
                consumer: consumer.name.as_str(),
                name,
            });
        }
    }
    Ok(())
}

/// Logical column-family identifier.
///
/// Mirrors `MaterializedViewStoreColumnFamily` but lives on the public store surface
/// because callers reference column families when issuing reads. Operator
/// errors carry the same enum so the two halves stay in sync.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum MaterializedViewStoreTable {
    /// `chain_event_cursor` column family: per-chain-consumer cursor persistence.
    ChainEventCursor,
    /// `mempool_event_cursor` column family: per-mempool-consumer cursor persistence.
    MempoolEventCursor,
    /// `consumer_metadata` column family: schema versions and per-consumer
    /// counters.
    ConsumerMetadata,
}

impl MaterializedViewStoreTable {
    /// Returns the canonical `RocksDB` column-family name for the variant.
    #[must_use]
    pub const fn column_family_name(self) -> &'static str {
        match self {
            Self::ChainEventCursor => "chain_event_cursor",
            Self::MempoolEventCursor => "mempool_event_cursor",
            Self::ConsumerMetadata => "consumer_metadata",
        }
    }

    fn error_family(self) -> MaterializedViewStoreColumnFamily {
        match self {
            Self::ChainEventCursor => MaterializedViewStoreColumnFamily::ChainEventCursor,
            Self::MempoolEventCursor => MaterializedViewStoreColumnFamily::MempoolEventCursor,
            Self::ConsumerMetadata => MaterializedViewStoreColumnFamily::ConsumerMetadata,
        }
    }

    fn all() -> [Self; 3] {
        [
            Self::ChainEventCursor,
            Self::MempoolEventCursor,
            Self::ConsumerMetadata,
        ]
    }
}

/// Configurable knobs the binary applies before opening the database.
///
/// `rocksdb_resource_budget` ships with
/// [`RocksDbResourceBudget::materialized_view_writer_defaults`].
#[derive(Clone, Copy, Debug)]
pub struct MaterializedViewStoreOptions {
    /// When set, every write is flushed to the OS page cache before returning.
    /// Default `false` matches the canonical store's tunable so operators can
    /// trade durability for throughput in development environments.
    pub sync_writes: bool,
    /// Consumers to register at open time. Each declares its stable name, its
    /// schema version, and the column families it reads and writes through
    /// [`MaterializedViewStore::consumer_column_family`]. On reopen every
    /// declaration must match the persisted manifest exactly; a changed
    /// consumer needs explicit repair by the materializer.
    pub consumers: &'static [MaterializedViewConsumerSchema],
    /// Bounded `RocksDB` resource budget applied at open time.
    pub rocksdb_resource_budget: RocksDbResourceBudget,
    /// Reorg window of the canonical store whose chain events the primary
    /// applies, or `None` to keep every undo row.
    ///
    /// With a window of `W` blocks, applying height `h` deletes the row at
    /// `h - W` from each declared
    /// [`height_undo_index`](MaterializedViewConsumerSchema::height_undo_index),
    /// and [`MaterializedViewStore::prune_undo_indexes`] deletes every row at or
    /// below the newest height minus `W`. The canonical settled tip trails the
    /// visible tip by at most the window and never moves back, so no revert
    /// reaches a pruned row. Secondary opens ignore the field.
    pub reorg_policy: Option<CanonicalReorgPolicy>,
}

impl Default for MaterializedViewStoreOptions {
    fn default() -> Self {
        Self {
            sync_writes: false,
            consumers: &[],
            rocksdb_resource_budget: RocksDbResourceBudget::materialized_view_writer_defaults(),
            reorg_policy: None,
        }
    }
}

/// Owned `(key, payload)` pair returned by
/// [`MaterializedViewStore::range_iterate_consumer`]. Both halves are RocksDB-owned
/// bytes copied out of the iterator's borrowed buffers.
pub type ConsumerEntry = (Vec<u8>, Vec<u8>);

/// Cursor entry observed by materialized-view cursor readers.
///
/// Carries the raw cursor bytes and a copy of the consumer name the caller
/// queried with so callers can match cursors to their owning consumer when
/// processing batches of reads.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MaterializedViewCursorEntry {
    /// Consumer the cursor was persisted for.
    pub consumer: MaterializedViewConsumerName,
    /// Opaque cursor bytes the consumer last persisted.
    pub cursor_bytes: Vec<u8>,
}

/// Inputs that bind a canonical chain event to one materialized-view write.
#[derive(Clone, Copy)]
pub struct ChainEventDispatchInputs<'event> {
    /// Chain epoch the canonical commit just produced.
    pub chain_epoch: ChainEpoch,
    /// Post-commit event emitted by the canonical store.
    pub chain_event: &'event ChainEvent,
    /// Chain-event cursor emitted by the canonical store.
    pub chain_cursor: &'event [u8],
    /// Monotonic event sequence assigned by the canonical store.
    pub event_sequence: u64,
    /// Settled tip height observed at commit time.
    pub settled_tip_height: BlockHeight,
}

/// Step a chain-event transition that spans several write batches takes next.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum MaterializedViewTransitionPhase {
    /// Batches remove rows from the surviving tip down to the common ancestor.
    Rollback,
    /// Batches apply the target branch's rows upward from the common ancestor.
    Apply,
}

/// Fence a chain-event transition publishes when its final batch commits.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MaterializedViewTransitionTarget {
    /// Tip block the transition publishes.
    pub tip: BlockId,
    /// Settled tip the transition publishes.
    pub settled_tip: BlockId,
    /// Block-replay cursor every consumer advances to; replay continues
    /// strictly after it.
    pub chain_cursor: Vec<u8>,
}

/// Durable progress of a chain-event transition that spans several write
/// batches.
///
/// Every batch before the last writes this record together with its rows, and
/// the final batch clears it while it publishes [`Self::target`]. A restart
/// resumes at [`Self::phase`] and [`Self::next_height`] only while the target
/// tip and [`Self::surviving_tip`] are still canonical.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MaterializedViewTransitionProgress {
    /// Fence the transition publishes when it completes.
    pub target: MaterializedViewTransitionTarget,
    /// Step the next batch takes.
    pub phase: MaterializedViewTransitionPhase,
    /// Highest block whose rows remain applied.
    pub surviving_tip: BlockId,
    /// Height the next batch rolls back or applies.
    pub next_height: BlockHeight,
    /// Lowest height whose rows differ from the last completed transition.
    pub dirty_from_height: BlockHeight,
    /// Whether any batch since the last completed transition removed rows.
    pub reverted: bool,
}

/// Why block replay stopped instead of continuing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum MaterializedViewReplayStop {
    /// The record's target tip or surviving tip is no longer canonical.
    TransitionReplaced,
    /// The record is in a phase, version, or pairing this release cannot
    /// continue.
    TransitionUnsupported,
    /// A view refused a write in a way retrying cannot heal, such as a revert
    /// whose undo entry is missing.
    ViewWriteRefused,
}

/// Whether a commit changes what readers see of the view data.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ViewDataWrite {
    /// Every write but a status refresh.
    Revises,
    /// The status record, which describes the writer rather than the views.
    LeavesRevision,
}

/// How far one chain-event write takes its transition.
#[derive(Clone, Copy, Debug)]
pub enum ChainEventWriteProgress<'progress> {
    /// The write applies the transition's last page: every consumer cursor
    /// advances to the event and the transition record is cleared.
    Complete,
    /// The write applies an earlier page and records how far the transition
    /// reached, leaving every cursor where it was.
    Partial(&'progress MaterializedViewTransitionProgress),
}

/// Progress one chain-event batch writes: a bare cursor decision for callers
/// that apply whole events, or a page of a recorded transition.
#[derive(Clone, Copy)]
enum ChainEventBatchProgress<'progress> {
    Cursor { advance_cursor: bool },
    Page(ChainEventWriteProgress<'progress>),
}

impl ChainEventBatchProgress<'_> {
    const fn advances_cursor(self) -> bool {
        match self {
            Self::Cursor { advance_cursor } => advance_cursor,
            Self::Page(ChainEventWriteProgress::Complete) => true,
            Self::Page(ChainEventWriteProgress::Partial(_)) => false,
        }
    }
}

/// Rows one [`MaterializedViewStore::prune_undo_indexes`] pass removed from a
/// height undo index.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UndoIndexPruning {
    /// Height undo index the pass pruned.
    pub column_family: &'static str,
    /// Highest height whose undo row the pass deleted; every lower row is
    /// deleted too.
    pub pruned_through_height: BlockHeight,
    /// SST bytes the column family held before the pass.
    pub sst_bytes_before: u64,
    /// SST bytes the column family holds after the pass.
    pub sst_bytes_after: u64,
}

/// Contiguous suffix observed from a retained event stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EventCoverage {
    /// First source sequence after the last gap.
    pub first_sequence: u64,
    /// Last sequence committed with the view's cursor.
    pub through_sequence: u64,
    /// Source timestamp at the start of a mempool window. Chain events use zero.
    pub first_observed_unix_millis: u64,
}

/// One verified contiguous range within a materialized-view consumer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MaterializedViewCoverage {
    /// First verified canonical height.
    pub complete_from_height: BlockHeight,
    /// Last verified canonical height.
    pub complete_through_height: BlockHeight,
    /// Canonical hash at [`Self::complete_through_height`].
    pub complete_through_hash: BlockHash,
}

/// Atomic read fence and optional verified coverage for one materialized-view consumer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MaterializedViewState {
    /// Canonical epoch whose materialized-view writes are visible.
    pub chain_epoch_id: ChainEpochId,
    /// Highest canonical height reflected by the materialized view.
    pub tip_height: BlockHeight,
    /// Canonical hash at [`Self::tip_height`].
    pub tip_hash: BlockHash,
    /// Monotonic materialized-view mutation and coverage revision.
    pub revision: u64,
    /// Verified contiguous coverage, when verification has started.
    pub coverage: Option<MaterializedViewCoverage>,
}

/// Consumers that participate in one chain-event materialized-view write.
pub struct ChainEventDispatchConsumers<
    'block_slices,
    'block_consumers,
    'event_slices,
    'event_consumers,
> {
    /// Block-keyed consumers that observe committed block contexts.
    pub block_consumers: &'block_slices mut [&'block_consumers mut dyn BlockKeyedConsumer],
    /// Direct consumers that observe the chain-event envelope.
    pub event_consumers: &'event_slices mut [&'event_consumers mut dyn MaterializedViewConsumer],
}

/// `RocksDB`-backed durable storage for the materialized-view plane.
///
/// Operations are atomic at the `RocksDB` `WriteBatch` granularity. Cursor
/// writes always go in a single batch with the consumer's data writes so a
/// crash mid-write never advances the cursor without persisting the
/// underlying state.
#[derive(Clone)]
pub struct MaterializedViewStore {
    db: Arc<DB>,
    pending: Arc<RwLock<repair::PendingViews>>,
    repair: bool,
    generation: Option<Arc<zinder_store::SecondaryGeneration>>,
    sync_writes: bool,
    storage_path: PathBuf,
    consumers: &'static [MaterializedViewConsumerSchema],
    rocksdb_resource_budget: RocksDbResourceBudget,
    reorg_policy: Option<CanonicalReorgPolicy>,
    is_secondary: bool,
    catch_up_barrier: Arc<RwLock<()>>,
    block_cache: Cache,
    write_buffer_manager: rust_rocksdb::WriteBufferManager,
    statistics: Arc<Options>,
    io_mode: RocksDbIoMode,
    resource_gauge_throttle: Arc<ResourceGaugeThrottle>,
    logical_write_bytes: Arc<AtomicU64>,
    /// Counts the secondary catch-ups that failed or recovered, which the
    /// persisted view-data revision cannot record.
    view_state_generation: Arc<AtomicU64>,
    /// The view-data revision the last commit stamped. Held while a commit
    /// stamps the next one, so every revision is written once.
    view_data_revision: Arc<Mutex<u64>>,
    /// Whether the latest secondary catch-up failed, so readers serve no view
    /// from a state the secondary could not refresh or validate.
    catch_up_failed: Arc<AtomicBool>,
    /// When the secondary catch-up in progress started, so a reader can tell
    /// a stalled catch-up without waiting on the barrier again.
    catch_up_started: Arc<Mutex<Option<Instant>>>,
}

/// Whether the views were current when a reader admitted them: the
/// replay-stop marker absent and the latest secondary catch-up successful. It
/// also records the generation of those observations.
///
/// See [`MaterializedViewStore::replay_stop_watch`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MaterializedViewReplayStopWatch {
    generation: u64,
    revision: Option<u64>,
    unsettled: bool,
    stopped: bool,
}

impl MaterializedViewReplayStopWatch {
    /// Returns whether the views were stopped, the marker unreadable, or the
    /// latest secondary catch-up failed when the watch was taken.
    #[must_use]
    pub const fn stopped(self) -> bool {
        self.stopped
    }
}

/// Consistent read view over one `MaterializedViewStore` sequence.
///
/// Every method reads through the same storage snapshot, so materialized-view
/// metadata, consumer rows, bounds, and exact counts cannot observe different
/// commits during one request. The underlying storage handles remain private.
pub struct MaterializedViewStoreReadSnapshot<'store> {
    store: &'store MaterializedViewStore,
    consistency: MaterializedViewReadConsistency<'store>,
}

enum MaterializedViewReadConsistency<'store> {
    Primary(Snapshot<'store>),
    Secondary {
        _catch_up_guard: Option<RwLockReadGuard<'store, ()>>,
    },
}

impl MaterializedViewStoreReadSnapshot<'_> {
    /// Refuses a read from a snapshot taken while a catch-up was stalled.
    fn require_settled(&self) -> Result<(), MaterializedViewStoreError> {
        if matches!(
            self.consistency,
            MaterializedViewReadConsistency::Secondary {
                _catch_up_guard: None
            }
        ) {
            return Err(MaterializedViewStoreError::CatchUpStalled);
        }
        Ok(())
    }

    fn reader(
        &self,
    ) -> Result<(Option<RwLockReadGuard<'_, ()>>, StoreReader<'_>), MaterializedViewStoreError>
    {
        self.require_settled()?;
        let snapshot = match &self.consistency {
            MaterializedViewReadConsistency::Primary(snapshot) => Some(snapshot),
            MaterializedViewReadConsistency::Secondary { .. } => None,
        };
        Ok((
            None,
            StoreReader {
                store: self.store,
                snapshot,
            },
        ))
    }

    /// Returns the lexicographically first consumer key, if one exists.
    pub fn first_consumer_key(
        &self,
        column_family: &'static str,
    ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError> {
        let (_settled, reader) = self.reader()?;
        reader.consumer_edge_key(column_family, IteratorMode::Start, "first_key")
    }

    /// Returns the lowest height in a descending-height consumer keyspace.
    pub fn first_materialized_height_descending(
        &self,
        column_family: &'static str,
    ) -> Result<Option<BlockHeight>, MaterializedViewStoreError> {
        let (_settled, reader) = self.reader()?;
        let key = reader.consumer_edge_key(column_family, IteratorMode::End, "last_key")?;
        decode_descending_height_prefix(key.as_deref(), column_family, "last")
    }
}

/// Read operations shared by the live [`MaterializedViewStore`] and one
/// [`MaterializedViewStoreReadSnapshot`].
///
/// A live-store read observes the store's latest committed sequence; a
/// snapshot read observes the sequence the snapshot captured, so several reads
/// through one snapshot describe one store state. Consumer readers accept any
/// implementation, so one read path serves both the writer and the explorer.
///
/// On a secondary, row reads for a pending view return
/// [`MaterializedViewStoreError::ConsumerRebuilding`] until the reader observes
/// the final repair page. Other views remain readable.
pub trait MaterializedViewRead {
    /// Reads one consumer's atomic state and verified coverage.
    fn consumer_state(
        &self,
        consumer: MaterializedViewConsumerName,
    ) -> Result<Option<MaterializedViewState>, MaterializedViewStoreError>;

    /// Reads why block replay stopped on a recorded transition, or `None`
    /// while replay can continue.
    ///
    /// A marker this release cannot decode reads as
    /// [`MaterializedViewReplayStop::TransitionUnsupported`], so a reader never
    /// serves views a later release stopped on.
    fn replay_stop(&self)
    -> Result<Option<MaterializedViewReplayStop>, MaterializedViewStoreError>;

    /// Reads a chain-event consumer's persisted cursor bytes, when present.
    fn get_chain_event_cursor(
        &self,
        consumer: MaterializedViewConsumerName,
    ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError>;

    /// Reads a single value from a consumer-owned column family.
    fn get_consumer(
        &self,
        column_family: &'static str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError>;

    /// Reads the materialized-view status record the ingest plane writes each
    /// replay tick, or `None` when ingest has not written one yet.
    fn get_materialized_view_status(&self) -> Result<Option<Vec<u8>>, MaterializedViewStoreError>;

    /// Batch-reads consumer keys in input order: `None` when a key has no
    /// value.
    ///
    /// Issues one `multi_get_cf` so an N-key page costs one round-trip into
    /// `RocksDB` rather than N point lookups.
    fn multi_get_consumer<K>(
        &self,
        column_family: &'static str,
        keys: &[K],
    ) -> Result<Vec<Option<Vec<u8>>>, MaterializedViewStoreError>
    where
        K: AsRef<[u8]>;

    /// Returns at most `entries_cap` rows whose keys lie in
    /// `[start_key, end_key_inclusive]`, in ascending order.
    ///
    /// The scan stops as soon as the cap is reached, so memory is bounded by
    /// the cap rather than by the size of the range.
    fn range_iterate_consumer(
        &self,
        column_family: &'static str,
        start_key: &[u8],
        end_key_inclusive: &[u8],
        entries_cap: usize,
    ) -> Result<Vec<ConsumerEntry>, MaterializedViewStoreError>;

    /// Returns the lexicographically last key in a consumer-owned column
    /// family, or `None` when the column family is empty.
    ///
    /// The lookup is one reverse-iterator seek regardless of how many entries
    /// the column family holds.
    fn last_consumer_key(
        &self,
        column_family: &'static str,
    ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError>;

    /// Returns the lexicographically last `(key, value)` entry in a
    /// consumer-owned column family, or `None` when it is empty.
    fn last_consumer_entry(
        &self,
        column_family: &'static str,
    ) -> Result<Option<ConsumerEntry>, MaterializedViewStoreError>;

    /// Returns the highest height materialized in a column family whose keys
    /// are exactly four bytes of ascending height, or `None` when it is empty.
    ///
    /// Returns [`MaterializedViewStoreError::Decode`] when the last key is not
    /// four bytes, which signals a column-family schema mismatch.
    fn last_materialized_height_ascending(
        &self,
        column_family: &'static str,
    ) -> Result<Option<BlockHeight>, MaterializedViewStoreError>;

    /// Returns the highest height materialized in a column family keyed by a
    /// leading descending height, or `None` when it is empty.
    ///
    /// Descending keys put the newest block first, so this decodes the first
    /// key's leading four bytes.
    fn last_materialized_height_descending(
        &self,
        column_family: &'static str,
    ) -> Result<Option<BlockHeight>, MaterializedViewStoreError>;

    /// Counts every row in one consumer-owned column family without copying
    /// or decoding the payloads.
    fn consumer_row_count(
        &self,
        column_family: &'static str,
    ) -> Result<u64, MaterializedViewStoreError>;

    /// Counts the consumer rows accepted by `predicate` without copying
    /// payloads.
    ///
    /// The predicate borrows each key and payload from the storage iterator.
    /// Returning an error fails the scan closed as an invalid consumer
    /// payload.
    fn count_consumer_rows_matching(
        &self,
        column_family: &'static str,
        predicate: impl FnMut(&[u8], &[u8]) -> Result<bool, String>,
    ) -> Result<u64, MaterializedViewStoreError>;
}

macro_rules! impl_materialized_view_read {
    ($($target:ty),+ $(,)?) => {$(
        impl MaterializedViewRead for $target {
            fn consumer_state(
                &self,
                consumer: MaterializedViewConsumerName,
            ) -> Result<Option<MaterializedViewState>, MaterializedViewStoreError> {
                let (_settled, reader) = self.reader()?;
                reader.consumer_state(consumer)
            }

            fn replay_stop(
                &self,
            ) -> Result<Option<MaterializedViewReplayStop>, MaterializedViewStoreError> {
                let (_settled, reader) = self.reader()?;
                reader.replay_stop()
            }

            fn get_chain_event_cursor(
                &self,
                consumer: MaterializedViewConsumerName,
            ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError> {
                let (_settled, reader) = self.reader()?;
                reader.get_chain_event_cursor(consumer)
            }

            fn get_consumer(
                &self,
                column_family: &'static str,
                key: &[u8],
            ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError> {
                let (_settled, reader) = self.reader()?;
                reader.get_consumer(column_family, key)
            }

            fn get_materialized_view_status(
                &self,
            ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError> {
                let (_settled, reader) = self.reader()?;
                reader.get_materialized_view_status()
            }

            fn multi_get_consumer<K>(
                &self,
                column_family: &'static str,
                keys: &[K],
            ) -> Result<Vec<Option<Vec<u8>>>, MaterializedViewStoreError>
            where
                K: AsRef<[u8]>,
            {
                let (_settled, reader) = self.reader()?;
                reader.multi_get_consumer(column_family, keys)
            }

            fn range_iterate_consumer(
                &self,
                column_family: &'static str,
                start_key: &[u8],
                end_key_inclusive: &[u8],
                entries_cap: usize,
            ) -> Result<Vec<ConsumerEntry>, MaterializedViewStoreError> {
                let (_settled, reader) = self.reader()?;
                reader.range_iterate_consumer(column_family, start_key, end_key_inclusive, entries_cap)
            }

            fn last_consumer_key(
                &self,
                column_family: &'static str,
            ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError> {
                let (_settled, reader) = self.reader()?;
                reader.consumer_edge_key(column_family, IteratorMode::End, "last_key")
            }

            fn last_consumer_entry(
                &self,
                column_family: &'static str,
            ) -> Result<Option<ConsumerEntry>, MaterializedViewStoreError> {
                let (_settled, reader) = self.reader()?;
                reader.last_consumer_entry(column_family)
            }

            fn last_materialized_height_ascending(
                &self,
                column_family: &'static str,
            ) -> Result<Option<BlockHeight>, MaterializedViewStoreError> {
                let (_settled, reader) = self.reader()?;
                reader.last_materialized_height_ascending(column_family)
            }

            fn last_materialized_height_descending(
                &self,
                column_family: &'static str,
            ) -> Result<Option<BlockHeight>, MaterializedViewStoreError> {
                let (_settled, reader) = self.reader()?;
                let key = reader.consumer_edge_key(column_family, IteratorMode::Start, "first_key")?;
                decode_descending_height_prefix(key.as_deref(), column_family, "first")
            }

            fn consumer_row_count(
                &self,
                column_family: &'static str,
            ) -> Result<u64, MaterializedViewStoreError> {
                let (_settled, reader) = self.reader()?;
                reader.count_consumer_rows_matching(column_family, "count_rows", |_, _| Ok(true))
            }

            fn count_consumer_rows_matching(
                &self,
                column_family: &'static str,
                predicate: impl FnMut(&[u8], &[u8]) -> Result<bool, String>,
            ) -> Result<u64, MaterializedViewStoreError> {
                let (_settled, reader) = self.reader()?;
                reader.count_consumer_rows_matching(column_family, "count_matching_rows", predicate)
            }
        }
    )+};
}

impl_materialized_view_read!(MaterializedViewStore, MaterializedViewStoreReadSnapshot<'_>);

/// The one read path behind [`MaterializedViewRead`]: a live-store read when
/// `snapshot` is absent, otherwise a read pinned to that storage snapshot.
#[derive(Clone, Copy)]
struct StoreReader<'read> {
    store: &'read MaterializedViewStore,
    snapshot: Option<&'read Snapshot<'read>>,
}

impl StoreReader<'_> {
    fn read_options(self) -> ReadOptions {
        let mut options = ReadOptions::default();
        if let Some(snapshot) = self.snapshot {
            options.set_snapshot(snapshot);
        }
        options
    }

    fn get_metadata(
        self,
        table: MaterializedViewStoreTable,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError> {
        let column_family = self.store.column_family(table)?;
        self.store
            .db
            .get_cf_opt(&column_family, key, &self.read_options())
            .map_err(|source| MaterializedViewStoreError::Operation {
                operation: "get",
                column_family: table.error_family(),
                source,
            })
    }

    fn consumer_state(
        self,
        consumer: MaterializedViewConsumerName,
    ) -> Result<Option<MaterializedViewState>, MaterializedViewStoreError> {
        if self.store.is_secondary && !self.store.has_consumer(consumer) {
            return Ok(None);
        }
        self.get_metadata(
            MaterializedViewStoreTable::ConsumerMetadata,
            &consumer_state_key(consumer.as_str()),
        )?
        .map(|payload| decode_materialized_view_state(consumer, &payload))
        .transpose()
    }

    fn replay_stop(self) -> Result<Option<MaterializedViewReplayStop>, MaterializedViewStoreError> {
        Ok(self
            .get_metadata(
                MaterializedViewStoreTable::ConsumerMetadata,
                REPLAY_STOP_KEY,
            )?
            .map(|payload| decode_replay_stop(&payload)))
    }

    fn get_chain_event_cursor(
        self,
        consumer: MaterializedViewConsumerName,
    ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError> {
        self.get_metadata(
            MaterializedViewStoreTable::ChainEventCursor,
            consumer.as_str().as_bytes(),
        )
    }

    fn get_materialized_view_status(self) -> Result<Option<Vec<u8>>, MaterializedViewStoreError> {
        self.get_metadata(
            MaterializedViewStoreTable::ConsumerMetadata,
            MATERIALIZED_VIEW_STATUS_KEY,
        )
    }

    fn get_consumer(
        self,
        column_family: &'static str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError> {
        let handle = self.store.consumer_column_family(column_family)?;
        self.store
            .db
            .get_cf_opt(&handle, key, &self.read_options())
            .map_err(|source| MaterializedViewStoreError::ConsumerOperation {
                operation: "get",
                name: column_family,
                source,
            })
    }

    fn multi_get_consumer<K>(
        self,
        column_family: &'static str,
        keys: &[K],
    ) -> Result<Vec<Option<Vec<u8>>>, MaterializedViewStoreError>
    where
        K: AsRef<[u8]>,
    {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let handle = self.store.consumer_column_family(column_family)?;
        let inputs = keys
            .iter()
            .map(|key| (&handle, key.as_ref()))
            .collect::<Vec<_>>();
        self.store
            .db
            .multi_get_cf_opt(inputs, &self.read_options())
            .into_iter()
            .map(|outcome| {
                outcome.map_err(|source| MaterializedViewStoreError::ConsumerOperation {
                    operation: "multi_get",
                    name: column_family,
                    source,
                })
            })
            .collect()
    }

    fn range_iterate_consumer(
        self,
        column_family: &'static str,
        start_key: &[u8],
        end_key_inclusive: &[u8],
        entries_cap: usize,
    ) -> Result<Vec<ConsumerEntry>, MaterializedViewStoreError> {
        if entries_cap == 0 {
            return Ok(Vec::new());
        }
        let handle = self.store.consumer_column_family(column_family)?;
        let iterator = self.store.db.iterator_cf_opt(
            &handle,
            self.read_options(),
            IteratorMode::From(start_key, rust_rocksdb::Direction::Forward),
        );
        let mut entries = Vec::with_capacity(entries_cap.min(64));
        for entry in iterator {
            let (key, payload) =
                entry.map_err(|source| MaterializedViewStoreError::ConsumerOperation {
                    operation: "range_iterate",
                    name: column_family,
                    source,
                })?;
            if key.as_ref() > end_key_inclusive {
                break;
            }
            entries.push((key.to_vec(), payload.to_vec()));
            if entries.len() >= entries_cap {
                break;
            }
        }
        Ok(entries)
    }

    fn consumer_edge_entry(
        self,
        column_family: &'static str,
        mode: IteratorMode<'_>,
        operation: &'static str,
    ) -> Result<Option<ConsumerEntry>, MaterializedViewStoreError> {
        let handle = self.store.consumer_column_family(column_family)?;
        let mut iterator = self
            .store
            .db
            .iterator_cf_opt(&handle, self.read_options(), mode);
        let Some(entry) = iterator.next() else {
            return Ok(None);
        };
        let (key, payload) =
            entry.map_err(|source| MaterializedViewStoreError::ConsumerOperation {
                operation,
                name: column_family,
                source,
            })?;
        Ok(Some((key.to_vec(), payload.to_vec())))
    }

    fn consumer_edge_key(
        self,
        column_family: &'static str,
        mode: IteratorMode<'_>,
        operation: &'static str,
    ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError> {
        Ok(self
            .consumer_edge_entry(column_family, mode, operation)?
            .map(|(key, _payload)| key))
    }

    fn last_consumer_entry(
        self,
        column_family: &'static str,
    ) -> Result<Option<ConsumerEntry>, MaterializedViewStoreError> {
        self.consumer_edge_entry(column_family, IteratorMode::End, "last_entry")
    }

    fn last_materialized_height_ascending(
        self,
        column_family: &'static str,
    ) -> Result<Option<BlockHeight>, MaterializedViewStoreError> {
        let Some(key) = self.consumer_edge_key(column_family, IteratorMode::End, "last_key")?
        else {
            return Ok(None);
        };
        zinder_core::wire::decode_height_key_ascending(&key)
            .map(Some)
            .map_err(|error| MaterializedViewStoreError::Decode {
                column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
                reason: format!(
                    "consumer column family `{column_family}` last key is not a 4-byte ascending height: {error}"
                ),
            })
    }

    fn count_consumer_rows_matching(
        self,
        column_family: &'static str,
        operation: &'static str,
        mut predicate: impl FnMut(&[u8], &[u8]) -> Result<bool, String>,
    ) -> Result<u64, MaterializedViewStoreError> {
        let handle = self.store.consumer_column_family(column_family)?;
        let mut matching_count = 0_u64;
        for entry in
            self.store
                .db
                .iterator_cf_opt(&handle, self.read_options(), IteratorMode::Start)
        {
            let (key, payload) =
                entry.map_err(|source| MaterializedViewStoreError::ConsumerOperation {
                    operation,
                    name: column_family,
                    source,
                })?;
            if predicate(&key, &payload).map_err(|reason| {
                MaterializedViewStoreError::ConsumerPayloadDecode {
                    name: column_family,
                    reason,
                }
            })? {
                matching_count = matching_count.saturating_add(1);
            }
        }
        Ok(matching_count)
    }
}

fn decode_descending_height_prefix(
    key: Option<&[u8]>,
    column_family: &'static str,
    edge: &'static str,
) -> Result<Option<BlockHeight>, MaterializedViewStoreError> {
    let Some(key) = key else {
        return Ok(None);
    };
    let prefix = key.get(..zinder_core::wire::HEIGHT_KEY_LEN).ok_or_else(|| {
        MaterializedViewStoreError::Decode {
            column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
            reason: format!(
                "consumer column family `{column_family}` {edge} key is shorter than the descending-height prefix"
            ),
        }
    })?;
    zinder_core::wire::decode_height_key_descending(prefix)
        .map(Some)
        .map_err(|error| MaterializedViewStoreError::Decode {
            column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
            reason: format!(
                "consumer column family `{column_family}` {edge} key descending-height prefix invalid: {error}"
            ),
        })
}

impl fmt::Debug for MaterializedViewStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MaterializedViewStore")
            .field("db", &self.db)
            .field("sync_writes", &self.sync_writes)
            .field("storage_path", &self.storage_path)
            .field("consumers", &self.consumers)
            .field("rocksdb_resource_budget", &self.rocksdb_resource_budget)
            .field("is_secondary", &self.is_secondary)
            .field(
                "logical_write_bytes",
                &self.logical_write_bytes.load(Ordering::Relaxed),
            )
            .field("catch_up_barrier", &self.catch_up_barrier)
            .field("io_mode", &self.io_mode)
            .field("block_cache_usage_bytes", &self.block_cache.get_usage())
            .field(
                "memtable_budget_bytes",
                &self.write_buffer_manager.get_buffer_size(),
            )
            .field(
                "memtable_budget_usage_bytes",
                &self.write_buffer_manager.get_usage(),
            )
            .finish_non_exhaustive()
    }
}

impl MaterializedViewStore {
    /// Captures a consistent read view at the store's current sequence.
    #[must_use]
    pub fn read_snapshot(&self) -> MaterializedViewStoreReadSnapshot<'_> {
        let consistency = if self.is_secondary {
            // A stalled catch-up must not block a reader: past the bound it
            // reads without the guard, and the response's view watch, which
            // records the catch-up as unsettled, refuses it.
            MaterializedViewReadConsistency::Secondary {
                _catch_up_guard: self.settled_read(),
            }
        } else {
            MaterializedViewReadConsistency::Primary(Snapshot::new(self.db.as_ref()))
        };
        MaterializedViewStoreReadSnapshot {
            store: self,
            consistency,
        }
    }

    /// Returns the conventional materialized-view path for a canonical-store
    /// path.
    ///
    /// Both writer and reader processes derive the path from the canonical
    /// store path via this helper so the operator only configures one
    /// `storage.path` per service. The convention nests the materialized-view
    /// `RocksDB` files in a [`MATERIALIZED_VIEW_STORE_SUBDIR`] subdirectory of the
    /// canonical store path.
    #[must_use]
    pub fn path_for_canonical(canonical_path: &Path) -> PathBuf {
        canonical_path.join(MATERIALIZED_VIEW_STORE_SUBDIR)
    }

    /// Returns the schema declarations for the bundled materialized-view consumers.
    ///
    /// Pass this into [`MaterializedViewStoreOptions::consumers`] to register every
    /// bundled consumer with its name, schema version, and owned column
    /// families in one call.
    #[must_use]
    pub const fn bundled_consumers() -> &'static [MaterializedViewConsumerSchema] {
        &BUNDLED_CONSUMERS
    }

    /// Returns the bundled chain-event consumer cursor names.
    #[must_use]
    pub const fn bundled_chain_event_consumer_names() -> &'static [MaterializedViewConsumerName] {
        &BUNDLED_CHAIN_EVENT_CONSUMER_NAMES
    }

    /// Returns bundled chain-event consumer cursor names that read only the
    /// event envelope and do not need committed block contexts.
    #[must_use]
    pub const fn bundled_event_only_chain_event_consumer_names()
    -> &'static [MaterializedViewConsumerName] {
        &BUNDLED_EVENT_ONLY_CHAIN_EVENT_CONSUMER_NAMES
    }

    /// Returns whether the view participates in this replay group or is readable
    /// on this secondary. Pending views join when their final page commits.
    #[must_use]
    pub fn has_consumer(&self, consumer_name: MaterializedViewConsumerName) -> bool {
        self.consumers
            .iter()
            .any(|schema| schema.name == consumer_name)
            && self.pending.read().names.contains(&consumer_name) == self.repair
    }

    /// Checks whether a reader may serve this view, with the last observed
    /// replay progress if the materializer is still rebuilding it.
    pub fn check_consumer_ready(
        &self,
        name: MaterializedViewConsumerName,
    ) -> Result<(), MaterializedViewStoreError> {
        if !self.consumers.iter().any(|schema| schema.name == name) {
            return Err(MaterializedViewStoreError::ConsumerNotSelected {
                consumer: name.as_str(),
            });
        }
        self.pending.read().check_ready(name)
    }

    /// Iterates all declared identities, including views still catching up.
    pub fn consumer_identities(&self) -> impl Iterator<Item = MaterializedViewConsumerName> + '_ {
        self.consumers.iter().map(|schema| schema.name)
    }

    /// Returns whether this store was opened with exactly this release's
    /// Explorer view manifest. Individual entries may still be rebuilding.
    #[must_use]
    pub fn has_explorer_view_manifest(&self) -> bool {
        self.consumers.len() == BUNDLED_CONSUMERS.len()
            && BUNDLED_CONSUMERS
                .iter()
                .all(|consumer| self.consumers.contains(consumer))
    }

    /// Iterates the selected block-keyed chain-event consumer identities.
    pub fn chain_event_consumer_names(
        &self,
    ) -> impl Iterator<Item = MaterializedViewConsumerName> + '_ {
        BUNDLED_CHAIN_EVENT_CONSUMER_NAMES
            .iter()
            .copied()
            .filter(|consumer_name| self.has_consumer(*consumer_name))
    }

    /// Iterates the selected event-only chain-event consumer identities.
    pub fn event_only_chain_event_consumer_names(
        &self,
    ) -> impl Iterator<Item = MaterializedViewConsumerName> + '_ {
        BUNDLED_EVENT_ONLY_CHAIN_EVENT_CONSUMER_NAMES
            .iter()
            .copied()
            .filter(|consumer_name| self.has_consumer(*consumer_name))
    }

    /// Opens or creates a materialized-view store at `path`.
    ///
    /// Rejects with [`MaterializedViewStoreError::ConsumerColumnFamilyConflict`] when the
    /// declared consumers do not own disjoint column families. On a fresh path
    /// the store-format version and complete manifest are written atomically.
    /// Each later open admits the container header, then requires an exact
    /// consumer manifest. Only the materializer can request scoped repair.
    pub fn open(
        path: impl AsRef<Path>,
        options: MaterializedViewStoreOptions,
    ) -> Result<Self, MaterializedViewStoreError> {
        Self::open_primary(path.as_ref(), options, ManifestAdmission::DeclaredConsumers)
    }

    /// Opens or creates the Explorer view store with this release's exact
    /// bundled consumer manifest.
    ///
    /// The durable per-consumer manifest is preflighted before the primary
    /// opens the database. A store whose recorded identities differ from the
    /// bundled manifest fails before that manifest can be expanded or reduced.
    pub fn open_explorer_views(
        path: impl AsRef<Path>,
        mut options: MaterializedViewStoreOptions,
    ) -> Result<Self, MaterializedViewStoreError> {
        options.consumers = &BUNDLED_CONSUMERS;
        Self::open_primary(path.as_ref(), options, ManifestAdmission::ExactBundled)
    }

    /// Reports whether `path` holds an initialized materialized-view store,
    /// without opening it for writes.
    ///
    /// Returns `false` when the path is not a materialized-view `RocksDB`
    /// store. Rejects a store whose format version differs from this binary or
    /// whose manifest records a consumer this release does not bundle.
    pub fn exists_at_path(path: impl AsRef<Path>) -> Result<bool, MaterializedViewStoreError> {
        let selected = active_view_path(path.as_ref())?;
        let Some(probed) = Self::probe_existing_store_at_path(
            &selected,
            RocksDbResourceBudget::read_only_probe_defaults(),
        )?
        else {
            return Ok(false);
        };
        Self::reject_unknown_consumer_identities(&probed.recorded_consumers)?;
        Ok(true)
    }

    /// Admits the selected physical generation for retirement of its predecessor.
    /// A recognized repair journal still blocks retirement until replay completes.
    pub fn ready_for_prune(path: &Path) -> Result<bool, MaterializedViewStoreError> {
        retry_missing_sst(|_| {
            Self::probe_existing_store_once(
                path,
                RocksDbResourceBudget::read_only_probe_defaults(),
                true,
            )
            .map(|metadata| metadata.is_some())
        })
    }

    fn open_primary(
        path: &Path,
        options: MaterializedViewStoreOptions,
        manifest_admission: ManifestAdmission,
    ) -> Result<Self, MaterializedViewStoreError> {
        options
            .rocksdb_resource_budget
            .validate()
            .map_err(|reason| MaterializedViewStoreError::InvalidOptions { reason })?;
        validate_consumer_declarations(options.consumers)?;
        let selected = active_view_path(path)?;
        let probed =
            Self::probe_existing_store_at_path(&selected, options.rocksdb_resource_budget)?;
        Self::open_primary_after_probe(&selected, options, manifest_admission, probed)
    }

    /// Opens a primary given an unlocked probe of `path`.
    ///
    /// The probe can be stale by the time the open takes the lock. The open
    /// therefore creates nothing: an existing store opens with exactly the
    /// column families the probe listed, and a fresh path opens with only
    /// the default family, so either open fails if another writer created
    /// or changed the store meanwhile. The view's families are created only
    /// after this writer holds the lock on a path with no other family.
    fn open_primary_after_probe(
        path: &Path,
        options: MaterializedViewStoreOptions,
        manifest_admission: ManifestAdmission,
        probed: Option<ProbedStoreMetadata>,
    ) -> Result<Self, MaterializedViewStoreError> {
        let (is_fresh_store, existing_column_families) = match probed {
            None => (true, Vec::new()),
            Some(probed) if manifest_admission == ManifestAdmission::RepairBundled => {
                Self::reject_unknown_consumer_identities(&probed.recorded_consumers)?;
                (false, probed.existing_column_families)
            }
            Some(probed) => {
                if manifest_admission == ManifestAdmission::ExactBundled {
                    Self::validate_exact_bundled_consumer_identities(&probed.recorded_consumers)?;
                }
                Self::validate_declared_consumer_schemas(
                    options.consumers,
                    &probed.recorded_consumers,
                )?;
                validate_column_family_identity(
                    &probed.existing_column_families,
                    options.consumers,
                )?;
                (false, probed.existing_column_families)
            }
        };
        let open_error = |source| MaterializedViewStoreError::Open {
            path: path.to_path_buf(),
            source,
        };
        let role = if is_fresh_store {
            RocksDbOpenRole::Primary { path }
        } else {
            RocksDbOpenRole::ExistingPrimary { path }
        };
        let bounded_open = open_bounded_rocksdb(
            role,
            options.rocksdb_resource_budget,
            |cache, rocksdb_resource_budget| {
                existing_column_family_descriptors(
                    cache,
                    rocksdb_resource_budget,
                    &existing_column_families,
                )
            },
        )
        .map_err(open_error)?;
        let db = bounded_open.db;
        if is_fresh_store {
            // One call creates every family and persists the options once,
            // instead of once per family.
            db.create_cfs(
                fresh_column_family_names(options.consumers),
                &column_family_options(&bounded_open.block_cache, options.rocksdb_resource_budget),
            )
            .map_err(open_error)?;
        }
        let store = Self {
            db: Arc::new(db),
            generation: None,
            pending: Arc::default(),
            repair: false,
            sync_writes: options.sync_writes,
            storage_path: path.to_path_buf(),
            consumers: options.consumers,
            rocksdb_resource_budget: options.rocksdb_resource_budget,
            reorg_policy: options.reorg_policy,
            is_secondary: false,
            catch_up_barrier: Arc::new(RwLock::new(())),
            block_cache: bounded_open.block_cache,
            write_buffer_manager: bounded_open.write_buffer_manager,
            statistics: bounded_open.statistics,
            io_mode: bounded_open.io_mode,
            resource_gauge_throttle: Arc::new(ResourceGaugeThrottle::default()),
            logical_write_bytes: Arc::new(AtomicU64::new(0)),
            view_state_generation: Arc::new(AtomicU64::new(0)),
            view_data_revision: Arc::new(Mutex::new(0)),
            catch_up_failed: Arc::new(AtomicBool::new(false)),
            catch_up_started: Arc::new(Mutex::new(None)),
        };
        store.finish_primary_admission(is_fresh_store, manifest_admission)
    }

    fn finish_primary_admission(
        self,
        is_fresh_store: bool,
        manifest_admission: ManifestAdmission,
    ) -> Result<Self, MaterializedViewStoreError> {
        if manifest_admission == ManifestAdmission::RepairBundled && !is_fresh_store {
            *self.view_data_revision.lock() = self.persisted_view_data_revision()?;
            self.repair_locked_views()?;
        } else {
            self.admit_locked_primary(is_fresh_store, manifest_admission)?;
        }
        self.refresh_repair_set()?;
        *self.view_data_revision.lock() = self.persisted_view_data_revision()?;
        self.record_rocksdb_properties();
        Ok(self)
    }

    /// Opens the materialized-view store in `RocksDB` secondary mode.
    ///
    /// `primary_path` is the same directory the writer process opened with
    /// [`Self::open`]; `secondary_path` is a per-reader scratch directory
    /// `RocksDB` uses for the secondary instance's bookkeeping (MANIFEST
    /// tail, current view metadata). Multiple readers may open the same
    /// primary path concurrently as long as each provides a distinct
    /// secondary path.
    ///
    /// A secondary instance only catches up with the primary when
    /// [`Self::try_catch_up`] is called; reads observe the snapshot from
    /// the last successful catchup.
    ///
    /// A secondary requires a compatible container header and the exact
    /// consumer versions recorded in the manifest.
    pub fn open_secondary(
        primary_path: impl AsRef<Path>,
        secondary_path: impl AsRef<Path>,
        options: MaterializedViewStoreOptions,
    ) -> Result<Self, MaterializedViewStoreError> {
        Self::open_secondary_store(
            primary_path.as_ref(),
            secondary_path.as_ref(),
            options,
            ManifestAdmission::DeclaredConsumers,
        )
    }

    /// Opens a secondary reader of the Explorer view store.
    ///
    /// The primary must already have recorded exactly this release's bundled
    /// consumer manifest.
    pub fn open_explorer_views_secondary(
        primary_path: impl AsRef<Path>,
        secondary_path: impl AsRef<Path>,
        mut options: MaterializedViewStoreOptions,
    ) -> Result<Self, MaterializedViewStoreError> {
        options.consumers = &BUNDLED_CONSUMERS;
        Self::open_secondary_store(
            primary_path.as_ref(),
            secondary_path.as_ref(),
            options,
            ManifestAdmission::ExactBundled,
        )
    }

    fn open_secondary_store(
        primary_path: &Path,
        secondary_path: &Path,
        options: MaterializedViewStoreOptions,
        manifest_admission: ManifestAdmission,
    ) -> Result<Self, MaterializedViewStoreError> {
        options
            .rocksdb_resource_budget
            .validate()
            .map_err(|reason| MaterializedViewStoreError::InvalidOptions { reason })?;
        validate_consumer_declarations(options.consumers)?;
        let generation =
            zinder_store::SecondaryGeneration::open_derived(primary_path, secondary_path)
                .map_err(MaterializedViewStoreError::Generation)?;
        let primary_path = generation.primary_path();
        let secondary_path = generation.secondary_path(secondary_path);
        let existing_column_families = existing_column_family_names(primary_path)?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Secondary {
                primary_path,
                secondary_path,
            },
            options.rocksdb_resource_budget,
            |cache, rocksdb_resource_budget| {
                existing_column_family_descriptors(
                    cache,
                    rocksdb_resource_budget,
                    &existing_column_families,
                )
            },
        )
        .map_err(|source| MaterializedViewStoreError::Open {
            path: primary_path.to_path_buf(),
            source,
        })?;
        let selected_path = primary_path.to_owned();
        let store = Self {
            db: Arc::new(bounded_open.db),
            generation: Some(Arc::new(generation)),
            pending: Arc::default(),
            repair: false,
            sync_writes: options.sync_writes,
            storage_path: selected_path,
            consumers: options.consumers,
            rocksdb_resource_budget: options.rocksdb_resource_budget,
            reorg_policy: None,
            is_secondary: true,
            catch_up_barrier: Arc::new(RwLock::new(())),
            block_cache: bounded_open.block_cache,
            write_buffer_manager: bounded_open.write_buffer_manager,
            statistics: bounded_open.statistics,
            io_mode: bounded_open.io_mode,
            resource_gauge_throttle: Arc::new(ResourceGaugeThrottle::default()),
            logical_write_bytes: Arc::new(AtomicU64::new(0)),
            view_state_generation: Arc::new(AtomicU64::new(0)),
            view_data_revision: Arc::new(Mutex::new(0)),
            catch_up_failed: Arc::new(AtomicBool::new(false)),
            catch_up_started: Arc::new(Mutex::new(None)),
        };
        store.admit_open_secondary_store(manifest_admission)?;
        store.refresh_repair_set()?;
        store.check_generation()?;
        store.record_rocksdb_properties();
        Ok(store)
    }

    fn admit_open_secondary_store(
        &self,
        manifest_admission: ManifestAdmission,
    ) -> Result<(), MaterializedViewStoreError> {
        Self::retry_secondary_validation(
            false,
            || self.catch_up_secondary(),
            || self.validate_open_secondary_store_once(manifest_admission),
        )
    }

    fn validate_open_secondary_store_once(
        &self,
        manifest_admission: ManifestAdmission,
    ) -> Result<(), MaterializedViewStoreError> {
        self.store_format_version()?;
        let recorded = self.read_consumer_manifest()?;
        if manifest_admission == ManifestAdmission::ExactBundled {
            Self::validate_exact_bundled_consumer_identities(&recorded)?;
        }
        Self::validate_declared_consumer_schemas(self.consumers, &recorded)?;
        validate_column_family_identity(&self.db.cf_names(), self.consumers)
    }

    fn check_generation(&self) -> Result<(), MaterializedViewStoreError> {
        if let Some(generation) = &self.generation
            && !generation
                .is_current()
                .map_err(MaterializedViewStoreError::Generation)?
        {
            return Err(MaterializedViewStoreError::GenerationChanged);
        }
        Ok(())
    }

    /// Advances the secondary instance's view to the primary's latest
    /// durable state.
    ///
    /// No-op on a primary instance: `RocksDB` returns immediately because
    /// there is no upstream MANIFEST to tail.
    pub fn try_catch_up(&self) -> Result<(), MaterializedViewStoreError> {
        if !self.is_secondary {
            return Ok(());
        }
        *self.catch_up_started.lock() = Some(Instant::now());
        let catch_up_guard = self.catch_up_barrier.write();
        let outcome = self
            .check_generation()
            .and_then(|()| {
                Self::retry_secondary_validation(
                    true,
                    || self.catch_up_secondary(),
                    || {
                        self.store_format_version()?;
                        self.validate_consumer_schemas()?;
                        self.refresh_repair_set().map(drop)
                    },
                )
            })
            .and_then(|()| self.check_generation());
        // A failed catch-up withdraws the views until one succeeds, and
        // either change moves the generation a reader's watch compares.
        if self
            .catch_up_failed
            .swap(outcome.is_err(), Ordering::AcqRel)
            != outcome.is_err()
        {
            self.view_state_generation.fetch_add(1, Ordering::AcqRel);
        }
        *self.catch_up_started.lock() = None;
        drop(catch_up_guard);
        outcome
    }

    /// Waits a bounded time for an in-progress secondary catch-up, or not at
    /// all once one has held the barrier past the bound, and returns the read
    /// guard when the catch-up settled. `None` means the views are unsettled.
    fn settled_read(&self) -> Option<RwLockReadGuard<'_, ()>> {
        if self.catch_up_stalled() {
            return None;
        }
        self.catch_up_barrier.try_read_for(CATCH_UP_SETTLE_WAIT)
    }

    /// Holds the catch-up barrier for one secondary read, or refuses the read
    /// while a catch-up is stalled, because a stalled catch-up can hold
    /// `RocksDB`'s database lock that the read would wait on.
    fn settled_for_read(
        &self,
    ) -> Result<Option<RwLockReadGuard<'_, ()>>, MaterializedViewStoreError> {
        if !self.is_secondary {
            return Ok(None);
        }
        self.settled_read()
            .map(Some)
            .ok_or(MaterializedViewStoreError::CatchUpStalled)
    }

    /// Opens one live-store read under the catch-up barrier a secondary read
    /// holds.
    fn reader(
        &self,
    ) -> Result<(Option<RwLockReadGuard<'_, ()>>, StoreReader<'_>), MaterializedViewStoreError>
    {
        Ok((
            self.settled_for_read()?,
            StoreReader {
                store: self,
                snapshot: None,
            },
        ))
    }

    /// Returns whether a secondary catch-up has held the barrier past the
    /// settle bound.
    ///
    /// A stalled catch-up can hold `RocksDB`'s own database lock, so a read
    /// started meanwhile may block too: while this holds, readers withdraw the
    /// views instead of reading the store.
    #[must_use]
    pub fn catch_up_stalled(&self) -> bool {
        self.catch_up_started
            .lock()
            .is_some_and(|started| started.elapsed() >= CATCH_UP_SETTLE_WAIT)
    }

    fn retry_secondary_validation(
        catch_up_first: bool,
        mut catch_up: impl FnMut() -> Result<(), MaterializedViewStoreError>,
        mut validate: impl FnMut() -> Result<(), MaterializedViewStoreError>,
    ) -> Result<(), MaterializedViewStoreError> {
        retry_missing_sst(|attempt| {
            if attempt > 1 {
                metrics::counter!("zinder_materialized_views_secondary_catchup_retries_total")
                    .increment(1);
                tracing::debug!(
                    target: "zinder::materialized_views",
                    event = "secondary_catchup_missing_sst_retry",
                    attempt = attempt - 1,
                    max_attempts = MISSING_SST_ATTEMPTS,
                    "materialized-view secondary crossed a primary-compaction file race; retrying catchup"
                );
            }
            if catch_up_first || attempt > 1 {
                catch_up()?;
            }
            validate()
        })
    }

    fn catch_up_secondary(&self) -> Result<(), MaterializedViewStoreError> {
        self.db.try_catch_up_with_primary().map_err(|source| {
            MaterializedViewStoreError::Operation {
                operation: "try_catch_up_with_primary",
                column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
                source,
            }
        })
    }

    /// Reads the view-data revision the store's data was last committed at.
    fn persisted_view_data_revision(&self) -> Result<u64, MaterializedViewStoreError> {
        let Some(bytes) = self.get(
            MaterializedViewStoreTable::ConsumerMetadata,
            VIEW_DATA_REVISION_KEY,
        )?
        else {
            return Ok(0);
        };
        let bytes: [u8; 8] =
            bytes
                .as_slice()
                .try_into()
                .map_err(|_| MaterializedViewStoreError::Decode {
                    column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
                    reason: "view-data revision requires 8 bytes".to_owned(),
                })?;
        Ok(u64::from_be_bytes(bytes))
    }

    /// Admits the views for one response: records whether the replay-stop
    /// marker is present, or unreadable, and the catch-up generation.
    ///
    /// On a secondary the watch waits for an in-progress catch-up, so the
    /// generation it records covers every state a later read can see. Pass
    /// it to [`Self::replay_stop_unchanged_since`] after the response's view
    /// reads.
    #[must_use]
    #[allow(
        clippy::significant_drop_tightening,
        reason = "the read guard keeps a catch-up from landing between the watch's reads"
    )]
    pub fn replay_stop_watch(&self) -> MaterializedViewReplayStopWatch {
        let settled = self.is_secondary.then(|| self.settled_read());
        // A catch-up that holds the barrier past the bound leaves the views
        // unsettled: they are withdrawn, and the watch reads nothing from a
        // store whose reads could block behind it.
        let unsettled = matches!(settled, Some(None));
        if unsettled {
            return MaterializedViewReplayStopWatch {
                generation: self.view_state_generation.load(Ordering::Acquire),
                revision: None,
                unsettled,
                stopped: true,
            };
        }
        let revision = self.persisted_view_data_revision();
        MaterializedViewReplayStopWatch {
            generation: self.view_state_generation.load(Ordering::Acquire),
            revision: revision.as_ref().ok().copied(),
            unsettled,
            stopped: unsettled
                || self.catch_up_failed.load(Ordering::Acquire)
                || revision.is_err()
                || !matches!(self.replay_stop_under_guard(), Ok(None)),
        }
    }

    /// Returns whether a response admitted with `watch` read only states in
    /// which replay was not stopped.
    ///
    /// It holds when the watch saw no marker, no secondary catch-up since then
    /// observed the marker appear or clear, and the marker is still absent.
    #[must_use]
    pub fn replay_stop_unchanged_since(&self, watch: MaterializedViewReplayStopWatch) -> bool {
        let current = self.replay_stop_watch();
        !watch.stopped && current == watch
    }

    /// Checks the shared checkpoint against the canonical epoch and its tip.
    /// The same block can become the tip again after intervening reorgs.
    pub fn replay_complete_at(
        &self,
        epoch: &ChainEpoch,
    ) -> Result<bool, MaterializedViewStoreError> {
        Ok(!self.repair_pending()
            && self.replay_stop()?.is_none()
            && self.chain_event_transition()?.is_none()
            && self
                .consumer_state(crate::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?
                .is_some_and(|state| {
                    state.chain_epoch_id == epoch.id
                        && state.tip_height == epoch.visible_tip_height
                        && state.tip_hash == epoch.visible_tip_hash
                }))
    }

    /// Publishes a replayed sibling while the caller pins the canonical epoch.
    /// Returns the reservation to retry if another transition began since admission.
    pub fn try_publish_rebuild(
        &self,
        rebuild: zinder_store::DerivedStoreRebuild,
        epoch: &ChainEpoch,
    ) -> Result<Option<zinder_store::DerivedStoreRebuild>, MaterializedViewStoreError> {
        if self.is_secondary || self.storage_path != rebuild.staging_path() {
            return Err(MaterializedViewStoreError::InvalidOptions {
                reason: "only the staged view primary can publish its rebuild",
            });
        }
        // Every page and stop marker commits under this lock. Pin the verified
        // checkpoint until the pointer switch is durable.
        let _revision = self.view_data_revision.lock();
        if self.replay_stop_under_guard()?.is_some() {
            return Err(MaterializedViewStoreError::Generation(
                std::io::Error::other("replay stopped before view publication"),
            ));
        }
        if !self.replay_complete_at(epoch)? {
            return Ok(Some(rebuild));
        }
        self.flush_wal_to_disk()?;
        rebuild
            .publish()
            .map_err(MaterializedViewStoreError::Generation)?;
        Ok(None)
    }

    /// Flushes the write-ahead log to disk so every prior write is durable.
    ///
    /// The materialized-view store opens with `sync_writes: false` by default,
    /// so writes land in the unsynced WAL. No-op on a secondary, which owns no
    /// WAL of its own.
    pub fn flush_wal_to_disk(&self) -> Result<(), MaterializedViewStoreError> {
        if self.is_secondary {
            return Ok(());
        }
        self.db
            .flush_wal(true)
            .map_err(|source| MaterializedViewStoreError::Operation {
                operation: "flush_wal",
                column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
                source,
            })
    }

    /// Creates a `RocksDB` checkpoint for backup or fixture capture.
    ///
    /// The checkpoint must be taken from a primary materialized-view store. Secondary
    /// readers may intentionally lag the primary, so checkpointing one would
    /// produce a stale restore image with a cursor that does not represent the
    /// writer's durable state.
    pub fn create_checkpoint(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<(), MaterializedViewStoreError> {
        if self.is_secondary {
            return Err(MaterializedViewStoreError::CheckpointRequiresPrimary {
                path: self.storage_path.clone(),
            });
        }
        let checkpoint = Checkpoint::new(self.db.as_ref()).map_err(|source| {
            MaterializedViewStoreError::Checkpoint {
                path: path.as_ref().to_path_buf(),
                source,
            }
        })?;
        checkpoint
            .create_checkpoint(path.as_ref())
            .map_err(|source| MaterializedViewStoreError::Checkpoint {
                path: path.as_ref().to_path_buf(),
                source,
            })
    }

    /// Returns the filesystem path the store opened from.
    #[must_use]
    pub fn storage_path(&self) -> &Path {
        &self.storage_path
    }

    /// Returns the filesystem I/O mode resolved when opening this store.
    #[must_use]
    pub const fn rocksdb_io_mode(&self) -> RocksDbIoMode {
        self.io_mode
    }

    /// Returns the current shared block-cache usage in bytes.
    #[must_use]
    pub fn block_cache_usage_bytes(&self) -> usize {
        self.block_cache.get_usage()
    }

    /// Returns the configured total memtable budget in bytes.
    #[must_use]
    pub fn memtable_budget_bytes(&self) -> usize {
        self.write_buffer_manager.get_buffer_size()
    }

    /// Returns the current write-buffer-manager memory usage in bytes.
    #[must_use]
    pub fn memtable_budget_usage_bytes(&self) -> usize {
        self.write_buffer_manager.get_usage()
    }

    /// Returns true when this store was opened with at least one
    /// consumer-owned column family.
    ///
    /// The ingest writer uses this to skip materialized-view dispatch for narrowly
    /// scoped tests that exercise canonical storage with synthetic block
    /// bytes and no materialized-view consumers. Production opens the store through
    /// the ingest/explorer column-family list, so real deployments always
    /// dispatch.
    #[must_use]
    pub fn has_consumer_column_families(&self) -> bool {
        self.consumers
            .iter()
            .any(|schema| !schema.column_families.is_empty())
    }

    /// Dispatches chain-event consumers and atomically writes their rows plus
    /// cursor advances.
    ///
    /// `blocks` contains the already-parsed committed block contexts for this
    /// event. Callers own context construction because only the ingest writer
    /// has the canonical commit batch and prevout read path in scope.
    pub fn write_chain_event<S>(
        &self,
        consumers: &mut [&mut dyn BlockKeyedConsumer],
        inputs: ChainEventDispatchInputs<'_>,
        blocks: &HashMap<BlockHeight, Arc<BlockCommitContext>, S>,
    ) -> Result<Vec<MaterializedViewWriteMeasurement>, MaterializedViewError>
    where
        S: BuildHasher,
    {
        let mut event_consumers: [&mut dyn MaterializedViewConsumer; 0] = [];
        self.write_chain_event_chunk_with_event_consumers(
            ChainEventDispatchConsumers {
                block_consumers: consumers,
                event_consumers: &mut event_consumers,
            },
            inputs,
            blocks,
            true,
        )
    }

    /// Dispatches one replay chunk and optionally advances chain-event
    /// cursors.
    ///
    /// Replay callers use this when a retained canonical event is too large
    /// to hydrate as one in-memory unit. Intermediate chunks persist
    /// deterministic consumer rows without advancing the cursor; the final
    /// chunk advances all consumer cursors in the same write batch as its
    /// rows. If the process exits between chunks, replay restarts from the
    /// canonical event and overwrites the already-materialized rows.
    pub fn write_chain_event_chunk<S>(
        &self,
        consumers: &mut [&mut dyn BlockKeyedConsumer],
        inputs: ChainEventDispatchInputs<'_>,
        blocks: &HashMap<BlockHeight, Arc<BlockCommitContext>, S>,
        advance_cursor: bool,
    ) -> Result<Vec<MaterializedViewWriteMeasurement>, MaterializedViewError>
    where
        S: BuildHasher,
    {
        let mut event_consumers: [&mut dyn MaterializedViewConsumer; 0] = [];
        self.write_chain_event_chunk_with_event_consumers(
            ChainEventDispatchConsumers {
                block_consumers: consumers,
                event_consumers: &mut event_consumers,
            },
            inputs,
            blocks,
            advance_cursor,
        )
    }

    /// Dispatches one replay chunk to block-keyed and direct chain-event
    /// consumers, optionally advancing chain-event cursors.
    ///
    /// Direct consumers observe the event envelope itself rather than the
    /// committed block contexts. They share the same write batch and cursor
    /// advance as block-keyed consumers, so a crash never records an incident
    /// without advancing its replay cursor or vice versa.
    pub fn write_chain_event_chunk_with_event_consumers<S>(
        &self,
        consumers: ChainEventDispatchConsumers<'_, '_, '_, '_>,
        inputs: ChainEventDispatchInputs<'_>,
        blocks: &HashMap<BlockHeight, Arc<BlockCommitContext>, S>,
        advance_cursor: bool,
    ) -> Result<Vec<MaterializedViewWriteMeasurement>, MaterializedViewError>
    where
        S: BuildHasher,
    {
        self.write_chain_event_batch(
            consumers,
            inputs,
            blocks,
            ChainEventBatchProgress::Cursor { advance_cursor },
        )
    }

    /// Dispatches one page of a chain-event transition and records its
    /// progress in the same write batch.
    ///
    /// [`ChainEventWriteProgress::Complete`] advances every consumer cursor and
    /// clears the transition record. [`ChainEventWriteProgress::Partial`]
    /// leaves the cursors and stores the record, so a crash between pages
    /// resumes after the last written height.
    pub fn write_chain_event_page<S>(
        &self,
        consumers: ChainEventDispatchConsumers<'_, '_, '_, '_>,
        inputs: ChainEventDispatchInputs<'_>,
        blocks: &HashMap<BlockHeight, Arc<BlockCommitContext>, S>,
        progress: ChainEventWriteProgress<'_>,
    ) -> Result<Vec<MaterializedViewWriteMeasurement>, MaterializedViewError>
    where
        S: BuildHasher,
    {
        self.write_chain_event_batch(
            consumers,
            inputs,
            blocks,
            ChainEventBatchProgress::Page(progress),
        )
    }

    fn write_chain_event_batch<S>(
        &self,
        consumers: ChainEventDispatchConsumers<'_, '_, '_, '_>,
        inputs: ChainEventDispatchInputs<'_>,
        blocks: &HashMap<BlockHeight, Arc<BlockCommitContext>, S>,
        progress: ChainEventBatchProgress<'_>,
    ) -> Result<Vec<MaterializedViewWriteMeasurement>, MaterializedViewError>
    where
        S: BuildHasher,
    {
        let advance_cursor = progress.advances_cursor();
        let ChainEventDispatchConsumers {
            block_consumers,
            event_consumers,
        } = consumers;
        let mut batch = WriteBatch::default();
        let mut ctx = MaterializedViewConsumerCtx {
            store: self,
            batch: &mut batch,
        };
        let block_checkpoint = block_checkpoint(inputs, blocks);
        let mut measurements =
            Vec::with_capacity(block_consumers.len().saturating_add(event_consumers.len()));

        for consumer in block_consumers.iter_mut() {
            let consumer_name = consumer.name();
            let before = WriteBatchSize::capture(ctx.batch);
            let started_at = Instant::now();
            consumer
                .begin_batch(&mut ctx)
                .map_err(MaterializedViewError::Consumer)?;
            dispatch_chain_event_to_block_consumer(&mut **consumer, inputs, &mut ctx, blocks)?;
            consumer
                .finish_batch(&mut ctx)
                .map_err(MaterializedViewError::Consumer)?;
            consumer
                .stage_chain_event_checkpoint(block_checkpoint, &mut ctx)
                .map_err(MaterializedViewError::Consumer)?;
            self.stage_height_undo_index_pruning(
                consumer_name,
                inputs.chain_event,
                blocks,
                ctx.batch,
            )?;
            measurements.push(MaterializedViewWriteMeasurement::from_batch_delta(
                consumer_name,
                before,
                ctx.batch,
                started_at.elapsed(),
            ));
        }
        for consumer in event_consumers.iter_mut() {
            let consumer_name = consumer.name();
            let before = WriteBatchSize::capture(ctx.batch);
            let started_at = Instant::now();
            dispatch_chain_event_to_consumer(&mut **consumer, inputs, &mut ctx)?;
            measurements.push(MaterializedViewWriteMeasurement::from_batch_delta(
                consumer_name,
                before,
                ctx.batch,
                started_at.elapsed(),
            ));
        }

        if advance_cursor {
            let cursor_column_family =
                self.column_family(MaterializedViewStoreTable::ChainEventCursor)?;
            for consumer in event_consumers.iter() {
                self.stage_event_coverage(&mut batch, consumer.name(), inputs.event_sequence, 0)?;
            }
            let names = block_consumers
                .iter()
                .map(|view| view.name())
                .chain(event_consumers.iter().map(|view| view.name()));
            for name in names {
                stage_consumer_cursor_and_measure(
                    &mut batch,
                    &cursor_column_family,
                    name,
                    inputs.chain_cursor,
                    &mut measurements,
                );
            }
        }
        self.commit_chain_event_batch(&mut batch, block_checkpoint, progress)?;
        record_materialized_view_write_measurements(&measurements);
        Ok(measurements)
    }

    fn commit_chain_event_batch(
        &self,
        batch: &mut WriteBatch,
        checkpoint: MaterializedViewBlockCheckpoint<'_>,
        progress: ChainEventBatchProgress<'_>,
    ) -> Result<(), MaterializedViewStoreError> {
        self.stage_replay_head(batch, checkpoint, progress)?;
        self.stage_transition_record(batch, progress)?;
        crash_point("materialized_view.chain_event_chunk.before_write");
        self.write_batch(batch)?;
        if self.repair
            && let ChainEventBatchProgress::Page(page) = progress
        {
            let mut pending = self.pending.write();
            match page {
                ChainEventWriteProgress::Complete => *pending = repair::PendingViews::default(),
                ChainEventWriteProgress::Partial(transition) => pending.record_progress(transition),
            }
        }
        crash_point("materialized_view.chain_event_chunk.after_write");
        Ok(())
    }

    /// Stages the transition record a page write leaves behind: cleared when
    /// the page completes its transition, stored when it does not.
    ///
    /// No page write touches the replay-stop marker: a stop is terminal until
    /// the views are rebuilt on a fresh path.
    fn stage_transition_record(
        &self,
        batch: &mut WriteBatch,
        progress: ChainEventBatchProgress<'_>,
    ) -> Result<(), MaterializedViewStoreError> {
        let ChainEventBatchProgress::Page(progress) = progress else {
            return Ok(());
        };
        let metadata = self.column_family(MaterializedViewStoreTable::ConsumerMetadata)?;
        match progress {
            ChainEventWriteProgress::Complete => {
                batch.delete_cf(&metadata, self.transition_key());
            }
            ChainEventWriteProgress::Partial(transition) => {
                batch.put_cf(
                    &metadata,
                    self.transition_key(),
                    encode_transition_progress(transition)?,
                );
            }
        }
        Ok(())
    }

    /// Stages the deletes that keep one consumer's height undo index within
    /// the reorg window: applying height `h` deletes the row at `h - W`.
    ///
    /// The deletes follow the consumer's own writes in the batch, so a batch
    /// longer than the window still ends without the rows it moved out.
    fn stage_height_undo_index_pruning<S>(
        &self,
        consumer: MaterializedViewConsumerName,
        chain_event: &ChainEvent,
        blocks: &HashMap<BlockHeight, Arc<BlockCommitContext>, S>,
        batch: &mut WriteBatch,
    ) -> Result<(), MaterializedViewStoreError>
    where
        S: BuildHasher,
    {
        let (Some(reorg_policy), Some(column_family)) =
            (self.reorg_policy, self.height_undo_index_of(consumer))
        else {
            return Ok(());
        };
        let committed = match chain_event {
            ChainEvent::ChainCommitted { committed }
            | ChainEvent::ChainReorged { committed, .. } => committed.block_range,
            _ => return Ok(()),
        };
        let handle = self.consumer_column_family(column_family)?;
        for height in committed {
            if !blocks.contains_key(&height) {
                continue;
            }
            if let Some(leaving) = height
                .value()
                .checked_sub(reorg_policy.reorg_window_blocks())
                .filter(|leaving| *leaving > 0)
            {
                batch.delete_cf(
                    &handle,
                    encode_height_key_ascending(BlockHeight::new(leaving)),
                );
            }
        }
        Ok(())
    }

    fn height_undo_index_of(&self, consumer: MaterializedViewConsumerName) -> Option<&'static str> {
        self.consumers
            .iter()
            .find(|schema| schema.name == consumer)
            .and_then(|schema| schema.height_undo_index)
    }

    /// Deletes every height undo row the reorg window no longer reaches and
    /// reclaims the disk space it held.
    ///
    /// For each declared
    /// [`height_undo_index`](MaterializedViewConsumerSchema::height_undo_index),
    /// a pass covers the rows at or below the index's newest height minus the
    /// window. One range delete hides any such row still visible, the SST
    /// files that hold only rows in that range are dropped, and a compaction
    /// rewrites the files that still reach into it. Rows within the window, and
    /// so the newest height a reader takes from the index, are untouched. A
    /// store opened without [`MaterializedViewStoreOptions::reorg_policy`], or
    /// as a secondary, prunes nothing.
    ///
    /// The pass decides from the SST files, not the visible rows, so a pass
    /// interrupted after its range delete reclaims the files on the next call.
    /// `should_stop` is checked before each index and between the steps of one,
    /// so a stopped pass leaves the rest for a later call. Only the compaction
    /// runs uninterrupted; dropping whole files first leaves it the files that
    /// straddle the end of the range and recent unsorted files.
    ///
    /// Hosts call this after opening a store, off any latency-sensitive path.
    /// It is safe beside chain-event writes, which touch only heights above
    /// the pruned range.
    pub fn prune_undo_indexes(
        &self,
        should_stop: impl Fn() -> bool,
    ) -> Result<Vec<UndoIndexPruning>, MaterializedViewStoreError> {
        let Some(reorg_policy) = self.reorg_policy else {
            return Ok(Vec::new());
        };
        let mut prunings = Vec::new();
        for column_family in self
            .consumers
            .iter()
            .filter_map(|schema| schema.height_undo_index)
        {
            if should_stop() {
                break;
            }
            if let Some(pruning) =
                self.prune_undo_index(column_family, reorg_policy, &should_stop)?
            {
                prunings.push(pruning);
            }
        }
        Ok(prunings)
    }

    fn prune_undo_index(
        &self,
        column_family: &'static str,
        reorg_policy: CanonicalReorgPolicy,
        should_stop: &impl Fn() -> bool,
    ) -> Result<Option<UndoIndexPruning>, MaterializedViewStoreError> {
        let Some(newest_height) = self.last_materialized_height_ascending(column_family)? else {
            return Ok(None);
        };
        let Some(pruned_through) = newest_height
            .value()
            .checked_sub(reorg_policy.reorg_window_blocks())
            .filter(|pruned_through| *pruned_through > 0)
            .map(BlockHeight::new)
        else {
            return Ok(None);
        };
        let first_key = encode_height_key_ascending(BlockHeight::new(0));
        let last_pruned_key = encode_height_key_ascending(pruned_through);
        let handle = self.consumer_column_family(column_family)?;
        let operation_error = |operation| {
            move |source| MaterializedViewStoreError::ConsumerOperation {
                operation,
                name: column_family,
                source,
            }
        };
        let sst_bytes_before = self.total_sst_file_bytes(&handle);
        let oldest_key = self
            .db
            .iterator_cf(&handle, IteratorMode::Start)
            .next()
            .transpose()
            .map_err(operation_error("first_key"))?
            .map(|(key, _payload)| key);
        if oldest_key.is_some_and(|key| key.as_ref() <= last_pruned_key.as_slice()) {
            let mut batch = WriteBatch::default();
            // The range end is exclusive, so it names the first retained height.
            batch.delete_range_cf(
                &handle,
                first_key,
                encode_height_key_ascending(pruned_through.next().unwrap_or(pruned_through)),
            );
            self.write(&batch).map_err(operation_error("prune_range"))?;
        }
        // Flushing keeps every tombstone in the range durable while whole
        // files below it are dropped, so no older row version can resurface.
        self.db
            .flush_cf(&handle)
            .map_err(operation_error("prune_flush"))?;
        if !self.has_sst_file_reaching(column_family, &last_pruned_key)? || should_stop() {
            return Ok(None);
        }
        // `DeleteFilesInRange` treats its end key as inclusive.
        self.db
            .delete_file_in_range_cf(&handle, first_key, last_pruned_key)
            .map_err(operation_error("prune_files"))?;
        if should_stop() {
            return Ok(None);
        }
        let mut compact_options = CompactOptions::default();
        compact_options.set_exclusive_manual_compaction(false);
        compact_options.set_bottommost_level_compaction(BottommostLevelCompaction::ForceOptimized);
        self.db.compact_range_cf_opt(
            &handle,
            Some(first_key),
            Some(last_pruned_key),
            &compact_options,
        );
        Ok(Some(UndoIndexPruning {
            column_family,
            pruned_through_height: pruned_through,
            sst_bytes_before,
            sst_bytes_after: self.total_sst_file_bytes(&handle),
        }))
    }

    /// Returns whether an SST file of `column_family` holds a key at or below
    /// `last_key`, including deleted keys a compaction has not dropped yet.
    fn has_sst_file_reaching(
        &self,
        column_family: &'static str,
        last_key: &[u8],
    ) -> Result<bool, MaterializedViewStoreError> {
        let live_files = self.db.live_files().map_err(|source| {
            MaterializedViewStoreError::ConsumerOperation {
                operation: "live_files",
                name: column_family,
                source,
            }
        })?;
        Ok(live_files.iter().any(|file| {
            file.column_family_name == column_family
                && file
                    .start_key
                    .as_deref()
                    .is_some_and(|start_key| start_key <= last_key)
        }))
    }

    fn total_sst_file_bytes(&self, handle: &Arc<rust_rocksdb::BoundColumnFamily<'_>>) -> u64 {
        self.db
            .property_int_value_cf(handle, "rocksdb.total-sst-files-size")
            .ok()
            .flatten()
            .unwrap_or(0)
    }

    /// Reads the observed suffix for one event view. No record means that no
    /// event has yet established coverage, even when the view has no rows.
    pub fn event_coverage(
        &self,
        consumer: MaterializedViewConsumerName,
    ) -> Result<Option<EventCoverage>, MaterializedViewStoreError> {
        let _settled = self.settled_for_read()?;
        let Some(bytes) = self.get(
            MaterializedViewStoreTable::ConsumerMetadata,
            &event_coverage_key(consumer),
        )?
        else {
            return Ok(None);
        };
        let ([first, through, observed], []) = bytes.as_chunks::<8>() else {
            return Err(materialized_view_state_decode_error(
                "invalid event coverage",
            ));
        };
        let first_sequence = u64::from_be_bytes(*first);
        let through_sequence = u64::from_be_bytes(*through);
        if first_sequence > through_sequence {
            return Err(materialized_view_state_decode_error(
                "inverted event coverage",
            ));
        }
        Ok(Some(EventCoverage {
            first_sequence,
            through_sequence,
            first_observed_unix_millis: u64::from_be_bytes(*observed),
        }))
    }

    fn stage_event_coverage(
        &self,
        batch: &mut WriteBatch,
        consumer: MaterializedViewConsumerName,
        sequence: u64,
        observed: u64,
    ) -> Result<(), MaterializedViewStoreError> {
        let previous = self
            .event_coverage(consumer)?
            .filter(|coverage| coverage.through_sequence.checked_add(1) == Some(sequence));
        let first = previous.map_or(sequence, |coverage| coverage.first_sequence);
        let start = previous.map_or(observed, |coverage| coverage.first_observed_unix_millis);
        let metadata = self.column_family(MaterializedViewStoreTable::ConsumerMetadata)?;
        batch.put_cf(
            &metadata,
            event_coverage_key(consumer),
            [
                first.to_be_bytes(),
                sequence.to_be_bytes(),
                start.to_be_bytes(),
            ]
            .as_flattened(),
        );
        Ok(())
    }

    /// Dispatches one mempool consumer and atomically writes its rows plus
    /// cursor advance.
    pub fn write_mempool_event(
        &self,
        consumer: &mut dyn MaterializedViewMempoolConsumer,
        event: &crate::consumer::MempoolConsumerEvent<'_>,
        cursor_bytes: &[u8],
    ) -> Result<MaterializedViewWriteMeasurement, MaterializedViewError> {
        let mut batch = WriteBatch::default();
        let mut ctx = MaterializedViewConsumerCtx {
            store: self,
            batch: &mut batch,
        };
        let consumer_name = consumer.name();
        let before = WriteBatchSize::capture(ctx.batch);
        let started_at = Instant::now();
        consumer
            .apply_mempool_event(event, &mut ctx)
            .map_err(MaterializedViewError::Consumer)?;
        let mut measurement = MaterializedViewWriteMeasurement::from_batch_delta(
            consumer_name,
            before,
            ctx.batch,
            started_at.elapsed(),
        );
        let cursor_before = WriteBatchSize::capture(&batch);
        self.stage_event_coverage(
            &mut batch,
            consumer_name,
            event.event_sequence,
            event.source_observed_unix_millis,
        )?;
        self.stage_mempool_event_cursor_advance(&mut batch, consumer_name, cursor_bytes)?;
        measurement.add_batch_delta(cursor_before, &batch);
        self.write_batch(&batch)?;
        record_materialized_view_write_measurements(std::slice::from_ref(&measurement));
        Ok(measurement)
    }

    /// Atomically persists `cursor_bytes` for a chain-event consumer.
    ///
    /// Each call commits its own `WriteBatch`. Consumers that need to bundle
    /// cursor advances with their own data writes use [`Self::write_batch`]
    /// instead.
    pub fn put_chain_event_cursor(
        &self,
        consumer: MaterializedViewConsumerName,
        cursor_bytes: &[u8],
    ) -> Result<(), MaterializedViewStoreError> {
        let mut batch = WriteBatch::default();
        self.stage_chain_event_cursor(&mut batch, consumer, cursor_bytes)?;
        self.write(&batch)
            .map_err(|source| MaterializedViewStoreError::Operation {
                operation: "put_chain_event_cursor",
                column_family: MaterializedViewStoreColumnFamily::ChainEventCursor,
                source,
            })?;
        self.record_consumer_batch_if_selected(consumer, &batch);
        Ok(())
    }

    /// Refreshes exported `RocksDB` resource and I/O metrics immediately.
    ///
    /// Normal writes sample these metrics through a one-second throttle. A
    /// bounded benchmark or an operator snapshot can call this after a short
    /// write burst so the exported ticker gauges include the completed work.
    pub fn refresh_rocksdb_resource_metrics(&self) {
        self.record_rocksdb_properties();
    }

    /// Returns serialized bytes submitted in successful write batches since
    /// this process opened the store.
    #[must_use]
    pub fn logical_write_bytes(&self) -> u64 {
        self.logical_write_bytes.load(Ordering::Relaxed)
    }

    /// Stages one chain-event cursor in a caller-owned atomic write batch.
    ///
    /// Snapshot-backed consumers use this to activate materialized state and
    /// adopt the event boundary in the same commit.
    pub fn stage_chain_event_cursor(
        &self,
        batch: &mut WriteBatch,
        consumer: MaterializedViewConsumerName,
        cursor_bytes: &[u8],
    ) -> Result<(), MaterializedViewStoreError> {
        let column_family = self.column_family(MaterializedViewStoreTable::ChainEventCursor)?;
        batch.put_cf(&column_family, consumer.as_str().as_bytes(), cursor_bytes);
        Ok(())
    }

    /// Atomically persists `cursor_bytes` for a mempool-event consumer.
    pub fn put_mempool_event_cursor(
        &self,
        consumer: MaterializedViewConsumerName,
        cursor_bytes: &[u8],
    ) -> Result<(), MaterializedViewStoreError> {
        let mut batch = WriteBatch::default();
        let column_family = self.column_family(MaterializedViewStoreTable::MempoolEventCursor)?;
        batch.put_cf(&column_family, consumer.as_str().as_bytes(), cursor_bytes);
        self.write(&batch)
            .map_err(|source| MaterializedViewStoreError::Operation {
                operation: "put_mempool_event_cursor",
                column_family: MaterializedViewStoreColumnFamily::MempoolEventCursor,
                source,
            })
    }

    /// Reads the admitted container version from the frozen header.
    pub fn store_format_version(&self) -> Result<u16, MaterializedViewStoreError> {
        admit_header(&self.db)
    }

    /// Commits a prepared `WriteBatch` to the database.
    ///
    /// Consumers use this to bundle a cursor write together with their own
    /// data writes so the persisted cursor never advances without the
    /// underlying state having reached durability.
    pub fn write_batch(&self, batch: &WriteBatch) -> Result<(), MaterializedViewStoreError> {
        self.write(batch)
            .map_err(|source| MaterializedViewStoreError::Operation {
                operation: "write_batch",
                column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
                source,
            })
    }

    /// Commits a batch owned by one stable consumer identity and attributes
    /// its successful writes to that consumer's operational counters.
    ///
    /// Callers use this for backfill, seed, and repair batches that do not pass
    /// through chain-event dispatch. The batch must contain only rows and
    /// metadata owned by `consumer`.
    pub fn write_consumer_batch(
        &self,
        consumer: MaterializedViewConsumerName,
        batch: &WriteBatch,
    ) -> Result<(), MaterializedViewStoreError> {
        if !self.has_consumer(consumer) {
            return Err(MaterializedViewStoreError::ConsumerNotSelected {
                consumer: consumer.as_str(),
            });
        }
        self.write_batch(batch)?;
        self.record_consumer_batch_if_selected(consumer, batch);
        Ok(())
    }

    fn record_consumer_batch_if_selected(
        &self,
        consumer: MaterializedViewConsumerName,
        batch: &WriteBatch,
    ) {
        if !self.has_consumer(consumer) {
            return;
        }
        record_materialized_view_write_measurements(std::slice::from_ref(
            &MaterializedViewWriteMeasurement {
                consumer,
                operations: usize_to_u64_saturating(batch.len()),
                logical_bytes: usize_to_u64_saturating(batch.size_in_bytes()),
                dispatch_duration: Duration::ZERO,
            },
        ));
    }

    /// Returns a column-family handle the caller can use when staging puts
    /// directly into a [`WriteBatch`].
    pub fn column_family(
        &self,
        table: MaterializedViewStoreTable,
    ) -> Result<Arc<rust_rocksdb::BoundColumnFamily<'_>>, MaterializedViewStoreError> {
        self.db
            .cf_handle(table.column_family_name())
            .ok_or_else(|| MaterializedViewStoreError::ColumnFamilyMissing {
                column_family: table.error_family(),
            })
    }

    /// Returns a handle for a consumer-owned column family registered through
    /// [`MaterializedViewStoreOptions::consumers`]. Consumers stage puts and deletes by
    /// calling `batch.put_cf(handle, key, value)` on the returned handle and
    /// committing through [`Self::write_batch`].
    pub fn consumer_column_family(
        &self,
        name: &'static str,
    ) -> Result<Arc<rust_rocksdb::BoundColumnFamily<'_>>, MaterializedViewStoreError> {
        let schema = self
            .consumers
            .iter()
            .find(|schema| schema.column_families.contains(&name))
            .ok_or(MaterializedViewStoreError::ConsumerColumnFamilyMissing { name })?;
        let handle = self
            .db
            .cf_handle(name)
            .ok_or(MaterializedViewStoreError::ConsumerColumnFamilyMissing { name })?;
        if self.is_secondary {
            self.pending.read().check_ready(schema.name)?;
        }
        Ok(handle)
    }

    /// Writes a single value into a consumer-owned column family.
    pub fn put_consumer(
        &self,
        column_family: &'static str,
        key: &[u8],
        bytes: &[u8],
    ) -> Result<(), MaterializedViewStoreError> {
        let handle = self.consumer_column_family(column_family)?;
        let mut batch = WriteBatch::default();
        batch.put_cf(&handle, key, bytes);
        self.write(&batch)
            .map_err(|source| MaterializedViewStoreError::ConsumerOperation {
                operation: "put",
                name: column_family,
                source,
            })?;
        if let Some(consumer_name) = self
            .consumers
            .iter()
            .find(|schema| schema.column_families.contains(&column_family))
            .map(|schema| schema.name)
        {
            self.record_consumer_batch_if_selected(consumer_name, &batch);
        }
        Ok(())
    }

    /// Persists the ingest plane's materialized-view status record so the explorer plane
    /// can surface it on `ServerInfo`. Opaque bytes by design: the store stays
    /// free of the explorer wire types, matching how consumer payloads are
    /// handled. See [`Self::get_materialized_view_status`].
    pub fn put_materialized_view_status(
        &self,
        bytes: &[u8],
    ) -> Result<(), MaterializedViewStoreError> {
        // The status changes every second and describes the writer, not the
        // view data, so it leaves the view-data revision as it is.
        let column_family = self.column_family(MaterializedViewStoreTable::ConsumerMetadata)?;
        let mut batch = WriteBatch::default();
        batch.put_cf(&column_family, MATERIALIZED_VIEW_STATUS_KEY, bytes);
        self.commit(&batch, ViewDataWrite::LeavesRevision)
            .map_err(|source| MaterializedViewStoreError::Operation {
                operation: "put",
                column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
                source,
            })
    }

    /// Reads the progress of the chain-event transition the last write left
    /// partly applied, or `None` when every written transition completed.
    pub fn chain_event_transition(
        &self,
    ) -> Result<Option<MaterializedViewTransitionProgress>, MaterializedViewStoreError> {
        let _settled = self.settled_for_read()?;
        self.get(
            MaterializedViewStoreTable::ConsumerMetadata,
            self.transition_key(),
        )?
        .map(|payload| decode_transition_progress(&payload))
        .transpose()
    }

    /// Records that block replay stopped on the current transition record.
    ///
    /// Readers withdraw the views while the marker is present. The marker is
    /// terminal: no write clears it, and only a rebuild on a fresh path
    /// removes it.
    pub fn record_replay_stop(
        &self,
        stop: MaterializedViewReplayStop,
    ) -> Result<(), MaterializedViewStoreError> {
        self.put(
            MaterializedViewStoreTable::ConsumerMetadata,
            REPLAY_STOP_KEY,
            &[REPLAY_STOP_VERSION, encode_replay_stop(stop)],
        )
    }

    /// Reads the replay-stop marker for a caller that already holds the
    /// catch-up barrier.
    fn replay_stop_under_guard(
        &self,
    ) -> Result<Option<MaterializedViewReplayStop>, MaterializedViewStoreError> {
        Ok(self
            .get(
                MaterializedViewStoreTable::ConsumerMetadata,
                REPLAY_STOP_KEY,
            )?
            .map(|payload| decode_replay_stop(&payload)))
    }

    /// Stages one consumer's state in a caller-owned atomic batch.
    pub fn stage_consumer_state(
        &self,
        batch: &mut WriteBatch,
        consumer: MaterializedViewConsumerName,
        state: MaterializedViewState,
    ) -> Result<(), MaterializedViewStoreError> {
        validate_materialized_view_coverage_bounds(consumer, &state)?;
        let column_family = self.column_family(MaterializedViewStoreTable::ConsumerMetadata)?;
        batch.put_cf(
            &column_family,
            consumer_state_key(consumer.as_str()),
            encode_materialized_view_state(state),
        );
        Ok(())
    }

    /// Atomically persists one consumer's state.
    pub fn put_consumer_state(
        &self,
        consumer: MaterializedViewConsumerName,
        state: MaterializedViewState,
    ) -> Result<(), MaterializedViewStoreError> {
        let mut batch = WriteBatch::default();
        self.stage_consumer_state(&mut batch, consumer, state)?;
        self.write_batch(&batch)?;
        self.record_consumer_batch_if_selected(consumer, &batch);
        Ok(())
    }

    /// Reads a bounded page from an inclusive consumer-key range.
    ///
    /// Rows before `offset` are scanned but never retained, so offset
    /// pagination cannot allocate in proportion to an untrusted offset.
    pub fn page_consumer_range(
        &self,
        column_family: &'static str,
        key_range: std::ops::RangeInclusive<&[u8]>,
        offset: u64,
        limit: usize,
    ) -> Result<Vec<ConsumerEntry>, MaterializedViewStoreError> {
        let _settled = self.settled_for_read()?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let handle = self.consumer_column_family(column_family)?;
        let (start_key, end_key_inclusive) = key_range.into_inner();
        let iterator = self.db.iterator_cf(
            &handle,
            IteratorMode::From(start_key, rust_rocksdb::Direction::Forward),
        );
        let mut skipped = 0_u64;
        let mut entries = Vec::with_capacity(limit.min(64));
        for entry in iterator {
            let (key, payload) =
                entry.map_err(|source| MaterializedViewStoreError::ConsumerOperation {
                    operation: "page_range",
                    name: column_family,
                    source,
                })?;
            if key.as_ref() > end_key_inclusive {
                break;
            }
            if skipped < offset {
                skipped = skipped.saturating_add(1);
                continue;
            }
            entries.push((key.to_vec(), payload.to_vec()));
            if entries.len() == limit {
                break;
            }
        }
        Ok(entries)
    }

    /// Visits every row in one consumer-owned column family without copying
    /// the table into an intermediate collection.
    ///
    /// The visitor borrows each key and payload directly from the `RocksDB`
    /// iterator. Returning an error fails the scan closed as an invalid
    /// consumer row.
    pub fn visit_consumer_rows(
        &self,
        column_family: &'static str,
        mut visitor: impl FnMut(&[u8], &[u8]) -> Result<(), String>,
    ) -> Result<(), MaterializedViewStoreError> {
        let _settled = self.settled_for_read()?;
        let handle = self.consumer_column_family(column_family)?;
        for entry in self.db.iterator_cf(&handle, IteratorMode::Start) {
            let (key, payload) =
                entry.map_err(|source| MaterializedViewStoreError::ConsumerOperation {
                    operation: "visit_rows",
                    name: column_family,
                    source,
                })?;
            visitor(&key, &payload).map_err(|reason| {
                MaterializedViewStoreError::ConsumerPayloadDecode {
                    name: column_family,
                    reason,
                }
            })?;
        }
        Ok(())
    }

    /// Visits every row in an inclusive consumer-key range without copying
    /// the range into an intermediate collection.
    ///
    /// The visitor borrows each key and payload directly from the `RocksDB`
    /// iterator. Returning an error fails the scan closed as an invalid
    /// consumer row.
    pub fn visit_consumer_range(
        &self,
        column_family: &'static str,
        key_range: std::ops::RangeInclusive<&[u8]>,
        mut visitor: impl FnMut(&[u8], &[u8]) -> Result<(), String>,
    ) -> Result<(), MaterializedViewStoreError> {
        let _settled = self.settled_for_read()?;
        let handle = self.consumer_column_family(column_family)?;
        let (start_key, end_key_inclusive) = key_range.into_inner();
        let iterator = self.db.iterator_cf(
            &handle,
            IteratorMode::From(start_key, rust_rocksdb::Direction::Forward),
        );
        for entry in iterator {
            let (key, payload) =
                entry.map_err(|source| MaterializedViewStoreError::ConsumerOperation {
                    operation: "visit_range",
                    name: column_family,
                    source,
                })?;
            if key.as_ref() > end_key_inclusive {
                break;
            }
            visitor(&key, &payload).map_err(|reason| {
                MaterializedViewStoreError::ConsumerPayloadDecode {
                    name: column_family,
                    reason,
                }
            })?;
        }
        Ok(())
    }

    fn stage_mempool_event_cursor_advance(
        &self,
        batch: &mut WriteBatch,
        consumer_name: MaterializedViewConsumerName,
        cursor_bytes: &[u8],
    ) -> Result<(), MaterializedViewStoreError> {
        let cf = self.column_family(MaterializedViewStoreTable::MempoolEventCursor)?;
        batch.put_cf(&cf, consumer_name.as_str().as_bytes(), cursor_bytes);
        Ok(())
    }

    /// Reads an existing store's format version and consumer manifest in one
    /// bounded read-only probe, without opening the store for writes or
    /// creating column families.
    ///
    /// Returns `Ok(None)` when `path` does not yet hold a materialized-view
    /// `RocksDB` store. Validates the persisted container format version
    /// before decoding the consumer manifest so an incompatible store format
    /// always fails with [`MaterializedViewStoreError::Header`].
    fn probe_existing_store_at_path(
        path: &Path,
        resource_budget: RocksDbResourceBudget,
    ) -> Result<Option<ProbedStoreMetadata>, MaterializedViewStoreError> {
        retry_missing_sst(|_| Self::probe_existing_store_once(path, resource_budget, false))
    }

    fn probe_existing_store_once(
        path: &Path,
        resource_budget: RocksDbResourceBudget,
        require_complete: bool,
    ) -> Result<Option<ProbedStoreMetadata>, MaterializedViewStoreError> {
        let existing_column_families = existing_column_family_names(path)?;
        if existing_column_families.is_empty() {
            return Ok(None);
        }
        let bounded_open =
            open_bounded_rocksdb_read_only_probe(path, &existing_column_families, resource_budget)
                .map_err(|source| MaterializedViewStoreError::Open {
                    path: path.to_path_buf(),
                    source,
                })?;
        admit_header(&bounded_open.db)?;
        let column_family = bounded_open
            .db
            .cf_handle(MaterializedViewStoreTable::ConsumerMetadata.column_family_name())
            .ok_or(MaterializedViewStoreError::ColumnFamilyMissing {
                column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
            })?;
        let iterator = bounded_open.db.iterator_cf(
            &column_family,
            IteratorMode::From(CONSUMER_SCHEMA_KEY_PREFIX, rust_rocksdb::Direction::Forward),
        );
        let recorded_consumers = decode_consumer_manifest_entries(iterator)?;
        if require_complete {
            Self::validate_declared_consumer_schemas(&BUNDLED_CONSUMERS, &recorded_consumers)?;
            validate_column_family_identity(&existing_column_families, &BUNDLED_CONSUMERS)?;
            let open_error = |source| MaterializedViewStoreError::Open {
                path: path.to_owned(),
                source,
            };
            let db = &bounded_open.db;
            let metadata = |key: &[u8]| db.get_cf(&column_family, key).map_err(open_error);
            if db
                .get(zinder_store::MIGRATION_JOURNAL_KEY)
                .map_err(open_error)?
                .is_some()
                || metadata(REPLAY_STOP_KEY)?.is_some()
                || metadata(CHAIN_EVENT_TRANSITION_KEY)?.is_some()
                || metadata(repair::REPAIR_TRANSITION)?.is_some()
            {
                return Ok(None);
            }
            let spend = crate::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME;
            let Some(state) = metadata(&consumer_state_key(spend.as_str()))? else {
                return Ok(None);
            };
            decode_materialized_view_state(spend, &state)?;
        }
        Ok(Some(ProbedStoreMetadata {
            existing_column_families,
            recorded_consumers,
        }))
    }

    /// Recheck under the writer lock because another process can publish after the probe.
    fn admit_locked_primary(
        &self,
        probed_fresh: bool,
        manifest_admission: ManifestAdmission,
    ) -> Result<(), MaterializedViewStoreError> {
        if probed_fresh && self.db.latest_sequence_number() == 0 {
            return self.initialize_schema_manifest();
        }
        self.store_format_version()?;
        if !probed_fresh {
            return self.validate_consumer_schemas();
        }
        let recorded = self.read_consumer_manifest()?;
        if manifest_admission == ManifestAdmission::ExactBundled {
            Self::validate_exact_bundled_consumer_identities(&recorded)?;
        }
        Self::validate_declared_consumer_schemas(self.consumers, &recorded)?;
        validate_column_family_identity(
            &existing_column_family_names(&self.storage_path)?,
            self.consumers,
        )
    }

    fn initialize_schema_manifest(&self) -> Result<(), MaterializedViewStoreError> {
        let metadata = self.column_family(MaterializedViewStoreTable::ConsumerMetadata)?;
        let mut batch = WriteBatch::default();
        VIEWS_HEADER.initialize(&mut batch);
        for consumer in self.consumers {
            let payload = encode_manifest_entry(consumer.schema_version, consumer.column_families)
                .map_err(|reason| MaterializedViewStoreError::ConsumerManifest {
                    operation: "encode_manifest_entry",
                    reason,
                })?;
            batch.put_cf(
                &metadata,
                consumer_schema_manifest_key(consumer.name.as_str()),
                payload,
            );
        }
        self.write_batch(&batch)
    }

    fn validate_consumer_schemas(&self) -> Result<(), MaterializedViewStoreError> {
        let recorded = self.read_consumer_manifest()?;
        Self::validate_declared_consumer_schemas(self.consumers, &recorded)
    }

    fn validate_exact_bundled_consumer_identities(
        recorded_consumers: &BTreeMap<String, ConsumerManifestEntry>,
    ) -> Result<(), MaterializedViewStoreError> {
        Self::reject_unknown_consumer_identities(recorded_consumers)?;
        let exact_identity_set = recorded_consumers.len() == BUNDLED_CONSUMERS.len()
            && BUNDLED_CONSUMERS
                .iter()
                .all(|consumer| recorded_consumers.contains_key(consumer.name.as_str()));
        if exact_identity_set {
            Ok(())
        } else {
            Err(MaterializedViewStoreError::ExplorerViewManifestRequiresFreshStore)
        }
    }

    fn reject_unknown_consumer_identities(
        recorded_consumers: &BTreeMap<String, ConsumerManifestEntry>,
    ) -> Result<(), MaterializedViewStoreError> {
        for (name, entry) in recorded_consumers {
            if BUNDLED_CONSUMERS
                .iter()
                .all(|consumer| consumer.name.as_str() != name)
            {
                return Err(MaterializedViewStoreError::ConsumerNotDeclared {
                    consumer: name.clone(),
                    persisted_schema_version: entry.schema_version,
                });
            }
        }
        Ok(())
    }

    fn validate_declared_consumer_schemas(
        declared: &[MaterializedViewConsumerSchema],
        recorded: &BTreeMap<String, ConsumerManifestEntry>,
    ) -> Result<(), MaterializedViewStoreError> {
        for (name, entry) in recorded {
            if declared
                .iter()
                .all(|consumer| consumer.name.as_str() != name)
            {
                return Err(MaterializedViewStoreError::ConsumerNotDeclared {
                    consumer: name.clone(),
                    persisted_schema_version: entry.schema_version,
                });
            }
        }
        for consumer in declared {
            let entry = recorded.get(consumer.name.as_str());
            if !entry.is_some_and(|entry| Self::consumer_manifest_is_exact(consumer, entry)) {
                return Err(MaterializedViewStoreError::ConsumerSchemaMismatch {
                    consumer: consumer.name.as_str(),
                    persisted: entry.map(|entry| entry.schema_version),
                    running: consumer.schema_version,
                });
            }
        }
        Ok(())
    }

    fn consumer_manifest_is_exact(
        consumer: &MaterializedViewConsumerSchema,
        recorded: &ConsumerManifestEntry,
    ) -> bool {
        recorded.schema_version == consumer.schema_version
            && Self::consumer_column_families_match(consumer, recorded)
    }

    fn consumer_column_families_match(
        consumer: &MaterializedViewConsumerSchema,
        recorded: &ConsumerManifestEntry,
    ) -> bool {
        let declared: BTreeSet<&str> = consumer.column_families.iter().copied().collect();
        let persisted: BTreeSet<&str> = recorded
            .column_families
            .iter()
            .map(String::as_str)
            .collect();
        consumer.column_families.len() == recorded.column_families.len() && declared == persisted
    }

    fn read_consumer_manifest(
        &self,
    ) -> Result<BTreeMap<String, ConsumerManifestEntry>, MaterializedViewStoreError> {
        let column_family = self.column_family(MaterializedViewStoreTable::ConsumerMetadata)?;
        let iterator = self.db.iterator_cf(
            &column_family,
            IteratorMode::From(CONSUMER_SCHEMA_KEY_PREFIX, rust_rocksdb::Direction::Forward),
        );
        decode_consumer_manifest_entries(iterator)
    }

    fn get(
        &self,
        table: MaterializedViewStoreTable,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, MaterializedViewStoreError> {
        let column_family = self.column_family(table)?;
        self.db.get_cf(&column_family, key).map_err(|source| {
            MaterializedViewStoreError::Operation {
                operation: "get",
                column_family: table.error_family(),
                source,
            }
        })
    }

    fn put(
        &self,
        table: MaterializedViewStoreTable,
        key: &[u8],
        bytes: &[u8],
    ) -> Result<(), MaterializedViewStoreError> {
        let column_family = self.column_family(table)?;
        let mut batch = WriteBatch::default();
        batch.put_cf(&column_family, key, bytes);
        self.write(&batch)
            .map_err(|source| MaterializedViewStoreError::Operation {
                operation: "put",
                column_family: table.error_family(),
                source,
            })
    }

    /// Commits `batch` and stamps the next view-data revision into it.
    ///
    /// Every write of view rows, coverage, cursors, records, or markers goes
    /// through here, so no write path can leave the revision unchanged.
    fn write(&self, batch: &WriteBatch) -> Result<(), rust_rocksdb::Error> {
        self.commit(batch, ViewDataWrite::Revises)
    }

    fn commit(&self, batch: &WriteBatch, write: ViewDataWrite) -> Result<(), rust_rocksdb::Error> {
        let batch_bytes = u64::try_from(batch.size_in_bytes()).unwrap_or(u64::MAX);
        let mut write_options = WriteOptions::default();
        write_options.set_sync(self.sync_writes);
        let mut revision = self.view_data_revision.lock();
        let next_revision = revision.wrapping_add(1);
        // The metadata family exists for as long as the store is open: open
        // refuses a store without it.
        let stamped = (write == ViewDataWrite::Revises)
            .then(|| {
                self.db
                    .cf_handle(MaterializedViewStoreTable::ConsumerMetadata.column_family_name())
            })
            .flatten()
            .map(|metadata| {
                let mut stamped = WriteBatch::from_data(batch.data());
                stamped.put_cf(
                    &metadata,
                    VIEW_DATA_REVISION_KEY,
                    next_revision.to_be_bytes(),
                );
                stamped
            });
        self.db
            .write_opt(stamped.as_ref().unwrap_or(batch), &write_options)?;
        if stamped.is_some() {
            *revision = next_revision;
        }
        drop(revision);
        self.logical_write_bytes
            .fetch_add(batch_bytes, Ordering::Relaxed);
        if self.resource_gauge_throttle.should_sample() {
            self.record_rocksdb_properties();
        }
        Ok(())
    }

    fn record_rocksdb_properties(&self) {
        let mut column_family_names = MaterializedViewStoreTable::all()
            .into_iter()
            .map(MaterializedViewStoreTable::column_family_name)
            .collect::<Vec<_>>();
        for consumer in self.consumers {
            column_family_names.extend_from_slice(consumer.column_families);
        }
        let store_role = if self.is_secondary {
            StoreRole::MaterializedViewSecondary
        } else {
            StoreRole::MaterializedViewPrimary
        };
        let inputs = RocksDbResourceGaugeInputs {
            db: &self.db,
            store_role,
            column_family_names: &column_family_names,
            block_cache: &self.block_cache,
            write_buffer_manager: &self.write_buffer_manager,
            statistics: &self.statistics,
            io_mode: self.io_mode,
            resource_budget: self.rocksdb_resource_budget,
        };
        record_rocksdb_resource_gauges(&inputs);
        self.record_materialized_view_rocksdb_properties(store_role);
    }

    fn record_materialized_view_rocksdb_properties(&self, store_role: StoreRole) {
        for consumer in self.consumers {
            for property in MATERIALIZED_VIEW_ROCKSDB_PROPERTIES {
                let mut aggregate = 0_u64;
                let mut sampled = false;
                for column_family_name in consumer.column_families {
                    let Some(column_family) = self.db.cf_handle(column_family_name) else {
                        continue;
                    };
                    let Ok(Some(property_sample)) =
                        self.db.property_int_value_cf(&column_family, property)
                    else {
                        continue;
                    };
                    aggregate = aggregate.saturating_add(property_sample);
                    sampled = true;
                }
                if sampled {
                    metrics::gauge!(
                        "zinder_materialized_view_rocksdb_property",
                        "consumer" => consumer.name.as_str(),
                        "property" => property,
                        "store_role" => store_role.as_str()
                    )
                    .set(u64_to_f64(aggregate));
                }
            }
        }
    }
}

fn stage_consumer_cursor_and_measure(
    batch: &mut WriteBatch,
    cursor_column_family: &Arc<rust_rocksdb::BoundColumnFamily<'_>>,
    consumer: MaterializedViewConsumerName,
    cursor_bytes: &[u8],
    measurements: &mut [MaterializedViewWriteMeasurement],
) {
    let before = WriteBatchSize::capture(batch);
    batch.put_cf(
        cursor_column_family,
        consumer.as_str().as_bytes(),
        cursor_bytes,
    );
    if let Some(measurement) = measurements
        .iter_mut()
        .find(|measurement| measurement.consumer == consumer)
    {
        measurement.add_batch_delta(before, batch);
    }
}

fn record_materialized_view_write_measurements(measurements: &[MaterializedViewWriteMeasurement]) {
    for measurement in measurements {
        let consumer = measurement.consumer.as_str();
        metrics::counter!(
            "zinder_materialized_view_write_operations_total",
            "consumer" => consumer
        )
        .increment(measurement.operations);
        metrics::counter!(
            "zinder_materialized_view_write_bytes_total",
            "consumer" => consumer
        )
        .increment(measurement.logical_bytes);
    }
}

fn usize_to_u64_saturating(amount: usize) -> u64 {
    u64::try_from(amount).unwrap_or(u64::MAX)
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Prometheus gauges are f64 and approximate very large byte counters"
)]
fn u64_to_f64(sample: u64) -> f64 {
    sample as f64
}

fn dispatch_chain_event_to_block_consumer<C, S>(
    consumer: &mut C,
    inputs: ChainEventDispatchInputs<'_>,
    ctx: &mut MaterializedViewConsumerCtx<'_>,
    blocks: &HashMap<BlockHeight, Arc<BlockCommitContext>, S>,
) -> Result<(), MaterializedViewError>
where
    C: BlockKeyedConsumer + ?Sized,
    S: BuildHasher,
{
    match inputs.chain_event {
        ChainEvent::ChainCommitted { committed } => {
            let event = ChainCommittedEvent::new(
                inputs.event_sequence,
                inputs.chain_epoch,
                inputs.settled_tip_height,
                committed.block_range.start,
                committed.block_range.end,
            );
            apply_chain_committed_in_memory(consumer, &event, ctx, blocks)
                .map_err(MaterializedViewError::Consumer)
        }
        ChainEvent::ChainReorged {
            reverted,
            committed,
        } => {
            let event = ChainReorgedEvent::new(
                inputs.event_sequence,
                inputs.chain_epoch,
                inputs.settled_tip_height,
                RevertedRange::new(
                    reverted.chain_epoch,
                    reverted.block_range.start,
                    reverted.block_range.end,
                ),
                CommittedRange::new(
                    committed.chain_epoch,
                    committed.block_range.start,
                    committed.block_range.end,
                ),
            );
            apply_chain_reorged_in_memory(consumer, &event, ctx, blocks)
                .map_err(MaterializedViewError::Consumer)
        }
        _ => Err(MaterializedViewError::UnsupportedChainEvent),
    }
}

fn block_checkpoint<'event, S>(
    inputs: ChainEventDispatchInputs<'event>,
    blocks: &HashMap<BlockHeight, Arc<BlockCommitContext>, S>,
) -> MaterializedViewBlockCheckpoint<'event>
where
    S: BuildHasher,
{
    let projected_range = match inputs.chain_event {
        ChainEvent::ChainCommitted { committed } | ChainEvent::ChainReorged { committed, .. } => {
            Some(committed.block_range)
        }
        _ => None,
    };
    let projected_tip = projected_range.and_then(|range| {
        if range.start > range.end {
            return Some((
                inputs.chain_epoch.visible_tip_height,
                inputs.chain_epoch.visible_tip_hash,
            ));
        }
        if !range.into_iter().all(|height| blocks.contains_key(&height)) {
            return None;
        }
        blocks
            .get(&range.end)
            .map(|block| (block.height, block.block_hash))
    });
    MaterializedViewBlockCheckpoint {
        chain_epoch: inputs.chain_epoch,
        chain_event: inputs.chain_event,
        tip_height: projected_tip.map(|(height, _hash)| height),
        tip_hash: projected_tip.map(|(_height, hash)| hash),
    }
}

fn dispatch_chain_event_to_consumer<C>(
    consumer: &mut C,
    inputs: ChainEventDispatchInputs<'_>,
    ctx: &mut MaterializedViewConsumerCtx<'_>,
) -> Result<(), MaterializedViewError>
where
    C: MaterializedViewConsumer + ?Sized,
{
    match inputs.chain_event {
        ChainEvent::ChainCommitted { committed } => {
            let event = ChainCommittedEvent::new(
                inputs.event_sequence,
                inputs.chain_epoch,
                inputs.settled_tip_height,
                committed.block_range.start,
                committed.block_range.end,
            );
            consumer
                .apply_chain_committed(&event, ctx)
                .map_err(MaterializedViewError::Consumer)
        }
        ChainEvent::ChainReorged {
            reverted,
            committed,
        } => {
            let event = ChainReorgedEvent::new(
                inputs.event_sequence,
                inputs.chain_epoch,
                inputs.settled_tip_height,
                RevertedRange::new(
                    reverted.chain_epoch,
                    reverted.block_range.start,
                    reverted.block_range.end,
                ),
                CommittedRange::new(
                    committed.chain_epoch,
                    committed.block_range.start,
                    committed.block_range.end,
                ),
            );
            consumer
                .apply_chain_reorged(&event, ctx)
                .map_err(MaterializedViewError::Consumer)
        }
        _ => Err(MaterializedViewError::UnsupportedChainEvent),
    }
}

fn decode_consumer_manifest_entries(
    iterator: impl Iterator<Item = Result<(Box<[u8]>, Box<[u8]>), rust_rocksdb::Error>>,
) -> Result<BTreeMap<String, ConsumerManifestEntry>, MaterializedViewStoreError> {
    let mut manifest = BTreeMap::new();
    for entry in iterator {
        let (key, payload) = entry.map_err(|source| MaterializedViewStoreError::Operation {
            operation: "read_manifest",
            column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
            source,
        })?;
        let Some(name_bytes) = key.strip_prefix(CONSUMER_SCHEMA_KEY_PREFIX) else {
            break;
        };
        let name = String::from_utf8(name_bytes.to_vec()).map_err(|error| {
            MaterializedViewStoreError::ConsumerManifest {
                operation: "decode_manifest_name",
                reason: error.to_string(),
            }
        })?;
        let decoded = decode_manifest_entry(&payload).map_err(|reason| {
            MaterializedViewStoreError::ConsumerManifest {
                operation: "decode_manifest_entry",
                reason,
            }
        })?;
        manifest.insert(name, decoded);
    }
    Ok(manifest)
}

/// Metadata read from an existing store during one bounded read-only probe.
struct ProbedStoreMetadata {
    existing_column_families: Vec<String>,
    recorded_consumers: BTreeMap<String, ConsumerManifestEntry>,
}

/// One consumer's persisted schema manifest row: its declared version and the
/// column families it owned when the row was written.
#[derive(Clone, Debug, Eq, PartialEq)]
struct ConsumerManifestEntry {
    schema_version: u16,
    column_families: Vec<String>,
}

fn consumer_schema_manifest_key(name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(CONSUMER_SCHEMA_KEY_PREFIX.len() + name.len());
    key.extend_from_slice(CONSUMER_SCHEMA_KEY_PREFIX);
    key.extend_from_slice(name.as_bytes());
    key
}

fn event_coverage_key(consumer: MaterializedViewConsumerName) -> Vec<u8> {
    [b"\x00\x08event_coverage:".as_slice(), consumer.as_ref()].concat()
}

fn consumer_state_key(name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(MATERIALIZED_VIEW_STATE_KEY_PREFIX.len() + name.len());
    key.extend_from_slice(MATERIALIZED_VIEW_STATE_KEY_PREFIX);
    key.extend_from_slice(name.as_bytes());
    key
}

fn materialized_view_coverage_bounds_valid(
    coverage: MaterializedViewCoverage,
    tip_height: BlockHeight,
) -> bool {
    let ordered = coverage.complete_from_height <= coverage.complete_through_height;
    let within_tip = coverage.complete_through_height <= tip_height;
    ordered && within_tip
}

fn validate_materialized_view_coverage_bounds(
    consumer: MaterializedViewConsumerName,
    state: &MaterializedViewState,
) -> Result<(), MaterializedViewStoreError> {
    let Some(coverage) = state.coverage else {
        return Ok(());
    };
    if materialized_view_coverage_bounds_valid(coverage, state.tip_height) {
        return Ok(());
    }
    Err(
        MaterializedViewStoreError::InvalidMaterializedViewCoverage {
            consumer: consumer.as_str(),
            complete_from_height: coverage.complete_from_height.value(),
            complete_through_height: coverage.complete_through_height.value(),
            tip_height: state.tip_height.value(),
        },
    )
}

fn encode_materialized_view_state(
    state: MaterializedViewState,
) -> [u8; MATERIALIZED_VIEW_STATE_LEN] {
    let mut payload = [0_u8; MATERIALIZED_VIEW_STATE_LEN];
    let mut offset = 0;
    payload[offset] = MATERIALIZED_VIEW_STATE_VERSION;
    offset += 1;
    payload[offset..offset + 8].copy_from_slice(&state.chain_epoch_id.value().to_be_bytes());
    offset += 8;
    payload[offset..offset + 4].copy_from_slice(&state.tip_height.value().to_be_bytes());
    offset += 4;
    payload[offset..offset + 32].copy_from_slice(&state.tip_hash.as_bytes());
    offset += 32;
    payload[offset..offset + 8].copy_from_slice(&state.revision.to_be_bytes());
    offset += 8;
    if let Some(coverage) = state.coverage {
        payload[offset] = 1;
        offset += 1;
        payload[offset..offset + 4]
            .copy_from_slice(&coverage.complete_from_height.value().to_be_bytes());
        offset += 4;
        payload[offset..offset + 4]
            .copy_from_slice(&coverage.complete_through_height.value().to_be_bytes());
        offset += 4;
        payload[offset..offset + 32].copy_from_slice(&coverage.complete_through_hash.as_bytes());
    }
    payload
}

const TRANSITION_PHASE_ROLLBACK: u8 = 0;
const TRANSITION_PHASE_APPLY: u8 = 1;

fn encode_transition_progress(
    transition: &MaterializedViewTransitionProgress,
) -> Result<Vec<u8>, MaterializedViewStoreError> {
    let target = &transition.target;
    let cursor_len = u8::try_from(target.chain_cursor.len())
        .map_err(|_| transition_progress_decode_error("chain cursor is longer than 255 bytes"))?;
    let mut bytes = Vec::with_capacity(119_usize.saturating_add(target.chain_cursor.len()));
    bytes.push(CHAIN_EVENT_TRANSITION_VERSION);
    bytes.push(cursor_len);
    bytes.extend_from_slice(&target.chain_cursor);
    for block in [target.tip, target.settled_tip, transition.surviving_tip] {
        bytes.extend_from_slice(&block.height.value().to_be_bytes());
        bytes.extend_from_slice(&block.hash.as_bytes());
    }
    bytes.push(match transition.phase {
        MaterializedViewTransitionPhase::Rollback => TRANSITION_PHASE_ROLLBACK,
        MaterializedViewTransitionPhase::Apply => TRANSITION_PHASE_APPLY,
    });
    bytes.extend_from_slice(&transition.next_height.value().to_be_bytes());
    bytes.extend_from_slice(&transition.dirty_from_height.value().to_be_bytes());
    bytes.push(u8::from(transition.reverted));
    Ok(bytes)
}

fn decode_transition_progress(
    payload: &[u8],
) -> Result<MaterializedViewTransitionProgress, MaterializedViewStoreError> {
    let (&version, rest) = payload
        .split_first()
        .ok_or_else(|| transition_progress_decode_error("transition record is empty"))?;
    if version != CHAIN_EVENT_TRANSITION_VERSION {
        return Err(transition_progress_decode_error(
            "transition record version is unsupported",
        ));
    }
    let (&cursor_len, rest) = rest
        .split_first()
        .ok_or_else(|| transition_progress_decode_error("chain cursor length is missing"))?;
    let (chain_cursor, rest) = rest
        .split_at_checked(usize::from(cursor_len))
        .ok_or_else(|| transition_progress_decode_error("chain cursor is truncated"))?;
    let (tip, rest) = take_block_id(rest)?;
    let (settled_tip, rest) = take_block_id(rest)?;
    let (surviving_tip, rest) = take_block_id(rest)?;
    let (phase, rest) = match rest.split_first() {
        Some((&TRANSITION_PHASE_ROLLBACK, rest)) => {
            (MaterializedViewTransitionPhase::Rollback, rest)
        }
        Some((&TRANSITION_PHASE_APPLY, rest)) => (MaterializedViewTransitionPhase::Apply, rest),
        Some(_) => {
            return Err(transition_progress_decode_error(
                "transition record phase is unknown",
            ));
        }
        None => {
            return Err(transition_progress_decode_error(
                "transition record phase is missing",
            ));
        }
    };
    let (next_height, rest) = take_height(rest)?;
    let (dirty_from_height, rest) = take_height(rest)?;
    let reverted = match rest {
        [0] => false,
        [1] => true,
        [] => {
            return Err(transition_progress_decode_error(
                "transition record revert indicator is missing",
            ));
        }
        [_] => {
            return Err(transition_progress_decode_error(
                "transition record revert indicator is malformed",
            ));
        }
        [_, ..] => {
            return Err(transition_progress_decode_error(
                "transition record has trailing bytes",
            ));
        }
    };
    let progress = MaterializedViewTransitionProgress {
        target: MaterializedViewTransitionTarget {
            tip,
            settled_tip,
            chain_cursor: chain_cursor.to_vec(),
        },
        phase,
        surviving_tip,
        next_height,
        dirty_from_height,
        reverted,
    };
    validate_transition_progress(&progress)?;
    Ok(progress)
}

/// Checks the invariants every version 1 record holds as post-batch state.
///
/// The next height directly follows the surviving tip, the dirty watermark
/// lies at or below it, the surviving tip lies below the target tip, and the
/// target's settled tip lies at or below its tip. A record that breaks one
/// would let replay skip or repeat a height, so it never resumes.
fn validate_transition_progress(
    progress: &MaterializedViewTransitionProgress,
) -> Result<(), MaterializedViewStoreError> {
    let surviving = progress.surviving_tip.height;
    if progress.next_height.value() != surviving.value().saturating_add(1)
        || surviving.value() == u32::MAX
    {
        return Err(transition_progress_decode_error(
            "transition record next height does not follow its surviving tip",
        ));
    }
    if progress.dirty_from_height > surviving {
        return Err(transition_progress_decode_error(
            "transition record dirty height lies above its surviving tip",
        ));
    }
    if surviving >= progress.target.tip.height {
        return Err(transition_progress_decode_error(
            "transition record surviving tip does not lie below its target tip",
        ));
    }
    if progress.target.settled_tip.height > progress.target.tip.height {
        return Err(transition_progress_decode_error(
            "transition record settled tip lies above its target tip",
        ));
    }
    Ok(())
}

const fn encode_replay_stop(stop: MaterializedViewReplayStop) -> u8 {
    match stop {
        MaterializedViewReplayStop::TransitionReplaced => 1,
        MaterializedViewReplayStop::TransitionUnsupported => 2,
        MaterializedViewReplayStop::ViewWriteRefused => 3,
    }
}

const fn decode_replay_stop(payload: &[u8]) -> MaterializedViewReplayStop {
    match payload {
        [REPLAY_STOP_VERSION, 1] => MaterializedViewReplayStop::TransitionReplaced,
        [REPLAY_STOP_VERSION, 3] => MaterializedViewReplayStop::ViewWriteRefused,
        _ => MaterializedViewReplayStop::TransitionUnsupported,
    }
}

fn take_block_id(bytes: &[u8]) -> Result<(BlockId, &[u8]), MaterializedViewStoreError> {
    let (height, rest) = take_height(bytes)?;
    let (hash, rest) = rest
        .split_first_chunk::<32>()
        .ok_or_else(|| transition_progress_decode_error("transition record hash is truncated"))?;
    Ok((BlockId::new(height, BlockHash::from_bytes(*hash)), rest))
}

fn take_height(bytes: &[u8]) -> Result<(BlockHeight, &[u8]), MaterializedViewStoreError> {
    let (height, rest) = bytes
        .split_first_chunk::<4>()
        .ok_or_else(|| transition_progress_decode_error("transition record height is truncated"))?;
    Ok((BlockHeight::new(u32::from_be_bytes(*height)), rest))
}

fn transition_progress_decode_error(reason: &str) -> MaterializedViewStoreError {
    MaterializedViewStoreError::Decode {
        column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
        reason: reason.to_owned(),
    }
}

fn decode_materialized_view_state(
    consumer: MaterializedViewConsumerName,
    payload: &[u8],
) -> Result<MaterializedViewState, MaterializedViewStoreError> {
    let bytes: [u8; MATERIALIZED_VIEW_STATE_LEN] = payload.try_into().map_err(|_| {
        materialized_view_state_decode_error("materialized-view state length is invalid")
    })?;
    if bytes[0] != MATERIALIZED_VIEW_STATE_VERSION {
        return Err(materialized_view_state_decode_error(
            "materialized-view state version is unsupported",
        ));
    }
    let chain_epoch_id =
        ChainEpochId::new(u64::from_be_bytes(bytes[1..9].try_into().map_err(
            |_| materialized_view_state_decode_error("chain epoch is malformed"),
        )?));
    let tip_height =
        BlockHeight::new(u32::from_be_bytes(bytes[9..13].try_into().map_err(
            |_| materialized_view_state_decode_error("tip height is malformed"),
        )?));
    let tip_hash = BlockHash::from_bytes(
        bytes[13..45]
            .try_into()
            .map_err(|_| materialized_view_state_decode_error("tip hash is malformed"))?,
    );
    let revision = u64::from_be_bytes(bytes[45..53].try_into().map_err(|_| {
        materialized_view_state_decode_error("materialized-view revision is malformed")
    })?);
    let coverage = match bytes[53] {
        0 => None,
        1 => Some(MaterializedViewCoverage {
            complete_from_height: BlockHeight::new(u32::from_be_bytes(
                bytes[54..58].try_into().map_err(|_| {
                    materialized_view_state_decode_error("coverage start height is malformed")
                })?,
            )),
            complete_through_height: BlockHeight::new(u32::from_be_bytes(
                bytes[58..62].try_into().map_err(|_| {
                    materialized_view_state_decode_error("coverage end height is malformed")
                })?,
            )),
            complete_through_hash: BlockHash::from_bytes(bytes[62..94].try_into().map_err(
                |_| materialized_view_state_decode_error("coverage end hash is malformed"),
            )?),
        }),
        _ => {
            return Err(materialized_view_state_decode_error(
                "materialized-view coverage presence is invalid",
            ));
        }
    };
    let coverage = match coverage {
        Some(coverage) if !materialized_view_coverage_bounds_valid(coverage, tip_height) => {
            tracing::warn!(
                consumer = consumer.as_str(),
                complete_from_height = coverage.complete_from_height.value(),
                complete_through_height = coverage.complete_through_height.value(),
                tip_height = tip_height.value(),
                "dropping materialized-view coverage with invalid bounds; the consumer re-derives its coverage"
            );
            None
        }
        other => other,
    };
    Ok(MaterializedViewState {
        chain_epoch_id,
        tip_height,
        tip_hash,
        revision,
        coverage,
    })
}

fn materialized_view_state_decode_error(reason: &'static str) -> MaterializedViewStoreError {
    MaterializedViewStoreError::Decode {
        column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
        reason: reason.to_owned(),
    }
}

fn encode_manifest_entry(schema_version: u16, column_families: &[&str]) -> Result<Vec<u8>, String> {
    let count = u16::try_from(column_families.len()).map_err(|_| {
        format!(
            "consumer declares {} column families; the manifest holds at most {}",
            column_families.len(),
            u16::MAX
        )
    })?;
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&schema_version.to_be_bytes());
    bytes.extend_from_slice(&count.to_be_bytes());
    for name in column_families {
        let name_bytes = name.as_bytes();
        let name_len = u16::try_from(name_bytes.len()).map_err(|_| {
            format!(
                "consumer column family name is {} bytes; the manifest holds at most {}",
                name_bytes.len(),
                u16::MAX
            )
        })?;
        bytes.extend_from_slice(&name_len.to_be_bytes());
        bytes.extend_from_slice(name_bytes);
    }
    Ok(bytes)
}

fn decode_manifest_entry(bytes: &[u8]) -> Result<ConsumerManifestEntry, String> {
    let schema_version = read_manifest_u16(bytes, 0)?;
    let count = read_manifest_u16(bytes, 2)?;
    let mut offset = 4usize;
    let mut column_families = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        let name_len = usize::from(read_manifest_u16(bytes, offset)?);
        offset += 2;
        let end = offset
            .checked_add(name_len)
            .ok_or_else(|| "consumer manifest entry length overflow".to_owned())?;
        let name_bytes = bytes
            .get(offset..end)
            .ok_or_else(|| "consumer manifest entry truncated".to_owned())?;
        column_families
            .push(String::from_utf8(name_bytes.to_vec()).map_err(|error| error.to_string())?);
        offset = end;
    }
    if offset != bytes.len() {
        return Err("consumer manifest entry has trailing bytes".to_owned());
    }
    Ok(ConsumerManifestEntry {
        schema_version,
        column_families,
    })
}

fn read_manifest_u16(bytes: &[u8], offset: usize) -> Result<u16, String> {
    let end = offset
        .checked_add(2)
        .ok_or_else(|| "consumer manifest offset overflow".to_owned())?;
    let slice = bytes
        .get(offset..end)
        .ok_or_else(|| "consumer manifest entry truncated".to_owned())?;
    let array: [u8; 2] = slice
        .try_into()
        .map_err(|_| "consumer manifest u16 slice".to_owned())?;
    Ok(u16::from_be_bytes(array))
}

// Read-only probes reopen, while secondary readers catch up before revalidating.
fn retry_missing_sst<T>(
    mut run: impl FnMut(u32) -> Result<T, MaterializedViewStoreError>,
) -> Result<T, MaterializedViewStoreError> {
    let mut attempt = 1;
    loop {
        let outcome = run(attempt);
        if attempt >= MISSING_SST_ATTEMPTS || !outcome.as_ref().is_err_and(is_transient_missing_sst)
        {
            return outcome;
        }
        std::thread::yield_now();
        attempt += 1;
    }
}

fn is_transient_missing_sst(error: &MaterializedViewStoreError) -> bool {
    std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<rust_rocksdb::Error>())
        .is_some_and(zinder_store::is_missing_table_file_error)
}

#[cfg(test)]
mod tests {
    use std::{sync::mpsc, thread, time::Duration};

    use eyre::Result;
    use tempfile::tempdir;

    use super::*;
    use crate::{PAID_FEE_DISTRIBUTION_SCHEMA, REORG_INCIDENTS_CONSUMER_NAME};

    const TEST_CONSUMER: MaterializedViewConsumerName =
        MaterializedViewConsumerName::from_static("test_consumer");
    const TEST_CONSUMER_CF: &str = "test_cf";
    const TEST_CONSUMER_SCHEMA: MaterializedViewConsumerSchema =
        MaterializedViewConsumerSchema::new(
            MaterializedViewConsumerName::from_static("test_cf_consumer"),
            1,
            &[TEST_CONSUMER_CF],
        );

    fn sample_transition(
        phase: MaterializedViewTransitionPhase,
    ) -> MaterializedViewTransitionProgress {
        MaterializedViewTransitionProgress {
            target: MaterializedViewTransitionTarget {
                tip: BlockId::new(BlockHeight::new(5), BlockHash::from_bytes([5; 32])),
                settled_tip: BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                chain_cursor: vec![7; 9],
            },
            phase,
            surviving_tip: BlockId::new(BlockHeight::new(3), BlockHash::from_bytes([3; 32])),
            next_height: BlockHeight::new(4),
            dirty_from_height: BlockHeight::new(2),
            reverted: true,
        }
    }

    #[test]
    fn a_transition_record_that_breaks_an_invariant_does_not_decode() -> Result<()> {
        let skipped_successor = MaterializedViewTransitionProgress {
            next_height: BlockHeight::new(5),
            ..sample_transition(MaterializedViewTransitionPhase::Apply)
        };
        let dirty_above_survivor = MaterializedViewTransitionProgress {
            dirty_from_height: BlockHeight::new(4),
            ..sample_transition(MaterializedViewTransitionPhase::Apply)
        };
        let survivor_at_target = MaterializedViewTransitionProgress {
            surviving_tip: BlockId::new(BlockHeight::new(5), BlockHash::from_bytes([5; 32])),
            next_height: BlockHeight::new(6),
            ..sample_transition(MaterializedViewTransitionPhase::Apply)
        };
        for broken in [skipped_successor, dirty_above_survivor, survivor_at_target] {
            let encoded = encode_transition_progress(&broken)?;
            assert!(
                decode_transition_progress(&encoded).is_err(),
                "{broken:?} must not decode"
            );
        }
        Ok(())
    }

    #[test]
    fn a_transition_record_round_trips_in_each_phase() -> Result<()> {
        for phase in [
            MaterializedViewTransitionPhase::Rollback,
            MaterializedViewTransitionPhase::Apply,
        ] {
            let transition = sample_transition(phase);
            let encoded = encode_transition_progress(&transition)?;
            assert_eq!(decode_transition_progress(&encoded)?, transition);
            assert!(
                decode_transition_progress(&encoded[..encoded.len() - 1]).is_err(),
                "a truncated record must not decode"
            );
            let mut trailing = encoded;
            trailing.push(0);
            assert!(
                decode_transition_progress(&trailing).is_err(),
                "a record with trailing bytes must not decode"
            );
        }
        Ok(())
    }

    #[test]
    fn a_primary_that_probed_an_empty_path_validates_a_store_created_before_it_took_the_lock()
    -> Result<()> {
        let tempdir = tempdir()?;
        let store = MaterializedViewStore::open(
            tempdir.path(),
            MaterializedViewStoreOptions {
                consumers: &[TEST_CONSUMER_SCHEMA],
                ..MaterializedViewStoreOptions::default()
            },
        )?;
        store.put_consumer(TEST_CONSUMER_CF, b"row", b"value")?;
        let mut batch = WriteBatch::default();
        batch.put(zinder_store::MIGRATION_JOURNAL_KEY, b"");
        store.write_batch(&batch)?;
        let outcome = store.admit_locked_primary(true, ManifestAdmission::DeclaredConsumers);
        assert!(matches!(
            outcome,
            Err(MaterializedViewStoreError::Header(
                zinder_store::StoreAdmissionError::MigrationInProgress
            ))
        ));
        assert_eq!(
            store.get_consumer(TEST_CONSUMER_CF, b"row")?,
            Some(b"value".to_vec())
        );
        Ok(())
    }

    #[test]
    fn a_stale_fresh_probe_neither_adds_families_to_nor_relabels_a_store_created_meanwhile()
    -> Result<()> {
        let tempdir = tempdir()?;
        {
            let other_writer = MaterializedViewStore::open(
                tempdir.path(),
                MaterializedViewStoreOptions {
                    consumers: &[TEST_CONSUMER_SCHEMA],
                    ..MaterializedViewStoreOptions::default()
                },
            )?;
            other_writer.put_consumer(TEST_CONSUMER_CF, b"row", b"value")?;
        }
        let families_before = existing_column_family_names(tempdir.path())?;

        // This writer probed the path while it was empty, then the other
        // writer created its store and released the lock.
        let outcome = MaterializedViewStore::open_primary_after_probe(
            tempdir.path(),
            MaterializedViewStoreOptions {
                consumers: MaterializedViewStore::bundled_consumers(),
                ..MaterializedViewStoreOptions::default()
            },
            ManifestAdmission::ExactBundled,
            None,
        );

        assert!(
            outcome.is_err(),
            "a stale fresh probe must not admit the store"
        );
        assert_eq!(
            existing_column_family_names(tempdir.path())?,
            families_before
        );
        let reopened = MaterializedViewStore::open(
            tempdir.path(),
            MaterializedViewStoreOptions {
                consumers: &[TEST_CONSUMER_SCHEMA],
                ..MaterializedViewStoreOptions::default()
            },
        )?;
        assert_eq!(
            reopened.get_consumer(TEST_CONSUMER_CF, b"row")?,
            Some(b"value".to_vec()),
            "the other writer's store keeps its admission"
        );
        Ok(())
    }

    #[test]
    fn a_store_whose_column_families_cannot_be_listed_is_not_opened_as_fresh() -> Result<()> {
        let tempdir = tempdir()?;
        std::fs::write(tempdir.path().join("CURRENT"), b"MANIFEST-missing\n")?;

        assert!(matches!(
            existing_column_family_names(tempdir.path()),
            Err(MaterializedViewStoreError::Open { .. })
        ));
        assert!(matches!(
            MaterializedViewStore::open(tempdir.path(), MaterializedViewStoreOptions::default()),
            Err(MaterializedViewStoreError::Open { .. })
        ));
        assert_eq!(std::fs::read_dir(tempdir.path())?.count(), 1);
        Ok(())
    }

    #[test]
    fn every_commit_but_a_status_refresh_moves_the_view_data_revision() -> Result<()> {
        let directory = tempdir()?;
        let primary_path = directory.path().join("primary");
        let options = || MaterializedViewStoreOptions {
            consumers: MaterializedViewStore::bundled_consumers(),
            ..MaterializedViewStoreOptions::default()
        };
        let primary = MaterializedViewStore::open(&primary_path, options())?;
        let secondary = MaterializedViewStore::open_secondary(
            &primary_path,
            directory.path().join("secondary"),
            options(),
        )?;
        let watch_after = |write: &dyn Fn() -> Result<()>| -> Result<bool> {
            let before = secondary.replay_stop_watch();
            write()?;
            secondary.try_catch_up()?;
            Ok(secondary.replay_stop_watch() != before)
        };

        assert!(
            !watch_after(&|| Ok(primary.put_materialized_view_status(b"status")?))?,
            "a status refresh is not a view write"
        );
        // A backfill batch moves no cursor, transition record, or marker.
        let mut backfill = WriteBatch::default();
        let rows =
            primary.consumer_column_family(crate::CONVENTIONAL_FEE_DISTRIBUTION_COLUMN_FAMILY)?;
        backfill.put_cf(&rows, b"bucket", b"count");
        assert!(watch_after(&|| Ok(primary.write_consumer_batch(
            crate::CONVENTIONAL_FEE_DISTRIBUTION_CONSUMER_NAME,
            &backfill,
        )?))?);
        for (path, write) in [
            (
                "put_chain_event_cursor",
                &(|| Ok(primary.put_chain_event_cursor(crate::BLOCK_SUMMARY_CONSUMER_NAME, &[1])?))
                    as &dyn Fn() -> Result<()>,
            ),
            ("put_consumer", &|| {
                Ok(primary.put_consumer(crate::BLOCK_SUMMARY_COLUMN_FAMILY, b"row", b"v")?)
            }),
            ("record_replay_stop", &|| {
                Ok(primary.record_replay_stop(MaterializedViewReplayStop::TransitionReplaced)?)
            }),
        ] {
            assert!(
                watch_after(write)?,
                "{path} must move the view-data revision"
            );
        }
        Ok(())
    }

    #[test]
    fn the_store_commits_view_data_only_through_the_revision_stamping_write() {
        // Every write path calls `commit`, which stamps the revision unless
        // the batch is a status refresh. A second direct write would let a
        // path commit without it.
        let source = include_str!("store.rs");
        let commits = source.matches(concat!(".write", "_opt(")).count();
        assert_eq!(commits, 1, "only `commit` may write to the database");
        for direct in [
            concat!(".put", "_cf_opt("),
            concat!(".delete", "_cf_opt("),
            concat!(".merge", "_cf("),
            concat!("db.put", "("),
            concat!("db.delete", "("),
            concat!(".ingest", "_external_file"),
        ] {
            assert!(
                !source.contains(direct),
                "{direct} would bypass the revision"
            );
        }
        assert_eq!(
            source
                .matches(concat!("ViewDataWrite::", "LeavesRevision"))
                .count(),
            1,
            "only the status refresh leaves the revision as it is"
        );
    }

    #[test]
    fn a_secondary_catch_up_that_brings_in_the_stop_marker_invalidates_an_earlier_watch()
    -> Result<()> {
        let directory = tempdir()?;
        let primary_path = directory.path().join("primary");
        let primary =
            MaterializedViewStore::open(&primary_path, MaterializedViewStoreOptions::default())?;
        let secondary = MaterializedViewStore::open_secondary(
            &primary_path,
            directory.path().join("secondary"),
            MaterializedViewStoreOptions::default(),
        )?;

        let quiet = secondary.replay_stop_watch();
        secondary.try_catch_up()?;
        assert!(
            secondary.replay_stop_unchanged_since(quiet),
            "a catch-up with no marker change keeps the watch valid"
        );

        let admitted = secondary.replay_stop_watch();
        assert!(!admitted.stopped());
        primary.record_replay_stop(MaterializedViewReplayStop::TransitionReplaced)?;
        secondary.try_catch_up()?;
        assert!(
            !secondary.replay_stop_unchanged_since(admitted),
            "rows read after this catch-up may belong to a stopped view"
        );
        assert!(secondary.replay_stop_watch().stopped());
        Ok(())
    }

    #[test]
    fn a_stalled_catch_up_leaves_readers_unblocked_and_the_views_unsettled() -> Result<()> {
        let directory = tempdir()?;
        let primary_path = directory.path().join("primary");
        let primary =
            MaterializedViewStore::open(&primary_path, MaterializedViewStoreOptions::default())?;
        let secondary = MaterializedViewStore::open_secondary(
            &primary_path,
            directory.path().join("secondary"),
            MaterializedViewStoreOptions::default(),
        )?;
        drop(primary);
        // Reading a FIFO blocks until a writer opens it, as a stalled
        // file read does.
        let current = primary_path.join("CURRENT");
        std::fs::remove_file(&current)?;
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&current)
                .status()?
                .success()
        );
        let stalled = secondary.clone();
        let catch_up = std::thread::spawn(move || drop(stalled.try_catch_up()));
        let deadline = Instant::now() + Duration::from_secs(5);
        while !secondary.replay_stop_watch().stopped() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }

        let started = Instant::now();
        let watch = secondary.replay_stop_watch();
        drop(secondary.read_snapshot().replay_stop());
        assert!(
            watch.stopped(),
            "views a stalled catch-up holds are withdrawn"
        );
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "readers must not wait for the stalled catch-up"
        );
        // Release the stalled read so the catch-up thread ends.
        drop(std::fs::OpenOptions::new().write(true).open(&current)?);
        assert!(catch_up.join().is_ok(), "the catch-up thread panicked");
        Ok(())
    }

    #[test]
    fn a_failed_secondary_catch_up_withdraws_the_views_until_one_succeeds() -> Result<()> {
        let directory = tempdir()?;
        let primary_path = directory.path().join("primary");
        let primary =
            MaterializedViewStore::open(&primary_path, MaterializedViewStoreOptions::default())?;
        let secondary = MaterializedViewStore::open_secondary(
            &primary_path,
            directory.path().join("secondary"),
            MaterializedViewStoreOptions::default(),
        )?;
        let admitted = secondary.replay_stop_watch();
        assert!(!admitted.stopped());

        let mut batch = WriteBatch::default();
        batch.put(zinder_store::MIGRATION_JOURNAL_KEY, b"");
        primary.write_batch(&batch)?;
        assert!(secondary.try_catch_up().is_err());
        assert!(
            secondary.replay_stop_watch().stopped(),
            "views the secondary could not validate are not current"
        );
        assert!(!secondary.replay_stop_unchanged_since(admitted));

        let mut batch = WriteBatch::default();
        batch.delete(zinder_store::MIGRATION_JOURNAL_KEY);
        primary.write_batch(&batch)?;
        secondary.try_catch_up()?;
        let recovered = secondary.replay_stop_watch();
        assert!(
            !recovered.stopped(),
            "a successful catch-up restores the views"
        );
        assert_ne!(
            recovered, admitted,
            "a watch from before the fault stays invalid"
        );
        Ok(())
    }

    #[test]
    fn a_replay_stop_marker_reads_back_and_no_page_write_clears_it() -> Result<()> {
        let directory = tempdir()?;
        let store =
            MaterializedViewStore::open(directory.path(), MaterializedViewStoreOptions::default())?;
        assert_eq!(store.replay_stop()?, None);
        for stop in [
            MaterializedViewReplayStop::TransitionReplaced,
            MaterializedViewReplayStop::TransitionUnsupported,
            MaterializedViewReplayStop::ViewWriteRefused,
        ] {
            store.record_replay_stop(stop)?;
            assert_eq!(store.replay_stop()?, Some(stop));
        }
        store.put(
            MaterializedViewStoreTable::ConsumerMetadata,
            REPLAY_STOP_KEY,
            &[REPLAY_STOP_VERSION + 1, 1],
        )?;
        assert_eq!(
            store.replay_stop()?,
            Some(MaterializedViewReplayStop::TransitionUnsupported),
            "a marker from a later release must still withdraw the views"
        );

        let mut batch = WriteBatch::default();
        store.stage_transition_record(
            &mut batch,
            ChainEventBatchProgress::Page(ChainEventWriteProgress::Complete),
        )?;
        store.write_batch(&batch)?;
        assert_eq!(
            store.replay_stop()?,
            Some(MaterializedViewReplayStop::TransitionUnsupported),
            "a stop stays until the views are rebuilt"
        );
        Ok(())
    }

    #[test]
    fn a_partial_page_records_its_transition_and_the_completing_page_clears_it() -> Result<()> {
        let directory = tempdir()?;
        let store =
            MaterializedViewStore::open(directory.path(), MaterializedViewStoreOptions::default())?;
        let transition = sample_transition(MaterializedViewTransitionPhase::Apply);
        let epoch = ChainEpoch {
            id: ChainEpochId::new(1),
            network: zinder_core::Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(5),
            visible_tip_hash: BlockHash::from_bytes([5; 32]),
            settled_tip_height: BlockHeight::new(1),
            settled_tip_hash: BlockHash::from_bytes([1; 32]),
            artifact_schema_version: zinder_core::ArtifactSchemaVersion::new(1),
            tip_metadata: zinder_core::ChainTipMetadata::empty(),
            created_at: zinder_core::UnixTimestampMillis::new(1_774_668_200_000),
        };
        let event = ChainEvent::ChainCommitted {
            committed: zinder_store::ChainEpochCommitted {
                chain_epoch: epoch,
                block_range: zinder_core::BlockHeightRange::inclusive(
                    BlockHeight::new(3),
                    BlockHeight::new(3),
                ),
            },
        };
        let inputs = ChainEventDispatchInputs {
            chain_epoch: epoch,
            chain_event: &event,
            chain_cursor: &transition.target.chain_cursor,
            event_sequence: 1,
            settled_tip_height: BlockHeight::new(1),
        };
        let blocks = HashMap::<BlockHeight, Arc<BlockCommitContext>>::new();
        let mut no_block_consumers: [&mut dyn BlockKeyedConsumer; 0] = [];
        let mut no_event_consumers: [&mut dyn MaterializedViewConsumer; 0] = [];
        store.write_chain_event_page(
            ChainEventDispatchConsumers {
                block_consumers: &mut no_block_consumers,
                event_consumers: &mut no_event_consumers,
            },
            inputs,
            &blocks,
            ChainEventWriteProgress::Partial(&transition),
        )?;
        assert_eq!(store.chain_event_transition()?.as_ref(), Some(&transition));

        store.write_chain_event_page(
            ChainEventDispatchConsumers {
                block_consumers: &mut no_block_consumers,
                event_consumers: &mut no_event_consumers,
            },
            inputs,
            &blocks,
            ChainEventWriteProgress::Complete,
        )?;
        assert_eq!(store.chain_event_transition()?, None);
        Ok(())
    }

    #[test]
    fn reorg_incidents_cursor_is_event_only() {
        assert!(
            !MaterializedViewStore::bundled_chain_event_consumer_names()
                .contains(&REORG_INCIDENTS_CONSUMER_NAME)
        );
        assert!(
            MaterializedViewStore::bundled_event_only_chain_event_consumer_names()
                .contains(&REORG_INCIDENTS_CONSUMER_NAME)
        );
    }

    #[test]
    fn paid_fee_schema_and_cursor_participate_in_bundled_dispatch() {
        assert!(MaterializedViewStore::bundled_consumers().contains(&PAID_FEE_DISTRIBUTION_SCHEMA));
        assert!(
            MaterializedViewStore::bundled_chain_event_consumer_names()
                .contains(&PAID_FEE_DISTRIBUTION_SCHEMA.name)
        );
    }

    #[test]
    fn data_families_keep_the_blocks_of_dropped_table_files() {
        let options = column_family_options(
            &Cache::new_lru_cache(1024 * 1024),
            RocksDbResourceBudget::for_local_tests(),
        );
        assert_eq!(options.get_uncache_aggressiveness(), 0);
    }

    #[test]
    fn opening_a_fresh_store_writes_the_store_format_version() -> Result<()> {
        let tempdir = tempdir()?;
        let store =
            MaterializedViewStore::open(tempdir.path(), MaterializedViewStoreOptions::default())?;
        assert_eq!(
            store.store_format_version()?,
            MATERIALIZED_VIEW_STORE_FORMAT_VERSION
        );
        Ok(())
    }

    #[test]
    fn cursor_round_trip_persists_and_retrieves_bytes() -> Result<()> {
        let tempdir = tempdir()?;
        let store =
            MaterializedViewStore::open(tempdir.path(), MaterializedViewStoreOptions::default())?;
        assert!(store.get_chain_event_cursor(TEST_CONSUMER)?.is_none());
        store.put_chain_event_cursor(TEST_CONSUMER, &[1, 2, 3])?;
        assert_eq!(
            store.get_chain_event_cursor(TEST_CONSUMER)?,
            Some(vec![1, 2, 3])
        );
        store.put_chain_event_cursor(TEST_CONSUMER, &[4, 5])?;
        assert_eq!(
            store.get_chain_event_cursor(TEST_CONSUMER)?,
            Some(vec![4, 5])
        );
        Ok(())
    }

    #[test]
    fn materialized_view_write_measurement_attributes_rows_and_cursor_to_stable_identity()
    -> Result<()> {
        let tempdir = tempdir()?;
        let store = MaterializedViewStore::open(
            tempdir.path(),
            MaterializedViewStoreOptions {
                consumers: &[TEST_CONSUMER_SCHEMA],
                ..MaterializedViewStoreOptions::default()
            },
        )?;
        let consumer_name = TEST_CONSUMER_SCHEMA.name;
        let consumer_column_family = store.consumer_column_family(TEST_CONSUMER_CF)?;
        let mut batch = WriteBatch::default();
        let before = WriteBatchSize::capture(&batch);
        batch.put_cf(&consumer_column_family, b"row-key", b"row-payload");
        let mut measurements = vec![MaterializedViewWriteMeasurement::from_batch_delta(
            consumer_name,
            before,
            &batch,
            Duration::ZERO,
        )];
        let cursor_column_family =
            store.column_family(MaterializedViewStoreTable::ChainEventCursor)?;
        stage_consumer_cursor_and_measure(
            &mut batch,
            &cursor_column_family,
            consumer_name,
            b"cursor",
            &mut measurements,
        );

        assert_eq!(measurements[0].consumer, consumer_name);
        assert_eq!(measurements[0].operations, 2);
        assert!(measurements[0].logical_bytes > 0);
        Ok(())
    }

    #[test]
    fn materialized_view_owned_batch_rejects_an_unselected_identity_before_write() -> Result<()> {
        let tempdir = tempdir()?;
        let store =
            MaterializedViewStore::open(tempdir.path(), MaterializedViewStoreOptions::default())?;
        let metadata = store.column_family(MaterializedViewStoreTable::ConsumerMetadata)?;
        let mut batch = WriteBatch::default();
        batch.put_cf(&metadata, b"must-not-commit", b"row");

        let outcome = store.write_consumer_batch(TEST_CONSUMER, &batch);

        assert!(matches!(
            outcome,
            Err(MaterializedViewStoreError::ConsumerNotSelected { consumer: consumer_name })
                if consumer_name == TEST_CONSUMER.as_str()
        ));
        assert_eq!(
            store.get(
                MaterializedViewStoreTable::ConsumerMetadata,
                b"must-not-commit"
            )?,
            None
        );
        Ok(())
    }

    #[test]
    fn checkpoint_preserves_cursor_rows() -> Result<()> {
        let tempdir = tempdir()?;
        let source_path = tempdir.path().join("materialized-view-source");
        let checkpoint_path = tempdir.path().join("materialized-view-checkpoint");
        {
            let store =
                MaterializedViewStore::open(&source_path, MaterializedViewStoreOptions::default())?;
            store.put_chain_event_cursor(TEST_CONSUMER, &[4, 5, 6])?;
            store.create_checkpoint(&checkpoint_path)?;
        }

        let checkpoint =
            MaterializedViewStore::open(&checkpoint_path, MaterializedViewStoreOptions::default())?;
        assert_eq!(
            checkpoint.get_chain_event_cursor(TEST_CONSUMER)?,
            Some(vec![4, 5, 6])
        );
        Ok(())
    }

    #[test]
    fn last_consumer_key_returns_none_for_empty_column_family() -> Result<()> {
        let tempdir = tempdir()?;
        let options = MaterializedViewStoreOptions {
            consumers: &[TEST_CONSUMER_SCHEMA],
            ..MaterializedViewStoreOptions::default()
        };
        let store = MaterializedViewStore::open(tempdir.path(), options)?;
        assert_eq!(store.last_consumer_key("test_cf")?, None);
        Ok(())
    }

    #[test]
    fn last_consumer_key_returns_lexicographically_last_key() -> Result<()> {
        let tempdir = tempdir()?;
        let options = MaterializedViewStoreOptions {
            consumers: &[TEST_CONSUMER_SCHEMA],
            ..MaterializedViewStoreOptions::default()
        };
        let store = MaterializedViewStore::open(tempdir.path(), options)?;
        let handle = store.consumer_column_family("test_cf")?;
        let mut batch = WriteBatch::default();
        batch.put_cf(&handle, 1_u32.to_be_bytes(), b"a");
        batch.put_cf(&handle, 42_u32.to_be_bytes(), b"b");
        batch.put_cf(&handle, 7_u32.to_be_bytes(), b"c");
        drop(handle);
        store.write_batch(&batch)?;
        assert_eq!(
            store.last_consumer_key("test_cf")?,
            Some(42_u32.to_be_bytes().to_vec())
        );
        Ok(())
    }

    fn assert_snapshot_point_reads(
        snapshot: &MaterializedViewStoreReadSnapshot<'_>,
        initial_state: MaterializedViewState,
        height_10_key: [u8; 4],
        height_20_key: [u8; 4],
        height_30_key: [u8; 4],
    ) -> Result<()> {
        assert_eq!(snapshot.consumer_state(TEST_CONSUMER)?, Some(initial_state));
        assert_eq!(
            snapshot.get_consumer(TEST_CONSUMER_CF, &height_20_key)?,
            Some(b"match-before".to_vec())
        );
        assert_eq!(
            snapshot.multi_get_consumer(
                TEST_CONSUMER_CF,
                &[height_10_key, height_20_key, height_30_key],
            )?,
            vec![Some(b"skip".to_vec()), Some(b"match-before".to_vec()), None,]
        );
        Ok(())
    }

    fn assert_snapshot_scan_reads(
        snapshot: &MaterializedViewStoreReadSnapshot<'_>,
        height_10_key: [u8; 4],
        height_20_key: [u8; 4],
    ) -> Result<()> {
        assert_eq!(
            snapshot.range_iterate_consumer(
                TEST_CONSUMER_CF,
                &height_20_key,
                &height_10_key,
                usize::MAX,
            )?,
            vec![
                (height_20_key.to_vec(), b"match-before".to_vec()),
                (height_10_key.to_vec(), b"skip".to_vec()),
            ]
        );
        assert_eq!(
            snapshot.first_consumer_key(TEST_CONSUMER_CF)?,
            Some(height_20_key.to_vec())
        );
        assert_eq!(
            snapshot.last_consumer_key(TEST_CONSUMER_CF)?,
            Some(height_10_key.to_vec())
        );
        assert_eq!(
            snapshot.last_consumer_entry(TEST_CONSUMER_CF)?,
            Some((height_10_key.to_vec(), b"skip".to_vec()))
        );
        assert_eq!(
            snapshot.first_materialized_height_descending(TEST_CONSUMER_CF)?,
            Some(BlockHeight::new(10))
        );
        assert_eq!(
            snapshot.last_materialized_height_descending(TEST_CONSUMER_CF)?,
            Some(BlockHeight::new(20))
        );
        assert_eq!(snapshot.consumer_row_count(TEST_CONSUMER_CF)?, 2);
        assert_eq!(
            snapshot.count_consumer_rows_matching(TEST_CONSUMER_CF, |_key, payload| {
                Ok(payload.starts_with(b"match"))
            })?,
            1
        );
        Ok(())
    }

    #[test]
    fn read_snapshot_keeps_all_consumer_reads_on_one_sequence() -> Result<()> {
        let tempdir = tempdir()?;
        let store = MaterializedViewStore::open(
            tempdir.path(),
            MaterializedViewStoreOptions {
                consumers: &[TEST_CONSUMER_SCHEMA],
                ..MaterializedViewStoreOptions::default()
            },
        )?;
        let height_5_key = zinder_core::wire::encode_height_key_descending(BlockHeight::new(5));
        let height_10_key = zinder_core::wire::encode_height_key_descending(BlockHeight::new(10));
        let height_20_key = zinder_core::wire::encode_height_key_descending(BlockHeight::new(20));
        let height_30_key = zinder_core::wire::encode_height_key_descending(BlockHeight::new(30));
        store.put_consumer(TEST_CONSUMER_CF, &height_10_key, b"skip")?;
        store.put_consumer(TEST_CONSUMER_CF, &height_20_key, b"match-before")?;
        store.put_materialized_view_status(b"status-before")?;
        let initial_state = MaterializedViewState {
            chain_epoch_id: ChainEpochId::new(1),
            tip_height: BlockHeight::new(20),
            tip_hash: BlockHash::from_bytes([0x20; 32]),
            revision: 1,
            coverage: None,
        };
        store.put_consumer_state(TEST_CONSUMER, initial_state)?;

        let snapshot = store.read_snapshot();

        let advanced_state = MaterializedViewState {
            chain_epoch_id: ChainEpochId::new(1),
            tip_height: BlockHeight::new(30),
            tip_hash: BlockHash::from_bytes([0x30; 32]),
            revision: 2,
            coverage: None,
        };
        store.put_consumer(TEST_CONSUMER_CF, &height_5_key, b"match-after")?;
        store.put_consumer(TEST_CONSUMER_CF, &height_20_key, b"match-after")?;
        store.put_consumer(TEST_CONSUMER_CF, &height_30_key, b"match-after")?;
        store.put_consumer_state(TEST_CONSUMER, advanced_state)?;
        store.put_materialized_view_status(b"status-after")?;

        assert_eq!(
            store.get_consumer(TEST_CONSUMER_CF, &height_20_key)?,
            Some(b"match-after".to_vec())
        );
        assert_eq!(store.consumer_row_count(TEST_CONSUMER_CF)?, 4);
        assert_eq!(store.consumer_state(TEST_CONSUMER)?, Some(advanced_state));
        assert_eq!(
            store.get_materialized_view_status()?,
            Some(b"status-after".to_vec())
        );
        assert_eq!(
            snapshot.get_materialized_view_status()?,
            Some(b"status-before".to_vec())
        );

        assert_snapshot_point_reads(
            &snapshot,
            initial_state,
            height_10_key,
            height_20_key,
            height_30_key,
        )?;
        assert_snapshot_scan_reads(&snapshot, height_10_key, height_20_key)?;
        drop(snapshot);
        Ok(())
    }

    #[test]
    fn secondary_read_snapshot_blocks_catch_up_until_reads_finish() -> Result<()> {
        let primary_directory = tempdir()?;
        let secondary_directory = tempdir()?;
        let options = MaterializedViewStoreOptions {
            consumers: &[TEST_CONSUMER_SCHEMA],
            ..MaterializedViewStoreOptions::default()
        };
        let primary = MaterializedViewStore::open(primary_directory.path(), options)?;
        primary.put_consumer(TEST_CONSUMER_CF, b"before", b"visible")?;
        let secondary = MaterializedViewStore::open_secondary(
            primary_directory.path(),
            secondary_directory.path(),
            options,
        )?;
        let snapshot = secondary.read_snapshot();
        primary.put_consumer(TEST_CONSUMER_CF, b"after", b"new")?;

        let (started_sender, started_receiver) = mpsc::channel();
        let (finished_sender, finished_receiver) = mpsc::channel();
        let catch_up_store = secondary.clone();
        let catch_up = thread::spawn(move || {
            let _ = started_sender.send(());
            let outcome = catch_up_store.try_catch_up().is_ok();
            let _ = finished_sender.send(outcome);
        });
        started_receiver.recv_timeout(Duration::from_secs(1))?;
        assert!(finished_receiver.try_recv().is_err());
        assert_eq!(snapshot.get_consumer(TEST_CONSUMER_CF, b"after")?, None);

        drop(snapshot);
        assert!(finished_receiver.recv_timeout(Duration::from_secs(2))?);
        assert!(catch_up.join().is_ok());
        assert_eq!(
            secondary.get_consumer(TEST_CONSUMER_CF, b"after")?,
            Some(b"new".to_vec())
        );
        Ok(())
    }

    #[test]
    fn visit_consumer_rows_streams_rows_and_fails_closed() -> Result<()> {
        let tempdir = tempdir()?;
        let options = MaterializedViewStoreOptions {
            consumers: &[TEST_CONSUMER_SCHEMA],
            ..MaterializedViewStoreOptions::default()
        };
        let store = MaterializedViewStore::open(tempdir.path(), options)?;
        store.put_consumer(TEST_CONSUMER_CF, b"a", b"one")?;
        store.put_consumer(TEST_CONSUMER_CF, b"b", b"two")?;

        let mut visited = Vec::new();
        store.visit_consumer_rows(TEST_CONSUMER_CF, |key, payload| {
            visited.push((key.to_vec(), payload.to_vec()));
            Ok(())
        })?;
        assert_eq!(
            visited,
            vec![
                (b"a".to_vec(), b"one".to_vec()),
                (b"b".to_vec(), b"two".to_vec())
            ]
        );

        let invalid = store.visit_consumer_rows(TEST_CONSUMER_CF, |_key, _payload| {
            Err("invalid fixture row".to_owned())
        });
        assert!(matches!(
            invalid,
            Err(MaterializedViewStoreError::ConsumerPayloadDecode { name, reason })
                if name == TEST_CONSUMER_CF && reason == "invalid fixture row"
        ));
        Ok(())
    }

    #[test]
    fn visit_consumer_range_streams_only_inclusive_bounds_and_fails_closed() -> Result<()> {
        let tempdir = tempdir()?;
        let options = MaterializedViewStoreOptions {
            consumers: &[TEST_CONSUMER_SCHEMA],
            ..MaterializedViewStoreOptions::default()
        };
        let store = MaterializedViewStore::open(tempdir.path(), options)?;
        for key in [b"a", b"b", b"c", b"d"] {
            store.put_consumer(TEST_CONSUMER_CF, key, key)?;
        }

        let mut visited = Vec::new();
        store.visit_consumer_range(
            TEST_CONSUMER_CF,
            b"b".as_slice()..=b"c".as_slice(),
            |key, _| {
                visited.push(key.to_vec());
                Ok(())
            },
        )?;
        assert_eq!(visited, vec![b"b".to_vec(), b"c".to_vec()]);

        let invalid = store.visit_consumer_range(
            TEST_CONSUMER_CF,
            b"b".as_slice()..=b"c".as_slice(),
            |_key, _payload| Err("invalid bounded fixture row".to_owned()),
        );
        assert!(matches!(
            invalid,
            Err(MaterializedViewStoreError::ConsumerPayloadDecode { name, reason })
                if name == TEST_CONSUMER_CF && reason == "invalid bounded fixture row"
        ));
        Ok(())
    }

    fn incompatible_store_format_rejection_preserves_rows(persisted_version: u16) -> Result<()> {
        let tempdir = tempdir()?;
        {
            let store = MaterializedViewStore::open(
                tempdir.path(),
                MaterializedViewStoreOptions {
                    consumers: &[TEST_CONSUMER_SCHEMA],
                    ..MaterializedViewStoreOptions::default()
                },
            )?;
            store.put_consumer(TEST_CONSUMER_CF, b"row", b"value")?;
            store.put_chain_event_cursor(TEST_CONSUMER, b"cursor")?;
            let mut batch = WriteBatch::default();
            zinder_store::StoreHeader {
                schema_version: persisted_version,
                compat_floor: persisted_version,
                ..VIEWS_HEADER
            }
            .initialize(&mut batch);
            store.write_batch(&batch)?;
        }
        let column_families_before = existing_column_family_names(tempdir.path())?;
        let outcome = MaterializedViewStore::open(
            tempdir.path(),
            MaterializedViewStoreOptions {
                consumers: &[TEST_CONSUMER_SCHEMA],
                ..MaterializedViewStoreOptions::default()
            },
        );
        assert!(matches!(
            outcome,
            Err(MaterializedViewStoreError::Header(_))
        ));
        assert_eq!(
            existing_column_family_names(tempdir.path())?,
            column_families_before
        );

        let db = DB::open_cf_for_read_only(
            &Options::default(),
            tempdir.path(),
            existing_column_family_names(tempdir.path())?,
            false,
        )?;
        let consumer = db
            .cf_handle(TEST_CONSUMER_CF)
            .ok_or_else(|| eyre::eyre!("test consumer column family is missing"))?;
        assert_eq!(
            db.get_cf(&consumer, b"row")?.as_deref(),
            Some(b"value".as_slice())
        );
        let cursor = db
            .cf_handle(MaterializedViewStoreTable::ChainEventCursor.column_family_name())
            .ok_or_else(|| eyre::eyre!("chain-event cursor column family is missing"))?;
        assert_eq!(
            db.get_cf(&cursor, TEST_CONSUMER.as_str().as_bytes())?
                .as_deref(),
            Some(b"cursor".as_slice())
        );
        let header = db
            .get(zinder_store::STORE_HEADER_KEY)?
            .ok_or_else(|| eyre::eyre!("missing header"))?;
        assert_eq!(
            &header[VIEWS_HEADER.identity.len()..],
            [persisted_version.to_be_bytes(); 2].concat()
        );
        Ok(())
    }

    #[test]
    fn lower_store_format_version_returns_mismatch_without_mutation() -> Result<()> {
        incompatible_store_format_rejection_preserves_rows(
            MATERIALIZED_VIEW_STORE_FORMAT_VERSION - 1,
        )
    }

    #[test]
    fn reopening_a_store_with_an_advanced_store_format_version_returns_mismatch_without_mutation()
    -> Result<()> {
        incompatible_store_format_rejection_preserves_rows(
            MATERIALIZED_VIEW_STORE_FORMAT_VERSION + 1,
        )
    }

    #[test]
    fn incompatible_store_format_is_rejected_before_manifest_decoding() -> Result<()> {
        let tempdir = tempdir()?;
        {
            let store = MaterializedViewStore::open(
                tempdir.path(),
                MaterializedViewStoreOptions {
                    consumers: &[TEST_CONSUMER_SCHEMA],
                    ..MaterializedViewStoreOptions::default()
                },
            )?;
            store.put(
                MaterializedViewStoreTable::ConsumerMetadata,
                &consumer_schema_manifest_key(TEST_CONSUMER.as_str()),
                &[0, 1, 0, 0, 0, 1],
            )?;
            let mut batch = WriteBatch::default();
            batch.delete(zinder_store::STORE_HEADER_KEY);
            store.write_batch(&batch)?;
        }

        let secondary = tempfile::tempdir()?;
        for outcome in [
            MaterializedViewStore::exists_at_path(tempdir.path()).map(|_| ()),
            MaterializedViewStore::open_explorer_views(
                tempdir.path(),
                MaterializedViewStoreOptions::default(),
            )
            .map(|_| ()),
            MaterializedViewStore::open_explorer_views_secondary(
                tempdir.path(),
                secondary.path(),
                MaterializedViewStoreOptions::default(),
            )
            .map(|_| ()),
            MaterializedViewStore::open_secondary(
                tempdir.path(),
                secondary.path(),
                MaterializedViewStoreOptions {
                    consumers: &[TEST_CONSUMER_SCHEMA],
                    ..MaterializedViewStoreOptions::default()
                },
            )
            .map(|_| ()),
        ] {
            assert!(matches!(
                outcome,
                Err(MaterializedViewStoreError::Header(
                    zinder_store::StoreAdmissionError::RebuildRequired
                ))
            ));
        }
        Ok(())
    }

    #[test]
    fn independent_secondary_metadata_survives_staging_discard_and_publication() -> Result<()> {
        let temp = tempdir()?;
        let root = temp.path().join("views");
        let options = MaterializedViewStoreOptions {
            consumers: &[TEST_CONSUMER_SCHEMA],
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            ..Default::default()
        };
        let writer = MaterializedViewStore::open(&root, options)?;
        writer.put_consumer(TEST_CONSUMER_CF, b"key", b"before")?;
        let reservation = zinder_store::DerivedStoreRebuild::begin(&root, &root)?;
        let staging = reservation.staging_path().to_owned();
        let metadata = temp.path().join("reader");
        let open = |path: &Path| MaterializedViewStore::open_secondary(&root, path, options);
        let reject = |directory: &Path| -> Result<()> {
            for path in [directory, &directory.join("reader")] {
                assert!(matches!(
                    open(path),
                    Err(MaterializedViewStoreError::Generation(_))
                ));
            }
            assert!(!directory.join("reader").try_exists()?);
            Ok(())
        };
        reject(&staging)?;
        assert!(!staging.try_exists()?);
        let reader = open(&metadata)?;
        let marker = metadata.join("keep");
        std::fs::write(&marker, "independent")?;
        drop(MaterializedViewStore::open(&staging, options)?);
        reject(&staging)?;
        #[cfg(unix)]
        {
            let alias = temp.path().join("staging-alias");
            std::os::unix::fs::symlink(&staging, &alias)?;
            reject(&alias)?;
        }
        reservation.discard_staging()?;
        assert!(!staging.try_exists()?);
        reader.try_catch_up()?;
        drop(reader);
        let reopened = open(&metadata)?;
        assert_eq!(
            reopened.get_consumer(TEST_CONSUMER_CF, b"key")?.as_deref(),
            Some(b"before".as_slice())
        );
        let replacement = MaterializedViewStore::open(&staging, options)?;
        replacement.put_consumer(TEST_CONSUMER_CF, b"key", b"after")?;
        reservation.publish()?;
        assert!(matches!(
            reopened.try_catch_up(),
            Err(MaterializedViewStoreError::GenerationChanged)
        ));
        drop(reopened);
        reject(&root)?;
        reject(&staging)?;
        let current = open(&metadata)?;
        assert_eq!(
            current.get_consumer(TEST_CONSUMER_CF, b"key")?.as_deref(),
            Some(b"after".as_slice())
        );
        assert_eq!(std::fs::read(marker)?, b"independent");
        Ok(())
    }

    #[test]
    fn secondary_open_rejects_missing_primary_and_missing_metadata_family() -> Result<()> {
        let missing_primary = tempdir()?;
        let missing_secondary = tempdir()?;
        let missing_outcome = MaterializedViewStore::open_secondary(
            missing_primary.path(),
            missing_secondary.path(),
            MaterializedViewStoreOptions::default(),
        );
        assert!(matches!(
            missing_outcome,
            Err(MaterializedViewStoreError::Open { .. })
        ));

        let bare_primary = tempdir()?;
        let bare_secondary = tempdir()?;
        {
            let mut db_options = Options::default();
            db_options.create_if_missing(true);
            let _bare_db = DB::open(&db_options, bare_primary.path())?;
        }
        let missing_metadata_outcome = MaterializedViewStore::open_secondary(
            bare_primary.path(),
            bare_secondary.path(),
            MaterializedViewStoreOptions::default(),
        );
        assert!(matches!(
            missing_metadata_outcome,
            Err(MaterializedViewStoreError::Header(
                zinder_store::StoreAdmissionError::RebuildRequired
            ))
        ));
        Ok(())
    }

    #[test]
    fn missing_manifest_sst_triggers_secondary_catchup_before_revalidation() -> Result<()> {
        use std::cell::RefCell;

        let source = missing_manifest_sst_error()?;
        let calls = RefCell::new(Vec::new());
        MaterializedViewStore::retry_secondary_validation(
            false,
            || {
                calls.borrow_mut().push("catch up");
                Ok(())
            },
            || {
                let mut calls = calls.borrow_mut();
                calls.push("validate");
                if calls.len() == 1 {
                    decode_consumer_manifest_entries(std::iter::once(Err(source.clone())))?;
                }
                Ok(())
            },
        )?;
        assert_eq!(*calls.borrow(), ["validate", "catch up", "validate"]);
        Ok(())
    }

    #[test]
    fn missing_sst_retries_are_bounded_and_schema_mismatches_fail_immediately() -> Result<()> {
        use std::cell::Cell;

        let source = missing_manifest_sst_error()?;
        let catchups = Cell::new(0);
        let validations = Cell::new(0);
        let result = MaterializedViewStore::retry_secondary_validation(
            false,
            || {
                catchups.set(catchups.get() + 1);
                Ok(())
            },
            || {
                validations.set(validations.get() + 1);
                decode_consumer_manifest_entries(std::iter::once(Err(source.clone()))).map(|_| ())
            },
        );
        assert!(result.as_ref().is_err_and(is_transient_missing_sst));
        assert_eq!(validations.get(), MISSING_SST_ATTEMPTS);
        assert_eq!(catchups.get(), MISSING_SST_ATTEMPTS - 1);

        let mut attempts = Vec::new();
        let result = retry_missing_sst(|attempt| {
            attempts.push(attempt);
            Err::<(), _>(MaterializedViewStoreError::Header(
                zinder_store::StoreAdmissionError::RebuildRequired,
            ))
        });
        assert!(matches!(result, Err(MaterializedViewStoreError::Header(_))));
        assert_eq!(attempts, [1]);
        Ok(())
    }

    fn missing_manifest_sst_error() -> Result<rust_rocksdb::Error> {
        let temporary = tempdir()?;
        let options = rust_rocksdb::Options::default();
        let mut writer = rust_rocksdb::SstFileWriter::create(&options);
        let missing_table = temporary.path().join("absent").join("000001.sst");
        let Err(source) = writer.open(missing_table) else {
            eyre::bail!("an SST in a missing directory must fail to open");
        };
        Ok(source)
    }

    #[test]
    fn golden_format_view_manifest_round_trips_schema_version_and_column_families() -> Result<()> {
        // A fixed declaration pins the shared codec independently of the bundled schemas.
        let key = consumer_schema_manifest_key("example");
        let encoded = encode_manifest_entry(3, &["alpha", "beta_index"])
            .map_err(|reason| eyre::eyre!(reason))?;
        let golden = zinder_testkit::formats::vector(
            "views",
            MATERIALIZED_VIEW_STORE_FORMAT_VERSION,
            "views-manifest.json",
            &serde_json::to_vec(&(key, encoded))?,
        )?;
        let (_, payload): (Vec<u8>, Vec<u8>) = serde_json::from_slice(&golden)?;
        let decoded = decode_manifest_entry(&payload).map_err(|reason| eyre::eyre!(reason))?;
        assert_eq!(decoded.schema_version, 3);
        assert_eq!(
            decoded.column_families,
            vec!["alpha".to_owned(), "beta_index".to_owned()]
        );
        Ok(())
    }

    #[test]
    fn consumer_state_round_trips_verified_coverage() -> Result<()> {
        let state = MaterializedViewState {
            chain_epoch_id: ChainEpochId::new(42),
            tip_height: BlockHeight::new(100),
            tip_hash: BlockHash::from_bytes([0xA1; 32]),
            revision: 7,
            coverage: Some(MaterializedViewCoverage {
                complete_from_height: BlockHeight::new(1),
                complete_through_height: BlockHeight::new(90),
                complete_through_hash: BlockHash::from_bytes([0xB2; 32]),
            }),
        };

        let decoded =
            decode_materialized_view_state(TEST_CONSUMER, &encode_materialized_view_state(state))?;

        assert_eq!(decoded, state);
        Ok(())
    }

    #[test]
    fn decoding_coverage_past_materialized_view_tip_drops_coverage() -> Result<()> {
        let state = MaterializedViewState {
            chain_epoch_id: ChainEpochId::new(42),
            tip_height: BlockHeight::new(10),
            tip_hash: BlockHash::from_bytes([0xA1; 32]),
            revision: 7,
            coverage: Some(MaterializedViewCoverage {
                complete_from_height: BlockHeight::new(1),
                complete_through_height: BlockHeight::new(11),
                complete_through_hash: BlockHash::from_bytes([0xB2; 32]),
            }),
        };

        let decoded =
            decode_materialized_view_state(TEST_CONSUMER, &encode_materialized_view_state(state))?;

        assert_eq!(decoded.coverage, None);
        assert_eq!(decoded.tip_height, BlockHeight::new(10));
        assert_eq!(decoded.revision, 7);
        Ok(())
    }

    #[test]
    fn encoding_a_manifest_entry_rejects_more_column_families_than_the_count_field_holds() {
        let column_families = vec!["x"; usize::from(u16::MAX) + 1];
        let outcome = encode_manifest_entry(1, &column_families);
        assert!(matches!(outcome, Err(reason) if reason.contains("column families")));
    }

    #[test]
    fn encoding_a_manifest_entry_rejects_a_column_family_name_longer_than_the_length_field_holds() {
        let overlong = "a".repeat(usize::from(u16::MAX) + 1);
        let outcome = encode_manifest_entry(1, &[overlong.as_str()]);
        assert!(matches!(outcome, Err(reason) if reason.contains("column family name")));
    }

    #[test]
    fn decoding_a_manifest_entry_rejects_trailing_bytes() -> Result<()> {
        let mut encoded =
            encode_manifest_entry(2, &["alpha"]).map_err(|reason| eyre::eyre!(reason))?;
        encoded.extend_from_slice(&[0, 1]);

        let outcome = decode_manifest_entry(&encoded);

        assert!(matches!(outcome, Err(reason) if reason.contains("trailing bytes")));
        Ok(())
    }

    #[test]
    fn opening_store_rejects_zero_wal_budget() -> Result<()> {
        let tempdir = tempdir()?;
        let mut options = MaterializedViewStoreOptions::default();
        options.rocksdb_resource_budget.max_wal_bytes = 0;

        let outcome = MaterializedViewStore::open(tempdir.path(), options);

        assert!(matches!(
            outcome,
            Err(MaterializedViewStoreError::InvalidOptions { reason })
                if reason.contains("max_wal_bytes")
        ));
        Ok(())
    }

    #[test]
    fn opening_store_rejects_negative_open_file_budget() -> Result<()> {
        let tempdir = tempdir()?;
        let mut options = MaterializedViewStoreOptions::default();
        options.rocksdb_resource_budget.max_open_files = -1;

        let outcome = MaterializedViewStore::open(tempdir.path(), options);

        assert!(matches!(
            outcome,
            Err(MaterializedViewStoreError::InvalidOptions { reason })
                if reason.contains("max_open_files")
        ));
        Ok(())
    }

    fn materialized_view_state_with_coverage(
        tip_height: u32,
        complete_from_height: u32,
        complete_through_height: u32,
    ) -> MaterializedViewState {
        MaterializedViewState {
            chain_epoch_id: ChainEpochId::new(1),
            tip_height: BlockHeight::new(tip_height),
            tip_hash: BlockHash::from_bytes([0x11; 32]),
            revision: 7,
            coverage: Some(MaterializedViewCoverage {
                complete_from_height: BlockHeight::new(complete_from_height),
                complete_through_height: BlockHeight::new(complete_through_height),
                complete_through_hash: BlockHash::from_bytes([0x22; 32]),
            }),
        }
    }

    #[test]
    fn staging_materialized_view_coverage_with_inverted_bounds_is_rejected() -> Result<()> {
        let tempdir = tempdir()?;
        let store =
            MaterializedViewStore::open(tempdir.path(), MaterializedViewStoreOptions::default())?;

        let inverted = materialized_view_state_with_coverage(200, 150, 100);
        match store.put_consumer_state(TEST_CONSUMER, inverted) {
            Err(MaterializedViewStoreError::InvalidMaterializedViewCoverage {
                consumer,
                complete_from_height,
                complete_through_height,
                tip_height,
            }) => {
                assert_eq!(consumer, TEST_CONSUMER.as_str());
                assert_eq!(complete_from_height, 150);
                assert_eq!(complete_through_height, 100);
                assert_eq!(tip_height, 200);
            }
            other => {
                return Err(eyre::eyre!(
                    "expected InvalidMaterializedViewCoverage, got {other:?}"
                ));
            }
        }

        assert!(store.consumer_state(TEST_CONSUMER)?.is_none());
        Ok(())
    }

    #[test]
    fn staging_materialized_view_coverage_beyond_tip_is_rejected() -> Result<()> {
        let tempdir = tempdir()?;
        let store =
            MaterializedViewStore::open(tempdir.path(), MaterializedViewStoreOptions::default())?;

        let beyond_tip = materialized_view_state_with_coverage(180_256, 1, 180_512);
        match store.put_consumer_state(TEST_CONSUMER, beyond_tip) {
            Err(MaterializedViewStoreError::InvalidMaterializedViewCoverage {
                complete_through_height,
                tip_height,
                ..
            }) => {
                assert_eq!(complete_through_height, 180_512);
                assert_eq!(tip_height, 180_256);
            }
            other => {
                return Err(eyre::eyre!(
                    "expected InvalidMaterializedViewCoverage, got {other:?}"
                ));
            }
        }

        assert!(store.consumer_state(TEST_CONSUMER)?.is_none());
        Ok(())
    }
}
