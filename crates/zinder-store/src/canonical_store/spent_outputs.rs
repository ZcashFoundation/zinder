//! The previous outputs each block's inputs spend, recorded once per block.
//!
//! A live commit stays block-local: it never reads the outputs its block
//! spends. The `block_spent_outputs` family records them afterwards, one row
//! per block keyed by height. A resolver reads a run of blocks above the
//! recorded heights on a canonical reader, and the primary commits the run's
//! rows only when they extend the recorded heights and name the block it holds
//! at each height. A reorg replacement deletes the rows of the heights it
//! replaces in its own batch. The recorded heights are therefore always a
//! prefix of the visible chain that starts at the first retained block, and a
//! row never outlives its block.
//!
//! Each row starts with a format byte, the spending block's hash, a
//! big-endian entry count, and a big-endian count of script chunks. Each
//! entry is one outpoint of [`block_spent_outpoints`], in that order. An
//! entry is either a resolved output (its value and creating height, both
//! big-endian, then its lock) or a marker for an output created below the
//! store's retained history, which a store whose history starts after a
//! checkpoint cannot resolve. A lock is a script, as its big-endian length,
//! or a post-quantum lock, as its format, scheme, and 32-byte commitment.
//!
//! The scripts themselves live in the `block_spent_output_scripts` family,
//! keyed by the block's height and a big-endian chunk index. A chunk holds
//! the scripts of consecutive entries and ends after the script that brings
//! it to [`SCRIPT_CHUNK_BYTES`], so the script lengths in the row locate
//! every script. A reader of values never reads a script, and a reader with
//! a script budget reads only the chunks the budget reaches.

#[cfg(target_os = "linux")]
mod pacing;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    num::NonZeroUsize,
    ops::ControlFlow,
    sync::atomic::{AtomicBool, Ordering},
};

use rust_rocksdb::{BoundColumnFamily, DB, DBPinnableSlice, WriteBatch};
use std::sync::Arc;
use zinder_canonical_facts::{
    BlockSpentOutputValues, BlockSpentOutputs, BlockSpentOutputsWithinBudget, CanonicalBlockFacts,
    HashedSpentOutput, ResolvedBlockFacts, SpentOutput, SpentOutputWithinBudget,
    block_spent_outpoints,
};
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, TransactionId, TransactionLocation,
    TransparentLock, TransparentLockHash, TransparentOutPoint, TransparentOutputFact,
    wire::decode_height_key_ascending,
};

use super::{
    CanonicalStoreError, RocksDbCanonicalStore,
    block_load::encode_block_position,
    block_replay::{CanonicalReplayRangeScan, visit_replay_facts_at_heights_with_cache},
    publication::column_family,
    reader::{CanonicalServingRead, read_block_headers_at},
    rocksdb::{BLOCK_SPENT_OUTPUT_SCRIPTS_COLUMN_FAMILY, BLOCK_SPENT_OUTPUTS_COLUMN_FAMILY},
    settled_segments::store_access,
};

/// Row format this binary writes and reads.
const SPENT_OUTPUT_ROW_FORMAT: u8 = 1;
const ENTRY_RESOLVED: u8 = 0;
const ENTRY_BELOW_RETAINED_FLOOR: u8 = 1;
const LOCK_SCRIPT: u8 = 0;
const LOCK_POST_QUANTUM: u8 = 1;
/// Format byte, block hash, entry count, and script chunk count.
const ROW_HEADER_LEN: usize = 1 + 32 + 4 + 4;
/// Script bytes after which a script chunk ends.
const SCRIPT_CHUNK_BYTES: usize = 64 * 1024;

/// Most outputs a [`SpentOutputResolver`] keeps by default.
///
/// A full cache and the outputs one run adds before eviction fit the
/// 1,835,008 entries a hash table of 2^21 slots holds, so the table does
/// not double. With its slot and script, a cached P2PKH output costs about
/// 160 bytes, so a full cache holds about 260 MB. The script bound of
/// [`SpentOutputResolver::new`] keeps outputs with longer scripts from
/// raising that.
pub const DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS: usize = 1_600_000;

/// Script bytes a [`SpentOutputResolver`] keeps per output of its bound.
const CACHED_SCRIPT_BYTES_PER_OUTPUT: usize = 32;

/// Most blocks one resolved run spans.
pub const MAX_SPENT_OUTPUT_RUN_BLOCKS: u32 = 1_024;

/// Bytes of spending transactions and recorded rows after which a resolved
/// run ends by default.
///
/// A run ends after the block that reaches this size, so a run of dense
/// blocks, or of blocks that spend long scripts, holds a bounded set of facts
/// and rows in memory.
pub const DEFAULT_SPENT_OUTPUT_RUN_MAX_BYTES: u64 = 64 * 1024 * 1024;

/// Spent inputs a run resolves together before it encodes their rows.
///
/// A batch holds the outputs it found until then, so this bounds them apart
/// from the run size, except for one block that spends more.
const RESOLVE_BATCH_INPUTS: usize = 4_096;

/// Bound the work lost on a restart even when spends have very short scripts.
/// The block that reaches this many inputs always fits in the run.
const RUN_INPUTS: usize = 4 * RESOLVE_BATCH_INPUTS;

/// Creating blocks a lookup reads between checks of the resolver's stop
/// signal.
const CREATING_BLOCK_READ_HEIGHTS: usize = 32;

/// Transactions a `RocksDB` lookup locates in one read between checks of
/// the resolver's stop signal and paces, so one batch never reads its
/// locations at once on the resolving thread.
const TRANSACTION_LOCATION_READ_IDS: NonZeroUsize = NonZeroUsize::MIN.saturating_add(511);

/// Kept outputs an eviction visits between paces of a paced resolver.
const EVICTION_PACE_ENTRIES: usize = 4_096;

/// Blocks a spent-output read reconstructs ahead of the block it handles.
///
/// A run stops reading after the block that reaches its size, and a
/// resolved-facts read hands over one block at a time, so a short read-ahead
/// bounds the facts they hold and discard, whatever the blocks' size.
pub const SPENT_OUTPUT_READ_BATCH_BLOCKS: u32 = 8;

/// First height a store retains when its history is complete from genesis.
const GENESIS_COMPLETE_FIRST_HEIGHT: BlockHeight = BlockHeight::new(1);

/// Visits a creating block a spent-output run reads, by its index in the
/// requested heights, or `None` when the store does not retain it.
pub type SpentOutputBlockVisitor<'visit> =
    dyn FnMut(usize, Option<&CanonicalBlockFacts>) -> Result<(), CanonicalStoreError> + 'visit;

/// The canonical reads that resolve a spent-output run.
///
/// Each storage engine implements it over its own canonical reads, so every
/// engine resolves runs and encodes their records by the same rules.
pub trait SpentOutputSource {
    /// Error the engine's reads return.
    type Error: From<CanonicalStoreError>;

    /// Returns the height of the first block the store retains.
    fn first_retained_height(&self) -> BlockHeight;

    /// Visits the facts of `range`'s blocks in height order until `visit`
    /// breaks.
    ///
    /// # Errors
    ///
    /// Returns the engine's error when a block cannot be read.
    fn visit_blocks_in_range(
        &self,
        range: BlockHeightRange,
        visit: &mut dyn FnMut(CanonicalBlockFacts) -> ControlFlow<()>,
    ) -> Result<(), Self::Error>;

    /// Locates each of `transaction_ids`, in request order, as `None` when no
    /// retained block holds it.
    ///
    /// # Errors
    ///
    /// Returns the engine's error when the locations cannot be read.
    fn transaction_locations(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<TransactionLocation>>, Self::Error>;

    /// Most transactions one [`transaction_locations`](Self::transaction_locations)
    /// call locates, or `None`, the default, to locate a whole batch in one
    /// call.
    ///
    /// A bound suits an engine that reads on the resolving thread: the
    /// resolver checks its stop signal and paces between the bounded reads.
    /// An engine whose read is one round trip, such as a remote database,
    /// keeps the default, so a batch costs one read.
    fn transaction_location_read_ids(&self) -> Option<NonZeroUsize> {
        None
    }

    /// Visits the facts of the block at each of `heights`, in request order,
    /// as `None` for a height outside the retained visible chain.
    ///
    /// # Errors
    ///
    /// Returns the engine's error when a block cannot be read, and the
    /// error `visit` returns.
    fn visit_blocks_at_heights(
        &self,
        heights: &[BlockHeight],
        visit: &mut SpentOutputBlockVisitor<'_>,
    ) -> Result<(), Self::Error>;
}

/// A `RocksDB` canonical reader's reads as a [`SpentOutputSource`].
pub(super) struct ServingSource<'store, S>(pub(super) &'store S);

impl<S: CanonicalServingRead> SpentOutputSource for ServingSource<'_, S> {
    type Error = CanonicalStoreError;

    fn first_retained_height(&self) -> BlockHeight {
        self.0.serving_ready_evidence().first_retained_block.height
    }

    fn visit_blocks_in_range(
        &self,
        range: BlockHeightRange,
        visit: &mut dyn FnMut(CanonicalBlockFacts) -> ControlFlow<()>,
    ) -> Result<(), CanonicalStoreError> {
        let ready = self.0.serving_ready_evidence();
        let scan = CanonicalReplayRangeScan::new_with_snapshot(
            self.0.serving_context(),
            &ready,
            range,
            self.0.serving_snapshot(),
        )?
        .with_settled_batch_blocks(SPENT_OUTPUT_READ_BATCH_BLOCKS);
        for replay in scan {
            if visit(replay?.into_facts()).is_break() {
                break;
            }
        }
        Ok(())
    }

    fn transaction_location_read_ids(&self) -> Option<NonZeroUsize> {
        Some(TRANSACTION_LOCATION_READ_IDS)
    }

    fn transaction_locations(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<TransactionLocation>>, CanonicalStoreError> {
        super::reader::read_transaction_locations(self.0, transaction_ids)
    }

    fn visit_blocks_at_heights(
        &self,
        heights: &[BlockHeight],
        visit: &mut SpentOutputBlockVisitor<'_>,
    ) -> Result<(), CanonicalStoreError> {
        let ready = self.0.serving_ready_evidence();
        let header_reads = self
            .0
            .serving_read_options(store_access::cached_read_options());
        visit_replay_facts_at_heights_with_cache(
            self.0.serving_context(),
            &ready,
            heights,
            &header_reads,
            |index, block| visit(index, block.as_ref()),
        )
    }
}

/// Resolves the outputs blocks spend, remembering the unspent outputs of the
/// blocks it walked.
///
/// A resolver walks runs of consecutive blocks. Each output is resolved from
/// the run itself, then from the outputs earlier runs produced and did not
/// spend, and last from the block that created it. The memory answers only
/// for a run that extends the chain the resolver last walked, and empties
/// otherwise. When it holds more outputs or script bytes than its bounds it
/// drops the outputs created at the oldest heights first, down to three
/// quarters of each bound, so the bounds trade memory for canonical reads and
/// never change a result.
#[derive(Debug)]
pub struct SpentOutputResolver {
    max_outputs: usize,
    max_script_bytes: usize,
    max_run_bytes: u64,
    run_bytes_per_block: Option<u64>,
    run_inputs_per_block: usize,
    outputs: HashMap<TransparentOutPoint, SpentOutput>,
    script_bytes: usize,
    kept_per_height: BTreeMap<BlockHeight, KeptAtHeight>,
    walked_through: Option<BlockId>,
    stop: Option<Arc<AtomicBool>>,
    #[cfg(target_os = "linux")]
    pacing: Option<pacing::BackgroundPacing>,
    /// Times the resolver paced, to check where passes pace.
    #[cfg(test)]
    paces: std::sync::atomic::AtomicUsize,
}

/// The fields a pass reads to pace and stop, borrowed apart from the
/// resolver's kept outputs so a pass over them can pace.
struct Pacer<'resolver> {
    #[cfg(target_os = "linux")]
    pacing: Option<&'resolver pacing::BackgroundPacing>,
    stop: Option<&'resolver AtomicBool>,
    #[cfg(test)]
    paces: &'resolver std::sync::atomic::AtomicUsize,
}

impl Pacer<'_> {
    /// Waits while a paced worker owes CPU time, ending the wait on a stop.
    #[cfg_attr(
        not(any(target_os = "linux", test)),
        expect(clippy::unused_self, reason = "pacing is a no-op off Linux")
    )]
    fn pace(&self) {
        #[cfg(test)]
        self.paces.fetch_add(1, Ordering::Relaxed);
        #[cfg(target_os = "linux")]
        if let Some(pacing) = self.pacing {
            pacing.yield_if_contended(|| self.stop_requested());
        }
    }

    fn stop_requested(&self) -> bool {
        self.stop.is_some_and(|stop| stop.load(Ordering::Relaxed))
    }
}

/// The outputs a resolver keeps that one height created.
#[derive(Clone, Copy, Debug, Default)]
struct KeptAtHeight {
    outputs: usize,
    script_bytes: usize,
}

impl SpentOutputResolver {
    /// Creates a resolver that keeps at most `max_outputs` unspent outputs,
    /// whose scripts total at most 32 bytes per output of that bound.
    ///
    /// A bound of zero keeps nothing, so every output a run did not create
    /// is read from canonical storage.
    #[must_use]
    pub fn new(max_outputs: usize) -> Self {
        Self {
            max_outputs,
            max_script_bytes: max_outputs.saturating_mul(CACHED_SCRIPT_BYTES_PER_OUTPUT),
            max_run_bytes: DEFAULT_SPENT_OUTPUT_RUN_MAX_BYTES,
            run_bytes_per_block: None,
            run_inputs_per_block: 0,
            outputs: HashMap::new(),
            script_bytes: 0,
            kept_per_height: BTreeMap::new(),
            walked_through: None,
            stop: None,
            #[cfg(target_os = "linux")]
            pacing: None,
            #[cfg(test)]
            paces: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Ends each run early once `stop` is set: after the block the run is
    /// reading, before the next batch of inputs it resolves, or between the
    /// location reads or creating blocks a batch reads, abandoning that
    /// batch.
    ///
    /// The shorter run is a prefix of its range that commits like any other,
    /// and is empty when the run stops while resolving its first batch, so a
    /// caller that shuts down need not wait for a whole run.
    #[must_use]
    pub fn with_stop_signal(mut self, stop: Arc<AtomicBool>) -> Self {
        self.stop = Some(stop);
        self
    }

    /// Holds the Linux worker to one eighth of a core while it competes for
    /// CPU, waiting between reads in proportion to the CPU time it used.
    /// If its scheduler counters are unavailable, resolution continues
    /// without extra waits.
    ///
    /// Use only for background recording outside a transaction or writer lock.
    #[cfg(target_os = "linux")]
    #[must_use]
    pub fn with_background_pacing(mut self) -> Self {
        self.pacing = Some(pacing::BackgroundPacing::default());
        self
    }

    /// Runs one recording step on the calling thread and returns what `step`
    /// returns.
    ///
    /// A paced resolver first waits out what the previous run still owes,
    /// then charges the CPU time of the work in `step` before its
    /// [`resolve_run`](Self::resolve_run), such as catching a secondary up.
    /// The step ends however `step` returns, so one that returns before a
    /// run, caught up or on an error, leaves no baseline behind. A resolver
    /// without background pacing only runs `step`.
    pub fn paced_step<T>(&mut self, step: impl FnOnce(&mut Self) -> T) -> T {
        #[cfg(target_os = "linux")]
        if let Some(pacing) = &mut self.pacing {
            let signal = self.stop.as_deref();
            pacing.begin_step(|| signal.is_some_and(|stop| stop.load(Ordering::Relaxed)));
        }
        let stepped = step(self);
        #[cfg(target_os = "linux")]
        if let Some(pacing) = &mut self.pacing {
            pacing.end_step();
        }
        stepped
    }

    fn pacer(&self) -> Pacer<'_> {
        Pacer {
            #[cfg(target_os = "linux")]
            pacing: self.pacing.as_ref(),
            stop: self.stop.as_deref(),
            #[cfg(test)]
            paces: &self.paces,
        }
    }

    /// Waits while a paced worker owes CPU time, ending the wait on a stop.
    fn pace(&self) {
        self.pacer().pace();
    }

    fn stop_at_checkpoint(&self) -> bool {
        self.pace();
        self.stop_requested()
    }

    /// Whether the pass was asked to stop.
    #[must_use]
    pub fn stop_requested(&self) -> bool {
        self.pacer().stop_requested()
    }

    /// Ends each run after the block that brings the serialized size of the
    /// run's transactions plus its encoded rows to `max_run_bytes`, instead of
    /// [`DEFAULT_SPENT_OUTPUT_RUN_MAX_BYTES`].
    ///
    /// A run always holds its first block.
    #[must_use]
    pub const fn with_max_run_bytes(mut self, max_run_bytes: u64) -> Self {
        self.max_run_bytes = max_run_bytes;
        self
    }

    /// Resolves the outputs the blocks in `range` spend from `source`,
    /// without recording them.
    ///
    /// `range` spans at most [`MAX_SPENT_OUTPUT_RUN_BLOCKS`] connected
    /// blocks. The run ends at a whole block when it reaches either its
    /// input budget or its byte budget. A stop can abandon a partial batch.
    ///
    /// # Errors
    ///
    /// Fails when `range` spans no block or too many, when a read fails, or
    /// when a spend has no output to resolve.
    pub fn resolve_run<S: SpentOutputSource>(
        &mut self,
        source: &S,
        range: BlockHeightRange,
    ) -> Result<SpentOutputRun, S::Error> {
        #[cfg(target_os = "linux")]
        if let Some(pacing) = &mut self.pacing {
            pacing.begin_run();
        }
        let run = resolve_spent_output_run(source, self, range);
        #[cfg(target_os = "linux")]
        if let Some(pacing) = &mut self.pacing {
            pacing.end_run();
        }
        run
    }

    /// Returns the number of unspent outputs the resolver keeps.
    #[must_use]
    pub fn cached_outputs(&self) -> usize {
        self.outputs.len()
    }

    /// Forgets every kept output and the chain position.
    pub fn clear(&mut self) {
        self.outputs.clear();
        self.script_bytes = 0;
        self.kept_per_height.clear();
        self.walked_through = None;
    }

    /// Predicts the range from the previous run's bytes and inputs per block
    /// to avoid reconstructing blocks the run would drop. The scan still
    /// checks both limits in case the density changes.
    fn planned_range(&self, range: BlockHeightRange) -> BlockHeightRange {
        let Some(bytes_per_block) = self.run_bytes_per_block else {
            return range;
        };
        let by_inputs = RUN_INPUTS.div_ceil(self.run_inputs_per_block.max(1));
        let blocks = self
            .max_run_bytes
            .div_ceil(bytes_per_block.max(1))
            .min(by_inputs as u64)
            .clamp(1, u64::from(MAX_SPENT_OUTPUT_RUN_BLOCKS));
        let end = u64::from(range.start.value()).saturating_add(blocks - 1);
        let end = u32::try_from(end).map_or(range.end, |end| BlockHeight::new(end).min(range.end));
        BlockHeightRange::inclusive(range.start, end)
    }

    fn connect(&mut self, first: &CanonicalBlockFacts) {
        let header = &first.block_header;
        let extends = self.walked_through.is_some_and(|walked| {
            walked.height.next() == Some(header.height) && walked.hash == header.parent_hash
        });
        if !extends {
            self.clear();
        }
    }

    fn learn(&mut self, blocks: &[CanonicalBlockFacts]) {
        if self.max_outputs == 0 {
            if let Some(last) = blocks.last() {
                self.walked_through = Some(block_id(last));
            }
            return;
        }
        for block in blocks {
            let created_height = block.block_header.height;
            for transaction in &block.transactions {
                let transaction_id = transaction.public_facts.transaction_id;
                for output in &transaction.transparent_outputs {
                    self.keep(
                        TransparentOutPoint::new(transaction_id, output.output_index),
                        SpentOutput {
                            value_zat: output.value_zat,
                            lock: output.lock.clone(),
                            created_height,
                        },
                    );
                }
            }
            for (outpoint, _) in block_spent_outpoints(block) {
                if let Some(spent) = self.outputs.remove(&outpoint) {
                    self.forget(&spent);
                }
            }
            self.walked_through = Some(block_id(block));
            self.evict_over_bound();
            self.pace();
        }
    }

    fn keep(&mut self, outpoint: TransparentOutPoint, output: SpentOutput) {
        let script_bytes = script_len(&output.lock);
        let kept = self
            .kept_per_height
            .entry(output.created_height)
            .or_default();
        kept.outputs += 1;
        kept.script_bytes += script_bytes;
        self.script_bytes += script_bytes;
        if let Some(replaced) = self.outputs.insert(outpoint, output) {
            self.forget(&replaced);
        }
    }

    fn forget(&mut self, output: &SpentOutput) {
        let script_bytes = script_len(&output.lock);
        self.script_bytes = self.script_bytes.saturating_sub(script_bytes);
        if let Some(kept) = self.kept_per_height.get_mut(&output.created_height) {
            kept.outputs = kept.outputs.saturating_sub(1);
            kept.script_bytes = kept.script_bytes.saturating_sub(script_bytes);
            if kept.outputs == 0 {
                self.kept_per_height.remove(&output.created_height);
            }
        }
    }

    fn evict_over_bound(&mut self) {
        if self.outputs.len() <= self.max_outputs && self.script_bytes <= self.max_script_bytes {
            return;
        }
        let target_outputs = self.max_outputs / 4 * 3;
        let target_script_bytes = self.max_script_bytes / 4 * 3;
        let mut remaining = self.outputs.len();
        let mut cutoff = None;
        while remaining > target_outputs || self.script_bytes > target_script_bytes {
            let Some((height, kept)) = self.kept_per_height.pop_first() else {
                break;
            };
            remaining = remaining.saturating_sub(kept.outputs);
            self.script_bytes = self.script_bytes.saturating_sub(kept.script_bytes);
            cutoff = Some(height);
        }
        if let Some(cutoff) = cutoff {
            let pacer = Pacer {
                #[cfg(target_os = "linux")]
                pacing: self.pacing.as_ref(),
                stop: self.stop.as_deref(),
                #[cfg(test)]
                paces: &self.paces,
            };
            let mut visited = 0_usize;
            self.outputs.retain(|_, output| {
                visited += 1;
                if visited.is_multiple_of(EVICTION_PACE_ENTRIES) {
                    pacer.pace();
                }
                output.created_height > cutoff
            });
        }
    }
}

/// Heap bytes a kept lock holds.
fn script_len(lock: &TransparentLock) -> usize {
    match lock {
        TransparentLock::Script { script_pub_key } => script_pub_key.len(),
        TransparentLock::PostQuantum { .. } => 0,
    }
}

impl Default for SpentOutputResolver {
    fn default() -> Self {
        Self::new(DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS)
    }
}

/// Where a run's distinct spent outputs were found.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SpentOutputResolutionCounts {
    /// Outputs created inside the run.
    pub in_run: u64,
    /// Outputs the resolver kept from earlier runs.
    pub from_cache: u64,
    /// Outputs read from the block that created them.
    pub from_canonical: u64,
    /// Outputs created below the store's retained history.
    pub below_retained_floor: u64,
    /// Creating blocks read from canonical storage.
    pub creating_block_reads: u64,
}

/// The spent-output records of one run of consecutive blocks, ready to
/// commit.
#[derive(Clone, Debug)]
pub struct SpentOutputRun {
    records: Vec<EncodedSpentOutputRecord>,
    counts: SpentOutputResolutionCounts,
}

impl SpentOutputRun {
    /// Returns the first and last block of the run, or `None` for an empty
    /// run.
    #[must_use]
    pub fn blocks(&self) -> Option<(BlockId, BlockId)> {
        Some((self.records.first()?.block, self.records.last()?.block))
    }

    /// Returns where the run's spent outputs were found.
    #[must_use]
    pub const fn resolution_counts(&self) -> SpentOutputResolutionCounts {
        self.counts
    }

    /// Returns the total encoded size of the run's rows and script chunks.
    #[must_use]
    pub fn row_bytes(&self) -> usize {
        self.records.iter().map(EncodedSpentOutputRecord::len).sum()
    }

    /// Returns the run's records, one per block in height order.
    #[must_use]
    pub fn records(&self) -> &[EncodedSpentOutputRecord] {
        &self.records
    }

    /// Checks that the run may commit to a store that retains blocks from
    /// `first_retained`, records spent outputs through `recorded_through`,
    /// and shows `visible_tip`, given the hash of the block the store holds
    /// at each of the run's heights, in run order.
    ///
    /// # Errors
    ///
    /// Fails with [`CanonicalStoreError::SpentOutputCommitRefused`] unless
    /// the run starts right above the recorded heights, or at the first
    /// retained block when none are recorded, ends at or below the visible
    /// tip, covers consecutive heights, and names the block the store holds
    /// at each height.
    pub fn check_commit(
        &self,
        first_retained: BlockHeight,
        recorded_through: Option<BlockHeight>,
        visible_tip: BlockHeight,
        stored_block_hashes: &[Option<BlockHash>],
    ) -> Result<(), CanonicalStoreError> {
        let refused = |reason: String| CanonicalStoreError::SpentOutputCommitRefused { reason };
        let Some((first, last)) = self.blocks() else {
            return Ok(());
        };
        if spent_output_run_start(recorded_through, first_retained) != Some(first.height) {
            return Err(refused(format!(
                "the run starts at height {}, not right above the recorded heights",
                first.height.value()
            )));
        }
        if last.height > visible_tip {
            return Err(refused("the run ends above the visible tip".to_owned()));
        }
        if stored_block_hashes.len() != self.records.len() {
            return Err(refused(
                "the stored block hashes do not match the run's heights".to_owned(),
            ));
        }
        let mut expected_height = Some(first.height);
        for (record, stored) in self.records.iter().zip(stored_block_hashes) {
            if expected_height != Some(record.block.height) {
                return Err(refused(format!(
                    "the run skips or repeats a height at height {}",
                    record.block.height.value()
                )));
            }
            if *stored != Some(record.block.hash) {
                return Err(refused(format!(
                    "the run was resolved on another chain at height {}",
                    record.block.height.value()
                )));
            }
            expected_height = record.block.height.next();
        }
        Ok(())
    }
}

/// One block's encoded spent-output record, as every storage engine stores
/// it: a row keyed by the block's height, and the chunks of its scripts
/// keyed by the height and the chunk index.
#[derive(Clone, Debug)]
pub struct EncodedSpentOutputRecord {
    block: BlockId,
    row: Vec<u8>,
    script_chunks: Vec<Vec<u8>>,
}

impl EncodedSpentOutputRecord {
    /// Returns the block the record describes.
    #[must_use]
    pub const fn block(&self) -> BlockId {
        self.block
    }

    /// Returns the encoded row.
    #[must_use]
    pub fn row(&self) -> &[u8] {
        &self.row
    }

    /// Returns the script chunks in chunk-index order.
    #[must_use]
    pub fn script_chunks(&self) -> &[Vec<u8>] {
        &self.script_chunks
    }

    fn len(&self) -> usize {
        self.row.len() + self.script_chunks.iter().map(Vec::len).sum::<usize>()
    }
}

/// Resolves the spent outputs of `range` from `source`, ending early after
/// the block that reaches the resolver's run size.
fn resolve_spent_output_run<S: SpentOutputSource>(
    source: &S,
    resolver: &mut SpentOutputResolver,
    range: BlockHeightRange,
) -> Result<SpentOutputRun, S::Error> {
    let block_count =
        u64::from(range.end.value()).saturating_sub(u64::from(range.start.value())) + 1;
    if range.start > range.end || block_count > u64::from(MAX_SPENT_OUTPUT_RUN_BLOCKS) {
        return Err(CanonicalStoreError::SpentOutputCommitRefused {
            reason: format!(
                "a spent-output run must span 1 to {MAX_SPENT_OUTPUT_RUN_BLOCKS} blocks, not {}..={}",
                range.start.value(),
                range.end.value()
            ),
        }
        .into());
    }
    let mut blocks = Vec::new();
    let mut transaction_bytes = 0_u64;
    let mut inputs = 0_usize;
    let max_run_bytes = resolver.max_run_bytes;
    let planned = resolver.planned_range(range);
    let stopping = &*resolver;
    source.visit_blocks_in_range(planned, &mut |block| {
        transaction_bytes = transaction_bytes.saturating_add(block_transaction_bytes(&block));
        inputs = inputs.saturating_add(block_spent_outpoints(&block).count());
        blocks.push(block);
        if inputs >= RUN_INPUTS
            || transaction_bytes >= max_run_bytes
            || stopping.stop_at_checkpoint()
        {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })?;
    let Some(first) = blocks.first() else {
        return Ok(SpentOutputRun {
            records: Vec::new(),
            counts: SpentOutputResolutionCounts::default(),
        });
    };
    resolver.connect(first);
    let mut counts = SpentOutputResolutionCounts::default();
    let mut lookup = CreatingBlockLookup {
        source,
        history_complete: source.first_retained_height() <= GENESIS_COMPLETE_FIRST_HEIGHT,
        stopping: resolver,
        later: LaterSpends::new(&blocks),
    };
    let (records, run_bytes) = encode_run_records(
        resolver,
        &blocks,
        &mut |missing, found, counts| lookup.read(missing, found, counts),
        &mut counts,
    )?;
    blocks.truncate(records.len());
    if !records.is_empty() {
        // A byte limit or cancellation can leave scanned blocks unencoded.
        let encoded_inputs =
            counts.in_run + counts.from_cache + counts.from_canonical + counts.below_retained_floor;
        resolver.run_inputs_per_block =
            usize::try_from(encoded_inputs).unwrap_or(usize::MAX) / records.len();
        resolver.run_bytes_per_block = u64::try_from(records.len())
            .ok()
            .map(|count| run_bytes / count);
    }
    resolver.learn(&blocks);
    Ok(SpentOutputRun { records, counts })
}

fn block_transaction_bytes(block: &CanonicalBlockFacts) -> u64 {
    block
        .transactions
        .iter()
        .map(|transaction| u64::from(transaction.public_facts.size_bytes))
        .sum()
}

/// What a lookup found for one spent outpoint.
enum FoundOutput {
    Resolved(SpentOutput, ResolvedFrom),
    BelowRetainedFloor,
}

/// Where a lookup resolved a spent output.
#[derive(Clone, Copy)]
enum ResolvedFrom {
    Run,
    Cache,
    Canonical,
}

/// Reads outputs the run neither created nor kept into the found map, or
/// breaks when the resolver stops before it found them all.
type ReadMissing<'read, E> = dyn FnMut(
        &[TransparentOutPoint],
        &mut HashMap<TransparentOutPoint, FoundOutput>,
        &mut SpentOutputResolutionCounts,
    ) -> Result<ControlFlow<()>, E>
    + 'read;

/// Encodes the records of `blocks` in order through the block that reaches
/// the resolver's run size.
///
/// Spends resolve in batches of about [`RESOLVE_BATCH_INPUTS`] inputs. The
/// returned size counts the transactions and records of the encoded blocks,
/// and `counts` counts only their entries, so the spends of a batch's blocks
/// past the run's end count in the run that encodes them.
fn encode_run_records<E: From<CanonicalStoreError>>(
    resolver: &SpentOutputResolver,
    blocks: &[CanonicalBlockFacts],
    read_missing: &mut ReadMissing<'_, E>,
    counts: &mut SpentOutputResolutionCounts,
) -> Result<(Vec<EncodedSpentOutputRecord>, u64), E> {
    let created = outputs_created_for_run(resolver, blocks);
    let mut records = Vec::with_capacity(blocks.len());
    let mut run_bytes = 0_u64;
    let mut rest = blocks;
    while !rest.is_empty() {
        resolver.pace();
        if !records.is_empty() && resolver.stop_requested() {
            break;
        }
        let (batch, after) = rest.split_at(resolve_batch_len(rest).clamp(1, rest.len()));
        rest = after;
        let Some(found) = find_spent_outputs(resolver, &created, batch, read_missing, counts)?
        else {
            break;
        };
        for block in batch {
            resolver.pace();
            let record = encode_block_record(block, &found, counts)?;
            run_bytes = run_bytes
                .saturating_add(block_transaction_bytes(block))
                .saturating_add(record.len() as u64);
            records.push(record);
            if run_bytes >= resolver.max_run_bytes {
                return Ok((records, run_bytes));
            }
        }
    }
    Ok((records, run_bytes))
}

/// Returns how many leading `blocks` one batch resolves: through the block
/// whose spends reach [`RESOLVE_BATCH_INPUTS`], or every block.
fn resolve_batch_len(blocks: &[CanonicalBlockFacts]) -> usize {
    let mut inputs = 0_usize;
    blocks
        .iter()
        .position(|block| {
            inputs = inputs.saturating_add(block_spent_outpoints(block).count());
            inputs >= RESOLVE_BATCH_INPUTS
        })
        .map_or(blocks.len(), |last| last + 1)
}

fn requested_outpoints(blocks: &[CanonicalBlockFacts]) -> HashSet<TransparentOutPoint> {
    // The flattened iterator has no lower size bound. Count the input
    // slices first so a dense run does not rehash every outpoint as it grows.
    let inputs = blocks
        .iter()
        .map(|block| block_spent_outpoints(block).count())
        .sum();
    let mut requested = HashSet::with_capacity(inputs);
    requested.extend(
        blocks
            .iter()
            .flat_map(block_spent_outpoints)
            .map(|(outpoint, _)| outpoint),
    );
    requested
}

/// Locates each output `blocks` create that one of them spends, without
/// copying its lock, pacing after each block.
fn outputs_created_for_run<'blocks>(
    resolver: &SpentOutputResolver,
    blocks: &'blocks [CanonicalBlockFacts],
) -> HashMap<TransparentOutPoint, (BlockHeight, &'blocks TransparentOutputFact)> {
    let requested = requested_outpoints(blocks);
    let mut created = HashMap::new();
    for block in blocks {
        resolver.pace();
        for transaction in &block.transactions {
            let transaction_id = transaction.public_facts.transaction_id;
            for output in &transaction.transparent_outputs {
                let outpoint = TransparentOutPoint::new(transaction_id, output.output_index);
                if requested.contains(&outpoint) {
                    created.insert(outpoint, (block.block_header.height, output));
                }
            }
        }
    }
    created
}

fn find_spent_outputs<E>(
    resolver: &SpentOutputResolver,
    created: &HashMap<TransparentOutPoint, (BlockHeight, &TransparentOutputFact)>,
    batch: &[CanonicalBlockFacts],
    read_missing: &mut ReadMissing<'_, E>,
    counts: &mut SpentOutputResolutionCounts,
) -> Result<Option<HashMap<TransparentOutPoint, FoundOutput>>, E> {
    let requested = requested_outpoints(batch);
    let mut found = HashMap::with_capacity(requested.len());
    let mut missing = Vec::new();
    for outpoint in requested {
        if let Some((created_height, output)) = created.get(&outpoint) {
            let output = SpentOutput {
                value_zat: output.value_zat,
                lock: output.lock.clone(),
                created_height: *created_height,
            };
            found.insert(outpoint, FoundOutput::Resolved(output, ResolvedFrom::Run));
        } else if let Some(output) = resolver.outputs.get(&outpoint) {
            found.insert(
                outpoint,
                FoundOutput::Resolved(output.clone(), ResolvedFrom::Cache),
            );
        } else {
            missing.push(outpoint);
        }
    }
    if !missing.is_empty() && read_missing(&missing, &mut found, counts)?.is_break() {
        return Ok(None);
    }
    Ok(Some(found))
}

/// A creating block may also answer spends in later batches of this run.
/// Never hold the block itself or fetch one ahead of its first request.
#[derive(Default)]
struct LaterSpends {
    requested: HashMap<TransactionId, Vec<u32>>,
    ready: HashMap<TransparentOutPoint, (BlockHash, u32, SpentOutput)>,
}

impl LaterSpends {
    fn new(blocks: &[CanonicalBlockFacts]) -> Self {
        let mut later = Self::default();
        let after = &blocks[resolve_batch_len(blocks)..];
        for (outpoint, _) in after
            .iter()
            .flat_map(block_spent_outpoints)
            .take(RUN_INPUTS - RESOLVE_BATCH_INPUTS)
        {
            later
                .requested
                .entry(outpoint.transaction_id)
                .or_default()
                .push(outpoint.output_index);
        }
        later
    }

    fn remember(
        &mut self,
        block: &CanonicalBlockFacts,
        found: &HashMap<TransparentOutPoint, FoundOutput>,
    ) {
        if self.requested.is_empty() {
            return;
        }
        for (transaction, position) in block.transactions.iter().zip(0_u32..) {
            let id = transaction.public_facts.transaction_id;
            let Some(indices) = self.requested.remove(&id) else {
                continue;
            };
            for index in indices {
                let outpoint = TransparentOutPoint::new(id, index);
                if found.contains_key(&outpoint) {
                    continue;
                }
                let Some(fact) = transaction.transparent_outputs.get(index as usize) else {
                    continue;
                };
                if fact.output_index != index
                    || script_len(&fact.lock) > CACHED_SCRIPT_BYTES_PER_OUTPUT
                {
                    continue;
                }
                let output = SpentOutput {
                    value_zat: fact.value_zat,
                    lock: fact.lock.clone(),
                    created_height: block.block_header.height,
                };
                self.ready
                    .insert(outpoint, (block.block_header.block_hash, position, output));
            }
        }
    }

    fn take(
        &mut self,
        outpoint: TransparentOutPoint,
        location: TransactionLocation,
    ) -> Option<SpentOutput> {
        let (hash, position, output) = self.ready.remove(&outpoint)?;
        let same_block =
            output.created_height == location.block_height && hash == location.block_hash;
        (same_block
            && outpoint.transaction_id == location.transaction_id
            && position == location.tx_index_in_block)
            .then_some(output)
    }
}

/// Reads outputs from the blocks that created them, for one run.
struct CreatingBlockLookup<'run, S> {
    source: &'run S,
    history_complete: bool,
    stopping: &'run SpentOutputResolver,
    later: LaterSpends,
}

impl<S: SpentOutputSource> CreatingBlockLookup<'_, S> {
    /// Locates `transaction_ids` as many at a time as the source bounds a
    /// read to, or returns `None` once the resolver stops between reads.
    fn locate(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Option<Vec<Option<TransactionLocation>>>, S::Error> {
        let read_ids = self
            .source
            .transaction_location_read_ids()
            .map_or(usize::MAX, NonZeroUsize::get);
        let mut locations = Vec::with_capacity(transaction_ids.len());
        for transaction_ids in transaction_ids.chunks(read_ids) {
            if self.stopping.stop_at_checkpoint() {
                return Ok(None);
            }
            locations.extend(self.source.transaction_locations(transaction_ids)?);
        }
        Ok(Some(locations))
    }

    /// Reads each of `missing` from the block that created it, locating
    /// transactions as many at a time as the source allows and reading a few
    /// blocks at a time, and breaks before the next read once the resolver
    /// stops.
    fn read(
        &mut self,
        missing: &[TransparentOutPoint],
        found: &mut HashMap<TransparentOutPoint, FoundOutput>,
        counts: &mut SpentOutputResolutionCounts,
    ) -> Result<ControlFlow<()>, S::Error> {
        let mut by_transaction = BTreeMap::<TransactionId, Vec<TransparentOutPoint>>::new();
        for outpoint in missing {
            by_transaction
                .entry(outpoint.transaction_id)
                .or_default()
                .push(*outpoint);
        }
        let transaction_ids = by_transaction.keys().copied().collect::<Vec<_>>();
        let Some(locations) = self.locate(&transaction_ids)? else {
            return Ok(ControlFlow::Break(()));
        };
        let mut by_height = BTreeMap::<BlockHeight, Vec<(TransparentOutPoint, u32)>>::new();
        for ((_, mut outpoints), location) in by_transaction.into_iter().zip(locations) {
            let Some(location) = location else {
                if self.history_complete {
                    return Err(unresolved(
                        outpoints[0],
                        "no retained transaction created the spent output",
                    )
                    .into());
                }
                for outpoint in outpoints {
                    found.insert(outpoint, FoundOutput::BelowRetainedFloor);
                }
                continue;
            };
            if !self.later.ready.is_empty() {
                outpoints.retain(|&outpoint| {
                    let Some(output) = self.later.take(outpoint, location) else {
                        return true;
                    };
                    found.insert(
                        outpoint,
                        FoundOutput::Resolved(output, ResolvedFrom::Canonical),
                    );
                    false
                });
            }
            if !outpoints.is_empty() {
                by_height.entry(location.block_height).or_default().extend(
                    outpoints
                        .into_iter()
                        .map(|outpoint| (outpoint, location.tx_index_in_block)),
                );
            }
        }
        let heights = by_height.keys().copied().collect::<Vec<_>>();
        let by_height = by_height.into_values().collect::<Vec<_>>();
        for (heights, by_height) in heights
            .chunks(CREATING_BLOCK_READ_HEIGHTS)
            .zip(by_height.chunks(CREATING_BLOCK_READ_HEIGHTS))
        {
            if self.stopping.stop_at_checkpoint() {
                return Ok(ControlFlow::Break(()));
            }
            counts.creating_block_reads += heights.len() as u64;
            self.source
                .visit_blocks_at_heights(heights, &mut |index, block| {
                    self.stopping.pace();
                    let Some(outpoints) = by_height.get(index) else {
                        return Ok(());
                    };
                    let Some(&(first, _)) = outpoints.first() else {
                        return Ok(());
                    };
                    let block = block
                        .ok_or_else(|| unresolved(first, "the creating block is not retained"))?;
                    for (outpoint, tx_index_in_block) in outpoints {
                        let output = created_output(block, *outpoint, *tx_index_in_block)?;
                        found.insert(
                            *outpoint,
                            FoundOutput::Resolved(output, ResolvedFrom::Canonical),
                        );
                    }
                    self.later.remember(block, found);
                    Ok(())
                })?;
        }
        Ok(ControlFlow::Continue(()))
    }
}

fn created_output(
    block: &CanonicalBlockFacts,
    outpoint: TransparentOutPoint,
    tx_index_in_block: u32,
) -> Result<SpentOutput, CanonicalStoreError> {
    let transaction = usize::try_from(tx_index_in_block)
        .ok()
        .and_then(|index| block.transactions.get(index))
        .filter(|transaction| transaction.public_facts.transaction_id == outpoint.transaction_id)
        .ok_or_else(|| unresolved(outpoint, "the creating block lacks the located transaction"))?;
    let outputs = &transaction.transparent_outputs;
    let matches = |output: &&TransparentOutputFact| output.output_index == outpoint.output_index;
    let output = usize::try_from(outpoint.output_index)
        .ok()
        .and_then(|index| outputs.get(index))
        .filter(matches)
        .or_else(|| outputs.iter().find(matches))
        .ok_or_else(|| unresolved(outpoint, "the creating transaction has no such output"))?;
    Ok(SpentOutput {
        value_zat: output.value_zat,
        lock: output.lock.clone(),
        created_height: block.block_header.height,
    })
}

const fn unresolved(outpoint: TransparentOutPoint, reason: &'static str) -> CanonicalStoreError {
    CanonicalStoreError::SpentOutputUnresolved { outpoint, reason }
}

/// Encodes `block`'s record from the outputs `found` holds, counting where
/// each entry was resolved.
fn encode_block_record(
    block: &CanonicalBlockFacts,
    found: &HashMap<TransparentOutPoint, FoundOutput>,
    counts: &mut SpentOutputResolutionCounts,
) -> Result<EncodedSpentOutputRecord, CanonicalStoreError> {
    let refused = |reason: &str| CanonicalStoreError::SpentOutputCommitRefused {
        reason: reason.to_owned(),
    };
    let spent = block_spent_outpoints(block).collect::<Vec<_>>();
    let count = u32::try_from(spent.len())
        .map_err(|_| refused("a block spends more than u32::MAX outputs"))?;
    let mut entries = Vec::with_capacity(spent.len() * 18);
    let mut scripts = ScriptChunks::default();
    for (outpoint, input_kind) in spent {
        match found.get(&outpoint) {
            Some(FoundOutput::Resolved(output, resolved_from)) => {
                // An input may spend an output of an earlier transaction in its
                // own block, never one of a later block.
                if output.created_height > block.block_header.height {
                    return Err(unresolved(
                        outpoint,
                        "the spent output was created above its spending block",
                    ));
                }
                input_kind
                    .check_spend(output.lock.spending_input_kind())
                    .map_err(|mismatch| unresolved(outpoint, mismatch.reason()))?;
                entries.push(ENTRY_RESOLVED);
                entries.extend_from_slice(&output.value_zat.to_be_bytes());
                entries.extend_from_slice(&output.created_height.value().to_be_bytes());
                encode_lock(&mut entries, &mut scripts, &output.lock)?;
                match resolved_from {
                    ResolvedFrom::Run => counts.in_run += 1,
                    ResolvedFrom::Cache => counts.from_cache += 1,
                    ResolvedFrom::Canonical => counts.from_canonical += 1,
                }
            }
            Some(FoundOutput::BelowRetainedFloor) => {
                entries.push(ENTRY_BELOW_RETAINED_FLOOR);
                counts.below_retained_floor += 1;
            }
            None => return Err(unresolved(outpoint, "the lookup returned no output")),
        }
    }
    let script_chunks = scripts.finish();
    let chunk_count = u32::try_from(script_chunks.len())
        .map_err(|_| refused("a block's scripts fill more than u32::MAX chunks"))?;
    let mut row = Vec::with_capacity(ROW_HEADER_LEN + entries.len());
    row.push(SPENT_OUTPUT_ROW_FORMAT);
    row.extend_from_slice(&block.block_header.block_hash.as_bytes());
    row.extend_from_slice(&count.to_be_bytes());
    row.extend_from_slice(&chunk_count.to_be_bytes());
    row.extend_from_slice(&entries);
    Ok(EncodedSpentOutputRecord {
        block: block_id(block),
        row,
        script_chunks,
    })
}

/// Writes `lock` into a row's entries, with a script's bytes in `scripts`.
fn encode_lock(
    entries: &mut Vec<u8>,
    scripts: &mut ScriptChunks,
    lock: &TransparentLock,
) -> Result<(), CanonicalStoreError> {
    match lock {
        TransparentLock::Script { script_pub_key } => {
            let len = u32::try_from(script_pub_key.len()).map_err(|_| {
                CanonicalStoreError::SpentOutputCommitRefused {
                    reason: "a spent output script exceeds u32::MAX bytes".to_owned(),
                }
            })?;
            entries.push(LOCK_SCRIPT);
            entries.extend_from_slice(&len.to_be_bytes());
            scripts.push(script_pub_key);
        }
        TransparentLock::PostQuantum {
            format,
            scheme,
            commitment,
        } => {
            entries.push(LOCK_POST_QUANTUM);
            entries.push(*format);
            entries.push(*scheme);
            entries.extend_from_slice(commitment);
        }
    }
    Ok(())
}

/// Packs a row's scripts into chunks, each ending after the script that
/// brings it to [`SCRIPT_CHUNK_BYTES`].
#[derive(Default)]
struct ScriptChunks {
    chunks: Vec<Vec<u8>>,
    open: Vec<u8>,
}

impl ScriptChunks {
    fn push(&mut self, script: &[u8]) {
        self.open.extend_from_slice(script);
        if self.open.len() >= SCRIPT_CHUNK_BYTES {
            self.chunks.push(std::mem::take(&mut self.open));
        }
    }

    fn finish(mut self) -> Vec<Vec<u8>> {
        if !self.open.is_empty() {
            self.chunks.push(self.open);
        }
        self.chunks
    }
}

/// Locates scripts in the chunks [`ScriptChunks`] packs, from their lengths
/// in row order.
#[derive(Default)]
struct ScriptCursor {
    chunk: u32,
    filled: usize,
}

impl ScriptCursor {
    /// Returns the chunk index and offset of the next script, `len` bytes
    /// long.
    fn place(&mut self, len: usize) -> (u32, usize) {
        let at = (self.chunk, self.filled);
        self.filled = self.filled.saturating_add(len);
        if self.filled >= SCRIPT_CHUNK_BYTES {
            self.chunk = self.chunk.saturating_add(1);
            self.filled = 0;
        }
        at
    }

    /// Returns how many chunks the scripts placed so far fill.
    fn chunks(&self) -> u32 {
        self.chunk.saturating_add(u32::from(self.filled > 0))
    }
}

/// The key of a block's script chunk: the height, then the chunk index,
/// both big-endian.
fn script_chunk_key(height: BlockHeight, index: u32) -> [u8; 8] {
    let mut key = [0; 8];
    let (height_bytes, index_bytes) = key.split_at_mut(4);
    height_bytes.copy_from_slice(&encode_block_position(height));
    index_bytes.copy_from_slice(&index.to_be_bytes());
    key
}

/// One decoded row: the block it records, how many script chunks hold its
/// scripts, and per entry the recorded output or `None` for an output
/// created below the retained history.
#[derive(Clone, Debug, Eq, PartialEq)]
struct DecodedRow {
    block: BlockId,
    script_chunks: u32,
    entries: Vec<Option<RecordedOutput>>,
}

/// A resolved entry as its row records it.
#[derive(Clone, Debug, Eq, PartialEq)]
struct RecordedOutput {
    value_zat: u64,
    created_height: BlockHeight,
    lock: RecordedLock,
}

/// A recorded lock: a script, whose bytes are in the block's script chunks,
/// or a post-quantum lock.
#[derive(Clone, Debug, Eq, PartialEq)]
enum RecordedLock {
    Script {
        len: usize,
    },
    PostQuantum {
        format: u8,
        scheme: u8,
        commitment: [u8; 32],
    },
}

fn decode_row(height: BlockHeight, row: &[u8]) -> Result<DecodedRow, CanonicalStoreError> {
    let invalid = |reason: &str| CanonicalStoreError::SpentOutputRecordInvalid {
        height,
        reason: reason.to_owned(),
    };
    let mut cursor = row;
    if take(&mut cursor, 1).map_err(invalid)? != [SPENT_OUTPUT_ROW_FORMAT] {
        return Err(invalid("unsupported row format"));
    }
    let block_hash = take_array::<32>(&mut cursor).map_err(invalid)?;
    let count = u32::from_be_bytes(take_array::<4>(&mut cursor).map_err(invalid)?);
    let script_chunks = u32::from_be_bytes(take_array::<4>(&mut cursor).map_err(invalid)?);
    // Each entry takes at least one byte, so a count above the bytes left
    // cannot be honest and must not size an allocation.
    if usize::try_from(count).map_or(true, |count| count > cursor.len()) {
        return Err(invalid("entry count exceeds the row"));
    }
    let mut entries = Vec::with_capacity(usize::try_from(count).unwrap_or_default());
    let mut scripts = ScriptCursor::default();
    for _ in 0..count {
        let entry = decode_entry(&mut cursor, height).map_err(invalid)?;
        if let Some(RecordedOutput {
            lock: RecordedLock::Script { len },
            ..
        }) = &entry
        {
            scripts.place(*len);
        }
        entries.push(entry);
    }
    if !cursor.is_empty() {
        return Err(invalid("trailing bytes after the last entry"));
    }
    if scripts.chunks() != script_chunks {
        return Err(invalid("the script chunk count disagrees with the scripts"));
    }
    Ok(DecodedRow {
        block: BlockId::new(height, zinder_core::BlockHash::from_bytes(block_hash)),
        script_chunks,
        entries,
    })
}

fn decode_entry(
    cursor: &mut &[u8],
    height: BlockHeight,
) -> Result<Option<RecordedOutput>, &'static str> {
    match take_array::<1>(cursor)? {
        [ENTRY_BELOW_RETAINED_FLOOR] => Ok(None),
        [ENTRY_RESOLVED] => {
            let value_zat = u64::from_be_bytes(take_array::<8>(cursor)?);
            let created_height = BlockHeight::new(u32::from_be_bytes(take_array::<4>(cursor)?));
            if created_height > height {
                return Err("a spent output was created above its spending block");
            }
            Ok(Some(RecordedOutput {
                value_zat,
                created_height,
                lock: decode_lock(cursor)?,
            }))
        }
        _ => Err("unknown entry kind"),
    }
}

fn decode_lock(cursor: &mut &[u8]) -> Result<RecordedLock, &'static str> {
    match take_array::<1>(cursor)? {
        [LOCK_SCRIPT] => {
            let len = u32::from_be_bytes(take_array::<4>(cursor)?);
            Ok(RecordedLock::Script {
                len: usize::try_from(len).map_err(|_| "script length exceeds usize")?,
            })
        }
        [LOCK_POST_QUANTUM] => {
            let [format, scheme] = take_array::<2>(cursor)?;
            Ok(RecordedLock::PostQuantum {
                format,
                scheme,
                commitment: take_array::<32>(cursor)?,
            })
        }
        _ => Err("unknown lock kind"),
    }
}

fn take<'row>(cursor: &mut &'row [u8], len: usize) -> Result<&'row [u8], &'static str> {
    if cursor.len() < len {
        return Err("row ends inside an entry");
    }
    let (taken, rest) = cursor.split_at(len);
    *cursor = rest;
    Ok(taken)
}

fn take_array<const LEN: usize>(cursor: &mut &[u8]) -> Result<[u8; LEN], &'static str> {
    let mut bytes = [0_u8; LEN];
    bytes.copy_from_slice(take(cursor, LEN)?);
    Ok(bytes)
}

/// A recorded lock as a read finds it: a script borrowed from its chunk, or
/// a post-quantum lock.
#[derive(Clone, Copy)]
enum LockView<'chunk> {
    Script(&'chunk [u8]),
    PostQuantum {
        format: u8,
        scheme: u8,
        commitment: &'chunk [u8; 32],
    },
}

/// Copies a found lock out of its chunk.
fn owned_lock(view: LockView<'_>) -> TransparentLock {
    match view {
        LockView::Script(script) => TransparentLock::script(script),
        LockView::PostQuantum {
            format,
            scheme,
            commitment,
        } => TransparentLock::PostQuantum {
            format,
            scheme,
            commitment: *commitment,
        },
    }
}

/// Hashes a found lock where it lies.
fn lock_hash(view: LockView<'_>) -> TransparentLockHash {
    match view {
        LockView::Script(script) => TransparentLockHash::of_script_pub_key(script),
        LockView::PostQuantum {
            format,
            scheme,
            commitment,
        } => TransparentLockHash::of_post_quantum(format, scheme, commitment),
    }
}

/// Returns what `view` makes of the lock of each of `row`'s entries, taking
/// scripts from the chunks `chunk_at` returns by index while the scripts so
/// far fit `max_script_bytes`.
///
/// A read holds one chunk at a time. From the first script that does not
/// fit, every script reads as `None`, and no later chunk is read.
/// Post-quantum locks always read, and an entry below the retained history
/// reads as `None`.
fn locate_locks<C: AsRef<[u8]>, T>(
    row: &DecodedRow,
    max_script_bytes: u64,
    mut chunk_at: impl FnMut(u32) -> Result<Option<C>, CanonicalStoreError>,
    mut view: impl FnMut(LockView<'_>) -> T,
) -> Result<Vec<Option<T>>, CanonicalStoreError> {
    let invalid = |reason: &str| CanonicalStoreError::SpentOutputRecordInvalid {
        height: row.block.height,
        reason: reason.to_owned(),
    };
    let mut cursor = ScriptCursor::default();
    let mut remaining = max_script_bytes;
    let mut budget_ended = false;
    let mut chunk: Option<(u32, C)> = None;
    let mut locks = Vec::with_capacity(row.entries.len());
    for entry in &row.entries {
        let lock = match entry.as_ref().map(|entry| &entry.lock) {
            None => None,
            Some(RecordedLock::PostQuantum {
                format,
                scheme,
                commitment,
            }) => Some(view(LockView::PostQuantum {
                format: *format,
                scheme: *scheme,
                commitment,
            })),
            Some(RecordedLock::Script { len }) => {
                let (index, offset) = cursor.place(*len);
                if budget_ended || *len as u64 > remaining {
                    budget_ended = true;
                    None
                } else {
                    remaining -= *len as u64;
                    if *len > 0 && chunk.as_ref().is_none_or(|(held, _)| *held != index) {
                        let bytes =
                            chunk_at(index)?.ok_or_else(|| invalid("a script chunk is missing"))?;
                        chunk = Some((index, bytes));
                    }
                    let script = match &chunk {
                        _ if *len == 0 => &[][..],
                        Some((_, bytes)) => offset
                            .checked_add(*len)
                            .and_then(|end| bytes.as_ref().get(offset..end))
                            .ok_or_else(|| invalid("a script chunk ends inside a script"))?,
                        None => return Err(invalid("a script chunk is missing")),
                    };
                    Some(view(LockView::Script(script)))
                }
            }
        };
        locks.push(lock);
    }
    Ok(locks)
}

/// Reads a store's script chunks by height and chunk index.
struct ScriptChunkReader<'db, S> {
    store: &'db S,
    db: &'db DB,
    family: Arc<BoundColumnFamily<'db>>,
}

impl<'db, S: CanonicalServingRead> ScriptChunkReader<'db, S> {
    fn open(store: &'db S) -> Result<Self, CanonicalStoreError> {
        let db = &store.serving_open().db;
        Ok(Self {
            store,
            db,
            family: column_family(db, BLOCK_SPENT_OUTPUT_SCRIPTS_COLUMN_FAMILY)?,
        })
    }

    fn chunk(
        &self,
        height: BlockHeight,
        index: u32,
    ) -> Result<Option<DBPinnableSlice<'db>>, CanonicalStoreError> {
        let read_options = self
            .store
            .serving_read_options(store_access::cached_read_options());
        self.db
            .get_pinned_cf_opt(&self.family, script_chunk_key(height, index), &read_options)
            .map_err(|source| CanonicalStoreError::RocksDbOperation {
                operation: "spent-output script chunk read",
                source,
            })
    }
}

const fn block_id(block: &CanonicalBlockFacts) -> BlockId {
    BlockId::new(block.block_header.height, block.block_header.block_hash)
}

/// Returns the highest recorded height, or `None` when nothing is recorded.
pub(super) fn read_recorded_through(
    store: &impl CanonicalServingRead,
) -> Result<Option<BlockHeight>, CanonicalStoreError> {
    let db = &store.serving_open().db;
    let family = column_family(db, BLOCK_SPENT_OUTPUTS_COLUMN_FAMILY)?;
    let read_options = store.serving_read_options(store_access::uncached_bounded_read_options());
    // A raw iterator reads the last key without copying its row.
    let mut rows = db.raw_iterator_cf_opt(&family, read_options);
    rows.seek_to_last();
    rows.status()
        .map_err(|source| CanonicalStoreError::RocksDbOperation {
            operation: "spent-output recorded height read",
            source,
        })?;
    let Some(key) = rows.key() else {
        return Ok(None);
    };
    let recorded = decode_height_key_ascending(key).map_err(|_| {
        CanonicalStoreError::SpentOutputRecordInvalid {
            height: BlockHeight::new(0),
            reason: "a spent-output key is not a height".to_owned(),
        }
    })?;
    if let Some(tip) = store.serving_visible_tip_limit()
        && recorded > tip
    {
        return Ok(Some(tip));
    }
    Ok(Some(recorded))
}

/// Returns the next run of visible blocks above the recorded heights, at
/// most [`MAX_SPENT_OUTPUT_RUN_BLOCKS`] long, or `None` when every visible
/// block is recorded.
pub(super) fn next_unrecorded_range(
    store: &impl CanonicalServingRead,
) -> Result<Option<BlockHeightRange>, CanonicalStoreError> {
    let ready = store.serving_ready_evidence();
    Ok(next_spent_output_run_range(
        read_recorded_through(store)?,
        ready.first_retained_block.height,
        ready.visible_tip.height,
    ))
}

/// Returns the next run of blocks to record on a store that retains blocks
/// from `first_retained`, records spent outputs through `recorded_through`,
/// and shows `visible_tip`.
///
/// The run starts where [`spent_output_run_start`] says and spans at most
/// [`MAX_SPENT_OUTPUT_RUN_BLOCKS`] blocks through the visible tip. It is
/// `None` when every visible block is recorded.
#[must_use]
pub fn next_spent_output_run_range(
    recorded_through: Option<BlockHeight>,
    first_retained: BlockHeight,
    visible_tip: BlockHeight,
) -> Option<BlockHeightRange> {
    spent_output_run_start(recorded_through, first_retained)
        .and_then(|start| run_range(start, visible_tip))
}

/// Returns the height the next recorded run starts at: right above
/// `recorded_through`, or `first_retained` when nothing is recorded.
///
/// It is `None` only when the recorded heights reach the highest height.
#[must_use]
pub fn spent_output_run_start(
    recorded_through: Option<BlockHeight>,
    first_retained: BlockHeight,
) -> Option<BlockHeight> {
    recorded_through.map_or(Some(first_retained), BlockHeight::next)
}

/// Returns the run of at most [`MAX_SPENT_OUTPUT_RUN_BLOCKS`] blocks from
/// `start` through `visible`, or `None` when `start` is above `visible`.
fn run_range(start: BlockHeight, visible: BlockHeight) -> Option<BlockHeightRange> {
    (start <= visible).then(|| {
        let end = start
            .value()
            .saturating_add(MAX_SPENT_OUTPUT_RUN_BLOCKS - 1)
            .min(visible.value());
        BlockHeightRange::inclusive(start, BlockHeight::new(end))
    })
}

/// Reads the rows at `heights`, in request order.
fn read_rows(
    store: &impl CanonicalServingRead,
    heights: &[BlockHeight],
) -> Result<Vec<Option<DecodedRow>>, CanonicalStoreError> {
    let db = &store.serving_open().db;
    let family = column_family(db, BLOCK_SPENT_OUTPUTS_COLUMN_FAMILY)?;
    let keys = heights
        .iter()
        .copied()
        .map(encode_block_position)
        .collect::<Vec<_>>();
    let read_options = store.serving_read_options(store_access::cached_read_options());
    db.batched_multi_get_cf_slice_opt(
        &family,
        keys.iter().map(<[u8; 4]>::as_slice),
        false,
        &read_options,
    )
    .into_iter()
    .zip(heights)
    .map(|(row, height)| {
        row.map_err(|source| CanonicalStoreError::RocksDbOperation {
            operation: "spent-output row read",
            source,
        })?
        .map(|row| decode_row(*height, &row))
        .transpose()
    })
    .collect()
}

/// Returns the keys of the script chunks recorded for `height`, for a
/// replacement that deletes the height's record.
pub(super) fn recorded_script_chunk_keys(
    store: &impl CanonicalServingRead,
    height: BlockHeight,
) -> Result<Vec<[u8; 8]>, CanonicalStoreError> {
    let script_chunks = read_rows(store, &[height])?
        .pop()
        .flatten()
        .map_or(0, |row| row.script_chunks);
    Ok((0..script_chunks)
        .map(|index| script_chunk_key(height, index))
        .collect())
}

/// Pairs a row checked against `block` with the block's outpoints and the
/// entries' lock hashes, failing on an output created below the retained
/// history.
fn resolved_outputs(
    block: &CanonicalBlockFacts,
    row: DecodedRow,
    lock_hashes: Vec<Option<TransparentLockHash>>,
) -> Result<Vec<HashedSpentOutput>, CanonicalStoreError> {
    let height = row.block.height;
    row.entries
        .into_iter()
        .zip(lock_hashes)
        .zip(block_spent_outpoints(block))
        .map(|((entry, lock_hash), (outpoint, _))| {
            entry
                .zip(lock_hash)
                .map(|(entry, lock_hash)| HashedSpentOutput {
                    value_zat: entry.value_zat,
                    lock_hash,
                    created_height: entry.created_height,
                })
                .ok_or(CanonicalStoreError::SpentOutputBelowRetainedFloor { height, outpoint })
        })
        .collect()
}

/// Reads `range` with every input's spent output.
pub(super) fn read_resolved_block_facts_in_range(
    store: &impl CanonicalServingRead,
    range: BlockHeightRange,
) -> Result<Vec<ResolvedBlockFacts>, CanonicalStoreError> {
    let mut blocks = Vec::new();
    visit_resolved_block_facts_in_range(store, range, |block| {
        blocks.push(block);
        Ok::<_, CanonicalStoreError>(())
    })?;
    Ok(blocks)
}

/// Visits `range` in height order, each block with every input's spent
/// output, reading one block's record at a time.
pub(super) fn visit_resolved_block_facts_in_range<E: From<CanonicalStoreError>>(
    store: &impl CanonicalServingRead,
    range: BlockHeightRange,
    mut visitor: impl FnMut(ResolvedBlockFacts) -> Result<(), E>,
) -> Result<(), E> {
    let ready = store.serving_ready_evidence();
    let scan = CanonicalReplayRangeScan::new_with_snapshot(
        store.serving_context(),
        &ready,
        range,
        store.serving_snapshot(),
    )?
    .with_settled_batch_blocks(SPENT_OUTPUT_READ_BATCH_BLOCKS);
    for replay in scan {
        let block = replay?.into_facts();
        let height = block.block_header.height;
        let row = read_rows(store, &[height])?
            .pop()
            .flatten()
            .ok_or(CanonicalStoreError::SpentOutputsNotRecorded { height })?;
        visitor(resolve_block(store, block, row)?)?;
    }
    Ok(())
}

fn resolve_block(
    store: &impl CanonicalServingRead,
    block: CanonicalBlockFacts,
    row: DecodedRow,
) -> Result<ResolvedBlockFacts, CanonicalStoreError> {
    let height = block.block_header.height;
    check_row_spends(&block, &row)?;
    let chunks = ScriptChunkReader::open(store)?;
    // Each script is hashed in the chunk that holds it, so a block that
    // spends many long scripts holds one chunk at a time, never all of them.
    let lock_hashes = locate_locks(
        &row,
        u64::MAX,
        |index| chunks.chunk(height, index),
        lock_hash,
    )?;
    let recorded = row.block;
    let spent_outputs = resolved_outputs(&block, row, lock_hashes)?;
    ResolvedBlockFacts::new(block, recorded, spent_outputs).map_err(|error| {
        CanonicalStoreError::SpentOutputRecordInvalid {
            height,
            reason: error.to_string(),
        }
    })
}

/// Checks that `row` records `block` and lists one entry per outpoint it
/// spends.
fn check_row_spends(
    block: &CanonicalBlockFacts,
    row: &DecodedRow,
) -> Result<(), CanonicalStoreError> {
    let height = block.block_header.height;
    if row.block != block_id(block) {
        return Err(CanonicalStoreError::SpentOutputRecordInvalid {
            height,
            reason: "the row names another block than the store holds".to_owned(),
        });
    }
    let spent = block_spent_outpoints(block).count();
    if row.entries.len() != spent {
        return Err(CanonicalStoreError::SpentOutputRecordInvalid {
            height,
            reason: format!(
                "the row lists {} spent outputs but the block spends {spent}",
                row.entries.len()
            ),
        });
    }
    Ok(())
}

/// Reads the rows at `heights`, in request order, and checks each against
/// the block header the store holds at its height, as
/// [`SpentOutputRecordRow::complete_for`] checks it.
///
/// A height outside the retained visible chain or without a row reads as
/// `None`, and so does a row that records an output below the retained
/// history, because a reader cannot complete that block from the record.
fn read_complete_rows(
    store: &impl CanonicalServingRead,
    heights: &[BlockHeight],
) -> Result<Vec<Option<SpentOutputRecordRow>>, CanonicalStoreError> {
    let ready = store.serving_ready_evidence();
    let visible = ready.first_retained_block.height..=ready.visible_tip.height;
    let rows = read_rows(store, heights)?;
    let recorded_heights = heights
        .iter()
        .zip(&rows)
        .filter(|(height, row)| row.is_some() && visible.contains(*height))
        .map(|(height, _)| *height)
        .collect::<Vec<_>>();
    let mut headers = read_block_headers_at(store, &recorded_heights)?.into_iter();
    let mut complete = Vec::with_capacity(heights.len());
    for (height, row) in heights.iter().zip(rows) {
        // A row outside the retained visible chain belongs to no block a
        // reader can see.
        let Some(row) = row.filter(|_| visible.contains(height)) else {
            complete.push(None);
            continue;
        };
        let stored = headers.next().flatten().map(|header| header.block_hash);
        complete.push(SpentOutputRecordRow(row).complete_for(stored)?);
    }
    Ok(complete)
}

/// Reads the spent outputs recorded for each of `heights`, in request order,
/// as [`read_complete_rows`] reads them.
pub(super) fn read_block_spent_outputs_at_heights(
    store: &impl CanonicalServingRead,
    heights: &[BlockHeight],
) -> Result<Vec<Option<BlockSpentOutputs>>, CanonicalStoreError> {
    let chunks = ScriptChunkReader::open(store)?;
    read_complete_rows(store, heights)?
        .into_iter()
        .map(|row| {
            row.map(|row| {
                let height = row.block().height;
                row.into_spent_outputs(|index| chunks.chunk(height, index))
            })
            .transpose()
        })
        .collect()
}

/// Reads the spent outputs recorded for `height`, with their scripts only
/// while they fit `max_script_bytes`, as
/// [`BlockSpentOutputsWithinBudget`] describes.
///
/// The record reads as [`read_complete_rows`] reads it, and no script chunk
/// past the budget is read.
pub(super) fn read_block_spent_outputs_within_budget(
    store: &impl CanonicalServingRead,
    height: BlockHeight,
    max_script_bytes: u64,
) -> Result<Option<BlockSpentOutputsWithinBudget>, CanonicalStoreError> {
    let Some(row) = read_complete_rows(store, &[height])?.pop().flatten() else {
        return Ok(None);
    };
    let chunks = ScriptChunkReader::open(store)?;
    row.into_spent_outputs_within_budget(max_script_bytes, |index| chunks.chunk(height, index))
        .map(Some)
}

/// Reads the values of the outputs recorded for each of `heights`, in request
/// order, without reading their scripts.
///
/// Heights read as [`read_complete_rows`] reads them.
pub(super) fn read_block_spent_output_values_at_heights(
    store: &impl CanonicalServingRead,
    heights: &[BlockHeight],
) -> Result<Vec<Option<BlockSpentOutputValues>>, CanonicalStoreError> {
    read_complete_rows(store, heights)?
        .into_iter()
        .map(|row| row.map(SpentOutputRecordRow::into_values).transpose())
        .collect()
}

/// A stored spent-output row, decoded for reading.
///
/// Every storage engine reads its rows and script chunks through it, so a
/// record reads the same whatever engine stores it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SpentOutputRecordRow(DecodedRow);

impl SpentOutputRecordRow {
    /// Decodes the row a store holds at `height`.
    ///
    /// # Errors
    ///
    /// Fails with [`CanonicalStoreError::SpentOutputRecordInvalid`] when the
    /// row is damaged or comes from another row format.
    pub fn decode(height: BlockHeight, row: &[u8]) -> Result<Self, CanonicalStoreError> {
        decode_row(height, row).map(Self)
    }

    /// Returns the block the row records.
    #[must_use]
    pub const fn block(&self) -> BlockId {
        self.0.block
    }

    /// Returns how many script chunks hold the row's scripts.
    #[must_use]
    pub const fn script_chunk_count(&self) -> u32 {
        self.0.script_chunks
    }

    /// Checks the row against `stored_block_hash`, the hash of the block the
    /// store holds at the row's height, and returns the row when a reader
    /// can complete its block from it.
    ///
    /// A row that records an output created below the retained history reads
    /// as `None`.
    ///
    /// # Errors
    ///
    /// Fails with [`CanonicalStoreError::SpentOutputRecordInvalid`] when the
    /// store holds no block at the row's height, or holds another block than
    /// the row names.
    pub fn complete_for(
        self,
        stored_block_hash: Option<BlockHash>,
    ) -> Result<Option<Self>, CanonicalStoreError> {
        let stored = stored_block_hash
            .ok_or_else(|| self.invalid("the store holds a row but no block at its height"))?;
        if stored != self.0.block.hash {
            return Err(self.invalid("the row names another block than the store holds"));
        }
        Ok(self.0.entries.iter().all(Option::is_some).then_some(self))
    }

    /// Returns how many leading script chunks a read within
    /// `max_script_bytes` takes, as
    /// [`into_spent_outputs_within_budget`](Self::into_spent_outputs_within_budget)
    /// reads them.
    #[must_use]
    pub fn script_chunks_within(&self, max_script_bytes: u64) -> u32 {
        let mut cursor = ScriptCursor::default();
        let mut remaining = max_script_bytes;
        let mut chunks = 0;
        for entry in self.0.entries.iter().flatten() {
            let RecordedLock::Script { len } = entry.lock else {
                continue;
            };
            let (index, _) = cursor.place(len);
            if len as u64 > remaining {
                break;
            }
            remaining -= len as u64;
            if len > 0 {
                chunks = index + 1;
            }
        }
        chunks
    }

    /// Returns the values of the row's outputs, in entry order, without
    /// reading a script.
    ///
    /// # Errors
    ///
    /// Fails with [`CanonicalStoreError::SpentOutputRecordInvalid`] when the
    /// row records an output below the retained history.
    pub fn into_values(self) -> Result<BlockSpentOutputValues, CanonicalStoreError> {
        let values_zat = self
            .0
            .entries
            .iter()
            .map(|entry| entry.as_ref().map(|entry| entry.value_zat))
            .collect::<Option<_>>()
            .ok_or_else(|| self.invalid(BELOW_FLOOR_IN_READ))?;
        Ok(BlockSpentOutputValues {
            block: self.0.block,
            values_zat,
        })
    }

    /// Returns the row's outputs with their scripts, taking each chunk
    /// from `chunk_at` by index.
    ///
    /// # Errors
    ///
    /// Fails with [`CanonicalStoreError::SpentOutputRecordInvalid`] when the
    /// row records an output below the retained history or a chunk is
    /// missing or short, and with the error `chunk_at` returns.
    pub fn into_spent_outputs<C: AsRef<[u8]>>(
        self,
        chunk_at: impl FnMut(u32) -> Result<Option<C>, CanonicalStoreError>,
    ) -> Result<BlockSpentOutputs, CanonicalStoreError> {
        let locks = locate_locks(&self.0, u64::MAX, chunk_at, owned_lock)?;
        let spent_outputs = self
            .0
            .entries
            .iter()
            .zip(locks)
            .map(|(entry, lock)| {
                entry.as_ref().zip(lock).map(|(entry, lock)| SpentOutput {
                    value_zat: entry.value_zat,
                    lock,
                    created_height: entry.created_height,
                })
            })
            .collect::<Option<_>>()
            .ok_or_else(|| self.invalid(BELOW_FLOOR_IN_READ))?;
        Ok(BlockSpentOutputs {
            block: self.0.block,
            spent_outputs,
        })
    }

    /// Returns the row's outputs with their scripts only while they fit
    /// `max_script_bytes`, as [`BlockSpentOutputsWithinBudget`] describes,
    /// taking from `chunk_at` only the chunks the budget reaches.
    ///
    /// # Errors
    ///
    /// Fails as [`into_spent_outputs`](Self::into_spent_outputs) does.
    pub fn into_spent_outputs_within_budget<C: AsRef<[u8]>>(
        self,
        max_script_bytes: u64,
        chunk_at: impl FnMut(u32) -> Result<Option<C>, CanonicalStoreError>,
    ) -> Result<BlockSpentOutputsWithinBudget, CanonicalStoreError> {
        let locks = locate_locks(&self.0, max_script_bytes, chunk_at, owned_lock)?;
        let spent_outputs = self
            .0
            .entries
            .iter()
            .zip(locks)
            .map(|(entry, lock)| {
                entry.as_ref().map(|entry| SpentOutputWithinBudget {
                    value_zat: entry.value_zat,
                    lock,
                    created_height: entry.created_height,
                })
            })
            .collect::<Option<_>>()
            .ok_or_else(|| self.invalid(BELOW_FLOOR_IN_READ))?;
        Ok(BlockSpentOutputsWithinBudget {
            block: self.0.block,
            spent_outputs,
        })
    }

    fn invalid(&self, reason: &str) -> CanonicalStoreError {
        CanonicalStoreError::SpentOutputRecordInvalid {
            height: self.0.block.height,
            reason: reason.to_owned(),
        }
    }
}

/// Why a read of a row that records an output below the retained history
/// fails.
const BELOW_FLOOR_IN_READ: &str = "the row records an output below the retained history";

/// Rows a committed run wrote.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SpentOutputCommit {
    /// Highest height recorded after the commit.
    pub recorded_through: BlockHeight,
    /// Rows the commit wrote.
    pub rows_written: usize,
}

impl RocksDbCanonicalStore {
    /// Records a resolved run's rows and script chunks in one batch.
    ///
    /// The run must start right above the highest recorded height, or at the
    /// first retained block when nothing is recorded, and each row must name
    /// the block this store holds at its height. Otherwise nothing is written
    /// and the commit fails with
    /// [`CanonicalStoreError::SpentOutputCommitRefused`]. An empty run writes
    /// nothing.
    pub fn commit_spent_outputs(
        &self,
        run: &SpentOutputRun,
    ) -> Result<Option<SpentOutputCommit>, CanonicalStoreError> {
        let Some((_, last)) = run.blocks() else {
            return Ok(None);
        };
        let heights = run
            .records
            .iter()
            .map(|record| record.block.height)
            .collect::<Vec<_>>();
        let stored = read_block_headers_at(self, &heights)?
            .into_iter()
            .map(|header| header.map(|header| header.block_hash))
            .collect::<Vec<_>>();
        run.check_commit(
            self.ready_evidence.first_retained_block.height,
            read_recorded_through(self)?,
            self.ready_evidence.visible_tip.height,
            &stored,
        )?;
        let db = &self.bounded_open.db;
        let rows = column_family(db, BLOCK_SPENT_OUTPUTS_COLUMN_FAMILY)?;
        let scripts = column_family(db, BLOCK_SPENT_OUTPUT_SCRIPTS_COLUMN_FAMILY)?;
        let mut batch = WriteBatch::default();
        for record in &run.records {
            let height = record.block.height;
            batch.put_cf(&rows, encode_block_position(height), &record.row);
            for (index, chunk) in (0_u32..).zip(&record.script_chunks) {
                batch.put_cf(&scripts, script_chunk_key(height, index), chunk);
            }
        }
        db.write(&batch)
            .map_err(|source| CanonicalStoreError::RocksDbOperation {
                operation: "spent-output commit",
                source,
            })?;
        Ok(Some(SpentOutputCommit {
            recorded_through: last.height,
            rows_written: run.records.len(),
        }))
    }

    /// Resolves and records the spent outputs of every visible block above
    /// the recorded heights, in runs of at most
    /// [`MAX_SPENT_OUTPUT_RUN_BLOCKS`] blocks.
    ///
    /// This runs the writer's resolution inline, for tests and tools that
    /// own the primary. A running writer resolves on a canonical secondary
    /// and commits each run with [`Self::commit_spent_outputs`] instead.
    /// Returns the highest recorded height afterwards.
    pub fn record_spent_outputs_through_visible_tip(
        &self,
        resolver: &mut SpentOutputResolver,
    ) -> Result<Option<BlockHeight>, CanonicalStoreError> {
        while let Some(range) = next_unrecorded_range(self)? {
            let run = resolver.resolve_run(&ServingSource(self), range)?;
            if self.commit_spent_outputs(&run)?.is_none() {
                break;
            }
        }
        read_recorded_through(self)
    }
}

#[cfg(test)]
mod tests {
    use zinder_canonical_facts::{CanonicalTransactionFacts, SerializedBytesDigest};
    use zinder_core::{
        BlockHash, BlockHeaderArtifact, LockTime, PrivacyShape, TransactionComponentCounts,
        TransactionIntrinsicValueBalances, TransactionPublicFacts, TransactionVersion,
        TransparentInputFact, TransparentLock,
    };

    use super::*;

    /// A block at `height` whose one transaction of `size_bytes` spends
    /// `spent`.
    fn spending_block(
        height: u32,
        size_bytes: u32,
        spent: &[TransparentOutPoint],
    ) -> CanonicalBlockFacts {
        let tag = u8::try_from(height).unwrap_or(u8::MAX);
        let transaction = CanonicalTransactionFacts {
            public_facts: TransactionPublicFacts {
                transaction_id: TransactionId::from_bytes([tag; 32]),
                auth_digest: None,
                wtxid: None,
                version: TransactionVersion::Unsupported {
                    effective_version: 0,
                    version_group_id: None,
                },
                consensus_branch_id: None,
                lock_time: LockTime::Unlocked,
                expiry_height: None,
                size_bytes,
                counts: TransactionComponentCounts::EMPTY,
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                privacy_shape: PrivacyShape::Unclassified,
                is_coinbase: false,
                unsupported_sections: Vec::new(),
                explicit_fee_zat: None,
                zip233_amount_zat: None,
            },
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[tag]),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
            transparent_inputs: spent
                .iter()
                .zip(0..)
                .map(|(outpoint, index)| TransparentInputFact::new(index, *outpoint))
                .collect(),
            transparent_outputs: Vec::new(),
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        };
        CanonicalBlockFacts {
            block_header: BlockHeaderArtifact::new(
                BlockHeight::new(height),
                BlockHash::from_bytes([tag; 32]),
                BlockHash::from_bytes([tag.wrapping_sub(1); 32]),
                [3; 32],
                [4; 32],
                i64::from(height),
                0x1d00_ffff,
                [5; 32],
                4,
                128,
            ),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
            transactions: vec![transaction],
        }
    }

    /// Outpoints of `count` outputs of the transaction tagged `tag`.
    fn outpoints(tag: u8, count: u32) -> Vec<TransparentOutPoint> {
        (0..count)
            .map(|index| TransparentOutPoint::new(TransactionId::from_bytes([tag; 32]), index))
            .collect()
    }

    fn output(value_zat: u64, lock: TransparentLock, created_height: u32) -> SpentOutput {
        SpentOutput {
            value_zat,
            lock,
            created_height: BlockHeight::new(created_height),
        }
    }

    /// Encodes the row and script chunks a run records for `entries`.
    fn encoded(block_hash: [u8; 32], entries: &[Option<SpentOutput>]) -> (Vec<u8>, Vec<Vec<u8>>) {
        let mut body = Vec::new();
        let mut scripts = ScriptChunks::default();
        for entry in entries {
            match entry {
                Some(output) => {
                    body.push(ENTRY_RESOLVED);
                    body.extend_from_slice(&output.value_zat.to_be_bytes());
                    body.extend_from_slice(&output.created_height.value().to_be_bytes());
                    assert!(encode_lock(&mut body, &mut scripts, &output.lock).is_ok());
                }
                None => body.push(ENTRY_BELOW_RETAINED_FLOOR),
            }
        }
        let chunks = scripts.finish();
        let mut row = vec![SPENT_OUTPUT_ROW_FORMAT];
        row.extend_from_slice(&block_hash);
        for count in [entries.len(), chunks.len()] {
            row.extend_from_slice(&u32::try_from(count).unwrap_or(u32::MAX).to_be_bytes());
        }
        row.extend_from_slice(&body);
        (row, chunks)
    }

    /// A decoded row, its locks, and the chunk indexes read to find them.
    type ReadBack = (DecodedRow, Vec<Option<TransparentLock>>, Vec<u32>);

    /// Decodes `row` and takes its locks from `chunks` within
    /// `max_script_bytes`, returning the chunk indexes read.
    fn read_back(
        row: &[u8],
        chunks: &[Vec<u8>],
        max_script_bytes: u64,
    ) -> Result<ReadBack, CanonicalStoreError> {
        let decoded = decode_row(BlockHeight::new(10), row)?;
        let mut reads = Vec::new();
        let locks = locate_locks(
            &decoded,
            max_script_bytes,
            |index| {
                reads.push(index);
                Ok(usize::try_from(index)
                    .ok()
                    .and_then(|index| chunks.get(index)))
            },
            owned_lock,
        )?;
        // The chunks a budget reaches are the leading chunks the read takes.
        let within = SpentOutputRecordRow::decode(BlockHeight::new(10), row)?
            .script_chunks_within(max_script_bytes);
        assert_eq!(reads, (0..within).collect::<Vec<_>>());
        Ok((decoded, locks, reads))
    }

    fn locks_of(entries: &[Option<SpentOutput>]) -> Vec<Option<TransparentLock>> {
        entries
            .iter()
            .map(|entry| entry.as_ref().map(|output| output.lock.clone()))
            .collect()
    }

    fn post_quantum() -> TransparentLock {
        TransparentLock::PostQuantum {
            format: 1,
            scheme: 2,
            commitment: [0x5a; 32],
        }
    }

    #[test]
    fn a_record_round_trips_script_post_quantum_and_below_floor_entries()
    -> Result<(), CanonicalStoreError> {
        let entries = vec![
            Some(output(
                5_000,
                TransparentLock::script(vec![0x76, 0xa9, 0x14]),
                7,
            )),
            None,
            Some(output(u64::MAX, post_quantum(), 9)),
            Some(output(0, TransparentLock::script(Vec::new()), 0)),
        ];
        let (row, chunks) = encoded([0x11; 32], &entries);
        assert_eq!(chunks, [vec![0x76, 0xa9, 0x14]]);
        let (decoded, locks, reads) = read_back(&row, &chunks, u64::MAX)?;
        assert_eq!(
            decoded.block,
            BlockId::new(BlockHeight::new(10), BlockHash::from_bytes([0x11; 32]))
        );
        assert_eq!(decoded.script_chunks, 1);
        let values = decoded
            .entries
            .iter()
            .map(|entry| {
                entry
                    .as_ref()
                    .map(|entry| (entry.value_zat, entry.created_height))
            })
            .collect::<Vec<_>>();
        let expected = entries
            .iter()
            .map(|entry| {
                entry
                    .as_ref()
                    .map(|output| (output.value_zat, output.created_height))
            })
            .collect::<Vec<_>>();
        assert_eq!(values, expected);
        assert_eq!(locks, locks_of(&entries));
        assert_eq!(reads, [0]);
        Ok(())
    }

    /// Scripts of 40,000 and 30,000 bytes fill the first chunk past
    /// [`SCRIPT_CHUNK_BYTES`], so the 10-, 0-, and 5-byte scripts after them
    /// start the second.
    fn chunked_entries() -> Vec<Option<SpentOutput>> {
        [40_000, 30_000, 10]
            .into_iter()
            .map(|len| {
                Some(output(
                    len,
                    TransparentLock::script(vec![0x51; len.try_into().unwrap_or(0)]),
                    1,
                ))
            })
            .chain([
                Some(output(4, TransparentLock::script(Vec::new()), 1)),
                Some(output(5, post_quantum(), 1)),
                Some(output(6, TransparentLock::script(vec![0x52; 5]), 1)),
            ])
            .collect()
    }

    #[test]
    fn scripts_past_a_full_chunk_start_the_next_chunk() -> Result<(), CanonicalStoreError> {
        let entries = chunked_entries();
        let (row, chunks) = encoded([0x12; 32], &entries);
        assert_eq!(
            chunks.iter().map(Vec::len).collect::<Vec<_>>(),
            [70_000, 15]
        );
        let (decoded, locks, reads) = read_back(&row, &chunks, u64::MAX)?;
        assert_eq!(decoded.script_chunks, 2);
        assert_eq!(locks, locks_of(&entries));
        assert_eq!(reads, [0, 1]);
        Ok(())
    }

    #[test]
    fn a_script_budget_ends_at_the_first_script_that_does_not_fit()
    -> Result<(), CanonicalStoreError> {
        let entries = chunked_entries();
        let (row, chunks) = encoded([0x13; 32], &entries);
        let full = locks_of(&entries);
        let lock = |index: usize| full.get(index).cloned().flatten();

        // The 10-byte script does not fit the 5 bytes left, so it and every
        // later script read as `None`, and the second chunk is never read.
        let (_, locks, reads) = read_back(&row, &chunks, 70_005)?;
        assert_eq!(locks, [lock(0), lock(1), None, None, lock(4), None]);
        assert_eq!(reads, [0]);

        let (_, locks, reads) = read_back(&row, &chunks, 70_010)?;
        assert_eq!(locks, [lock(0), lock(1), lock(2), lock(3), lock(4), None]);
        assert_eq!(reads, [0, 1]);

        let (_, locks, reads) = read_back(&row, &chunks, 0)?;
        assert_eq!(locks, [None, None, None, None, lock(4), None]);
        assert_eq!(reads, Vec::<u32>::new());
        Ok(())
    }

    #[test]
    fn a_damaged_record_is_refused() {
        let entries = chunked_entries();
        let (row, chunks) = encoded([0x22; 32], &entries);
        let mut wrong_chunk_count = row.clone();
        wrong_chunk_count[37..41].copy_from_slice(&3_u32.to_be_bytes());
        let mut huge_count = row.clone();
        huge_count[33..37].copy_from_slice(&u32::MAX.to_be_bytes());
        for damaged in [
            row[..row.len() - 1].to_vec(),
            [row.as_slice(), &[0]].concat(),
            [&[2_u8][..], &row[1..]].concat(),
            wrong_chunk_count,
            huge_count,
        ] {
            assert!(
                matches!(
                    decode_row(BlockHeight::new(4), &damaged),
                    Err(CanonicalStoreError::SpentOutputRecordInvalid { .. })
                ),
                "{:?}",
                damaged.get(..41)
            );
        }
        let short = vec![chunks[0].clone(), chunks[1][..14].to_vec()];
        for damaged_chunks in [&chunks[..1], short.as_slice()] {
            assert!(
                matches!(
                    read_back(&row, damaged_chunks, u64::MAX),
                    Err(CanonicalStoreError::SpentOutputRecordInvalid { .. })
                ),
                "{} chunks",
                damaged_chunks.len()
            );
        }
    }

    #[test]
    fn an_output_created_above_its_spending_height_is_refused() {
        let (row, _) = encoded(
            [0x33; 32],
            &[Some(output(1, TransparentLock::script(vec![1]), 4))],
        );
        assert!(decode_row(BlockHeight::new(3), &row).is_err());
        assert!(decode_row(BlockHeight::new(4), &row).is_ok());
        assert!(decode_row(BlockHeight::new(5), &row).is_ok());
    }

    fn keep_outputs(resolver: &mut SpentOutputResolver, script_len: usize) {
        for height in 1..=10_u32 {
            let outpoint = TransparentOutPoint::new(
                TransactionId::from_bytes([u8::try_from(height).unwrap_or(0); 32]),
                0,
            );
            resolver.keep(
                outpoint,
                output(1, TransparentLock::script(vec![1; script_len]), height),
            );
        }
    }

    #[test]
    fn a_run_plans_the_blocks_the_last_run_density_fits() {
        let range = |start, end| {
            BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end))
        };
        let mut resolver = SpentOutputResolver::new(8).with_max_run_bytes(1_000);
        assert_eq!(resolver.planned_range(range(10, 2_000)), range(10, 2_000));
        resolver.run_bytes_per_block = Some(100);
        assert_eq!(resolver.planned_range(range(10, 2_000)), range(10, 19));
        assert_eq!(resolver.planned_range(range(10, 12)), range(10, 12));
        resolver.run_bytes_per_block = Some(0);
        assert_eq!(resolver.planned_range(range(10, 2_000)), range(10, 1_009));
        resolver.run_bytes_per_block = Some(5_000);
        assert_eq!(resolver.planned_range(range(10, 2_000)), range(10, 10));
        resolver.run_inputs_per_block = 4_096;
        assert_eq!(resolver.planned_range(range(10, 2_000)), range(10, 10));
        resolver.run_bytes_per_block = Some(1);
        assert_eq!(resolver.planned_range(range(10, 2_000)), range(10, 13));
        resolver.run_inputs_per_block = RUN_INPUTS + 1;
        assert_eq!(resolver.planned_range(range(10, 2_000)), range(10, 10));
    }

    #[test]
    fn eviction_drops_the_oldest_heights_down_to_three_quarters() {
        let mut resolver = SpentOutputResolver::new(8);
        keep_outputs(&mut resolver, 1);
        resolver.evict_over_bound();
        assert_eq!(resolver.cached_outputs(), 6);
        assert_eq!(resolver.script_bytes, 6);
        assert!(
            resolver
                .outputs
                .values()
                .all(|output| output.created_height.value() > 4)
        );
    }

    #[test]
    fn eviction_paces_between_chunks_of_the_outputs_it_visits() {
        let max_outputs = 4 * EVICTION_PACE_ENTRIES;
        let mut resolver = SpentOutputResolver::new(max_outputs);
        let kept = max_outputs + EVICTION_PACE_ENTRIES / 2;
        for index in 0..kept {
            let mut id = [0; 32];
            id[..8].copy_from_slice(&(index as u64).to_be_bytes());
            let height = u32::try_from(index / 64 + 1).unwrap_or(u32::MAX);
            resolver.keep(
                TransparentOutPoint::new(TransactionId::from_bytes(id), 0),
                output(1, post_quantum(), height),
            );
        }
        resolver.evict_over_bound();
        assert!(resolver.cached_outputs() <= max_outputs / 4 * 3);
        // One pace after each full chunk of the entries the eviction visited.
        assert_eq!(
            resolver.paces.load(Ordering::Relaxed),
            kept / EVICTION_PACE_ENTRIES
        );
    }

    #[test]
    fn eviction_also_bounds_the_script_bytes_kept() {
        // Eight outputs allow 256 script bytes, so ten 100-byte scripts
        // exceed the bound and eviction keeps at most 192 bytes.
        let mut resolver = SpentOutputResolver::new(8);
        keep_outputs(&mut resolver, 100);
        assert_eq!(resolver.script_bytes, 1_000);
        resolver.evict_over_bound();
        assert_eq!(resolver.cached_outputs(), 1);
        assert_eq!(resolver.script_bytes, 100);
        assert!(
            resolver
                .outputs
                .values()
                .all(|output| output.created_height.value() == 10)
        );
        let kept = resolver.outputs.values().cloned().collect::<Vec<_>>();
        for output in &kept {
            resolver.forget(output);
        }
        assert_eq!(resolver.script_bytes, 0);
        assert!(resolver.kept_per_height.is_empty());
    }

    /// Encodes `blocks`, resolving every spend through the canonical-read
    /// path, and returns the records, the run's bytes, each lookup's size,
    /// and the resolution counts.
    fn encode_with_lookups(
        resolver: &SpentOutputResolver,
        blocks: &[CanonicalBlockFacts],
    ) -> Result<
        (
            Vec<EncodedSpentOutputRecord>,
            u64,
            Vec<usize>,
            SpentOutputResolutionCounts,
        ),
        String,
    > {
        let mut lookups = Vec::new();
        let mut read_missing =
            |missing: &[TransparentOutPoint],
             found: &mut HashMap<TransparentOutPoint, FoundOutput>,
             _: &mut SpentOutputResolutionCounts| {
                lookups.push(missing.len());
                for outpoint in missing {
                    let lock = TransparentLock::script(vec![0x51; 100]);
                    found.insert(
                        *outpoint,
                        FoundOutput::Resolved(output(1, lock, 1), ResolvedFrom::Canonical),
                    );
                }
                Ok::<_, CanonicalStoreError>(ControlFlow::Continue(()))
            };
        let mut counts = SpentOutputResolutionCounts::default();
        let (records, run_bytes) =
            encode_run_records(resolver, blocks, &mut read_missing, &mut counts)
                .map_err(|error| error.to_string())?;
        Ok((records, run_bytes, lookups, counts))
    }

    #[test]
    fn a_run_resolves_spends_in_batches_and_ends_at_its_size() -> Result<(), String> {
        let blocks = [
            spending_block(10, 10, &outpoints(1, 3_000)),
            spending_block(11, 10, &outpoints(2, 3_000)),
            spending_block(12, 10, &outpoints(3, 3_000)),
        ];

        // The first batch ends at the block whose spends reach the batch
        // bound, and every block's record is encoded.
        let resolver = SpentOutputResolver::new(0);
        let (records, run_bytes, lookups, counts) = encode_with_lookups(&resolver, &blocks)?;
        assert_eq!(lookups, [6_000, 3_000]);
        // It paces after each block it scans for created outputs, before
        // each batch, and before each block it encodes.
        assert_eq!(resolver.paces.load(Ordering::Relaxed), 3 + 2 + 3);
        // Learning the run paces once per block.
        let mut learning = SpentOutputResolver::new(8);
        learning.learn(&blocks);
        assert_eq!(learning.paces.load(Ordering::Relaxed), blocks.len());
        assert_eq!(records.len(), 3);
        assert_eq!(counts.from_canonical, 9_000);
        let record_bytes = records
            .iter()
            .map(|record| record.len() as u64)
            .sum::<u64>();
        assert_eq!(run_bytes, 30 + record_bytes);

        // A run size the first block's record reaches ends the run there,
        // after resolving only the first batch, and counts only the spends
        // of the block it encoded.
        let first_record_bytes = records.first().map_or(0, |record| record.len() as u64);
        let resolver = SpentOutputResolver::new(0).with_max_run_bytes(first_record_bytes);
        let (records, _, lookups, counts) = encode_with_lookups(&resolver, &blocks)?;
        assert_eq!(lookups, [6_000]);
        assert_eq!(records.len(), 1);
        assert_eq!(
            counts,
            SpentOutputResolutionCounts {
                from_canonical: 3_000,
                ..SpentOutputResolutionCounts::default()
            }
        );
        Ok(())
    }

    #[test]
    fn reuse_requires_the_located_transaction_in_the_same_block() {
        let spends = outpoints(2, 4);
        let batches = [
            spending_block(5, 1, &outpoints(1, 4_096)),
            spending_block(6, 1, &spends),
        ];
        let mut block = spending_block(1, 1, &[]);
        block
            .transactions
            .extend(spending_block(2, 1, &[]).transactions);
        block.transactions[1].transparent_outputs = vec![
            TransparentOutputFact::script(0, 100, vec![0x51; 32]),
            TransparentOutputFact::post_quantum(1, 200, 1, 2, [3; 32]),
            TransparentOutputFact::script(2, 300, vec![0x51; 33]),
            TransparentOutputFact::script(4, 400, vec![0x51]),
        ];
        let location = TransactionLocation::new(
            spends[0].transaction_id,
            block.block_header.height,
            block.block_header.block_hash,
            1,
        );
        for changed in [
            TransactionLocation {
                tx_index_in_block: 0,
                ..location
            },
            TransactionLocation {
                block_height: BlockHeight::new(2),
                ..location
            },
            TransactionLocation {
                block_hash: BlockHash::from_bytes([9; 32]),
                ..location
            },
            TransactionLocation {
                transaction_id: TransactionId::from_bytes([9; 32]),
                ..location
            },
        ] {
            let mut later = LaterSpends::new(&batches);
            later.remember(&block, &HashMap::new());
            assert!(later.take(spends[0], changed).is_none());
        }
        let mut later = LaterSpends::new(&batches);
        later.remember(&block, &HashMap::new());
        for outpoint in &spends[..2] {
            assert_eq!(
                later.take(*outpoint, location),
                created_output(&block, *outpoint, 1).ok()
            );
            assert!(later.take(*outpoint, location).is_none());
        }
        assert!(later.take(spends[2], location).is_none());
        assert!(later.take(spends[3], location).is_none());
    }

    #[test]
    fn an_oversized_last_batch_cannot_enlarge_the_reuse_window() {
        let batches = [
            spending_block(5, 1, &outpoints(1, 4_096)),
            spending_block(6, 1, &outpoints(2, 16_385)),
        ];
        let later = LaterSpends::new(&batches);
        assert_eq!(
            later.requested.values().map(Vec::len).sum::<usize>(),
            12_288
        );
    }

    /// Serves a block at height 100 that spends output 0 of the transaction
    /// tagged `tag` at height `tag`, for each of `creating_heights`, and sets
    /// `stop` while it reads the first creating blocks.
    struct StoppingSource {
        spending: CanonicalBlockFacts,
        stop: Arc<AtomicBool>,
        reads: std::cell::RefCell<Vec<usize>>,
    }

    impl StoppingSource {
        fn new(creating_heights: u8) -> Self {
            let spent = (1..=creating_heights)
                .map(|tag| TransparentOutPoint::new(TransactionId::from_bytes([tag; 32]), 0))
                .collect::<Vec<_>>();
            Self {
                spending: spending_block(100, 10, &spent),
                stop: Arc::new(AtomicBool::new(false)),
                reads: std::cell::RefCell::new(Vec::new()),
            }
        }
    }

    impl SpentOutputSource for StoppingSource {
        type Error = CanonicalStoreError;

        fn first_retained_height(&self) -> BlockHeight {
            BlockHeight::new(1)
        }

        fn visit_blocks_in_range(
            &self,
            _: BlockHeightRange,
            visit: &mut dyn FnMut(CanonicalBlockFacts) -> ControlFlow<()>,
        ) -> Result<(), CanonicalStoreError> {
            let _ = visit(self.spending.clone());
            Ok(())
        }

        fn transaction_locations(
            &self,
            transaction_ids: &[TransactionId],
        ) -> Result<Vec<Option<TransactionLocation>>, CanonicalStoreError> {
            Ok(transaction_ids
                .iter()
                .map(|id| {
                    let tag =
                        (1..=u8::MAX).find(|tag| TransactionId::from_bytes([*tag; 32]) == *id)?;
                    Some(TransactionLocation::new(
                        *id,
                        BlockHeight::new(u32::from(tag)),
                        BlockHash::from_bytes([tag; 32]),
                        0,
                    ))
                })
                .collect())
        }

        fn visit_blocks_at_heights(
            &self,
            heights: &[BlockHeight],
            visit: &mut SpentOutputBlockVisitor<'_>,
        ) -> Result<(), CanonicalStoreError> {
            self.reads.borrow_mut().push(heights.len());
            self.stop.store(true, Ordering::Relaxed);
            for (index, height) in heights.iter().enumerate() {
                let mut block = spending_block(height.value(), 10, &[]);
                for transaction in &mut block.transactions {
                    transaction.transparent_outputs =
                        vec![TransparentOutputFact::script(0, 1_000, vec![0x51])];
                }
                visit(index, Some(&block))?;
            }
            Ok(())
        }
    }

    #[test]
    fn a_stop_while_reading_creating_blocks_abandons_the_batch() -> Result<(), CanonicalStoreError>
    {
        let range = BlockHeightRange::inclusive(BlockHeight::new(100), BlockHeight::new(100));

        let source = StoppingSource::new(40);
        let mut resolver = SpentOutputResolver::new(0).with_stop_signal(Arc::clone(&source.stop));
        let stopped = resolver.resolve_run(&source, range)?;
        assert!(stopped.blocks().is_none());
        assert_eq!(*source.reads.borrow(), [CREATING_BLOCK_READ_HEIGHTS]);

        let source = StoppingSource::new(40);
        let whole = SpentOutputResolver::new(0).resolve_run(&source, range)?;
        assert_eq!(whole.records().len(), 1);
        assert_eq!(whole.resolution_counts().from_canonical, 40);
        assert_eq!(
            *source.reads.borrow(),
            [
                CREATING_BLOCK_READ_HEIGHTS,
                40 - CREATING_BLOCK_READ_HEIGHTS
            ]
        );
        Ok(())
    }

    /// Serves a block at height 2,000 that spends one output of each of
    /// `spends` transactions created below the retained floor.
    ///
    /// It locates at most `read_ids` of them per read, as `RocksDB` does, and
    /// sets `stop` during the location read numbered `stop_at`, counting
    /// from 1.
    struct LocatingSource {
        spending: CanonicalBlockFacts,
        read_ids: Option<NonZeroUsize>,
        stop: Arc<AtomicBool>,
        stop_at: usize,
        located: std::cell::RefCell<Vec<usize>>,
    }

    impl LocatingSource {
        fn new(spends: u32) -> Self {
            Self::stopping_at(spends, 1)
        }

        /// Locates a whole batch per read, as a remote database does.
        fn in_one_read(spends: u32) -> Self {
            Self {
                read_ids: None,
                ..Self::new(spends)
            }
        }

        fn stopping_at(spends: u32, stop_at: usize) -> Self {
            let spent = (0..spends)
                .map(|index| {
                    let mut id = [0xee; 32];
                    id[..4].copy_from_slice(&index.to_be_bytes());
                    TransparentOutPoint::new(TransactionId::from_bytes(id), 0)
                })
                .collect::<Vec<_>>();
            Self {
                spending: spending_block(2_000, 10, &spent),
                read_ids: Some(TRANSACTION_LOCATION_READ_IDS),
                stop: Arc::new(AtomicBool::new(false)),
                stop_at,
                located: std::cell::RefCell::new(Vec::new()),
            }
        }
    }

    impl SpentOutputSource for LocatingSource {
        type Error = CanonicalStoreError;

        fn first_retained_height(&self) -> BlockHeight {
            BlockHeight::new(1_000)
        }

        fn visit_blocks_in_range(
            &self,
            _: BlockHeightRange,
            visit: &mut dyn FnMut(CanonicalBlockFacts) -> ControlFlow<()>,
        ) -> Result<(), CanonicalStoreError> {
            let _ = visit(self.spending.clone());
            Ok(())
        }

        fn transaction_locations(
            &self,
            transaction_ids: &[TransactionId],
        ) -> Result<Vec<Option<TransactionLocation>>, CanonicalStoreError> {
            let mut located = self.located.borrow_mut();
            located.push(transaction_ids.len());
            if located.len() >= self.stop_at {
                self.stop.store(true, Ordering::Relaxed);
            }
            Ok(vec![None; transaction_ids.len()])
        }

        fn transaction_location_read_ids(&self) -> Option<NonZeroUsize> {
            self.read_ids
        }

        fn visit_blocks_at_heights(
            &self,
            _: &[BlockHeight],
            _: &mut SpentOutputBlockVisitor<'_>,
        ) -> Result<(), CanonicalStoreError> {
            Err(CanonicalStoreError::SpentOutputCommitRefused {
                reason: "no creating block is retained".to_owned(),
            })
        }
    }

    #[test]
    fn a_batch_locates_its_transactions_in_bounded_reads() -> Result<(), CanonicalStoreError> {
        let range = BlockHeightRange::inclusive(BlockHeight::new(2_000), BlockHeight::new(2_000));
        let read_ids = TRANSACTION_LOCATION_READ_IDS.get();
        let spends = 2 * read_ids + 7;

        let source = LocatingSource::new(u32::try_from(spends).unwrap_or(u32::MAX));
        #[cfg(target_os = "linux")]
        let mut resolver = SpentOutputResolver::new(0).with_background_pacing();
        #[cfg(not(target_os = "linux"))]
        let mut resolver = SpentOutputResolver::new(0);
        let whole = resolver.paced_step(|resolver| resolver.resolve_run(&source, range))?;
        assert_eq!(read_ids, 512);
        assert_eq!(whole.records().len(), 1);
        assert_eq!(
            Ok(whole.resolution_counts().below_retained_floor),
            u64::try_from(spends)
        );
        assert_eq!(*source.located.borrow(), [read_ids, read_ids, 7]);

        let source = LocatingSource::new(u32::try_from(spends).unwrap_or(u32::MAX));
        let mut resolver = SpentOutputResolver::new(0).with_stop_signal(Arc::clone(&source.stop));
        let stopped = resolver.resolve_run(&source, range)?;
        assert!(stopped.blocks().is_none());
        assert_eq!(*source.located.borrow(), [read_ids]);

        // A stop during a later read ends the lookup before the next chunk.
        let source = LocatingSource::stopping_at(u32::try_from(spends).unwrap_or(u32::MAX), 2);
        let mut resolver = SpentOutputResolver::new(0).with_stop_signal(Arc::clone(&source.stop));
        let stopped = resolver.resolve_run(&source, range)?;
        assert!(stopped.blocks().is_none());
        assert_eq!(*source.located.borrow(), [read_ids, read_ids]);
        Ok(())
    }

    #[test]
    fn a_round_trip_source_locates_a_batch_in_one_read() -> Result<(), CanonicalStoreError> {
        let range = BlockHeightRange::inclusive(BlockHeight::new(2_000), BlockHeight::new(2_000));
        let spends = 8 * TRANSACTION_LOCATION_READ_IDS.get();
        let spends_u32 = u32::try_from(spends).unwrap_or(u32::MAX);

        // A PostgreSQL batch of 4,096 transactions costs one read, so one
        // read transaction and one check of the pinned branch.
        let source = LocatingSource::in_one_read(spends_u32);
        let mut resolver = SpentOutputResolver::new(0);
        let whole = resolver.resolve_run(&source, range)?;
        assert_eq!(
            Ok(whole.resolution_counts().below_retained_floor),
            u64::try_from(spends)
        );
        assert_eq!(*source.located.borrow(), [spends]);

        // The resolver still checks its stop signal before that read.
        let source = LocatingSource::in_one_read(spends_u32);
        source.stop.store(true, Ordering::Relaxed);
        let mut resolver = SpentOutputResolver::new(0).with_stop_signal(Arc::clone(&source.stop));
        let stopped = resolver.resolve_run(&source, range)?;
        assert!(stopped.blocks().is_none());
        assert!(source.located.borrow().is_empty());
        Ok(())
    }

    #[test]
    fn a_step_that_returns_before_its_run_leaves_no_baseline() {
        #[cfg(target_os = "linux")]
        let mut resolver = SpentOutputResolver::new(0).with_background_pacing();
        #[cfg(not(target_os = "linux"))]
        let mut resolver = SpentOutputResolver::new(0);
        let caught_up = resolver.paced_step(|_| None::<SpentOutputRun>);
        assert!(caught_up.is_none());
        #[cfg(target_os = "linux")]
        assert!(
            resolver
                .pacing
                .as_mut()
                .is_some_and(pacing::BackgroundPacing::is_idle)
        );
        let failed = resolver.paced_step(|_| {
            Err::<SpentOutputRun, _>(CanonicalStoreError::SpentOutputCommitRefused {
                reason: "the catch-up failed".to_owned(),
            })
        });
        assert!(failed.is_err());
        #[cfg(target_os = "linux")]
        assert!(
            resolver
                .pacing
                .as_mut()
                .is_some_and(pacing::BackgroundPacing::is_idle)
        );
    }

    #[test]
    fn a_record_reads_only_when_it_names_the_stored_block_and_is_complete()
    -> Result<(), CanonicalStoreError> {
        let height = BlockHeight::new(10);
        let entries = [
            Some(output(1, TransparentLock::script(vec![1, 2]), 3)),
            Some(output(2, post_quantum(), 4)),
        ];
        let (row, chunks) = encoded([0x15; 32], &entries);
        let stored = Some(BlockHash::from_bytes([0x15; 32]));
        let read =
            |row: &[u8], stored| SpentOutputRecordRow::decode(height, row)?.complete_for(stored);
        for other in [None, Some(BlockHash::from_bytes([0x16; 32]))] {
            assert!(matches!(
                read(&row, other),
                Err(CanonicalStoreError::SpentOutputRecordInvalid { .. })
            ));
        }
        let chunk_at = |index: u32| {
            Ok::<_, CanonicalStoreError>(
                usize::try_from(index)
                    .ok()
                    .and_then(|index| chunks.get(index)),
            )
        };
        let complete = |row| {
            read(row, stored)?.ok_or_else(|| CanonicalStoreError::SpentOutputRecordInvalid {
                height,
                reason: "the complete row read as None".to_owned(),
            })
        };
        assert_eq!(complete(&row)?.into_values()?.values_zat, [1, 2]);
        assert_eq!(
            complete(&row)?.into_spent_outputs(chunk_at)?.spent_outputs,
            entries.iter().flatten().cloned().collect::<Vec<_>>()
        );
        let within = complete(&row)?.into_spent_outputs_within_budget(1, chunk_at)?;
        assert_eq!(
            within
                .spent_outputs
                .iter()
                .map(|output| output.lock.clone())
                .collect::<Vec<_>>(),
            [None, Some(post_quantum())]
        );

        // A row that records an output below the retained history reads as
        // `None`, and refuses every read that skips the check.
        let (partial, _) = encoded([0x15; 32], &[entries[0].clone(), None]);
        assert_eq!(read(&partial, stored)?, None);
        let partial = || SpentOutputRecordRow::decode(height, &partial);
        assert!(partial()?.into_values().is_err());
        assert!(partial()?.into_spent_outputs(chunk_at).is_err());
        assert!(
            partial()?
                .into_spent_outputs_within_budget(u64::MAX, chunk_at)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn a_run_commits_only_right_above_the_recorded_heights_of_the_stored_chain()
    -> Result<(), CanonicalStoreError> {
        let hash = |height: u8| Some(BlockHash::from_bytes([height; 32]));
        let mut counts = SpentOutputResolutionCounts::default();
        let records = [5, 6]
            .into_iter()
            .map(|height| {
                encode_block_record(
                    &spending_block(height, 10, &[]),
                    &HashMap::new(),
                    &mut counts,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let run = SpentOutputRun { records, counts };
        let check = |first, recorded: Option<u32>, visible, stored: &[Option<BlockHash>]| {
            run.check_commit(
                BlockHeight::new(first),
                recorded.map(BlockHeight::new),
                BlockHeight::new(visible),
                stored,
            )
        };
        let stored = [hash(5), hash(6)];
        assert!(check(1, Some(4), 6, &stored).is_ok());
        assert!(check(5, None, 9, &stored).is_ok());
        for refused in [
            check(1, Some(5), 6, &stored),
            check(1, Some(3), 6, &stored),
            check(4, None, 6, &stored),
            check(1, Some(4), 5, &stored),
            check(1, Some(4), 6, &[hash(5), hash(7)]),
            check(1, Some(4), 6, &[hash(5), None]),
            check(1, Some(4), 6, &[hash(5)]),
        ] {
            assert!(matches!(
                refused,
                Err(CanonicalStoreError::SpentOutputCommitRefused { .. })
            ));
        }
        for (heights, stored) in [([5, 7], [hash(5), hash(7)]), ([5, 5], [hash(5), hash(5)])] {
            let records = heights
                .into_iter()
                .map(|height| {
                    encode_block_record(
                        &spending_block(height, 10, &[]),
                        &HashMap::new(),
                        &mut counts,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            let gapped = SpentOutputRun { records, counts };
            assert!(matches!(
                gapped.check_commit(
                    BlockHeight::new(1),
                    Some(BlockHeight::new(4)),
                    BlockHeight::new(9),
                    &stored,
                ),
                Err(CanonicalStoreError::SpentOutputCommitRefused { .. })
            ));
        }
        let empty = SpentOutputRun {
            records: Vec::new(),
            counts,
        };
        assert!(
            empty
                .check_commit(BlockHeight::new(1), None, BlockHeight::new(0), &[])
                .is_ok()
        );
        Ok(())
    }

    #[test]
    fn a_run_range_spans_the_most_blocks_through_the_visible_tip() {
        let range = |start, end| {
            BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end))
        };
        let run = |start, visible| run_range(BlockHeight::new(start), BlockHeight::new(visible));
        assert_eq!(run(10, 5_000), Some(range(10, 1_033)));
        assert_eq!(run(10, 1_033), Some(range(10, 1_033)));
        assert_eq!(run(10, 12), Some(range(10, 12)));
        assert_eq!(run(12, 12), Some(range(12, 12)));
        assert_eq!(run(13, 12), None);

        let next = |recorded: Option<u32>, first, visible| {
            next_spent_output_run_range(
                recorded.map(BlockHeight::new),
                BlockHeight::new(first),
                BlockHeight::new(visible),
            )
        };
        assert_eq!(next(None, 3, 10), Some(range(3, 10)));
        assert_eq!(next(Some(9), 3, 10), Some(range(10, 10)));
        assert_eq!(next(Some(10), 3, 10), None);
        assert_eq!(
            spent_output_run_start(Some(BlockHeight::new(u32::MAX)), BlockHeight::new(1)),
            None
        );
    }

    #[test]
    fn a_row_must_name_its_block_and_list_one_entry_per_spend() -> Result<(), String> {
        let spent = outpoints(9, 2);
        let block = spending_block(10, 10, &spent);
        let entries = [
            Some(output(1, TransparentLock::script(vec![1]), 2)),
            Some(output(2, TransparentLock::script(vec![2]), 3)),
        ];
        let decode = |block_hash, entries: &[Option<SpentOutput>]| {
            decode_row(BlockHeight::new(10), &encoded(block_hash, entries).0)
                .map_err(|error| error.to_string())
        };
        assert!(check_row_spends(&block, &decode([10; 32], &entries)?).is_ok());
        for row in [
            decode([11; 32], &entries)?,
            decode([10; 32], &entries[..1])?,
            decode([10; 32], &[entries[0].clone(), entries[1].clone(), None])?,
        ] {
            assert!(
                matches!(
                    check_row_spends(&block, &row),
                    Err(CanonicalStoreError::SpentOutputRecordInvalid { .. })
                ),
                "{row:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn an_empty_script_reads_without_a_chunk() -> Result<(), CanonicalStoreError> {
        let entries = vec![
            Some(output(1, post_quantum(), 1)),
            Some(output(2, TransparentLock::script(Vec::new()), 1)),
        ];
        let (row, chunks) = encoded([0x14; 32], &entries);
        assert_eq!(chunks, Vec::<Vec<u8>>::new());
        let (decoded, locks, reads) = read_back(&row, &chunks, u64::MAX)?;
        assert_eq!(decoded.script_chunks, 0);
        assert_eq!(locks, locks_of(&entries));
        assert_eq!(reads, Vec::<u32>::new());
        Ok(())
    }
}
