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
//! Each row starts with a format byte, the spending block's hash, and a
//! big-endian entry count. Each entry is one outpoint of
//! [`block_spent_outpoints`], in that order. An entry is either a resolved
//! output (its value and creating height, both big-endian, then its lock) or
//! a marker for an output created below the store's retained history, which
//! a store whose history starts after a checkpoint cannot resolve. A lock is
//! a script, as a big-endian length and its bytes, or a post-quantum lock, as
//! its format, scheme, and 32-byte commitment.

use std::collections::{BTreeMap, HashMap, HashSet};

use rust_rocksdb::{IteratorMode, WriteBatch};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, BlockSpentOutputValues, BlockSpentOutputs,
    CanonicalBlockFacts, ResolvedBlockFacts, SpentOutput, TransactionId, TransparentLock,
    TransparentOutPoint, TransparentOutputFact, block_spent_outpoints,
    wire::decode_height_key_ascending,
};

use super::{
    CanonicalStoreError, RocksDbCanonicalStore,
    block_load::encode_block_position,
    block_replay::{CanonicalReplayRangeScan, visit_replay_facts_at_heights_with_cache},
    publication::column_family,
    reader::{CanonicalServingRead, read_block_header_at},
    rocksdb::BLOCK_SPENT_OUTPUTS_COLUMN_FAMILY,
};

/// Row format this binary writes and reads.
const SPENT_OUTPUT_ROW_FORMAT: u8 = 1;
const ENTRY_RESOLVED: u8 = 0;
const ENTRY_BELOW_RETAINED_FLOOR: u8 = 1;
const LOCK_SCRIPT: u8 = 0;
const LOCK_POST_QUANTUM: u8 = 1;
/// Format byte, block hash, and entry count.
const ROW_HEADER_LEN: usize = 1 + 32 + 4;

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

/// First height a store retains when its history is complete from genesis.
const GENESIS_COMPLETE_FIRST_HEIGHT: BlockHeight = BlockHeight::new(1);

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
    outputs: HashMap<TransparentOutPoint, SpentOutput>,
    script_bytes: usize,
    kept_per_height: BTreeMap<BlockHeight, KeptAtHeight>,
    walked_through: Option<BlockId>,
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
            outputs: HashMap::new(),
            script_bytes: 0,
            kept_per_height: BTreeMap::new(),
            walked_through: None,
        }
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

    /// Shortens `range` to the blocks the last run's size per block says fit
    /// the run size, so the replay scan does not reconstruct blocks a run
    /// would drop. Density changes slowly along the chain, and a run that
    /// misjudges it only ends early or short.
    fn planned_range(&self, range: BlockHeightRange) -> BlockHeightRange {
        let Some(bytes_per_block) = self.run_bytes_per_block else {
            return range;
        };
        let blocks = self
            .max_run_bytes
            .div_ceil(bytes_per_block.max(1))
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
            self.outputs
                .retain(|_, output| output.created_height > cutoff);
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

/// The spent-output rows of one run of consecutive blocks, ready to commit.
#[derive(Clone, Debug)]
pub struct SpentOutputRun {
    rows: Vec<(BlockId, Vec<u8>)>,
    counts: SpentOutputResolutionCounts,
}

impl SpentOutputRun {
    /// Returns the first and last block of the run, or `None` for an empty
    /// run.
    #[must_use]
    pub fn blocks(&self) -> Option<(BlockId, BlockId)> {
        Some((self.rows.first()?.0, self.rows.last()?.0))
    }

    /// Returns where the run's spent outputs were found.
    #[must_use]
    pub const fn resolution_counts(&self) -> SpentOutputResolutionCounts {
        self.counts
    }

    /// Returns the total encoded size of the run's rows.
    #[must_use]
    pub fn row_bytes(&self) -> usize {
        self.rows.iter().map(|(_, row)| row.len()).sum()
    }
}

/// Resolves the spent outputs of `range` on `store`'s admitted chain, ending
/// early after the block that reaches the resolver's run size.
pub(super) fn resolve_spent_output_run(
    store: &impl CanonicalServingRead,
    resolver: &mut SpentOutputResolver,
    range: BlockHeightRange,
) -> Result<SpentOutputRun, CanonicalStoreError> {
    let block_count =
        u64::from(range.end.value()).saturating_sub(u64::from(range.start.value())) + 1;
    if range.start > range.end || block_count > u64::from(MAX_SPENT_OUTPUT_RUN_BLOCKS) {
        return Err(CanonicalStoreError::SpentOutputCommitRefused {
            reason: format!(
                "a spent-output run must span 1 to {MAX_SPENT_OUTPUT_RUN_BLOCKS} blocks, not {}..={}",
                range.start.value(),
                range.end.value()
            ),
        });
    }
    let ready = store.serving_ready_evidence();
    let mut blocks = Vec::new();
    let mut transaction_bytes = 0_u64;
    let range = resolver.planned_range(range);
    for replay in CanonicalReplayRangeScan::new(store.serving_context(), &ready, range)? {
        let block = replay?.into_facts();
        transaction_bytes = transaction_bytes.saturating_add(block_transaction_bytes(&block));
        blocks.push(block);
        if transaction_bytes >= resolver.max_run_bytes {
            break;
        }
    }
    let Some(first) = blocks.first() else {
        return Ok(SpentOutputRun {
            rows: Vec::new(),
            counts: SpentOutputResolutionCounts::default(),
        });
    };
    resolver.connect(first);
    let history_complete = ready.first_retained_block.height <= GENESIS_COMPLETE_FIRST_HEIGHT;
    let mut counts = SpentOutputResolutionCounts::default();
    let (rows, run_bytes) = encode_run_rows(
        resolver,
        &blocks,
        &mut |missing, found, counts| {
            read_created_outputs(store, missing, history_complete, found, counts)
        },
        &mut counts,
    )?;
    blocks.truncate(rows.len());
    resolver.run_bytes_per_block = u64::try_from(rows.len())
        .ok()
        .map(|count| run_bytes / count.max(1));
    resolver.learn(&blocks);
    Ok(SpentOutputRun { rows, counts })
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
    Resolved(SpentOutput),
    BelowRetainedFloor,
}

/// Reads outputs the run neither created nor kept into the found map.
type ReadMissing<'read> = dyn FnMut(
        &[TransparentOutPoint],
        &mut HashMap<TransparentOutPoint, FoundOutput>,
        &mut SpentOutputResolutionCounts,
    ) -> Result<(), CanonicalStoreError>
    + 'read;

/// One block's encoded spent-output row.
type EncodedRow = (BlockId, Vec<u8>);

/// Encodes the rows of `blocks` in order through the block that reaches the
/// resolver's run size.
///
/// Spends resolve in batches of about [`RESOLVE_BATCH_INPUTS`] inputs. The
/// returned size counts the transactions and rows of the encoded blocks.
fn encode_run_rows(
    resolver: &SpentOutputResolver,
    blocks: &[CanonicalBlockFacts],
    read_missing: &mut ReadMissing<'_>,
    counts: &mut SpentOutputResolutionCounts,
) -> Result<(Vec<EncodedRow>, u64), CanonicalStoreError> {
    let created = outputs_created_for_run(blocks);
    let mut rows = Vec::with_capacity(blocks.len());
    let mut run_bytes = 0_u64;
    let mut start = 0;
    while start < blocks.len() {
        let batch = resolve_batch(blocks, start);
        let found = find_spent_outputs(resolver, &created, batch, read_missing, counts)?;
        for block in batch {
            let row = encode_block_row(block, &found)?;
            run_bytes = run_bytes
                .saturating_add(block_transaction_bytes(block))
                .saturating_add(row.len() as u64);
            rows.push((block_id(block), row));
            if run_bytes >= resolver.max_run_bytes {
                return Ok((rows, run_bytes));
            }
        }
        start += batch.len();
    }
    Ok((rows, run_bytes))
}

/// Returns the blocks from `start` through the one whose spends reach
/// [`RESOLVE_BATCH_INPUTS`], or through the last block.
fn resolve_batch(blocks: &[CanonicalBlockFacts], start: usize) -> &[CanonicalBlockFacts] {
    let rest = blocks.get(start..).unwrap_or_default();
    let mut inputs = 0_usize;
    let len = rest
        .iter()
        .position(|block| {
            inputs = inputs.saturating_add(block_spent_outpoints(block).count());
            inputs >= RESOLVE_BATCH_INPUTS
        })
        .map_or(rest.len(), |last| last + 1);
    rest.get(..len).unwrap_or_default()
}

/// Locates each output `blocks` create that one of them spends, without
/// copying its lock.
fn outputs_created_for_run(
    blocks: &[CanonicalBlockFacts],
) -> HashMap<TransparentOutPoint, (BlockHeight, &TransparentOutputFact)> {
    let requested = blocks
        .iter()
        .flat_map(block_spent_outpoints)
        .map(|(outpoint, _)| outpoint)
        .collect::<HashSet<_>>();
    let mut created = HashMap::new();
    for block in blocks {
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

fn find_spent_outputs(
    resolver: &SpentOutputResolver,
    created: &HashMap<TransparentOutPoint, (BlockHeight, &TransparentOutputFact)>,
    batch: &[CanonicalBlockFacts],
    read_missing: &mut ReadMissing<'_>,
    counts: &mut SpentOutputResolutionCounts,
) -> Result<HashMap<TransparentOutPoint, FoundOutput>, CanonicalStoreError> {
    let requested = batch
        .iter()
        .flat_map(block_spent_outpoints)
        .map(|(outpoint, _)| outpoint)
        .collect::<HashSet<_>>();
    let mut found = HashMap::with_capacity(requested.len());
    let mut missing = Vec::new();
    for outpoint in requested {
        if let Some((created_height, output)) = created.get(&outpoint) {
            found.insert(
                outpoint,
                FoundOutput::Resolved(SpentOutput {
                    value_zat: output.value_zat,
                    lock: output.lock.clone(),
                    created_height: *created_height,
                }),
            );
            counts.in_run += 1;
        } else if let Some(output) = resolver.outputs.get(&outpoint) {
            found.insert(outpoint, FoundOutput::Resolved(output.clone()));
            counts.from_cache += 1;
        } else {
            missing.push(outpoint);
        }
    }
    if !missing.is_empty() {
        read_missing(&missing, &mut found, counts)?;
    }
    Ok(found)
}

/// Reads each of `missing` from the block that created it.
fn read_created_outputs(
    store: &impl CanonicalServingRead,
    missing: &[TransparentOutPoint],
    history_complete: bool,
    found: &mut HashMap<TransparentOutPoint, FoundOutput>,
    counts: &mut SpentOutputResolutionCounts,
) -> Result<(), CanonicalStoreError> {
    let mut by_transaction = BTreeMap::<TransactionId, Vec<TransparentOutPoint>>::new();
    for outpoint in missing {
        by_transaction
            .entry(outpoint.transaction_id)
            .or_default()
            .push(*outpoint);
    }
    let transaction_ids = by_transaction.keys().copied().collect::<Vec<_>>();
    let locations = super::reader::read_transaction_locations(store, &transaction_ids)?;
    let mut by_height = BTreeMap::<BlockHeight, Vec<(TransparentOutPoint, u32)>>::new();
    for ((_, outpoints), location) in by_transaction.into_iter().zip(locations) {
        let Some(location) = location else {
            if history_complete {
                return Err(unresolved(
                    outpoints[0],
                    "no retained transaction created the spent output",
                ));
            }
            for outpoint in outpoints {
                found.insert(outpoint, FoundOutput::BelowRetainedFloor);
                counts.below_retained_floor += 1;
            }
            continue;
        };
        by_height.entry(location.block_height).or_default().extend(
            outpoints
                .into_iter()
                .map(|outpoint| (outpoint, location.tx_index_in_block)),
        );
    }
    let heights = by_height.keys().copied().collect::<Vec<_>>();
    counts.creating_block_reads += heights.len() as u64;
    let ready = store.serving_ready_evidence();
    let by_height = by_height.into_values().collect::<Vec<_>>();
    visit_replay_facts_at_heights_with_cache(
        store.serving_context(),
        &ready,
        &heights,
        |index, block| {
            let Some(outpoints) = by_height.get(index) else {
                return Ok(());
            };
            for (outpoint, tx_index_in_block) in outpoints {
                let block = block
                    .as_ref()
                    .ok_or_else(|| unresolved(*outpoint, "the creating block is not retained"))?;
                let output = created_output(block, *outpoint, *tx_index_in_block)?;
                found.insert(*outpoint, FoundOutput::Resolved(output));
                counts.from_canonical += 1;
            }
            Ok::<_, CanonicalStoreError>(())
        },
    )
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

fn encode_block_row(
    block: &CanonicalBlockFacts,
    found: &HashMap<TransparentOutPoint, FoundOutput>,
) -> Result<Vec<u8>, CanonicalStoreError> {
    let spent = block_spent_outpoints(block).collect::<Vec<_>>();
    let count =
        u32::try_from(spent.len()).map_err(|_| CanonicalStoreError::SpentOutputCommitRefused {
            reason: "a block spends more than u32::MAX outputs".to_owned(),
        })?;
    let mut row = Vec::with_capacity(ROW_HEADER_LEN + spent.len() * 40);
    row.push(SPENT_OUTPUT_ROW_FORMAT);
    row.extend_from_slice(&block.block_header.block_hash.as_bytes());
    row.extend_from_slice(&count.to_be_bytes());
    for (outpoint, input_kind) in spent {
        match found.get(&outpoint) {
            Some(FoundOutput::Resolved(output)) => {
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
                row.push(ENTRY_RESOLVED);
                row.extend_from_slice(&output.value_zat.to_be_bytes());
                row.extend_from_slice(&output.created_height.value().to_be_bytes());
                encode_lock(&mut row, &output.lock)?;
            }
            Some(FoundOutput::BelowRetainedFloor) => row.push(ENTRY_BELOW_RETAINED_FLOOR),
            None => return Err(unresolved(outpoint, "the lookup returned no output")),
        }
    }
    Ok(row)
}

fn encode_lock(row: &mut Vec<u8>, lock: &TransparentLock) -> Result<(), CanonicalStoreError> {
    match lock {
        TransparentLock::Script { script_pub_key } => {
            let len = u32::try_from(script_pub_key.len()).map_err(|_| {
                CanonicalStoreError::SpentOutputCommitRefused {
                    reason: "a spent output script exceeds u32::MAX bytes".to_owned(),
                }
            })?;
            row.push(LOCK_SCRIPT);
            row.extend_from_slice(&len.to_be_bytes());
            row.extend_from_slice(script_pub_key);
        }
        TransparentLock::PostQuantum {
            format,
            scheme,
            commitment,
        } => {
            row.push(LOCK_POST_QUANTUM);
            row.push(*format);
            row.push(*scheme);
            row.extend_from_slice(commitment);
        }
    }
    Ok(())
}

/// One decoded row: the block it records and, per entry, the resolved entry
/// or `None` for an output created below the retained history.
struct DecodedRow<E = SpentOutput> {
    block: BlockId,
    entries: Vec<Option<E>>,
}

/// Decodes a resolved entry from its value, creating height, and the lock
/// bytes that follow them.
type EntryDecoder<E> = fn(u64, BlockHeight, &mut &[u8]) -> Result<E, &'static str>;

fn spent_output_entry(
    value_zat: u64,
    created_height: BlockHeight,
    cursor: &mut &[u8],
) -> Result<SpentOutput, &'static str> {
    Ok(SpentOutput {
        value_zat,
        lock: decode_lock(cursor)?,
        created_height,
    })
}

fn value_entry(
    value_zat: u64,
    _created_height: BlockHeight,
    cursor: &mut &[u8],
) -> Result<u64, &'static str> {
    skip_lock(cursor)?;
    Ok(value_zat)
}

#[cfg(test)]
fn decode_row(height: BlockHeight, row: &[u8]) -> Result<DecodedRow, CanonicalStoreError> {
    decode_row_with(height, row, spent_output_entry)
}

fn decode_row_with<E>(
    height: BlockHeight,
    row: &[u8],
    entry: EntryDecoder<E>,
) -> Result<DecodedRow<E>, CanonicalStoreError> {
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
    // Each entry takes at least one byte, so a count above the bytes left
    // cannot be honest and must not size an allocation.
    if usize::try_from(count).map_or(true, |count| count > cursor.len()) {
        return Err(invalid("entry count exceeds the row"));
    }
    let mut entries = Vec::with_capacity(usize::try_from(count).unwrap_or_default());
    for _ in 0..count {
        entries.push(decode_entry(&mut cursor, height, entry).map_err(invalid)?);
    }
    if !cursor.is_empty() {
        return Err(invalid("trailing bytes after the last entry"));
    }
    Ok(DecodedRow {
        block: BlockId::new(height, zinder_core::BlockHash::from_bytes(block_hash)),
        entries,
    })
}

fn decode_entry<E>(
    cursor: &mut &[u8],
    height: BlockHeight,
    entry: EntryDecoder<E>,
) -> Result<Option<E>, &'static str> {
    match take_array::<1>(cursor)? {
        [ENTRY_BELOW_RETAINED_FLOOR] => Ok(None),
        [ENTRY_RESOLVED] => {
            let value_zat = u64::from_be_bytes(take_array::<8>(cursor)?);
            let created_height = BlockHeight::new(u32::from_be_bytes(take_array::<4>(cursor)?));
            if created_height > height {
                return Err("a spent output was created above its spending block");
            }
            entry(value_zat, created_height, cursor).map(Some)
        }
        _ => Err("unknown entry kind"),
    }
}

/// Advances past one lock without copying its script.
fn skip_lock(cursor: &mut &[u8]) -> Result<(), &'static str> {
    match take_array::<1>(cursor)? {
        [LOCK_SCRIPT] => {
            let len = u32::from_be_bytes(take_array::<4>(cursor)?);
            take(
                cursor,
                usize::try_from(len).map_err(|_| "script length exceeds usize")?,
            )?;
        }
        [LOCK_POST_QUANTUM] => {
            take(cursor, 2 + 32)?;
        }
        _ => return Err("unknown lock kind"),
    }
    Ok(())
}

fn decode_lock(cursor: &mut &[u8]) -> Result<TransparentLock, &'static str> {
    match take_array::<1>(cursor)? {
        [LOCK_SCRIPT] => {
            let len = u32::from_be_bytes(take_array::<4>(cursor)?);
            let len = usize::try_from(len).map_err(|_| "script length exceeds usize")?;
            Ok(TransparentLock::script(take(cursor, len)?))
        }
        [LOCK_POST_QUANTUM] => {
            let [format, scheme] = take_array::<2>(cursor)?;
            Ok(TransparentLock::PostQuantum {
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

const fn block_id(block: &CanonicalBlockFacts) -> BlockId {
    BlockId::new(block.block_header.height, block.block_header.block_hash)
}

/// Returns the highest recorded height, or `None` when nothing is recorded.
pub(super) fn read_recorded_through(
    store: &impl CanonicalServingRead,
) -> Result<Option<BlockHeight>, CanonicalStoreError> {
    let db = &store.serving_open().db;
    let family = column_family(db, BLOCK_SPENT_OUTPUTS_COLUMN_FAMILY)?;
    let Some(last) = db.iterator_cf(&family, IteratorMode::End).next() else {
        return Ok(None);
    };
    let (key, _) = last.map_err(|source| CanonicalStoreError::RocksDbOperation {
        operation: "spent-output recorded height read",
        source,
    })?;
    decode_height_key_ascending(&key).map(Some).map_err(|_| {
        CanonicalStoreError::SpentOutputRecordInvalid {
            height: BlockHeight::new(0),
            reason: "a spent-output key is not a height".to_owned(),
        }
    })
}

/// Returns the next run of visible blocks above the recorded heights, at
/// most [`MAX_SPENT_OUTPUT_RUN_BLOCKS`] long, or `None` when every visible
/// block is recorded.
pub(super) fn next_unrecorded_range(
    store: &impl CanonicalServingRead,
) -> Result<Option<BlockHeightRange>, CanonicalStoreError> {
    let start = next_record_start(store)?;
    let visible = store.serving_ready_evidence().visible_tip.height;
    Ok(start.filter(|start| *start <= visible).map(|start| {
        let end = start
            .value()
            .saturating_add(MAX_SPENT_OUTPUT_RUN_BLOCKS - 1)
            .min(visible.value());
        BlockHeightRange::inclusive(start, BlockHeight::new(end))
    }))
}

/// Returns the height the next recorded run starts at: right above the
/// highest recorded height, or the first retained block when none is
/// recorded.
fn next_record_start(
    store: &impl CanonicalServingRead,
) -> Result<Option<BlockHeight>, CanonicalStoreError> {
    let first_retained = store.serving_ready_evidence().first_retained_block.height;
    Ok(read_recorded_through(store)?.map_or(Some(first_retained), BlockHeight::next))
}

/// Reads the rows at `heights`, in request order.
fn read_rows<E>(
    store: &impl CanonicalServingRead,
    heights: &[BlockHeight],
    entry: EntryDecoder<E>,
) -> Result<Vec<Option<DecodedRow<E>>>, CanonicalStoreError> {
    let db = &store.serving_open().db;
    let family = column_family(db, BLOCK_SPENT_OUTPUTS_COLUMN_FAMILY)?;
    let keys = heights
        .iter()
        .copied()
        .map(encode_block_position)
        .collect::<Vec<_>>();
    db.batched_multi_get_cf_slice(&family, keys.iter().map(<[u8; 4]>::as_slice), false)
        .into_iter()
        .zip(heights)
        .map(|(row, height)| {
            row.map_err(|source| CanonicalStoreError::RocksDbOperation {
                operation: "spent-output row read",
                source,
            })?
            .map(|row| decode_row_with(*height, &row, entry))
            .transpose()
        })
        .collect()
}

/// Converts a decoded row into its resolved entries, failing on an output
/// created below the retained history.
fn resolved_entries<E>(
    row: DecodedRow<E>,
    spent: impl Iterator<Item = TransparentOutPoint>,
) -> Result<Vec<E>, CanonicalStoreError> {
    let height = row.block.height;
    row.entries
        .into_iter()
        .zip(spent)
        .map(|(entry, outpoint)| {
            entry.ok_or(CanonicalStoreError::SpentOutputBelowRetainedFloor { height, outpoint })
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
    for replay in CanonicalReplayRangeScan::new(store.serving_context(), &ready, range)? {
        let block = replay?.into_facts();
        let height = block.block_header.height;
        let row = read_rows(store, &[height], spent_output_entry)?
            .pop()
            .flatten()
            .ok_or(CanonicalStoreError::SpentOutputsNotRecorded { height })?;
        visitor(resolve_block(block, row)?)?;
    }
    Ok(())
}

/// Reads the spent outputs recorded for each of `heights`, in request order.
///
/// A height without a row, because it lies outside the retained visible
/// chain or is not recorded yet, reads as `None`.
pub(super) fn read_block_spent_outputs_at_heights(
    store: &impl CanonicalServingRead,
    heights: &[BlockHeight],
) -> Result<Vec<Option<BlockSpentOutputs>>, CanonicalStoreError> {
    Ok(read_checked_rows(store, heights, spent_output_entry)?
        .into_iter()
        .map(|row| {
            row.map(|(block, spent_outputs)| BlockSpentOutputs {
                block,
                spent_outputs,
            })
        })
        .collect())
}

/// Reads the values of the outputs recorded for each of `heights`, in request
/// order, without decoding their locks.
///
/// Heights read as [`read_block_spent_outputs_at_heights`] reads them.
pub(super) fn read_block_spent_output_values_at_heights(
    store: &impl CanonicalServingRead,
    heights: &[BlockHeight],
) -> Result<Vec<Option<BlockSpentOutputValues>>, CanonicalStoreError> {
    Ok(read_checked_rows(store, heights, value_entry)?
        .into_iter()
        .map(|row| row.map(|(block, values_zat)| BlockSpentOutputValues { block, values_zat }))
        .collect())
}

/// A row checked against its block: the block and its resolved entries.
type CheckedRow<E> = (BlockId, Vec<E>);

/// Reads the rows at `heights` and checks each against the block the store
/// holds at its height.
fn read_checked_rows<E>(
    store: &impl CanonicalServingRead,
    heights: &[BlockHeight],
    entry: EntryDecoder<E>,
) -> Result<Vec<Option<CheckedRow<E>>>, CanonicalStoreError> {
    let ready = store.serving_ready_evidence();
    let mut rows = read_rows(store, heights, entry)?;
    let recorded_heights = heights
        .iter()
        .zip(&rows)
        .filter(|(_, row)| row.is_some())
        .map(|(height, _)| *height)
        .collect::<Vec<_>>();
    let mut blocks = Vec::new();
    blocks.resize_with(recorded_heights.len(), || None);
    visit_replay_facts_at_heights_with_cache(
        store.serving_context(),
        &ready,
        &recorded_heights,
        |index, block| {
            if let Some(slot) = blocks.get_mut(index) {
                *slot = block;
            }
            Ok::<_, CanonicalStoreError>(())
        },
    )?;
    let mut blocks = blocks.into_iter();
    let mut recorded = Vec::with_capacity(heights.len());
    for (height, row) in heights.iter().zip(rows.iter_mut()) {
        let Some(row) = row.take() else {
            recorded.push(None);
            continue;
        };
        // A row outside the retained visible chain belongs to no block a
        // reader can see.
        let Some(block) = blocks.next().flatten() else {
            if *height < ready.first_retained_block.height || *height > ready.visible_tip.height {
                recorded.push(None);
                continue;
            }
            return Err(CanonicalStoreError::SpentOutputRecordInvalid {
                height: *height,
                reason: "the store holds a row but no block at its height".to_owned(),
            });
        };
        let row = check_row_block(&block, row)?;
        let block_id = row.block;
        recorded.push(Some((
            block_id,
            resolved_entries(
                row,
                block_spent_outpoints(&block).map(|(outpoint, _)| outpoint),
            )?,
        )));
    }
    Ok(recorded)
}

fn check_row_block<E>(
    block: &CanonicalBlockFacts,
    row: DecodedRow<E>,
) -> Result<DecodedRow<E>, CanonicalStoreError> {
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
    Ok(row)
}

fn resolve_block(
    block: CanonicalBlockFacts,
    row: DecodedRow,
) -> Result<ResolvedBlockFacts, CanonicalStoreError> {
    let row = check_row_block(&block, row)?;
    let height = block.block_header.height;
    let spent = BlockSpentOutputs {
        block: row.block,
        spent_outputs: resolved_entries(
            row,
            block_spent_outpoints(&block)
                .map(|(outpoint, _)| outpoint)
                .collect::<Vec<_>>()
                .into_iter(),
        )?,
    };
    ResolvedBlockFacts::new(block, spent).map_err(|error| {
        CanonicalStoreError::SpentOutputRecordInvalid {
            height,
            reason: error.to_string(),
        }
    })
}

/// Rows a committed run wrote.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SpentOutputCommit {
    /// Highest height recorded after the commit.
    pub recorded_through: BlockHeight,
    /// Rows the commit wrote.
    pub rows_written: usize,
}

impl RocksDbCanonicalStore {
    /// Records a resolved run's rows in one batch.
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
        let Some((first, last)) = run.blocks() else {
            return Ok(None);
        };
        let expected_start = next_record_start(self)?;
        if expected_start != Some(first.height) {
            return Err(CanonicalStoreError::SpentOutputCommitRefused {
                reason: format!(
                    "the run starts at height {}, not right above the recorded heights",
                    first.height.value()
                ),
            });
        }
        if last.height > self.ready_evidence.visible_tip.height {
            return Err(CanonicalStoreError::SpentOutputCommitRefused {
                reason: "the run ends above the visible tip".to_owned(),
            });
        }
        let db = &self.bounded_open.db;
        let family = column_family(db, BLOCK_SPENT_OUTPUTS_COLUMN_FAMILY)?;
        let mut batch = WriteBatch::default();
        for (block, row) in &run.rows {
            let stored = read_block_header_at(self, block.height)?.map(|header| header.block_hash);
            if stored != Some(block.hash) {
                return Err(CanonicalStoreError::SpentOutputCommitRefused {
                    reason: format!(
                        "the run was resolved on another chain at height {}",
                        block.height.value()
                    ),
                });
            }
            batch.put_cf(&family, encode_block_position(block.height), row);
        }
        db.write(&batch)
            .map_err(|source| CanonicalStoreError::RocksDbOperation {
                operation: "spent-output commit",
                source,
            })?;
        Ok(Some(SpentOutputCommit {
            recorded_through: last.height,
            rows_written: run.rows.len(),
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
            let run = resolve_spent_output_run(self, resolver, range)?;
            if self.commit_spent_outputs(&run)?.is_none() {
                break;
            }
        }
        read_recorded_through(self)
    }
}

#[cfg(test)]
mod tests {
    use zinder_core::{
        BlockHash, BlockHeaderArtifact, CanonicalTransactionFacts, LockTime, PrivacyShape,
        SerializedBytesDigest, TransactionComponentCounts, TransactionIntrinsicValueBalances,
        TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentLock,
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

    fn encoded(block_hash: [u8; 32], entries: &[Option<SpentOutput>]) -> Vec<u8> {
        let mut row = vec![SPENT_OUTPUT_ROW_FORMAT];
        row.extend_from_slice(&block_hash);
        row.extend_from_slice(
            &u32::try_from(entries.len())
                .unwrap_or(u32::MAX)
                .to_be_bytes(),
        );
        for entry in entries {
            match entry {
                Some(output) => {
                    row.push(ENTRY_RESOLVED);
                    row.extend_from_slice(&output.value_zat.to_be_bytes());
                    row.extend_from_slice(&output.created_height.value().to_be_bytes());
                    assert!(encode_lock(&mut row, &output.lock).is_ok());
                }
                None => row.push(ENTRY_BELOW_RETAINED_FLOOR),
            }
        }
        row
    }

    #[test]
    fn a_row_round_trips_script_post_quantum_and_below_floor_entries() -> Result<(), String> {
        let entries = vec![
            Some(output(
                5_000,
                TransparentLock::script(vec![0x76, 0xa9, 0x14]),
                7,
            )),
            None,
            Some(output(
                u64::MAX,
                TransparentLock::PostQuantum {
                    format: 1,
                    scheme: 2,
                    commitment: [0x5a; 32],
                },
                9,
            )),
            Some(output(0, TransparentLock::script(Vec::new()), 0)),
        ];
        let row = encoded([0x11; 32], &entries);
        let decoded = decode_row(BlockHeight::new(10), &row).map_err(|error| error.to_string())?;
        assert_eq!(
            decoded.block,
            BlockId::new(BlockHeight::new(10), BlockHash::from_bytes([0x11; 32]))
        );
        assert_eq!(decoded.entries, entries);
        Ok(())
    }

    #[test]
    fn a_damaged_row_is_refused() {
        let entries = vec![Some(output(1, TransparentLock::script(vec![1, 2, 3]), 3))];
        let row = encoded([0x22; 32], &entries);
        let height = BlockHeight::new(4);
        for damaged in [
            row[..row.len() - 1].to_vec(),
            [row.as_slice(), &[0]].concat(),
            [&[2_u8][..], &row[1..]].concat(),
        ] {
            assert!(
                matches!(
                    decode_row(height, &damaged),
                    Err(CanonicalStoreError::SpentOutputRecordInvalid { .. })
                ),
                "{damaged:?}"
            );
        }
        let mut huge_count = row;
        huge_count[33..37].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(decode_row(height, &huge_count).is_err());
    }

    #[test]
    fn an_output_created_above_its_spending_height_is_refused() {
        let row = encoded(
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
    }

    #[test]
    fn value_reads_skip_locks_and_match_full_reads() -> Result<(), String> {
        let entries = vec![
            Some(output(5_000, TransparentLock::script(vec![0x51; 300]), 7)),
            None,
            Some(output(
                9,
                TransparentLock::PostQuantum {
                    format: 1,
                    scheme: 2,
                    commitment: [0x5a; 32],
                },
                9,
            )),
        ];
        let row = encoded([0x44; 32], &entries);
        let height = BlockHeight::new(10);
        let values =
            decode_row_with(height, &row, value_entry).map_err(|error| error.to_string())?;
        assert_eq!(values.entries, [Some(5_000), None, Some(9)]);
        assert!(decode_row_with(height, &row[..row.len() - 1], value_entry).is_err());
        Ok(())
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
    /// path, and returns the rows, the run's bytes, and each lookup's size.
    fn encode_with_lookups(
        resolver: &SpentOutputResolver,
        blocks: &[CanonicalBlockFacts],
    ) -> Result<(Vec<EncodedRow>, u64, Vec<usize>), String> {
        let mut lookups = Vec::new();
        let mut read_missing =
            |missing: &[TransparentOutPoint],
             found: &mut HashMap<TransparentOutPoint, FoundOutput>,
             _: &mut SpentOutputResolutionCounts| {
                lookups.push(missing.len());
                for outpoint in missing {
                    let lock = TransparentLock::script(vec![0x51; 100]);
                    found.insert(*outpoint, FoundOutput::Resolved(output(1, lock, 1)));
                }
                Ok(())
            };
        let mut counts = SpentOutputResolutionCounts::default();
        let (rows, run_bytes) = encode_run_rows(resolver, blocks, &mut read_missing, &mut counts)
            .map_err(|error| error.to_string())?;
        Ok((rows, run_bytes, lookups))
    }

    #[test]
    fn a_run_resolves_spends_in_batches_and_ends_at_its_size() -> Result<(), String> {
        let blocks = [
            spending_block(10, 10, &outpoints(1, 3_000)),
            spending_block(11, 10, &outpoints(2, 3_000)),
            spending_block(12, 10, &outpoints(3, 3_000)),
        ];

        // The first batch ends at the block whose spends reach the batch
        // bound, and every block's row is encoded.
        let (rows, run_bytes, lookups) =
            encode_with_lookups(&SpentOutputResolver::new(0), &blocks)?;
        assert_eq!(lookups, [6_000, 3_000]);
        assert_eq!(rows.len(), 3);
        let row_bytes = rows.iter().map(|(_, row)| row.len() as u64).sum::<u64>();
        assert_eq!(run_bytes, 30 + row_bytes);

        // A run size the first block's row reaches ends the run there, after
        // resolving only the first batch.
        let first_row_bytes = rows.first().map_or(0, |(_, row)| row.len() as u64);
        let resolver = SpentOutputResolver::new(0).with_max_run_bytes(first_row_bytes);
        let (rows, _, lookups) = encode_with_lookups(&resolver, &blocks)?;
        assert_eq!(lookups, [6_000]);
        assert_eq!(rows.len(), 1);
        Ok(())
    }
}
