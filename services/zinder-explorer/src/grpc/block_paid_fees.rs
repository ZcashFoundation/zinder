//! Shared paid-fee computation and bounded sub-batch hydration for canonical blocks.

use std::collections::{BTreeMap, HashMap, HashSet};

use tokio_stream::StreamExt as _;
use tonic::Status;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, CanonicalTransactionFacts, ChainEpoch, PendingTransactionFee,
    TransactionFeeBasis, TransactionId, TransparentOutPoint, block_spent_outpoints,
};
use zinder_proto::v1::explorer::{BlockSummary, CoinbaseTransactionSummary};
use zinder_query::CanonicalReader;

use super::canonical_read::{
    ExplorerCanonicalSource, encode_coinbase_summary, internal_storage_error,
};
use super::error::ExplorerError;

const DEFAULT_FEE_HYDRATION_SUBBATCH_BLOCKS: usize = 64;
const DEFAULT_FEE_HYDRATION_MAX_INPUTS: usize = 16_384;
const DEFAULT_FEE_HYDRATION_MAX_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_FEE_HYDRATION_MAX_PARENT_REPLAYS: usize = 256;
const RESOLVED_PREVOUT_ENTRY_BYTES: usize = 64;
/// Most spent-output entries one record read returns.
///
/// A read still covers a whole block that holds more. Reads decode values
/// only, so each entry costs a few bytes whatever its script.
const RECORD_READ_MAX_ENTRIES: usize = 1_024;

/// Request-wide resource bounds for hydrating block paid fees across canonical sub-batches.
///
/// Bounding sub-batch size and cumulative input, byte, and parent-replay work keeps
/// read-lock windows short for concurrent secondary catch-up and bounds peak memory
/// when a 1,024-block production query spans many historical parent blocks.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FeeHydrationBudget {
    /// Maximum number of requested blocks hydrated under a single read guard.
    pub(crate) subbatch_blocks: usize,
    /// Maximum transparent inputs across all requested blocks in one request.
    pub(crate) remaining_inputs: usize,
    /// Approximate memory budget for retained fee inputs and external prevout maps.
    pub(crate) remaining_bytes: usize,
    /// Maximum distinct historical parent block replays across the request.
    pub(crate) remaining_parent_replays: usize,
    /// Stops subsequent sub-batches once the request fee budget is exhausted.
    pub(crate) stop_on_exhaustion: bool,
    /// First `matched` index whose paid-fee hydration exhausted a request budget.
    pub(crate) first_exhausted_index: Option<usize>,
    inputs_exhausted: bool,
    parents_exhausted: bool,
}

impl Default for FeeHydrationBudget {
    fn default() -> Self {
        Self {
            subbatch_blocks: DEFAULT_FEE_HYDRATION_SUBBATCH_BLOCKS,
            remaining_inputs: DEFAULT_FEE_HYDRATION_MAX_INPUTS,
            remaining_bytes: DEFAULT_FEE_HYDRATION_MAX_BYTES,
            remaining_parent_replays: DEFAULT_FEE_HYDRATION_MAX_PARENT_REPLAYS,
            stop_on_exhaustion: false,
            first_exhausted_index: None,
            inputs_exhausted: false,
            parents_exhausted: false,
        }
    }
}

impl FeeHydrationBudget {
    pub(crate) fn for_time_range() -> Self {
        Self {
            stop_on_exhaustion: true,
            ..Self::default()
        }
    }

    fn record_exhaustion(&mut self, block_index: usize) {
        self.first_exhausted_index = Some(
            self.first_exhausted_index
                .map_or(block_index, |prev| prev.min(block_index)),
        );
    }

    /// Charges a block's fee inputs. An exhausted parent-replay budget does
    /// not refuse them, because a recorded block resolves its inputs without
    /// replaying parents.
    fn reserve_block_inputs(&mut self, block_index: usize, inputs: &BlockFeeInputs) -> bool {
        if self.inputs_exhausted {
            self.record_exhaustion(block_index);
            return false;
        }
        let estimated = inputs.estimated_total_bytes();
        if inputs.transparent_input_count > self.remaining_inputs
            || estimated > self.remaining_bytes
        {
            self.inputs_exhausted = true;
            self.record_exhaustion(block_index);
            return false;
        }
        self.remaining_inputs -= inputs.transparent_input_count;
        self.remaining_bytes -= estimated;
        true
    }

    fn reserve_block_parents(&mut self, block_index: usize, additional_parents: usize) -> bool {
        if self.parents_exhausted {
            self.record_exhaustion(block_index);
            return false;
        }
        if additional_parents > self.remaining_parent_replays {
            self.parents_exhausted = true;
            self.record_exhaustion(block_index);
            return false;
        }
        self.remaining_parent_replays -= additional_parents;
        true
    }
}

/// What a sub-batch keeps for one block's paid fees until previous outputs resolve.
enum RetainedBlockFees {
    /// Every fee in the block is known without a previous output, so only
    /// their total is kept.
    Total(Option<u64>),
    /// Fee inputs the request budget admitted.
    Inputs(BlockFeeInputs),
}

impl RetainedBlockFees {
    /// Reads the paid fees of the block at `block_index` from `transactions`.
    ///
    /// Returns `None` when the block's total is unknowable or `budget` refuses
    /// its inputs.
    fn retain(
        transactions: &[CanonicalTransactionFacts],
        block_index: usize,
        budget: &mut FeeHydrationBudget,
    ) -> Option<Self> {
        let fee_inputs = BlockFeeInputs::from_transactions(transactions)?;
        if fee_inputs.needs_no_input_values() {
            return Some(Self::Total(fee_inputs.compute_paid_fees(|_| None)));
        }
        budget
            .reserve_block_inputs(block_index, &fee_inputs)
            .then_some(Self::Inputs(fee_inputs))
    }
}

/// Extracted per-block transparent inputs, intra-block outputs, and fee bases.
pub(crate) struct BlockFeeInputs {
    intra_block_outputs: HashMap<TransparentOutPoint, u64>,
    non_coinbase_txs: Vec<TxFeeInputs>,
    external_outpoints: Vec<TransparentOutPoint>,
    transparent_input_count: usize,
    estimated_bytes: usize,
}

enum TxFeeInputs {
    Known {
        fee_zat: u64,
    },
    NeedsInputValues {
        spent_outpoints: Vec<TransparentOutPoint>,
        pending: PendingTransactionFee,
    },
}

impl BlockFeeInputs {
    /// Collects each non-coinbase transaction's fee basis and spent outpoints from
    /// `transactions`.
    ///
    /// Returns `None` when the block's fee total is unknowable before any previous output
    /// is resolved: a non-coinbase transaction whose fee basis is
    /// [`TransactionFeeBasis::Unknown`] or refused as an impossible fee. A transaction whose
    /// fee is known without previous outputs adds no outpoint and spends no input budget.
    pub(crate) fn from_transactions(transactions: &[CanonicalTransactionFacts]) -> Option<Self> {
        let mut intra_block_outputs = HashMap::new();
        let mut non_coinbase_txs = Vec::new();
        let mut external_outpoints = Vec::new();
        let mut transparent_input_count = 0_usize;

        for transaction in transactions {
            let txid = transaction.public_facts.transaction_id;
            if !transaction.public_facts.is_coinbase {
                let parsed = collect_non_coinbase_tx_fee_inputs(
                    transaction,
                    &intra_block_outputs,
                    &mut external_outpoints,
                    &mut transparent_input_count,
                )?;
                non_coinbase_txs.push(parsed);
            }
            for output in &transaction.transparent_outputs {
                intra_block_outputs.insert(
                    TransparentOutPoint::new(txid, output.output_index),
                    output.value_zat,
                );
            }
        }

        let estimated_bytes = estimate_block_fee_input_bytes(
            &intra_block_outputs,
            &non_coinbase_txs,
            transparent_input_count,
            &external_outpoints,
        );
        Some(Self {
            intra_block_outputs,
            non_coinbase_txs,
            external_outpoints,
            transparent_input_count,
            estimated_bytes,
        })
    }

    /// Computes total paid fees collected by the block in zatoshis.
    ///
    /// Each transaction's fee is [`zinder_core::transaction_fee_zat`]'s. The total is `None`
    /// when a previous output is unresolved or a transaction's facts give an impossible fee.
    pub(crate) fn compute_paid_fees(
        &self,
        lookup_external_zat: impl Fn(&TransparentOutPoint) -> Option<u64>,
    ) -> Option<u64> {
        let mut total_paid_fee_zat = 0_u64;
        for transaction in &self.non_coinbase_txs {
            let tx_fee_zat = match transaction {
                TxFeeInputs::Known { fee_zat } => *fee_zat,
                TxFeeInputs::NeedsInputValues {
                    spent_outpoints,
                    pending,
                } => {
                    let input_values_zat = spent_outpoints.iter().map(|outpoint| {
                        self.intra_block_outputs
                            .get(outpoint)
                            .copied()
                            .or_else(|| lookup_external_zat(outpoint))
                    });
                    pending.fee_zat(input_values_zat).ok().flatten()?
                }
            };
            total_paid_fee_zat = total_paid_fee_zat.checked_add(tx_fee_zat)?;
        }
        Some(total_paid_fee_zat)
    }

    /// Returns whether every fee in the block is known without a previous
    /// output, so its total spends no hydration budget.
    const fn needs_no_input_values(&self) -> bool {
        self.transparent_input_count == 0
    }

    fn estimated_total_bytes(&self) -> usize {
        self.estimated_bytes.saturating_add(
            self.external_outpoints
                .len()
                .saturating_mul(RESOLVED_PREVOUT_ENTRY_BYTES),
        )
    }
}

fn collect_non_coinbase_tx_fee_inputs(
    transaction: &CanonicalTransactionFacts,
    intra_block_outputs: &HashMap<TransparentOutPoint, u64>,
    external_outpoints: &mut Vec<TransparentOutPoint>,
    transparent_input_count: &mut usize,
) -> Option<TxFeeInputs> {
    let basis = TransactionFeeBasis::new(
        &transaction.public_facts,
        Some(transaction.intrinsic_value_balances),
        transaction
            .transparent_inputs
            .iter()
            .map(|input| input.spent_outpoint),
        transaction
            .transparent_outputs
            .iter()
            .map(|output| output.value_zat),
    )
    .ok()?;
    let pending = match basis {
        TransactionFeeBasis::Known { fee_zat } => return Some(TxFeeInputs::Known { fee_zat }),
        TransactionFeeBasis::NeedsInputValues(pending) => pending,
        TransactionFeeBasis::Unknown => return None,
    };
    let mut spent_outpoints = Vec::with_capacity(transaction.transparent_inputs.len());
    for input in &transaction.transparent_inputs {
        *transparent_input_count = transparent_input_count.saturating_add(1);
        if !intra_block_outputs.contains_key(&input.spent_outpoint) {
            external_outpoints.push(input.spent_outpoint);
        }
        spent_outpoints.push(input.spent_outpoint);
    }
    Some(TxFeeInputs::NeedsInputValues {
        spent_outpoints,
        pending,
    })
}

fn estimate_block_fee_input_bytes(
    intra_block_outputs: &HashMap<TransparentOutPoint, u64>,
    non_coinbase_txs: &[TxFeeInputs],
    transparent_input_count: usize,
    external_outpoints: &[TransparentOutPoint],
) -> usize {
    intra_block_outputs
        .capacity()
        .saturating_mul(std::mem::size_of::<(TransparentOutPoint, u64)>() + 16)
        .saturating_add(
            non_coinbase_txs
                .len()
                .saturating_mul(std::mem::size_of::<TxFeeInputs>()),
        )
        .saturating_add(
            transparent_input_count.saturating_mul(std::mem::size_of::<TransparentOutPoint>()),
        )
        .saturating_add(
            external_outpoints
                .len()
                .saturating_mul(std::mem::size_of::<TransparentOutPoint>()),
        )
}

/// Hydrates coinbase summaries and paid block fees in bounded sub-batches under pinned-epoch reads.
pub(crate) async fn hydrate_coinbase_and_paid_fees_with_budget(
    canonical_store: &ExplorerCanonicalSource,
    epoch: ChainEpoch,
    matched: &mut [(BlockHeight, BlockHash, u32, BlockSummary)],
    budget: &mut FeeHydrationBudget,
) -> Result<Vec<Option<CoinbaseTransactionSummary>>, Status> {
    if matched.is_empty() {
        return Ok(Vec::new());
    }
    let subbatch_blocks = budget.subbatch_blocks.max(1);
    let mut coinbases = vec![None; matched.len()];
    let mut offset = 0_usize;
    while offset < matched.len() {
        let end = offset.saturating_add(subbatch_blocks).min(matched.len());
        hydrate_subbatch(
            canonical_store,
            epoch,
            HydrateSubbatchTarget {
                matched: &mut matched[offset..end],
                coinbases: &mut coinbases[offset..end],
                offset,
            },
            budget,
        )
        .await?;
        if budget.stop_on_exhaustion && budget.first_exhausted_index.is_some() {
            break;
        }
        offset = end;
    }
    Ok(coinbases)
}

struct HydrateSubbatchTarget<'a> {
    matched: &'a mut [(BlockHeight, BlockHash, u32, BlockSummary)],
    coinbases: &'a mut [Option<CoinbaseTransactionSummary>],
    offset: usize,
}

async fn hydrate_subbatch(
    canonical_store: &ExplorerCanonicalSource,
    epoch: ChainEpoch,
    target: HydrateSubbatchTarget<'_>,
    budget: &mut FeeHydrationBudget,
) -> Result<(), Status> {
    let HydrateSubbatchTarget {
        matched: chunk_matched,
        coinbases: chunk_coinbases,
        offset,
    } = target;
    let (reader, verified_epoch) = canonical_store
        .resolve_pinned_reader(Some(epoch.id.value()))
        .await?;
    let heights: Vec<BlockHeight> = chunk_matched
        .iter()
        .map(|(height, _, _, _)| *height)
        .collect();
    let mut block_fee_inputs: Vec<Option<BlockFeeInputs>> = Vec::with_capacity(chunk_matched.len());
    block_fee_inputs.resize_with(chunk_matched.len(), || None);
    let mut record_needs: Vec<RecordNeeds> = vec![RecordNeeds::default(); chunk_matched.len()];
    let mut known_paid_fees: Vec<Option<u64>> = vec![None; chunk_matched.len()];

    let mut stream = reader.stream_block_replay_facts_at_heights(heights);
    let mut idx = 0usize;
    while let Some(next_facts) = stream.next().await {
        let (_, maybe_facts) = next_facts.map_err(internal_storage_error)?;
        let Some(facts) = maybe_facts else {
            idx += 1;
            continue;
        };
        let Some((_, expected_hash, _, _)) = chunk_matched.get(idx) else {
            return Err(ExplorerError::internal("replay height index out of bounds").into());
        };
        if facts.block_header.block_hash != *expected_hash {
            return Err(ExplorerError::unsatisfied_precondition(
                "canonical replay block hash disagrees with canonical header",
            )
            .into());
        }
        chunk_coinbases[idx] = encode_coinbase_summary(&facts)?;
        match RetainedBlockFees::retain(&facts.transactions, offset + idx, budget) {
            Some(RetainedBlockFees::Total(paid_fees)) => known_paid_fees[idx] = paid_fees,
            Some(RetainedBlockFees::Inputs(fee_inputs)) => {
                record_needs[idx] = RecordNeeds::of(
                    block_spent_outpoints(&facts).map(|(outpoint, _)| outpoint),
                    &fee_inputs.external_outpoints,
                );
                block_fee_inputs[idx] = Some(fee_inputs);
            }
            None => {}
        }
        idx += 1;
    }

    let mut external_prevouts = read_recorded_prevouts(
        reader.as_ref(),
        chunk_matched,
        &record_needs,
        &mut block_fee_inputs,
    )
    .await?;
    external_prevouts.extend(
        resolve_subbatch_external_prevouts(
            reader.as_ref(),
            verified_epoch.visible_tip_height,
            offset,
            &mut block_fee_inputs,
            budget,
        )
        .await?,
    );

    for (((_, _, _, summary), fee_inputs), known_paid_fees) in chunk_matched
        .iter_mut()
        .zip(block_fee_inputs)
        .zip(known_paid_fees)
    {
        summary.paid_fees_collected_zat = known_paid_fees.or_else(|| {
            fee_inputs.as_ref().and_then(|inputs| {
                inputs.compute_paid_fees(|outpoint| external_prevouts.get(outpoint).copied())
            })
        });
    }
    Ok(())
}

type TxLocationMap = HashMap<TransactionId, (BlockHeight, BlockHash)>;

/// The record entries one block's fee needs.
#[derive(Clone, Debug, Default)]
struct RecordNeeds {
    /// Entries in the block's record, one per outpoint the block spends.
    entries: usize,
    /// Record position and outpoint of each input whose value the fee
    /// budget charged.
    positions: Vec<(usize, TransparentOutPoint)>,
}

impl RecordNeeds {
    /// Locates `external_outpoints` among the outpoints a block spends,
    /// given in record order.
    fn of(
        spent_outpoints: impl Iterator<Item = TransparentOutPoint>,
        external_outpoints: &[TransparentOutPoint],
    ) -> Self {
        let external = external_outpoints.iter().collect::<HashSet<_>>();
        let mut needs = Self::default();
        for (position, outpoint) in spent_outpoints.enumerate() {
            needs.entries += 1;
            if external.contains(&outpoint) {
                needs.positions.push((position, outpoint));
            }
        }
        needs
    }
}

/// Reads the spent-output record of each sub-batch block that spends an
/// output from an earlier block, and returns the values the fees need.
///
/// A block with a record needs no parent replay, so its external outpoints
/// are cleared; a block without one keeps them for the bounded parent replay.
/// The reads decode values only and keep those of the charged inputs.
async fn read_recorded_prevouts(
    reader: &dyn CanonicalReader,
    chunk_matched: &[(BlockHeight, BlockHash, u32, BlockSummary)],
    record_needs: &[RecordNeeds],
    block_fee_inputs: &mut [Option<BlockFeeInputs>],
) -> Result<HashMap<TransparentOutPoint, u64>, Status> {
    let pending: Vec<(usize, BlockId)> = block_fee_inputs
        .iter()
        .zip(chunk_matched)
        .enumerate()
        .filter(|(_, (inputs, _))| {
            inputs
                .as_ref()
                .is_some_and(|inputs| !inputs.external_outpoints.is_empty())
        })
        .map(|(index, (_, (height, hash, _, _)))| (index, BlockId::new(*height, *hash)))
        .collect();
    let mut values = HashMap::new();
    let mut rest = pending.as_slice();
    while !rest.is_empty() {
        let (chunk, remaining) = rest.split_at(record_read_len(rest, record_needs));
        rest = remaining;
        let heights: Vec<BlockHeight> = chunk.iter().map(|(_, block)| block.height).collect();
        let records = reader
            .block_spent_output_values_at_heights(&heights)
            .await
            .map_err(internal_storage_error)?;
        for (&(index, block), record) in chunk.iter().zip(records) {
            let Some(record) = record else {
                continue;
            };
            let (Some(needs), Some(Some(inputs))) =
                (record_needs.get(index), block_fee_inputs.get_mut(index))
            else {
                continue;
            };
            if record.block != block || record.values_zat.len() != needs.entries {
                return Err(record_disagrees());
            }
            for (position, outpoint) in &needs.positions {
                let value_zat = record
                    .values_zat
                    .get(*position)
                    .copied()
                    .ok_or_else(record_disagrees)?;
                values.insert(*outpoint, value_zat);
            }
            inputs.external_outpoints.clear();
        }
    }
    Ok(values)
}

fn record_disagrees() -> Status {
    ExplorerError::unsatisfied_precondition(
        "canonical spent-output record disagrees with its block",
    )
    .into()
}

/// Returns how many leading `pending` blocks one record read covers: at least
/// one, then as many as fit [`RECORD_READ_MAX_ENTRIES`].
fn record_read_len(pending: &[(usize, BlockId)], record_needs: &[RecordNeeds]) -> usize {
    let mut entries = 0_usize;
    let mut len = 0;
    for (index, _) in pending {
        entries = entries.saturating_add(record_needs.get(*index).map_or(0, |needs| needs.entries));
        if len > 0 && entries > RECORD_READ_MAX_ENTRIES {
            break;
        }
        len += 1;
    }
    len
}

async fn resolve_subbatch_external_prevouts(
    reader: &dyn CanonicalReader,
    visible_tip_height: BlockHeight,
    offset: usize,
    block_fee_inputs: &mut [Option<BlockFeeInputs>],
    budget: &mut FeeHydrationBudget,
) -> Result<HashMap<TransparentOutPoint, u64>, Status> {
    let tx_locations =
        lookup_subbatch_tx_locations(reader, visible_tip_height, block_fee_inputs).await?;
    let (selected_parents, selected_outpoints) =
        select_subbatch_parent_replays(offset, block_fee_inputs, &tx_locations, budget);
    if selected_parents.is_empty() {
        return Ok(HashMap::new());
    }
    replay_selected_parent_blocks(reader, &selected_parents, &selected_outpoints).await
}

async fn lookup_subbatch_tx_locations(
    reader: &dyn CanonicalReader,
    visible_tip_height: BlockHeight,
    block_fee_inputs: &[Option<BlockFeeInputs>],
) -> Result<TxLocationMap, Status> {
    let mut needed_txids = HashSet::new();
    for fee_inputs in block_fee_inputs.iter().flatten() {
        for outpoint in &fee_inputs.external_outpoints {
            needed_txids.insert(outpoint.transaction_id);
        }
    }
    if needed_txids.is_empty() {
        return Ok(HashMap::new());
    }
    let txids: Vec<TransactionId> = needed_txids.into_iter().collect();
    let locations = reader
        .transaction_locations(&txids)
        .await
        .map_err(internal_storage_error)?;
    let first_retained = reader.history_bounds().first_available_height();
    let mut tx_locations = HashMap::with_capacity(txids.len());
    for location in locations.into_iter().flatten() {
        if location.block_height >= first_retained && location.block_height <= visible_tip_height {
            tx_locations.insert(
                location.transaction_id,
                (location.block_height, location.block_hash),
            );
        }
    }
    Ok(tx_locations)
}

fn select_subbatch_parent_replays(
    offset: usize,
    block_fee_inputs: &mut [Option<BlockFeeInputs>],
    tx_locations: &TxLocationMap,
    budget: &mut FeeHydrationBudget,
) -> (
    BTreeMap<BlockHeight, BlockHash>,
    HashSet<TransparentOutPoint>,
) {
    let mut selected_parents = BTreeMap::new();
    let mut selected_outpoints = HashSet::new();
    for (idx, maybe_inputs) in block_fee_inputs.iter_mut().enumerate() {
        let Some(fee_inputs) = maybe_inputs
            .as_ref()
            .filter(|fee_inputs| !fee_inputs.external_outpoints.is_empty())
        else {
            continue;
        };
        let mut newly_needed_parents = BTreeMap::new();
        for outpoint in &fee_inputs.external_outpoints {
            if let Some(&(parent_height, parent_hash)) = tx_locations.get(&outpoint.transaction_id)
                && !selected_parents.contains_key(&parent_height)
            {
                newly_needed_parents.insert(parent_height, parent_hash);
            }
        }
        if budget.reserve_block_parents(offset + idx, newly_needed_parents.len()) {
            selected_parents.extend(newly_needed_parents);
            selected_outpoints.extend(fee_inputs.external_outpoints.iter().copied());
        } else {
            *maybe_inputs = None;
        }
    }
    (selected_parents, selected_outpoints)
}

async fn replay_selected_parent_blocks(
    reader: &dyn CanonicalReader,
    parent_hashes_by_height: &BTreeMap<BlockHeight, BlockHash>,
    needed_outpoints: &HashSet<TransparentOutPoint>,
) -> Result<HashMap<TransparentOutPoint, u64>, Status> {
    let parent_heights: Vec<BlockHeight> = parent_hashes_by_height.keys().copied().collect();
    let mut resolved = HashMap::with_capacity(needed_outpoints.len().min(parent_heights.len() * 8));
    let mut stream = reader.stream_block_replay_facts_at_heights(parent_heights);
    while let Some(next_facts) = stream.next().await {
        let (parent_height, maybe_facts) = next_facts.map_err(internal_storage_error)?;
        let Some(facts) = maybe_facts else {
            continue;
        };
        if parent_hashes_by_height.get(&parent_height) != Some(&facts.block_header.block_hash) {
            return Err(ExplorerError::unsatisfied_precondition(
                "canonical parent replay block hash disagrees with transaction location",
            )
            .into());
        }
        for transaction in facts.transactions {
            let txid = transaction.public_facts.transaction_id;
            for output in transaction.transparent_outputs {
                let outpoint = TransparentOutPoint::new(txid, output.output_index);
                if needed_outpoints.contains(&outpoint) {
                    resolved.insert(outpoint, output.value_zat);
                }
            }
        }
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use std::sync::Arc;

    use parking_lot::RwLock;
    use zinder_core::{
        LockTime, Network, PrivacyShape, SerializedBytesDigest, TransactionComponentCounts,
        TransactionIntrinsicValueBalances, TransactionLocation, TransactionPublicFacts,
        TransactionVersion, TransparentInputFact, TransparentLockHash, TransparentOutPoint,
        TransparentOutputFact, TransparentSpendFact, TransparentUnspentOutput,
    };
    use zinder_testkit::{
        ChainFixture, FixtureTransactionRows, WalletServingStoreFixture,
        sample_regtest_upgrade_activations,
    };

    use super::*;

    struct MultiBlockFeeFixture {
        _guard: WalletServingStoreFixture,
        canonical_store: ExplorerCanonicalSource,
        epoch: ChainEpoch,
        headers: Vec<(BlockHeight, BlockHash, u32)>,
    }

    #[derive(Clone, Copy)]
    struct SpendChainStep<'a> {
        prev_outpoint: TransparentOutPoint,
        prev_block: &'a zinder_testkit::FixtureBlock,
        spend_txid: TransactionId,
        spend_block: &'a zinder_testkit::FixtureBlock,
        input_zat: u64,
        output_zat: u64,
    }

    fn supported_public_facts(
        transaction_id: TransactionId,
        is_coinbase: bool,
    ) -> TransactionPublicFacts {
        TransactionPublicFacts {
            transaction_id,
            auth_digest: None,
            wtxid: None,
            version: TransactionVersion::V4,
            consensus_branch_id: None,
            lock_time: LockTime::Unlocked,
            expiry_height: None,
            size_bytes: 120,
            counts: TransactionComponentCounts::EMPTY,
            orchard_value_balance_zat: None,
            orchard_anchor: None,
            ironwood_value_balance_zat: None,
            privacy_shape: if is_coinbase {
                PrivacyShape::Coinbase
            } else {
                PrivacyShape::TransparentOnly
            },
            is_coinbase,
            unsupported_sections: Vec::new(),
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        }
    }

    fn canonical_transaction(
        transaction_id: TransactionId,
        sapling_balance_zat: i64,
        spent_outpoints: &[TransparentOutPoint],
        output_values_zat: &[u64],
    ) -> CanonicalTransactionFacts {
        let mut public_facts = supported_public_facts(transaction_id, false);
        public_facts.counts.transparent_input_count =
            u32::try_from(spent_outpoints.len()).unwrap_or(u32::MAX);
        public_facts.counts.transparent_output_count =
            u32::try_from(output_values_zat.len()).unwrap_or(u32::MAX);
        CanonicalTransactionFacts {
            public_facts,
            serialized_bytes_digest: SerializedBytesDigest::from_bytes([0; 32]),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::new(
                0,
                sapling_balance_zat,
                0,
                0,
            ),
            transparent_inputs: spent_outpoints
                .iter()
                .zip(0_u32..)
                .map(|(outpoint, input_index)| TransparentInputFact::new(input_index, *outpoint))
                .collect(),
            transparent_outputs: output_values_zat
                .iter()
                .zip(0_u32..)
                .map(|(output_zat, output_index)| {
                    TransparentOutputFact::script(output_index, *output_zat, Vec::new())
                })
                .collect(),
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        }
    }

    #[test]
    fn record_reads_keep_only_the_inputs_the_fee_budget_charged()
    -> Result<(), Box<dyn std::error::Error>> {
        let outpoint = |byte| TransparentOutPoint::new(TransactionId::from_bytes([byte; 32]), 0);
        let mut stated = canonical_transaction(
            TransactionId::from_bytes([0x56; 32]),
            0,
            &[outpoint(0x61), outpoint(0x62)],
            &[9_000],
        );
        stated.public_facts.version = TransactionVersion::V7;
        stated.public_facts.explicit_fee_zat = Some(1_200);
        let derived = canonical_transaction(
            TransactionId::from_bytes([0x57; 32]),
            0,
            &[outpoint(0x63)],
            &[4_000],
        );
        let inputs = BlockFeeInputs::from_transactions(&[stated, derived])
            .ok_or("both fees are derivable")?;
        assert_eq!(inputs.external_outpoints, [outpoint(0x63)]);

        let needs = RecordNeeds::of(
            [0x61, 0x62, 0x63].into_iter().map(outpoint),
            &inputs.external_outpoints,
        );
        assert_eq!(needs.entries, 3);
        assert_eq!(needs.positions, [(2, outpoint(0x63))]);
        Ok(())
    }

    #[test]
    fn record_reads_hold_one_block_or_fit_the_entry_bound() {
        let record_needs = [600, 600, 424, 5_000, 1, 1_024, 1].map(|entries| RecordNeeds {
            entries,
            positions: Vec::new(),
        });
        let pending = (0..record_needs.len())
            .map(|index| {
                let height = BlockHeight::new(u32::try_from(index).unwrap_or(u32::MAX));
                (index, BlockId::new(height, BlockHash::from_bytes([0; 32])))
            })
            .collect::<Vec<_>>();
        let mut lens = Vec::new();
        let mut rest = pending.as_slice();
        while !rest.is_empty() {
            let len = record_read_len(rest, &record_needs);
            lens.push(len);
            rest = &rest[len..];
        }
        assert_eq!(lens, [1, 2, 1, 1, 1, 1]);
    }

    #[test]
    fn known_fee_spends_no_previous_output_budget() -> Result<(), Box<dyn std::error::Error>> {
        let shielded = canonical_transaction(
            TransactionId::from_bytes([0x51; 32]),
            15_000,
            &[],
            &[10_000],
        );
        let inputs = BlockFeeInputs::from_transactions(&[shielded])
            .ok_or("a deshielding transaction has a known fee")?;
        assert_eq!(inputs.transparent_input_count, 0);
        assert_eq!(inputs.external_outpoints.len(), 0);
        let lookups = std::cell::Cell::new(0_u32);
        let paid_fees = inputs.compute_paid_fees(|_| {
            lookups.set(lookups.get() + 1);
            None
        });
        assert_eq!(paid_fees, Some(5_000));
        assert_eq!(lookups.get(), 0);
        Ok(())
    }

    #[test]
    fn version_7_stated_fee_needs_none_of_its_previous_outputs()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut stated = canonical_transaction(
            TransactionId::from_bytes([0x53; 32]),
            0,
            &[TransparentOutPoint::new(
                TransactionId::from_bytes([0x54; 32]),
                0,
            )],
            &[9_000],
        );
        stated.public_facts.version = TransactionVersion::V7;
        stated.public_facts.explicit_fee_zat = Some(1_200);
        let inputs = BlockFeeInputs::from_transactions(&[stated])
            .ok_or("a version 7 transaction states its fee")?;
        assert!(inputs.needs_no_input_values());
        assert_eq!(inputs.external_outpoints.len(), 0);
        let lookups = std::cell::Cell::new(0_u32);
        let paid_fees = inputs.compute_paid_fees(|_| {
            lookups.set(lookups.get() + 1);
            None
        });
        assert_eq!(paid_fees, Some(1_200));
        assert_eq!(lookups.get(), 0);
        Ok(())
    }

    /// A block whose fees need no previous output keeps only its total, so its
    /// output map is not retained and spends no hydration budget.
    #[test]
    fn known_fee_block_keeps_only_its_total() {
        let deshielding = canonical_transaction(
            TransactionId::from_bytes([0x55; 32]),
            4_101_000,
            &[],
            &vec![1_000; 4_096],
        );
        let mut budget = FeeHydrationBudget {
            remaining_bytes: 1,
            ..FeeHydrationBudget::default()
        };
        assert!(matches!(
            RetainedBlockFees::retain(&[deshielding], 0, &mut budget),
            Some(RetainedBlockFees::Total(Some(5_000)))
        ));
        assert_eq!(budget.remaining_bytes, 1);
        assert_eq!(budget.first_exhausted_index, None);

        let spending = canonical_transaction(
            TransactionId::from_bytes([0x56; 32]),
            0,
            &[TransparentOutPoint::new(
                TransactionId::from_bytes([0x57; 32]),
                0,
            )],
            &[9_000],
        );
        assert!(RetainedBlockFees::retain(&[spending], 1, &mut budget).is_none());
        assert_eq!(budget.first_exhausted_index, Some(1));
    }

    #[test]
    fn null_prevout_on_a_spending_transaction_leaves_the_block_total_unknown() {
        let spending = canonical_transaction(
            TransactionId::from_bytes([0x52; 32]),
            0,
            &[TransparentOutPoint::COINBASE_SENTINEL],
            &[1],
        );
        assert!(BlockFeeInputs::from_transactions(&[spending]).is_none());
    }

    fn attach_spend_chain_step(mut chain: ChainFixture, step: SpendChainStep<'_>) -> ChainFixture {
        let SpendChainStep {
            prev_outpoint,
            prev_block,
            spend_txid,
            spend_block,
            input_zat,
            output_zat,
        } = step;
        let script = vec![0x76, 0xa9, 0x14];
        let script_hash = TransparentLockHash::of_script_pub_key(&script);
        chain = chain
            .with_address_output_index(TransparentUnspentOutput::new(
                script.clone(),
                prev_outpoint,
                input_zat,
                prev_block.height,
                prev_block.hash,
            ))
            .with_transaction_rows(FixtureTransactionRows::from_public_facts(
                TransactionLocation::new(spend_txid, spend_block.height, spend_block.hash, 1),
                supported_public_facts(spend_txid, false),
            ))
            .with_transparent_spend_fact(TransparentSpendFact::new(
                prev_outpoint,
                0,
                spend_txid,
                1,
                spend_block.height,
                spend_block.hash,
                input_zat,
                script_hash,
                prev_block.height,
                prev_block.hash,
            ))
            .with_address_output_index(TransparentUnspentOutput::new(
                script,
                TransparentOutPoint::new(spend_txid, 0),
                output_zat,
                spend_block.height,
                spend_block.hash,
            ));
        chain
    }

    fn build_multi_block_fee_fixture() -> Result<MultiBlockFeeFixture, Box<dyn std::error::Error>> {
        build_fee_fixture(SpentOutputRecord::Absent)
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum SpentOutputRecord {
        Absent,
        Recorded,
        /// Every block but the tip is recorded, as while recording trails it.
        BelowTip,
    }

    fn record_spent_outputs_below_tip(
        writer: &zinder_testkit::CanonicalWriterFixture,
        tip: BlockHeight,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let primary = writer.canonical_primary()?;
        let mut resolver = zinder_store::SpentOutputResolver::default();
        while let Some(range) = primary.next_unrecorded_spent_output_range()? {
            let Some(end) = tip.value().checked_sub(1).map(BlockHeight::new) else {
                break;
            };
            if range.start > end {
                break;
            }
            let range = zinder_core::BlockHeightRange::inclusive(range.start, range.end.min(end));
            let run = primary.resolve_spent_outputs(&mut resolver, range)?;
            primary.commit_spent_outputs(&run)?;
        }
        Ok(())
    }

    fn build_fee_fixture(
        record: SpentOutputRecord,
    ) -> Result<MultiBlockFeeFixture, Box<dyn std::error::Error>> {
        let mut chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(4);
        let blocks = chain.blocks().to_vec();
        let cb1_txid = TransactionId::from_bytes([0x11; 32]);
        let cb2_txid = TransactionId::from_bytes([0x21; 32]);
        let spend2_txid = TransactionId::from_bytes([0x22; 32]);
        let spend3_txid = TransactionId::from_bytes([0x32; 32]);
        let spend4_txid = TransactionId::from_bytes([0x42; 32]);

        for (idx, block) in blocks.iter().enumerate() {
            let cb_byte = u8::try_from(idx + 1)? * 0x10 + 1;
            let coinbase_id = TransactionId::from_bytes([cb_byte; 32]);
            chain = chain.with_transaction_rows(FixtureTransactionRows::from_public_facts(
                TransactionLocation::new(coinbase_id, block.height, block.hash, 0),
                supported_public_facts(coinbase_id, true),
            ));
        }

        chain = attach_spend_chain_step(
            chain,
            SpendChainStep {
                prev_outpoint: TransparentOutPoint::new(cb1_txid, 0),
                prev_block: &blocks[0],
                spend_txid: spend2_txid,
                spend_block: &blocks[1],
                input_zat: 100_000,
                output_zat: 90_000,
            },
        );
        chain = attach_spend_chain_step(
            chain,
            SpendChainStep {
                prev_outpoint: TransparentOutPoint::new(cb2_txid, 0),
                prev_block: &blocks[1],
                spend_txid: spend3_txid,
                spend_block: &blocks[2],
                input_zat: 50_000,
                output_zat: 45_000,
            },
        );
        chain = attach_spend_chain_step(
            chain,
            SpendChainStep {
                prev_outpoint: TransparentOutPoint::new(spend3_txid, 0),
                prev_block: &blocks[2],
                spend_txid: spend4_txid,
                spend_block: &blocks[3],
                input_zat: 45_000,
                output_zat: 42_000,
            },
        );

        let writer = zinder_testkit::CanonicalWriterFixture::publish(
            &zinder_testkit::CanonicalBaseline::new(&chain),
            &sample_regtest_upgrade_activations(),
        )?;
        match record {
            SpentOutputRecord::Absent => {}
            SpentOutputRecord::Recorded => {
                writer.record_spent_outputs()?;
            }
            SpentOutputRecord::BelowTip => {
                let tip = blocks.last().ok_or("the fixture has no blocks")?.height;
                record_spent_outputs_below_tip(&writer, tip)?;
            }
        }
        let mut store_fixture = writer.into_serving_store_fixture()?;
        let (canonical_reader, _wallet_reader) = store_fixture.take_readers()?;
        let epoch = canonical_reader.chain_epoch()?;
        let headers = blocks
            .into_iter()
            .map(|blk| (blk.height, blk.hash, 0x1d00_ffff))
            .collect();
        Ok(MultiBlockFeeFixture {
            _guard: store_fixture,
            canonical_store: ExplorerCanonicalSource::from_rocksdb_secondary(Arc::new(
                RwLock::new(canonical_reader),
            )),
            epoch,
            headers,
        })
    }

    fn empty_summary(height: BlockHeight) -> BlockSummary {
        BlockSummary {
            block_height: height.value(),
            ..Default::default()
        }
    }

    async fn hydrate_with_budget_for_test(
        fixture: &MultiBlockFeeFixture,
        mut budget: FeeHydrationBudget,
    ) -> Result<Vec<Option<u64>>, Box<dyn std::error::Error>> {
        let mut matched: Vec<_> = fixture
            .headers
            .iter()
            .map(|&(height, hash, bits)| (height, hash, bits, empty_summary(height)))
            .collect();
        let coinbases = hydrate_coinbase_and_paid_fees_with_budget(
            &fixture.canonical_store,
            fixture.epoch,
            &mut matched,
            &mut budget,
        )
        .await?;
        assert_eq!(coinbases.len(), matched.len());
        assert!(coinbases.iter().all(Option::is_some));
        Ok(matched
            .into_iter()
            .map(|(_, _, _, summary)| summary.paid_fees_collected_zat)
            .collect())
    }

    #[tokio::test]
    async fn subbatch_hydration_computes_exact_paid_fees_and_coinbases()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = build_multi_block_fee_fixture()?;
        let paid_fees = hydrate_with_budget_for_test(
            &fixture,
            FeeHydrationBudget {
                subbatch_blocks: 2,
                ..FeeHydrationBudget::default()
            },
        )
        .await?;
        assert_eq!(
            paid_fees,
            vec![Some(0), Some(10_000), Some(5_000), Some(3_000)]
        );
        Ok(())
    }

    #[tokio::test]
    async fn fee_budget_limits_leave_remaining_paid_fees_unavailable_with_coinbases()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = build_multi_block_fee_fixture()?;

        let input_fees = hydrate_with_budget_for_test(
            &fixture,
            FeeHydrationBudget {
                subbatch_blocks: 4,
                remaining_inputs: 1,
                ..FeeHydrationBudget::default()
            },
        )
        .await?;
        assert_eq!(input_fees, vec![Some(0), Some(10_000), None, None]);

        let byte_fees = hydrate_with_budget_for_test(
            &fixture,
            FeeHydrationBudget {
                subbatch_blocks: 1,
                remaining_bytes: 256,
                ..FeeHydrationBudget::default()
            },
        )
        .await?;
        assert_eq!(byte_fees[0], Some(0));
        assert_eq!(byte_fees[3], None);

        let parent_fees = hydrate_with_budget_for_test(
            &fixture,
            FeeHydrationBudget {
                subbatch_blocks: 2,
                remaining_parent_replays: 1,
                ..FeeHydrationBudget::default()
            },
        )
        .await?;
        assert_eq!(parent_fees, vec![Some(0), Some(10_000), None, None]);
        Ok(())
    }

    #[tokio::test]
    async fn recorded_spent_outputs_resolve_paid_fees_without_parent_replays()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = build_fee_fixture(SpentOutputRecord::Recorded)?;
        let paid_fees = hydrate_with_budget_for_test(
            &fixture,
            FeeHydrationBudget {
                subbatch_blocks: 2,
                remaining_parent_replays: 0,
                ..FeeHydrationBudget::default()
            },
        )
        .await?;
        assert_eq!(
            paid_fees,
            vec![Some(0), Some(10_000), Some(5_000), Some(3_000)]
        );
        Ok(())
    }

    #[tokio::test]
    async fn recorded_blocks_resolve_after_an_unrecorded_block_exhausts_parent_replays()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = build_fee_fixture(SpentOutputRecord::BelowTip)?;
        let mut matched: Vec<_> = [fixture.headers[3], fixture.headers[2], fixture.headers[1]]
            .into_iter()
            .map(|(height, hash, bits)| (height, hash, bits, empty_summary(height)))
            .collect();
        let mut budget = FeeHydrationBudget {
            subbatch_blocks: 1,
            remaining_parent_replays: 0,
            ..FeeHydrationBudget::default()
        };
        hydrate_coinbase_and_paid_fees_with_budget(
            &fixture.canonical_store,
            fixture.epoch,
            &mut matched,
            &mut budget,
        )
        .await?;
        let paid_fees: Vec<_> = matched
            .into_iter()
            .map(|(_, _, _, summary)| summary.paid_fees_collected_zat)
            .collect();
        assert_eq!(paid_fees, vec![None, Some(5_000), Some(10_000)]);
        assert_eq!(budget.first_exhausted_index, Some(0));
        Ok(())
    }

    #[tokio::test]
    async fn known_fee_totals_survive_an_exhausted_budget() -> Result<(), Box<dyn std::error::Error>>
    {
        let fixture = build_multi_block_fee_fixture()?;
        // Block 3 needs a previous output from block 2; block 1 pays no fee
        // that needs one.
        for budget in [
            FeeHydrationBudget {
                remaining_inputs: 0,
                ..FeeHydrationBudget::default()
            },
            FeeHydrationBudget {
                remaining_parent_replays: 0,
                ..FeeHydrationBudget::default()
            },
        ] {
            let mut matched: Vec<_> = [fixture.headers[2], fixture.headers[0]]
                .into_iter()
                .map(|(height, hash, bits)| (height, hash, bits, empty_summary(height)))
                .collect();
            let mut budget = budget;
            hydrate_coinbase_and_paid_fees_with_budget(
                &fixture.canonical_store,
                fixture.epoch,
                &mut matched,
                &mut budget,
            )
            .await?;
            let paid_fees: Vec<_> = matched
                .into_iter()
                .map(|(_, _, _, summary)| summary.paid_fees_collected_zat)
                .collect();
            assert_eq!(paid_fees, vec![None, Some(0)]);
            assert_eq!(budget.first_exhausted_index, Some(0));
        }
        Ok(())
    }

    #[tokio::test]
    async fn stop_on_exhaustion_halts_subbatches_and_prioritizes_matched_order()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = build_multi_block_fee_fixture()?;

        let mut matched: Vec<_> = fixture
            .headers
            .iter()
            .map(|&(height, hash, bits)| (height, hash, bits, empty_summary(height)))
            .collect();
        let mut stop_budget = FeeHydrationBudget {
            subbatch_blocks: 1,
            remaining_parent_replays: 1,
            stop_on_exhaustion: true,
            ..FeeHydrationBudget::default()
        };
        let coinbases = hydrate_coinbase_and_paid_fees_with_budget(
            &fixture.canonical_store,
            fixture.epoch,
            &mut matched,
            &mut stop_budget,
        )
        .await?;
        assert_eq!(stop_budget.first_exhausted_index, Some(2));
        assert!(coinbases[0].is_some() && coinbases[1].is_some() && coinbases[2].is_some());
        assert!(coinbases[3].is_none());

        let mut reordered: Vec<_> = [fixture.headers[0], fixture.headers[3], fixture.headers[1]]
            .into_iter()
            .map(|(height, hash, bits)| (height, hash, bits, empty_summary(height)))
            .collect();
        let mut order_budget = FeeHydrationBudget {
            subbatch_blocks: 4,
            remaining_parent_replays: 1,
            stop_on_exhaustion: true,
            ..FeeHydrationBudget::default()
        };
        hydrate_coinbase_and_paid_fees_with_budget(
            &fixture.canonical_store,
            fixture.epoch,
            &mut reordered,
            &mut order_budget,
        )
        .await?;
        let reordered_fees: Vec<_> = reordered
            .into_iter()
            .map(|(_, _, _, summary)| summary.paid_fees_collected_zat)
            .collect();
        assert_eq!(reordered_fees, vec![Some(0), Some(3_000), None]);
        assert_eq!(order_budget.first_exhausted_index, Some(2));
        Ok(())
    }
}
