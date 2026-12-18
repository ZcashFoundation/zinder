//! Materialized-view block contexts hydrated from admitted canonical facts.
//!
//! Final note-commitment roots are read directly from persisted
//! `tree_state_checkpoint` rows when present and replayed from the nearest
//! checkpoint plus compact-block commitments only across heights without a
//! stored checkpoint. Transparent spend facts come from the spent outputs
//! canonical storage records for every block, so hydration never reads the
//! block that produced a spent output; it reads only the headers that name
//! those blocks.

use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
};

use zinder_canonical_facts::{CanonicalTransactionFacts, ResolvedBlockFacts};
use zinder_core::{
    BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange,
    CommitmentTreeAccumulator, CompactBlock, Network, NetworkUpgradeActivations,
    TransactionFactsArtifact, TransactionId, TransactionIntrinsicValueBalances,
    TransactionLocation, TransparentLockHash, TransparentOutPoint, TransparentSpendFact,
};
use zinder_materialized_views::{
    BlockCommitContext, BlockCommitInput, TransactionIntrinsicValueBalanceFacts,
    TransparentSpendFacts,
};
use zinder_store::RocksDbCanonicalSecondary;

use crate::MaterializerError;

/// First height a canonical store retains when its history is complete.
const GENESIS_COMPLETE_FIRST_HEIGHT: BlockHeight = BlockHeight::new(1);

/// Refuses materialized-view work on a store without complete history.
///
/// Cumulative address views derive spent value from resolved prevouts. On a
/// store bootstrapped from a checkpoint the pre-floor outputs never exist, so
/// those views would silently under-report every spend of older coins.
pub fn require_genesis_complete_history(
    secondary: &RocksDbCanonicalSecondary,
) -> Result<(), MaterializerError> {
    let first_available_height = secondary.history_bounds().first_available_height();
    if first_available_height != GENESIS_COMPLETE_FIRST_HEIGHT {
        return Err(MaterializerError::MaterializedViewHistoryIncomplete {
            first_available_height,
        });
    }
    Ok(())
}

/// Returns the highest height a reader that resolves spends can hydrate, or
/// `None` before canonical storage recorded the spent outputs of any block.
///
/// Ingest records spent outputs behind the canonical commit, so replay stops
/// here and continues once the record reaches the heights it needs.
pub(crate) fn spends_recorded_through(
    secondary: &RocksDbCanonicalSecondary,
) -> Result<Option<BlockHeight>, MaterializerError> {
    Ok(secondary.spent_outputs_recorded_through()?)
}

/// Builds materialized-view block contexts from admitted canonical facts.
///
/// One reader serves a sequence of ranges. Stored `tree_state_checkpoint` rows
/// supply final note-commitment roots directly without reading compact blocks
/// or hashing commitments. Across heights without a stored checkpoint,
/// sequential ranges reuse the commitment-tree state left by the previous call;
/// any other gap reseeds from the newest persisted tree-state checkpoint at or
/// before its start. A reader built with [`Self::without_final_roots`] derives
/// no roots, and one built with [`Self::without_transparent_spends`] attaches
/// no spend facts.
pub struct CanonicalBlockContextReader<'canonical> {
    secondary: &'canonical RocksDbCanonicalSecondary,
    activations: Option<&'canonical NetworkUpgradeActivations>,
    roots: Option<FinalRootsCursor>,
    resolves_spends: bool,
}

impl<'canonical> CanonicalBlockContextReader<'canonical> {
    /// Binds one hydrator to an admitted canonical secondary and a caller-supplied
    /// activation table verified during root reconstruction.
    ///
    /// Every hydrated block must have its spent outputs recorded; a range
    /// above the record fails with
    /// [`CanonicalStoreError::SpentOutputsNotRecorded`](zinder_store::CanonicalStoreError::SpentOutputsNotRecorded).
    #[must_use]
    pub const fn new(
        secondary: &'canonical RocksDbCanonicalSecondary,
        activations: &'canonical NetworkUpgradeActivations,
    ) -> Self {
        Self {
            secondary,
            activations: Some(activations),
            roots: Some(FinalRootsCursor { accumulator: None }),
            resolves_spends: true,
        }
    }

    /// Binds one hydrator directly to the secondary's latest writer-admitted
    /// activation schedule, resolving updates on each batch without holding a
    /// startup snapshot.
    #[must_use]
    pub const fn from_admitted_schedule(secondary: &'canonical RocksDbCanonicalSecondary) -> Self {
        Self {
            secondary,
            activations: None,
            roots: Some(FinalRootsCursor { accumulator: None }),
            resolves_spends: true,
        }
    }

    /// Uses `secondary`'s writer-admitted schedule when present, falling back
    /// to `fallback` only on baseline stores with no writer schedule record.
    #[must_use]
    pub(crate) const fn from_canonical_or_fallback(
        secondary: &'canonical RocksDbCanonicalSecondary,
        fallback: &'canonical NetworkUpgradeActivations,
    ) -> Self {
        if secondary.network_upgrade_schedule().is_some() {
            Self::from_admitted_schedule(secondary)
        } else {
            Self::new(secondary, fallback)
        }
    }

    /// Stops populating final note-commitment roots, so every hydrated context
    /// carries `final_note_commitment_roots: None`.
    ///
    /// Populating roots reads stored `tree_state_checkpoint` rows and, for any
    /// height without one, replays compact-block commitments from the nearest
    /// checkpoint. Use this only for consumers that never read roots; the
    /// commitment-root search index needs them.
    #[must_use]
    pub fn without_final_roots(mut self) -> Self {
        self.roots = None;
        self
    }

    /// Stops attaching transparent spend facts, so every hydrated context
    /// carries [`TransparentSpendFacts::Offline`] and hydration does not wait
    /// for the spent-output record.
    ///
    /// Use this only for consumers that never read spends, such as the
    /// transaction-component and conventional-fee backfills.
    #[must_use]
    pub const fn without_transparent_spends(mut self) -> Self {
        self.resolves_spends = false;
        self
    }

    /// Hydrates one connected height range into dispatch-ready contexts.
    ///
    /// The range must be connected and no wider than the canonical
    /// incremental replay bound; paging a broader event is the caller's
    /// responsibility.
    pub fn read_block_commit_contexts(
        &mut self,
        range: BlockHeightRange,
    ) -> Result<HashMap<BlockHeight, Arc<BlockCommitContext>>, MaterializerError> {
        Ok(self
            .read_ordered_block_commit_contexts(range)?
            .into_iter()
            .map(|context| (context.height, Arc::new(context)))
            .collect())
    }

    /// Hydrates one connected height range in ascending height order.
    pub fn read_ordered_block_commit_contexts(
        &mut self,
        range: BlockHeightRange,
    ) -> Result<Vec<BlockCommitContext>, MaterializerError> {
        let HydratedRange { blocks, spends } = self.read_blocks(range)?;
        if blocks.is_empty() {
            return Ok(Vec::new());
        }
        let activations = resolve_batch_activations(self.secondary, self.activations)?;
        let mut roots = match self.roots.as_mut() {
            Some(cursor) => {
                let root_activations = self.activations.unwrap_or(&activations);
                read_final_note_commitment_roots(self.secondary, root_activations, cursor, range)?
            }
            None => HashMap::new(),
        };
        let transparent_spends = if self.resolves_spends {
            TransparentSpendFacts::from_map(Arc::new(self.transparent_spends(&blocks, spends)?))
        } else {
            TransparentSpendFacts::Offline
        };
        let intrinsic_value_balances = Arc::new(intrinsic_value_balances(&blocks));
        let network = self.secondary.network();
        let mut contexts = Vec::with_capacity(blocks.len());
        for block in blocks {
            let height = block.block_header.height;
            let context = block_commit_context(
                network,
                Arc::clone(&activations),
                block,
                roots.remove(&height),
                transparent_spends.clone(),
            )?
            .with_transaction_intrinsic_value_balances(
                TransactionIntrinsicValueBalanceFacts::from_map(Arc::clone(
                    &intrinsic_value_balances,
                )),
            );
            contexts.push(context);
        }
        Ok(contexts)
    }

    /// Reads `range`, reducing each block's recorded spends to what the views
    /// read as soon as the block is read, so a range never holds the scripts
    /// its inputs spend.
    fn read_blocks(&self, range: BlockHeightRange) -> Result<HydratedRange, MaterializerError> {
        let mut hydrated = HydratedRange::default();
        if self.resolves_spends {
            self.secondary
                .visit_resolved_block_facts_in_range(range, |block| {
                    hydrated.push_resolved(block)
                })?;
            return Ok(hydrated);
        }
        for replay in self.secondary.scan_canonical_replay_range(range)? {
            let block = replay?.into_facts();
            hydrated.blocks.push(HydratedBlock {
                block_header: block.block_header,
                transactions: block.transactions,
            });
        }
        Ok(hydrated)
    }

    /// Builds the spend fact of every recorded spend.
    ///
    /// The record names each spent output's producing height. The producing
    /// block's hash comes from the hydrated range or, below it, from one
    /// batched header read.
    fn transparent_spends(
        &self,
        blocks: &[HydratedBlock],
        spends: Vec<RecordedSpend>,
    ) -> Result<HashMap<TransparentOutPoint, TransparentSpendFact>, MaterializerError> {
        let mut producing_hashes = blocks
            .iter()
            .map(|block| (block.block_header.height, block.block_header.block_hash))
            .collect::<HashMap<_, _>>();
        let below_range = spends
            .iter()
            .map(|spend| spend.created_height)
            .filter(|height| !producing_hashes.contains_key(height))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let headers = self.secondary.block_headers_at(&below_range)?;
        producing_hashes.extend(
            below_range
                .into_iter()
                .zip(headers)
                .filter_map(|(height, header)| header.map(|header| (height, header.block_hash))),
        );
        spends
            .into_iter()
            .map(|spend| {
                let spent_block_hash = producing_hashes
                    .get(&spend.created_height)
                    .copied()
                    .ok_or_else(|| {
                        prevout_unresolved(spend.outpoint, "producing block header is not retained")
                    })?;
                Ok((
                    spend.outpoint,
                    TransparentSpendFact::new(
                        spend.outpoint,
                        spend.input_index,
                        spend.spending_transaction_id,
                        spend.tx_index_in_block,
                        spend.block_height,
                        spend.block_hash,
                        spend.value_zat,
                        spend.lock_hash,
                        spend.created_height,
                        spent_block_hash,
                    ),
                ))
            })
            .collect()
    }
}

/// A hydrated block without the outputs its inputs spend.
struct HydratedBlock {
    block_header: BlockHeaderArtifact,
    transactions: Vec<CanonicalTransactionFacts>,
}

/// One input's recorded spend, keeping the spent output's value and lock
/// hash instead of its script.
struct RecordedSpend {
    outpoint: TransparentOutPoint,
    input_index: u32,
    spending_transaction_id: TransactionId,
    tx_index_in_block: u32,
    block_height: BlockHeight,
    block_hash: BlockHash,
    value_zat: u64,
    lock_hash: TransparentLockHash,
    created_height: BlockHeight,
}

/// The blocks of one range and the recorded spends of their inputs.
#[derive(Default)]
struct HydratedRange {
    blocks: Vec<HydratedBlock>,
    spends: Vec<RecordedSpend>,
}

impl HydratedRange {
    fn push_resolved(&mut self, block: ResolvedBlockFacts) -> Result<(), MaterializerError> {
        let header = block.block_header;
        let mut transactions = Vec::with_capacity(block.transactions.len());
        for (index, transaction) in block.transactions.into_iter().enumerate() {
            let tx_index_in_block =
                u32::try_from(index).map_err(|_| MaterializerError::TransactionIndexOverflow {
                    height: header.height,
                })?;
            let facts = transaction.facts;
            let spending_transaction_id = facts.public_facts.transaction_id;
            let inputs = facts
                .transparent_inputs
                .iter()
                .zip(&transaction.transparent_spent_outputs)
                .chain(
                    facts
                        .post_quantum_inputs
                        .iter()
                        .zip(&transaction.post_quantum_spent_outputs),
                );
            self.spends
                .extend(inputs.map(|(input, spent)| RecordedSpend {
                    outpoint: input.spent_outpoint,
                    input_index: input.input_index,
                    spending_transaction_id,
                    tx_index_in_block,
                    block_height: header.height,
                    block_hash: header.block_hash,
                    value_zat: spent.value_zat,
                    lock_hash: spent.lock_hash,
                    created_height: spent.created_height,
                }));
            transactions.push(facts);
        }
        self.blocks.push(HydratedBlock {
            block_header: header,
            transactions,
        });
        Ok(())
    }
}

fn read_final_note_commitment_roots(
    secondary: &RocksDbCanonicalSecondary,
    activations: &NetworkUpgradeActivations,
    cursor: &mut FinalRootsCursor,
    range: BlockHeightRange,
) -> Result<HashMap<BlockHeight, BlockFinalNoteCommitmentRoots>, MaterializerError> {
    let stored_roots = secondary.stored_final_note_commitment_roots_in_range(range, activations)?;
    let mut roots = HashMap::with_capacity(stored_roots.len());
    let mut heights = range.into_iter().zip(stored_roots).peekable();
    while let Some((start, stored)) = heights.next() {
        if let Some(block_roots) = stored {
            if has_any_pool_root(&block_roots) {
                roots.insert(start, block_roots);
            }
            continue;
        }

        let mut end = start;
        while let Some((height, _)) = heights.next_if(|(_, roots)| roots.is_none()) {
            end = height;
        }
        let gap = BlockHeightRange::inclusive(start, end);
        let compact_blocks = secondary.compact_blocks_in_range(gap)?;
        let accumulator = cursor.position_at(secondary, activations, start)?;
        for block in &compact_blocks {
            append_compact_block(accumulator, block)?;
            let block_roots = accumulator.final_note_commitment_roots(block.block_hash());
            if has_any_pool_root(&block_roots) {
                roots.insert(block.height(), block_roots);
            }
        }
    }
    Ok(roots)
}

/// Commitment-tree state carried across sequential hydration ranges.
struct FinalRootsCursor {
    accumulator: Option<CommitmentTreeAccumulator>,
}

impl FinalRootsCursor {
    fn position_at(
        &mut self,
        secondary: &RocksDbCanonicalSecondary,
        activations: &NetworkUpgradeActivations,
        start: BlockHeight,
    ) -> Result<&mut CommitmentTreeAccumulator, MaterializerError> {
        let anchor = BlockHeight::new(start.value().saturating_sub(1));
        let carried = self
            .accumulator
            .take()
            .filter(|accumulator| accumulator.tip_height() == anchor);
        let accumulator = match carried {
            Some(accumulator) => accumulator,
            None => seeded_accumulator(secondary, activations, anchor)?,
        };
        Ok(self.accumulator.insert(accumulator))
    }
}

fn seeded_accumulator(
    secondary: &RocksDbCanonicalSecondary,
    activations: &NetworkUpgradeActivations,
    anchor: BlockHeight,
) -> Result<CommitmentTreeAccumulator, MaterializerError> {
    let checkpoint = secondary
        .tree_state_checkpoint_at(anchor, activations)?
        .ok_or(MaterializerError::CommitmentTreeCheckpointMissing { height: anchor })?;
    CommitmentTreeAccumulator::from_validated_frontiers(anchor, &checkpoint.frontiers, activations)
        .map_err(|source| MaterializerError::CommitmentTreeState {
            height: anchor,
            source,
        })
}

fn append_compact_block(
    accumulator: &mut CommitmentTreeAccumulator,
    compact_block: &CompactBlock,
) -> Result<(), MaterializerError> {
    let height = compact_block.height();
    let commitments = BlockCommitments::from_compact_block(compact_block);
    accumulator
        .append_block_commitments(
            height,
            &commitments.sapling,
            &commitments.orchard,
            &commitments.ironwood,
        )
        .map_err(|source| MaterializerError::CommitmentTreeState { height, source })
}

#[derive(Default)]
struct BlockCommitments {
    sapling: Vec<[u8; 32]>,
    orchard: Vec<[u8; 32]>,
    ironwood: Vec<[u8; 32]>,
}

impl BlockCommitments {
    fn from_compact_block(compact_block: &CompactBlock) -> Self {
        let mut commitments = Self::default();
        for transaction in compact_block.transactions() {
            commitments.sapling.extend(
                transaction
                    .data
                    .sapling_outputs
                    .iter()
                    .map(|output| output.commitment),
            );
            commitments.orchard.extend(
                transaction
                    .data
                    .orchard_actions
                    .iter()
                    .map(|action| action.commitment),
            );
            commitments.ironwood.extend(
                transaction
                    .data
                    .ironwood_actions
                    .iter()
                    .map(|action| action.commitment),
            );
        }
        commitments
    }
}

const fn has_any_pool_root(roots: &BlockFinalNoteCommitmentRoots) -> bool {
    roots.sapling.is_some() || roots.orchard.is_some() || roots.ironwood.is_some()
}

const fn prevout_unresolved(
    outpoint: TransparentOutPoint,
    reason: &'static str,
) -> MaterializerError {
    MaterializerError::TransparentPrevoutUnresolved {
        transaction_id: outpoint.transaction_id,
        output_index: outpoint.output_index,
        reason,
    }
}

fn intrinsic_value_balances(
    blocks: &[HydratedBlock],
) -> HashMap<TransactionId, TransactionIntrinsicValueBalances> {
    blocks
        .iter()
        .flat_map(|block| block.transactions.iter())
        .map(|transaction| {
            (
                transaction.public_facts.transaction_id,
                transaction.intrinsic_value_balances,
            )
        })
        .collect()
}

/// Resolves the activation table to apply to batches read from `secondary`.
///
/// Prefers the secondary's current writer-admitted activation schedule (updated
/// whenever the secondary catches up with the canonical writer) and verifies it
/// against the schedule's authenticated fingerprint and network. Falls back to
/// `fallback` only when the store holds no writer-admitted schedule revision yet.
pub(crate) fn resolve_batch_activations(
    secondary: &RocksDbCanonicalSecondary,
    fallback: Option<&NetworkUpgradeActivations>,
) -> Result<Arc<NetworkUpgradeActivations>, MaterializerError> {
    if let Some(schedule) = secondary.network_upgrade_schedule() {
        let admitted = schedule.activations();
        let expected_fingerprint = schedule.activations_fingerprint();
        if admitted.network() != secondary.network()
            || admitted.fingerprint(expected_fingerprint.version()) != expected_fingerprint
        {
            return Err(MaterializerError::MaterializedViewDispatch(
                "writer-admitted activation schedule disagrees with canonical store fingerprint"
                    .to_owned(),
            ));
        }
        return Ok(Arc::new(admitted.clone()));
    }
    let fallback = fallback.ok_or_else(|| {
        MaterializerError::MaterializedViewDispatch(
            "canonical secondary has no writer-admitted activation schedule".to_owned(),
        )
    })?;
    Ok(Arc::new(fallback.clone()))
}

fn block_commit_context(
    network: Network,
    activations: Arc<NetworkUpgradeActivations>,
    block: HydratedBlock,
    final_note_commitment_roots: Option<BlockFinalNoteCommitmentRoots>,
    transparent_spends: TransparentSpendFacts,
) -> Result<BlockCommitContext, MaterializerError> {
    let block_header = block.block_header;
    let transactions = transaction_facts(&block_header, block.transactions)?;
    Ok(BlockCommitContext::new(
        BlockCommitInput {
            network,
            activations,
            height: block_header.height,
            block_hash: block_header.block_hash,
            previous_block_hash: block_header.parent_hash,
            block_time_unix_seconds: block_header.block_time,
            block_size_bytes: block_header.block_size_bytes,
            transactions,
            final_note_commitment_roots,
        },
        transparent_spends,
    ))
}

fn transaction_facts(
    block_header: &BlockHeaderArtifact,
    transactions: Vec<CanonicalTransactionFacts>,
) -> Result<Vec<TransactionFactsArtifact>, MaterializerError> {
    transactions
        .into_iter()
        .enumerate()
        .map(|(index, transaction)| {
            let tx_index_in_block =
                u32::try_from(index).map_err(|_| MaterializerError::TransactionIndexOverflow {
                    height: block_header.height,
                })?;
            let location = TransactionLocation::new(
                transaction.public_facts.transaction_id,
                block_header.height,
                block_header.block_hash,
                tx_index_in_block,
            );
            Ok(
                TransactionFactsArtifact::new(location, transaction.public_facts)
                    .with_transparent_facts(
                        transaction.transparent_inputs,
                        transaction.transparent_outputs,
                    )
                    .with_post_quantum_inputs(transaction.post_quantum_inputs),
            )
        })
        .collect()
}
