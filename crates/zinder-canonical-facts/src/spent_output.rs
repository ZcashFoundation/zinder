//! The previous outputs a block's inputs spend, resolved once per block.
//!
//! A block's own facts name each spent output only by its outpoint. The
//! canonical store records, for every block, the output each input spends, so
//! a reader gets input values, scripts, and post-quantum locks without
//! resolving them again. [`block_spent_outpoints`] fixes the order of that
//! record, and [`ResolvedBlockFacts::new`] pairs a block with the value, lock
//! hash, and creating height of each output it spends.

use crate::{CanonicalBlockFacts, CanonicalTransactionFacts};
use zinder_core::{
    BlockHeaderArtifact, BlockHeight, BlockId, TransactionFeeError, TransparentInputKind,
    TransparentLock, TransparentLockHash, TransparentOutPoint, transaction_fee_zat,
};

/// The previous output that one transparent or post-quantum input spends.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SpentOutput {
    /// Value of the spent output in zatoshis.
    pub value_zat: u64,
    /// What spending the output had to satisfy: its script, or its
    /// post-quantum lock.
    pub lock: TransparentLock,
    /// Height of the block that mined the spent output: the spending block
    /// itself, when an earlier transaction in it created the output, or an
    /// ancestor.
    pub created_height: BlockHeight,
}

impl SpentOutput {
    /// Returns the spent output's lock hash, the key transparent address
    /// indexes use.
    #[must_use]
    pub fn lock_hash(&self) -> TransparentLockHash {
        self.lock.lock_hash()
    }

    /// Returns the spent output with its lock reduced to the lock hash.
    #[must_use]
    pub fn hashed(&self) -> HashedSpentOutput {
        HashedSpentOutput {
            value_zat: self.value_zat,
            lock_hash: self.lock_hash(),
            created_height: self.created_height,
        }
    }
}

/// The previous output one input spends, with its lock reduced to the lock
/// hash transparent address indexes key on.
///
/// It has a fixed size, so a reader that needs no script holds none.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HashedSpentOutput {
    /// Value of the spent output in zatoshis.
    pub value_zat: u64,
    /// Lock hash of the spent output's script or post-quantum lock.
    pub lock_hash: TransparentLockHash,
    /// Height of the block that mined the spent output.
    pub created_height: BlockHeight,
}

/// The outputs one block's inputs spend, in the order
/// [`block_spent_outpoints`] lists the block's outpoints.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlockSpentOutputs {
    /// The spending block.
    pub block: BlockId,
    /// One spent output per outpoint the block spends.
    pub spent_outputs: Vec<SpentOutput>,
}

/// The values of the outputs one block's inputs spend, in the order
/// [`block_spent_outpoints`] lists the block's outpoints.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlockSpentOutputValues {
    /// The spending block.
    pub block: BlockId,
    /// The value of each output the block spends, in zatoshis.
    pub values_zat: Vec<u64>,
}

/// The outputs one block's inputs spend, keeping their scripts only while
/// they fit a byte budget.
///
/// Outputs come in the order [`block_spent_outpoints`] lists the block's
/// outpoints, and their scripts count against the budget in that order. The
/// first script that does not fit ends the budget: that output and every
/// later one with a script carry no lock. Values and post-quantum locks are
/// always kept.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlockSpentOutputsWithinBudget {
    /// The spending block.
    pub block: BlockId,
    /// One spent output per outpoint the block spends.
    pub spent_outputs: Vec<SpentOutputWithinBudget>,
}

/// One output of [`BlockSpentOutputsWithinBudget`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SpentOutputWithinBudget {
    /// Value of the spent output in zatoshis.
    pub value_zat: u64,
    /// The spent output's lock, or `None` when its script did not fit the
    /// budget.
    pub lock: Option<TransparentLock>,
    /// Height of the block that mined the spent output.
    pub created_height: BlockHeight,
}

/// Returns every outpoint `block` spends, in the order a block's spent-output
/// record lists them, with the kind of input that spends it.
///
/// Transactions come in block order. A coinbase transaction spends nothing.
/// Every other transaction lists its transparent inputs, then its
/// post-quantum inputs, each in input order.
pub fn block_spent_outpoints(
    block: &CanonicalBlockFacts,
) -> impl Iterator<Item = (TransparentOutPoint, TransparentInputKind)> + '_ {
    block
        .transactions
        .iter()
        .filter(|transaction| !transaction.public_facts.is_coinbase)
        .flat_map(|transaction| {
            let script = transaction
                .transparent_inputs
                .iter()
                .map(|input| (input.spent_outpoint, TransparentInputKind::Script));
            let post_quantum = transaction
                .post_quantum_inputs
                .iter()
                .map(|input| (input.spent_outpoint, TransparentInputKind::PostQuantum));
            script.chain(post_quantum)
        })
}

/// A spent-output record that does not fit the block it is paired with.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum SpentOutputAlignmentError {
    /// The record belongs to another block.
    #[error("spent-output record of block {recorded:?} paired with block {block:?}")]
    BlockMismatch {
        /// Block the record names.
        recorded: BlockId,
        /// Block it was paired with.
        block: BlockId,
    },
    /// The record lists a different number of spent outputs than the block
    /// has inputs.
    #[error("spent-output record lists {recorded} outputs but the block spends {spent}")]
    CountMismatch {
        /// Spent outputs the record lists.
        recorded: usize,
        /// Outpoints the block spends.
        spent: usize,
    },
}

/// One transaction's canonical facts with the outputs its inputs spend.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedTransactionFacts {
    /// The transaction's own facts.
    pub facts: CanonicalTransactionFacts,
    /// The output each of `facts.transparent_inputs` spends, in input order.
    /// Empty for a coinbase.
    pub transparent_spent_outputs: Vec<HashedSpentOutput>,
    /// The output each of `facts.post_quantum_inputs` spends, in input order.
    pub post_quantum_spent_outputs: Vec<HashedSpentOutput>,
}

impl ResolvedTransactionFacts {
    /// Returns the fee the transaction pays, in zatoshis, as
    /// [`transaction_fee_zat`] derives it from these facts and resolved
    /// inputs.
    ///
    /// A version 7 transaction states its fee. Any earlier transaction's fee
    /// is its transparent input values plus its shielded value balances,
    /// minus its transparent output values. `Ok(None)` means the facts cannot
    /// determine a fee, as for a coinbase.
    ///
    /// # Errors
    ///
    /// Returns the [`TransactionFeeError`] that [`transaction_fee_zat`]
    /// returns for facts that cannot be a fee.
    pub fn fee_zat(&self) -> Result<Option<u64>, TransactionFeeError> {
        let spent_values = &self.transparent_spent_outputs;
        transaction_fee_zat(
            &self.facts.public_facts,
            Some(self.facts.intrinsic_value_balances),
            self.facts
                .transparent_inputs
                .iter()
                .enumerate()
                .map(|(position, input)| {
                    (
                        input.spent_outpoint,
                        spent_values.get(position).map(|output| output.value_zat),
                    )
                }),
            self.facts
                .transparent_outputs
                .iter()
                .map(|output| output.value_zat),
        )
    }
}

/// One block's canonical facts with the value, lock hash, and creating
/// height of the output every input spends.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedBlockFacts {
    /// The block's header facts.
    pub block_header: BlockHeaderArtifact,
    /// Transactions in canonical block order.
    pub transactions: Vec<ResolvedTransactionFacts>,
}

impl ResolvedBlockFacts {
    /// Pairs `block` with the outputs it spends, which the record of block
    /// `recorded` lists in the order of [`block_spent_outpoints`].
    ///
    /// # Errors
    ///
    /// Returns [`SpentOutputAlignmentError::BlockMismatch`] when the record
    /// names another block, and [`SpentOutputAlignmentError::CountMismatch`]
    /// when it lists a different number of outputs than the block spends.
    pub fn new(
        block: CanonicalBlockFacts,
        recorded: BlockId,
        spent_outputs: Vec<HashedSpentOutput>,
    ) -> Result<Self, SpentOutputAlignmentError> {
        let block_id = BlockId::new(block.block_header.height, block.block_header.block_hash);
        if recorded != block_id {
            return Err(SpentOutputAlignmentError::BlockMismatch {
                recorded,
                block: block_id,
            });
        }
        let spent = block_spent_outpoints(&block).count();
        if spent != spent_outputs.len() {
            return Err(SpentOutputAlignmentError::CountMismatch {
                recorded: spent_outputs.len(),
                spent,
            });
        }
        let mut spent_outputs = spent_outputs.into_iter();
        let transactions = block
            .transactions
            .into_iter()
            .map(|facts| {
                let (transparent_count, post_quantum_count) = if facts.public_facts.is_coinbase {
                    (0, 0)
                } else {
                    (
                        facts.transparent_inputs.len(),
                        facts.post_quantum_inputs.len(),
                    )
                };
                ResolvedTransactionFacts {
                    transparent_spent_outputs: spent_outputs
                        .by_ref()
                        .take(transparent_count)
                        .collect(),
                    post_quantum_spent_outputs: spent_outputs
                        .by_ref()
                        .take(post_quantum_count)
                        .collect(),
                    facts,
                }
            })
            .collect();
        Ok(Self {
            block_header: block.block_header,
            transactions,
        })
    }
}
