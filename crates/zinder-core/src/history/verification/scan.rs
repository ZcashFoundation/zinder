//! Authenticate an entire shielded scan using the two history paths the
//! wallet already needs to bind the starting and ending frontiers.

use std::collections::BTreeMap;

use super::{
    HistoryVerificationError as Error, VerifiedHistoryBlock,
    difficulty::block_work,
    node::{HistoryNode, PoolSpan},
    reader::{Malformed, Reader},
    verify_history,
};
use crate::{
    BlockHeight, BlockId, CompactBlock, NetworkUpgradeActivations,
    history::{
        CompactBlockWitness, HistoryEpoch, HistoryError, HistoryProof, HistoryVersion,
        MAX_AUTHENTICATED_SCAN_BLOCKS, MAX_COMPACT_WITNESS_BYTES,
    },
    wire::encode_internal_block_hash,
};
mod legacy;
mod transaction;

/// The block identity and pool activity read from a stored ZIP 221 leaf.
///
/// A server only needs the full block for a height with shielded activity.
pub struct CompactScanPlan {
    block: BlockId,
    active: bool,
    witness: CompactBlockWitness,
}

impl CompactScanPlan {
    /// Reads the pool counts and roots for a single height.
    ///
    /// # Errors
    ///
    /// Rejects a missing epoch or malformed history leaf.
    pub fn from_leaf(
        schedule: &NetworkUpgradeActivations,
        height: BlockHeight,
        bytes: &[u8],
    ) -> Result<Self, HistoryError> {
        let epoch = HistoryEpoch::at(schedule, height)?.ok_or(HistoryError::InvalidLeaf)?;
        let leaf =
            HistoryNode::decode(epoch.version, bytes).map_err(|_| HistoryError::InvalidNode)?;
        if !leaf.is_leaf_at(u64::from(height.value())) {
            return Err(HistoryError::InvalidLeaf);
        }
        let pools = [Some(leaf.sapling), leaf.orchard, leaf.ironwood];
        let active = pools.iter().flatten().any(|pool| pool.transactions != 0);
        let mut final_roots = Vec::new();
        for pool in pools.into_iter().flatten() {
            if pool.transactions != 0 || epoch.start == height {
                final_roots.extend(pool.last_root);
            }
        }
        Ok(Self {
            block: BlockId::new(height, crate::BlockHash::from_bytes(leaf.commitment)),
            active,
            witness: CompactBlockWitness {
                height,
                bits: leaf.first_bits,
                final_roots,
                transactions: Vec::new(),
            },
        })
    }

    /// Block identity from the pinned history leaf.
    #[must_use]
    pub const fn block_id(&self) -> BlockId {
        self.block
    }

    /// Whether this height needs a retained block to open its transactions.
    #[must_use]
    pub const fn needs_block(&self) -> bool {
        self.active
    }

    /// Binds the decoded openings to the block in the stored history leaf.
    ///
    /// # Errors
    ///
    /// Rejects missing or unexpected transactions and a mismatched header.
    pub fn witness(mut self, openings: Vec<u8>) -> Result<CompactBlockWitness, HistoryError> {
        if self.active == openings.is_empty() {
            return Err(HistoryError::InvalidTransactions);
        }
        if self.active {
            if openings.len() > MAX_COMPACT_WITNESS_BYTES {
                return Err(HistoryError::TooLarge);
            }
            let (header, _) = crate::history::header::split_header(&openings)?;
            if transaction::sha256d(header) != encode_internal_block_hash(self.block.hash) {
                return Err(HistoryError::InvalidHeader);
            }
            self.witness.transactions = openings;
        }
        Ok(self.witness)
    }
}

/// Checks the history proof and the shielded scan between its two leaves.
///
/// The paths must prove the predecessor and the last scanned block. The
/// returned pair binds those two tree states. The wallet must also check
/// cumulative tree sizes from its starting frontier before using the scan.
/// Transaction fees and transparent fields are outside this contract.
///
/// # Errors
///
/// Rejects a malformed range, incomplete evidence, any unbound field, or
/// a block whose Merkle root or history leaf differs from the anchored chain.
pub fn verify_compact_scan(
    schedule: &NetworkUpgradeActivations,
    anchor: BlockId,
    proof: &HistoryProof,
    blocks: &[CompactBlock],
    witnesses: &[CompactBlockWitness],
) -> Result<[VerifiedHistoryBlock; 2], Error> {
    let (Some(first), Some(last)) = (blocks.first(), blocks.last()) else {
        return Err(Error::InvalidRequest);
    };
    if blocks.len() > MAX_AUTHENTICATED_SCAN_BLOCKS || blocks.len() != witnesses.len() {
        return Err(Error::UnexpectedProofShape);
    }
    let prior = first
        .height()
        .value()
        .checked_sub(1)
        .map(BlockHeight::new)
        .ok_or(Error::InvalidRequest)?;
    let checked: [VerifiedHistoryBlock; 2] =
        verify_history(schedule, anchor, &[prior, last.height()], proof)?
            .try_into()
            .map_err(|_| Error::UnexpectedProofShape)?;
    let mut previous = checked[0].block_id();
    let mut roots = previous_roots(&checked[0]);
    let mut leaves = Vec::with_capacity(blocks.len());
    for (block, witness) in blocks.iter().zip(witnesses) {
        let height = block.height();
        let invalid = Error::InvalidCompactBlock { height };
        if previous.height.next() != Some(height)
            || previous.hash != block.previous_block_hash()
            || witness.height != height
            || witness.transactions.len() > MAX_COMPACT_WITNESS_BYTES
        {
            return Err(invalid);
        }
        let epoch = HistoryEpoch::at(schedule, height)
            .ok()
            .flatten()
            .ok_or(invalid)?;
        let leaf = scan_leaf(epoch, &roots, block, witness).map_err(|_| invalid)?;
        roots = [
            Some(leaf.sapling.last_root),
            leaf.orchard.map(|p| p.last_root),
            leaf.ironwood.map(|p| p.last_root),
        ];
        leaves.push(leaf);
        previous = BlockId::new(height, block.block_hash());
    }
    check_cover(proof, &leaves)?;
    for (block, witness) in blocks.iter().zip(witnesses) {
        if !block.transactions().is_empty() {
            let height = block.height();
            transaction::check(schedule, block, witness).map_err(|refusal| match refusal {
                transaction::Refusal::Malformed(_) => Error::InvalidCompactBlock { height },
                transaction::Refusal::UnsupportedFormat => {
                    Error::UnsupportedTransactionFormat { height }
                }
            })?;
        }
    }
    Ok(checked)
}

type PoolRoots = [Option<[u8; 32]>; 3];

fn previous_roots(prior: &VerifiedHistoryBlock) -> PoolRoots {
    let roots = prior.roots();
    let sapling = roots.sapling.map(|root| {
        let mut bytes = root.as_bytes();
        bytes.reverse();
        bytes
    });
    [
        sapling,
        roots.orchard.map(crate::FinalNoteCommitmentRoot::as_bytes),
        roots.ironwood.map(crate::FinalNoteCommitmentRoot::as_bytes),
    ]
}

fn scan_leaf(
    epoch: HistoryEpoch,
    previous: &PoolRoots,
    block: &CompactBlock,
    witness: &CompactBlockWitness,
) -> Result<HistoryNode, Malformed> {
    let mut counts = [0_u64; 3];
    for tx in block.transactions() {
        let fields = &tx.data;
        let present = [
            !fields.sapling_spends.is_empty() || !fields.sapling_outputs.is_empty(),
            !fields.orchard_actions.is_empty(),
            !fields.ironwood_actions.is_empty(),
        ];
        if !present.contains(&true)
            || fields.fee_zat.is_some()
            || !fields.transparent_inputs.is_empty()
            || !fields.transparent_outputs.is_empty()
            || !fields.post_quantum_inputs.is_empty()
            || !fields.post_quantum_outputs.is_empty()
        {
            return Err(Malformed);
        }
        for (total, present) in counts.iter_mut().zip(present) {
            *total += u64::from(present);
        }
    }
    let quiet = block.transactions().is_empty();
    if quiet != witness.transactions.is_empty() || witness.final_roots.len() > 96 {
        return Err(Malformed);
    }
    let mut roots = Reader::new(&witness.final_roots);
    let mut pool = |index: usize, active: bool| -> Result<Option<PoolSpan>, Malformed> {
        if !active {
            return (counts[index] == 0).then_some(None).ok_or(Malformed);
        }
        let root = if counts[index] == 0 && epoch.start != block.height() {
            previous[index].ok_or(Malformed)?
        } else {
            roots.array()?
        };
        Ok(Some(PoolSpan {
            first_root: root,
            last_root: root,
            transactions: counts[index],
        }))
    };
    let height = u64::from(block.height().value());
    let node = HistoryNode {
        commitment: encode_internal_block_hash(block.block_hash()),
        first_height: height,
        last_height: height,
        first_bits: witness.bits,
        last_bits: witness.bits,
        first_time: block.time(),
        last_time: block.time(),
        work: block_work(witness.bits).ok_or(Malformed)?,
        sapling: pool(0, true)?.ok_or(Malformed)?,
        orchard: pool(1, epoch.version != HistoryVersion::V1)?,
        ironwood: pool(2, epoch.version == HistoryVersion::V3)?,
    };
    roots.finish()?;
    Ok(node)
}

// The two authenticated paths split every partially covered peak into
// complete subtrees. Crossed upgrade trees also have a path at their first
// leaf. Keep the widest wholly contained subtree starting at each height.
fn check_cover(proof: &HistoryProof, mut leaves: &[HistoryNode]) -> Result<(), Error> {
    let malformed = Error::UnexpectedProofShape;
    let first = leaves.first().ok_or(malformed)?.first_height;
    let last = leaves.last().ok_or(malformed)?.last_height;
    let mut cover = BTreeMap::<u64, (HistoryEpoch, HistoryNode)>::new();
    for section in &proof.epochs {
        let nodes = section.peaks.iter().chain(
            section
                .paths
                .iter()
                .flat_map(|p| std::iter::once(&p.leaf).chain(&p.siblings)),
        );
        for bytes in nodes {
            let node = HistoryNode::decode(section.epoch.version, bytes)
                .map_err(|_| Error::MalformedNode)?;
            if node.first_height >= first && node.last_height <= last {
                let entry = cover
                    .entry(node.first_height)
                    .or_insert((section.epoch, node));
                if node.last_height > entry.1.last_height {
                    *entry = (section.epoch, node);
                }
            }
        }
    }
    while let Some(leaf) = leaves.first() {
        let (epoch, node) = cover.get(&leaf.first_height).ok_or(malformed)?;
        let size =
            usize::try_from(node.last_height - node.first_height + 1).map_err(|_| malformed)?;
        let (subtree, rest) = leaves.split_at_checked(size).ok_or(malformed)?;
        if !size.is_power_of_two() || fold(*epoch, subtree)? != *node {
            return Err(Error::InvalidPath {
                height: BlockHeight::new(u32::try_from(leaf.first_height).map_err(|_| malformed)?),
            });
        }
        leaves = rest;
    }
    Ok(())
}

fn fold(epoch: HistoryEpoch, nodes: &[HistoryNode]) -> Result<HistoryNode, Error> {
    match nodes {
        [] => Err(Error::UnexpectedProofShape),
        [node] => Ok(*node),
        _ => {
            let (left, right) = nodes.split_at(nodes.len() / 2);
            HistoryNode::combine(epoch.branch_id, &fold(epoch, left)?, &fold(epoch, right)?)
                .map_err(|_| Error::MalformedNode)
        }
    }
}
