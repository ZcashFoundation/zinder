//! ZIP 221 node encodings and the peaks of one upgrade's tree.

use std::fmt;

use primitive_types::U256;
use zcash_history::{MAX_NODE_DATA_SIZE, NodeData, NodeDataV2, NodeDataV3, V1, V2, V3, Version};

use crate::history::{HistoryEpoch, HistoryError, HistoryVersion};

/// Fields of one block's leaf, with roots and hashes in consensus byte order.
#[derive(Clone, Copy, Debug)]
pub(super) struct LeafFields {
    pub(super) branch_id: u32,
    pub(super) block_hash: [u8; 32],
    pub(super) time: u32,
    pub(super) bits: u32,
    pub(super) work: U256,
    pub(super) height: u64,
    pub(super) sapling_root: [u8; 32],
    /// Zero when the encoding has no Orchard root.
    pub(super) orchard_root: [u8; 32],
    /// Zero when the encoding has no Ironwood root.
    pub(super) ironwood_root: [u8; 32],
    pub(super) counts: PoolTransactionCounts,
}

/// Transactions of one block with a nonempty bundle in each pool.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct PoolTransactionCounts {
    pub(super) sapling: u64,
    pub(super) orchard: u64,
    pub(super) ironwood: u64,
}

/// A history node encoding, with the fields the writer reads and builds.
pub(super) trait NodeVersion: Version<NodeData: Clone> {
    fn leaf(fields: &LeafFields) -> Self::NodeData;

    fn sapling_fields(node: &Self::NodeData) -> &NodeData;

    /// Orchard and Ironwood transaction counts, zero when not encoded.
    fn later_pool_counts(node: &Self::NodeData) -> [u64; 2];
}

impl NodeVersion for V1 {
    fn leaf(fields: &LeafFields) -> NodeData {
        NodeData {
            consensus_branch_id: fields.branch_id,
            subtree_commitment: fields.block_hash,
            start_time: fields.time,
            end_time: fields.time,
            start_target: fields.bits,
            end_target: fields.bits,
            start_sapling_root: fields.sapling_root,
            end_sapling_root: fields.sapling_root,
            subtree_total_work: fields.work,
            start_height: fields.height,
            end_height: fields.height,
            sapling_tx: fields.counts.sapling,
        }
    }

    fn sapling_fields(node: &NodeData) -> &NodeData {
        node
    }

    fn later_pool_counts(_: &NodeData) -> [u64; 2] {
        [0, 0]
    }
}

impl NodeVersion for V2 {
    fn leaf(fields: &LeafFields) -> NodeDataV2 {
        NodeDataV2 {
            v1: V1::leaf(fields),
            start_orchard_root: fields.orchard_root,
            end_orchard_root: fields.orchard_root,
            orchard_tx: fields.counts.orchard,
        }
    }

    fn sapling_fields(node: &NodeDataV2) -> &NodeData {
        &node.v1
    }

    fn later_pool_counts(node: &NodeDataV2) -> [u64; 2] {
        [node.orchard_tx, 0]
    }
}

impl NodeVersion for V3 {
    fn leaf(fields: &LeafFields) -> NodeDataV3 {
        NodeDataV3 {
            v2: V2::leaf(fields),
            start_ironwood_root: fields.ironwood_root,
            end_ironwood_root: fields.ironwood_root,
            ironwood_tx: fields.counts.ironwood,
        }
    }

    fn sapling_fields(node: &NodeDataV3) -> &NodeData {
        &node.v2.v1
    }

    fn later_pool_counts(node: &NodeDataV3) -> [u64; 2] {
        [node.v2.orchard_tx, node.ironwood_tx]
    }
}

/// Combines adjacent nodes, refusing any whose totals would overflow.
///
/// The upstream combination adds work and counts without checking and
/// asserts equal branches, so stored peaks are checked here first.
fn checked_combine<V: NodeVersion>(
    left: &V::NodeData,
    right: &V::NodeData,
) -> Result<V::NodeData, HistoryError> {
    let (left_fields, right_fields) = (V::sapling_fields(left), V::sapling_fields(right));
    let combinable = left_fields.consensus_branch_id == right_fields.consensus_branch_id
        && left_fields.end_height.checked_add(1) == Some(right_fields.start_height)
        && left_fields
            .subtree_total_work
            .checked_add(right_fields.subtree_total_work)
            .is_some()
        && left_fields
            .sapling_tx
            .checked_add(right_fields.sapling_tx)
            .is_some()
        && V::later_pool_counts(left)
            .into_iter()
            .zip(V::later_pool_counts(right))
            .all(|(left_count, right_count)| left_count.checked_add(right_count).is_some());
    if combinable {
        Ok(V::combine(left, right))
    } else {
        Err(HistoryError::InvalidNode)
    }
}

/// One complete subtree on the right edge of the tree.
#[derive(Clone, Debug)]
struct Peak<N> {
    /// Leaves under this peak, a power of two.
    width: u64,
    node: N,
    /// Left fold of every peak through this one. Hashing the last peak's
    /// fold yields the tree root.
    fold: N,
}

/// The complete subtrees of one upgrade's tree, largest first.
pub(super) struct PeakStack<V: NodeVersion> {
    peaks: Vec<Peak<V::NodeData>>,
}

impl<V: NodeVersion> PeakStack<V> {
    const fn new() -> Self {
        Self { peaks: Vec::new() }
    }

    /// Decodes the peaks of a tree with `leaves` leaves starting at height `start`.
    fn restore(
        branch_id: u32,
        start: u64,
        leaves: u64,
        encoded: &[Vec<u8>],
    ) -> Result<Self, HistoryError> {
        let widths = (0..u64::BITS)
            .rev()
            .map(|bit| 1_u64 << bit)
            .filter(|width| leaves & width != 0);
        if usize::try_from(leaves.count_ones()).ok() != Some(encoded.len()) {
            return Err(HistoryError::InvalidNode);
        }
        let mut stack = Self::new();
        let mut first_height = start;
        for (bytes, width) in encoded.iter().zip(widths) {
            if bytes.len() > MAX_NODE_DATA_SIZE {
                return Err(HistoryError::InvalidNode);
            }
            let node = V::from_bytes(branch_id, bytes).map_err(|_| HistoryError::InvalidNode)?;
            let last_height = first_height + (width - 1);
            let fields = V::sapling_fields(&node);
            if V::to_bytes(&node) != *bytes
                || fields.start_height != first_height
                || fields.end_height != last_height
            {
                return Err(HistoryError::InvalidNode);
            }
            stack.push(width, node)?;
            first_height = last_height + 1;
        }
        Ok(stack)
    }

    fn push(&mut self, width: u64, node: V::NodeData) -> Result<(), HistoryError> {
        let fold = match self.peaks.last() {
            Some(previous) => checked_combine::<V>(&previous.fold, &node)?,
            None => node.clone(),
        };
        self.peaks.push(Peak { width, node, fold });
        Ok(())
    }

    /// Appends a leaf and returns it with every parent it completes, lowest
    /// first. The stack is unchanged on error.
    fn append(&mut self, leaf: V::NodeData) -> Result<Vec<Vec<u8>>, HistoryError> {
        let mut completed = vec![V::to_bytes(&leaf)];
        let mut node = leaf;
        let mut width = 1_u64;
        let mut kept = self.peaks.len();
        while let Some(peak) = kept.checked_sub(1).and_then(|index| self.peaks.get(index)) {
            if peak.width != width {
                break;
            }
            node = checked_combine::<V>(&peak.node, &node)?;
            completed.push(V::to_bytes(&node));
            width = width.checked_mul(2).ok_or(HistoryError::InvalidSequence)?;
            kept -= 1;
        }
        let fold = match kept.checked_sub(1).and_then(|index| self.peaks.get(index)) {
            Some(previous) => checked_combine::<V>(&previous.fold, &node)?,
            None => node.clone(),
        };
        self.peaks.truncate(kept);
        self.peaks.push(Peak { width, node, fold });
        Ok(completed)
    }

    fn root(&self) -> Option<[u8; 32]> {
        self.peaks.last().map(|peak| V::hash(&peak.fold))
    }

    #[cfg(test)]
    fn encoded(&self) -> Vec<Vec<u8>> {
        self.peaks
            .iter()
            .map(|peak| V::to_bytes(&peak.node))
            .collect()
    }
}

impl<V: NodeVersion> Clone for PeakStack<V> {
    fn clone(&self) -> Self {
        Self {
            peaks: self.peaks.clone(),
        }
    }
}

impl<V: NodeVersion> fmt::Debug for PeakStack<V> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PeakStack")
            .field("peaks", &self.peaks)
            .finish()
    }
}

/// Peaks of a tree in the encoding of its upgrade.
#[derive(Clone, Debug)]
pub(super) enum Peaks {
    V1(PeakStack<V1>),
    V2(PeakStack<V2>),
    V3(PeakStack<V3>),
}

impl Peaks {
    /// An empty tree for `version`.
    pub(super) const fn new(version: HistoryVersion) -> Self {
        match version {
            HistoryVersion::V1 => Self::V1(PeakStack::new()),
            HistoryVersion::V2 => Self::V2(PeakStack::new()),
            HistoryVersion::V3 => Self::V3(PeakStack::new()),
        }
    }

    /// Decodes the left-to-right peaks of `epoch`'s tree after `leaves` blocks.
    pub(super) fn restore(
        epoch: HistoryEpoch,
        leaves: u64,
        encoded: &[Vec<u8>],
    ) -> Result<Self, HistoryError> {
        let branch_id = epoch.branch_id.value();
        let start = u64::from(epoch.start.value());
        Ok(match epoch.version {
            HistoryVersion::V1 => Self::V1(PeakStack::restore(branch_id, start, leaves, encoded)?),
            HistoryVersion::V2 => Self::V2(PeakStack::restore(branch_id, start, leaves, encoded)?),
            HistoryVersion::V3 => Self::V3(PeakStack::restore(branch_id, start, leaves, encoded)?),
        })
    }

    /// Appends a block's leaf, returning the completed nodes lowest first.
    pub(super) fn append(&mut self, leaf: &LeafFields) -> Result<Vec<Vec<u8>>, HistoryError> {
        match self {
            Self::V1(stack) => stack.append(V1::leaf(leaf)),
            Self::V2(stack) => stack.append(V2::leaf(leaf)),
            Self::V3(stack) => stack.append(V3::leaf(leaf)),
        }
    }

    /// The `hashChainHistoryRoot` of the tree, or `None` while it is empty.
    pub(super) fn root(&self) -> Option<[u8; 32]> {
        match self {
            Self::V1(stack) => stack.root(),
            Self::V2(stack) => stack.root(),
            Self::V3(stack) => stack.root(),
        }
    }

    /// Encoded peaks, left to right.
    #[cfg(test)]
    pub(super) fn encoded(&self) -> Vec<Vec<u8>> {
        match self {
            Self::V1(stack) => stack.encoded(),
            Self::V2(stack) => stack.encoded(),
            Self::V3(stack) => stack.encoded(),
        }
    }
}
