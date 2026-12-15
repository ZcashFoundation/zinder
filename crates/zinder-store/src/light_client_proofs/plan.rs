use std::collections::{BTreeMap, BTreeSet};

use zinder_core::{
    BlockHeight, BlockId, NetworkUpgradeActivations,
    history::{
        HistoryEpoch, HistoryEpochProof, HistoryError, HistoryPath, HistoryProof, HistoryTree,
    },
};
use zinder_proto::{MAX_HISTORY_PROOF_HEADERS, MAX_HISTORY_PROOF_LEAVES, MAX_HISTORY_PROOF_NODES};

use super::Row;

#[cfg(test)]
mod tests;

type Rows = BTreeMap<BlockHeight, Vec<u8>>;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Node {
    end: BlockHeight,
    level: u32,
}

impl Node {
    fn start(self) -> u32 {
        self.end.value() - ((1 << self.level) - 1)
    }

    fn load(
        self,
        epoch: HistoryEpoch,
        rows: &BTreeMap<BlockHeight, Row<'_>>,
    ) -> Result<Vec<u8>, HistoryError> {
        let row = rows.get(&self.end).ok_or(HistoryError::InvalidNode)?;
        row.check_epoch(epoch, self.end)?;
        row.nodes
            .get(self.level as usize)
            .map(|bytes| bytes.to_vec())
            .ok_or(HistoryError::InvalidNode)
    }
}

impl Row<'_> {
    fn check_epoch(&self, epoch: HistoryEpoch, height: BlockHeight) -> Result<(), HistoryError> {
        let ordinal = height
            .value()
            .checked_sub(epoch.start.value())
            .and_then(|n| n.checked_add(1))
            .ok_or(HistoryError::InvalidNode)?;
        // The row version also determines whether the decoder consumes an auth root.
        if self.version != Some(epoch.version)
            || self.nodes.len() != 1 + ordinal.trailing_zeros() as usize
        {
            return Err(HistoryError::InvalidNode);
        }
        Ok(())
    }
}

fn peaks(epoch: HistoryEpoch, through: BlockHeight) -> Result<Vec<Node>, HistoryError> {
    let count = through
        .value()
        .checked_sub(epoch.start.value())
        .and_then(|n| n.checked_add(1))
        .ok_or(HistoryError::InvalidSequence)?;
    let mut peaks = Vec::with_capacity(count.count_ones() as usize);
    let mut remaining = count;
    while remaining > 0 {
        let level = remaining.ilog2();
        remaining -= 1 << level;
        peaks.push(Node {
            end: BlockHeight::new(through.value() - remaining),
            level,
        });
    }
    Ok(peaks)
}

fn decode_rows(
    rows: &Rows,
    omitted_solution: impl Fn(BlockHeight) -> u16,
) -> Result<BTreeMap<BlockHeight, Row<'_>>, HistoryError> {
    rows.iter()
        .map(|(&height, bytes)| Ok((height, Row::decode_prefix(bytes, omitted_solution(height))?)))
        .collect()
}

/// Peak reads needed to resume a writer at a retained block or a fork parent.
#[derive(Clone, Debug)]
pub struct HistorySeed {
    through: BlockHeight,
    epoch: Option<HistoryEpoch>,
    peaks: Vec<Node>,
    heights: Vec<BlockHeight>,
}

impl HistorySeed {
    /// Plans reads for the tree ending at `through`, including that block.
    ///
    /// # Errors
    ///
    /// Returns an error if the schedule cannot identify a supported tree.
    pub fn new(
        schedule: &NetworkUpgradeActivations,
        through: BlockHeight,
    ) -> Result<Self, HistoryError> {
        let epoch = HistoryEpoch::at(schedule, through)?;
        let peaks = epoch
            .map(|tree| peaks(tree, through))
            .transpose()?
            .unwrap_or_default();
        let heights = peaks.iter().map(|node| node.end).collect();
        Ok(Self {
            through,
            epoch,
            peaks,
            heights,
        })
    }

    /// Heights of the surviving peaks, in ascending order.
    #[must_use]
    pub fn heights(&self) -> &[BlockHeight] {
        &self.heights
    }

    /// Restores only complete peaks. The next header authenticates their fold.
    ///
    /// # Errors
    ///
    /// Returns an error for a missing or malformed peak.
    pub fn restore(
        &self,
        rows: &BTreeMap<BlockHeight, Vec<u8>>,
    ) -> Result<HistoryTree, HistoryError> {
        let Some(epoch) = self.epoch else {
            return Ok(HistoryTree::default());
        };
        let decoded = decode_rows(rows, |_| 0)?;
        let encoded = self
            .peaks
            .iter()
            .map(|node| node.load(epoch, &decoded))
            .collect::<Result<Vec<_>, _>>()?;
        HistoryTree::restore(epoch, self.through, &encoded)
    }
}

#[derive(Clone, Debug)]
struct Path {
    leaf: Node,
    siblings: Vec<Node>,
}

impl Path {
    fn new(height: BlockHeight, peaks: &[Node]) -> Result<Self, HistoryError> {
        let peak = peaks
            .iter()
            .find(|peak| height <= peak.end && height.value() >= peak.start())
            .ok_or(HistoryError::InvalidLeaf)?;
        let start = peak.start();
        let offset = height.value() - start;
        let siblings = (0..peak.level)
            .map(|level| {
                let sibling = (offset >> level) ^ 1;
                let last = ((sibling + 1) << level) - 1;
                Node {
                    end: BlockHeight::new(start + last),
                    level,
                }
            })
            .collect();
        Ok(Self {
            leaf: Node {
                end: height,
                level: 0,
            },
            siblings,
        })
    }

    fn assemble(
        &self,
        epoch: HistoryEpoch,
        rows: &BTreeMap<BlockHeight, Row<'_>>,
    ) -> Result<HistoryPath, HistoryError> {
        Ok(HistoryPath {
            height: self.leaf.end,
            leaf: self.leaf.load(epoch, rows)?,
            siblings: self
                .siblings
                .iter()
                .map(|node| node.load(epoch, rows))
                .collect::<Result<_, _>>()?,
        })
    }
}

#[derive(Clone, Debug)]
struct EpochPlan {
    epoch: HistoryEpoch,
    committing_height: BlockHeight,
    committing_epoch: HistoryEpoch,
    peaks: Vec<Node>,
    paths: Vec<Path>,
}

impl EpochPlan {
    fn nodes(&self) -> impl Iterator<Item = Node> + '_ {
        self.peaks.iter().copied().chain(
            self.paths
                .iter()
                .flat_map(|path| std::iter::once(path.leaf).chain(path.siblings.iter().copied())),
        )
    }

    fn assemble(
        &self,
        rows: &BTreeMap<BlockHeight, Row<'_>>,
        headers: &Rows,
    ) -> Result<HistoryEpochProof, HistoryError> {
        let header = headers
            .get(&self.committing_height)
            .ok_or(HistoryError::InvalidHeader)?;
        let committing_row = rows
            .get(&self.committing_height)
            .ok_or(HistoryError::InvalidNode)?;
        committing_row.check_epoch(self.committing_epoch, self.committing_height)?;
        Ok(HistoryEpochProof {
            epoch: self.epoch,
            committing_height: self.committing_height,
            header: header.clone(),
            auth_data_root: committing_row.auth,
            peaks: self
                .peaks
                .iter()
                .map(|node| node.load(self.epoch, rows))
                .collect::<Result<_, _>>()?,
            paths: self
                .paths
                .iter()
                .map(|path| path.assemble(self.epoch, rows))
                .collect::<Result<_, _>>()?,
        })
    }
}

/// A bounded set of proof rows and committing headers for a single pinned read.
#[derive(Clone, Debug)]
pub struct HistoryProofPlan {
    anchor: BlockId,
    epochs: Vec<EpochPlan>,
    heights: Vec<BlockHeight>,
    committing_heights: Vec<BlockHeight>,
}

impl HistoryProofPlan {
    /// Plans one batched proof under the supplied anchor, crossing upgrades as needed.
    ///
    /// # Errors
    ///
    /// Refuses empty, duplicate, pre-Heartwood, or uncommitted heights, unknown upgrades,
    /// and requests above the work limits before a storage read.
    pub fn new(
        schedule: &NetworkUpgradeActivations,
        anchor: BlockId,
        heights: &[BlockHeight],
    ) -> Result<Self, HistoryError> {
        if heights.len() > MAX_HISTORY_PROOF_LEAVES {
            return Err(HistoryError::TooLarge);
        }
        let requested: BTreeSet<_> = heights.iter().copied().collect();
        let &first = requested.first().ok_or(HistoryError::InvalidLeaf)?;
        if requested.len() != heights.len()
            || heights
                .iter()
                .any(|&h| h >= anchor.height || h.value() == 0)
        {
            return Err(HistoryError::InvalidLeaf);
        }
        let mut epochs = Vec::new();
        let mut committing_height = anchor.height;
        let mut committing_epoch =
            HistoryEpoch::at(schedule, committing_height)?.ok_or(HistoryError::InvalidLeaf)?;
        while committing_height > first {
            if epochs.len() >= MAX_HISTORY_PROOF_HEADERS {
                return Err(HistoryError::TooLarge);
            }
            // An activation header closes its parent's tree before opening its own.
            let through = BlockHeight::new(committing_height.value() - 1);
            let epoch = HistoryEpoch::at(schedule, through)?.ok_or(HistoryError::InvalidLeaf)?;
            epoch.check_successor(committing_epoch)?;
            let peaks = peaks(epoch, through)?;
            let mut leaves: BTreeSet<_> = requested.range(epoch.start..=through).copied().collect();
            if first < epoch.start {
                leaves.insert(epoch.start);
            }
            let paths = leaves
                .into_iter()
                .map(|h| Path::new(h, &peaks))
                .collect::<Result<_, _>>()?;
            epochs.push(EpochPlan {
                epoch,
                committing_height,
                committing_epoch,
                peaks,
                paths,
            });
            committing_height = epoch.start;
            committing_epoch = epoch;
        }
        epochs.reverse();
        if epochs.iter().flat_map(EpochPlan::nodes).count() > MAX_HISTORY_PROOF_NODES {
            return Err(HistoryError::TooLarge);
        }
        let committing_heights: Vec<_> = epochs.iter().map(|part| part.committing_height).collect();
        let mut heights: BTreeSet<_> = epochs
            .iter()
            .flat_map(EpochPlan::nodes)
            .map(|node| node.end)
            .collect();
        // Each encoded node and committing header contributes at most one row.
        heights.extend(&committing_heights);
        Ok(Self {
            anchor,
            epochs,
            heights: heights.into_iter().collect(),
            committing_heights,
        })
    }

    /// The exact block identity to resolve in the pinned view before reading nodes.
    #[must_use]
    pub const fn anchor(&self) -> BlockId {
        self.anchor
    }

    /// All proof rows to fetch, once per completing height.
    #[must_use]
    pub fn heights(&self) -> &[BlockHeight] {
        &self.heights
    }

    /// Splits sorted heights by the highest completed subtree in their row.
    /// The anchor supplies a header and never belongs to a proven subtree.
    pub(crate) fn partition_rows(
        &self,
        minimum_level: u32,
    ) -> (Vec<BlockHeight>, Vec<BlockHeight>) {
        self.heights.iter().copied().partition(|&height| {
            let index = self
                .epochs
                .partition_point(|part| part.committing_height <= height);
            self.epochs.get(index).is_some_and(|part| {
                let ordinal = height.value() - part.epoch.start.value() + 1;
                ordinal.trailing_zeros() >= minimum_level
            })
        })
    }

    /// Heights that also need consensus headers, including the anchor.
    #[must_use]
    pub fn committing_heights(&self) -> &[BlockHeight] {
        &self.committing_heights
    }

    /// Builds the ascending epoch sequence from the planned rows and checked headers.
    ///
    /// # Errors
    ///
    /// Refuses missing rows, bad node framing, or missing headers.
    pub fn assemble(
        &self,
        rows: &BTreeMap<BlockHeight, Vec<u8>>,
        headers: &BTreeMap<BlockHeight, Vec<u8>>,
    ) -> Result<HistoryProof, HistoryError> {
        self.assemble_from_prefixes(rows, headers, 0)
    }

    /// Assembles a proof when the store omitted unused Equihash solutions in transit.
    ///
    /// Committing rows must be complete. Every other row must omit exactly
    /// the specified number of bytes from its end. Pass zero for full rows.
    ///
    /// # Errors
    ///
    /// Refuses a prefix that disagrees with the stored solution length or any
    /// row or header that fails the checks in [`Self::assemble`].
    pub fn assemble_from_prefixes(
        &self,
        rows: &Rows,
        headers: &Rows,
        omitted_solution_bytes: u16,
    ) -> Result<HistoryProof, HistoryError> {
        let decoded = decode_rows(rows, |height| {
            if self.committing_heights.contains(&height) {
                0
            } else {
                omitted_solution_bytes
            }
        })?;
        let epochs = self
            .epochs
            .iter()
            .map(|plan| plan.assemble(&decoded, headers))
            .collect::<Result<_, _>>()?;
        Ok(HistoryProof { epochs })
    }
}
