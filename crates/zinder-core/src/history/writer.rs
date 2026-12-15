//! Appends canonical blocks to the ZIP 221 history tree of their upgrade.
//!
//! Before appending a block, the writer checks that the block's header
//! commits to the tree through its parent. The block at the first Heartwood
//! activation commits to no tree. A block that activates a later upgrade
//! commits to the previous upgrade's tree and then starts a new one.

mod block;
#[cfg(test)]
mod conformance;
mod node;
mod work;

use self::block::{BlockTransactions, block_commitments, leaf_fields};
use self::node::Peaks;
use super::{HistoryEpoch, HistoryError, HistoryVersion};
use crate::{
    BlockFinalNoteCommitmentRoots, BlockHeaderArtifact, BlockHeight, NetworkUpgradeActivations,
    TransactionPublicFacts,
};

/// The history tree of the upgrade active at the last appended block.
///
/// The default tree holds no blocks. It accepts blocks before Heartwood,
/// which leave it empty, and the block that activates Heartwood. To continue
/// a tree from any later block, [`restore`](Self::restore) its peaks.
#[derive(Clone, Debug, Default)]
pub struct HistoryTree {
    current: Option<EpochTree>,
}

#[derive(Clone, Debug)]
struct EpochTree {
    epoch: HistoryEpoch,
    /// Height of the last leaf.
    through: BlockHeight,
    peaks: Peaks,
}

/// What appending one block adds to its history tree.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryAppend {
    /// Tree that received the block as a leaf, or `None` before Heartwood.
    pub epoch: Option<HistoryEpoch>,
    /// ZIP 244 authorization root of the block, starting at NU5.
    pub auth_data_root: Option<[u8; 32]>,
    /// Nodes completed by the block in ZIP 221 encoding: its leaf, then each
    /// parent it completes in order of increasing level. Empty before
    /// Heartwood.
    pub nodes: Vec<Vec<u8>>,
}

impl HistoryTree {
    /// Continues `epoch`'s tree after the block at `through`.
    ///
    /// `peaks` are the encoded roots of the tree's complete subtrees, from
    /// left to right, as [`HistoryAppend::nodes`] produced them.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::InvalidSequence`] if `through` precedes the
    /// epoch, or [`HistoryError::InvalidNode`] if the peaks do not decode to
    /// a tree of exactly the blocks from the epoch's start through `through`.
    pub fn restore(
        epoch: HistoryEpoch,
        through: BlockHeight,
        peaks: &[Vec<u8>],
    ) -> Result<Self, HistoryError> {
        let leaves = u64::from(through.value())
            .checked_sub(u64::from(epoch.start.value()))
            .ok_or(HistoryError::InvalidSequence)?
            + 1;
        let peaks = Peaks::restore(epoch, leaves, peaks)?;
        Ok(Self {
            current: Some(EpochTree {
                epoch,
                through,
                peaks,
            }),
        })
    }

    /// The `hashChainHistoryRoot` through the last appended block, or `None`
    /// while the tree is empty.
    #[must_use]
    pub fn root(&self) -> Option<[u8; 32]> {
        self.current.as_ref().and_then(|tree| tree.peaks.root())
    }

    /// Checks that `header` commits to this tree, then appends its block.
    ///
    /// `roots` are the block's final note commitment roots in RPC byte order,
    /// and `transactions` are all of its transactions in block order. Blocks
    /// before Heartwood need neither. On error the tree is unchanged.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::InvalidSequence`] if the block does not extend
    /// this tree, [`HistoryError::InvalidSchedule`] if the tree disagrees with
    /// `schedule`, and [`HistoryError::CommitmentMismatch`] if the header does
    /// not commit to this tree and the block's authorizing data. Returns the
    /// matching error if the header, roots, transaction facts, or a combined
    /// node cannot form a valid leaf.
    pub fn append<'a>(
        &mut self,
        schedule: &NetworkUpgradeActivations,
        header: &BlockHeaderArtifact,
        roots: BlockFinalNoteCommitmentRoots,
        transactions: impl IntoIterator<Item = &'a TransactionPublicFacts>,
    ) -> Result<HistoryAppend, HistoryError> {
        let height = header.height;
        let Some(epoch) = HistoryEpoch::at(schedule, height)? else {
            return if self.current.is_none() {
                Ok(HistoryAppend {
                    epoch: None,
                    auth_data_root: None,
                    nodes: Vec::new(),
                })
            } else {
                Err(HistoryError::InvalidSequence)
            };
        };
        // At the Heartwood activation the commitment field is reserved as
        // zero, and from NU5 the empty history root is zero.
        let history_root = self
            .committed_root(schedule, epoch, height)?
            .unwrap_or([0; 32]);
        let transactions = BlockTransactions::read(transactions)?;
        let counts = transactions.counts;
        let (commitment, auth_data_root) = match epoch.version {
            HistoryVersion::V1 => (history_root, None),
            HistoryVersion::V2 | HistoryVersion::V3 => {
                let auth_data_root = transactions.auth_data_root();
                (
                    block_commitments(&history_root, &auth_data_root),
                    Some(auth_data_root),
                )
            }
        };
        if header.commitment_bytes != commitment {
            return Err(HistoryError::CommitmentMismatch);
        }
        let leaf = leaf_fields(epoch, header, &roots, counts)?;
        let nodes = match &mut self.current {
            Some(tree) if tree.epoch == epoch => {
                let nodes = tree.peaks.append(&leaf)?;
                tree.through = height;
                nodes
            }
            _ => {
                let mut peaks = Peaks::new(epoch.version);
                let nodes = peaks.append(&leaf)?;
                self.current = Some(EpochTree {
                    epoch,
                    through: height,
                    peaks,
                });
                nodes
            }
        };
        Ok(HistoryAppend {
            epoch: Some(epoch),
            auth_data_root,
            nodes,
        })
    }

    /// Returns the root that the header at `height` commits to, or `None` if
    /// the block activates Heartwood.
    fn committed_root(
        &self,
        schedule: &NetworkUpgradeActivations,
        epoch: HistoryEpoch,
        height: BlockHeight,
    ) -> Result<Option<[u8; 32]>, HistoryError> {
        let Some(tree) = &self.current else {
            let previous_epoch = match height.value().checked_sub(1) {
                Some(previous) => HistoryEpoch::at(schedule, BlockHeight::new(previous))?,
                None => None,
            };
            return if epoch.start == height && previous_epoch.is_none() {
                Ok(None)
            } else {
                Err(HistoryError::InvalidSequence)
            };
        };
        if tree.through.next() != Some(height) {
            return Err(HistoryError::InvalidSequence);
        }
        if HistoryEpoch::at(schedule, tree.through)? != Some(tree.epoch) {
            return Err(HistoryError::InvalidSchedule);
        }
        tree.epoch.check_successor(epoch)?;
        tree.peaks
            .root()
            .map(Some)
            .ok_or(HistoryError::InvalidSequence)
    }

    /// Encoded peaks of the current tree, left to right.
    #[cfg(test)]
    fn encoded_peaks(&self) -> Option<(HistoryEpoch, BlockHeight, Vec<Vec<u8>>)> {
        self.current
            .as_ref()
            .map(|tree| (tree.epoch, tree.through, tree.peaks.encoded()))
    }
}
