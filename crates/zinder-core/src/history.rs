//! ZIP 221 history trees and inclusion under a caller-selected anchor.
//!
//! A header commits to history through its parent. At an upgrade the first
//! header closes the previous tree and the block itself opens the next one.

use thiserror::Error;
use zcash_protocol::consensus::{BranchId, UPGRADES_IN_ORDER};

use crate::{BlockHeight, ConsensusBranchId, NetworkUpgradeActivations};

mod header;
#[cfg(feature = "history-verification")]
mod verification;
#[cfg(feature = "history-writer")]
mod writer;

pub use header::{consensus_header_from_block, consensus_header_from_solution, extract_solution};
#[cfg(feature = "history-verification")]
pub use verification::{
    HistoryVerificationError, VerifiedHistoryBlock, proven_schedule_mismatch,
    validate_history_request, verify_history,
};
#[cfg(feature = "history-writer")]
pub use writer::{HistoryAppend, HistoryTree};

#[cfg(feature = "authenticated-scan")]
pub use verification::{CompactScanPlan, verify_compact_scan};

/// Longest contiguous authenticated wallet scan.
pub const MAX_AUTHENTICATED_SCAN_BLOCKS: usize = 1_000;
/// A V4 opening can include the entire transaction and its length prefix.
pub const MAX_COMPACT_WITNESS_BYTES: usize = 3 * 1024 * 1024;

/// Complement to the shielded scan fields of a single compact block.
///
/// This is untrusted until checked with the two boundary paths and the
/// complete range of blocks under the caller's independent anchor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompactBlockWitness {
    /// Height in the contiguous scan.
    pub height: BlockHeight,
    /// Compact target used to reconstruct ZIP 221 work.
    pub bits: u32,
    /// Roots in ZIP 221 order for pools with transactions. At an upgrade
    /// include every active pool, even when its count is zero.
    pub final_roots: Vec<u8>,
    /// Consensus header and transaction openings, empty on a quiet block.
    pub transactions: Vec<u8>,
}

/// Largest serialized node supported by the history codec.
pub const MAX_HISTORY_NODE_BYTES: usize = 317;
#[cfg(feature = "history-writer")]
const _: () = assert!(MAX_HISTORY_NODE_BYTES == zcash_history::MAX_NODE_DATA_SIZE);

/// Maximum number of distinct requested block heights in one history proof.
pub const MAX_HISTORY_PROOF_LEAVES: usize = 8;
/// Maximum number of committing headers, including upgrade transitions.
pub const MAX_HISTORY_PROOF_HEADERS: usize = 16;

/// Consensus encoding of a history node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryVersion {
    /// Heartwood and Canopy, with Sapling roots.
    V1,
    /// NU5 through NU6.2, with Orchard roots.
    V2,
    /// NU6.3 through NU8, with Ironwood roots.
    V3,
}

/// One history tree, identified by its effective network upgrade.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryEpoch {
    /// Height of the first leaf.
    pub start: BlockHeight,
    /// Personalization of the history hashes.
    pub branch_id: ConsensusBranchId,
    /// Encoding used by every node in this tree.
    pub version: HistoryVersion,
}

impl HistoryEpoch {
    /// Finds the tree containing a block, returning `None` before Heartwood.
    ///
    /// # Errors
    ///
    /// Rejects unknown branch IDs and trees that start at genesis.
    pub fn at(
        schedule: &NetworkUpgradeActivations,
        height: BlockHeight,
    ) -> Result<Option<Self>, HistoryError> {
        let Some(active) = schedule.active_at(height) else {
            return Ok(None);
        };
        let branch = BranchId::try_from(active.branch_id.value())
            .map_err(|_| HistoryError::UnsupportedUpgrade)?;
        let version = match branch {
            BranchId::Sprout | BranchId::Overwinter | BranchId::Sapling | BranchId::Blossom => {
                return Ok(None);
            }
            BranchId::Heartwood | BranchId::Canopy => HistoryVersion::V1,
            BranchId::Nu5 | BranchId::Nu6 | BranchId::Nu6_1 | BranchId::Nu6_2 => HistoryVersion::V2,
            BranchId::Nu6_3 | BranchId::Nu7 | BranchId::Nu8 => HistoryVersion::V3,
        };
        if active.activation_height.value() == 0 {
            return Err(HistoryError::InvalidSchedule);
        }
        Ok(Some(Self {
            start: active.activation_height,
            branch_id: active.branch_id,
            version,
        }))
    }

    /// Checks the upgrade order between a leaf's tree and its committing block.
    ///
    /// # Errors
    ///
    /// Rejects a transition that reverses the consensus upgrade order.
    pub fn check_successor(self, next: Self) -> Result<(), HistoryError> {
        if self == next {
            return Ok(());
        }
        let rank = |epoch: Self| {
            UPGRADES_IN_ORDER
                .iter()
                .position(|upgrade| u32::from(upgrade.branch_id()) == epoch.branch_id.value())
                .ok_or(HistoryError::UnsupportedUpgrade)
        };
        if self.start >= next.start || rank(self)? >= rank(next)? {
            return Err(HistoryError::InvalidSchedule);
        }
        Ok(())
    }
}

/// Evidence for the requested blocks, awaiting verification.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryProof {
    /// Consecutive history trees, oldest first, ending at the anchor's parent.
    pub epochs: Vec<HistoryEpochProof>,
}

/// Authentication paths sharing a set of peaks and a committing header.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryEpochProof {
    /// Upgrade governing the leaves, including at a change of branch.
    pub epoch: HistoryEpoch,
    /// Height of the anchor or the activation that closes this tree.
    pub committing_height: BlockHeight,
    /// Consensus serialization of that header, including the solution.
    pub header: Vec<u8>,
    /// ZIP 244 authorization root of the committing block, starting at NU5.
    pub auth_data_root: Option<[u8; 32]>,
    /// Complete subtree roots in left-to-right order, in ZIP 221 encoding.
    pub peaks: Vec<Vec<u8>>,
    /// Paths in height order, including the activation leaf linking the prior tree.
    pub paths: Vec<HistoryPath>,
}

/// A leaf and its path to one peak within an upgrade's history tree.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryPath {
    /// Height of this block.
    pub height: BlockHeight,
    /// Serialized ZIP 221 leaf.
    pub leaf: Vec<u8>,
    /// Serialized siblings in order from leaf to peak.
    pub siblings: Vec<Vec<u8>>,
}

/// Failure to derive, restore, or read a history tree.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[non_exhaustive]
pub enum HistoryError {
    /// No consistent history epochs can be determined.
    #[error("inconsistent history activation schedule")]
    InvalidSchedule,
    /// The branch has no supported encoding.
    #[error("unsupported history upgrade")]
    UnsupportedUpgrade,
    /// The consensus header is malformed or names a different block.
    #[error("invalid consensus header")]
    InvalidHeader,
    /// The raw header hashes to the expected block but disagrees with its stored fields.
    #[error("stored header fields disagree with the authenticated consensus header")]
    HeaderFieldsMismatch,
    /// The target cannot yield valid block work.
    #[error("invalid block difficulty target")]
    InvalidTarget,
    /// A node's bytes, bounds, or aggregate fields are invalid.
    #[error("invalid history node")]
    InvalidNode,
    /// A required pool's final root is absent or for another block.
    #[error("invalid final note commitment roots")]
    InvalidRoots,
    /// Transaction facts cannot be used to construct this leaf.
    #[error("invalid history transaction facts")]
    InvalidTransactions,
    /// The next block does not extend the restored prefix.
    #[error("history block does not extend the current tree")]
    InvalidSequence,
    /// The header failed to commit to its parent's history.
    #[error("block header disagrees with computed history commitment")]
    CommitmentMismatch,
    /// The evidence cannot connect the requested leaves to the anchor.
    #[error("invalid history proof")]
    InvalidProof,
    /// A height lies outside the history covered by the anchor.
    #[error("a history leaf must be at or after Heartwood and below the anchor")]
    InvalidLeaf,
    /// The request exceeds a resource bound.
    #[error("history proof exceeds the supported limits")]
    TooLarge,
    /// A proof claims a history node encoding newer than this release reads.
    #[error("the history encoding is newer than this release supports")]
    UnsupportedEncoding,
}
