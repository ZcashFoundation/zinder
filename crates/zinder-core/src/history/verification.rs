//! Wallet-side verification of history proofs against a caller's trust anchor.
//!
//! The caller supplies the network's activation schedule, an anchor block it
//! trusts, and the heights it asked for. Everything the verifier compares
//! against comes from those three inputs: the epochs a proof must cross, the
//! committing heights, the peak widths, the path directions, and the span of
//! every node. The proof only supplies bytes to check.

use blake2b_simd::Params;
use thiserror::Error;

use super::{
    HistoryEpoch, HistoryEpochProof, HistoryError, HistoryPath, HistoryProof, HistoryVersion,
    MAX_HISTORY_PROOF_HEADERS, MAX_HISTORY_PROOF_LEAVES,
};
use crate::{
    BlockFinalNoteCommitmentRoots, BlockHash, BlockHeight, BlockId, ConsensusBranchId,
    FinalNoteCommitmentRoot, NetworkUpgradeActivations,
};

mod difficulty;
mod header;
mod node;
mod reader;
#[cfg(feature = "authenticated-scan")]
mod scan;
mod schedule;
#[cfg(feature = "authenticated-scan")]
pub use scan::{CompactScanPlan, verify_compact_scan};
pub use schedule::proven_schedule_mismatch;
#[cfg(test)]
mod tests;

use header::{ConsensusHeader, WorkFault};
use node::{HistoryNode, history_root};

/// A block that a header chain ending at the caller's anchor commits to.
///
/// Only [`verify_history`] creates this value, after checking each committing
/// header's Equihash solution and difficulty target, the commitment each
/// header makes to its history tree, the path from the block's leaf to that
/// tree, and the link from every crossed activation block to the next tree.
/// It does not show that the anchor is on the best chain, which is the
/// caller's trust decision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedHistoryBlock {
    anchor: BlockId,
    block_time: u32,
    roots: BlockFinalNoteCommitmentRoots,
}

impl VerifiedHistoryBlock {
    /// Height and hash of the verified block.
    #[must_use]
    pub const fn block_id(&self) -> BlockId {
        BlockId::new(self.roots.height, self.roots.block_hash)
    }

    /// Header time of the verified block, in Unix seconds.
    #[must_use]
    pub const fn block_time(&self) -> u32 {
        self.block_time
    }

    /// Final note commitment roots after the verified block.
    ///
    /// Sapling is always present. Orchard is present from NU5 and Ironwood
    /// from NU6.3, the upgrades whose history leaves record them. Roots use
    /// node RPC byte order, so Sapling is reversed from its leaf encoding.
    #[must_use]
    pub const fn roots(&self) -> BlockFinalNoteCommitmentRoots {
        self.roots
    }

    /// The trusted anchor whose header chain commits to this block.
    #[must_use]
    pub const fn anchor(&self) -> BlockId {
        self.anchor
    }
}

/// Why a history proof does not establish the requested blocks under an anchor.
///
/// [`InvalidRequest`](Self::InvalidRequest) and
/// [`HeightOutsideHistory`](Self::HeightOutsideHistory) reject the caller's
/// request. [`UnsupportedUpgrade`](Self::UnsupportedUpgrade) and
/// [`InvalidSchedule`](Self::InvalidSchedule) reject the caller's schedule.
/// [`UnscheduledUpgrade`](Self::UnscheduledUpgrade) and
/// [`ScheduleMismatch`](Self::ScheduleMismatch) mean the trusted anchor
/// follows an upgrade the caller's schedule lacks or places elsewhere.
///
/// Every other variant means the proof does not establish the blocks, so the
/// caller must not use them. It does not say who is at fault: the server may
/// have sent invalid evidence, or the caller's schedule may differ from the
/// chain in a way the proof cannot show.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[non_exhaustive]
pub enum HistoryVerificationError {
    /// The request names no height, more than eight, or one height twice.
    #[error("a history proof request names one to eight distinct heights")]
    InvalidRequest,
    /// A requested height is before Heartwood activation or not below the anchor.
    #[error("height {} is not between Heartwood activation and the anchor", .height.value())]
    HeightOutsideHistory {
        /// The requested height outside the anchor's history.
        height: BlockHeight,
    },
    /// The schedule assigns a height an upgrade with no known history encoding.
    #[error("the upgrade active at height {} has no known history encoding", .height.value())]
    UnsupportedUpgrade {
        /// The height whose upgrade is unknown.
        height: BlockHeight,
    },
    /// The schedule does not define consistent history trees below the anchor.
    #[error("the activation schedule does not define consistent history trees")]
    InvalidSchedule,
    /// The trusted anchor's header commits to an upgrade the schedule lacks.
    ///
    /// A server cannot fabricate this error for an anchor the caller trusts.
    #[error(
        "the trusted checkpoint follows a network upgrade this client does not have (branch \
         {committed_branch_id} from height {}): update the client. If it is already current, \
         check its activation schedule and the checkpoint",
        .committed_activation_height.value()
    )]
    UnscheduledUpgrade {
        /// Branch the anchor's header commits to.
        committed_branch_id: ConsensusBranchId,
        /// Height at which that branch activated.
        committed_activation_height: BlockHeight,
    },
    /// The trusted anchor's header commits to an upgrade the schedule has, but
    /// the schedule expects another upgrade or activation height there.
    ///
    /// The activation may have moved after this client was released, or the
    /// anchor may come from a chain that missed an upgrade. A server cannot
    /// fabricate this error for an anchor the caller trusts.
    #[error(
        "the trusted checkpoint follows branch {committed_branch_id} from height {}, but this \
         client expects branch {expected_branch_id} from height {}: update the client. If it is \
         already current, check its activation schedule and get a checkpoint from an up-to-date \
         node",
        .committed_activation_height.value(),
        .expected_activation_height.value()
    )]
    ScheduleMismatch {
        /// Branch the schedule expects at the anchor's parent.
        expected_branch_id: ConsensusBranchId,
        /// Height at which the schedule activates the expected branch.
        expected_activation_height: BlockHeight,
        /// Branch the anchor's header commits to.
        committed_branch_id: ConsensusBranchId,
        /// Height at which the committed branch activated.
        committed_activation_height: BlockHeight,
    },
    /// The proof's trees, committing heights, authorization roots, peaks,
    /// paths, or sibling counts differ from what the request requires.
    #[error("the history proof does not have the shape the request requires")]
    UnexpectedProofShape,
    /// A history node is malformed, noncanonical, or overflows an aggregate.
    #[error("a history node is malformed")]
    MalformedNode,
    /// The leaf at this height does not describe exactly one block.
    #[error("the history leaf at height {} is not a well-formed block leaf", .height.value())]
    InvalidLeaf {
        /// Height of the leaf.
        height: BlockHeight,
    },
    /// The path from this height's leaf does not reproduce its peak.
    #[error("the history path for height {} does not reach its peak", .height.value())]
    InvalidPath {
        /// Height of the leaf whose path failed.
        height: BlockHeight,
    },
    /// The shielded scan or the transaction openings differ from the committed block.
    #[error("the shielded scan at height {} does not match the committed block", .height.value())]
    InvalidCompactBlock {
        /// The block whose authentication failed.
        height: BlockHeight,
    },
    /// The block at this height has a transaction opening in a format this
    /// release does not read.
    ///
    /// The format is the server's unauthenticated claim.
    #[error("a transaction at height {} uses a format this release does not support", .height.value())]
    UnsupportedTransactionFormat {
        /// The block whose transactions could not be checked.
        height: BlockHeight,
    },
    /// The consensus header at this height has the wrong size, version, or framing.
    #[error("the consensus header at height {} is malformed", .height.value())]
    MalformedHeader {
        /// Height of the committing header.
        height: BlockHeight,
    },
    /// The header at the anchor height does not hash to the anchor.
    #[error("the anchor header does not match the trusted anchor hash")]
    AnchorMismatch,
    /// The header at this height does not commit to the proven history tree.
    #[error("the header at height {} does not commit to the proven history", .height.value())]
    CommitmentMismatch {
        /// Height of the committing header.
        height: BlockHeight,
    },
    /// The activation block at this height is not the leaf the next tree proves.
    #[error("the activation header at height {} does not match its history leaf", .height.value())]
    ActivationMismatch {
        /// Height of the activation block.
        height: BlockHeight,
    },
    /// The header at this height has an invalid target, a target above the
    /// network limit, or a hash above its target.
    #[error("the header at height {} does not meet a valid difficulty target", .height.value())]
    InvalidTarget {
        /// Height of the committing header.
        height: BlockHeight,
    },
    /// The header at this height has an invalid Equihash solution.
    #[error("the header at height {} has an invalid Equihash solution", .height.value())]
    InvalidSolution {
        /// Height of the committing header.
        height: BlockHeight,
    },
}

/// Verifies that the blocks at `heights` are committed to by `anchor`.
///
/// `schedule` must be the trusted activation schedule of the anchor's
/// network, and `anchor` a block the caller already trusts. A history leaf
/// becomes provable once a later header commits to it, so every height must
/// be at or after Heartwood activation and below the anchor. `heights` names
/// one to eight distinct heights in any order, and the result lists the
/// verified blocks in that order.
///
/// # Errors
///
/// Returns a [`HistoryVerificationError`] that separates a rejected request
/// or schedule, and an anchor that follows an upgrade the schedule lacks,
/// from a proof that does not verify.
pub fn verify_history(
    schedule: &NetworkUpgradeActivations,
    anchor: BlockId,
    heights: &[BlockHeight],
    proof: &HistoryProof,
) -> Result<Vec<VerifiedHistoryBlock>, HistoryVerificationError> {
    let requested = sorted_request(heights)?;
    let expected = expected_epochs(schedule, anchor, &requested)?;
    if let Some(mismatch) = proven_schedule_mismatch(schedule, anchor, proof) {
        return Err(mismatch);
    }
    if proof.epochs.len() != expected.len() {
        return Err(HistoryVerificationError::UnexpectedProofShape);
    }

    let headers = expected
        .iter()
        .zip(&proof.epochs)
        .map(|(epoch, evidence)| {
            ConsensusHeader::parse(schedule.network(), &evidence.header).map_err(|_| {
                HistoryVerificationError::MalformedHeader {
                    height: epoch.committing_height,
                }
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if headers.last().map(ConsensusHeader::hash) != Some(anchor.hash.as_bytes()) {
        return Err(HistoryVerificationError::AnchorMismatch);
    }

    let mut leaves = Vec::with_capacity(requested.len());
    let mut closed = None;
    for ((epoch, evidence), header) in expected.iter().zip(&proof.epochs).zip(&headers) {
        leaves.extend(check_epoch(epoch, evidence, &requested, header, closed)?);
        closed = Some(header);
    }
    for (epoch, header) in expected.iter().zip(&headers) {
        check_work(epoch.committing_height, header)?;
    }

    heights
        .iter()
        .map(|height| {
            leaves
                .iter()
                .find(|(leaf_height, _)| leaf_height == height)
                .map(|(height, leaf)| verified_block(anchor, *height, leaf))
                .ok_or(HistoryVerificationError::UnexpectedProofShape)
        })
        .collect()
}

/// One history tree the proof must cross, as the trusted schedule defines it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ExpectedEpoch {
    epoch: HistoryEpoch,
    /// The anchor, or the activation block that closes this tree.
    committing_height: BlockHeight,
    /// Whether the committing header is NU5 or later, where
    /// `hashBlockCommitments` also covers `hashAuthDataRoot`. NU5 introduced
    /// that commitment together with V2 history nodes.
    commits_auth_data: bool,
}

impl ExpectedEpoch {
    fn first_height(&self) -> u64 {
        u64::from(self.epoch.start.value())
    }

    fn leaf_count(&self) -> u64 {
        u64::from(self.committing_height.value()) - self.first_height()
    }

    fn contains(&self, height: BlockHeight) -> bool {
        (self.epoch.start..self.committing_height).contains(&height)
    }
}

/// A complete subtree of one history tree, verified against its span.
#[derive(Clone, Copy, Debug)]
struct Peak {
    first_height: u64,
    width: u64,
    node: HistoryNode,
}

/// Checks a wallet's request and the upgrades it spans before contacting a server.
///
/// # Errors
///
/// Rejects invalid heights and unsupported or inconsistent activation schedules.
pub fn validate_history_request(
    schedule: &NetworkUpgradeActivations,
    anchor: BlockId,
    heights: &[BlockHeight],
) -> Result<(), HistoryVerificationError> {
    expected_epochs(schedule, anchor, &sorted_request(heights)?)?;
    Ok(())
}

fn sorted_request(heights: &[BlockHeight]) -> Result<Vec<BlockHeight>, HistoryVerificationError> {
    if heights.is_empty() || heights.len() > MAX_HISTORY_PROOF_LEAVES {
        return Err(HistoryVerificationError::InvalidRequest);
    }
    let mut sorted = heights.to_vec();
    sorted.sort_unstable();
    if sorted
        .windows(2)
        .any(|pair| matches!(pair, [left, right] if left == right))
    {
        return Err(HistoryVerificationError::InvalidRequest);
    }
    Ok(sorted)
}

/// Walks back from the anchor to the tree holding the earliest requested height.
///
/// Each tree is the one active at its committing block's parent, and starts at
/// the committing height of the tree before it.
fn expected_epochs(
    schedule: &NetworkUpgradeActivations,
    anchor: BlockId,
    requested: &[BlockHeight],
) -> Result<Vec<ExpectedEpoch>, HistoryVerificationError> {
    let (Some(&earliest), Some(&latest)) = (requested.first(), requested.last()) else {
        return Err(HistoryVerificationError::InvalidRequest);
    };
    let outside = HistoryVerificationError::HeightOutsideHistory { height: earliest };
    if earliest.value() == 0 {
        return Err(outside);
    }
    if latest >= anchor.height {
        return Err(HistoryVerificationError::HeightOutsideHistory { height: latest });
    }
    let mut committing_height = anchor.height;
    let mut committing_epoch = epoch_at(schedule, committing_height)?.ok_or(outside)?;
    let mut epochs = Vec::new();
    loop {
        let parent = committing_height
            .value()
            .checked_sub(1)
            .map(BlockHeight::new)
            .ok_or(HistoryVerificationError::InvalidSchedule)?;
        let epoch = epoch_at(schedule, parent)?.ok_or(outside)?;
        epoch
            .check_successor(committing_epoch)
            .map_err(|_| HistoryVerificationError::InvalidSchedule)?;
        if epoch.start > parent || epochs.len() == MAX_HISTORY_PROOF_HEADERS {
            return Err(HistoryVerificationError::InvalidSchedule);
        }
        epochs.push(ExpectedEpoch {
            epoch,
            committing_height,
            commits_auth_data: committing_epoch.version != HistoryVersion::V1,
        });
        if epoch.start <= earliest {
            epochs.reverse();
            return Ok(epochs);
        }
        committing_height = epoch.start;
        committing_epoch = epoch;
    }
}

fn epoch_at(
    schedule: &NetworkUpgradeActivations,
    height: BlockHeight,
) -> Result<Option<HistoryEpoch>, HistoryVerificationError> {
    HistoryEpoch::at(schedule, height).map_err(|error| {
        if error == HistoryError::UnsupportedUpgrade {
            HistoryVerificationError::UnsupportedUpgrade { height }
        } else {
            HistoryVerificationError::InvalidSchedule
        }
    })
}

/// Checks one tree and returns the leaves it proves, by height.
///
/// `closed` is the header that closed the previous tree. Its block is the
/// first leaf of this tree, which links the two.
fn check_epoch(
    expected: &ExpectedEpoch,
    evidence: &HistoryEpochProof,
    requested: &[BlockHeight],
    header: &ConsensusHeader<'_>,
    closed: Option<&ConsensusHeader<'_>>,
) -> Result<Vec<(BlockHeight, HistoryNode)>, HistoryVerificationError> {
    check_epoch_shape(expected, evidence, requested, closed.is_none())?;
    let peaks = decode_peaks(expected, &evidence.peaks)?;
    let mut leaves = Vec::with_capacity(evidence.paths.len());
    for path in &evidence.paths {
        leaves.push((path.height, check_path(expected, &peaks, path)?));
    }

    let root = bag_peaks(expected.epoch, &peaks)?;
    let history_root = history_root(expected.epoch.branch_id, &root);
    if header.commitment() != block_commitment(history_root, evidence.auth_data_root) {
        return Err(HistoryVerificationError::CommitmentMismatch {
            height: expected.committing_height,
        });
    }

    if let Some(closed) = closed {
        let opens_epoch = leaves.first().map(|(_, leaf)| leaf).is_some_and(|leaf| {
            leaf.commitment == closed.hash()
                && leaf.first_time == closed.time()
                && leaf.first_bits == closed.bits()
        });
        if !opens_epoch {
            return Err(HistoryVerificationError::ActivationMismatch {
                height: expected.epoch.start,
            });
        }
    }
    leaves.retain(|(height, _)| requested.binary_search(height).is_ok());
    Ok(leaves)
}

/// Compares every count and height the trusted inputs fix before decoding.
fn check_epoch_shape(
    expected: &ExpectedEpoch,
    evidence: &HistoryEpochProof,
    requested: &[BlockHeight],
    is_first: bool,
) -> Result<(), HistoryVerificationError> {
    let mut path_heights: Vec<BlockHeight> = requested
        .iter()
        .copied()
        .filter(|height| expected.contains(*height))
        .collect();
    if !is_first && path_heights.first() != Some(&expected.epoch.start) {
        path_heights.insert(0, expected.epoch.start);
    }
    let peak_count = usize::try_from(expected.leaf_count().count_ones()).ok();
    let matches = evidence.epoch == expected.epoch
        && evidence.committing_height == expected.committing_height
        && evidence.auth_data_root.is_some() == expected.commits_auth_data
        && Some(evidence.peaks.len()) == peak_count
        && evidence
            .paths
            .iter()
            .map(|path| path.height)
            .eq(path_heights.iter().copied());
    if matches {
        Ok(())
    } else {
        Err(HistoryVerificationError::UnexpectedProofShape)
    }
}

/// Decodes the peaks, each of which must span exactly its expected leaves.
fn decode_peaks(
    expected: &ExpectedEpoch,
    peaks: &[Vec<u8>],
) -> Result<Vec<Peak>, HistoryVerificationError> {
    let mut first_height = expected.first_height();
    let leaf_count = expected.leaf_count();
    let widths = (0..u64::BITS)
        .rev()
        .map(|bit| 1_u64 << bit)
        .filter(|width| leaf_count & width != 0);
    widths
        .zip(peaks)
        .map(|(width, bytes)| {
            let node = HistoryNode::decode(expected.epoch.version, bytes)
                .map_err(|_| HistoryVerificationError::MalformedNode)?;
            if !node.spans(first_height, first_height + width - 1) {
                return Err(HistoryVerificationError::UnexpectedProofShape);
            }
            let peak = Peak {
                first_height,
                width,
                node,
            };
            first_height += width;
            Ok(peak)
        })
        .collect()
}

/// Folds a leaf with its siblings and requires the result to equal its peak.
fn check_path(
    expected: &ExpectedEpoch,
    peaks: &[Peak],
    path: &HistoryPath,
) -> Result<HistoryNode, HistoryVerificationError> {
    let height = u64::from(path.height.value());
    let peak = peaks
        .iter()
        .find(|peak| (peak.first_height..peak.first_height + peak.width).contains(&height))
        .ok_or(HistoryVerificationError::UnexpectedProofShape)?;
    if usize::try_from(peak.width.trailing_zeros()).ok() != Some(path.siblings.len()) {
        return Err(HistoryVerificationError::UnexpectedProofShape);
    }
    let version = expected.epoch.version;
    let leaf = HistoryNode::decode(version, &path.leaf)
        .map_err(|_| HistoryVerificationError::MalformedNode)?;
    if !leaf.is_leaf_at(height) {
        return Err(HistoryVerificationError::InvalidLeaf {
            height: path.height,
        });
    }

    let invalid = HistoryVerificationError::InvalidPath {
        height: path.height,
    };
    let offset = height - peak.first_height;
    let mut node = leaf;
    for (level, bytes) in (0..u64::BITS).zip(&path.siblings) {
        let sibling = HistoryNode::decode(version, bytes)
            .map_err(|_| HistoryVerificationError::MalformedNode)?;
        let position = offset >> level;
        let sibling_first = peak.first_height + ((position ^ 1) << level);
        if !sibling.spans(sibling_first, sibling_first + (1 << level) - 1) {
            return Err(invalid);
        }
        let (left, right) = if position & 1 == 0 {
            (&node, &sibling)
        } else {
            (&sibling, &node)
        };
        node = HistoryNode::combine(expected.epoch.branch_id, left, right).map_err(|_| invalid)?;
    }
    if node == peak.node {
        Ok(leaf)
    } else {
        Err(invalid)
    }
}

/// Bags the peaks left to right into the node whose hash is the tree's root.
fn bag_peaks(epoch: HistoryEpoch, peaks: &[Peak]) -> Result<HistoryNode, HistoryVerificationError> {
    let (first, rest) = peaks
        .split_first()
        .ok_or(HistoryVerificationError::UnexpectedProofShape)?;
    rest.iter()
        .try_fold(first.node, |bagged, peak| {
            HistoryNode::combine(epoch.branch_id, &bagged, &peak.node)
        })
        .map_err(|_| HistoryVerificationError::MalformedNode)
}

/// The value a committing header stores for a history root.
///
/// Before NU5 a header stores the root itself. From NU5 it stores the ZIP 244
/// `hashBlockCommitments` over the root, its own authorization root, and a
/// zero terminator.
fn block_commitment(history_root: [u8; 32], auth_data_root: Option<[u8; 32]>) -> [u8; 32] {
    let Some(auth_data_root) = auth_data_root else {
        return history_root;
    };
    let digest = Params::new()
        .hash_length(32)
        .personal(b"ZcashBlockCommit")
        .to_state()
        .update(&history_root)
        .update(&auth_data_root)
        .update(&[0_u8; 32])
        .finalize();
    let mut commitment = [0_u8; 32];
    commitment.copy_from_slice(digest.as_bytes());
    commitment
}

fn check_work(
    height: BlockHeight,
    header: &ConsensusHeader<'_>,
) -> Result<(), HistoryVerificationError> {
    header.check_work().map_err(|fault| match fault {
        WorkFault::Target => HistoryVerificationError::InvalidTarget { height },
        WorkFault::Solution => HistoryVerificationError::InvalidSolution { height },
    })
}

fn verified_block(
    anchor: BlockId,
    height: BlockHeight,
    leaf: &HistoryNode,
) -> VerifiedHistoryBlock {
    let mut sapling = leaf.sapling.first_root;
    sapling.reverse();
    let pool_root = |pool: Option<node::PoolSpan>| {
        pool.map(|pool| FinalNoteCommitmentRoot::from_bytes(pool.first_root))
    };
    VerifiedHistoryBlock {
        anchor,
        block_time: leaf.first_time,
        roots: BlockFinalNoteCommitmentRoots::new(
            height,
            BlockHash::from_bytes(leaf.commitment),
            Some(FinalNoteCommitmentRoot::from_bytes(sapling)),
            pool_root(leaf.orchard),
            pool_root(leaf.ironwood),
        ),
    }
}
