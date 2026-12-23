//! Recognizes a trusted anchor that follows an upgrade the schedule lacks.

use super::{
    ExpectedEpoch, HistoryVerificationError, bag_peaks, block_commitment, decode_peaks, epoch_at,
    header::ConsensusHeader, node::history_root,
};
use crate::{BlockHeight, BlockId, NetworkUpgradeActivations, history::HistoryProof};

/// Finds proof that `anchor` follows a different upgrade than `schedule`.
///
/// Returns [`HistoryVerificationError::UnscheduledUpgrade`] or
/// [`HistoryVerificationError::ScheduleMismatch`] only when the trusted
/// anchor's own header commits to the branch and first height the
/// proof claims, so a server cannot fabricate the answer. `None` means the
/// proof shows no mismatch, not that the proof is valid: use
/// [`verify_history`](super::verify_history) for that, which also runs this
/// check. Call this alone to stop before downloading the blocks or states a
/// proof would verify. It is cheap because it does not check proof of work.
///
/// Only the tree active at the anchor's parent is compared. A schedule that
/// differs in an earlier tree is not recognized.
#[must_use]
pub fn proven_schedule_mismatch(
    schedule: &NetworkUpgradeActivations,
    anchor: BlockId,
    proof: &HistoryProof,
) -> Option<HistoryVerificationError> {
    let section = proof.epochs.last()?;
    let committed = section.epoch;
    let parent = BlockHeight::new(anchor.height.value().checked_sub(1)?);
    let expected = epoch_at(schedule, parent).ok()??;
    if (expected.branch_id, expected.start) == (committed.branch_id, committed.start)
        || committed.start.value() == 0
        || committed.start >= anchor.height
    {
        return None;
    }
    let header = ConsensusHeader::parse(schedule.network(), &section.header).ok()?;
    if header.hash() != anchor.hash.as_bytes() {
        return None;
    }
    let tree = ExpectedEpoch {
        epoch: committed,
        committing_height: anchor.height,
        commits_auth_data: section.auth_data_root.is_some(),
    };
    if u32::try_from(section.peaks.len()).ok()? != tree.leaf_count().count_ones() {
        return None;
    }
    let peaks = decode_peaks(&tree, &section.peaks).ok()?;
    let root = history_root(committed.branch_id, &bag_peaks(committed, &peaks).ok()?);
    if header.commitment() != block_commitment(root, section.auth_data_root) {
        return None;
    }
    if schedule
        .activation_height_by_branch_id(committed.branch_id)
        .is_none()
    {
        return Some(HistoryVerificationError::UnscheduledUpgrade {
            committed_branch_id: committed.branch_id,
            committed_activation_height: committed.start,
        });
    }
    Some(HistoryVerificationError::ScheduleMismatch {
        expected_branch_id: expected.branch_id,
        expected_activation_height: expected.start,
        committed_branch_id: committed.branch_id,
        committed_activation_height: committed.start,
    })
}

#[cfg(test)]
mod tests;
