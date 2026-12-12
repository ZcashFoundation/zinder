//! The storage-independent check of one stored checkpoint row.
//!
//! Rows sit on the test Testnet schedule, where Sapling activates at 2,
//! Orchard at 6, and Ironwood at 10, so a row at height 50 carries an empty
//! frontier for every pool.

use std::cell::Cell;

use zinder_core::{
    BlockHeight, CommitmentTreeFrontier, FinalNoteCommitmentRoot, Network,
    NetworkUpgradeActivations, ShieldedProtocol,
};

use super::{
    CanonicalCheckpointBlock, StoredCheckpointFrontier, StoredTreeStateCheckpoint,
    TreeStateCheckpointMismatch, TreeStateCheckpointMismatchKind, test_network_upgrade_activations,
    verify_stored_tree_state_checkpoint,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const HEIGHT: u32 = 50;

#[test]
fn an_intact_row_matching_its_canonical_block_passes() -> TestResult {
    let verified = verify_stored_tree_state_checkpoint(intact_row(), &activations()?, || {
        Ok::<_, &str>(CanonicalCheckpointBlock::BlockTime(i64::from(HEIGHT)))
    })?;

    assert_eq!(verified, None);
    Ok(())
}

#[test]
fn a_frontier_that_does_not_derive_its_root_fails_without_reading_the_block() -> TestResult {
    let mut row = intact_row();
    let sapling = row.frontiers[0]
        .as_mut()
        .ok_or("row holds no Sapling frontier")?;
    let mut root = sapling.final_root.as_bytes();
    root[0] ^= 0xff;
    sapling.final_root = FinalNoteCommitmentRoot::from_bytes(root);
    let block_read = Cell::new(false);

    let mismatch = verify_stored_tree_state_checkpoint(row, &activations()?, || {
        block_read.set(true);
        Ok::<_, &str>(CanonicalCheckpointBlock::BlockTime(i64::from(HEIGHT)))
    })?
    .ok_or("a wrong root must fail")?;

    assert_eq!(
        (mismatch.height, mismatch.kind, mismatch.pool),
        (
            BlockHeight::new(HEIGHT),
            TreeStateCheckpointMismatchKind::Row,
            Some(ShieldedProtocol::Sapling)
        )
    );
    assert!(
        mismatch.reason.contains("root does not match"),
        "{}",
        mismatch.reason
    );
    assert!(!block_read.get());
    Ok(())
}

#[test]
fn a_missing_frontier_of_an_active_pool_fails_for_that_pool() -> TestResult {
    let mut row = intact_row();
    row.frontiers[2] = None;

    let verified = verify_stored_tree_state_checkpoint(row, &activations()?, || {
        Err("the canonical block is not read once a frontier fails")
    })?;

    assert_eq!(
        verified,
        Some(row_mismatch(
            Some(ShieldedProtocol::Ironwood),
            "the checkpoint has no frontier for the Ironwood pool although it is active",
        ))
    );
    Ok(())
}

#[test]
fn a_row_fails_without_a_pool_when_its_canonical_block_disagrees_or_cannot_vouch() -> TestResult {
    let other_time = verify_stored_tree_state_checkpoint(intact_row(), &activations()?, || {
        Ok::<_, &str>(CanonicalCheckpointBlock::BlockTime(7))
    })?;
    let unusable = verify_stored_tree_state_checkpoint(intact_row(), &activations()?, || {
        Ok::<_, &str>(CanonicalCheckpointBlock::Unusable(
            "the canonical block has no header".to_owned(),
        ))
    })?;

    assert_eq!(
        other_time,
        Some(row_mismatch(
            None,
            "the checkpoint block time 50 differs from the canonical block time 7",
        ))
    );
    assert_eq!(
        unusable,
        Some(row_mismatch(None, "the canonical block has no header"))
    );
    Ok(())
}

#[test]
fn a_failed_canonical_block_read_is_an_error_not_a_mismatch() -> TestResult {
    let verified =
        verify_stored_tree_state_checkpoint(intact_row(), &activations()?, || Err("read failed"));

    assert_eq!(verified, Err("read failed"));
    Ok(())
}

fn intact_row() -> StoredTreeStateCheckpoint {
    let empty = |protocol| {
        let frontier = CommitmentTreeFrontier::empty(protocol);
        Some(StoredCheckpointFrontier {
            final_root: frontier.final_root(),
            final_state: frontier.final_state_bytes().to_vec(),
        })
    };
    StoredTreeStateCheckpoint {
        height: BlockHeight::new(HEIGHT),
        block_time_seconds: HEIGHT,
        frontiers: [
            empty(ShieldedProtocol::Sapling),
            empty(ShieldedProtocol::Orchard),
            empty(ShieldedProtocol::Ironwood),
        ],
    }
}

fn row_mismatch(pool: Option<ShieldedProtocol>, reason: &str) -> TreeStateCheckpointMismatch {
    TreeStateCheckpointMismatch {
        height: BlockHeight::new(HEIGHT),
        kind: TreeStateCheckpointMismatchKind::Row,
        pool,
        reason: reason.to_owned(),
    }
}

fn activations() -> Result<NetworkUpgradeActivations, Box<dyn std::error::Error>> {
    Ok(test_network_upgrade_activations(Network::ZcashTestnet)?)
}
