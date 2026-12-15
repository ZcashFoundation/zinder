//! Inputs the writer must refuse, leaving the tree unchanged and never panicking.

use primitive_types::U256;
use zcash_history::{MAX_NODE_DATA_SIZE, NodeData, NodeDataV2, NodeDataV3, V1, V2, V3, Version};

use super::super::HistoryTree;
use super::{
    BLOSSOM, CANOPY, HEARTWOOD, NU5, NU6_3, OVERWINTER, SAPLING, TestResult, header,
    reference_auth_data_root, reference_block_commitments, roots, schedule, transaction,
};
use crate::history::{HistoryEpoch, HistoryError, HistoryVersion};
use crate::{
    AuthDigest, BlockHash, BlockHeight, ConsensusBranchId, NetworkUpgradeActivations,
    TransactionPublicFacts, TransactionVersion, UnsupportedSection,
};

const REGTEST_BITS: u32 = 0x200f_0f0f;
const SAPLING_ROOT: [u8; 32] = [0x5a; 32];

fn heartwood_at_10_nu5_at_20() -> TestResult<NetworkUpgradeActivations> {
    schedule(&[
        ("Overwinter", OVERWINTER, 1),
        ("Sapling", SAPLING, 1),
        ("Blossom", BLOSSOM, 1),
        ("Heartwood", HEARTWOOD, 10),
        ("NU5", NU5, 20),
    ])
}

/// Appends a block whose only transaction is a version 4 coinbase.
fn append_v1(
    tree: &mut HistoryTree,
    schedule: &NetworkUpgradeActivations,
    height: u32,
    commitment: [u8; 32],
) -> Result<(), HistoryError> {
    let header = header(
        height,
        [height.to_le_bytes()[0]; 32],
        commitment,
        1_700_000_000,
        REGTEST_BITS,
    );
    let roots = roots(&header, Some(SAPLING_ROOT), None, None);
    tree.append(schedule, &header, roots, &[transaction(None, [false; 3])])
        .map(|_| ())
}

fn v1_node(start: u64, end: u64, work: U256, sapling_tx: u64) -> NodeData {
    NodeData {
        consensus_branch_id: HEARTWOOD,
        subtree_commitment: [1; 32],
        start_time: 1,
        end_time: 2,
        start_target: REGTEST_BITS,
        end_target: REGTEST_BITS,
        start_sapling_root: [3; 32],
        end_sapling_root: [4; 32],
        subtree_total_work: work,
        start_height: start,
        end_height: end,
        sapling_tx,
    }
}

const fn epoch(start: u32, branch_id: u32, version: HistoryVersion) -> HistoryEpoch {
    HistoryEpoch {
        start: BlockHeight::new(start),
        branch_id: ConsensusBranchId::new(branch_id),
        version,
    }
}

const HEARTWOOD_EPOCH: HistoryEpoch = epoch(10, HEARTWOOD, HistoryVersion::V1);

#[test]
fn opens_history_only_at_the_first_heartwood_block() -> TestResult {
    let schedule = heartwood_at_10_nu5_at_20()?;
    let mut tree = HistoryTree::default();
    // Blocks before Heartwood add nothing and need no roots.
    let early = header(5, [5; 32], [9; 32], 1_700_000_000, 0);
    let appended = tree.append(&schedule, &early, roots(&early, None, None, None), [])?;
    assert_eq!(
        (appended.epoch, appended.nodes.len(), tree.root()),
        (None, 0, None)
    );
    for height in [11, 20, 21] {
        assert_eq!(
            append_v1(&mut tree, &schedule, height, [0; 32]),
            Err(HistoryError::InvalidSequence),
            "height {height}"
        );
    }
    append_v1(&mut tree, &schedule, 10, [0; 32])?;
    let root = tree.root().ok_or("missing root")?;
    for height in [5, 10, 12] {
        let result = if height < 10 {
            let early = header(height, [5; 32], [0; 32], 1_700_000_000, 0);
            tree.append(&schedule, &early, roots(&early, None, None, None), [])
                .map(|_| ())
        } else {
            append_v1(&mut tree, &schedule, height, root)
        };
        assert_eq!(
            result,
            Err(HistoryError::InvalidSequence),
            "height {height}"
        );
        assert_eq!(tree.root(), Some(root));
    }
    append_v1(&mut tree, &schedule, 11, root)?;
    Ok(())
}

#[test]
fn refuses_a_tree_that_disagrees_with_the_schedule() -> TestResult {
    let schedule = heartwood_at_10_nu5_at_20()?;
    let leaf = V1::to_bytes(&v1_node(10, 10, U256::from(17), 0));
    let pair = V1::to_bytes(&v1_node(8, 9, U256::from(34), 0));
    for (restored, peaks) in [
        // Another branch for the same blocks.
        (epoch(10, CANOPY, HistoryVersion::V1), vec![leaf.clone()]),
        // Another first block.
        (epoch(8, HEARTWOOD, HistoryVersion::V1), vec![pair, leaf]),
    ] {
        let mut tree = HistoryTree::restore(restored, BlockHeight::new(10), &peaks)?;
        let root = tree.root().ok_or("missing root")?;
        assert_eq!(
            append_v1(&mut tree, &schedule, 11, root),
            Err(HistoryError::InvalidSchedule)
        );
    }
    Ok(())
}

#[test]
fn refuses_invalid_headers_and_roots() -> TestResult {
    let schedule = heartwood_at_10_nu5_at_20()?;
    let mut tree = HistoryTree::default();
    let coinbase = [transaction(None, [false; 3])];
    let valid = header(10, [10; 32], [0; 32], 1_700_000_000, REGTEST_BITS);
    let mut other_block = roots(&valid, Some(SAPLING_ROOT), None, None);
    other_block.block_hash = BlockHash::from_bytes([11; 32]);
    let mut other_height = roots(&valid, Some(SAPLING_ROOT), None, None);
    other_height.height = BlockHeight::new(11);
    let cases = [
        (
            header(10, [10; 32], [0; 32], -1, REGTEST_BITS),
            None,
            HistoryError::InvalidHeader,
        ),
        (
            header(10, [10; 32], [0; 32], 1 << 32, REGTEST_BITS),
            None,
            HistoryError::InvalidHeader,
        ),
        (
            header(10, [10; 32], [0; 32], 1_700_000_000, 0x1d80_0000),
            None,
            HistoryError::InvalidTarget,
        ),
        (
            header(10, [10; 32], [0; 32], 1_700_000_000, 0x0300_0001),
            None,
            HistoryError::InvalidTarget,
        ),
        (
            valid.clone(),
            Some(roots(&valid, None, None, None)),
            HistoryError::InvalidRoots,
        ),
        (valid.clone(), Some(other_block), HistoryError::InvalidRoots),
        (
            valid.clone(),
            Some(other_height),
            HistoryError::InvalidRoots,
        ),
    ];
    for (header, block_roots, error) in cases {
        let block_roots =
            block_roots.unwrap_or_else(|| roots(&header, Some(SAPLING_ROOT), None, None));
        assert_eq!(
            tree.append(&schedule, &header, block_roots, &coinbase),
            Err(error)
        );
        assert_eq!(tree.root(), None);
    }
    let valid_roots = roots(&valid, Some(SAPLING_ROOT), None, None);
    tree.append(&schedule, &valid, valid_roots, &coinbase)?;
    Ok(())
}

#[test]
fn requires_the_roots_of_each_encoding() -> TestResult {
    for (upgrade, version) in [
        (("NU5", NU5), HistoryVersion::V2),
        (("NU6.3", NU6_3), HistoryVersion::V3),
    ] {
        let schedule = schedule(&[("Heartwood", HEARTWOOD, 10), (upgrade.0, upgrade.1, 10)])?;
        let coinbase = [transaction(Some([1; 32]), [false; 3])];
        let commitment =
            reference_block_commitments(&[0; 32], &reference_auth_data_root(&coinbase));
        let header = header(10, [10; 32], commitment, 1_700_000_000, REGTEST_BITS);
        let mut missing = vec![roots(&header, Some(SAPLING_ROOT), None, Some([3; 32]))];
        if version == HistoryVersion::V3 {
            missing.push(roots(&header, Some(SAPLING_ROOT), Some([2; 32]), None));
        }
        let mut tree = HistoryTree::default();
        for block_roots in missing {
            assert_eq!(
                tree.append(&schedule, &header, block_roots, &coinbase),
                Err(HistoryError::InvalidRoots)
            );
        }
        let complete = roots(&header, Some(SAPLING_ROOT), Some([2; 32]), Some([3; 32]));
        let appended = tree.append(&schedule, &header, complete, &coinbase)?;
        assert_eq!(appended.epoch.map(|epoch| epoch.version), Some(version));
    }
    Ok(())
}

#[test]
fn refuses_unusable_transaction_facts() -> TestResult {
    let schedule = heartwood_at_10_nu5_at_20()?;
    let header = header(10, [10; 32], [0; 32], 1_700_000_000, REGTEST_BITS);
    let block_roots = roots(&header, Some(SAPLING_ROOT), None, None);
    let mut v5_without_digest = transaction(Some([1; 32]), [false; 3]);
    v5_without_digest.auth_digest = None;
    let mut v4_with_digest = transaction(None, [false; 3]);
    v4_with_digest.auth_digest = Some(AuthDigest::from_bytes([1; 32]));
    let mut unmodeled_section = transaction(None, [true; 3]);
    unmodeled_section.unsupported_sections = vec![UnsupportedSection::FutureShieldedProtocol];
    let mut unmodeled_version = transaction(None, [false; 3]);
    unmodeled_version.version = TransactionVersion::Unsupported {
        effective_version: 9,
        version_group_id: None,
    };
    let mut tree = HistoryTree::default();
    for transactions in [
        Vec::new(),
        vec![v5_without_digest],
        vec![transaction(None, [false; 3]), v4_with_digest],
        vec![unmodeled_section],
        vec![unmodeled_version],
    ] {
        assert_eq!(
            tree.append(&schedule, &header, block_roots, &transactions),
            Err(HistoryError::InvalidTransactions)
        );
    }
    assert_eq!(tree.root(), None);
    Ok(())
}

#[test]
fn counts_transactions_with_nonempty_bundles() -> TestResult {
    let schedule = schedule(&[("Heartwood", HEARTWOOD, 10), ("NU6.3", NU6_3, 10)])?;
    let mut spend_only = transaction(Some([1; 32]), [false; 3]);
    spend_only.counts.sapling_spend_count = 2;
    let transactions: Vec<TransactionPublicFacts> = vec![
        transaction(None, [false; 3]),
        spend_only,
        transaction(Some([2; 32]), [true, true, false]),
        transaction(Some([3; 32]), [false, true, true]),
        transaction(Some([4; 32]), [false, false, true]),
    ];
    let commitment =
        reference_block_commitments(&[0; 32], &reference_auth_data_root(&transactions));
    let header = header(10, [10; 32], commitment, 1_700_000_000, REGTEST_BITS);
    let block_roots = roots(&header, Some(SAPLING_ROOT), Some([2; 32]), Some([3; 32]));
    let appended = HistoryTree::default().append(&schedule, &header, block_roots, &transactions)?;
    let leaf = V3::from_bytes(NU6_3, appended.nodes.first().ok_or("missing leaf")?)?;
    let counts = [leaf.v2.v1.sapling_tx, leaf.v2.orchard_tx, leaf.ironwood_tx];
    assert_eq!(counts, [2, 2, 2]);
    assert_eq!(
        appended.auth_data_root,
        Some(reference_auth_data_root(&transactions))
    );
    Ok(())
}

#[test]
fn refuses_peaks_that_do_not_form_the_tree() -> TestResult {
    let pair = V1::to_bytes(&v1_node(10, 11, U256::from(34), 1));
    let leaf = V1::to_bytes(&v1_node(12, 12, U256::from(17), 0));
    let through = BlockHeight::new(12);
    let mut trailing = leaf.clone();
    trailing.push(0);
    let truncated = leaf.get(..leaf.len() - 1).ok_or("short leaf")?.to_vec();
    // Height 12 written as a three-byte compact size.
    let mut noncanonical = leaf.get(..144).ok_or("short leaf")?.to_vec();
    noncanonical.extend([0xfd, 12, 0, 12, 0]);
    let descending = V1::to_bytes(&v1_node(12, 11, U256::from(17), 0));
    for peaks in [
        vec![],
        vec![pair.clone()],
        vec![pair.clone(), leaf.clone(), leaf.clone()],
        vec![leaf.clone(), pair.clone()],
        vec![pair.clone(), pair.clone()],
        vec![pair.clone(), trailing],
        vec![pair.clone(), truncated],
        vec![pair.clone(), noncanonical],
        vec![pair.clone(), descending],
        vec![pair.clone(), vec![0; MAX_NODE_DATA_SIZE + 1]],
    ] {
        assert_eq!(
            HistoryTree::restore(HEARTWOOD_EPOCH, through, &peaks).map(|_| ()),
            Err(HistoryError::InvalidNode)
        );
    }
    assert_eq!(
        HistoryTree::restore(HEARTWOOD_EPOCH, BlockHeight::new(9), &[]).map(|_| ()),
        Err(HistoryError::InvalidSequence)
    );
    assert_eq!(
        HistoryTree::restore(
            HEARTWOOD_EPOCH,
            BlockHeight::new(u32::MAX),
            std::slice::from_ref(&pair)
        )
        .map(|_| ()),
        Err(HistoryError::InvalidNode)
    );
    HistoryTree::restore(HEARTWOOD_EPOCH, through, &[pair, leaf])?;
    Ok(())
}

#[test]
fn refuses_restored_totals_that_overflow() {
    let through = BlockHeight::new(12);
    let pair = |work, sapling_tx| V1::to_bytes(&v1_node(10, 11, work, sapling_tx));
    let leaf = |work, sapling_tx| V1::to_bytes(&v1_node(12, 12, work, sapling_tx));
    for peaks in [
        [pair(U256::MAX - 5, 0), leaf(U256::from(6), 0)],
        [pair(U256::one(), u64::MAX), leaf(U256::one(), 1)],
    ] {
        assert_eq!(
            HistoryTree::restore(HEARTWOOD_EPOCH, through, &peaks).map(|_| ()),
            Err(HistoryError::InvalidNode)
        );
    }
    let v2_pair = |orchard_tx| NodeDataV2 {
        v1: v1_node(10, 11, U256::one(), 0),
        start_orchard_root: [5; 32],
        end_orchard_root: [6; 32],
        orchard_tx,
    };
    let v2_leaf = NodeDataV2 {
        v1: v1_node(12, 12, U256::one(), 0),
        ..v2_pair(1)
    };
    let v2_peaks = [V2::to_bytes(&v2_pair(u64::MAX)), V2::to_bytes(&v2_leaf)];
    let v2_epoch = epoch(10, NU5, HistoryVersion::V2);
    assert_eq!(
        HistoryTree::restore(v2_epoch, through, &v2_peaks).map(|_| ()),
        Err(HistoryError::InvalidNode)
    );
    let v3_node = |start, end, ironwood_tx| NodeDataV3 {
        v2: NodeDataV2 {
            v1: v1_node(start, end, U256::one(), 0),
            ..v2_pair(0)
        },
        start_ironwood_root: [7; 32],
        end_ironwood_root: [8; 32],
        ironwood_tx,
    };
    let v3_peaks = [
        V3::to_bytes(&v3_node(10, 11, u64::MAX)),
        V3::to_bytes(&v3_node(12, 12, 1)),
    ];
    let v3_epoch = epoch(10, NU6_3, HistoryVersion::V3);
    assert_eq!(
        HistoryTree::restore(v3_epoch, through, &v3_peaks).map(|_| ()),
        Err(HistoryError::InvalidNode)
    );
}

#[test]
fn refuses_an_append_whose_merge_would_overflow() -> TestResult {
    let schedule = heartwood_at_10_nu5_at_20()?;
    let heavy = V1::to_bytes(&v1_node(10, 10, U256::MAX - 1, 0));
    let mut tree = HistoryTree::restore(HEARTWOOD_EPOCH, BlockHeight::new(10), &[heavy])?;
    let root = tree.root().ok_or("missing root")?;
    for _ in 0..2 {
        assert_eq!(
            append_v1(&mut tree, &schedule, 11, root),
            Err(HistoryError::InvalidNode)
        );
        assert_eq!(tree.root(), Some(root));
    }
    Ok(())
}
