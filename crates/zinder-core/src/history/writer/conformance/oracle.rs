//! Differential checks against the upstream `zcash_history::Tree`.

use primitive_types::U256;
use zcash_history::{Entry, NodeData, NodeDataV2, NodeDataV3, Tree, V1, V2, V3, Version};

use super::super::{HistoryAppend, HistoryTree};
use super::{
    BLOSSOM, CANOPY, HEARTWOOD, NU5, NU6, NU6_1, NU6_2, NU6_3, NU7, OVERWINTER, SAPLING,
    TestResult, blake2b_256, header, reference_auth_data_root, reference_block_commitments,
    reversed, roots, schedule, transaction,
};
use crate::history::{HistoryEpoch, HistoryError, HistoryVersion};
use crate::{
    AuthDigest, BlockHeaderArtifact, BlockHeight, ConsensusBranchId, NetworkUpgradeActivations,
    TransactionPublicFacts, TransactionVersion,
};

/// Upgrades spanning every node encoding. NU6 and NU6.1 activate together,
/// and NU6.2 lasts one block.
const WALK: [(&str, u32, u32); 11] = [
    ("Overwinter", OVERWINTER, 1),
    ("Sapling", SAPLING, 1),
    ("Blossom", BLOSSOM, 1),
    ("Heartwood", HEARTWOOD, 10),
    ("Canopy", CANOPY, 15),
    ("NU5", NU5, 40),
    ("NU6", NU6, 70),
    ("NU6.1", NU6_1, 70),
    ("NU6.2", NU6_2, 120),
    ("NU6.3", NU6_3, 121),
    ("NU7", NU7, 300),
];

const WALK_TIP: u32 = 340;

/// Compact targets and their work, from arbitrary-precision arithmetic.
const TARGETS: [(u32, u128); 4] = [
    (0x200f_0f0f, 17),
    (0x1f07_ffff, 8_192),
    (0x1d00_ffff, 4_295_032_833),
    (0x1c01_7bb2, 741_318_018_537),
];

struct SyntheticBlock {
    height: u32,
    block_hash: [u8; 32],
    time: u32,
    target: (u32, u128),
    sapling_root: [u8; 32],
    orchard_root: [u8; 32],
    ironwood_root: [u8; 32],
    transactions: Vec<TransactionPublicFacts>,
}

impl SyntheticBlock {
    fn new(height: u32, version: HistoryVersion) -> Self {
        let seed = |tag: u8| blake2b_256(b"ZinderHistSeed\0\0", &[&height.to_le_bytes(), &[tag]]);
        let shape = seed(0);
        let later = version != HistoryVersion::V1;
        let transactions = shape[1..=usize::from(shape[0] % 5)]
            .iter()
            .chain(&[shape[31]])
            .zip(16_u8..)
            .map(|(&byte, tag)| {
                let digest = (later && byte & 1 == 1).then(|| seed(tag));
                let pools = [
                    byte & 2 != 0,
                    later && byte & 4 != 0,
                    version == HistoryVersion::V3 && byte & 8 != 0,
                ];
                transaction(digest, pools)
            })
            .collect();
        Self {
            height,
            block_hash: seed(1),
            time: 1_600_000_000 + height * 75,
            target: TARGETS[usize::from(shape[2] % 4)],
            sapling_root: seed(2),
            orchard_root: seed(3),
            ironwood_root: seed(4),
            transactions,
        }
    }

    fn header(&self, commitment: [u8; 32]) -> BlockHeaderArtifact {
        header(
            self.height,
            self.block_hash,
            commitment,
            self.time.into(),
            self.target.0,
        )
    }

    fn append(
        &self,
        tree: &mut HistoryTree,
        schedule: &NetworkUpgradeActivations,
        commitment: [u8; 32],
    ) -> Result<HistoryAppend, HistoryError> {
        let header = self.header(commitment);
        let roots = roots(
            &header,
            Some(self.sapling_root),
            Some(self.orchard_root),
            Some(self.ironwood_root),
        );
        tree.append(schedule, &header, roots, &self.transactions)
    }

    fn pool_counts(&self) -> [u64; 3] {
        let mut counts = [0; 3];
        for transaction in &self.transactions {
            let components = transaction.counts;
            for (count, used) in counts.iter_mut().zip([
                components.sapling_output_count != 0,
                components.orchard_action_count != 0,
                components.ironwood_action_count != 0,
            ]) {
                *count += u64::from(used);
            }
        }
        counts
    }

    /// The leaf as Zebra builds it, written out field by field.
    fn reference_leaf(&self, branch_id: u32) -> NodeDataV3 {
        let [sapling_tx, orchard_tx, ironwood_tx] = self.pool_counts();
        NodeDataV3 {
            v2: NodeDataV2 {
                v1: NodeData {
                    consensus_branch_id: branch_id,
                    subtree_commitment: self.block_hash,
                    start_time: self.time,
                    end_time: self.time,
                    start_target: self.target.0,
                    end_target: self.target.0,
                    start_sapling_root: reversed(self.sapling_root),
                    end_sapling_root: reversed(self.sapling_root),
                    subtree_total_work: U256::from(self.target.1),
                    start_height: u64::from(self.height),
                    end_height: u64::from(self.height),
                    sapling_tx,
                },
                start_orchard_root: self.orchard_root,
                end_orchard_root: self.orchard_root,
                orchard_tx,
            },
            start_ironwood_root: self.ironwood_root,
            end_ironwood_root: self.ironwood_root,
            ironwood_tx,
        }
    }
}

/// The upstream tree of one epoch.
enum Oracle {
    V1(Option<Tree<V1>>),
    V2(Option<Tree<V2>>),
    V3(Option<Tree<V3>>),
}

impl Oracle {
    const fn new(version: HistoryVersion) -> Self {
        match version {
            HistoryVersion::V1 => Self::V1(None),
            HistoryVersion::V2 => Self::V2(None),
            HistoryVersion::V3 => Self::V3(None),
        }
    }

    /// Appends a leaf, returning the stored nodes and the new root.
    fn append(&mut self, leaf: NodeDataV3) -> TestResult<(Vec<Vec<u8>>, [u8; 32])> {
        match self {
            Self::V1(tree) => append_upstream(tree, leaf.v2.v1),
            Self::V2(tree) => append_upstream(tree, leaf.v2),
            Self::V3(tree) => append_upstream(tree, leaf),
        }
    }
}

fn append_upstream<V: Version>(
    tree: &mut Option<Tree<V>>,
    leaf: V::NodeData,
) -> TestResult<(Vec<Vec<u8>>, [u8; 32])> {
    let nodes = if let Some(tree) = tree {
        let links = tree.append_leaf(leaf).map_err(|error| error.to_string())?;
        links
            .into_iter()
            .map(|link| {
                tree.resolve_link(link)
                    .map(|node| V::to_bytes(node.data()))
                    .map_err(|error| error.to_string())
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        let encoded = V::to_bytes(&leaf);
        *tree = Some(Tree::new(1, vec![(0, Entry::new_leaf(leaf))], Vec::new()));
        vec![encoded]
    };
    let tree = tree.as_ref().ok_or("missing upstream tree")?;
    let root = tree.root_node().map_err(|error| error.to_string())?;
    Ok((nodes, V::hash(root.data())))
}

fn commitment(
    version: HistoryVersion,
    history_root: [u8; 32],
    transactions: &[TransactionPublicFacts],
) -> [u8; 32] {
    match version {
        HistoryVersion::V1 => history_root,
        HistoryVersion::V2 | HistoryVersion::V3 => {
            reference_block_commitments(&history_root, &reference_auth_data_root(transactions))
        }
    }
}

#[test]
fn matches_upstream_tree_across_upgrades_and_restores() -> TestResult {
    let schedule = schedule(&WALK)?;
    let mut tree = HistoryTree::default();
    let mut upstream: Option<(HistoryEpoch, Oracle, [u8; 32])> = None;
    let mut epochs = Vec::new();
    for height in 0..=WALK_TIP {
        let Some(epoch) = HistoryEpoch::at(&schedule, BlockHeight::new(height))? else {
            let block = SyntheticBlock::new(height, HistoryVersion::V1);
            let appended = block.append(&mut tree, &schedule, [0; 32])?;
            assert_eq!(
                (appended.epoch, appended.nodes.len(), tree.root()),
                (None, 0, None)
            );
            continue;
        };
        let block = SyntheticBlock::new(height, epoch.version);
        let history_root = upstream.as_ref().map(|(_, _, root)| *root);
        let commitment = commitment(
            epoch.version,
            history_root.unwrap_or([0; 32]),
            &block.transactions,
        );
        refuse_tampered_blocks(&mut tree, &schedule, &block, epoch, history_root);
        let appended = block.append(&mut tree, &schedule, commitment)?;

        if upstream.as_ref().map(|(open, _, _)| *open) != Some(epoch) {
            epochs.push(epoch);
            upstream = Some((epoch, Oracle::new(epoch.version), [0; 32]));
        }
        let (_, oracle, root) = upstream.as_mut().ok_or("missing upstream tree")?;
        let (nodes, upstream_root) =
            oracle.append(block.reference_leaf(epoch.branch_id.value()))?;
        *root = upstream_root;
        let auth_data_root = (epoch.version != HistoryVersion::V1)
            .then(|| reference_auth_data_root(&block.transactions));
        let expected = HistoryAppend {
            epoch: Some(epoch),
            auth_data_root,
            nodes,
        };
        assert_eq!(appended, expected, "block {height}");
        assert_eq!(tree.root(), Some(upstream_root), "block {height}");

        if height % 7 == 0 {
            let (epoch, through, peaks) = tree.encoded_peaks().ok_or("missing peaks")?;
            let restored = HistoryTree::restore(epoch, through, &peaks)?;
            assert_eq!(restored.root(), tree.root());
            tree = restored;
        }
    }
    let opened: Vec<_> = epochs
        .iter()
        .map(|epoch| (epoch.start.value(), epoch.branch_id, epoch.version))
        .collect();
    let expected = [
        (10, HEARTWOOD, HistoryVersion::V1),
        (15, CANOPY, HistoryVersion::V1),
        (40, NU5, HistoryVersion::V2),
        (70, NU6_1, HistoryVersion::V2),
        (120, NU6_2, HistoryVersion::V2),
        (121, NU6_3, HistoryVersion::V3),
        (300, NU7, HistoryVersion::V3),
    ]
    .map(|(start, branch_id, version)| (start, ConsensusBranchId::new(branch_id), version));
    assert_eq!(opened, expected);
    Ok(())
}

/// Offers headers that commit to the wrong history or authorizing data and
/// checks that each is refused without changing the tree.
fn refuse_tampered_blocks(
    tree: &mut HistoryTree,
    schedule: &NetworkUpgradeActivations,
    block: &SyntheticBlock,
    epoch: HistoryEpoch,
    history_root: Option<[u8; 32]>,
) {
    let before = tree.root();
    let valid = commitment(
        epoch.version,
        history_root.unwrap_or([0; 32]),
        &block.transactions,
    );
    let mut flipped = valid;
    flipped[31] ^= 1;
    let mut wrong_commitments = vec![flipped];
    if history_root.is_some() {
        // A header cannot skip the history it extends, even at an upgrade.
        wrong_commitments.push(commitment(epoch.version, [0; 32], &block.transactions));
    }
    for wrong in wrong_commitments {
        assert_eq!(
            block.append(tree, schedule, wrong),
            Err(HistoryError::CommitmentMismatch),
            "block {}",
            block.height
        );
        assert_eq!(tree.root(), before);
    }
    if epoch.version != HistoryVersion::V1 {
        // The authorizing data commitment covers every transaction.
        let mut altered = SyntheticBlock::new(block.height, epoch.version);
        if let Some(last) = altered.transactions.last_mut() {
            let digest = last.auth_digest.map_or([7; 32], |digest| {
                let mut bytes = digest.as_bytes();
                bytes[0] ^= 1;
                bytes
            });
            last.version = TransactionVersion::V5;
            last.auth_digest = Some(AuthDigest::from_bytes(digest));
        }
        assert_eq!(
            altered.append(tree, schedule, valid),
            Err(HistoryError::CommitmentMismatch)
        );
        assert_eq!(tree.root(), before);
    }
}
