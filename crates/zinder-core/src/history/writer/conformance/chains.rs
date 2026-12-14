//! Independent fixtures for the writer.
//!
//! `zip221-vectors.txt` excerpts the ZIP 221 walks that `zcash-test-vectors`
//! generates and `zcash_history` 0.6.0 vendors: each line is one appended
//! leaf with the root after it. `regtest-chains.txt` holds Zebra 7.3.0
//! Regtest blocks, with roots, authorization roots, and appended nodes that
//! `zebra-chain` 19.0.0 and `zcash_history` 0.6.0 derived from those blocks.

use primitive_types::U256;

use super::super::work::block_work;
use super::super::{HistoryAppend, HistoryTree};
use super::{
    CANOPY, HEARTWOOD, NU5, NU6, NU6_1, NU6_2, NU6_3, NU7, TestResult, bytes32, header,
    nodes_digest, optional_bytes32, reference_auth_data_root, reference_block_commitments,
    reversed, roots, schedule, transaction,
};
use crate::history::{HistoryEpoch, HistoryVersion};
use crate::{BlockHeight, ConsensusBranchId, NetworkUpgradeActivations, TransactionPublicFacts};

const ZIP221_VECTORS: &str =
    include_str!("../../../../tests/fixtures/history-proof/zip221-vectors.txt");
const REGTEST_CHAINS: &str =
    include_str!("../../../../tests/fixtures/history-proof/regtest-chains.txt");

struct VectorLeaf {
    branch_id: u32,
    leaf_count: usize,
    height: u32,
    time: u32,
    bits: u32,
    block_hash: [u8; 32],
    work: [u8; 32],
    sapling_root: [u8; 32],
    orchard_root: Option<[u8; 32]>,
    ironwood_root: Option<[u8; 32]>,
    counts: [usize; 3],
    root: [u8; 32],
}

fn vector_walk(version: &str) -> TestResult<Vec<VectorLeaf>> {
    ZIP221_VECTORS
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>())
        .filter(|fields| fields.first() == Some(&version))
        .map(|fields| {
            let [
                _,
                branch_id,
                leaf_count,
                height,
                time,
                bits,
                block_hash,
                work,
                sapling_root,
                sapling_tx,
                orchard_root,
                orchard_tx,
                ironwood_root,
                ironwood_tx,
                root,
            ] = fields.as_slice()
            else {
                return Err(format!("malformed vector {fields:?}").into());
            };
            Ok(VectorLeaf {
                branch_id: branch_id.parse()?,
                leaf_count: leaf_count.parse()?,
                height: height.parse()?,
                time: time.parse()?,
                bits: bits.parse()?,
                block_hash: bytes32(block_hash)?,
                work: bytes32(work)?,
                sapling_root: bytes32(sapling_root)?,
                orchard_root: optional_bytes32(orchard_root)?,
                ironwood_root: optional_bytes32(ironwood_root)?,
                counts: [
                    sapling_tx.parse()?,
                    orchard_tx.parse()?,
                    ironwood_tx.parse()?,
                ],
                root: bytes32(root)?,
            })
        })
        .collect()
}

/// Transactions reproducing a leaf's pool counts, with distinct digests
/// from NU5 onward.
fn vector_transactions(leaf: &VectorLeaf, versioned: bool) -> Vec<TransactionPublicFacts> {
    let [sapling, orchard, ironwood] = leaf.counts;
    let count = sapling.max(orchard).max(ironwood).max(1);
    (0..count)
        .zip(0_u8..)
        .map(|(index, tag)| {
            let mut digest = [tag; 32];
            digest[..4].copy_from_slice(&leaf.height.to_le_bytes());
            transaction(
                versioned.then_some(digest),
                [index < sapling, index < orchard, index < ironwood],
            )
        })
        .collect()
}

#[test]
fn appends_zip221_vector_walks() -> TestResult {
    for (version, upgrade, branch_id) in [
        ("v1", None, HEARTWOOD),
        ("v2", Some(("NU5", NU5)), NU5),
        ("v3", Some(("NU6.3", NU6_3)), NU6_3),
    ] {
        let leaves = vector_walk(version)?;
        let start = leaves.first().ok_or("empty walk")?.height;
        // A co-activated upgrade governs the first Heartwood block.
        let mut entries = vec![("Heartwood", HEARTWOOD, start)];
        entries.extend(upgrade.map(|(name, id)| (name, id, start)));
        let schedule = schedule(&entries)?;
        let mut tree = HistoryTree::default();
        let mut history_root = [0; 32];
        for (index, leaf) in leaves.iter().enumerate() {
            assert_eq!((leaf.branch_id, leaf.leaf_count), (branch_id, index + 1));
            assert_eq!(
                block_work(leaf.bits),
                Ok(U256::from_little_endian(&leaf.work))
            );
            let transactions = vector_transactions(leaf, upgrade.is_some());
            let commitment = if upgrade.is_some() {
                let auth_data_root = reference_auth_data_root(&transactions);
                reference_block_commitments(&history_root, &auth_data_root)
            } else {
                history_root
            };
            let header = header(
                leaf.height,
                leaf.block_hash,
                commitment,
                leaf.time.into(),
                leaf.bits,
            );
            let roots = roots(
                &header,
                Some(reversed(leaf.sapling_root)),
                leaf.orchard_root,
                leaf.ironwood_root,
            );
            let appended = tree.append(&schedule, &header, roots, &transactions)?;
            assert_eq!(
                appended.epoch.map(|epoch| epoch.branch_id.value()),
                Some(branch_id)
            );
            assert_eq!(tree.root(), Some(leaf.root), "{version} leaf {}", index + 1);
            history_root = leaf.root;
        }
    }
    Ok(())
}

struct RegtestChain {
    name: String,
    schedule: NetworkUpgradeActivations,
    blocks: Vec<RegtestBlock>,
}

struct RegtestBlock {
    height: u32,
    block_hash: [u8; 32],
    commitment: [u8; 32],
    time: i64,
    bits: u32,
    sapling_root: Option<[u8; 32]>,
    orchard_root: Option<[u8; 32]>,
    ironwood_root: Option<[u8; 32]>,
    auth_digest: Option<[u8; 32]>,
    pools: [bool; 3],
    /// Root, node count, and node digest, from Heartwood onward.
    expected: Option<([u8; 32], usize, [u8; 32])>,
}

fn regtest_chains() -> TestResult<Vec<RegtestChain>> {
    let mut chains = Vec::new();
    let mut upgrades = Vec::new();
    for line in REGTEST_CHAINS.lines() {
        match line.split_whitespace().collect::<Vec<_>>().as_slice() {
            ["chain", name] => {
                finish_chain(&mut chains, &mut upgrades)?;
                chains.push(RegtestChain {
                    name: (*name).to_owned(),
                    schedule: schedule(&[])?,
                    blocks: Vec::new(),
                });
            }
            ["upgrade", name, branch_id, height] => {
                upgrades.push(((*name).to_owned(), branch_id.parse()?, height.parse()?));
            }
            ["block", fields @ ..] => {
                chains
                    .last_mut()
                    .ok_or("block before chain")?
                    .blocks
                    .push(regtest_block(fields)?);
            }
            other => return Err(format!("malformed fixture line {other:?}").into()),
        }
    }
    finish_chain(&mut chains, &mut upgrades)?;
    Ok(chains)
}

fn finish_chain(chains: &mut [RegtestChain], upgrades: &mut Vec<(String, u32, u32)>) -> TestResult {
    if let Some(chain) = chains.last_mut() {
        let entries: Vec<_> = upgrades
            .iter()
            .map(|(name, branch_id, height)| (name.as_str(), *branch_id, *height))
            .collect();
        chain.schedule = schedule(&entries)?;
    }
    upgrades.clear();
    Ok(())
}

fn regtest_block(fields: &[&str]) -> TestResult<RegtestBlock> {
    let [
        height,
        block_hash,
        _parent,
        commitment,
        time,
        bits,
        sapling,
        orchard,
        ironwood,
        auth,
        counts,
        root,
        node_count,
        digest,
    ] = fields
    else {
        return Err(format!("malformed block {fields:?}").into());
    };
    let expected = match (optional_bytes32(root)?, optional_bytes32(digest)?) {
        (Some(root), Some(digest)) => Some((root, node_count.parse()?, digest)),
        _ => None,
    };
    let mut pools = [false; 3];
    if *counts != "-" {
        for (pool, count) in pools.iter_mut().zip(counts.split(',')) {
            *pool = count.parse::<u8>()? != 0;
        }
    }
    Ok(RegtestBlock {
        height: height.parse()?,
        block_hash: bytes32(block_hash)?,
        commitment: bytes32(commitment)?,
        time: time.parse()?,
        bits: bits.parse()?,
        sapling_root: optional_bytes32(sapling)?,
        orchard_root: optional_bytes32(orchard)?,
        ironwood_root: optional_bytes32(ironwood)?,
        auth_digest: optional_bytes32(auth)?,
        pools,
        expected,
    })
}

#[test]
fn reproduces_zebra_regtest_history() -> TestResult {
    let chains = regtest_chains()?;
    let names: Vec<_> = chains.iter().map(|chain| chain.name.as_str()).collect();
    assert_eq!(names, ["spaced", "coactive"]);
    for chain in &chains {
        let epochs = replay_regtest_chain(chain)?;
        let expected: &[(u32, u32, HistoryVersion)] = if chain.name == "spaced" {
            &[
                (1, CANOPY, HistoryVersion::V1),
                (7, NU5, HistoryVersion::V2),
                (10, NU6, HistoryVersion::V2),
                (13, NU6_1, HistoryVersion::V2),
                (16, NU6_2, HistoryVersion::V2),
                (19, NU6_3, HistoryVersion::V3),
                (25, NU7, HistoryVersion::V3),
            ]
        } else {
            &[(1, NU6_3, HistoryVersion::V3)]
        };
        let expected: Vec<_> = expected
            .iter()
            .map(|&(start, branch_id, version)| HistoryEpoch {
                start: BlockHeight::new(start),
                branch_id: ConsensusBranchId::new(branch_id),
                version,
            })
            .collect();
        assert_eq!(epochs, expected, "{}", chain.name);
    }
    Ok(())
}

/// Appends a chain to one continuous tree and, block by block, to a tree
/// restored from its peaks, returning each epoch as it opens.
fn replay_regtest_chain(chain: &RegtestChain) -> TestResult<Vec<HistoryEpoch>> {
    let mut continuous = HistoryTree::default();
    let mut epochs = Vec::new();
    for block in &chain.blocks {
        let mut restored = match continuous.encoded_peaks() {
            Some((epoch, through, peaks)) => HistoryTree::restore(epoch, through, &peaks)?,
            None => HistoryTree::default(),
        };
        let header = header(
            block.height,
            block.block_hash,
            block.commitment,
            block.time,
            block.bits,
        );
        let roots = roots(
            &header,
            block.sapling_root,
            block.orchard_root,
            block.ironwood_root,
        );
        let transactions = [transaction(block.auth_digest, block.pools)];
        let appended = continuous.append(&chain.schedule, &header, roots, &transactions)?;
        assert_eq!(
            restored.append(&chain.schedule, &header, roots, &transactions)?,
            appended
        );
        assert_eq!(restored.root(), continuous.root());
        let Some((root, node_count, digest)) = block.expected else {
            let empty = HistoryAppend {
                epoch: None,
                auth_data_root: None,
                nodes: Vec::new(),
            };
            assert_eq!(appended, empty, "{} block {}", chain.name, block.height);
            continue;
        };
        let epoch = appended.epoch.ok_or("missing epoch")?;
        if epochs.is_empty() {
            // Zebra reserves the Heartwood activation commitment as zero
            // before NU5, and commits to an empty history from NU5.
            assert_eq!(
                block.commitment == [0; 32],
                epoch.version == HistoryVersion::V1
            );
        }
        if epochs.last() != Some(&epoch) {
            epochs.push(epoch);
        }
        let auth_data_root =
            (epoch.version != HistoryVersion::V1).then(|| block.auth_digest.unwrap_or([0xff; 32]));
        assert_eq!(appended.auth_data_root, auth_data_root);
        assert_eq!(appended.nodes.len(), node_count);
        assert_eq!(
            nodes_digest(&appended.nodes)?,
            digest,
            "{} block {}",
            chain.name,
            block.height
        );
        assert_eq!(continuous.root(), Some(root));
    }
    Ok(epochs)
}
