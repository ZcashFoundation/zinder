mod chains;
mod oracle;
mod refusals;

use std::error::Error;

use crate::{
    AuthDigest, BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact, BlockHeight,
    ConsensusBranchId, FinalNoteCommitmentRoot, LockTime, Network, NetworkUpgradeActivation,
    NetworkUpgradeActivations, PrivacyShape, TransactionComponentCounts, TransactionId,
    TransactionPublicFacts, TransactionVersion,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const OVERWINTER: u32 = 0x5ba8_1b19;
const SAPLING: u32 = 0x76b8_09bb;
const BLOSSOM: u32 = 0x2bb4_0e60;
const HEARTWOOD: u32 = 0xf5b9_230b;
const CANOPY: u32 = 0xe9ff_75a6;
const NU5: u32 = 0xc2d6_d0b4;
const NU6: u32 = 0xc8e7_1055;
const NU6_1: u32 = 0x4dec_4df0;
const NU6_2: u32 = 0x5437_f330;
const NU6_3: u32 = 0x37a5_165b;
const NU7: u32 = 0x7719_0ad9;

/// A Regtest schedule from `(name, branch id, activation height)` entries.
fn schedule(entries: &[(&str, u32, u32)]) -> TestResult<NetworkUpgradeActivations> {
    let activations = entries
        .iter()
        .map(|&(name, branch_id, height)| NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(branch_id),
            activation_height: BlockHeight::new(height),
            name: name.to_owned(),
        })
        .collect();
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        activations,
    )?)
}

/// Facts of a transaction with a nonempty bundle in each flagged pool.
fn transaction(auth_digest: Option<[u8; 32]>, pools: [bool; 3]) -> TransactionPublicFacts {
    let [sapling, orchard, ironwood] = pools;
    TransactionPublicFacts {
        transaction_id: TransactionId::from_bytes([0; 32]),
        auth_digest: auth_digest.map(AuthDigest::from_bytes),
        wtxid: None,
        version: if auth_digest.is_some() {
            TransactionVersion::V5
        } else {
            TransactionVersion::V4
        },
        consensus_branch_id: None,
        lock_time: LockTime::Unlocked,
        expiry_height: None,
        size_bytes: 0,
        counts: TransactionComponentCounts {
            sapling_output_count: u32::from(sapling),
            orchard_action_count: u32::from(orchard),
            ironwood_action_count: u32::from(ironwood),
            ..TransactionComponentCounts::EMPTY
        },
        orchard_value_balance_zat: None,
        orchard_anchor: None,
        ironwood_value_balance_zat: None,
        privacy_shape: PrivacyShape::Unclassified,
        is_coinbase: false,
        unsupported_sections: Vec::new(),
        explicit_fee_zat: None,
        zip233_amount_zat: None,
    }
}

fn header(
    height: u32,
    block_hash: [u8; 32],
    commitment: [u8; 32],
    block_time: i64,
    bits: u32,
) -> BlockHeaderArtifact {
    BlockHeaderArtifact::new(
        BlockHeight::new(height),
        BlockHash::from_bytes(block_hash),
        BlockHash::from_bytes([0; 32]),
        [0; 32],
        commitment,
        block_time,
        bits,
        [0; 32],
        4,
        0,
    )
}

/// Final roots of `header`'s block, with Sapling in RPC display order.
fn roots(
    header: &BlockHeaderArtifact,
    sapling: Option<[u8; 32]>,
    orchard: Option<[u8; 32]>,
    ironwood: Option<[u8; 32]>,
) -> BlockFinalNoteCommitmentRoots {
    BlockFinalNoteCommitmentRoots::new(
        header.height,
        header.block_hash,
        sapling.map(FinalNoteCommitmentRoot::from_bytes),
        orchard.map(FinalNoteCommitmentRoot::from_bytes),
        ironwood.map(FinalNoteCommitmentRoot::from_bytes),
    )
}

fn blake2b_256(personalization: &[u8; 16], parts: &[&[u8]]) -> [u8; 32] {
    let mut state = blake2b_simd::Params::new()
        .hash_length(32)
        .personal(personalization)
        .to_state();
    for part in parts {
        state.update(part);
    }
    let mut digest = [0; 32];
    digest.copy_from_slice(state.finalize().as_bytes());
    digest
}

/// ZIP 244 `hashAuthDataRoot`, computed recursively over a padded tree.
fn reference_auth_data_root(transactions: &[TransactionPublicFacts]) -> [u8; 32] {
    fn subtree(digests: &[[u8; 32]], width: usize) -> [u8; 32] {
        if width == 1 {
            return digests.first().copied().unwrap_or([0; 32]);
        }
        let half = width / 2;
        let left = subtree(digests, half);
        let right = subtree(digests.get(half..).unwrap_or_default(), half);
        blake2b_256(b"ZcashAuthDatHash", &[&left, &right])
    }
    let digests: Vec<[u8; 32]> = transactions
        .iter()
        .map(|transaction| {
            transaction
                .auth_digest
                .map_or([0xff; 32], AuthDigest::as_bytes)
        })
        .collect();
    subtree(&digests, digests.len().next_power_of_two())
}

#[test]
fn auth_data_roots_match_the_recursive_tree_at_padding_boundaries() -> TestResult {
    let transactions = (0_u32..=1024)
        .map(|index| {
            let digest = (!index.is_multiple_of(3))
                .then(|| blake2b_256(b"ZinderAuthVector", &[&index.to_le_bytes()]));
            transaction(digest, [false; 3])
        })
        .collect::<Vec<_>>();
    for count in [1, 2, 3, 4, 5, 15, 16, 17, 127, 128, 129, 1023, 1024, 1025] {
        let block = &transactions[..count];
        let actual = super::block::BlockTransactions::read(block)?.auth_data_root();
        assert_eq!(
            actual,
            reference_auth_data_root(block),
            "{count} transactions"
        );
    }
    Ok(())
}

/// ZIP 244 `hashBlockCommitments`.
fn reference_block_commitments(history_root: &[u8; 32], auth_data_root: &[u8; 32]) -> [u8; 32] {
    blake2b_256(
        b"ZcashBlockCommit",
        &[history_root, auth_data_root, &[0; 32]],
    )
}

/// Commits to an ordered list of encoded nodes, as the fixture generator does.
fn nodes_digest(nodes: &[Vec<u8>]) -> TestResult<[u8; 32]> {
    let mut parts = Vec::with_capacity(nodes.len() * 2);
    let lengths = nodes
        .iter()
        .map(|node| u32::try_from(node.len()).map(u32::to_le_bytes))
        .collect::<Result<Vec<_>, _>>()?;
    for (length, node) in lengths.iter().zip(nodes) {
        parts.push(length.as_slice());
        parts.push(node.as_slice());
    }
    Ok(blake2b_256(b"ZinderHistTest\0\0", &parts))
}

fn bytes32(text: &str) -> TestResult<[u8; 32]> {
    hex::decode(text)?
        .try_into()
        .map_err(|_| format!("expected 32 bytes: {text}").into())
}

/// `None` for a fixture's `-` placeholder.
fn optional_bytes32(text: &str) -> TestResult<Option<[u8; 32]>> {
    if text == "-" {
        Ok(None)
    } else {
        bytes32(text).map(Some)
    }
}

/// Reverses bytes between consensus order and Sapling's RPC display order.
fn reversed(mut bytes: [u8; 32]) -> [u8; 32] {
    bytes.reverse();
    bytes
}
