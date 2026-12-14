//! A Regtest chain whose headers carry solved Equihash (48, 5) solutions and
//! chain history commitments in every history tree version, with a
//! replacement branch.
//!
//! The main branch holds 31 blocks from genesis. Heartwood activates at
//! height 1, Canopy at 4, NU5 at 7, NU6 at 10, NU6.1 at 13, NU6.2 at 16,
//! NU6.3 at 19, and NU7 at 25, so every history epoch holds at least three
//! blocks: two V1 epochs, four V2 epochs, and two V3 epochs. Sapling coinbase
//! outputs at heights 4 to 6, an Orchard coinbase output at height 7, and
//! Ironwood coinbase outputs at heights 19, 23, and 26 move the note
//! commitment roots each version records.
//!
//! The replacement branch forks after [`HistoryChain::fork_height`] (22),
//! pays its coinbases elsewhere, puts its Ironwood output at the NU7
//! activation block instead, and ends one block above the main tip.
//!
//! The fixture file records how the blocks were mined and how their headers
//! were rebuilt for this activation schedule.

use eyre::{OptionExt as _, Result, ensure};
use serde_json::Value;
use zinder_core::{
    BlockHeight, ConsensusBranchId, Network, NetworkUpgradeActivation, NetworkUpgradeActivations,
};

const HISTORY_CHAIN_FIXTURE: &str = include_str!("../fixtures/history-chain.json");

/// The fixture's two branches and the activation schedule they follow.
#[derive(Clone, Debug)]
pub struct HistoryChain {
    /// Network upgrade activations, in consensus order for equal heights.
    pub activations: NetworkUpgradeActivations,
    /// Raw main-branch blocks from genesis; each index is the block's height.
    pub blocks: Vec<Vec<u8>>,
    /// Raw replacement-branch blocks, starting at `fork_height + 1`.
    pub replacement: Vec<Vec<u8>>,
    /// Height of the last block both branches share.
    pub fork_height: BlockHeight,
}

/// Loads the history chain fixture.
///
/// # Errors
///
/// Returns an error if the bundled fixture is malformed.
pub fn history_chain() -> Result<HistoryChain> {
    let fixture: Value = serde_json::from_str(HISTORY_CHAIN_FIXTURE)?;
    ensure!(
        fixture["network"] == "zcash-regtest",
        "history chain fixture is not a Regtest chain"
    );
    let activations = fixture["activations"]
        .as_array()
        .ok_or_eyre("history chain fixture has no activations")?
        .iter()
        .map(parse_activation)
        .collect::<Result<Vec<_>>>()?;
    let fork_height = fixture["fork_height"]
        .as_u64()
        .ok_or_eyre("history chain fixture has no fork height")?;
    let chain = HistoryChain {
        activations: NetworkUpgradeActivations::new(Network::ZcashRegtest, activations)?,
        blocks: parse_blocks(&fixture["blocks"])?,
        replacement: parse_blocks(&fixture["replacement"])?,
        fork_height: BlockHeight::new(u32::try_from(fork_height)?),
    };
    ensure!(
        usize::try_from(fork_height)? < chain.blocks.len() && !chain.replacement.is_empty(),
        "history chain fixture fork is outside its main branch"
    );
    Ok(chain)
}

fn parse_activation(entry: &Value) -> Result<NetworkUpgradeActivation> {
    let name = entry["name"]
        .as_str()
        .ok_or_eyre("activation has no name")?;
    let branch_id = entry["branch_id"]
        .as_str()
        .ok_or_eyre("activation has no branch id")?;
    let height = entry["height"]
        .as_u64()
        .ok_or_eyre("activation has no height")?;
    Ok(NetworkUpgradeActivation {
        branch_id: ConsensusBranchId::new(u32::from_str_radix(branch_id, 16)?),
        activation_height: BlockHeight::new(u32::try_from(height)?),
        name: name.to_owned(),
    })
}

fn parse_blocks(blocks: &Value) -> Result<Vec<Vec<u8>>> {
    blocks
        .as_array()
        .ok_or_eyre("history chain fixture branch is not a list")?
        .iter()
        .map(|block| {
            let block = block.as_str().ok_or_eyre("block is not hex text")?;
            Ok(hex::decode(block)?)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use eyre::{OptionExt as _, Result, ensure, eyre};
    use zcash_primitives::block::equihash;
    use zebra_chain::{
        block::{Block, ChainHistoryBlockTxAuthCommitmentHash, Height},
        history_tree::HistoryTree,
        orchard,
        parameters::{
            Network as ZebraNetwork, NetworkUpgrade,
            testnet::{ConfiguredActivationHeights, Parameters},
        },
        primitives::zcash_history::BlockCommitmentTreeRoots,
        sapling,
        serialization::ZcashDeserializeInto as _,
        work::difficulty::ParameterDifficulty as _,
    };
    use zinder_core::{BlockHash, BlockHeight};
    use zinder_source::decode::{DecodedTransaction, decode_block};

    use super::{HistoryChain, history_chain};

    /// Header bytes before the nonce, which Equihash takes as its input.
    const EQUIHASH_INPUT_BYTES: usize = 108;
    /// Header bytes through the nonce.
    const NONCE_END: usize = 140;
    /// A Regtest header: the nonce, a one-byte length, and 36 solution bytes.
    const REGTEST_HEADER_BYTES: usize = 177;

    /// One branch's raw blocks paired with their heights.
    type Branch<'a> = Vec<(u32, &'a [u8])>;

    /// The main and replacement branches.
    fn branches(chain: &HistoryChain) -> Result<[Branch<'_>; 2]> {
        let first_replaced = chain.fork_height.value() + 1;
        let main = chain
            .blocks
            .iter()
            .enumerate()
            .map(|(height, raw)| Ok((u32::try_from(height)?, raw.as_slice())))
            .collect::<Result<Vec<_>>>()?;
        let replacement = chain
            .replacement
            .iter()
            .enumerate()
            .map(|(offset, raw)| Ok((first_replaced + u32::try_from(offset)?, raw.as_slice())))
            .collect::<Result<Vec<_>>>()?;
        Ok([main, replacement])
    }

    fn zebra_network(chain: &HistoryChain) -> Result<ZebraNetwork> {
        let height = |name: &str| {
            chain
                .activations
                .activation_height_by_name(name)
                .map(BlockHeight::value)
        };
        let heights = ConfiguredActivationHeights {
            overwinter: height("Overwinter"),
            sapling: height("Sapling"),
            blossom: height("Blossom"),
            heartwood: height("Heartwood"),
            canopy: height("Canopy"),
            nu5: height("NU5"),
            nu6: height("NU6"),
            nu6_1: height("NU6.1"),
            nu6_2: height("NU6.2"),
            nu6_3: height("NU6.3"),
            nu7: height("NU7"),
            ..ConfiguredActivationHeights::default()
        };
        Ok(ZebraNetwork::new_configured_testnet(
            Parameters::new_regtest(heights.into())?,
        ))
    }

    /// Checks one block through the production decoder and returns its hash.
    fn decode_linked(raw: &[u8], height: u32, parent: Option<BlockHash>) -> Result<BlockHash> {
        let decoded = decode_block(raw)?;
        ensure!(
            decoded.serialize_to_vec()? == raw,
            "block {height} does not re-encode to its fixture bytes"
        );
        ensure!(
            decoded.coinbase_height() == Some(BlockHeight::new(height)),
            "block {height} commits to another coinbase height"
        );
        if let Some(parent) = parent {
            ensure!(
                decoded.header().previous_block_hash() == parent,
                "block {height} does not link to its parent"
            );
        }
        Ok(decoded.header().block_hash())
    }

    #[test]
    fn blocks_decode_byte_for_byte_and_link_on_each_branch() -> Result<()> {
        let chain = history_chain()?;
        let [main, replacement] = branches(&chain)?;
        let mut main_hashes = Vec::new();
        for (height, raw) in &main {
            main_hashes.push(decode_linked(raw, *height, main_hashes.last().copied())?);
        }
        let mut parent = main_hashes
            .get(usize::try_from(chain.fork_height.value())?)
            .copied();
        for (height, raw) in &replacement {
            let hash = decode_linked(raw, *height, parent)?;
            let replaced = decode_block(raw)?;
            if let Some(main_raw) = main.iter().find(|(main_height, _)| main_height == height) {
                let original = decode_block(main_raw.1)?;
                ensure!(
                    hash != original.header().block_hash()
                        && replaced
                            .transactions()
                            .first()
                            .map(DecodedTransaction::transaction_id)
                            != original
                                .transactions()
                                .first()
                                .map(DecodedTransaction::transaction_id),
                    "replacement block {height} repeats the main branch"
                );
            }
            parent = Some(hash);
        }
        ensure!(
            replacement.last().map(|(height, _)| height) > main.last().map(|(height, _)| height),
            "replacement branch does not outgrow the main branch"
        );
        Ok(())
    }

    #[test]
    fn headers_carry_solved_equihash_under_the_regtest_limit() -> Result<()> {
        let chain = history_chain()?;
        let limit = zebra_network(&chain)?.target_difficulty_limit();
        for (height, raw) in branches(&chain)?.iter().flatten() {
            let header = raw
                .get(..REGTEST_HEADER_BYTES)
                .ok_or_eyre("block is shorter than a header")?;
            ensure!(
                header.get(NONCE_END) == Some(&36),
                "block {height} lacks a 36-byte solution"
            );
            let solves = |header: &[u8]| {
                equihash::is_valid_solution(
                    48,
                    5,
                    &header[..EQUIHASH_INPUT_BYTES],
                    &header[EQUIHASH_INPUT_BYTES..NONCE_END],
                    &header[NONCE_END + 1..],
                )
            };
            solves(header).map_err(|error| eyre!("block {height}: {error}"))?;
            let mut changed = header.to_vec();
            let last = changed.last_mut().ok_or_eyre("empty header")?;
            *last ^= 1;
            ensure!(
                solves(&changed).is_err(),
                "block {height} accepts a changed solution"
            );
            let block: Block = raw.zcash_deserialize_into()?;
            ensure!(
                block.header.difficulty_threshold == limit.to_compact() && block.hash() <= limit,
                "block {height} does not meet the Regtest limit"
            );
        }
        Ok(())
    }

    /// Note commitment trees and the chain history tree after a block.
    #[derive(Clone, Default)]
    struct Trees {
        sapling: sapling::tree::NoteCommitmentTree,
        orchard: orchard::tree::NoteCommitmentTree,
        ironwood: orchard::tree::NoteCommitmentTree,
        history: HistoryTree,
    }

    impl Trees {
        /// Checks a block's commitment against the history before it, then
        /// appends the block.
        fn append(&mut self, network: &ZebraNetwork, raw: &[u8]) -> Result<()> {
            let block: Arc<Block> = Arc::new(raw.zcash_deserialize_into()?);
            let height = block.coinbase_height().ok_or_eyre("block has no height")?;
            block.commitment(network)?;
            let committed = *block.header.commitment_bytes;
            let nu5 = NetworkUpgrade::Nu5
                .activation_height(network)
                .ok_or_eyre("NU5 does not activate")?;
            if NetworkUpgrade::Heartwood.activation_height(network) == Some(height) {
                ensure!(committed == [0; 32], "Heartwood block {height:?} commits");
            } else if let Some(root) = self.history.hash() {
                let expected: [u8; 32] = if height < nu5 {
                    root.into()
                } else {
                    ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
                        &root,
                        &block.auth_data_root(),
                    )
                    .into()
                };
                ensure!(
                    committed == expected,
                    "block {height:?} commits to another history"
                );
            }
            for commitment in block.sapling_note_commitments() {
                self.sapling.append(commitment)?;
            }
            for commitment in block.orchard_note_commitments() {
                self.orchard.append(commitment)?;
            }
            for commitment in block.ironwood_note_commitments() {
                self.ironwood.append(commitment)?;
            }
            let (sapling, orchard, ironwood) = (
                self.sapling.root(),
                self.orchard.root(),
                self.ironwood.root(),
            );
            let roots = BlockCommitmentTreeRoots {
                sapling: &sapling,
                orchard: &orchard,
                ironwood: &ironwood,
            };
            self.history.push(network, block, roots)?;
            Ok(())
        }
    }

    #[test]
    fn header_commitments_match_zebra_history_tree() -> Result<()> {
        let chain = history_chain()?;
        let network = zebra_network(&chain)?;
        let [main, replacement] = branches(&chain)?;
        for (height, _) in main.iter().chain(&replacement).filter(|(h, _)| *h > 0) {
            let zebra = NetworkUpgrade::current(&network, Height(*height))
                .branch_id()
                .map(u32::from);
            let fixture = chain
                .activations
                .consensus_branch_id_at(BlockHeight::new(*height))
                .value();
            ensure!(zebra == Some(fixture), "height {height} has another branch");
        }
        let mut trees = Trees::default();
        let mut at_fork = None;
        for (height, raw) in &main {
            trees.append(&network, raw)?;
            if *height == chain.fork_height.value() {
                at_fork = Some(trees.clone());
            }
        }
        let mut trees = at_fork.ok_or_eyre("main branch does not reach the fork")?;
        for (_, raw) in &replacement {
            trees.append(&network, raw)?;
        }
        Ok(())
    }

    #[test]
    fn every_history_epoch_holds_several_blocks_and_shielded_activity() -> Result<()> {
        let chain = history_chain()?;
        let network = zebra_network(&chain)?;
        let [main, replacement] = branches(&chain)?;
        let pools = |branch: &[(u32, &[u8])]| -> Result<Vec<(u32, NetworkUpgrade, [u64; 3])>> {
            branch
                .iter()
                .map(|(height, raw)| {
                    let block: Block = raw.zcash_deserialize_into()?;
                    let counts = [
                        block.sapling_transactions_count(),
                        block.orchard_transactions_count(),
                        block.ironwood_transactions_count(),
                    ];
                    Ok((
                        *height,
                        NetworkUpgrade::current(&network, Height(*height)),
                        counts,
                    ))
                })
                .collect()
        };
        let main = pools(&main)?;
        let replacement = pools(&replacement)?;
        let history_upgrades = [
            NetworkUpgrade::Heartwood,
            NetworkUpgrade::Canopy,
            NetworkUpgrade::Nu5,
            NetworkUpgrade::Nu6,
            NetworkUpgrade::Nu6_1,
            NetworkUpgrade::Nu6_2,
            NetworkUpgrade::Nu6_3,
            NetworkUpgrade::Nu7,
        ];
        for upgrade in history_upgrades {
            let blocks = main
                .iter()
                .filter(|(_, active, _)| *active == upgrade)
                .count();
            ensure!(blocks >= 3, "{upgrade:?} holds {blocks} blocks");
        }
        let shielded = |branch: &[(u32, NetworkUpgrade, [u64; 3])], upgrade, pool: usize| {
            branch
                .iter()
                .any(|(_, active, counts)| *active == upgrade && counts[pool] > 0)
        };
        ensure!(
            shielded(&main, NetworkUpgrade::Canopy, 0)
                && shielded(&main, NetworkUpgrade::Nu5, 1)
                && shielded(&main, NetworkUpgrade::Nu6_3, 2)
                && shielded(&main, NetworkUpgrade::Nu7, 2),
            "main branch lacks a shielded coinbase in some history version"
        );
        let nu7 = NetworkUpgrade::Nu7
            .activation_height(&network)
            .ok_or_eyre("NU7 does not activate")?;
        ensure!(
            replacement.first().map(|(height, ..)| *height) < Some(nu7.0)
                && shielded(&replacement, NetworkUpgrade::Nu7, 2),
            "replacement does not cross NU7 with a shielded coinbase"
        );
        Ok(())
    }
}
