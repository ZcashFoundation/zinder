use super::*;
use crate::{BlockHash, RetryPolicy};
use prost::Message as _;
use zinder_core::history::HistoryError;
use zinder_proto::{v1::chain::HistoryProofResponse, wire::decode_history_proof};
use zinder_store::light_client_proofs::HistoryProofPlan;

fn block(height: u32) -> BlockId {
    BlockId::new(BlockHeight::new(height), BlockHash::from_bytes([1; 32]))
}

#[test]
fn the_public_schedules_admit_a_full_batch_from_heartwood_through_the_latest_upgrade()
-> eyre::Result<()> {
    for (network, heartwood, nu5, tip, epochs) in [
        (Network::ZcashMainnet, 903_000, 1_687_104, 3_685_000, 8),
        (Network::ZcashMainnet, 903_000, 1_687_104, 3_685_001, 9),
        (Network::ZcashMainnet, 903_000, 1_687_104, 4_067_691, 9),
        (Network::ZcashTestnet, 903_800, 1_842_420, 4_727_000, 9),
        (Network::ZcashTestnet, 903_800, 1_842_420, 4_988_143, 9),
        (Network::ZcashTestnet, 903_800, 1_842_420, 6_823_151, 9),
    ] {
        let anchor = HistoryAnchor::new(network, block(tip))?;
        // Use the branch's second leaf so a requested path never coincides
        // with the activation bridge. A clustered batch repeats many siblings.
        for stride in [1, 120_000] {
            let mut leaves = vec![BlockHeight::new(heartwood)];
            leaves.extend((0..7).map(|i| BlockHeight::new(nu5 + 1 + i * stride)));
            anchor.check_request(network, &leaves)?;
            let plan = HistoryProofPlan::new(&anchor.schedule, anchor.block(), &leaves)?;
            assert!(plan.heights().len() <= zinder_proto::MAX_HISTORY_PROOF_NODES + epochs);
            assert_eq!(plan.committing_heights().len(), epochs);
            assert_eq!(
                plan.committing_heights().last(),
                Some(&anchor.block().height)
            );
        }
    }
    assert!(matches!(
        HistoryAnchor::new(Network::ZcashRegtest, block(30)),
        Err(IndexerError::InvalidRequest { .. })
    ));
    Ok(())
}

#[test]
fn both_ends_refuse_genesis_and_reversed_history_upgrades() -> eyre::Result<()> {
    let heartwood = (0xf5b9_230b, "Heartwood");
    let canopy = (0xe9ff_75a6, "Canopy");
    let nu5 = (0xc2d6_d0b4, "NU5");
    let network = Network::ZcashRegtest;
    for (first, second, earliest) in [
        ((0, heartwood), (3, canopy), 0),
        ((0, heartwood), (3, canopy), 1),
        ((1, nu5), (3, heartwood), 1),
        ((1, canopy), (3, heartwood), 2),
    ] {
        let upgrades =
            [first, second].map(|(height, (branch_id, name))| NetworkUpgradeActivation {
                activation_height: BlockHeight::new(height),
                branch_id: ConsensusBranchId::new(branch_id),
                name: name.into(),
            });
        let anchor = HistoryAnchor::with_activations(
            block(4),
            NetworkUpgradeActivations::new(network, upgrades.into())?,
        );
        let leaf = [BlockHeight::new(earliest)];
        assert!(matches!(
            anchor.check_request(network, &leaf),
            Err(IndexerError::InvalidRequest { .. })
        ));
        assert!(matches!(
            HistoryProofPlan::new(&anchor.schedule, anchor.block(), &leaf),
            Err(HistoryError::InvalidLeaf | HistoryError::InvalidSchedule)
        ));
    }
    Ok(())
}

#[test]
fn an_unknown_upgrade_including_at_the_anchor_is_a_local_request_error() -> eyre::Result<()> {
    let leaf = [BlockHeight::new(2)];
    for tip in [5, 6, 8] {
        let activations = [
            (1, 0xf5b9_230b, "Heartwood"),
            (5, 0x1122_3344, "Unknown"),
            (7, 0xc2d6_d0b4, "NU5"),
        ]
        .map(|(height, branch, name)| NetworkUpgradeActivation {
            activation_height: BlockHeight::new(height),
            branch_id: ConsensusBranchId::new(branch),
            name: name.into(),
        });
        let schedule = NetworkUpgradeActivations::new(Network::ZcashRegtest, activations.into())?;
        let anchor = HistoryAnchor::with_activations(block(tip), schedule);
        let Err(refusal) = anchor.check_request(Network::ZcashRegtest, &leaf) else {
            eyre::bail!("unknown upgrade accepted at tip {tip}");
        };
        assert!(matches!(refusal, IndexerError::InvalidRequest { .. }));
        assert_eq!(refusal.retry_policy(), RetryPolicy::ClientError);
        assert!(matches!(
            HistoryProofPlan::new(&anchor.schedule, block(tip), &leaf),
            Err(HistoryError::UnsupportedUpgrade)
        ));
    }
    Ok(())
}

// Native HistoryProofResponse bodies (without a chain_view) built from Mainnet
// archive blocks. Keep the anchor hashes independent of the wire decoder.
#[test]
fn mainnet_consensus_headers_bind_the_canopy_nu5_and_ironwood_transitions() -> eyre::Result<()> {
    for (height, hash, leaves, bytes) in [
        (
            1_046_416,
            "2854d3194fcc24c930c323f4db170bff7c05de47d21ad57b13f9750100000000",
            [
                903_000, 903_001, 940_005, 1_000_000, 1_046_399, 1_046_400, 1_046_401, 1_046_415,
            ],
            &include_bytes!("../../tests/fixtures/history-proof/mainnet-canopy.bin")[..],
        ),
        (
            1_687_120,
            "7605df9ee66f6cfb78e2ab05017f060dfa3892955a450fe4f0e1cf0000000000",
            [
                903_000, 1_046_399, 1_046_400, 1_687_102, 1_687_103, 1_687_104, 1_687_105,
                1_687_119,
            ],
            &include_bytes!("../../tests/fixtures/history-proof/mainnet-nu5.bin")[..],
        ),
        (
            3_428_158,
            "b18902eda5010eb23a992b3f7b12b1c87af01aa8b4a805c90887290000000000",
            [
                3_364_602, 3_364_603, 3_400_000, 3_428_141, 3_428_142, 3_428_143, 3_428_144,
                3_428_157,
            ],
            &include_bytes!("../../tests/fixtures/history-proof/mainnet-nu63.bin")[..],
        ),
    ] {
        let hash = zinder_core::wire::decode_internal_block_hash(&hex::decode(hash)?)?;
        let id = BlockId::new(BlockHeight::new(height), hash);
        let anchor = HistoryAnchor::new(Network::ZcashMainnet, id)?;
        let heights = leaves.map(BlockHeight::new);
        let proof = decode_history_proof(HistoryProofResponse::decode(bytes)?.epochs)?;
        let verified = anchor.verify(&heights, &proof)?;
        assert_eq!(verified.len(), heights.len());
        for (verified, height) in verified.iter().zip(heights) {
            assert_eq!(verified.block_id().height, height);
            assert_eq!(verified.anchor(), id);
        }
        let other = HistoryAnchor::new(Network::ZcashMainnet, block(height))?;
        assert_eq!(
            other.verify(&heights, &proof),
            Err(HistoryVerificationError::AnchorMismatch)
        );
    }
    Ok(())
}

#[test]
fn offline_binding_checks_the_claimed_state_and_its_encoding_budget() -> eyre::Result<()> {
    use zinder_core::wire::decode_rpc_block_hash_hex;

    let anchor = HistoryAnchor::new(
        Network::ZcashMainnet,
        BlockId::new(
            BlockHeight::new(1_687_120),
            decode_rpc_block_hash_hex(
                "0000000000cfe1f0e40f455a959238fa0d067f0105abe278fb6c6fe69edf0576",
            )?,
        ),
    )?;
    let wire = include_bytes!("../../tests/fixtures/history-proof/mainnet-birthday.bin");
    let proof = decode_history_proof(HistoryProofResponse::decode(&wire[..])?.epochs)?;
    let heights = [1_687_103, 1_687_104].map(BlockHeight::new);
    let blocks = anchor.verify(&heights, &proof)?;
    let [prior, activation] = &blocks[..] else {
        eyre::bail!("expected both sides of the NU5 activation")
    };
    let state = TreeStateArtifact::new(
        heights[0],
        decode_rpc_block_hash_hex(
            "000000000162bdf56998ca7703adad22cdce21252f6354c077e82ccf434e761f",
        )?,
        1_654_019_287,
        &include_bytes!("../../tests/fixtures/history-proof/mainnet-birthday.json")[..],
    );
    let proven = VerifiedTreeState::bind(state.clone(), prior.clone())?;
    assert_eq!(proven.state(), &state);
    assert_eq!(proven.block().anchor(), anchor.block());

    let reject = |state: TreeStateArtifact| -> eyre::Result<String> {
        match VerifiedTreeState::bind(state, prior.clone()) {
            Err(IndexerError::TreeStateVerificationFailed { reason }) => Ok(reason),
            _ => eyre::bail!("expected tree-state verification to fail"),
        }
    };
    let mut other = state.clone();
    other.block_time_seconds = activation.block_time();
    reject(other)?;
    let mut other = state.clone();
    other.block_hash = activation.block_id().hash;
    reject(other)?;
    let mut payload: serde_json::Value = serde_json::from_slice(&state.payload_bytes)?;
    for (bytes, over_limit) in [(0, false), (1, true)] {
        payload["sapling"]["commitments"]["finalState"] = "zz"
            .repeat(MAX_COMMITMENT_TREE_FRONTIER_FINAL_STATE_BYTES + bytes)
            .into();
        let error = reject(TreeStateArtifact {
            payload_bytes: serde_json::to_vec(&payload)?,
            ..state.clone()
        })?;
        assert_eq!(error.contains("encoded length limit"), over_limit);
    }
    Ok(())
}

#[test]
fn the_next_testnet_header_commits_to_the_first_heartwood_and_canopy_leaves() -> eyre::Result<()> {
    use zinder_core::wire::decode_rpc_block_hash_hex;

    for (height, hash, parent, sapling, bytes) in [
        (
            903_800,
            "04e6fc4acc588f2df706b252c9d1f7f034d1fa829299adc2ba0a923bd648bc06",
            "05688d8a0e9ff7c04f6f05e6d695dc5ab43b9c4803342d77ae360b2b27d2468e",
            "626444395cd5963d3dba2652ee5bd73ef57555cca4d9f0d52e887a3bf44488e2",
            &include_bytes!("../../tests/fixtures/history-proof/testnet-heartwood.bin")[..],
        ),
        (
            1_028_500,
            "005b7809decbe8c5dda23d4f65bb2b04cd37c3bd07a2e07a007c71feb79d89c8",
            "01a4d7c6aada30c87762c1bf33fff5df7266b1fd7616bfdb5227fa59bd79e7a2",
            "580adc0253cd0545250039267b7b49445ca0550df735920b7466bba1a64f7cf7",
            &include_bytes!("../../tests/fixtures/history-proof/testnet-canopy.bin")[..],
        ),
    ] {
        let id = BlockId::new(
            BlockHeight::new(height + 1),
            decode_rpc_block_hash_hex(hash)?,
        );
        let anchor = HistoryAnchor::new(Network::ZcashTestnet, id)?;
        let proof = decode_history_proof(HistoryProofResponse::decode(bytes)?.epochs)?;
        let height = BlockHeight::new(height);
        let verified = anchor.verify(&[height], &proof)?;
        let [leaf] = verified.as_slice() else {
            eyre::bail!("expected a single activation leaf");
        };
        assert_eq!(
            leaf.block_id(),
            BlockId::new(height, decode_rpc_block_hash_hex(parent)?)
        );
        assert_eq!(leaf.anchor(), id);
        let root = leaf
            .roots()
            .sapling
            .ok_or_else(|| eyre::eyre!("missing Sapling root"))?;
        assert_eq!(hex::encode(root.as_bytes()), sapling);
        assert!(leaf.roots().orchard.is_none() && leaf.roots().ironwood.is_none());
    }
    Ok(())
}

mod compact_scan;
#[cfg(feature = "remote")]
mod outdated_schedule;
