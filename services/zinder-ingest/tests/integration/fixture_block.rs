#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

use std::{error::Error, sync::Arc};

use prost::Message as _;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use zebra_chain::{
    block::Block as ZebraBlock,
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    transaction::Transaction as ZebraTransaction,
};
use zinder_canonical_facts::{
    CanonicalBlockFactsDigestVersion, CanonicalBlockFactsSequenceDigestBuilder,
    CanonicalBlockFactsSequenceDigestVersion, CanonicalTransactionFacts,
    decode_canonical_block_replay,
};
use zinder_core::{
    BlockHash, BlockHeight, ConsensusBranchId, Network, NetworkUpgradeActivation,
    NetworkUpgradeActivations, TransactionFactsArtifact, TransactionLocation, TransparentInputFact,
    wire::{encode_rpc_auth_digest_hex, encode_rpc_transaction_id_hex},
};
use zinder_ingest::{
    BlockMismatchField, CanonicalBlockConstructionError, CommitmentTreeSizes,
    PositionedCanonicalBlock, RawBlobPolicy, admit_canonical_store, position_canonical_block,
    prepare_canonical_block,
};
use zinder_proto::compat::lightwalletd;
use zinder_runtime::{ComposedReadiness, Readiness};
use zinder_source::SourceBlock;
use zinder_store::{
    CompactBlockSpliceSelection, DEFAULT_SETTLED_SEGMENT_BLOCKS, SEGMENTS_MANIFEST_FILE_NAME,
    encode_compact_block_artifact,
};
use zinder_testkit::{
    FixtureTransactionRows, encode_fixture_block_replay_with_raw_block,
    sample_regtest_upgrade_activations,
};

use zinder_testkit::construction_fixture::chained_source_block;

use crate::common::construction_fixture::{
    MultiBlockConstructionSource, multi_block_writer_config,
};

/// Runs the production two-stage pipeline against an empty offset.
///
/// Calls `prepare_canonical_block` then `position_canonical_block` on `source_block`
/// with a zeroed running commitment-tree position, returning the
/// [`PositionedCanonicalBlock`]. Use this when a test wants the block-local facts
/// together with position-dependent compact metadata.
fn build_positioned_block_for_test(
    source_block: &SourceBlock,
) -> Result<PositionedCanonicalBlock, CanonicalBlockConstructionError> {
    let activations = sample_regtest_upgrade_activations();
    let prepared = prepare_canonical_block(source_block, &activations, RawBlobPolicy::All)?;
    let mut tree_sizes = CommitmentTreeSizes::default();
    position_canonical_block(prepared, &mut tree_sizes)
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "this end-to-end fixture test asserts the full artifact surface in one place"
)]
fn fixture_block_builds_canonical_facts() -> Result<(), Box<dyn Error>> {
    let source_block = fixture_source_block()?;
    let block = build_positioned_block_for_test(&source_block)?;
    assert_transaction_bytes_match_parsed_source(&source_block, &block)?;
    let block_header_artifact = block.facts.block_header.clone();
    let block_blob_artifact = block
        .retained_raw_blobs
        .block_blob
        .clone()
        .ok_or("all-retention fixture must include a block blob")?;
    let mut transaction_rows = Vec::with_capacity(block.facts.transactions.len());
    for (tx_index_in_block, transaction) in block.facts.transactions.iter().enumerate() {
        let tx_index_in_block = u32::try_from(tx_index_in_block)?;
        let transaction_id = transaction.public_facts.transaction_id;
        let location = TransactionLocation::new(
            transaction_id,
            block_header_artifact.height,
            block_header_artifact.block_hash,
            tx_index_in_block,
        );
        let mut rows =
            FixtureTransactionRows::from_public_facts(location, transaction.public_facts.clone())
                .with_intrinsic_value_balances(transaction.intrinsic_value_balances);
        rows.facts = TransactionFactsArtifact::new(location, transaction.public_facts.clone())
            .with_transparent_facts(
                transaction.transparent_inputs.clone(),
                transaction.transparent_outputs.clone(),
            );
        rows.blob = Some(
            block
                .retained_raw_blobs
                .transaction_blobs
                .iter()
                .find(|blob| blob.location == location)
                .ok_or("all-retention fixture must include every transaction blob")?
                .clone(),
        );
        transaction_rows.push(rows);
    }
    let expected_replay_envelope = encode_fixture_block_replay_with_raw_block(
        &block_header_artifact,
        &source_block.raw_block_bytes,
        &transaction_rows,
    )?;
    assert_eq!(block.replay_envelope, expected_replay_envelope);
    let replay_envelope = block.replay_envelope;
    let compact_block_artifact = block.compact_block;

    assert_eq!(block_header_artifact.height, BlockHeight::new(1));
    assert_eq!(block_header_artifact.block_hash, source_block.hash);
    assert_eq!(block_header_artifact.parent_hash, source_block.parent_hash);
    assert_eq!(block_header_artifact.block_time, 1_296_694_002);
    assert_eq!(block_blob_artifact.height, BlockHeight::new(1));
    assert_eq!(block_blob_artifact.block_hash, source_block.hash);
    assert_eq!(block_blob_artifact.parent_hash, source_block.parent_hash);
    assert_eq!(
        block_blob_artifact.raw_block_bytes,
        source_block.raw_block_bytes
    );

    assert_eq!(compact_block_artifact.height(), BlockHeight::new(1));
    assert_eq!(compact_block_artifact.block_hash(), source_block.hash);
    assert_eq!(
        compact_block_artifact.previous_block_hash(),
        source_block.parent_hash
    );
    assert_eq!(compact_block_artifact.time(), 1_296_694_002);
    let chain_metadata = compact_block_artifact.chain_metadata();
    assert_eq!(chain_metadata.sapling_commitment_tree_size, 0);
    assert_eq!(chain_metadata.orchard_commitment_tree_size, 0);

    let compact_transaction = compact_block_artifact
        .transactions()
        .first()
        .ok_or("compact block missing coinbase compact transaction")?;
    assert_eq!(compact_block_artifact.transactions().len(), 1);
    assert_eq!(compact_transaction.index, 0);
    assert_eq!(compact_transaction.transaction_id.as_bytes().len(), 32);
    assert_eq!(
        compact_transaction.data.transparent_inputs,
        [] as [zinder_core::CompactTransparentInput; 0]
    );
    assert_eq!(
        compact_transaction.data.sapling_spends,
        [] as [zinder_core::CompactSaplingSpend; 0]
    );
    assert_eq!(
        compact_transaction.data.sapling_outputs,
        [] as [zinder_core::CompactSaplingOutput; 0]
    );
    assert_eq!(
        compact_transaction.data.orchard_actions,
        [] as [zinder_core::CompactShieldedAction; 0]
    );

    let transparent_output = compact_transaction
        .data
        .transparent_outputs
        .first()
        .ok_or("compact transaction missing coinbase output")?;
    assert_eq!(compact_transaction.data.transparent_outputs.len(), 1);
    assert_eq!(transparent_output.value_zat, 625_000_000);
    assert_eq!(
        hex::encode(&transparent_output.script_pub_key),
        "76a914b75028cd1ea0ca554fd5e7c8cc7ad70a89b8dd4f88ac"
    );

    let decoded_replay = decode_canonical_block_replay(replay_envelope.as_bytes())?;
    assert_eq!(
        decoded_replay.facts(),
        &block.facts,
        "the replay envelope must reproduce the canonical block facts"
    );

    Ok(())
}

#[test]
fn canonical_block_facts_keep_transparent_state_block_local() -> Result<(), Box<dyn Error>> {
    let source_block = fixture_source_block_from(
        Network::ZcashRegtest,
        zinder_testkit::block_fixtures::Z3_REGTEST_IRONWOOD_BLOCK_603,
    )?;
    let PositionedCanonicalBlock { facts, .. } = build_positioned_block_for_test(&source_block)?;
    let transparent_input = facts
        .transactions
        .iter()
        .flat_map(|transaction| &transaction.transparent_inputs)
        .find(|input| !input.spent_outpoint.is_coinbase_sentinel())
        .ok_or("Ironwood fixture must contain a non-coinbase transparent input")?;
    let &TransparentInputFact {
        input_index,
        spent_outpoint,
    } = transparent_input;

    assert_eq!(input_index, 0);
    assert!(!spent_outpoint.is_coinbase_sentinel());
    assert!(
        facts
            .transactions
            .iter()
            .any(|transaction| !transaction.transparent_outputs.is_empty())
    );

    Ok(())
}

#[test]
fn canonical_block_facts_digest_is_stable_and_content_sensitive() -> Result<(), Box<dyn Error>> {
    let source_block = fixture_source_block()?;
    let facts = build_positioned_block_for_test(&source_block)?.facts;
    let repeated_facts = build_positioned_block_for_test(&source_block)?.facts;
    let digest = facts.digest(CanonicalBlockFactsDigestVersion::CURRENT);

    assert_eq!(
        digest,
        repeated_facts.digest(CanonicalBlockFactsDigestVersion::CURRENT)
    );
    assert_eq!(
        hex::encode(digest.as_bytes()),
        "cd934b95179a2e26a6a9b2f5c3cb1efb26c6434cb5441916b255d2017f2613eb"
    );

    let mut changed_facts = facts;
    changed_facts.block_header.block_time = changed_facts
        .block_header
        .block_time
        .checked_add(1)
        .ok_or("fixture block time cannot be incremented")?;
    let changed_digest = changed_facts.digest(CanonicalBlockFactsDigestVersion::CURRENT);
    assert_ne!(digest, changed_digest);

    let mut reference_builder = CanonicalBlockFactsSequenceDigestBuilder::new(
        CanonicalBlockFactsSequenceDigestVersion::CURRENT,
    );
    reference_builder.try_append(digest)?;
    reference_builder.try_append(changed_digest)?;
    let reference_sequence_digest = reference_builder.finish();
    assert_eq!(
        reference_sequence_digest.version(),
        CanonicalBlockFactsSequenceDigestVersion::CURRENT
    );
    assert_eq!(
        hex::encode(reference_sequence_digest.as_bytes()),
        "0e55cb736ff16a9e453af5c4eb2b862f7cdaa08f55ef1af9f0e4b48b966c16a2"
    );

    let mut repeated_builder = CanonicalBlockFactsSequenceDigestBuilder::new(
        CanonicalBlockFactsSequenceDigestVersion::CURRENT,
    );
    repeated_builder.try_append(digest)?;
    repeated_builder.try_append(changed_digest)?;
    assert_eq!(reference_sequence_digest, repeated_builder.finish());
    assert_eq!(reference_sequence_digest.block_count(), 2);

    let mut reordered_builder = CanonicalBlockFactsSequenceDigestBuilder::new(
        CanonicalBlockFactsSequenceDigestVersion::CURRENT,
    );
    reordered_builder.try_append(changed_digest)?;
    reordered_builder.try_append(digest)?;
    assert_ne!(reference_sequence_digest, reordered_builder.finish());

    Ok(())
}

#[test]
fn ironwood_canonical_block_facts_digest_matches_known_answer() -> Result<(), Box<dyn Error>> {
    let source_block = fixture_source_block_from(
        Network::ZcashRegtest,
        zinder_testkit::block_fixtures::Z3_REGTEST_IRONWOOD_BLOCK_603,
    )?;
    let block = build_positioned_block_for_test(&source_block)?;
    assert_transaction_bytes_match_parsed_source(&source_block, &block)?;
    assert_compact_transaction_ids_match_canonical_facts(&block)?;
    let facts = block.facts;

    assert!(facts.transactions.len() > 1);
    assert!(facts.transactions.iter().any(|transaction| {
        transaction.public_facts.version == zinder_core::TransactionVersion::V6
            && transaction.public_facts.auth_digest.is_some()
            && !transaction.transparent_inputs.is_empty()
    }));
    assert_eq!(
        hex::encode(
            facts
                .digest(CanonicalBlockFactsDigestVersion::CURRENT)
                .as_bytes()
        ),
        "f8c7a13c816d670897aee1dfb7144835220e1f8ce7d9b6333158a178ff9d636d"
    );

    Ok(())
}

/// Captured historical blocks, each with the network its fixture comes from.
const HISTORICAL_FIXTURES: [(Network, &str); 7] = [
    (
        Network::ZcashRegtest,
        zinder_testkit::block_fixtures::Z3_REGTEST_BLOCK_1,
    ),
    (
        Network::ZcashRegtest,
        zinder_testkit::block_fixtures::Z3_REGTEST_IRONWOOD_BLOCK_603,
    ),
    (
        Network::ZcashTestnet,
        zinder_testkit::block_fixtures::ZCASH_TESTNET_SAPLING_BLOCK_1842432,
    ),
    (
        Network::ZcashTestnet,
        zinder_testkit::block_fixtures::ZCASH_TESTNET_ORCHARD_BLOCK_1842462,
    ),
    (
        Network::ZcashRegtest,
        zinder_testkit::block_fixtures::ZAKURA_REGTEST_ORCHARD_BLOCK_111,
    ),
    (
        Network::ZcashRegtest,
        zinder_testkit::block_fixtures::ZAKURA_REGTEST_IRONWOOD_BLOCK_132,
    ),
    (
        Network::ZcashRegtest,
        zinder_testkit::block_fixtures::ZAKURA_REGTEST_NU7_BLOCK_162,
    ),
];

/// Known answers for every captured historical block: the canonical facts
/// digest and the SHA-256 of the stored compact-block encoding.
#[test]
#[allow(
    clippy::too_many_lines,
    reason = "the known-answer table lists every captured block in one place"
)]
fn historical_fixture_blocks_keep_known_facts_and_compact_block_bytes() -> Result<(), Box<dyn Error>>
{
    let mut observed = Vec::with_capacity(HISTORICAL_FIXTURES.len());
    for (network, fixture_json) in HISTORICAL_FIXTURES {
        let source_block = fixture_source_block_from(network, fixture_json)?;
        let block = build_positioned_block_for_test(&source_block)?;
        let compact_block_bytes = encode_compact_block_artifact(&block.compact_block);
        observed.push((
            source_block.height.value(),
            hex::encode(
                block
                    .facts
                    .digest(CanonicalBlockFactsDigestVersion::CURRENT)
                    .as_bytes(),
            ),
            compact_block_bytes.len(),
            hex::encode(Sha256::digest(&compact_block_bytes)),
        ));
    }

    assert_eq!(
        observed,
        [
            (
                1,
                "cd934b95179a2e26a6a9b2f5c3cb1efb26c6434cb5441916b255d2017f2613eb".to_owned(),
                215,
                "0bc6254121524d279308856f11d27f5e758b7786e405446108ef3004c262c740".to_owned(),
            ),
            (
                603,
                "f8c7a13c816d670897aee1dfb7144835220e1f8ce7d9b6333158a178ff9d636d".to_owned(),
                613,
                "fa06b824eeed703ed33a0e277fc2a352f2cb3d2804a8ed19c7997f7f0afc73cb".to_owned(),
            ),
            (
                1_842_432,
                "5778f84c3672cd4d33ed0b07566a42d12a31c7a7bfe8db185f0081a3f2ded972".to_owned(),
                2_282,
                "6b45d365d02561d69a8ab566fd8c34dbf27d4d0247d20a8be6cd9a233ee35408".to_owned(),
            ),
            (
                1_842_462,
                "ce7836303f6e9ac049a0fc49bb15dc890fcbe826265b36981377b66a9e39d47c".to_owned(),
                748,
                "48abd79ee8d53c7b9101d919d9d7ea0aad40dca27d996b90a1acb1beac8f3fae".to_owned(),
            ),
            (
                111,
                "92902662b414088cc8d488ee92bdec0662ceef2bb627f85216652aaba139fd7a".to_owned(),
                645,
                "d3ce1093a06e9dc81e987b2ba96c97f4ba6708053747bb84baf337b18ea5f802".to_owned(),
            ),
            (
                132,
                "d3b81beb6f9e0cca53897e5a9658b32f9adbb428635e9a42eb0983254f86bab6".to_owned(),
                883,
                "886fbc3f112e5fd1a6da25bcf9e760884153e5aa329f20acd2c8f939fe68faa9".to_owned(),
            ),
            (
                162,
                "ebd4e7235545b5e36bf716d7443471f72c4228b29c88866bce620c419b1d9bf8".to_owned(),
                883,
                "95d3954a2e03f65fe986d5260ebb5267fc87ceb03f2c5378d369fc7ebb108978".to_owned(),
            ),
        ]
    );

    Ok(())
}

/// Known answers for Mainnet blocks with Sprout `JoinSplit`s and a Sapling spend,
/// which the other captured fixtures do not contain.
#[test]
fn mainnet_sprout_and_sapling_spend_blocks_keep_known_facts_and_compact_block_bytes()
-> Result<(), Box<dyn Error>> {
    let activations = NetworkUpgradeActivations::new(
        Network::ZcashMainnet,
        vec![
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0x5ba8_1b19),
                activation_height: BlockHeight::new(347_500),
                name: "Overwinter".to_owned(),
            },
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0x76b8_09bb),
                activation_height: BlockHeight::new(419_200),
                name: "Sapling".to_owned(),
            },
        ],
    )?;
    let fixtures = [
        zinder_testkit::block_fixtures::ZCASH_MAINNET_SPROUT_BLOCK_396,
        zinder_testkit::block_fixtures::ZCASH_MAINNET_SAPLING_SPEND_BLOCK_419202,
    ];
    let mut observed = Vec::with_capacity(fixtures.len());
    for fixture_json in fixtures {
        let source_block = fixture_source_block_from(Network::ZcashMainnet, fixture_json)?;
        let prepared = prepare_canonical_block(&source_block, &activations, RawBlobPolicy::All)?;
        let block = position_canonical_block(prepared, &mut CommitmentTreeSizes::default())?;
        assert_transaction_bytes_match_parsed_source(&source_block, &block)?;
        assert_compact_transaction_ids_match_canonical_facts(&block)?;
        let sprout_balances_zat: Vec<i64> = block
            .facts
            .transactions
            .iter()
            .filter(|transaction| transaction.public_facts.counts.sprout_joinsplit_count > 0)
            .map(|transaction| transaction.intrinsic_value_balances.sprout_zat)
            .collect();
        let compact_txs = block.compact_block.transactions();
        let compact_sapling_spend_count: usize = compact_txs
            .iter()
            .map(|transaction| transaction.data.sapling_spends.len())
            .sum();
        let compact_fees: Vec<_> = compact_txs
            .iter()
            .filter_map(|tx| tx.data.fee_zat)
            .collect();
        let facts_digest = block
            .facts
            .digest(CanonicalBlockFactsDigestVersion::CURRENT);
        let compact_block_bytes = encode_compact_block_artifact(&block.compact_block);
        observed.push((
            source_block.height.value(),
            sprout_balances_zat,
            compact_sapling_spend_count,
            compact_fees,
            hex::encode(facts_digest.as_bytes()),
            compact_block_bytes.len(),
            hex::encode(Sha256::digest(&compact_block_bytes)),
        ));
    }

    assert_eq!(
        observed,
        [
            (
                396,
                vec![-14_250_000],
                0,
                vec![],
                "a5aa20046543e6292edda8cba003b6e0359e5ff0cf61b950273fdfed5c72db0b".to_owned(),
                333,
                "df6d949c85cd7df946da4d4b0bf4c49ca43e2b531b25593097717d5f276cffa2".to_owned(),
            ),
            (
                419_202,
                vec![-165_594_882],
                1,
                vec![10_000],
                "c1abb2be46dfd93b651551f7bc7ee07c359a33156a9b642a9bf1809c31609e32".to_owned(),
                2_479,
                "c4b5d8e8fb8ce495f2a04ead9659fb9708f577a25e7e8b65a8feabf26d8ab61c".to_owned(),
            ),
        ]
    );

    Ok(())
}

/// Regtest activation table with Overwinter through Canopy at 1, NU5 at 2,
/// NU6 at 3, NU6.1 at 4, NU6.2 at 5, and the given NU6.3 and NU7 heights.
fn regtest_activations(
    nu6_3_height: u32,
    nu7_height: u32,
) -> Result<NetworkUpgradeActivations, Box<dyn Error>> {
    let upgrades = [
        (0x5ba8_1b19, "Overwinter", 1),
        (0x76b8_09bb, "Sapling", 1),
        (0x2bb4_0e60, "Blossom", 1),
        (0xf5b9_230b, "Heartwood", 1),
        (0xe9ff_75a6, "Canopy", 1),
        (0xc2d6_d0b4, "NU5", 2),
        (0xc8e7_1055, "NU6", 3),
        (0x4dec_4df0, "NU6.1", 4),
        (0x5437_f330, "NU6.2", 5),
        (0x37a5_165b, "NU6.3", nu6_3_height),
        (0x7719_0ad9, "NU7", nu7_height),
    ];
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        upgrades
            .into_iter()
            .map(|(branch_id, name, height)| NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(branch_id),
                activation_height: BlockHeight::new(height),
                name: name.to_owned(),
            })
            .collect(),
    )?)
}

/// What a captured block holds, checked against its canonical facts and
/// compact block.
struct CapturedBlock {
    fixture_json: &'static str,
    activations: NetworkUpgradeActivations,
    version: zinder_core::TransactionVersion,
    branch_id: u32,
    /// Orchard and Ironwood action counts of each transaction, in block order.
    shielded_actions: &'static [(usize, usize)],
}

/// Constructs the captured block at the node's running tree position and
/// checks its identifiers, versions, consensus branches, per-pool action
/// counts, and tree sizes against the capturing node.
fn assert_captured_block_matches_node(captured: &CapturedBlock) -> Result<(), Box<dyn Error>> {
    let fixture: Value = serde_json::from_str(captured.fixture_json)?;
    let source_block = fixture_source_block_from(Network::ZcashRegtest, captured.fixture_json)?;
    let (node_sizes, mut tree_sizes) = node_tree_sizes_around(&fixture, &source_block)?;
    let prepared =
        prepare_canonical_block(&source_block, &captured.activations, RawBlobPolicy::All)?;
    let block = position_canonical_block(prepared, &mut tree_sizes)?;
    assert_transaction_bytes_match_parsed_source(&source_block, &block)?;
    assert_compact_transaction_ids_match_canonical_facts(&block)?;

    let expected_transactions = fixture
        .get("transactions")
        .and_then(Value::as_array)
        .ok_or("fixture field transactions must be an array")?;
    assert_eq!(block.facts.transactions.len(), expected_transactions.len());
    for (transaction, expected) in block.facts.transactions.iter().zip(expected_transactions) {
        let facts = &transaction.public_facts;
        assert_eq!(
            encode_rpc_transaction_id_hex(facts.transaction_id),
            string_field(expected, "txid")?
        );
        assert_eq!(
            facts.auth_digest.map(encode_rpc_auth_digest_hex).as_deref(),
            Some(string_field(expected, "authdigest")?)
        );
        assert_eq!(facts.version, captured.version);
        assert_eq!(
            facts.consensus_branch_id,
            Some(ConsensusBranchId::new(captured.branch_id))
        );
    }

    let compact_shielded_actions: Vec<(usize, usize)> = (0..block.facts.transactions.len())
        .map(|index| {
            block
                .compact_block
                .transactions()
                .iter()
                .find(|transaction| usize::try_from(transaction.index).ok() == Some(index))
                .map_or((0, 0), |transaction| {
                    (
                        transaction.data.orchard_actions.len(),
                        transaction.data.ironwood_actions.len(),
                    )
                })
        })
        .collect();
    assert_eq!(
        compact_shielded_actions, captured.shielded_actions,
        "(Orchard, Ironwood) compact actions per transaction"
    );

    let metadata = block.compact_block.chain_metadata();
    assert_eq!(
        (
            metadata.sapling_commitment_tree_size,
            metadata.orchard_commitment_tree_size,
            metadata.ironwood_commitment_tree_size,
        ),
        node_sizes,
        "compact metadata must match the node's tree sizes after the block"
    );
    Ok(())
}

/// (Sapling, Orchard, Ironwood) commitment tree sizes.
type PoolTreeSizes = (u32, u32, u32);

/// Returns the node's tree sizes after the captured block and before it.
///
/// The sizes before are the sizes after, less the note commitments the block
/// itself adds, counted by zebra-chain's parser.
fn node_tree_sizes_around(
    fixture: &Value,
    source_block: &SourceBlock,
) -> Result<(PoolTreeSizes, CommitmentTreeSizes), Box<dyn Error>> {
    let parsed_block: ZebraBlock = source_block
        .raw_block_bytes
        .as_slice()
        .zcash_deserialize_into()?;
    let added = |count: fn(&zebra_chain::transaction::Transaction) -> usize| {
        u32::try_from(
            parsed_block
                .transactions
                .iter()
                .map(|transaction| count(transaction))
                .sum::<usize>(),
        )
    };
    let node_size = |pool: &'static str| -> Result<u32, Box<dyn Error>> {
        Ok(u32::try_from(
            fixture
                .get("trees")
                .and_then(|trees| trees.get(pool))
                .and_then(Value::as_u64)
                .ok_or_else(|| format!("fixture tree size {pool} must be an integer"))?,
        )?)
    };
    let node_sizes = (
        node_size("sapling")?,
        node_size("orchard")?,
        node_size("ironwood")?,
    );
    let before = CommitmentTreeSizes {
        sapling: node_sizes.0 - added(|tx| tx.sapling_note_commitments().count())?,
        orchard: node_sizes.1 - added(|tx| tx.orchard_note_commitments().count())?,
        ironwood: node_sizes.2 - added(|tx| tx.ironwood_note_commitments().count())?,
    };
    Ok((node_sizes, before))
}

/// A Zebra 7.0.0 post-NU7 block: an Ironwood coinbase and a version-6
/// transparent spend.
#[test]
fn zebra_7_nu7_block_prepares_canonical_facts() -> Result<(), Box<dyn Error>> {
    assert_captured_block_matches_node(&CapturedBlock {
        fixture_json: zinder_testkit::block_fixtures::ZEBRA_REGTEST_NU7_BLOCK_159,
        activations: regtest_activations(6, 140)?,
        version: zinder_core::TransactionVersion::V6,
        branch_id: 0x7719_0ad9,
        shielded_actions: &[(0, 1), (0, 0)],
    })
}

/// A Zakura 1.8.6 pre-NU6.3 block: a transparent coinbase and a version-5
/// shielding spend into one Orchard note, padded to two actions.
#[test]
fn zakura_orchard_block_prepares_canonical_facts() -> Result<(), Box<dyn Error>> {
    assert_captured_block_matches_node(&CapturedBlock {
        fixture_json: zinder_testkit::block_fixtures::ZAKURA_REGTEST_ORCHARD_BLOCK_111,
        activations: regtest_activations(130, 160)?,
        version: zinder_core::TransactionVersion::V5,
        branch_id: 0x5437_f330,
        shielded_actions: &[(0, 0), (2, 0)],
    })
}

/// A Zakura 1.8.6 NU6.3 block: an Ironwood coinbase, a version-6 shielding
/// spend into one Ironwood note, and a version-6 transparent spend.
#[test]
fn zakura_ironwood_block_prepares_canonical_facts() -> Result<(), Box<dyn Error>> {
    assert_captured_block_matches_node(&CapturedBlock {
        fixture_json: zinder_testkit::block_fixtures::ZAKURA_REGTEST_IRONWOOD_BLOCK_132,
        activations: regtest_activations(130, 160)?,
        version: zinder_core::TransactionVersion::V6,
        branch_id: 0x37a5_165b,
        shielded_actions: &[(0, 1), (0, 2), (0, 0)],
    })
}

/// A Zakura 1.8.6 NU7 block with the same transactions as the NU6.3 block,
/// which the node ordered with the transparent spend first.
#[test]
fn zakura_nu7_block_prepares_canonical_facts() -> Result<(), Box<dyn Error>> {
    assert_captured_block_matches_node(&CapturedBlock {
        fixture_json: zinder_testkit::block_fixtures::ZAKURA_REGTEST_NU7_BLOCK_162,
        activations: regtest_activations(130, 160)?,
        version: zinder_core::TransactionVersion::V6,
        branch_id: 0x7719_0ad9,
        shielded_actions: &[(0, 1), (0, 0), (0, 2)],
    })
}

fn assert_compact_transaction_ids_match_canonical_facts(
    block: &PositionedCanonicalBlock,
) -> Result<(), Box<dyn Error>> {
    for compact_transaction in block.compact_block.transactions() {
        let transaction_index = usize::try_from(compact_transaction.index)?;
        let transaction_facts = block
            .facts
            .transactions
            .get(transaction_index)
            .ok_or("compact transaction index is outside canonical facts")?;
        assert_eq!(
            compact_transaction.transaction_id, transaction_facts.public_facts.transaction_id,
            "compact transaction id must match the same-position canonical fact"
        );
    }
    Ok(())
}

#[test]
fn fixture_block_separates_ordered_facts_from_retained_transaction_bytes()
-> Result<(), Box<dyn Error>> {
    let source_block = fixture_source_block()?;
    let block = build_positioned_block_for_test(&source_block)?;
    let transaction_facts = &block.facts.transactions;
    assert_eq!(
        transaction_facts.len(),
        1,
        "regtest fixture block 1 has a single coinbase transaction"
    );
    let coinbase_facts = transaction_facts
        .first()
        .ok_or("transaction facts vector is empty")?;
    let coinbase_blob = block
        .retained_raw_blobs
        .transaction_blobs
        .first()
        .ok_or("coinbase transaction blob is missing")?;
    assert!(
        !coinbase_blob.raw_transaction_bytes.is_empty(),
        "coinbase serialized payload bytes must be present"
    );
    assert_eq!(
        coinbase_blob.location.transaction_id,
        coinbase_facts.public_facts.transaction_id
    );
    assert_eq!(coinbase_facts.transparent_outputs.len(), 1);
    assert_eq!(coinbase_facts.transparent_outputs[0].output_index, 0);
    assert_coinbase_branch_id_uses_activation_table(transaction_facts, &source_block)?;

    Ok(())
}

fn assert_transaction_bytes_match_parsed_source(
    source_block: &SourceBlock,
    block: &PositionedCanonicalBlock,
) -> Result<(), Box<dyn Error>> {
    let parsed_block: ZebraBlock = source_block
        .raw_block_bytes
        .as_slice()
        .zcash_deserialize_into()?;
    assert_eq!(
        parsed_block.transactions.len(),
        block.facts.transactions.len(),
        "canonical facts must preserve every parsed transaction"
    );
    assert_eq!(
        parsed_block.transactions.len(),
        block.retained_raw_blobs.transaction_blobs.len(),
        "all-retention construction must retain every parsed transaction"
    );

    for ((parsed_transaction, transaction_facts), transaction_blob) in parsed_block
        .transactions
        .iter()
        .zip(&block.facts.transactions)
        .zip(&block.retained_raw_blobs.transaction_blobs)
    {
        let parsed_transaction_bytes = parsed_transaction.zcash_serialize_to_vec()?;
        assert_eq!(
            transaction_blob.raw_transaction_bytes, parsed_transaction_bytes,
            "retained transaction bytes must be the exact source transaction slice"
        );
        assert_eq!(
            transaction_blob.location.transaction_id, transaction_facts.public_facts.transaction_id,
            "retained transaction order must match canonical fact order"
        );
        assert_eq!(
            transaction_facts.serialized_bytes_digest,
            zinder_canonical_facts::SerializedBytesDigest::from_serialized_bytes(
                &parsed_transaction_bytes
            ),
            "canonical transaction facts must bind the exact source transaction bytes"
        );
    }

    Ok(())
}

fn assert_coinbase_branch_id_uses_activation_table(
    transaction_facts: &[CanonicalTransactionFacts],
    source_block: &SourceBlock,
) -> Result<(), Box<dyn Error>> {
    let coinbase_facts = transaction_facts
        .first()
        .ok_or("transaction facts vector is empty")?;
    assert_eq!(
        coinbase_facts.public_facts.consensus_branch_id,
        Some(sample_regtest_upgrade_activations().consensus_branch_id_at(source_block.height)),
        "mined transaction facts must use the network-upgrade activation table"
    );
    Ok(())
}

#[test]
fn testnet_sapling_block_compact_artifact_carries_sapling_outputs() -> Result<(), Box<dyn Error>> {
    let source_block = fixture_source_block_from(
        Network::ZcashTestnet,
        zinder_testkit::block_fixtures::ZCASH_TESTNET_SAPLING_BLOCK_1842432,
    )?;
    let compact_block = build_positioned_block_for_test(&source_block)?.compact_block;
    let chain_metadata = compact_block.chain_metadata();

    assert_eq!(compact_block.height(), BlockHeight::new(1_842_432));
    assert_eq!(chain_metadata.sapling_commitment_tree_size, 1);
    assert_eq!(chain_metadata.orchard_commitment_tree_size, 0);

    let sapling_transaction = compact_block
        .transactions()
        .iter()
        .find(|transaction| !transaction.data.sapling_outputs.is_empty())
        .ok_or("compact block missing Sapling-bearing transaction")?;
    assert_eq!(sapling_transaction.data.sapling_outputs.len(), 1);
    assert_eq!(
        sapling_transaction.data.orchard_actions,
        [] as [zinder_core::CompactShieldedAction; 0]
    );

    let sapling_output = sapling_transaction
        .data
        .sapling_outputs
        .first()
        .ok_or("compact transaction missing Sapling output")?;
    assert_eq!(sapling_output.commitment.len(), 32);
    assert_eq!(sapling_output.ephemeral_key.len(), 32);
    assert_eq!(sapling_output.ciphertext.len(), 52);

    Ok(())
}

#[test]
fn testnet_orchard_block_compact_artifact_carries_orchard_actions() -> Result<(), Box<dyn Error>> {
    let source_block = fixture_source_block_from(
        Network::ZcashTestnet,
        zinder_testkit::block_fixtures::ZCASH_TESTNET_ORCHARD_BLOCK_1842462,
    )?;
    let compact_block = build_positioned_block_for_test(&source_block)?.compact_block;
    let chain_metadata = compact_block.chain_metadata();

    assert_eq!(compact_block.height(), BlockHeight::new(1_842_462));
    assert_eq!(chain_metadata.sapling_commitment_tree_size, 0);
    assert_eq!(chain_metadata.orchard_commitment_tree_size, 2);

    let orchard_transaction = compact_block
        .transactions()
        .iter()
        .find(|transaction| !transaction.data.orchard_actions.is_empty())
        .ok_or("compact block missing Orchard-bearing transaction")?;
    assert_eq!(orchard_transaction.data.orchard_actions.len(), 2);
    assert_eq!(
        orchard_transaction.data.sapling_outputs,
        [] as [zinder_core::CompactSaplingOutput; 0]
    );

    for action in &orchard_transaction.data.orchard_actions {
        assert_eq!(action.nullifier.len(), 32);
        assert_eq!(action.commitment.len(), 32);
        assert_eq!(action.ephemeral_key.len(), 32);
        assert_eq!(action.ciphertext.len(), 52);
    }

    Ok(())
}

#[test]
fn regtest_ironwood_block_compact_artifact_carries_ironwood_actions() -> Result<(), Box<dyn Error>>
{
    let source_block = fixture_source_block_from(
        Network::ZcashRegtest,
        zinder_testkit::block_fixtures::Z3_REGTEST_IRONWOOD_BLOCK_603,
    )?;
    let compact_block = build_positioned_block_for_test(&source_block)?.compact_block;
    let chain_metadata = compact_block.chain_metadata();

    assert_eq!(compact_block.height(), BlockHeight::new(603));
    assert_eq!(chain_metadata.orchard_commitment_tree_size, 0);
    assert_eq!(chain_metadata.ironwood_commitment_tree_size, 2);

    let ironwood_transaction = compact_block
        .transactions()
        .iter()
        .find(|transaction| !transaction.data.ironwood_actions.is_empty())
        .ok_or("compact block missing Ironwood-bearing transaction")?;
    assert_eq!(ironwood_transaction.data.ironwood_actions.len(), 2);
    assert_eq!(
        ironwood_transaction.data.orchard_actions,
        [] as [zinder_core::CompactShieldedAction; 0]
    );
    assert_eq!(
        ironwood_transaction.data.transparent_outputs,
        [] as [zinder_core::CompactTransparentOutput; 0]
    );
    assert_eq!(ironwood_transaction.data.transparent_inputs.len(), 1);

    for action in &ironwood_transaction.data.ironwood_actions {
        assert_eq!(action.nullifier.len(), 32);
        assert_eq!(action.commitment.len(), 32);
        assert_eq!(action.ephemeral_key.len(), 32);
        assert_eq!(action.ciphertext.len(), 52);
    }

    Ok(())
}

fn ironwood_fee_vector(
    keep_transparent_inputs: bool,
) -> Result<Arc<ZebraTransaction>, Box<dyn Error>> {
    ironwood_fee_vector_with_balance(keep_transparent_inputs, 42_000)
}

fn ironwood_fee_vector_with_balance(
    keep_transparent_inputs: bool,
    balance_zat: i64,
) -> Result<Arc<ZebraTransaction>, Box<dyn Error>> {
    use zcash_primitives::transaction::{Authorized, Transaction, TxVersion};

    let fixture: ZebraBlock = fixture_ironwood_source_block()?
        .raw_block_bytes
        .as_slice()
        .zcash_deserialize_into()?;
    let shielding = fixture
        .transactions
        .iter()
        .find(|tx| !tx.is_coinbase() && tx.has_ironwood_shielded_data())
        .ok_or("fixture must contain an Ironwood shielding transaction")?;
    let bytes = shielding.zcash_serialize_to_vec()?;
    let transaction = Transaction::read(bytes.as_slice(), shielding.consensus_branch_id())?;
    assert_eq!(transaction.version(), TxVersion::V6);

    // Reuse the captured action encodings with a fixed positive value balance.
    // The synthetic transaction exercises ingestion without verifying authorizations.
    let mut bytes = Vec::new();
    transaction
        .into_data()
        .try_map_bundles::<Authorized, _>(
            |bundle| {
                Ok(if keep_transparent_inputs {
                    bundle
                } else {
                    None
                })
            },
            Ok,
            |bundle| {
                bundle
                    .map(|bundle| bundle.try_map_value_balance(|_| balance_zat.try_into()))
                    .transpose()
            },
        )?
        .freeze()?
        .write(&mut bytes)?;
    Ok(Arc::new(bytes.as_slice().zcash_deserialize_into()?))
}

#[test]
fn compact_fee_is_unset_when_a_transparent_input_has_an_unknown_value() -> Result<(), Box<dyn Error>>
{
    let height = BlockHeight::new(6);
    let source = chained_source_block(
        height,
        BlockHash::from_bytes([0; 32]),
        0,
        vec![ironwood_fee_vector(true)?],
    )?;
    let prepared = prepare_canonical_block(
        &source,
        &regtest_activations(height.value(), 140)?,
        RawBlobPolicy::None,
    )?;
    let block = position_canonical_block(prepared, &mut CommitmentTreeSizes::default())?;
    let transaction = block
        .compact_block
        .transactions()
        .get(1)
        .ok_or("the Ironwood transaction must be indexed")?;
    assert_eq!(transaction.data.transparent_inputs.len(), 1);
    assert_eq!(transaction.data.fee_zat, None);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn version_six_ironwood_fee_is_served_from_live_and_settled_storage()
-> Result<(), Box<dyn Error>> {
    let ironwood_tx = ironwood_fee_vector(false)?;
    let height = BlockHeight::new(DEFAULT_SETTLED_SEGMENT_BLOCKS);
    // The build tip is one reorg window behind the node tip. Sealing an aligned
    // segment requires another reorg window behind the build tip.
    let tip_height = height.value() + 2;
    let activations = Arc::new(regtest_activations(height.value(), tip_height + 100)?);
    let source =
        MultiBlockConstructionSource::build_with_transactions(tip_height, &activations, |h| {
            Ok(if h == height.value() {
                vec![Arc::clone(&ironwood_tx)]
            } else {
                Vec::new()
            })
        })?;
    let mut served_blocks = Vec::new();
    for reorg_window in [2, 1] {
        let temporary = TempDir::new()?;
        let mut config = multi_block_writer_config(
            temporary.path().join("canonical"),
            Arc::clone(&activations),
            false,
        );
        config.reorg_window_blocks = reorg_window;
        config.checkpoint_height = Some(BlockHeight::new(height.value() - 1));
        let store = admit_canonical_store(
            &source,
            Arc::clone(&activations),
            &config,
            &ComposedReadiness::new(Readiness::default(), &[]),
            &CancellationToken::new(),
        )
        .await?;
        let manifest: Value = serde_json::from_slice(&std::fs::read(
            config.storage_path.join(SEGMENTS_MANIFEST_FILE_NAME),
        )?)?;
        assert_eq!(
            manifest
                .pointer("/sealed_tip/height")
                .and_then(Value::as_u64),
            (reorg_window == 1).then_some(u64::from(height.value()))
        );
        let encoded = store
            .encoded_compact_block_at(height, CompactBlockSpliceSelection::FULL_BLOCK)?
            .ok_or("the Ironwood block must be served")?;
        served_blocks.push(lightwalletd::CompactBlock::decode(encoded.payload())?);
    }

    assert_eq!(served_blocks[0], served_blocks[1]);
    let served_tx = served_blocks[0]
        .vtx
        .iter()
        .find(|tx| tx.index == 1)
        .ok_or("the Ironwood transaction must be served")?;
    assert_eq!(served_tx.ironwood_actions.len(), 2);
    assert_eq!(served_tx.vin, [] as [lightwalletd::CompactTxIn; 0]);
    assert_eq!(served_tx.vout, [] as [lightwalletd::TxOut; 0]);
    assert_eq!(served_tx.fee, 42_000);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingested_wide_fee_above_u32_caps_compact_fee_and_preserves_canonical_fee()
-> Result<(), Box<dyn Error>> {
    let wide_fee = i64::from(u32::MAX) + 77;
    let wide_fee_u64 = u64::try_from(wide_fee)?;
    let ironwood_tx = ironwood_fee_vector_with_balance(false, wide_fee)?;
    let height = BlockHeight::new(DEFAULT_SETTLED_SEGMENT_BLOCKS);
    let tip_height = height.value() + 2;
    let activations = Arc::new(regtest_activations(height.value(), tip_height + 100)?);
    let source =
        MultiBlockConstructionSource::build_with_transactions(tip_height, &activations, |h| {
            Ok(if h == height.value() {
                vec![Arc::clone(&ironwood_tx)]
            } else {
                Vec::new()
            })
        })?;
    let mut full_blocks = Vec::new();
    let mut nullifier_blocks = Vec::new();
    for reorg_window in [2, 1] {
        let temporary = TempDir::new()?;
        let mut config = multi_block_writer_config(
            temporary.path().join("canonical"),
            Arc::clone(&activations),
            false,
        );
        config.reorg_window_blocks = reorg_window;
        config.checkpoint_height = Some(BlockHeight::new(height.value() - 1));
        let store = admit_canonical_store(
            &source,
            Arc::clone(&activations),
            &config,
            &ComposedReadiness::new(Readiness::default(), &[]),
            &CancellationToken::new(),
        )
        .await?;
        let manifest: Value = serde_json::from_slice(&std::fs::read(
            config.storage_path.join(SEGMENTS_MANIFEST_FILE_NAME),
        )?)?;
        assert_eq!(
            manifest
                .pointer("/sealed_tip/height")
                .and_then(Value::as_u64),
            (reorg_window == 1).then_some(u64::from(height.value()))
        );
        let (full, nullifiers) = read_wide_fee_outputs(&store, height, wide_fee_u64)?;
        full_blocks.push(full);
        nullifier_blocks.push(nullifiers);
    }

    assert_eq!(full_blocks[0], full_blocks[1]);
    assert_eq!(nullifier_blocks[0], nullifier_blocks[1]);
    let decoded = lightwalletd::CompactBlock::decode(full_blocks[0].as_slice())?;
    let served_tx = decoded
        .vtx
        .iter()
        .find(|tx| tx.index == 1)
        .ok_or("the wide-fee transaction must be served")?;
    assert_eq!(served_tx.fee, 0);
    Ok(())
}

fn read_wide_fee_outputs(
    store: &zinder_store::RocksDbCanonicalStore,
    height: BlockHeight,
    wide_fee_u64: u64,
) -> Result<(Vec<u8>, Vec<u8>), Box<dyn Error>> {
    let compact = store
        .compact_block_at(height)?
        .ok_or("missing compact block")?;
    assert_eq!(compact.transactions()[1].data.fee_zat, None);
    let full = store
        .encoded_compact_block_at(height, CompactBlockSpliceSelection::FULL_BLOCK)?
        .ok_or("missing FULL_BLOCK")?
        .payload()
        .to_vec();
    let nullifiers = store
        .encoded_compact_block_at(height, CompactBlockSpliceSelection::BLOCK_NULLIFIERS)?
        .ok_or("missing BLOCK_NULLIFIERS")?
        .payload()
        .to_vec();
    let replay = store
        .scan_canonical_replay()?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(zinder_canonical_facts::ValidatedCanonicalBlockReplay::into_facts)
        .find(|block| block.block_header.height == height)
        .ok_or("missing canonical block facts")?;
    assert_eq!(
        replay.transactions[1].fee_facts().paid_fee_zat,
        Some(wide_fee_u64)
    );
    Ok((full, nullifiers))
}

#[test]
fn regtest_block_without_orchard_actions_carries_forward_tree_size() -> Result<(), Box<dyn Error>> {
    let source_block = fixture_source_block()?;
    let activations = sample_regtest_upgrade_activations();
    let prepared = prepare_canonical_block(&source_block, &activations, RawBlobPolicy::All)?;

    assert_eq!(prepared.tree_size_additions.orchard, 0);
    assert_eq!(prepared.tree_size_additions.sapling, 0);
    assert_eq!(prepared.tree_size_additions.ironwood, 0);

    let mut running_tree_sizes = CommitmentTreeSizes {
        sapling: 11,
        orchard: 42,
        ironwood: 7,
    };
    let positioned_block = position_canonical_block(prepared, &mut running_tree_sizes)?;

    assert_eq!(running_tree_sizes.orchard, 42);
    assert_eq!(running_tree_sizes.sapling, 11);
    assert_eq!(running_tree_sizes.ironwood, 7);

    let compact_block = positioned_block.compact_block;
    let chain_metadata = compact_block.chain_metadata();
    assert_eq!(chain_metadata.orchard_commitment_tree_size, 42);
    assert_eq!(chain_metadata.sapling_commitment_tree_size, 11);
    assert_eq!(chain_metadata.ironwood_commitment_tree_size, 7);
    assert!(
        compact_block
            .transactions()
            .iter()
            .all(|transaction| transaction.data.orchard_actions.is_empty()
                && transaction.data.ironwood_actions.is_empty()),
        "regtest block 1 carries no Orchard or Ironwood actions"
    );

    Ok(())
}

#[test]
fn compact_block_builder_rejects_source_identity_mismatch() -> Result<(), Box<dyn Error>> {
    let mut mismatched_hash_block = fixture_source_block()?;
    mismatched_hash_block.hash = changed_block_hash(mismatched_hash_block.hash);
    assert_compact_block_mismatch(&mismatched_hash_block, BlockMismatchField::Hash)?;

    let mut mismatched_parent_block = fixture_source_block()?;
    mismatched_parent_block.parent_hash = changed_block_hash(mismatched_parent_block.parent_hash);
    assert_compact_block_mismatch(&mismatched_parent_block, BlockMismatchField::ParentHash)?;

    let mut mismatched_time_block = fixture_source_block()?;
    mismatched_time_block.block_time_seconds = mismatched_time_block
        .block_time_seconds
        .checked_add(1)
        .ok_or("fixture block time cannot be incremented")?;
    assert_compact_block_mismatch(&mismatched_time_block, BlockMismatchField::Time)?;

    Ok(())
}

pub(super) use zinder_testkit::construction_fixture::{
    fixture_orchard_source_block, fixture_sapling_source_block, fixture_source_block,
    fixture_source_block_from,
};

pub(super) fn fixture_ironwood_source_block() -> Result<SourceBlock, Box<dyn Error>> {
    Ok(fixture_source_block_from(
        Network::ZcashRegtest,
        zinder_testkit::block_fixtures::Z3_REGTEST_IRONWOOD_BLOCK_603,
    )?)
}

pub(super) fn fixture_zakura_orchard_source_block() -> Result<SourceBlock, Box<dyn Error>> {
    Ok(fixture_source_block_from(
        Network::ZcashRegtest,
        zinder_testkit::block_fixtures::ZAKURA_REGTEST_ORCHARD_BLOCK_111,
    )?)
}

pub(super) fn fixture_zakura_ironwood_source_block() -> Result<SourceBlock, Box<dyn Error>> {
    Ok(fixture_source_block_from(
        Network::ZcashRegtest,
        zinder_testkit::block_fixtures::ZAKURA_REGTEST_IRONWOOD_BLOCK_132,
    )?)
}

fn changed_block_hash(hash: BlockHash) -> BlockHash {
    let mut hash_bytes = hash.as_bytes();
    hash_bytes[0] ^= 0xff;
    BlockHash::from_bytes(hash_bytes)
}

fn assert_compact_block_mismatch(
    source_block: &SourceBlock,
    expected_field: BlockMismatchField,
) -> Result<(), Box<dyn Error>> {
    let error = match build_positioned_block_for_test(source_block) {
        Ok(block) => {
            return Err(format!("expected compact block build failure, got {block:?}").into());
        }
        Err(error) => error,
    };

    let CanonicalBlockConstructionError::SourceBlockMismatch { field, .. } = error else {
        return Err(format!("expected source block mismatch, got {error:?}").into());
    };
    if field != expected_field {
        return Err(format!("expected mismatch on {expected_field:?}, got {field:?}").into());
    }
    Ok(())
}

fn string_field<'fixture>(
    fixture: &'fixture Value,
    field_name: &'static str,
) -> Result<&'fixture str, Box<dyn Error>> {
    fixture
        .get(field_name)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("fixture field {field_name} must be a string").into())
}
