//! Offline ingest of the Zakura NU8 Regtest chain fixture, checked against
//! the node's own answers in the stored canonical facts and served compact
//! blocks.

use std::{collections::BTreeMap, error::Error, path::Path, sync::Arc};

use tempfile::tempdir;
use tokio_util::sync::CancellationToken;
use zcash_primitives::transaction::bytes::TransactionBytes;
use zinder_canonical_facts::{CanonicalBlockFacts, CanonicalTransactionFacts};
use zinder_core::{
    BlockHeight, BlockId, CompactBlock, CompactShieldedAction, CompactTransaction,
    CompactTransparentInput, ConsensusBranchId, Network, NetworkUpgradeActivation,
    NetworkUpgradeActivations, TransactionVersion, TransparentInputFact, TransparentLock,
    TransparentOutPoint, wire::encode_rpc_transaction_id_hex,
};
use zinder_ingest::follow_canonical_tip;
use zinder_proto::v1::ops::UpgradeNotDecodableDetail;
use zinder_runtime::{ComposedReadiness, Readiness, ReadinessCause};
use zinder_source::SourceBlock;
use zinder_store::RocksDbCanonicalStore;
use zinder_testkit::{
    NU8_ACTIVATION_HEIGHT, Nu8RegtestChain, Nu8TransactionOracle, coinbase_only_nu8_block,
};

use super::canonical_follow::{
    RecordingParseableSource, SourceCall, publish_parseable_store, single_pass_follower,
};
use super::upgrade_park::{
    NU8_BRANCH, UNKNOWN_BRANCH, follower_to, report_after_recheck, report_once,
};

mod spent_outputs;
mod wallet_follow;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

/// Height of the block whose second transaction spends the post-quantum coin
/// funded at height 111.
const POST_QUANTUM_SPEND_HEIGHT: u32 = 112;

/// Reorg window of the published stores. The store settles three blocks
/// behind its tip, so a replacement at the tip stays inside the window.
const REORG_WINDOW_BLOCKS: u32 = 3;

/// The fixture chain from height 1 to its tip: the node's answers and the
/// blocks Zinder ingests.
struct Nu8Chain {
    fixture: Nu8RegtestChain,
    activations: Arc<NetworkUpgradeActivations>,
    blocks: BTreeMap<BlockHeight, SourceBlock>,
}

impl Nu8Chain {
    fn load() -> TestResult<Self> {
        let fixture = Nu8RegtestChain::load()?;
        let activations = Arc::new(fixture.activations().clone());
        let blocks = fixture.source_blocks().clone();
        Ok(Self {
            fixture,
            activations,
            blocks,
        })
    }

    fn tip_height(&self) -> TestResult<BlockHeight> {
        Ok(*self
            .blocks
            .keys()
            .next_back()
            .ok_or("the fixture chain has no blocks")?)
    }

    /// Publishes a store of blocks 1 through `tip_height`, settled
    /// [`REORG_WINDOW_BLOCKS`] behind that tip.
    async fn published_store(
        &self,
        tip_height: BlockHeight,
        store_path: &Path,
    ) -> TestResult<(RocksDbCanonicalStore, RecordingParseableSource)> {
        let blocks = self
            .blocks
            .range(..=tip_height)
            .map(|(height, block)| (*height, block.clone()))
            .collect::<BTreeMap<_, _>>();
        let source = RecordingParseableSource::new(
            blocks.clone(),
            Nu8RegtestChain::tree_state_checkpoints_for(&blocks, &self.activations)?,
            tip_height,
        );
        let settled_height = BlockHeight::new(tip_height.value() - REORG_WINDOW_BLOCKS);
        let store = publish_parseable_store(
            &source,
            &blocks,
            Arc::clone(&self.activations),
            store_path,
            REORG_WINDOW_BLOCKS,
            settled_height,
        )
        .await?;
        Ok((store, source))
    }
}

fn stored_facts(store: &RocksDbCanonicalStore) -> TestResult<BTreeMap<u32, CanonicalBlockFacts>> {
    let mut stored = BTreeMap::new();
    for replay in store.scan_canonical_replay()? {
        let facts = replay?.into_facts();
        stored.insert(facts.block_header.height.value(), facts);
    }
    Ok(stored)
}

fn served_compact_block(store: &RocksDbCanonicalStore, height: u32) -> TestResult<CompactBlock> {
    Ok(store
        .compact_block_at(BlockHeight::new(height))?
        .ok_or_else(|| format!("no compact block is served at height {height}"))?)
}

/// Follows `source` once and stops after its next tip observation.
async fn follow_source_once(
    store: RocksDbCanonicalStore,
    source: &RecordingParseableSource,
    activations: &Arc<NetworkUpgradeActivations>,
) -> TestResult<RocksDbCanonicalStore> {
    source.clear_calls();
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    source.cancel_after_tip_call(2, cancel.clone());
    let follower = single_pass_follower(source, activations, &readiness, &cancel);
    Ok(follow_canonical_tip(store, follower).await?)
}

#[tokio::test]
async fn stored_and_served_nu8_facts_match_the_node() -> TestResult {
    let chain = Nu8Chain::load()?;
    let temporary = tempdir()?;
    let (store, _source) = chain
        .published_store(chain.tip_height()?, &temporary.path().join("canonical"))
        .await?;
    let stored = stored_facts(&store)?;

    assert_stored_transaction_facts(&chain, &stored)?;
    assert_post_quantum_outputs_and_spends(&chain, &store, &stored)?;
    assert_served_ironwood_actions(&chain, &store)?;
    assert_version_7_fees(&chain, &store, &stored)
}

fn assert_stored_transaction_facts(
    chain: &Nu8Chain,
    stored: &BTreeMap<u32, CanonicalBlockFacts>,
) -> TestResult {
    assert_eq!(
        stored.keys().copied().collect::<Vec<_>>(),
        chain
            .blocks
            .keys()
            .map(|height| height.value())
            .collect::<Vec<_>>()
    );
    for (height, source_block) in &chain.blocks {
        let facts = stored
            .get(&height.value())
            .ok_or_else(|| format!("no stored facts at height {}", height.value()))?;
        assert_eq!(facts.block_header.block_hash, source_block.hash);
        let oracles = chain.fixture.oracles(*height);
        assert_eq!(
            facts.transactions.len(),
            oracles.len(),
            "transaction count at height {}",
            height.value()
        );
        for (stored_transaction, oracle) in facts.transactions.iter().zip(oracles) {
            let public_facts = &stored_transaction.public_facts;
            let transaction_id = encode_rpc_transaction_id_hex(oracle.transaction_id);
            assert_eq!(public_facts.transaction_id, oracle.transaction_id);
            assert_eq!(
                public_facts.auth_digest, oracle.auth_digest,
                "auth digest of {transaction_id}"
            );
            assert_eq!(
                public_facts.version == TransactionVersion::V7,
                oracle.version == 7,
                "version of {transaction_id}"
            );
            assert_eq!(
                stored_transaction.lockbox_deposits, oracle.lockbox_deposits,
                "lockbox deposits of {transaction_id}"
            );
        }
    }
    Ok(())
}

/// Checks each post-quantum output the node reports against the stored output
/// at the same index, and returns how many it checked.
fn assert_stored_post_quantum_outputs(
    stored_transaction: &CanonicalTransactionFacts,
    oracle: &Nu8TransactionOracle,
) -> TestResult<usize> {
    let transaction_id = encode_rpc_transaction_id_hex(oracle.transaction_id);
    assert_eq!(
        stored_transaction.transparent_outputs.len(),
        oracle.script_outputs.len() + oracle.post_quantum_outputs.len(),
        "output count of {transaction_id}"
    );
    for output in &oracle.post_quantum_outputs {
        let matching = stored_transaction
            .transparent_outputs
            .iter()
            .filter(|stored_output| stored_output.output_index == output.output_index)
            .collect::<Vec<_>>();
        let [stored_output] = matching.as_slice() else {
            return Err(format!(
                "output {} of {transaction_id} is not indexed once",
                output.output_index
            )
            .into());
        };
        assert_eq!(stored_output.value_zat, output.value_zat);
        assert_eq!(
            stored_output.lock,
            TransparentLock::PostQuantum {
                format: output.format,
                scheme: output.scheme,
                commitment: output.commitment,
            }
        );
    }
    Ok(oracle.post_quantum_outputs.len())
}

fn node_post_quantum_inputs(
    oracle: &Nu8TransactionOracle,
) -> TestResult<Vec<TransparentInputFact>> {
    oracle
        .post_quantum_inputs
        .iter()
        .enumerate()
        .map(|(index, outpoint)| -> TestResult<TransparentInputFact> {
            Ok(TransparentInputFact::new(u32::try_from(index)?, *outpoint))
        })
        .collect()
}

/// The served compact transaction with the ID the node reports in `oracle`.
fn served_transaction<'a>(
    served: &'a CompactBlock,
    oracle: &Nu8TransactionOracle,
) -> TestResult<&'a CompactTransaction> {
    Ok(served
        .transactions()
        .iter()
        .find(|transaction| transaction.transaction_id == oracle.transaction_id)
        .ok_or_else(|| {
            format!(
                "{} is not served",
                encode_rpc_transaction_id_hex(oracle.transaction_id)
            )
        })?)
}

/// Checks every transparent input and output of the served compact
/// transaction, script and post-quantum, against the node's.
fn assert_served_transparent_parts(
    served: &CompactBlock,
    oracle: &Nu8TransactionOracle,
) -> TestResult {
    let transaction_id = encode_rpc_transaction_id_hex(oracle.transaction_id);
    let compact = &served_transaction(served, oracle)?.data;
    let spent_outpoints = |inputs: &[CompactTransparentInput]| {
        inputs
            .iter()
            .map(|input| {
                TransparentOutPoint::new(input.previous_transaction_id, input.previous_output_index)
            })
            .collect::<Vec<_>>()
    };
    if !oracle.is_coinbase {
        assert_eq!(
            spent_outpoints(&compact.transparent_inputs),
            oracle.script_inputs,
            "served script inputs of {transaction_id}"
        );
    }
    assert_eq!(
        spent_outpoints(&compact.post_quantum_inputs),
        oracle.post_quantum_inputs,
        "served post-quantum inputs of {transaction_id}"
    );
    assert_eq!(
        oracle.script_pub_keys.len(),
        oracle.script_outputs.len(),
        "node script outputs of {transaction_id}"
    );
    assert_eq!(
        compact
            .transparent_outputs
            .iter()
            .map(|output| (output.value_zat, output.script_pub_key.as_slice()))
            .collect::<Vec<_>>(),
        oracle
            .script_outputs
            .iter()
            .zip(&oracle.script_pub_keys)
            .map(|((_, value_zat), script_pub_key)| (*value_zat, script_pub_key.as_slice()))
            .collect::<Vec<_>>(),
        "served script outputs of {transaction_id}"
    );
    assert_eq!(
        compact
            .post_quantum_outputs
            .iter()
            .map(|output| {
                (
                    output.value_zat,
                    output.format,
                    output.scheme,
                    output.commitment,
                )
            })
            .collect::<Vec<_>>(),
        oracle
            .post_quantum_outputs
            .iter()
            .map(|output| {
                (
                    output.value_zat,
                    output.format,
                    output.scheme,
                    output.commitment,
                )
            })
            .collect::<Vec<_>>(),
        "served post-quantum outputs of {transaction_id}"
    );
    Ok(())
}

/// Checks the served Ironwood actions of every fixture transaction that has
/// them against its wire bytes, because the node's answers do not list them.
fn assert_served_ironwood_actions(chain: &Nu8Chain, store: &RocksDbCanonicalStore) -> TestResult {
    for height in 127..=129 {
        let raw_transaction = chain
            .fixture
            .transaction_bytes(BlockHeight::new(height), 1)?;
        let wire = TransactionBytes::read(raw_transaction.as_slice())?;
        let wire_actions = wire
            .body()
            .as_v7()
            .and_then(|body| body.ironwood())
            .ok_or("the fixture transaction has no Ironwood bundle")?
            .actions()
            .iter()
            .map(|action| {
                Ok(CompactShieldedAction {
                    nullifier: *action.nullifier(),
                    commitment: *action.cmx(),
                    ephemeral_key: *action.ephemeral_key(),
                    ciphertext: action
                        .enc_ciphertext()
                        .first_chunk()
                        .copied()
                        .ok_or("a note ciphertext is shorter than its compact prefix")?,
                })
            })
            .collect::<TestResult<Vec<_>>>()?;
        assert_ne!(wire_actions, Vec::<CompactShieldedAction>::new());
        let served = served_compact_block(store, height)?;
        assert_eq!(
            served
                .transactions()
                .get(1)
                .ok_or("the Ironwood transaction is not served")?
                .data
                .ironwood_actions,
            wire_actions,
            "served Ironwood actions at height {height}"
        );
    }
    Ok(())
}

fn assert_post_quantum_outputs_and_spends(
    chain: &Nu8Chain,
    store: &RocksDbCanonicalStore,
    stored: &BTreeMap<u32, CanonicalBlockFacts>,
) -> TestResult {
    let mut post_quantum_outputs = 0_usize;
    let mut post_quantum_inputs = 0_usize;
    let mut post_quantum_only_transactions = 0_usize;
    for height in chain.blocks.keys() {
        let facts = stored
            .get(&height.value())
            .ok_or_else(|| format!("no stored facts at height {}", height.value()))?;
        let served = served_compact_block(store, height.value())?;
        let oracles = chain.fixture.oracles(*height);
        assert_eq!(
            served
                .transactions()
                .iter()
                .map(|transaction| (transaction.index, transaction.transaction_id))
                .collect::<Vec<_>>(),
            (0_u64..)
                .zip(oracles.iter().map(|oracle| oracle.transaction_id))
                .collect::<Vec<_>>(),
            "served transactions at height {}",
            height.value()
        );
        for (position, oracle) in oracles.iter().enumerate() {
            let stored_transaction = facts.transactions.get(position).ok_or_else(|| {
                format!(
                    "no stored transaction {}",
                    encode_rpc_transaction_id_hex(oracle.transaction_id)
                )
            })?;
            post_quantum_outputs += assert_stored_post_quantum_outputs(stored_transaction, oracle)?;
            let expected_inputs = node_post_quantum_inputs(oracle)?;
            assert_eq!(stored_transaction.post_quantum_inputs, expected_inputs);
            post_quantum_inputs += expected_inputs.len();
            assert_served_transparent_parts(&served, oracle)?;
            post_quantum_only_transactions += usize::from(
                !oracle.is_coinbase
                    && oracle.script_inputs.is_empty()
                    && oracle.script_outputs.is_empty()
                    && !oracle.post_quantum_inputs.is_empty()
                    && !oracle.post_quantum_outputs.is_empty(),
            );
        }
    }
    assert_eq!((post_quantum_outputs, post_quantum_inputs), (14, 8));
    assert!(
        post_quantum_only_transactions > 0,
        "the chain has a transaction whose transparent parts are all post-quantum"
    );

    let spend = stored
        .get(&POST_QUANTUM_SPEND_HEIGHT)
        .and_then(|facts| facts.transactions.get(1))
        .ok_or("the post-quantum spend is not stored")?;
    let funding = stored
        .get(&(POST_QUANTUM_SPEND_HEIGHT - 1))
        .and_then(|facts| facts.transactions.get(1))
        .ok_or("the post-quantum funding is not stored")?;
    assert_eq!(
        spend.post_quantum_inputs,
        [TransparentInputFact::new(
            0,
            TransparentOutPoint::new(funding.public_facts.transaction_id, 1),
        )]
    );
    Ok(())
}

fn assert_version_7_fees(
    chain: &Nu8Chain,
    store: &RocksDbCanonicalStore,
    stored: &BTreeMap<u32, CanonicalBlockFacts>,
) -> TestResult {
    let mut paid_fees = Vec::new();
    let mut nsm_amounts = Vec::new();
    for height in chain.blocks.keys() {
        let facts = stored
            .get(&height.value())
            .ok_or_else(|| format!("no stored facts at height {}", height.value()))?;
        let served = served_compact_block(store, height.value())?;
        for (stored_transaction, oracle) in facts
            .transactions
            .iter()
            .zip(chain.fixture.oracles(*height))
        {
            if oracle.version != 7 {
                continue;
            }
            let transaction_id = encode_rpc_transaction_id_hex(oracle.transaction_id);
            let public_facts = &stored_transaction.public_facts;
            assert_eq!(
                public_facts.explicit_fee_zat, oracle.explicit_fee_zat,
                "stored fee of {transaction_id}"
            );
            assert_eq!(
                public_facts.zip233_amount_zat, oracle.zip233_amount_zat,
                "stored ZIP 233 NSM amount of {transaction_id}"
            );
            assert_eq!(
                served_transaction(&served, oracle)?.data.fee_zat,
                oracle.explicit_fee_zat,
                "served fee of {transaction_id}"
            );
            if let Some(fee_zat) = oracle.explicit_fee_zat {
                paid_fees.push((height.value(), fee_zat));
            }
            if let Some(zip233_amount_zat) = oracle.zip233_amount_zat {
                nsm_amounts.push((height.value(), zip233_amount_zat));
            }
        }
    }
    assert!(paid_fees.contains(&(111, 1_200)));
    assert!(paid_fees.contains(&(POST_QUANTUM_SPEND_HEIGHT, 21_200)));
    assert!(nsm_amounts.contains(&(133, 500_000)));
    Ok(())
}

#[tokio::test]
async fn post_quantum_spend_block_rolls_back_and_reapplies() -> TestResult {
    let chain = Nu8Chain::load()?;
    let spend_height = BlockHeight::new(POST_QUANTUM_SPEND_HEIGHT);
    let temporary = tempdir()?;
    let (store, source) = chain
        .published_store(spend_height, &temporary.path().join("canonical"))
        .await?;
    let original = chain
        .blocks
        .range(..=spend_height)
        .map(|(height, block)| (*height, block.clone()))
        .collect::<BTreeMap<_, _>>();
    let spend_block = original
        .get(&spend_height)
        .ok_or("the fixture has no spend block")?;
    let original_facts = stored_facts(&store)?
        .remove(&POST_QUANTUM_SPEND_HEIGHT)
        .ok_or("the spend block is not stored")?;
    assert_eq!(original_facts.transactions.len(), 2);

    let replacement = coinbase_only_nu8_block(spend_block)?;
    let mut fork = original.clone();
    fork.insert(spend_height, replacement.clone());
    source.replace_chain(
        fork.clone(),
        Nu8RegtestChain::tree_state_checkpoints_for(&fork, &chain.activations)?,
        spend_height,
    );
    let store = follow_source_once(store, &source, &chain.activations).await?;

    assert_eq!(
        store.event_fence().visible_tip(),
        BlockId::new(spend_height, replacement.hash)
    );
    let rolled_back = stored_facts(&store)?
        .remove(&POST_QUANTUM_SPEND_HEIGHT)
        .ok_or("the replacement block is not stored")?;
    assert_eq!(rolled_back.transactions.len(), 1);
    assert!(
        rolled_back
            .transactions
            .iter()
            .all(|transaction| transaction.post_quantum_inputs.is_empty())
    );
    assert_eq!(store.displaced_block_count()?, 1);
    let displaced = store
        .displaced_block_by_hash(spend_block.hash)?
        .ok_or("the spend block is not archived")?;
    assert_eq!(
        displaced.transaction_ids,
        original_facts
            .transactions
            .iter()
            .map(|transaction| transaction.public_facts.transaction_id)
            .collect::<Vec<_>>()
    );

    source.replace_chain(
        original.clone(),
        Nu8RegtestChain::tree_state_checkpoints_for(&original, &chain.activations)?,
        spend_height,
    );
    let store = follow_source_once(store, &source, &chain.activations).await?;

    assert_eq!(
        store.event_fence().visible_tip(),
        BlockId::new(spend_height, spend_block.hash)
    );
    assert_eq!(
        stored_facts(&store)?.remove(&POST_QUANTUM_SPEND_HEIGHT),
        Some(original_facts)
    );
    assert_eq!(store.displaced_block_count()?, 2);
    Ok(())
}

/// Publishes the fixture chain two blocks below NU8 activation and serves the
/// whole chain from a node whose upgrade table is `node_table`, so the writer
/// follows from there.
async fn source_below_nu8(
    chain: &Nu8Chain,
    node_table: NetworkUpgradeActivations,
    store_path: &Path,
) -> TestResult<(RocksDbCanonicalStore, RecordingParseableSource)> {
    let below = BlockHeight::new(NU8_ACTIVATION_HEIGHT.value() - 2);
    let (store, source) = chain.published_store(below, store_path).await?;
    assert_eq!(store.event_fence().visible_tip().height, below);
    source.serve_upgrade_schedule(node_table);
    source.replace_chain(
        chain.blocks.clone(),
        chain.fixture.tree_state_checkpoints()?,
        chain.tip_height()?,
    );
    source.clear_calls();
    Ok((store, source))
}

/// A writer whose admitted and node upgrade tables both activate NU8 follows
/// the fixture chain across the activation to its tip without holding,
/// because this build decodes NU8 and version 7 transactions.
#[tokio::test]
async fn the_writer_follows_across_the_nu8_activation_without_holding() -> TestResult {
    let chain = Nu8Chain::load()?;
    let tip = chain.tip_height()?;
    let temporary = tempdir()?;
    let (store, source) = source_below_nu8(
        &chain,
        (*chain.activations).clone(),
        &temporary.path().join("canonical"),
    )
    .await?;

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to(&source, &chain.activations, tip, (&readiness, &cancel));
    // A writer that held below NU8 would never reach the tip.
    let store = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        follow_canonical_tip(store, follower),
    )
    .await
    .map_err(|_| "the writer did not reach the fixture tip")??;

    let tip_block = chain
        .blocks
        .get(&tip)
        .ok_or("the fixture has no tip block")?;
    assert_eq!(
        store.event_fence().visible_tip(),
        BlockId::new(tip, tip_block.hash)
    );
    assert_eq!(readiness.writer_upgrade_park(), None);
    assert!(
        !matches!(
            readiness.runtime_readiness().report().cause,
            ReadinessCause::UpgradeNotDecodable { .. }
        ),
        "NU8 never holds the writer"
    );
    let calls = source.calls();
    for height in NU8_ACTIVATION_HEIGHT.value()..=tip.value() {
        assert!(
            calls.contains(&SourceCall::Block(BlockHeight::new(height))),
            "the follower reads block {height}"
        );
    }
    let stored = stored_facts(&store)?;
    let mut version_7_count = 0_usize;
    for (height, source_block) in chain.blocks.range(NU8_ACTIVATION_HEIGHT..) {
        let facts = stored
            .get(&height.value())
            .ok_or_else(|| format!("no stored facts at height {}", height.value()))?;
        assert_eq!(facts.block_header.block_hash, source_block.hash);
        for (stored_transaction, oracle) in facts
            .transactions
            .iter()
            .zip(chain.fixture.oracles(*height))
        {
            assert_eq!(
                stored_transaction.public_facts.transaction_id,
                oracle.transaction_id
            );
            assert_eq!(
                stored_transaction.post_quantum_inputs,
                node_post_quantum_inputs(oracle)?
            );
            version_7_count += usize::from(oracle.version == 7);
        }
    }
    assert!(
        version_7_count > 0,
        "the followed blocks hold version 7 transactions"
    );
    Ok(())
}

/// An unregistered bundle in the first NU8 block holds the writer on the last
/// block below the activation.
///
/// The writer neither stops nor admits a block whose transaction IDs it cannot
/// compute. Once the node serves a block there that
/// this build decodes, the same writer follows the chain to its tip.
#[tokio::test(start_paused = true)]
async fn an_unregistered_bundle_at_the_nu8_activation_holds_the_writer_until_it_decodes()
-> TestResult {
    let chain = Nu8Chain::load()?;
    let tip = chain.tip_height()?;
    let temporary = tempdir()?;
    let (store, source) = source_below_nu8(
        &chain,
        (*chain.activations).clone(),
        &temporary.path().join("canonical"),
    )
    .await?;
    let checkpoints = chain.fixture.tree_state_checkpoints()?;
    let mut undecodable = chain.blocks.clone();
    undecodable.insert(
        NU8_ACTIVATION_HEIGHT,
        chain
            .fixture
            .with_extra_coinbase_bundle(NU8_ACTIVATION_HEIGHT, 7)?,
    );
    source.replace_chain(undecodable, checkpoints.clone(), tip);

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to(&source, &chain.activations, tip, (&readiness, &cancel));
    let drive = async {
        let held = report_once(&readiness, |cause| {
            matches!(cause, ReadinessCause::UpgradeNotDecodable { .. })
        })
        .await?;
        source.replace_chain(chain.blocks.clone(), checkpoints.clone(), tip);
        report_after_recheck(&readiness, |cause| *cause == ReadinessCause::Ready).await?;
        TestResult::Ok(held)
    };
    // A writer that never holds or never resumes never reaches its target, so a
    // failed wait stops it and the test reports that failure.
    let drive = async {
        let held = drive.await;
        if held.is_err() {
            cancel.cancel();
        }
        held
    };
    let (held, writer_exit) = tokio::join!(drive, follow_canonical_tip(store, follower));
    let store = writer_exit?;
    let held = held?;

    assert_eq!(
        held.cause.upgrade_not_decodable_detail(),
        Some(UpgradeNotDecodableDetail {
            height: NU8_ACTIVATION_HEIGHT.value(),
            consensus_branch_id: NU8_BRANCH,
            transaction_version: Some(7),
        })
    );
    assert!(held.is_ready, "readers keep serving below the held block");
    assert_eq!(held.current_height, Some(NU8_ACTIVATION_HEIGHT.value() - 1));
    assert_eq!(readiness.writer_upgrade_park(), None);
    assert_eq!(
        store.event_fence().visible_tip(),
        BlockId::new(tip, chain.fixture.tip()?.hash)
    );
    assert_stored_transaction_facts(&chain, &stored_facts(&store)?)
}

/// A node table that activates, above NU8, a branch neither decoding library
/// knows holds the writer below that branch's activation: it commits the NU8
/// blocks below it and never reads the block at it.
#[tokio::test]
async fn an_unknown_branch_above_nu8_holds_the_writer_before_reading_its_activation_block()
-> TestResult {
    let chain = Nu8Chain::load()?;
    let tip = chain.tip_height()?;
    let unknown_height = BlockHeight::new(NU8_ACTIVATION_HEIGHT.value() + 5);
    let mut entries = chain.activations.activations().to_vec();
    entries.push(NetworkUpgradeActivation {
        branch_id: ConsensusBranchId::new(UNKNOWN_BRANCH),
        activation_height: unknown_height,
        name: "Unknown".to_owned(),
    });
    let node_table = NetworkUpgradeActivations::new(Network::ZcashRegtest, entries)?;
    let temporary = tempdir()?;
    let (store, source) =
        source_below_nu8(&chain, node_table, &temporary.path().join("canonical")).await?;

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to(&source, &chain.activations, tip, (&readiness, &cancel));
    let observe = async {
        let held = report_once(&readiness, |cause| {
            matches!(cause, ReadinessCause::UpgradeNotDecodable { .. })
        })
        .await;
        cancel.cancel();
        held
    };
    let (held, writer_exit) = tokio::join!(observe, follow_canonical_tip(store, follower));
    let held = held?;
    let store = writer_exit?;

    let park = UpgradeNotDecodableDetail {
        height: unknown_height.value(),
        consensus_branch_id: UNKNOWN_BRANCH,
        transaction_version: None,
    };
    assert_eq!(held.cause.upgrade_not_decodable_detail(), Some(park));
    assert_eq!(readiness.writer_upgrade_park(), Some(park));
    let below = BlockHeight::new(unknown_height.value() - 1);
    let below_block = chain
        .blocks
        .get(&below)
        .ok_or("the fixture has no block below the unknown branch")?;
    assert_eq!(
        store.event_fence().visible_tip(),
        BlockId::new(below, below_block.hash)
    );
    assert!(
        !source.calls().contains(&SourceCall::Block(unknown_height)),
        "a held writer never reads the block at the undecodable activation"
    );
    Ok(())
}
