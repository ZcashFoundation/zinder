//! The PostgreSQL writer following the Zakura NU8 Regtest fixture chain.

use std::{collections::HashMap, num::NonZeroU32, sync::Arc};

use eyre::eyre;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use zinder_canonical_facts::CanonicalTransactionFacts;
use zinder_core::{
    BlockHeight, BlockId, CommitmentTreeCheckpoint, CommitmentTreeFrontier,
    CommitmentTreeFrontiers, Network, TransparentInputFact, TransparentLock,
    wire::encode_rpc_block_hash_hex,
};
use zinder_postgres::{PostgresCanonicalReader, PostgresReaderConfig, PostgresWriterConfig};
use zinder_runtime::{ComposedReadiness, Readiness};
use zinder_store::{ChainEventStreamFamily, light_client_proofs::HistoryProofPlan};
use zinder_testkit::{
    JsonRpcTestServer, NU8_ACTIVATION_HEIGHT, Nu8RegtestChain, Nu8TransactionOracle, RpcReply,
    method,
};

use super::{drop_fixture_schema, fixture_writer_config, postgres_ingest_fixture, run_until};

/// The PostgreSQL writer stores the NU8 fixture chain's post-quantum coins
/// as the node reports them.
///
/// The writer builds the chain to the block below NU8, then follows every
/// NU8 block in its own commit. Each post-quantum output is stored at its
/// index after the script outputs, with the node's value, format, scheme,
/// and commitment, and each post-quantum input is stored in order.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_follows_the_nu8_chain_and_stores_its_post_quantum_coins()
-> eyre::Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let activations = Arc::new(chain.activations().clone());
    let tip = chain.tip()?;
    let tip = BlockId::new(tip.height, tip.hash);
    let mut fixture = postgres_ingest_fixture(
        None,
        "nu8_chain",
        CancellationToken::new(),
        nu8_node(&chain, tip)?,
    )?;
    assert_eq!(
        zinder_source::NodeSource::fetch_network_upgrade_activations(&fixture.nodes).await?,
        *chain.activations(),
        "the node advertises the fixture's upgrade table in its order"
    );
    // Construction builds to one reorg window below the node's tip, which
    // this window places just below NU8.
    fixture.command_config.runtime_config.reorg_window_blocks =
        tip.height.value() - (NU8_ACTIVATION_HEIGHT.value() - 1);
    let config = fixture_writer_config(&fixture)?;
    zinder_postgres::upgrade_canonical_schema(&config.pool, activations.network()).await?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    run_until(&fixture, &fixture.nodes, &activations, &readiness, || {
        visible_tip_is(&config, tip)
    })
    .await?;

    let (reader, snapshot, _) = PostgresCanonicalReader::open(reader_config(&config)).await?;
    let heights = (NU8_ACTIVATION_HEIGHT.value()..=tip.height.value())
        .map(BlockHeight::new)
        .collect::<Vec<_>>();
    let events = snapshot
        .wallet_chain_event_history(None, ChainEventStreamFamily::Visible, NonZeroU32::MAX)
        .await?;
    assert!(
        events
            .iter()
            .all(|envelope| envelope.event.is_chain_committed())
    );
    let baseline_tip = NU8_ACTIVATION_HEIGHT.value() - 1;
    assert_eq!(
        events
            .iter()
            .map(|envelope| envelope.chain_epoch.visible_tip_height.value())
            .collect::<Vec<_>>(),
        (baseline_tip..=tip.height.value()).collect::<Vec<_>>(),
        "the baseline ends below NU8, and each NU8 block is its own commit"
    );
    let stored = snapshot.block_replay_facts_batch(&heights).await?;
    let mut post_quantum_counts = (0, 0);
    for (height, facts) in heights.iter().zip(stored) {
        let facts = facts.ok_or_else(|| eyre!("no stored facts at {}", height.value()))?;
        let oracles = chain.oracles(*height);
        assert_eq!(facts.transactions.len(), oracles.len());
        for (transaction, oracle) in facts.transactions.iter().zip(oracles) {
            let (outputs, inputs) = assert_transaction_matches_node(transaction, oracle)?;
            post_quantum_counts.0 += outputs;
            post_quantum_counts.1 += inputs;
        }
    }
    assert_eq!(post_quantum_counts, (14, 8));
    drop(snapshot);
    drop(reader);
    drop_fixture_schema(&config.pool).await
}

/// With light-client proofs on, the PostgreSQL writer keeps every block's
/// consensus header and history row, whether construction or follow wrote
/// it.
///
/// The chain ends at the NU8 activation block, whose header commits to the
/// NU7 history tree. The fixture's later headers predate the v7 authorizing
/// digest, so a history-checking writer refuses them, as Zebra does.
/// Construction writes the blocks through height 100 and follow writes the
/// rest, so one proof covers leaves from both writer paths and three
/// upgrade epochs.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_keeps_light_client_proofs_through_construction_and_follow()
-> eyre::Result<()> {
    const CONSTRUCTED_TIP: u32 = 100;
    let chain = Nu8RegtestChain::load()?.truncated_at(NU8_ACTIVATION_HEIGHT)?;
    let activations = Arc::new(chain.activations().clone());
    let tip = chain.tip()?;
    let tip = BlockId::new(tip.height, tip.hash);
    let mut fixture = postgres_ingest_fixture(
        None,
        "nu8_proofs",
        CancellationToken::new(),
        nu8_node(&chain, tip)?,
    )?;
    fixture.command_config.runtime_config.reorg_window_blocks =
        tip.height.value() - CONSTRUCTED_TIP;
    fixture.command_config.runtime_config.light_client_proofs = true;
    let config = fixture_writer_config(&fixture)?;
    zinder_postgres::upgrade_canonical_schema(&config.pool, activations.network()).await?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    run_until(&fixture, &fixture.nodes, &activations, &readiness, || {
        visible_tip_is(&config, tip)
    })
    .await?;

    let (reader, snapshot, _) = PostgresCanonicalReader::open(reader_config(&config)).await?;
    assert!(snapshot.light_client_proofs());
    for height in (1..=tip.height.value()).map(BlockHeight::new) {
        let raw_block = chain
            .raw_block_bytes(height)
            .ok_or_else(|| eyre!("no fixture block at {}", height.value()))?;
        let (_, header) = snapshot
            .consensus_header_by_selector(zinder_core::BlockSelector::from_height(height))
            .await?
            .ok_or_else(|| eyre!("no consensus header at {}", height.value()))?;
        assert!(header.len() > 140, "height {}", height.value());
        assert_eq!(
            raw_block.get(..header.len()),
            Some(header.as_slice()),
            "height {}",
            height.value()
        );
    }

    // The fixture's headers carry unsolved Regtest work, which history
    // verification refuses, so this checks the assembled proof's shape and
    // headers. Each stored row already matched its block's header commitment.
    let leaves = [5, CONSTRUCTED_TIP - 1, CONSTRUCTED_TIP + 5].map(BlockHeight::new);
    let plan = HistoryProofPlan::new(&activations, tip, &leaves)?;
    let proof = Box::pin(snapshot.history_proof(&plan))
        .await?
        .ok_or_else(|| eyre!("no history proof under the tip"))?;
    assert_eq!(
        proof
            .epochs
            .iter()
            .map(|epoch| epoch.committing_height)
            .collect::<Vec<_>>(),
        plan.committing_heights()
    );
    assert_eq!(plan.committing_heights().last(), Some(&tip.height));
    for epoch in &proof.epochs {
        let height = epoch.committing_height;
        assert_eq!(
            chain
                .raw_block_bytes(height)
                .map(|raw| raw.get(..epoch.header.len())),
            Some(Some(epoch.header.as_slice())),
            "committing header at {}",
            height.value()
        );
    }
    let proven_heights = proof
        .epochs
        .iter()
        .flat_map(|epoch| epoch.paths.iter().map(|path| path.height))
        .collect::<std::collections::BTreeSet<_>>();
    assert!(leaves.iter().all(|leaf| proven_heights.contains(leaf)));
    drop(snapshot);
    drop(reader);
    drop_fixture_schema(&config.pool).await
}

/// Zakura's draft block 111 disagrees with Zebra's history commitment.
/// The failing append must leave the NU8 activation block readable.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_refuses_a_bad_light_client_commitment_before_publication()
-> eyre::Result<()> {
    let bad_height = NU8_ACTIVATION_HEIGHT
        .next()
        .ok_or_else(|| eyre!("no height after NU8"))?;
    let chain = Nu8RegtestChain::load()?.truncated_at(bad_height)?;
    let good_chain = chain.truncated_at(NU8_ACTIVATION_HEIGHT)?;
    let good_tip = good_chain.tip()?;
    let tip = chain.tip()?;
    let mut fixture = postgres_ingest_fixture(
        None,
        "nu8_proof_refusal",
        CancellationToken::new(),
        nu8_node(&chain, BlockId::new(tip.height, tip.hash))?,
    )?;
    fixture.command_config.runtime_config.reorg_window_blocks = 11;
    fixture.command_config.runtime_config.light_client_proofs = true;
    let config = fixture_writer_config(&fixture)?;
    zinder_postgres::upgrade_canonical_schema(&config.pool, chain.activations().network()).await?;
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        Box::pin(fixture.run(Arc::new(chain.activations().clone()))),
    )
    .await?;
    let error = result
        .err()
        .ok_or_else(|| eyre!("accepted a bad history commitment"))?;
    assert!(
        matches!(
            error.downcast_ref::<crate::CanonicalWriterError>(),
            Some(
                crate::CanonicalWriterError::PostgresStore(
                    zinder_postgres::PostgresStoreError::InvalidRequest { reason }
                ) | crate::CanonicalWriterError::Follow(crate::CanonicalFollowError::PostgresStore(
                    zinder_postgres::PostgresStoreError::InvalidRequest { reason }
                ))
            ) if reason.contains("block 111") && reason.contains("history commitment")
        ),
        "{error:#}"
    );
    assert!(visible_tip_is(&config, BlockId::new(good_tip.height, good_tip.hash)).await?);
    drop_fixture_schema(&config.pool).await
}

/// Checks one stored transaction against the node's answer, and returns
/// how many post-quantum outputs and inputs it holds.
fn assert_transaction_matches_node(
    transaction: &CanonicalTransactionFacts,
    oracle: &Nu8TransactionOracle,
) -> eyre::Result<(usize, usize)> {
    assert_eq!(
        transaction.public_facts.transaction_id,
        oracle.transaction_id
    );
    assert_eq!(
        transaction.public_facts.explicit_fee_zat,
        oracle.explicit_fee_zat
    );
    let script_outputs = transaction
        .transparent_outputs
        .iter()
        .filter(|output| matches!(output.lock, TransparentLock::Script { .. }))
        .map(|output| (output.output_index, output.value_zat))
        .collect::<Vec<_>>();
    assert_eq!(script_outputs, oracle.script_outputs);
    let post_quantum_outputs = transaction
        .transparent_outputs
        .iter()
        .filter(|output| matches!(output.lock, TransparentLock::PostQuantum { .. }))
        .map(|output| (output.output_index, output.value_zat, output.lock.clone()))
        .collect::<Vec<_>>();
    let node_post_quantum_outputs = oracle
        .post_quantum_outputs
        .iter()
        .map(|output| {
            (
                output.output_index,
                output.value_zat,
                TransparentLock::PostQuantum {
                    format: output.format,
                    scheme: output.scheme,
                    commitment: output.commitment,
                },
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(post_quantum_outputs, node_post_quantum_outputs);
    let node_post_quantum_inputs = oracle
        .post_quantum_inputs
        .iter()
        .zip(0..)
        .map(|(outpoint, input_index)| TransparentInputFact::new(input_index, *outpoint))
        .collect::<Vec<_>>();
    if node_post_quantum_inputs.len() != oracle.post_quantum_inputs.len() {
        return Err(eyre!("the node lists an input without its outpoint"));
    }
    assert_eq!(transaction.post_quantum_inputs, node_post_quantum_inputs);
    Ok((
        post_quantum_outputs.len(),
        transaction.post_quantum_inputs.len(),
    ))
}

/// Whether the store is ready with `tip` as its visible tip.
async fn visible_tip_is(config: &PostgresWriterConfig, tip: BlockId) -> eyre::Result<bool> {
    if !zinder_postgres::probe_ready_store(&config.pool, Network::ZcashRegtest).await? {
        return Ok(false);
    }
    let (_reader, snapshot, _) = PostgresCanonicalReader::open(reader_config(config)).await?;
    let epoch = snapshot.chain_epoch();
    Ok(BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash) == tip)
}

pub(super) fn reader_config(config: &PostgresWriterConfig) -> PostgresReaderConfig {
    PostgresReaderConfig::new(
        config.pool.clone(),
        Arc::clone(&config.blob_store),
        Network::ZcashRegtest,
    )
}

/// A node whose best chain is the fixture chain up to `tip`, answering
/// blocks and tree states by height and by hash.
pub(super) fn nu8_node(chain: &Nu8RegtestChain, tip: BlockId) -> eyre::Result<JsonRpcTestServer> {
    let genesis = BlockId::new(BlockHeight::new(0), Network::ZcashRegtest.genesis_hash());
    let mut blocks = HashMap::from([(
        "0".to_owned(),
        hex::encode(zinder_testkit::regtest_genesis_block_bytes()?),
    )]);
    let mut checkpoints = HashMap::new();
    let genesis_checkpoint =
        CommitmentTreeCheckpoint::new(genesis, 0, CommitmentTreeFrontiers::default());
    for checkpoint in
        std::iter::once(genesis_checkpoint).chain(chain.tree_state_checkpoints()?.into_values())
    {
        let payload = checkpoint_json(&checkpoint);
        checkpoints.insert(
            checkpoint.block_id.height.value().to_string(),
            payload.clone(),
        );
        checkpoints.insert(encode_rpc_block_hash_hex(checkpoint.block_id.hash), payload);
    }
    for (height, block) in chain.source_blocks() {
        let raw_block = hex::encode(&block.raw_block_bytes);
        blocks.insert(height.value().to_string(), raw_block.clone());
        blocks.insert(encode_rpc_block_hash_hex(block.hash), raw_block);
    }
    let tip_json = json!({"height": tip.height.value(), "hash": tip.hash.as_bytes().to_vec()});
    let blockchain_info = RpcReply::blockchain_info(
        json!({"pruned": false, "blocks": tip.height.value()}),
        chain.activations(),
    )?;
    JsonRpcTestServer::start([
        method("getbestblockheightandhash").reply_with(move |_| RpcReply::result(tip_json.clone())),
        method("getblockchaininfo").reply_with(move |_| blockchain_info.clone()),
        method("getblock")
            .reply_with(move |params| keyed_reply(&blocks, params, |raw_block| json!(raw_block))),
        method("z_gettreestate")
            .reply_with(move |params| keyed_reply(&checkpoints, params, Clone::clone)),
    ])
}

/// Answers the entry keyed by the call's first parameter, or the node's
/// not-found error.
fn keyed_reply<Entry>(
    entries: &HashMap<String, Entry>,
    params: &Value,
    encode: impl Fn(&Entry) -> Value,
) -> RpcReply {
    let key = params.get(0).and_then(Value::as_str).unwrap_or_default();
    entries.get(key).map_or_else(
        || RpcReply::error_with_code(-8, "block height out of range"),
        |entry| RpcReply::result(encode(entry)),
    )
}

fn checkpoint_json(checkpoint: &CommitmentTreeCheckpoint) -> Value {
    json!({
        "height": checkpoint.block_id.height.value(),
        "hash": encode_rpc_block_hash_hex(checkpoint.block_id.hash),
        "time": checkpoint.block_time_seconds,
        "sapling": frontier_json(checkpoint.frontiers.sapling()),
        "orchard": frontier_json(checkpoint.frontiers.orchard()),
        "ironwood": frontier_json(checkpoint.frontiers.ironwood()),
    })
}

fn frontier_json(frontier: Option<&CommitmentTreeFrontier>) -> Value {
    frontier.map_or_else(
        || json!({"commitments": {}}),
        |frontier| {
            json!({
                "commitments": {
                    "finalRoot": hex::encode(frontier.final_root().as_bytes()),
                    "finalState": hex::encode(frontier.final_state_bytes()),
                }
            })
        },
    )
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn ingest_resumes_after_losing_a_durable_append_acknowledgement() -> eyre::Result<()> {
    use std::time::Duration;

    use tokio::time::timeout;
    use zinder_testkit::postgres::CommitProxy;

    let chain = Nu8RegtestChain::load()?.truncated_at(BlockHeight::new(4))?;
    let activations = Arc::new(chain.activations().clone());
    let tip = chain.tip()?;
    let tip = BlockId::new(tip.height, tip.hash);
    let mut fixture = postgres_ingest_fixture(
        Some(2),
        "lost_append",
        CancellationToken::new(),
        nu8_node(&chain, tip)?,
    )?;
    fixture.command_config.runtime_config.reorg_window_blocks = 2;
    let config = fixture_writer_config(&fixture)?;
    zinder_postgres::upgrade_canonical_schema(&config.pool, activations.network()).await?;
    let deadline = Duration::from_secs(15);
    timeout(deadline, Box::pin(fixture.run(Arc::clone(&activations)))).await??;
    mark_height_three_append(&config).await?;

    let proxy = CommitProxy::start(&config.pool.database_url).await?;
    let runtime = &mut fixture.command_config.runtime_config;
    runtime
        .postgres_writer
        .as_mut()
        .ok_or_else(|| eyre!("missing fixture writer"))?
        .database_url = proxy.writer_url();
    runtime.run_overrides.target_height = Some(tip.height);
    let committed = proxy.disconnect_on_commit_after_notice(APPEND_NOTICE);
    let mut run = Box::pin(fixture.run(activations));
    tokio::select! {
        outcome = &mut run => return Err(eyre!("writer ended before the disconnect: {outcome:?}")),
        signal = timeout(deadline, committed) => signal??,
    }

    // Keep ingest paused while an independent reader confirms what survived the disconnect.
    let (reader, snapshot, before) = PostgresCanonicalReader::open(reader_config(&config)).await?;
    let original_term = before
        .lease_term
        .ok_or_else(|| eyre!("missing writer lease"))?;
    let third = snapshot.chain_epoch();
    assert_eq!(third.visible_tip_height.value(), 3);
    drop(snapshot);
    drop(reader);
    timeout(deadline, run).await??;

    let (reader, snapshot, after) = PostgresCanonicalReader::open(reader_config(&config)).await?;
    assert_eq!(after.lease_term, Some(original_term + 1));
    assert_eq!(snapshot.chain_epoch().visible_tip_hash, tip.hash);
    let events = snapshot
        .wallet_chain_event_history(None, ChainEventStreamFamily::Visible, NonZeroU32::MAX)
        .await?;
    assert_eq!(
        events
            .iter()
            .map(|event| (
                event.event_sequence,
                event.chain_epoch.id.value(),
                event.chain_epoch.visible_tip_height.value(),
            ))
            .collect::<Vec<_>>(),
        [(1, 1, 2), (2, 2, 3), (3, 3, 4)]
    );
    assert_eq!(events[1].chain_epoch, third);
    assert!(events.iter().all(|event| event.event.is_chain_committed()));
    drop(snapshot);
    drop(reader);
    drop_fixture_schema(&config.pool).await
}

const APPEND_NOTICE: &str = "zinder_test_append_height_three";

async fn mark_height_three_append(config: &PostgresWriterConfig) -> eyre::Result<()> {
    use secrecy::ExposeSecret as _;

    let (client, connection) = tokio_postgres::connect(
        config.pool.database_url.expose_secret(),
        tokio_postgres::NoTls,
    )
    .await?;
    let driver = tokio::spawn(connection);
    let schema = &config.pool.schema_name;
    client
        .batch_execute(&format!(
            "CREATE FUNCTION {schema}.mark_append() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             RAISE NOTICE '{APPEND_NOTICE}';
             RETURN NEW;
         END $$;
         CREATE TRIGGER mark_append AFTER INSERT ON {schema}.chain_epoch
             FOR EACH ROW WHEN (NEW.visible_tip_height = 3)
             EXECUTE FUNCTION {schema}.mark_append();"
        ))
        .await?;
    driver.abort();
    Ok(())
}
