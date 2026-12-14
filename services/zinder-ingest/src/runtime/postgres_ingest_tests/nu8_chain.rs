//! The PostgreSQL writer following the Zakura NU8 Regtest fixture chain.

use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use eyre::eyre;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use zinder_core::{
    BlockHeight, BlockId, CanonicalTransactionFacts, CommitmentTreeCheckpoint,
    CommitmentTreeFrontier, CommitmentTreeFrontiers, ConsensusBranchId, Network,
    NetworkUpgradeActivations, TransparentInputFact, TransparentLock,
    wire::encode_rpc_block_hash_hex,
};
use zinder_postgres::{PostgresCanonicalReader, PostgresReaderConfig, PostgresWriterConfig};
use zinder_runtime::{ComposedReadiness, Readiness, ReadinessCause};
use zinder_store::{CanonicalReorgPolicy, ChainEventStreamFamily};
use zinder_testkit::{
    JsonRpcTestServer, NU8_ACTIVATION_HEIGHT, Nu8RegtestChain, Nu8TransactionOracle, RpcReply,
    method,
};

use super::{
    drop_fixture_schema, fixture_writer_config, open_successor_writer, postgres_ingest_fixture,
    run_until,
};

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

fn pre_nu8_activations(chain: &Nu8RegtestChain) -> eyre::Result<Arc<NetworkUpgradeActivations>> {
    const NU8_BRANCH: u32 = 0x42E1_3092;
    let entries = chain
        .activations()
        .activations()
        .iter()
        .filter(|entry| entry.branch_id != ConsensusBranchId::new(NU8_BRANCH))
        .cloned()
        .collect::<Vec<_>>();
    Ok(Arc::new(NetworkUpgradeActivations::new(
        chain.activations().network(),
        entries,
    )?))
}

/// The PostgreSQL writer adopts a newly announced NU8 schedule at runtime.
///
/// Switching the node table within the 30-second cache window forces an
/// immediate refresh before commit, updates the verification watch channel,
/// crosses activation, and reopens cleanly on a successor writer.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_adopts_nu8_at_runtime_without_waiting_for_periodic_refresh()
-> eyre::Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let tip = chain.tip()?;
    let tip = BlockId::new(tip.height, tip.hash);
    let below_height = BlockHeight::new(NU8_ACTIVATION_HEIGHT.value() - 1);
    let below_block = chain
        .source_blocks()
        .get(&below_height)
        .ok_or_else(|| eyre!("missing block below NU8"))?;
    let below = BlockId::new(below_height, below_block.hash);
    let pre_nu8 = pre_nu8_activations(&chain)?;
    let state = Arc::new(Mutex::new((below, (*pre_nu8).clone())));
    let mut fixture = postgres_ingest_fixture(
        None,
        "nu8_runtime_adoption",
        CancellationToken::new(),
        nu8_node_dynamic(&chain, &state)?,
    )?;
    fixture.command_config.runtime_config.reorg_window_blocks = 3;
    let config = fixture_writer_config(&fixture)?;
    let reorg = CanonicalReorgPolicy::new(3)?;
    let writer_config =
        crate::runtime::canonical_writer_config(&fixture.command_config, Arc::clone(&pre_nu8));
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let mut writer = crate::writer::postgres_writer::admit_or_construct_postgres_writer(
        &fixture.nodes,
        pre_nu8.as_ref(),
        &writer_config,
        config.clone(),
        (&readiness, &fixture.cancel),
    )
    .await?;
    assert_eq!(writer.activation_schedule().revision(), 1);

    let mut follow_cfg = writer_config.follow;
    follow_cfg.target_height = Some(tip.height);
    let (epoch_tx, _epoch_rx) = tokio::sync::watch::channel(writer.visible_epoch());
    let (activations_tx, activations_rx) = tokio::sync::watch::channel(Arc::clone(&pre_nu8));
    let activations_tx = Arc::new(activations_tx);
    let drive_state = Arc::clone(&state);
    let drive_readiness = readiness.clone();
    let full_activations = chain.activations().clone();
    let drive = async move {
        while drive_readiness.runtime_readiness().report().cause != ReadinessCause::Ready {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // Switch the node schedule and advance across NU8 immediately without
        // waiting for the 30-second periodic refresh.
        *drive_state.lock() = (tip, full_activations);
        Ok::<_, eyre::Report>(())
    };
    let (driven, followed) = tokio::join!(
        drive,
        crate::writer::postgres_writer::follow_postgres_writer(
            &mut writer,
            &fixture.nodes,
            follow_cfg,
            (
                pre_nu8.as_ref(),
                Some(Arc::clone(&activations_tx)),
                &readiness,
                &fixture.cancel,
                &epoch_tx,
            ),
            crate::writer::postgres_writer::PostgresTipEvidence::new(&fixture.nodes).0,
        ),
    );
    driven?;
    followed?;

    assert_eq!(writer.event_fence().visible_tip(), tip);
    assert_eq!(writer.activation_schedule().revision(), 2);
    assert_eq!(
        writer.activation_schedule().activations(),
        chain.activations()
    );
    assert_eq!(activations_rx.borrow().as_ref(), chain.activations());
    writer.release_lease().await?;

    let successor = open_successor_writer(config.clone(), reorg, chain.activations()).await?;
    assert_eq!(successor.event_fence().visible_tip(), tip);
    assert_eq!(successor.activation_schedule().revision(), 2);
    successor.release_lease().await?;
    drop_fixture_schema(&config.pool).await
}

fn v4_coinbase_only_source_block(
    base_block: &zinder_source::SourceBlock,
) -> eyre::Result<zinder_source::SourceBlock> {
    use zebra_chain::{
        block::{Block, merkle::Root},
        serialization::{ZcashDeserialize as _, ZcashSerialize as _},
        transaction::Transaction,
    };

    let mut reader = base_block.raw_block_bytes.as_slice();
    let mut parsed = Block::zcash_deserialize(&mut reader)?;
    let coinbase = parsed
        .transactions
        .first()
        .ok_or_else(|| eyre!("base block has no coinbase"))?;
    let mut raw_tx = Vec::new();
    raw_tx.extend_from_slice(&0x8000_0004_u32.to_le_bytes());
    raw_tx.extend_from_slice(&0x892F_2085_u32.to_le_bytes());
    let coinbase_input = zebra_chain::transparent::Input::Coinbase {
        height: zebra_chain::block::Height(base_block.height.value()),
        data: vec![0],
        sequence: u32::MAX,
    };
    raw_tx.push(1);
    raw_tx.extend_from_slice(&coinbase_input.zcash_serialize_to_vec()?);
    raw_tx.push(1);
    raw_tx.extend_from_slice(
        &coinbase
            .outputs()
            .first()
            .ok_or_else(|| eyre!("coinbase has no output"))?
            .zcash_serialize_to_vec()?,
    );
    raw_tx.extend_from_slice(&[0; 4 + 4 + 8 + 3]);
    let v4_coinbase = Transaction::zcash_deserialize(&mut raw_tx.as_slice())?;
    parsed.transactions = vec![Arc::new(v4_coinbase)];
    let header = Arc::make_mut(&mut parsed.header);
    header.merkle_root = parsed.transactions.iter().collect::<Root>();
    Ok(zinder_source::SourceBlock::from_raw_block_bytes(
        Network::ZcashRegtest,
        base_block.height,
        parsed.zcash_serialize_to_vec()?,
    )?)
}

struct V4ActivationFixture {
    chain: Nu8RegtestChain,
    below: BlockId,
    v4_activation_id: BlockId,
    v4_blocks: BTreeMap<BlockHeight, zinder_source::SourceBlock>,
    v4_checkpoints: BTreeMap<BlockHeight, CommitmentTreeCheckpoint>,
}

fn build_v4_activation_fixture() -> eyre::Result<V4ActivationFixture> {
    let chain = Nu8RegtestChain::load()?;
    let below_height = BlockHeight::new(NU8_ACTIVATION_HEIGHT.value() - 1);
    let below_block = chain
        .source_blocks()
        .get(&below_height)
        .ok_or_else(|| eyre!("missing block below NU8"))?;
    let below = BlockId::new(below_height, below_block.hash);
    let base_activation = chain
        .source_blocks()
        .get(&NU8_ACTIVATION_HEIGHT)
        .ok_or_else(|| eyre!("missing NU8 activation block"))?;
    let v4_activation = v4_coinbase_only_source_block(base_activation)?;
    let v4_activation_id = BlockId::new(NU8_ACTIVATION_HEIGHT, v4_activation.hash);
    let mut v4_blocks = chain
        .source_blocks()
        .range(..NU8_ACTIVATION_HEIGHT)
        .map(|(height, block)| (*height, block.clone()))
        .collect::<BTreeMap<_, _>>();
    v4_blocks.insert(NU8_ACTIVATION_HEIGHT, v4_activation);
    let v4_checkpoints =
        Nu8RegtestChain::tree_state_checkpoints_for(&v4_blocks, chain.activations())?;
    Ok(V4ActivationFixture {
        chain,
        below,
        v4_activation_id,
        v4_blocks,
        v4_checkpoints,
    })
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_retries_failed_upgrade_refresh_before_v4_activation_block()
-> eyre::Result<()> {
    const NU8_BRANCH: u32 = 0x42E1_3092;

    let v4 = build_v4_activation_fixture()?;
    let pre_nu8 = pre_nu8_activations(&v4.chain)?;
    let state = Arc::new(Mutex::new((v4.below, (*pre_nu8).clone())));
    let fail_schedule_reads = Arc::new(AtomicUsize::new(0));
    let mut fixture = postgres_ingest_fixture(
        None,
        "nu8_v4_refresh_retry",
        CancellationToken::new(),
        nu8_node_dynamic_with_blocks(
            &v4.v4_blocks,
            &v4.v4_checkpoints,
            &state,
            Some(Arc::clone(&fail_schedule_reads)),
        )?,
    )?;
    fixture.command_config.runtime_config.reorg_window_blocks = 3;
    let config = fixture_writer_config(&fixture)?;
    let writer_config =
        crate::runtime::canonical_writer_config(&fixture.command_config, Arc::clone(&pre_nu8));
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let mut writer = crate::writer::postgres_writer::admit_or_construct_postgres_writer(
        &fixture.nodes,
        pre_nu8.as_ref(),
        &writer_config,
        config.clone(),
        (&readiness, &fixture.cancel),
    )
    .await?;

    let mut follow_cfg = writer_config.follow;
    follow_cfg.target_height = Some(NU8_ACTIVATION_HEIGHT);
    let (epoch_tx, _epoch_rx) = tokio::sync::watch::channel(writer.visible_epoch());
    let (activations_tx, activations_rx) = tokio::sync::watch::channel(Arc::clone(&pre_nu8));
    let activations_tx = Arc::new(activations_tx);
    let drive_state = Arc::clone(&state);
    let drive_readiness = readiness.clone();
    let drive_failures = Arc::clone(&fail_schedule_reads);
    let full_activations = v4.chain.activations().clone();
    let v4_activation_id = v4.v4_activation_id;
    let drive = async move {
        while drive_readiness.runtime_readiness().report().cause != ReadinessCause::Ready {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        drive_failures.store(2, Ordering::SeqCst);
        *drive_state.lock() = (v4_activation_id, full_activations);
        Ok::<_, eyre::Report>(())
    };
    let (driven, followed) = tokio::join!(
        drive,
        crate::writer::postgres_writer::follow_postgres_writer(
            &mut writer,
            &fixture.nodes,
            follow_cfg,
            (
                pre_nu8.as_ref(),
                Some(Arc::clone(&activations_tx)),
                &readiness,
                &fixture.cancel,
                &epoch_tx,
            ),
            crate::writer::postgres_writer::PostgresTipEvidence::new(&fixture.nodes).0,
        ),
    );
    driven?;
    followed?;

    assert_eq!(writer.event_fence().visible_tip(), v4.v4_activation_id);
    assert_eq!(writer.activation_schedule().revision(), 2);
    assert_eq!(activations_rx.borrow().as_ref(), v4.chain.activations());
    writer.release_lease().await?;
    assert_v4_activation_stored_with_branch(&config, NU8_BRANCH).await?;
    drop_fixture_schema(&config.pool).await
}

async fn assert_v4_activation_stored_with_branch(
    config: &PostgresWriterConfig,
    expected_branch: u32,
) -> eyre::Result<()> {
    let (reader, snapshot, _) = PostgresCanonicalReader::open(reader_config(config)).await?;
    let stored = snapshot
        .block_replay_facts_batch(&[NU8_ACTIVATION_HEIGHT])
        .await?;
    let facts = stored
        .into_iter()
        .next()
        .flatten()
        .ok_or_else(|| eyre!("missing stored NU8 activation block"))?;
    assert_eq!(facts.transactions.len(), 1);
    assert_eq!(
        facts.transactions[0].public_facts.consensus_branch_id,
        Some(ConsensusBranchId::new(expected_branch)),
        "v4 coinbase at NU8 activation must be decoded under the newly admitted NU8 schedule"
    );
    drop(snapshot);
    drop(reader);
    Ok(())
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
    let state = Arc::new(Mutex::new((tip, chain.activations().clone())));
    nu8_node_dynamic(chain, &state)
}

fn nu8_node_dynamic(
    chain: &Nu8RegtestChain,
    state: &Arc<Mutex<(BlockId, NetworkUpgradeActivations)>>,
) -> eyre::Result<JsonRpcTestServer> {
    let checkpoints = chain.tree_state_checkpoints()?;
    nu8_node_dynamic_with_blocks(chain.source_blocks(), &checkpoints, state, None)
}

fn nu8_node_dynamic_with_blocks(
    source_blocks: &BTreeMap<BlockHeight, zinder_source::SourceBlock>,
    source_checkpoints: &BTreeMap<BlockHeight, CommitmentTreeCheckpoint>,
    state: &Arc<Mutex<(BlockId, NetworkUpgradeActivations)>>,
    fail_schedule_reads: Option<Arc<AtomicUsize>>,
) -> eyre::Result<JsonRpcTestServer> {
    let genesis = BlockId::new(BlockHeight::new(0), Network::ZcashRegtest.genesis_hash());
    let mut blocks = HashMap::from([(
        "0".to_owned(),
        hex::encode(zinder_testkit::regtest_genesis_block_bytes()?),
    )]);
    let mut checkpoints = HashMap::new();
    let genesis_checkpoint =
        CommitmentTreeCheckpoint::new(genesis, 0, CommitmentTreeFrontiers::default());
    for checkpoint in
        std::iter::once(genesis_checkpoint).chain(source_checkpoints.values().cloned())
    {
        let payload = checkpoint_json(&checkpoint);
        checkpoints.insert(
            checkpoint.block_id.height.value().to_string(),
            payload.clone(),
        );
        checkpoints.insert(encode_rpc_block_hash_hex(checkpoint.block_id.hash), payload);
    }
    for (height, block) in source_blocks {
        let raw_block = hex::encode(&block.raw_block_bytes);
        blocks.insert(height.value().to_string(), raw_block.clone());
        blocks.insert(encode_rpc_block_hash_hex(block.hash), raw_block);
    }
    let tip_state = Arc::clone(state);
    let info_state = Arc::clone(state);
    JsonRpcTestServer::start([
        method("getbestblockheightandhash").reply_with(move |_| {
            let (tip, _) = tip_state.lock().clone();
            RpcReply::result(
                json!({"height": tip.height.value(), "hash": tip.hash.as_bytes().to_vec()}),
            )
        }),
        method("getblockchaininfo").reply_with(move |_| {
            if let Some(failures) = &fail_schedule_reads
                && failures
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |count| {
                        count.checked_sub(1)
                    })
                    .is_ok()
            {
                return RpcReply::error_with_code(
                    -32603,
                    "injected upgrade schedule refresh failure",
                );
            }
            let (tip, activations) = info_state.lock().clone();
            RpcReply::blockchain_info(
                json!({"pruned": false, "blocks": tip.height.value()}),
                &activations,
            )
            .unwrap_or_else(|error| RpcReply::error_with_code(-1, error.to_string()))
        }),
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
