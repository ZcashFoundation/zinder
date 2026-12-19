use std::{num::NonZeroU32, path::Path, sync::Arc, time::Duration};

use eyre::{Result, ensure, eyre};
use secrecy::ExposeSecret as _;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use zinder_core::{
    BlockHeight, BlockId, Network, NetworkUpgradeActivations, SUBTREE_LEAF_COUNT, ShieldedProtocol,
    SubtreeRootIndex,
    wire::{encode_internal_block_hash, encode_rpc_block_hash_hex},
};
use zinder_ingest::{
    CanonicalConstructionConfig, CanonicalFollowConfig, CanonicalPipelineLimits,
    CanonicalWriterConfig, DEFAULT_MAX_REPLACEMENT_BYTES, admit_canonical_store,
    follow_admitted_canonical_store,
};
use zinder_proto::compat::lightwalletd;
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};
use zinder_runtime::{ComposedReadiness, Readiness};
use zinder_source::{NodeAuth, NodeSource as _, SourceSubtreeRoot, ZebraJsonRpcSource};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreRequirements, DEFAULT_REORG_WINDOW_BLOCKS,
    RawBlobRetention, RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbResourceBudget,
};
use zinder_testkit::{
    OrchardTestKey, TransparentTestKey,
    live::{LiveTestEnv, optional_env, require_live_for},
    regtest_unified_address,
};
use zinder_wallet_rocksdb::{
    RocksDbWalletBuildOptions, RocksDbWalletSecondary, build_wallet_from_canonical,
};

use crate::integration::lightwalletd_grpc::canonical_range::reorg_contract::{
    HeldRange, ReorgEndpoint,
};

const SEGMENT_END: u32 = 4_096;
const FIRST_SHIELDED_SEGMENT: &str = "segments/shielded/0000000001-0000004096.zshrng01";
const NETWORK: Network = Network::ZcashRegtest;

const SHIELDED_MINER: &str = "uregtest1efxggx6lduhm2fx5lnrhxv7h7kpztlpa3ahf3n4w0q0zj5epj4av9xjq6ljsja3xk8z7rzd067kc7mgpy9448rdfzpfjz5gq389zdmpgnk6rp4ykk0xk6cmqw6zqcrnmsuaxv3yzsvcwsd4gagtalh0uzrdvy03nhmltjz2eu0232qlcs0zvxuqyut73yucd9gy5jaudnyt7yqhgpqv";

fn publication(
    config: &CanonicalWriterConfig,
    store: &RocksDbCanonicalStore,
    path: &Path,
) -> Result<WalletServingQuery<()>> {
    std::fs::create_dir(path)?;
    let resource_budget = RocksDbResourceBudget::for_local_tests();
    let wallet_path = path.join("wallet");
    drop(build_wallet_from_canonical(
        store,
        &wallet_path,
        RocksDbWalletBuildOptions {
            supported_reorg_depth: config.reorg_window_blocks,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?);
    let wallet = RocksDbWalletSecondary::open_ready(
        wallet_path,
        path.join("wallet-reader"),
        NETWORK,
        resource_budget,
    )?;
    let canonical = RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
        &config.storage_path,
        path.join("canonical-reader"),
        NETWORK,
        CanonicalStoreRequirements::for_blob_retention(config.raw_blob_retention),
        CanonicalReorgPolicy::new(config.reorg_window_blocks)?,
        resource_budget,
    )?;
    let pair = WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?;
    Ok(WalletServingQuery::from_serving_pair_slot(
        WalletServingPairSlot::new(Arc::new(pair)),
    ))
}

fn writer_config(
    env: &LiveTestEnv,
    path: &Path,
    activations: Arc<NetworkUpgradeActivations>,
) -> CanonicalWriterConfig {
    CanonicalWriterConfig {
        storage_path: path.to_path_buf(),
        resource_budget: RocksDbResourceBudget::for_local_tests(),
        construction: CanonicalConstructionConfig {
            request_timeout: env.target.request_timeout,
            pipeline_limits: CanonicalPipelineLimits::resolve(
                None,
                NonZeroU32::MIN,
                env.target.max_response_bytes,
            ),
            network_upgrade_activations: activations,
        },
        checkpoint_height: None,
        raw_blob_retention: RawBlobRetention::None,
        light_client_proofs: false,
        reorg_window_blocks: DEFAULT_REORG_WINDOW_BLOCKS,
        tree_state_checkpoint_selection: None,
        follow: CanonicalFollowConfig {
            request_timeout: env.target.request_timeout,
            poll_interval: Duration::from_millis(50),
            lag_threshold_blocks: 1,
            target_height: None,
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes: DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
    }
}

async fn mutate_node(env: &LiveTestEnv, method: &str, params: Value) -> Result<()> {
    let request = reqwest::Client::builder()
        .timeout(env.target.request_timeout)
        .build()?
        .post(env.target.json_rpc_addr.as_str())
        .header("content-type", "application/json")
        .body(json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string());
    let request = match &env.target.node_auth {
        NodeAuth::None => request,
        NodeAuth::Basic { username, password } => {
            request.basic_auth(username, Some(password.expose_secret()))
        }
        NodeAuth::Cookie(cookie) => {
            let credentials = cookie.read_credentials()?;
            let (username, password) = credentials
                .expose_secret()
                .split_once(':')
                .ok_or_else(|| eyre!("invalid RPC cookie format"))?;
            request.basic_auth(username, Some(password))
        }
    };
    let response = request.send().await?;
    let http_status = response.status();
    let reply: Value = serde_json::from_slice(&response.bytes().await?)?;
    ensure!(
        http_status.is_success() && reply.get("result").is_some() && reply["error"].is_null(),
        "{method} failed with HTTP {http_status} and RPC code {}",
        reply["error"]["code"],
    );
    Ok(())
}

async fn replace_tip(
    env: &LiveTestEnv,
    source: &ZebraJsonRpcSource,
    original: BlockId,
) -> Result<BlockId> {
    mutate_node(
        env,
        "invalidateblock",
        json!([encode_rpc_block_hash_hex(original.hash)]),
    )
    .await?;
    let miner = regtest_unified_address(
        &TransparentTestKey::from_seed(&[89; 32])?,
        &OrchardTestKey::from_seed(&[89; 32])?,
    )?;
    mutate_node(env, "generatetoaddress", json!([2, miner])).await?;
    let replacement = source.tip_id().await?;
    assert_eq!(replacement.height.value(), original.height.value() + 1);
    assert_ne!(
        source.fetch_block_hash(original.height).await?,
        original.hash
    );
    Ok(replacement)
}

async fn completing_root(
    source: &ZebraJsonRpcSource,
    block: BlockId,
    index: SubtreeRootIndex,
) -> Result<SourceSubtreeRoot> {
    let roots = source
        .fetch_subtree_roots(ShieldedProtocol::Ironwood, index, NonZeroU32::MIN)
        .await?;
    let root = roots
        .subtree_roots
        .into_iter()
        .next()
        .ok_or_else(|| eyre!("node did not complete Ironwood subtree {}", index.value()))?;
    assert_eq!(root.completing_block_height, block.height);
    Ok(root)
}

async fn exercise_replacement(
    env: &LiveTestEnv,
    source: &ZebraJsonRpcSource,
    mut config: CanonicalWriterConfig,
    original: BlockId,
    old_root: &SourceSubtreeRoot,
) -> Result<()> {
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let activations = Arc::clone(&config.construction.network_upgrade_activations);
    let store = admit_canonical_store(source, activations, &config, &readiness, &cancel).await?;
    config.follow.target_height = Some(original.height);
    let store = follow_admitted_canonical_store(
        store,
        source,
        config.follow.clone(),
        &readiness,
        &cancel,
        None,
    )
    .await?;
    assert_eq!(store.event_fence().visible_tip(), original);
    assert!(config.storage_path.join(FIRST_SHIELDED_SEGMENT).is_file());

    let paths = tempfile::tempdir()?;
    let mut endpoint =
        ReorgEndpoint::start(publication(&config, &store, &paths.path().join("before"))?).await?;
    let index = old_root.subtree_index;
    let pool = lightwalletd::ShieldedProtocol::Ironwood;
    let old_tree = endpoint
        .tree_and_subtree(original, pool, index, old_root.root_hash)
        .await?;
    let last = original.height.value();
    let mut streams = Vec::new();
    for first in [SEGMENT_END - 999, last - 1_000] {
        let held = endpoint.hold_range(first, last).await?;
        let prefix_tip = held
            .prefix
            .last()
            .ok_or_else(|| eyre!("missing first chunk"))?;
        let height = BlockHeight::new(u32::try_from(prefix_tip.height)?);
        let expected = source.fetch_block_hash(height).await?;
        assert_eq!(prefix_tip.hash, encode_internal_block_hash(expected));
        streams.push((first, held));
    }

    let replacement = replace_tip(env, source, original).await?;
    let replacement_block = BlockId::new(
        original.height,
        source.fetch_block_hash(original.height).await?,
    );
    let new_root = completing_root(source, replacement_block, index).await?;
    assert_ne!(new_root.root_hash, old_root.root_hash);
    config.follow.target_height = Some(replacement.height);
    let store = follow_admitted_canonical_store(
        store,
        source,
        config.follow.clone(),
        &readiness,
        &cancel,
        None,
    )
    .await?;
    assert_eq!(store.event_fence().visible_tip(), replacement);
    endpoint.publish(publication(&config, &store, &paths.path().join("after"))?);
    let new_tree = endpoint
        .tree_and_subtree(replacement_block, pool, index, new_root.root_hash)
        .await?;
    assert_ne!(new_tree.ironwood_tree, old_tree.ironwood_tree);

    finish_ranges(&endpoint, streams, replacement_block).await
}

async fn finish_ranges(
    endpoint: &ReorgEndpoint,
    streams: Vec<(u32, HeldRange)>,
    replacement_block: BlockId,
) -> Result<()> {
    let last = replacement_block.height.value();
    for (first, held) in streams {
        let blocks = endpoint.finish(held).await?;
        assert_eq!(blocks.len(), usize::try_from(last - first + 1)?);
        for (height, block) in (first..=last).zip(&blocks) {
            assert_eq!(block.height, u64::from(height));
        }
        for pair in blocks.windows(2) {
            assert_eq!(pair[0].hash, pair[1].prev_hash);
        }
        assert_eq!(
            blocks.last().map(|block| block.hash.as_slice()),
            Some(encode_internal_block_hash(replacement_block.hash).as_slice())
        );
    }
    Ok(())
}

/// Set `ZINDER_TEST_RANGE_REORG=1` on a disposable node past height 5,096
/// whose Ironwood tree is one leaf short of a subtree boundary.
#[tokio::test]
#[ignore = "live test; see CLAUDE.md §Live Node Tests"]
async fn tree_range_and_subtree_answers_follow_a_node_replacement() -> Result<()> {
    let Some(env) = require_live_for(&[NETWORK])? else {
        return Ok(());
    };
    if optional_env("ZINDER_TEST_RANGE_REORG")?.as_deref() != Some("1") {
        return Ok(());
    }
    let source = ZebraJsonRpcSource::from_node_target(&env.target)?;
    let seed_tip = source.tip_id().await?;
    ensure!(
        seed_tip.height.value() > SEGMENT_END + DEFAULT_REORG_WINDOW_BLOCKS,
        "mine past height 5,096"
    );
    let activations = Arc::new(source.fetch_network_upgrade_activations().await?);
    let seed = source
        .fetch_chain_checkpoint_for_block(seed_tip, &activations)
        .await?;
    let leaves = seed.frontiers.tip_metadata().ironwood_commitment_tree_size;
    ensure!(
        leaves % SUBTREE_LEAF_COUNT == SUBTREE_LEAF_COUNT - 1,
        "prepare the disposable node with an Ironwood tree one leaf short of completion"
    );
    let index = SubtreeRootIndex::new(leaves / SUBTREE_LEAF_COUNT);
    mutate_node(&env, "generatetoaddress", json!([1, SHIELDED_MINER])).await?;
    let original = source.tip_id().await?;
    let old_root = completing_root(&source, original, index).await?;
    let paths = tempfile::tempdir()?;
    let config = writer_config(&env, &paths.path().join("canonical"), activations);
    Box::pin(exercise_replacement(
        &env, &source, config, original, &old_root,
    ))
    .await
}
