use std::{num::NonZeroU32, path::Path, sync::Arc, time::Duration};

use eyre::{Result, ensure, eyre};
use secrecy::ExposeSecret as _;
use serde_json::{Value, json};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, Server};
use zebra_chain::{parameters::NetworkKind, transparent::Address};
use zinder_compat_lightwalletd::{CanonicalReaderSlot, LightwalletdGrpcAdapter};
use zinder_core::{
    BlockHeight, BlockId, Network, NetworkUpgradeActivations,
    wire::{encode_internal_block_hash, encode_rpc_block_hash_bytes, encode_rpc_block_hash_hex},
};
use zinder_ingest::{
    CanonicalConstructionConfig, CanonicalFollowConfig, CanonicalPipelineLimits,
    CanonicalWriterConfig, DEFAULT_MAX_REPLACEMENT_BYTES, admit_canonical_store,
    follow_admitted_canonical_store,
};
use zinder_proto::compat::lightwalletd::{
    self, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_query::{ForwardedReadLimit, RocksDbCanonicalReader};
use zinder_runtime::{ComposedReadiness, Readiness};
use zinder_source::{NodeAuth, NodeSource as _, ZebraJsonRpcSource};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreRequirements, DEFAULT_REORG_WINDOW_BLOCKS,
    RawBlobRetention, RocksDbCanonicalSecondary, RocksDbResourceBudget,
};
use zinder_testkit::live::{LiveTestEnv, optional_env, require_live_for};

const SEGMENT_END: u32 = 4_096;
const FIRST_SHIELDED_SEGMENT: &str = "segments/shielded/0000000001-0000004096.zshrng02";
const NETWORK: Network = Network::ZcashRegtest;

struct Endpoint {
    client: CompactTxStreamerClient<Channel>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Endpoint {
    async fn start(slot: CanonicalReaderSlot, source: ZebraJsonRpcSource) -> Result<Self> {
        let adapter = LightwalletdGrpcAdapter::for_light_wallet(
            slot,
            source,
            Duration::from_secs(2),
            NonZeroU32::MIN,
            ForwardedReadLimit::default(),
        );
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let address = listener.local_addr()?;
        let task = tokio::spawn(
            Server::builder()
                .add_service(adapter.into_server())
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let client = CompactTxStreamerClient::connect(format!("http://{address}")).await?;
        Ok(Self { client, task })
    }

    async fn tree(&mut self, height: BlockHeight) -> Result<lightwalletd::TreeState> {
        Ok(self
            .client
            .get_tree_state(selector(height))
            .await?
            .into_inner())
    }

    async fn check_range(&mut self, anchor: &lightwalletd::TreeState, tip: BlockId) -> Result<()> {
        let first = u32::try_from(anchor.height)? + 1;
        let mut range = self
            .client
            .get_block_range(lightwalletd::BlockRange {
                start: Some(selector(BlockHeight::new(first))),
                end: Some(selector(tip.height)),
                pool_types: Vec::new(),
            })
            .await?
            .into_inner();
        let mut parent = hex::decode(&anchor.hash)?;
        parent.reverse();
        for height in first..=tip.height.value() {
            let block = range
                .message()
                .await?
                .ok_or_else(|| eyre!("range ended before {height}"))?;
            assert_eq!(block.height, u64::from(height));
            assert_eq!(block.prev_hash, parent);
            parent = block.hash;
        }
        assert!(range.message().await?.is_none());
        assert_eq!(parent, encode_internal_block_hash(tip.hash));
        Ok(())
    }

    async fn check_subtrees(&mut self, source: &ZebraJsonRpcSource, tip: BlockId) -> Result<()> {
        for pool in [
            lightwalletd::ShieldedProtocol::Sapling,
            lightwalletd::ShieldedProtocol::Orchard,
            lightwalletd::ShieldedProtocol::Ironwood,
        ] {
            let mut roots = self
                .client
                .get_subtree_roots(lightwalletd::GetSubtreeRootsArg {
                    shielded_protocol: pool.into(),
                    start_index: 0,
                    max_entries: 0,
                })
                .await?
                .into_inner();
            while let Some(root) = roots.message().await? {
                let height = BlockHeight::new(u32::try_from(root.completing_block_height)?);
                assert!(height <= tip.height);
                assert_eq!(
                    root.completing_block_hash,
                    encode_rpc_block_hash_bytes(source.fetch_block_hash(height).await?),
                );
            }
        }
        Ok(())
    }
}

fn selector(height: BlockHeight) -> lightwalletd::BlockId {
    lightwalletd::BlockId {
        height: u64::from(height.value()),
        hash: Vec::new(),
    }
}

fn open_reader(config: &CanonicalWriterConfig, path: &Path) -> Result<Arc<RocksDbCanonicalReader>> {
    let reader = RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
        &config.storage_path,
        path,
        NETWORK,
        CanonicalStoreRequirements::for_blob_retention(config.raw_blob_retention),
        CanonicalReorgPolicy::new(config.reorg_window_blocks)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    Ok(Arc::new(RocksDbCanonicalReader::new(reader)?))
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
    let miner = Address::from_pub_key_hash(NetworkKind::Regtest, [89; 20]);
    mutate_node(env, "generatetoaddress", json!([2, miner.to_string()])).await?;
    let replacement = source.tip_id().await?;
    assert_eq!(replacement.height.value(), original.height.value() + 1);
    assert_ne!(
        source.fetch_block_hash(original.height).await?,
        original.hash
    );
    Ok(replacement)
}

/// Set `ZINDER_TEST_RANGE_REORG=1` on a disposable node mined past height 5,096.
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
    let original = source.tip_id().await?;
    ensure!(
        original.height.value() > SEGMENT_END + DEFAULT_REORG_WINDOW_BLOCKS,
        "mine past height 5,096"
    );
    let paths = tempfile::tempdir()?;
    let activations = Arc::new(source.fetch_network_upgrade_activations().await?);
    let mut config = writer_config(
        &env,
        &paths.path().join("canonical"),
        Arc::clone(&activations),
    );
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let store = admit_canonical_store(&source, activations, &config, &readiness, &cancel).await?;
    config.follow.target_height = Some(original.height);
    let store = follow_admitted_canonical_store(
        store,
        &source,
        config.follow.clone(),
        &readiness,
        &cancel,
        None,
    )
    .await?;
    assert_eq!(store.event_fence().visible_tip(), original);
    assert!(config.storage_path.join(FIRST_SHIELDED_SEGMENT).is_file());

    let slot = CanonicalReaderSlot::new(open_reader(&config, &paths.path().join("before"))?);
    let mut endpoint = Endpoint::start(slot.clone(), source.clone()).await?;
    let mut anchors = Vec::new();
    for height in [
        BlockHeight::new(SEGMENT_END - 1),
        BlockHeight::new(original.height.value() - 2),
    ] {
        let tree = endpoint.tree(height).await?;
        assert_eq!(
            tree.hash,
            encode_rpc_block_hash_hex(source.fetch_block_hash(height).await?)
        );
        endpoint.check_range(&tree, original).await?;
        anchors.push(tree);
    }
    endpoint.check_subtrees(&source, original).await?;

    let replacement = replace_tip(&env, &source, original).await?;
    config.follow.target_height = Some(replacement.height);
    let store = follow_admitted_canonical_store(
        store,
        &source,
        config.follow.clone(),
        &readiness,
        &cancel,
        None,
    )
    .await?;
    assert_eq!(store.event_fence().visible_tip(), replacement);
    drop(slot.publish(open_reader(&config, &paths.path().join("after"))?));

    endpoint.check_subtrees(&source, replacement).await?;
    for anchor in anchors {
        assert_eq!(
            endpoint
                .tree(BlockHeight::new(u32::try_from(anchor.height)?))
                .await?,
            anchor
        );
        endpoint.check_range(&anchor, replacement).await?;
    }
    assert_eq!(
        endpoint.tree(replacement.height).await?.hash,
        encode_rpc_block_hash_hex(replacement.hash)
    );
    Ok(())
}
