use std::sync::Arc;

use eyre::{Result, WrapErr as _, ensure};
use tokio::{net::TcpListener, process::Command};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::{Server, server::Router};
use zinder_core::{BlockHeight, BlockId, Network, NetworkUpgradeActivations, UnixTimestampMillis};
use zinder_ingest::{CanonicalConstructionConfig, load_fresh_canonical};
use zinder_proto::compat::lightwalletd::{
    self as rpc, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_query::{
    DEFAULT_TREE_STATE_REPLAY_WAIT, DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT, ForwardedReadLimit,
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};
use zinder_source::{NodeSource as _, ZebraJsonRpcSource, ZebraJsonRpcSourceOptions};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
    RocksDbCanonicalBuilder, RocksDbResourceBudget,
};
use zinder_testkit::{
    WalletServingStoreFixture,
    live::{init, require_live},
};

use crate::{CanonicalReaderSlot, LightwalletdGrpcAdapter};

use super::handshake_predicates::{
    HANDSHAKE_HEIGHTS, IRONWOOD_ACTIVATION, NU7_ACTIVATION, NU8_ACTIVATION, check_handshake,
};

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live test; see CLAUDE.md §Live Node Tests"]
async fn wallets_accept_the_server_across_activation() -> Result<()> {
    let _guard = init();
    let Some(env) = require_live()? else {
        return Ok(());
    };
    if env.target.network != Network::ZcashRegtest {
        return Ok(());
    }

    let source = ZebraJsonRpcSource::with_options(
        env.target.network,
        &env.target.json_rpc_addr,
        env.target.node_auth,
        ZebraJsonRpcSourceOptions {
            request_timeout: env.target.request_timeout,
            max_response_bytes: env.target.max_response_bytes,
            broadcast_timeout: None,
            max_concurrent_requests: env.target.max_concurrent_requests,
        },
    )?;
    source.probe_capabilities().await?;
    let activations = Arc::new(source.fetch_network_upgrade_activations().await?);
    for (name, height) in [
        ("NU6.3", IRONWOOD_ACTIVATION),
        ("NU7", NU7_ACTIVATION),
        ("NU8", NU8_ACTIVATION),
    ] {
        ensure!(
            activations.activation_height_by_name(name) == Some(BlockHeight::new(height)),
            "the live Regtest schedule requires {name} at height {height}"
        );
    }

    // CI's spend test has already mined this range. A standalone run can
    // finish mining it using the same helper as the Regtest live lane.
    let last_height = NU7_ACTIVATION + 1;
    if source.tip_id().await?.height < BlockHeight::new(last_height) {
        let script = zinder_testkit::manifest_dir!().join("../../scripts/mine-live-regtest.sh");
        let status = Command::new(script)
            .arg(&env.target.json_rpc_addr)
            .arg(last_height.to_string())
            .kill_on_drop(true)
            .status()
            .await?;
        ensure!(
            status.success(),
            "could not mine through height {last_height}"
        );
    }

    let genesis_time = source
        .fetch_block_at(BlockHeight::new(0))
        .await?
        .block_time_seconds;
    let construction = CanonicalConstructionConfig::for_local_tests(
        env.target.request_timeout,
        Arc::clone(&activations),
    );
    // Keep each reader at the sampled prefix while the node remains at its
    // later tip. All three RPCs then see the same exact served height.
    for height in HANDSHAKE_HEIGHTS {
        let tip = source.fetch_block_at(BlockHeight::new(height)).await?;
        // These Regtest miners advance from genesis time. Sample a fresh tip
        // in chain time so the estimator sees a realistic 2-minute interval.
        let observed_at = i64::from(tip.block_time_seconds) + 120;
        let fence = BlockId::new(tip.height, tip.hash);
        let store = build_prefix(&source, &activations, &construction, genesis_time, fence)
            .await
            .wrap_err_with(|| format!("building serving stores at height {height}"))?;
        replay_prefix(store, &source, height, observed_at).await?;
    }
    Ok(())
}

async fn build_prefix(
    source: &ZebraJsonRpcSource,
    activations: &NetworkUpgradeActivations,
    construction: &CanonicalConstructionConfig,
    genesis_time: u32,
    tip: BlockId,
) -> Result<WalletServingStoreFixture> {
    let directory = tempfile::tempdir()?;
    let primary_path = directory.path().join("canonical-primary");
    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        genesis_time,
        tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(100)?,
    )?;
    let builder = RocksDbCanonicalBuilder::create_fresh(
        &primary_path,
        plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let loaded = load_fresh_canonical(builder, source, construction).await?;
    let validated = loaded.builder.prepare_cold_certified_publication()?;
    let baseline = validated.prepare_baseline(CanonicalBaselinePublication::new(
        tip,
        UnixTimestampMillis::now(),
    ))?;
    let primary = validated.publish_baseline(baseline)?;
    WalletServingStoreFixture::from_published_canonical(
        directory,
        &primary_path,
        primary,
        activations,
    )
}

async fn replay_prefix(
    mut store: WalletServingStoreFixture,
    source: &ZebraJsonRpcSource,
    height: u32,
    observed_at: i64,
) -> Result<()> {
    let (canonical, wallet) = store.take_readers()?;
    let canonical = Arc::new(RocksDbCanonicalReader::new(canonical)?);

    let light_wallet = LightwalletdGrpcAdapter::for_light_wallet(
        CanonicalReaderSlot::new(Arc::clone(&canonical)),
        source.clone(),
        DEFAULT_TREE_STATE_REPLAY_WAIT,
        DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
        ForwardedReadLimit::default(),
    )
    .with_unix_clock(move || observed_at);
    replay(
        Server::builder().add_service(light_wallet.into_server()),
        height,
    )
    .await
    .wrap_err_with(|| format!("light-wallet serving at height {height}"))?;

    let pair = WalletServingReadPair::new(canonical, Arc::new(RocksDbWalletReader::new(wallet)))?;
    let query =
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(pair)));
    let wallet = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?
        .with_unix_clock(move || observed_at);
    replay(Server::builder().add_service(wallet.into_server()), height)
        .await
        .wrap_err_with(|| format!("wallet serving at height {height}"))
}

async fn replay(server: Router, height: u32) -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let shutdown = CancellationToken::new();
    let server = tokio::spawn(server.serve_with_incoming_shutdown(
        TcpListenerStream::new(listener),
        shutdown.clone().cancelled_owned(),
    ));

    let outcome = replay_client(address, height).await;
    shutdown.cancel();
    server.await??;
    outcome
}

async fn replay_client(address: std::net::SocketAddr, height: u32) -> Result<()> {
    let mut client = CompactTxStreamerClient::connect(format!("http://{address}")).await?;
    let reply = client.get_lightd_info(rpc::Empty {}).await?.into_inner();
    let latest = client
        .get_latest_block(rpc::ChainSpec {})
        .await?
        .into_inner();
    let tree = client
        .get_tree_state(rpc::BlockId {
            height: reply.block_height,
            hash: Vec::new(),
        })
        .await?
        .into_inner();
    check_handshake(height, &reply, latest.height, &tree)?;

    if height == NU7_ACTIVATION + 1 {
        let block_id = |height| rpc::BlockId {
            height: u64::from(height),
            hash: Vec::new(),
        };
        let mut stream = client
            .get_block_range(rpc::BlockRange {
                start: Some(block_id(NU7_ACTIVATION - 1)),
                end: Some(block_id(height)),
                pool_types: Vec::new(),
            })
            .await?
            .into_inner();
        for expected in HANDSHAKE_HEIGHTS {
            let block = stream
                .message()
                .await?
                .ok_or_else(|| eyre::eyre!("GetBlockRange ended before height {expected}"))?;
            assert_eq!(block.height, u64::from(expected), "GetBlockRange");
        }
        assert!(
            stream.message().await?.is_none(),
            "GetBlockRange returned extra blocks"
        );
    }
    Ok(())
}
