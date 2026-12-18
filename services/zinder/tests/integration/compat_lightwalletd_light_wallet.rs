//! Subprocess tests for `zinder run compat-lightwalletd` light-wallet and
//! checkpointed wallet-pair startup and serving.

use std::{
    fs::File,
    net::{SocketAddr, TcpListener},
    path::Path,
    time::Duration,
};

use eyre::{Result, eyre};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, transport::Channel};
use tonic_types::StatusExt as _;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, CommitmentTreeFrontiers, CompactBlock, CompactChainMetadata,
    Network, NetworkUpgradeActivation, NetworkUpgradeActivations, SUBTREE_LEAF_COUNT,
    ShieldedProtocol,
    wire::{encode_branch_id_hex, encode_rpc_block_hash_hex},
};
use zinder_proto::compat::lightwalletd::{
    self, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_store::RawBlobRetention;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureBlock, JsonRpcStub,
    JsonRpcTestServer, RpcReply, completed_subtree_frontier, method,
    sample_regtest_upgrade_activations,
};
use zinder_wallet_rocksdb::{RocksDbWalletBuildOptions, build_wallet_from_canonical};

use crate::common::{
    compat_serves_wallet_traffic, regtest_donation_address, zinder_role_tokio_command,
};

const ADDRESS: &str = "tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx";
const FLOOR_HEIGHT: BlockHeight = BlockHeight::new(1);

fn one_upgrade_per_height() -> Result<NetworkUpgradeActivations> {
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        sample_regtest_upgrade_activations()
            .activations()
            .iter()
            .zip(1..)
            .map(|(activation, height)| NetworkUpgradeActivation {
                activation_height: BlockHeight::new(height),
                ..activation.clone()
            })
            .collect(),
    )?)
}

fn verifiable_node(
    schedule: &NetworkUpgradeActivations,
    tip_hash: BlockHash,
    replies: impl IntoIterator<Item = JsonRpcStub>,
) -> Result<JsonRpcTestServer> {
    let upgrades: serde_json::Map<String, Value> = schedule
        .activations()
        .iter()
        .map(|activation| {
            (
                encode_branch_id_hex(activation.branch_id),
                json!({
                    "name": activation.name,
                    "activationheight": activation.activation_height.value(),
                    "status": "active",
                }),
            )
        })
        .collect();
    let admission = [
        method("rpc.discover").reply_with(|_| {
            RpcReply::result(json!({
                "openrpc": "1.3.2",
                "methods": [
                    {"name": "rpc.discover"},
                    {"name": "sendrawtransaction"},
                    {"name": "getstandardfee"},
                ],
            }))
        }),
        method("getblockchaininfo")
            .reply_with(move |_| RpcReply::result(json!({ "upgrades": upgrades }))),
        method("getblockhash")
            .reply_with(move |_| RpcReply::result(json!(encode_rpc_block_hash_hex(tip_hash)))),
    ];
    JsonRpcTestServer::start(admission.into_iter().chain(replies))
}

fn served_tip(blocks: u32) -> Result<BlockId> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(blocks);
    let tip = chain
        .blocks()
        .last()
        .ok_or_else(|| eyre!("missing fixture tip"))?;
    Ok(BlockId::new(tip.height, tip.hash))
}

fn utxos_at(tip: BlockId, rows: &Value) -> RpcReply {
    RpcReply::result(json!({
        "utxos": rows,
        "hash": encode_rpc_block_hash_hex(tip.hash),
        "height": tip.height.value(),
    }))
}

fn address_output(txid: &str, height: impl Into<u64>, script: &str) -> Value {
    json!({
        "address": ADDRESS,
        "txid": txid,
        "outputIndex": 0,
        "script": script,
        "satoshis": 1,
        "height": height.into(),
    })
}

fn balance_request() -> Request<lightwalletd::AddressList> {
    Request::new(lightwalletd::AddressList {
        addresses: vec![ADDRESS.to_owned()],
    })
}

fn canonical_parent_hash(block: &FixtureBlock) -> BlockHash {
    if block.height == BlockHeight::new(1) {
        Network::ZcashRegtest.genesis_hash()
    } else {
        block.parent_hash
    }
}

fn floor_with_completed_subtree_writer(
    retention: RawBlobRetention,
) -> Result<CanonicalWriterFixture> {
    let completed_tree = CompactChainMetadata {
        sapling_commitment_tree_size: SUBTREE_LEAF_COUNT,
        orchard_commitment_tree_size: 0,
        ironwood_commitment_tree_size: 0,
    };
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .extend_blocks(2)
        .with_raw_blob_retention(retention);
    for block in chain.blocks().to_vec() {
        chain = chain.with_compact_block_artifact(CompactBlock::empty(
            BlockId::new(block.height, block.hash),
            canonical_parent_hash(&block),
            block.block_time_seconds,
            completed_tree,
        ));
    }
    let chain = chain.with_commitment_tree_frontiers_at(
        FLOOR_HEIGHT,
        CommitmentTreeFrontiers::from_validated_parts(
            Some(completed_subtree_frontier(ShieldedProtocol::Sapling)?),
            None,
            None,
        )?,
    );
    CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_history_floor(FLOOR_HEIGHT),
        &sample_regtest_upgrade_activations(),
    )
}

#[tokio::test]
async fn light_wallet_profile_serves_canonical_and_forwarded_reads_from_the_binary() -> Result<()> {
    let schedule = one_upgrade_per_height()?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let tip = served_tip(2)?;
    let writer = CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &schedule)?;
    let primary = writer.canonical_primary()?;
    assert_eq!(primary.raw_blob_retention(), RawBlobRetention::None);
    let script = hex::encode(
        ADDRESS
            .parse::<zebra_chain::transparent::Address>()?
            .script()
            .as_raw_bytes(),
    );
    let output = address_output(&"01".repeat(32), 1_u32, &script);
    let node = verifiable_node(
        &schedule,
        tip.hash,
        [method("getaddressutxos").reply(utxos_at(tip, &json!([output])))],
    )?;
    let files = tempfile::tempdir()?;
    let cancel = CancellationToken::new();
    let _cancel_on_exit = cancel.clone().drop_guard();
    let control =
        spawn_binary_ingest_control(primary, files.path().join("checkpoints"), cancel).await?;
    let log_path = files.path().join("compat.stderr");
    let reservation = TcpListener::bind("127.0.0.1:0")?;
    let addr = reservation.local_addr()?;
    drop(reservation);
    let donation_address = regtest_donation_address()?;
    let mut child = zinder_role_tokio_command("compat-lightwalletd")
        .env("ZINDER_COMPAT__DONATION_ADDRESS", &donation_address)
        .env("ZINDER_DEPLOYMENT__PROFILE", "light-wallet")
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .env("ZINDER_NODE__JSON_RPC_ADDR", node.url().as_str())
        .env("ZINDER_INGEST_CONTROL__ADDR", control)
        .env("ZINDER_COMPAT__STALE_TIP_LIMIT_MS", "0")
        .env(
            "ZINDER_COMPAT__REORG_WINDOW_BLOCKS",
            primary.reorg_policy().reorg_window_blocks().to_string(),
        )
        .env("ZINDER_OPS__LISTEN_ADDR", "127.0.0.1:0")
        .env("ZINDER_COMPAT__LISTEN_ADDR", addr.to_string())
        .env("ZINDER_STORAGE__PATH", writer.canonical_primary_path())
        .env(
            "ZINDER_STORAGE__SECONDARY_PATH",
            files.path().join("secondary"),
        )
        .stderr(File::create(&log_path)?)
        .kill_on_drop(true)
        .spawn()?;
    let mut client = wait_for_compat(&mut child, addr, &log_path).await?;
    assert_donation_without_node_identity(&mut client, &donation_address).await?;
    assert_eq!(
        client
            .get_latest_block(lightwalletd::ChainSpec {})
            .await?
            .into_inner()
            .height,
        2
    );
    assert_binary_block_range(&mut client, 1..=2).await?;
    assert_eq!(
        client
            .get_taddress_balance(balance_request())
            .await?
            .into_inner()
            .value_zat,
        1
    );
    child.kill().await?;
    Ok(())
}

#[tokio::test]
async fn every_light_wallet_selection_refuses_the_same_checkpointed_history() -> Result<()> {
    let schedule = one_upgrade_per_height()?;
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(2);
    let baseline = CanonicalBaseline::new(&chain).with_history_floor(BlockHeight::new(1));
    let writer = CanonicalWriterFixture::publish(&baseline, &schedule)?;
    let primary = writer.canonical_primary()?;
    let node = verifiable_node(&schedule, served_tip(2)?.hash, [])?;
    let files = tempfile::tempdir()?;
    let cancel = CancellationToken::new();
    let _cancel_on_exit = cancel.clone().drop_guard();
    let control =
        spawn_binary_ingest_control(primary, files.path().join("checkpoints"), cancel).await?;

    let mut refusal = None;
    for (label, selection) in [
        ("profile", "[deployment]\nprofile = \"light-wallet\""),
        ("serving", "[compat]\nserving = \"light-wallet\""),
        ("legacy", "[compat]\nserving = \"light-wallet\""),
    ] {
        let config_path = files.path().join(format!("{label}.toml"));
        std::fs::write(&config_path, selection)?;
        let child = zinder_role_tokio_command("compat-lightwalletd")
            .args([
                "--config",
                config_path
                    .to_str()
                    .ok_or_else(|| eyre!("non-UTF-8 config path"))?,
            ])
            .env("ZINDER_NETWORK__NAME", "zcash-regtest")
            .env("ZINDER_NODE__JSON_RPC_ADDR", node.url())
            .env("ZINDER_INGEST_CONTROL__ADDR", &control)
            .env(
                "ZINDER_COMPAT__REORG_WINDOW_BLOCKS",
                primary.reorg_policy().reorg_window_blocks().to_string(),
            )
            .env("ZINDER_OPS__LISTEN_ADDR", "127.0.0.1:0")
            .env("ZINDER_COMPAT__LISTEN_ADDR", "127.0.0.1:0")
            .env("ZINDER_STORAGE__PATH", writer.canonical_primary_path())
            .env("ZINDER_STORAGE__SECONDARY_PATH", files.path().join(label))
            .kill_on_drop(true)
            .output();
        let output = tokio::time::timeout(Duration::from_secs(10), child).await??;
        assert!(
            !output.status.success(),
            "{label} accepted checkpointed history"
        );
        let stderr = String::from_utf8(output.stderr)?;
        let diagnostic = stderr
            .lines()
            .find_map(|line| {
                line.split_once("lacks required BlockHistory coverage")
                    .map(|(_, tail)| tail)
            })
            .ok_or_else(|| eyre!("{label} missed the history refusal: {stderr}"))?;
        assert!(
            diagnostic.contains(
                "required from Some(BlockHeight(1)), available from Some(BlockHeight(2))"
            ),
            "{diagnostic}"
        );
        if let Some(previous) = &refusal {
            assert_eq!(previous, diagnostic);
        }
        refusal = Some(diagnostic.to_owned());
    }
    Ok(())
}

#[tokio::test]
async fn wallet_pair_bootstraps_and_serves_with_a_missing_early_root() -> Result<()> {
    let writer = floor_with_completed_subtree_writer(RawBlobRetention::All)?;
    let primary = writer.canonical_primary()?;
    let files = tempfile::tempdir()?;
    let wallet_path = files.path().join("wallet-primary");
    let reorg_window = primary.reorg_policy().reorg_window_blocks();
    let projection = build_wallet_from_canonical(
        primary,
        &wallet_path,
        RocksDbWalletBuildOptions {
            supported_reorg_depth: reorg_window,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;
    drop(projection.store);
    let cancel = CancellationToken::new();
    let _cancel_on_exit = cancel.clone().drop_guard();
    let control =
        spawn_binary_ingest_control(primary, files.path().join("checkpoints"), cancel).await?;
    let reservation = TcpListener::bind("127.0.0.1:0")?;
    let addr = reservation.local_addr()?;
    drop(reservation);
    let log_path = files.path().join("wallet.stderr");
    let donation_address = regtest_donation_address()?;
    let mut wallet = zinder_role_tokio_command("compat-lightwalletd")
        .env("ZINDER_COMPAT__DONATION_ADDRESS", &donation_address)
        .env("ZINDER_COMPAT__STALE_TIP_LIMIT_MS", "0")
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .env("ZINDER_INGEST_CONTROL__ADDR", &control)
        .env("ZINDER_COMPAT__SERVING", "wallet")
        .env(
            "ZINDER_COMPAT__REORG_WINDOW_BLOCKS",
            reorg_window.to_string(),
        )
        .env("ZINDER_OPS__LISTEN_ADDR", "127.0.0.1:0")
        .env("ZINDER_COMPAT__LISTEN_ADDR", addr.to_string())
        .env("ZINDER_STORAGE__PATH", writer.canonical_primary_path())
        .env(
            "ZINDER_STORAGE__SECONDARY_PATH",
            files.path().join("canonical-secondary"),
        )
        .env("ZINDER_WALLET__PATH", wallet_path)
        .env(
            "ZINDER_WALLET__SECONDARY_PATH",
            files.path().join("wallet-secondary"),
        )
        .kill_on_drop(true)
        .stderr(File::create(&log_path)?)
        .spawn()?;
    let mut client = wait_for_compat(&mut wallet, addr, &log_path).await?;
    assert_donation_without_node_identity(&mut client, &donation_address).await?;
    assert_checkpointed_wallet_reads(&mut client).await?;
    wallet.kill().await?;
    Ok(())
}

async fn assert_donation_without_node_identity(
    client: &mut CompactTxStreamerClient<Channel>,
    donation_address: &str,
) -> Result<()> {
    let lightd_info = client
        .get_lightd_info(lightwalletd::Empty {})
        .await?
        .into_inner();
    assert_eq!(lightd_info.donation_address, donation_address);
    assert_eq!(lightd_info.zcashd_build, "");
    assert_eq!(lightd_info.zcashd_subversion, "");
    Ok(())
}

async fn assert_checkpointed_wallet_reads(
    client: &mut CompactTxStreamerClient<Channel>,
) -> Result<()> {
    assert_binary_block_range(client, 2..=2).await?;
    let missing = client
        .get_subtree_roots(lightwalletd::GetSubtreeRootsArg {
            start_index: 0,
            shielded_protocol: lightwalletd::ShieldedProtocol::Sapling as i32,
            max_entries: 1,
        })
        .await
        .err()
        .ok_or_else(|| eyre!("the missing root unexpectedly opened a stream"))?;
    assert_eq!(missing.code(), Code::NotFound);
    assert_eq!(
        missing
            .get_error_details()
            .error_info()
            .map(|detail| detail.reason.as_str()),
        Some("ARTIFACT_UNAVAILABLE")
    );
    Ok(())
}

async fn assert_binary_block_range(
    client: &mut CompactTxStreamerClient<Channel>,
    heights: std::ops::RangeInclusive<u64>,
) -> Result<()> {
    let block_id = |height| lightwalletd::BlockId {
        height,
        hash: Vec::new(),
    };
    let mut blocks = client
        .get_block_range(lightwalletd::BlockRange {
            start: Some(block_id(*heights.start())),
            end: Some(block_id(*heights.end())),
            pool_types: Vec::new(),
        })
        .await?
        .into_inner();
    for height in heights {
        assert_eq!(
            blocks.message().await?.map(|block| block.height),
            Some(height)
        );
    }
    assert!(blocks.message().await?.is_none());
    Ok(())
}

async fn wait_for_compat(
    child: &mut tokio::process::Child,
    addr: SocketAddr,
    log_path: &Path,
) -> Result<CompactTxStreamerClient<Channel>> {
    use tonic::transport::Endpoint;

    let endpoint = Endpoint::from_shared(format!("http://{addr}"))?
        .connect_timeout(Duration::from_millis(300))
        .timeout(Duration::from_secs(5));
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(channel) = endpoint.connect().await
                && compat_serves_wallet_traffic(channel.clone()).await
            {
                break Ok(CompactTxStreamerClient::new(channel));
            }
            if let Some(status) = child.try_wait()? {
                break Err(eyre!(
                    "compat exited with {status}: {}",
                    std::fs::read_to_string(log_path)?
                ));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?
}

async fn spawn_binary_ingest_control(
    store: &zinder_store::RocksDbCanonicalStore,
    checkpoint_path: std::path::PathBuf,
    cancel: CancellationToken,
) -> Result<String> {
    use tokio_stream::wrappers::TcpListenerStream;
    use zinder_ingest::{
        CanonicalCheckpointStagingRoot, CanonicalControlCommand, CanonicalControlGrpcAdapter,
        canonical_control_channel,
    };
    use zinder_proto::{
        v1::ingest::{CanonicalWriterStatusResponse, ingest_control_server::IngestControlServer},
        wire::{canonical_writer_fence_message, encode_canonical_network_upgrade_schedule},
    };

    let fence = store.event_fence();
    let schedule = store
        .network_upgrade_schedule()
        .ok_or_else(|| eyre!("missing schedule"))?;
    let status = CanonicalWriterStatusResponse {
        network_name: zinder_core::wire::encode_zinder_native_chain_name(store.network())
            .to_owned(),
        fence: Some(canonical_writer_fence_message(
            fence.chain_epoch_id(),
            fence.chain_event_sequence(),
            fence.visible_tip(),
            fence.sequence_digest().as_bytes(),
            fence.sequence_digest().block_count(),
        )),
        oldest_retained_event_sequence: store.canonical_event_retention_floor()?,
        network_upgrade_schedule: Some(encode_canonical_network_upgrade_schedule(
            schedule.activations(),
            schedule.revision(),
        )),
        ..CanonicalWriterStatusResponse::default()
    };
    let (handle, mut commands) = canonical_control_channel();
    tokio::spawn(async move {
        while let Some(command) = commands.recv().await {
            if let CanonicalControlCommand::WriterStatus { reply } = command {
                let _ = reply.seal().send(Ok(status.clone()));
            }
        }
    });
    let canonical = CanonicalControlGrpcAdapter::new(
        handle,
        CanonicalCheckpointStagingRoot::new(checkpoint_path),
        zinder_store::RocksDbResourceBudget::for_local_tests(),
        zinder_ingest::CanonicalStoreDamageSignal::default(),
    );
    let ingest = zinder_testkit::IngestControlFixtureService::new(store.network());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(canonical.into_server())
            .add_service(IngestControlServer::new(ingest))
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                cancel.cancelled_owned(),
            )
            .await
    });
    Ok(format!("http://{addr}"))
}
