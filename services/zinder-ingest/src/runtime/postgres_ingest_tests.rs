use std::{sync::Arc, time::Duration};

use secrecy::ExposeSecret as _;
use tokio_util::sync::CancellationToken;
use zinder_runtime::ComposedReadiness;
use zinder_source::ZebraJsonRpcSource;

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_releases_leases_on_target_completion_and_shutdown() -> eyre::Result<()> {
    for target in [Some(1), None] {
        Box::pin(check_postgres_ingest_exit(target)).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_ingest_reopens_a_store_published_after_its_startup_probe() -> eyre::Result<()> {
    use zebra_chain::serialization::ZcashSerialize as _;
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let genesis = zebra_chain::block::genesis::regtest_genesis_block().zcash_serialize_to_vec()?;
    let probe_completed = Arc::new(tokio::sync::Notify::new());
    let archive_query = Arc::clone(&probe_completed);
    let (published_tx, published_rx) = std::sync::mpsc::sync_channel(1);
    let publication = parking_lot::Mutex::new(published_rx);
    let server = JsonRpcTestServer::start([
        method("getblockchaininfo").reply_with(move |_| {
            archive_query.notify_one();
            if publication
                .lock()
                .recv_timeout(Duration::from_secs(5))
                .is_err()
            {
                return RpcReply::error("fixture did not publish its canonical store");
            }
            RpcReply::result(serde_json::json!({"blocks": 1, "pruned": false}))
        }),
        method("getbestblockheightandhash").reply(RpcReply::result(
            serde_json::json!({"height": 1, "hash": vec![1_u8; 32]}),
        )),
        method("getblock").reply(RpcReply::result(serde_json::Value::String(hex::encode(
            genesis,
        )))),
    ])?;
    let fixture =
        postgres_ingest_fixture(Some(1), "stale_probe", CancellationToken::new(), server)?;
    let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
    let config = fixture_writer_config(&fixture)?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(
        fixture.command_config.runtime_config.reorg_window_blocks,
    )?;
    let publish = Box::pin(async {
        probe_completed.notified().await;
        publish_postgres_ingest_test_baseline(config.clone(), reorg, &activations).await?;
        published_tx.send(())?;
        Ok(())
    });
    tokio::time::timeout(Duration::from_secs(8), async {
        tokio::try_join!(Box::pin(fixture.run(Arc::clone(&activations))), publish)
    })
    .await??;
    assert_successor_can_acquire(config, reorg, &activations, 1).await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_waits_when_the_node_rewinds_before_it_reorgs() -> eyre::Result<()> {
    // The node reports block 2 of the store's chain, below the visible tip.
    check_postgres_follower_waits_on_rewind(2, "rewind", "nonempty replacement suffix").await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_waits_when_the_node_tip_is_the_settled_tip() -> eyre::Result<()> {
    // The node is behind on the store's own chain, not on a deeper fork.
    check_postgres_follower_waits_on_rewind(1, "settled_rewind", "at or below the settled tip")
        .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_stops_when_the_node_forks_at_the_settled_tip() -> eyre::Result<()> {
    use zinder_core::{BlockHash, BlockHeight, BlockId};

    let fork_tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([9; 32]));
    let follower = RewoundFollower::start(fork_tip, "settled_fork").await?;
    let error = tokio::time::timeout(
        Duration::from_secs(8),
        Box::pin(follower.fixture.run(Arc::clone(&follower.activations))),
    )
    .await?
    .err()
    .ok_or_else(|| eyre::eyre!("a fork at the settled tip must stop the writer"))?;
    assert!(
        matches!(
            error.downcast_ref::<crate::CanonicalWriterError>(),
            Some(crate::CanonicalWriterError::Follow(
                crate::CanonicalFollowError::ReorgWindowExceeded(_)
            ))
        ),
        "{error:?}"
    );
    follower.assert_tip_intact().await
}

/// Tip reads that answer do not end an outage that a later read of the same
/// iteration keeps failing, so repeated checkpoint failures reach failover.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_follower_fails_over_when_checkpoint_reads_keep_failing() -> eyre::Result<()> {
    use zebra_chain::serialization::ZcashSerialize as _;
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let (chain, second) = rewind_test_chain()?;
    let [settled_tip, visible_tip, _] = chain.as_slice() else {
        return Err(eyre::eyre!("the test chain has three blocks"));
    };
    let next = block_on(visible_tip.hash.as_bytes());
    let next_tip = zinder_core::BlockId::new(
        zinder_core::BlockHeight::new(3),
        zinder_core::BlockHash::from_bytes(next.hash().0),
    );
    let primary = JsonRpcTestServer::start([
        tip_stub(next_tip),
        block_stub(&next.zcash_serialize_to_vec()?),
        method("z_gettreestate").reply_with(|_| RpcReply::close()),
    ])?;
    let standby_info = serde_json::json!({"blocks": visible_tip.height.value(), "pruned": false});
    let standby = JsonRpcTestServer::start([
        tip_stub(*visible_tip),
        block_stub(&second),
        method("getblockchaininfo").reply_with(move |_| RpcReply::result(standby_info.clone())),
    ])?;
    let mut fixture = postgres_ingest_fixture(
        None,
        "checkpoint_failover",
        CancellationToken::new(),
        primary,
    )?;
    let nodes = zinder_source::NodeSet::new(
        json_rpc_endpoint(&fixture.server)?,
        [json_rpc_endpoint(&standby)?],
    );
    fixture.nodes = nodes.0.clone();
    let failover =
        crate::NodeFailover::with_evaluated_standbys(nodes, crate::NodeFailoverPolicy::default());
    fixture.node_failover = Some(failover.clone());
    let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
    let config = fixture_writer_config(&fixture)?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(
        fixture.command_config.runtime_config.reorg_window_blocks,
    )?;
    publish_postgres_ingest_test_chain(
        config.clone(),
        reorg,
        &activations,
        &chain[..2],
        *settled_tip,
    )
    .await?;
    let switched = async {
        while failover.active_position() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        fixture.cancel.cancel();
        eyre::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(8), async {
        tokio::try_join!(Box::pin(fixture.run(Arc::clone(&activations))), switched)
    })
    .await
    .map_err(|_| eyre::eyre!("the writer never left the endpoint whose checkpoints fail"))??;
    let checkpoint_reads = fixture.server.requests_for("z_gettreestate")?.len();
    assert!(checkpoint_reads >= 3, "{checkpoint_reads} checkpoint reads");
    assert_successor_can_acquire(config, reorg, &activations, 2).await
}

/// Follows a node whose tip is `node_tip_height`, an older block of the store's chain.
///
/// The check passes once the writer reports the node unavailable for
/// `expected_reason` and stops cleanly on cancellation with its tip intact.
async fn check_postgres_follower_waits_on_rewind(
    node_tip_height: u32,
    label: &str,
    expected_reason: &str,
) -> eyre::Result<()> {
    use zinder_runtime::ReadinessCause;

    let (chain, _) = rewind_test_chain()?;
    let node_tip = *chain
        .iter()
        .find(|block| block.height.value() == node_tip_height)
        .ok_or_else(|| eyre::eyre!("the node tip is not in the test chain"))?;
    let follower = RewoundFollower::start(node_tip, label).await?;
    let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    let waiting_on_node = async {
        loop {
            if matches!(
                readiness.runtime_readiness().report().cause,
                ReadinessCause::NodeUnavailable(detail) if detail.last_reason.contains(expected_reason)
            ) {
                follower.fixture.cancel.cancel();
                return eyre::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let run_outcome = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::try_join!(
            Box::pin(
                follower
                    .fixture
                    .run_with_readiness(Arc::clone(&follower.activations), &readiness)
            ),
            waiting_on_node,
        )
    })
    .await;
    let readiness_cause = readiness.runtime_readiness().report().cause;
    run_outcome.map_err(|_| eyre::eyre!("the writer kept reporting {readiness_cause:?}"))??;
    follower.assert_tip_intact().await
}

/// A writer over a store that holds [`rewind_test_chain`] settled at block 1,
/// following a node that reports a chosen tip and serves block 2.
struct RewoundFollower {
    fixture: PostgresIngestFixture,
    config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: Arc<zinder_core::NetworkUpgradeActivations>,
}

impl RewoundFollower {
    async fn start(node_tip: zinder_core::BlockId, label: &str) -> eyre::Result<Self> {
        let (chain, served_block) = rewind_test_chain()?;
        let server = zinder_testkit::JsonRpcTestServer::start([
            tip_stub(node_tip),
            block_stub(&served_block),
        ])?;
        let fixture = postgres_ingest_fixture(None, label, CancellationToken::new(), server)?;
        let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
        let config = fixture_writer_config(&fixture)?;
        let reorg = zinder_store::CanonicalReorgPolicy::new(
            fixture.command_config.runtime_config.reorg_window_blocks,
        )?;
        let settled_tip = *chain
            .first()
            .ok_or_else(|| eyre::eyre!("empty test chain"))?;
        publish_postgres_ingest_test_chain(
            config.clone(),
            reorg,
            &activations,
            &chain,
            settled_tip,
        )
        .await?;
        Ok(Self {
            fixture,
            config,
            reorg,
            activations,
        })
    }

    /// Checks that a successor writer opens the store at block 3, then drops it.
    async fn assert_tip_intact(self) -> eyre::Result<()> {
        assert_successor_can_acquire(self.config, self.reorg, &self.activations, 3).await
    }
}

/// Returns a three-block chain and the serialized second block.
///
/// The second block is a real block, so the node can serve it and the
/// follower finds its hash in the store. The other two exist only there.
fn rewind_test_chain() -> eyre::Result<(Vec<zinder_core::BlockId>, Vec<u8>)> {
    use zebra_chain::serialization::ZcashSerialize as _;
    use zinder_core::{BlockHash, BlockHeight, BlockId};

    let second = block_on([1; 32]);
    let chain = vec![
        BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
        BlockId::new(BlockHeight::new(2), BlockHash::from_bytes(second.hash().0)),
        BlockId::new(BlockHeight::new(3), BlockHash::from_bytes([3; 32])),
    ];
    Ok((chain, second.zcash_serialize_to_vec()?))
}

/// A decodable block whose parent is `parent`, built from the Regtest genesis block.
fn block_on(parent: [u8; 32]) -> zebra_chain::block::Block {
    let genesis = zebra_chain::block::genesis::regtest_genesis_block();
    let mut header = *genesis.header;
    header.previous_block_hash = zebra_chain::block::Hash(parent);
    zebra_chain::block::Block {
        header: Arc::new(header),
        transactions: genesis.transactions.clone(),
    }
}

/// Answers every `getbestblockheightandhash` with `tip`.
fn tip_stub(tip: zinder_core::BlockId) -> zinder_testkit::JsonRpcStub {
    zinder_testkit::method("getbestblockheightandhash").reply_with(move |_| {
        zinder_testkit::RpcReply::result(serde_json::json!({
            "height": tip.height.value(),
            "hash": tip.hash.as_bytes(),
        }))
    })
}

/// Answers every `getblock` with the serialized `block`.
fn block_stub(block: &[u8]) -> zinder_testkit::JsonRpcStub {
    let block = serde_json::Value::String(hex::encode(block));
    zinder_testkit::method("getblock")
        .reply_with(move |_| zinder_testkit::RpcReply::result(block.clone()))
}

async fn check_postgres_ingest_exit(target: Option<u32>) -> eyre::Result<()> {
    let fixture = postgres_ingest_test_context(target)?;
    let activations = Arc::new(zinder_testkit::sample_regtest_upgrade_activations());
    let fixture_config = fixture_writer_config(&fixture)?;
    let reorg = zinder_store::CanonicalReorgPolicy::new(
        fixture.command_config.runtime_config.reorg_window_blocks,
    )?;
    publish_postgres_ingest_test_baseline(fixture_config.clone(), reorg, &activations).await?;
    tokio::time::timeout(
        Duration::from_secs(8),
        Box::pin(fixture.run(Arc::clone(&activations))),
    )
    .await??;
    assert_eq!(fixture.cancel.is_cancelled(), target.is_none());
    assert_successor_can_acquire(fixture_config, reorg, &activations, 1).await
}

async fn assert_successor_can_acquire(
    fixture_config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
    visible_tip_height: u32,
) -> eyre::Result<()> {
    use zinder_postgres::PostgresCanonicalWriter;
    let mut successor = fixture_config;
    successor.owner_id = "fixture-successor".to_owned();
    let writer = PostgresCanonicalWriter::open_ready(
        successor.clone(),
        activations.network(),
        zinder_store::RawBlobRetention::None,
        reorg,
        activations,
    )
    .await?;
    assert_eq!(
        writer.event_fence().visible_tip().height.value(),
        visible_tip_height
    );
    let _mempool = writer.open_mempool_writer().await?;
    writer.release_lease().await?;
    let (client, connection) = tokio_postgres::connect(
        successor.pool.database_url.expose_secret(),
        tokio_postgres::NoTls,
    )
    .await?;
    let driver = tokio::spawn(connection);
    let dropped =
        zinder_testkit::postgres::drop_test_schema(&client, &successor.pool.schema_name).await;
    driver.abort();
    dropped.map_err(Into::into)
}

struct PostgresIngestFixture {
    command_config: super::IngestCommandConfig,
    nodes: zinder_source::NodeSet<super::IngestNodeEndpoint>,
    node_failover: Option<crate::NodeFailover>,
    cancel: CancellationToken,
    _temporary: tempfile::TempDir,
    server: zinder_testkit::JsonRpcTestServer,
}

impl PostgresIngestFixture {
    async fn run(
        &self,
        activations: Arc<zinder_core::NetworkUpgradeActivations>,
    ) -> eyre::Result<()> {
        let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
        self.run_with_readiness(activations, &readiness).await
    }

    async fn run_with_readiness(
        &self,
        activations: Arc<zinder_core::NetworkUpgradeActivations>,
        readiness: &ComposedReadiness,
    ) -> eyre::Result<()> {
        use crate::writer::postgres_writer::{PostgresRunParams, run_postgres_ingest};

        let mut writer_config =
            super::canonical_writer_config(&self.command_config, Arc::clone(&activations));
        writer_config
            .follow
            .node_failover
            .clone_from(&self.node_failover);
        let (outcome, monitor) = Box::pin(run_postgres_ingest(PostgresRunParams {
            command_config: &self.command_config,
            nodes: &self.nodes,
            activations,
            writer_config,
            readiness,
            cancel: &self.cancel,
            endpoint_monitor: None,
        }))
        .await;
        outcome?;
        assert!(monitor.is_none());
        Ok(())
    }
}

fn postgres_ingest_test_context(target: Option<u32>) -> eyre::Result<PostgresIngestFixture> {
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let cancel = CancellationToken::new();
    let rpc_cancel = cancel.clone();
    let server =
        JsonRpcTestServer::start([method("getbestblockheightandhash").reply_with(move |_| {
            if target.is_none() {
                rpc_cancel.cancel();
            }
            RpcReply::result(serde_json::json!({"height": 1, "hash": vec![1_u8; 32]}))
        })])?;
    let label = if target.is_some() {
        "target"
    } else {
        "shutdown"
    };
    postgres_ingest_fixture(target, label, cancel, server)
}

fn postgres_ingest_fixture(
    target: Option<u32>,
    label: &str,
    cancel: CancellationToken,
    server: zinder_testkit::JsonRpcTestServer,
) -> eyre::Result<PostgresIngestFixture> {
    let temporary = tempfile::tempdir()?;
    let schema = format!("zpg_ingest_{}_{label}", std::process::id());
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let env = [
        ("ZINDER_DEPLOYMENT__PROFILE", "light-wallet".to_owned()),
        ("ZINDER_NETWORK__NAME", "zcash-regtest".to_owned()),
        ("ZINDER_NODE__JSON_RPC_ADDR", server.url()),
        ("ZINDER_STORAGE__ENGINE", "postgres".to_owned()),
        ("ZINDER_STORAGE__POSTGRES__WRITE_URL", url),
        ("ZINDER_STORAGE__POSTGRES__SCHEMA", schema),
        ("ZINDER_STORAGE__POSTGRES__SSL_MODE", "disable".to_owned()),
        ("ZINDER_STORAGE__SEGMENT_STORE__BACKEND", "fs".to_owned()),
        (
            "ZINDER_STORAGE__SEGMENT_STORE__PATH",
            temporary.path().display().to_string(),
        ),
    ]
    .map(|(key, setting)| (key.to_owned(), setting));
    let config = super::config::load_ingest_config_with_env(
        None,
        super::IngestConfigOverrides {
            target_height: target,
            ..Default::default()
        },
        env,
    )?;
    let (nodes, _) = zinder_source::NodeSet::new(json_rpc_endpoint(&server)?, []);
    Ok(PostgresIngestFixture {
        command_config: config,
        nodes,
        node_failover: None,
        cancel,
        _temporary: temporary,
        server,
    })
}

fn json_rpc_endpoint(
    server: &zinder_testkit::JsonRpcTestServer,
) -> eyre::Result<super::IngestNodeEndpoint> {
    Ok(super::IngestNodeEndpoint::ZebraJsonRpc(
        ZebraJsonRpcSource::new(
            zinder_core::Network::ZcashRegtest,
            server.url(),
            zinder_source::NodeAuth::None,
            Duration::from_secs(2),
        )?,
    ))
}

fn fixture_writer_config(
    fixture: &PostgresIngestFixture,
) -> eyre::Result<zinder_postgres::PostgresWriterConfig> {
    use crate::writer::postgres_writer::{
        build_postgres_pool_config, build_writable_segment_blob_store,
    };
    let config = &fixture.command_config;
    let pool = config
        .runtime_config
        .postgres_writer
        .as_ref()
        .ok_or_else(|| eyre::eyre!("missing fixture PostgreSQL settings"))?;
    let segments = config
        .runtime_config
        .segment_store
        .as_ref()
        .ok_or_else(|| eyre::eyre!("missing fixture segment store settings"))?;
    Ok(zinder_postgres::PostgresWriterConfig::new(
        build_postgres_pool_config(pool),
        build_writable_segment_blob_store(segments)?,
        "fixture",
    ))
}

async fn publish_postgres_ingest_test_baseline(
    config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
) -> eyre::Result<()> {
    use zinder_core::{BlockHash, BlockHeight, BlockId};

    let tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]));
    publish_postgres_ingest_test_chain(config, reorg, activations, &[tip], tip).await
}

/// Publishes a READY store that holds `chain`, starting at height 1, and
/// settles it through `settled_tip`.
async fn publish_postgres_ingest_test_chain(
    config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
    chain: &[zinder_core::BlockId],
    settled_tip: zinder_core::BlockId,
) -> eyre::Result<()> {
    use zinder_core::UnixTimestampMillis;
    use zinder_store::{CanonicalStoreBuildPlan, RawBlobRetention};

    let tip = *chain
        .last()
        .ok_or_else(|| eyre::eyre!("empty test chain"))?;
    let mut parent = activations.network().genesis_hash();
    let mut blocks = Vec::with_capacity(chain.len());
    for block_id in chain {
        blocks.push(test_build_block(*block_id, parent));
        parent = block_id.hash;
    }
    let plan =
        CanonicalStoreBuildPlan::complete(activations, 0, tip, RawBlobRetention::None, reorg)?;
    let mut builder =
        zinder_postgres::PostgresCanonicalBuilder::begin_construction(config, plan, [42; 32])
            .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(settled_tip, UnixTimestampMillis::new(1), activations)
        .await?;
    writer.release_lease().await?;
    Ok(())
}

/// An empty block with `block_id` and `parent` and a checkpoint at it.
fn test_build_block(
    block_id: zinder_core::BlockId,
    parent: zinder_core::BlockHash,
) -> zinder_store::CanonicalBuildBlock {
    use zinder_core::{
        BlockHeaderArtifact, CanonicalBlockFacts, CanonicalBlockFactsDigestVersion,
        CanonicalBlockReplayFormatVersion, ChainTipMetadata, CommitmentTreeCheckpoint,
        CommitmentTreeFrontiers, CompactBlockArtifact, CompactChainMetadata, SerializedBytesDigest,
        encode_canonical_block_replay,
    };

    let facts = CanonicalBlockFacts {
        block_header: BlockHeaderArtifact::new(
            block_id.height,
            block_id.hash,
            parent,
            [0; 32],
            [0; 32],
            1,
            0,
            [0; 32],
            4,
            0,
        ),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
        transactions: Vec::new(),
    };
    zinder_store::CanonicalBuildBlock {
        replay_envelope: encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::V1,
            CanonicalBlockFactsDigestVersion::V1,
        ),
        facts,
        compact_block: CompactBlockArtifact::empty(
            block_id,
            parent,
            1,
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        ),
        tip_metadata: ChainTipMetadata::new(0, 0, 0),
        tree_state_checkpoint: Some(CommitmentTreeCheckpoint::new(
            block_id,
            1,
            CommitmentTreeFrontiers::default(),
        )),
        transaction_blobs: Vec::new(),
        block_blob: None,
    }
}
