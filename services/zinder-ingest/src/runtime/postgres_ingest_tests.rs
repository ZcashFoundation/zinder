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
    assert_successor_can_acquire(config, reorg, &activations).await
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
    assert_successor_can_acquire(fixture_config, reorg, &activations).await
}

async fn assert_successor_can_acquire(
    fixture_config: zinder_postgres::PostgresWriterConfig,
    reorg: zinder_store::CanonicalReorgPolicy,
    activations: &zinder_core::NetworkUpgradeActivations,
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
    assert_eq!(writer.event_fence().visible_tip().height.value(), 1);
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
    cancel: CancellationToken,
    _temporary: tempfile::TempDir,
    _server: zinder_testkit::JsonRpcTestServer,
}

impl PostgresIngestFixture {
    async fn run(
        &self,
        activations: Arc<zinder_core::NetworkUpgradeActivations>,
    ) -> eyre::Result<()> {
        use crate::writer::postgres_writer::{PostgresRunParams, run_postgres_ingest};

        let writer_config =
            super::canonical_writer_config(&self.command_config, Arc::clone(&activations));
        let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
        let (outcome, monitor) = Box::pin(run_postgres_ingest(PostgresRunParams {
            command_config: &self.command_config,
            nodes: &self.nodes,
            activations,
            writer_config,
            readiness: &readiness,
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
    let endpoint = super::IngestNodeEndpoint::ZebraJsonRpc(ZebraJsonRpcSource::new(
        zinder_core::Network::ZcashRegtest,
        server.url(),
        zinder_source::NodeAuth::None,
        Duration::from_secs(2),
    )?);
    let (nodes, _) = zinder_source::NodeSet::new(endpoint, []);
    Ok(PostgresIngestFixture {
        command_config: config,
        nodes,
        cancel,
        _temporary: temporary,
        _server: server,
    })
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
    use zinder_core::{
        BlockHash, BlockHeaderArtifact, BlockHeight, BlockId, CanonicalBlockFacts,
        CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion, ChainTipMetadata,
        CommitmentTreeCheckpoint, CommitmentTreeFrontiers, CompactBlockArtifact,
        CompactChainMetadata, SerializedBytesDigest, UnixTimestampMillis,
        encode_canonical_block_replay,
    };
    use zinder_store::{CanonicalBuildBlock, CanonicalStoreBuildPlan, RawBlobRetention};

    let tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]));
    let parent = activations.network().genesis_hash();
    let facts = CanonicalBlockFacts {
        block_header: BlockHeaderArtifact::new(
            tip.height, tip.hash, parent, [0; 32], [0; 32], 1, 0, [0; 32], 4, 0,
        ),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
        transactions: Vec::new(),
    };
    let block = CanonicalBuildBlock {
        replay_envelope: encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::V1,
            CanonicalBlockFactsDigestVersion::V1,
        ),
        facts,
        compact_block: CompactBlockArtifact::empty(
            tip,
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
            tip,
            1,
            CommitmentTreeFrontiers::default(),
        )),
        transaction_blobs: Vec::new(),
        block_blob: None,
    };
    let plan =
        CanonicalStoreBuildPlan::complete(activations, 0, tip, RawBlobRetention::None, reorg)?;
    let mut builder =
        zinder_postgres::PostgresCanonicalBuilder::begin_construction(config, plan, [42; 32])
            .await?;
    builder.bulk_load_blocks(vec![block], Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(tip, UnixTimestampMillis::new(1), activations)
        .await?;
    writer.release_lease().await?;
    Ok(())
}
