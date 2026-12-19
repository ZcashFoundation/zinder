use std::time::Instant;

use super::*;
use tokio_postgres::NoTls;
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
    SerializedBytesDigest, encode_canonical_block_replay,
};
use zinder_core::{
    CommitmentTreeCheckpoint, CommitmentTreeFrontiers, StandardFee, UnixTimestampMillis,
};
use zinder_postgres::{
    PostgresCanonicalBuilder, PostgresPoolConfig, PostgresReaderConfig, PostgresWriterConfig,
};
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_store::{
    CanonicalBuildBlock, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
};

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_standard_fee_uses_only_a_current_publication() -> Result<()> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let schema = format!("zpg_standard_fee_{}", std::process::id());
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    let driver = tokio::spawn(connection);
    let segments = tempfile::tempdir()?;
    let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
    let pool = PostgresPoolConfig::new(url.into(), &schema);
    let schedule = one_upgrade_per_height()?;
    let policy = CanonicalReorgPolicy::new(10)?;
    let config = PostgresWriterConfig::new(pool, blobs, "fee-test");
    let writer = build_store(config.clone(), &schedule, policy).await?;
    let (adapter, node) =
        fee_adapter(&config, &schedule, writer.event_fence().visible_tip()).await?;
    let publisher = writer.standard_fee_publisher(Arc::default());
    let epoch = writer.visible_epoch();
    let fee = StandardFee::new(2500, 7).ok_or_else(|| eyre!("invalid fixture fee"))?;
    assert!(publisher.publish(epoch, fee, Instant::now()).await?);
    let read = || async {
        adapter
            .get_standard_fee(Request::new(lightwalletd::Empty {}))
            .await
            .map(tonic::Response::into_inner)
    };
    let reply = read().await?;
    assert_eq!(reply.fee_zat, 2500);
    assert_eq!(reply.estimator_version, 7);
    assert!(node.requests()?.is_empty());

    let stale_fees = [
        "tip_height = tip_height + 1",
        "tip_hash = decode(repeat('00', 32), 'hex')",
        "observed_at = clock_timestamp() - interval '31 seconds'",
    ];
    for stale_fee in stale_fees {
        client
            .batch_execute(&format!(
                "UPDATE {schema}.canonical_standard_fee SET {stale_fee}"
            ))
            .await?;
        assert_eq!(read().await?.fee_zat, 1000);
        assert!(publisher.publish(epoch, fee, Instant::now()).await?);
    }

    client
        .batch_execute(&format!(
            "UPDATE {schema}.canonical_writer_fence SET lease_expires_at = clock_timestamp()"
        ))
        .await?;
    assert!(!publisher.publish(epoch, fee, Instant::now()).await?);
    assert_eq!(read().await?.fee_zat, 1000);
    let node_calls = node.requests_for("getstandardfee")?.len();
    assert_eq!(node_calls, stale_fees.len() + 1);
    let reopened = reopen_writer(&config, &schedule, policy).await?;
    assert!(!publisher.publish(epoch, fee, Instant::now()).await?);
    let replacement = reopened.standard_fee_publisher(Arc::default());
    assert!(replacement.publish(epoch, fee, Instant::now()).await?);
    assert_eq!(read().await?.fee_zat, 2500);
    assert_eq!(node.requests_for("getstandardfee")?.len(), node_calls);

    // Without the fee table, a reader asks the node and a writer refuses
    // the store.
    client
        .batch_execute(&format!("DROP TABLE {schema}.canonical_standard_fee"))
        .await?;
    assert_eq!(read().await?.fee_zat, 1000);
    assert_eq!(node.requests_for("getstandardfee")?.len(), node_calls + 1);
    let refusal = reopen_writer(&config, &schedule, policy)
        .await
        .err()
        .ok_or_else(|| eyre!("a writer opened a store without the fee table"))?;
    assert!(
        refusal
            .to_string()
            .contains("canonical_standard_fee is missing"),
        "{refusal}"
    );

    let dropped = zinder_testkit::postgres::drop_test_schema(&client, &schema).await;
    driver.abort();
    dropped.map_err(Into::into)
}

async fn reopen_writer(
    config: &PostgresWriterConfig,
    schedule: &zinder_core::NetworkUpgradeActivations,
    policy: CanonicalReorgPolicy,
) -> Result<zinder_postgres::PostgresCanonicalWriter, zinder_postgres::PostgresStoreError> {
    zinder_postgres::PostgresCanonicalWriter::open_ready(
        config.clone(),
        schedule.network(),
        RawBlobRetention::None,
        policy,
        schedule,
    )
    .await
}

async fn fee_adapter(
    config: &PostgresWriterConfig,
    schedule: &zinder_core::NetworkUpgradeActivations,
    tip: BlockId,
) -> Result<(
    LightwalletdGrpcAdapter<NodeBackedLightWallet>,
    JsonRpcTestServer,
)> {
    let network = schedule.network();
    let (_, snapshot, _) = zinder_postgres::PostgresCanonicalReader::open(
        PostgresReaderConfig::new(config.pool.clone(), Arc::clone(&config.blob_store), network),
    )
    .await?;
    let node = verifiable_node(
        schedule,
        tip.hash,
        [
            method("getbestblockheightandhash").reply_with(move |_| {
                RpcReply::result(json!({
                    "height": tip.height.value(), "hash": tip.hash.as_bytes(),
                }))
            }),
            method("getstandardfee").reply_with(|_| {
                RpcReply::result(json!({
                    "standard_fee": 1000, "version": 1,
                }))
            }),
        ],
    )?;
    let source =
        ZebraJsonRpcSource::new(network, node.url(), NodeAuth::None, Duration::from_secs(2))?;
    let adapter = LightwalletdGrpcAdapter::for_light_wallet(
        CanonicalReaderSlot::new(Arc::new(zinder_query::PostgresSnapshotReader::new(
            snapshot,
        ))),
        source,
        DEFAULT_TREE_STATE_REPLAY_WAIT,
        DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
        ForwardedReadLimit::default(),
    );
    Ok((adapter, node))
}

async fn build_store(
    config: PostgresWriterConfig,
    schedule: &zinder_core::NetworkUpgradeActivations,
    policy: CanonicalReorgPolicy,
) -> Result<zinder_postgres::PostgresCanonicalWriter> {
    let network = schedule.network();
    let chain = ChainFixture::new(network).extend_blocks(1);
    let block = chain
        .blocks()
        .first()
        .ok_or_else(|| eyre!("missing fixture block"))?;
    let tip = BlockId::new(block.height, block.hash);
    let plan = CanonicalStoreBuildPlan::complete(schedule, 0, tip, RawBlobRetention::None, policy)?;
    zinder_postgres::upgrade_canonical_schema(&config.pool, network).await?;
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(config, plan, [0x42; 32]).await?;
    builder
        .bulk_load_blocks(vec![empty_block(block, network)?], Vec::new())
        .await?;
    let (writer, _) = builder
        .finish_baseline(tip, UnixTimestampMillis::new(1), schedule)
        .await?;
    Ok(writer)
}

fn empty_block(
    block: &zinder_testkit::FixtureBlock,
    network: Network,
) -> Result<CanonicalBuildBlock> {
    let mut header = block.block_header_artifact();
    header.parent_hash = network.genesis_hash();
    let tip = BlockId::new(header.height, header.block_hash);
    let facts = CanonicalBlockFacts {
        block_header: header,
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
        transactions: Vec::new(),
    };
    let compact = block.compact_block_artifact();
    Ok(CanonicalBuildBlock {
        proof_input: None,
        replay_envelope: encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?,
        compact_block: zinder_core::CompactBlock::empty(
            tip,
            facts.block_header.parent_hash,
            block.block_time_seconds,
            compact.chain_metadata(),
        ),
        facts,
        tip_metadata: zinder_core::ChainTipMetadata::default(),
        tree_state_checkpoint: Some(CommitmentTreeCheckpoint::new(
            tip,
            block.block_time_seconds,
            CommitmentTreeFrontiers::default(),
        )),
        transaction_blobs: Vec::new(),
        block_blob: None,
    })
}
