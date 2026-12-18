use super::*;
use crate::common::lookup_vectors::served_method_failures;
use zinder_core::{BlockHeightRange, UnixTimestampMillis};
use zinder_ingest::{
    CommitmentTreeSizes, RawBlobPolicy, position_canonical_block, prepare_canonical_block,
};
use zinder_postgres::{
    PostgresCanonicalBuilder, PostgresPoolConfig, PostgresReaderConfig, PostgresWriterConfig,
};
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_store::{
    CanonicalBuildBlock, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
};
use zinder_testkit::Nu8RegtestChain;

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
#[allow(
    clippy::too_many_lines,
    reason = "Tests NU8 height-133 settled+live-tail, fresh-vs-sealed, and RocksDB vs PostgreSQL parity in one scenario."
)]
async fn postgres_and_rocksdb_serve_identical_nu8_height_133_pq_compact_blocks() -> Result<()> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let chain = Nu8RegtestChain::load()?;
    let tip = chain.tip()?;
    let activations = chain.activations();

    // Build RocksDB canonical store with height 133 sealed (settled = 133) for byte comparison.
    let rocksdb_dir = tempfile::tempdir()?;
    let rocksdb_path = rocksdb_dir.path().join("canonical");
    let first = chain
        .source_blocks()
        .values()
        .next()
        .ok_or_else(|| eyre!("empty NU8 chain"))?;
    let tip_id = BlockId::new(tip.height, tip.hash);
    let rb_builder = zinder_store::RocksDbCanonicalBuilder::create_fresh(
        &rocksdb_path,
        CanonicalStoreBuildPlan::complete(
            activations,
            first.block_time_seconds.saturating_sub(1),
            tip_id,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(2)?,
        )?,
        zinder_store::RocksDbResourceBudget::for_local_tests(),
    )?;
    let source =
        zinder_testkit::MockNodeSource::from_blocks(chain.source_blocks().values().cloned())
            .with_checkpoints(chain.tree_state_checkpoints()?.into_values());
    let config = zinder_ingest::CanonicalConstructionConfig::for_local_tests(
        Duration::from_secs(5),
        Arc::new(activations.clone()),
    );
    let built = zinder_ingest::load_fresh_canonical(rb_builder, &source, &config).await?;
    let validated = built.builder.prepare_cold_certified_publication()?;
    let rb_pub = validated.prepare_baseline(zinder_store::CanonicalBaselinePublication::new(
        tip_id,
        UnixTimestampMillis::new(1_783_933_200_000),
    ))?;
    let rb_store = validated.publish_baseline(rb_pub)?;
    let rb_sec_dir = tempfile::tempdir()?;
    let rb_secondary =
        zinder_store::RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
            &rocksdb_path,
            rb_sec_dir.path(),
            activations.network(),
            zinder_store::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
            CanonicalReorgPolicy::new(2)?,
            zinder_store::RocksDbResourceBudget::for_local_tests(),
        )?;
    let rb_slot = CanonicalReaderSlot::new(Arc::new(zinder_query::RocksDbCanonicalReader::new(
        rb_secondary,
    )?));
    let rb_adapter = crate::common::light_wallet_adapter(rb_slot)?;

    // Build PostgreSQL canonical store in two modes:
    // 1) live tail covering height 133 (settled at 131, reorg window = 2)
    // 2) sealed covering height 133 (settled at 133)
    for (suffix, settled_height) in [("live_tail", BlockHeight::new(131)), ("sealed", tip.height)] {
        let schema = format!("zpg_compact_pq_{suffix}_{}", std::process::id());
        let segments = tempfile::tempdir()?;
        let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
        let pool = PostgresPoolConfig::new(url.clone().into(), &schema);
        let writer_cfg = PostgresWriterConfig::new(pool.clone(), blobs.clone(), "pq-parity");
        let policy = CanonicalReorgPolicy::new(2)?;
        let plan = CanonicalStoreBuildPlan::complete(
            activations,
            first.block_time_seconds.saturating_sub(1),
            tip_id,
            RawBlobRetention::All,
            policy,
        )?;
        let mut pg_builder =
            PostgresCanonicalBuilder::begin_construction(writer_cfg, plan, [0x42; 32]).await?;

        let mut checkpoints = chain.tree_state_checkpoints()?;
        let mut sizes = CommitmentTreeSizes::default();
        let mut build_blocks = Vec::new();
        for height_num in 1..=tip.height.value() {
            let height = BlockHeight::new(height_num);
            let src_block = chain
                .source_blocks()
                .get(&height)
                .ok_or_else(|| eyre!("missing fixture block {height_num}"))?;
            let prepared = prepare_canonical_block(src_block, activations, RawBlobPolicy::All)?;
            let positioned = position_canonical_block(prepared, &mut sizes)?;
            build_blocks.push(CanonicalBuildBlock {
                facts: positioned.facts,
                replay_envelope: positioned.replay_envelope,
                compact_block: positioned.compact_block,
                tip_metadata: positioned.tip_metadata,
                tree_state_checkpoint: checkpoints.remove(&height),
                transaction_blobs: positioned.retained_raw_blobs.transaction_blobs,
                block_blob: positioned.retained_raw_blobs.block_blob,
                proof_input: None,
            });
        }
        pg_builder
            .bulk_load_blocks(build_blocks, Vec::new())
            .await?;
        let settled_src = chain
            .source_blocks()
            .get(&settled_height)
            .ok_or_else(|| eyre!("missing settled block"))?;
        let settled_id = BlockId::new(settled_src.height, settled_src.hash);
        let (_writer, _fence) = pg_builder
            .finish_baseline(
                settled_id,
                UnixTimestampMillis::new(1_783_933_200_000),
                activations,
            )
            .await?;

        let reader_cfg = PostgresReaderConfig::new(pool, blobs, activations.network());
        let (_pg_reader_handle, snapshot, _fence_status) =
            zinder_postgres::PostgresCanonicalReader::open(reader_cfg).await?;
        let pg_slot = CanonicalReaderSlot::new(Arc::new(
            zinder_query::PostgresCanonicalReader::new(snapshot),
        ));
        let node = verifiable_node(
            activations,
            tip_id.hash,
            [
                method("getbestblockheightandhash").reply_with(move |_| {
                    RpcReply::result(serde_json::json!({
                        "height": tip_id.height.value(),
                        "hash": tip_id.hash.as_bytes(),
                    }))
                }),
                method("getaddressbalance").reply_with(|_| {
                    RpcReply::result(serde_json::json!({"balance": 0, "received": 0}))
                }),
            ],
        )?;
        let mut pg_adapter = LightwalletdGrpcAdapter::for_light_wallet(
            pg_slot,
            zinder_source::ZebraJsonRpcSource::new(
                activations.network(),
                node.url(),
                zinder_source::NodeAuth::None,
                Duration::from_secs(1),
            )?,
            zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
            zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
            zinder_query::ForwardedReadLimit::default(),
        );

        let rb_info = rb_adapter
            .get_lightd_info(Request::new(lightwalletd::Empty {}))
            .await?
            .into_inner();
        let pg_info = pg_adapter
            .get_lightd_info(Request::new(lightwalletd::Empty {}))
            .await?
            .into_inner();
        assert!(rb_info.pq_compact_support);
        assert!(pg_info.pq_compact_support);
        assert_post_quantum_lookups_stay_local(&pg_adapter, &node).await?;

        let id_133 = lightwalletd::BlockId {
            height: 133,
            hash: Vec::new(),
        };
        assert_eq!(
            pg_adapter
                .get_block(Request::new(id_133.clone()))
                .await?
                .into_inner(),
            rb_adapter
                .get_block(Request::new(id_133.clone()))
                .await?
                .into_inner(),
            "{suffix} GetBlock(133) parity mismatch"
        );
        assert_eq!(
            pg_adapter
                .get_block_nullifiers(Request::new(id_133.clone()))
                .await?
                .into_inner(),
            rb_adapter
                .get_block_nullifiers(Request::new(id_133))
                .await?
                .into_inner(),
            "{suffix} GetBlockNullifiers(133) parity mismatch"
        );

        for pool_types in [
            Vec::new(),
            vec![lightwalletd::PoolType::Transparent as i32],
            vec![lightwalletd::PoolType::PqTransparent as i32],
            vec![
                lightwalletd::PoolType::Transparent as i32,
                lightwalletd::PoolType::PqTransparent as i32,
            ],
        ] {
            let range_req = lightwalletd::BlockRange {
                start: Some(lightwalletd::BlockId {
                    height: 120,
                    hash: Vec::new(),
                }),
                end: Some(lightwalletd::BlockId {
                    height: 133,
                    hash: Vec::new(),
                }),
                pool_types: pool_types.clone(),
            };
            let pg_blocks = pg_adapter
                .get_block_range(Request::new(range_req.clone()))
                .await?
                .into_inner()
                .collect::<Result<Vec<_>, _>>()
                .await?;
            let rb_blocks = rb_adapter
                .get_block_range(Request::new(range_req))
                .await?
                .into_inner()
                .collect::<Result<Vec<_>, _>>()
                .await?;
            assert_eq!(
                pg_blocks, rb_blocks,
                "{suffix} GetBlockRange parity mismatch for {pool_types:?}"
            );
        }
        let _ = (
            &mut pg_adapter,
            BlockHeightRange::inclusive(tip.height, tip.height),
            &source,
        );
        let (client, pg_conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        let conn_task = tokio::spawn(async move {
            let _ = pg_conn.await;
        });
        zinder_testkit::postgres::drop_test_schema(&client, &schema).await?;
        conn_task.abort();
    }
    drop(rb_store);
    Ok(())
}

/// A PostgreSQL-backed adapter refuses post-quantum lookups even when its
/// node answers the support probe with a balance.
async fn assert_post_quantum_lookups_stay_local(
    adapter: &LightwalletdGrpcAdapter<NodeBackedLightWallet>,
    node: &JsonRpcTestServer,
) -> Result<()> {
    let cancel = CancellationToken::new();
    let probe = adapter.spawn_post_quantum_support_probe(Duration::from_millis(5), cancel.clone());
    // The second probe starts only after the first answer is applied.
    tokio::time::timeout(Duration::from_secs(20), async {
        while node.requests_for("getaddressbalance")?.len() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok::<_, eyre::Report>(())
    })
    .await??;
    cancel.cancel();
    probe.await?;

    let lightd_info = adapter
        .get_lightd_info(Request::new(lightwalletd::Empty {}))
        .await?
        .into_inner();
    assert!(!lightd_info.pq_transparent_support);
    let lookup =
        zinder_core::wire::encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0x5a; 32]);
    for (address, expected) in [
        (format!("{lookup}!"), Code::InvalidArgument),
        (lookup, Code::Unimplemented),
    ] {
        for (method, failure) in served_method_failures(adapter.clone(), &address).await? {
            assert_eq!(
                failure.as_ref().map(tonic::Status::code),
                Some(expected),
                "{method}: {failure:?}"
            );
        }
    }
    for forwarded in ["getaddressutxos", "getaddresstxids"] {
        assert!(node.requests_for(forwarded)?.is_empty(), "{forwarded}");
    }
    Ok(())
}
