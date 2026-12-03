//! Construction that seals settled chunks from memory stores the same rows and blobs as
//! construction that stages every block in `live_tail_block` first.

use super::*;

const TABLES: &[(&str, &str)] = &[
    ("settled_segment_catalog", "start_height"),
    ("block_header", "height"),
    ("live_tail_block", "height"),
    ("transaction_location", "transaction_id"),
    ("tree_state_checkpoint", "height"),
];

async fn build_store(
    env: &PostgresTestEnv,
    reorg_window_blocks: u32,
    tip_height: u32,
    settled_height: u32,
) -> Result<Vec<String>> {
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let blocks = build_synthetic_chain(network, tip_height, 7, true);
    let hash_at = |height: u32| -> Result<BlockHash> {
        blocks
            .get(usize::try_from(height - 1)?)
            .map(|block| block.facts.block_header.block_hash)
            .ok_or_else(|| eyre!("missing block {height}"))
    };
    let tip = BlockId::new(BlockHeight::new(tip_height), hash_at(tip_height)?);
    let settled = BlockId::new(BlockHeight::new(settled_height), hash_at(settled_height)?);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(reorg_window_blocks)?,
    )?;
    let cfg = env.writer_config("parity", 4, Duration::from_secs(30));
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(cfg, plan, CURSOR_AUTH_KEY).await?;
    let mut remaining = blocks.into_iter().peekable();
    while remaining.peek().is_some() {
        let batch: Vec<CanonicalBuildBlock> = remaining.by_ref().take(3).collect();
        builder.bulk_load_blocks(batch, Vec::new()).await?;
    }
    let (_writer, _fence) = builder
        .finish_baseline(
            settled,
            UnixTimestampMillis::new(1_700_000_010_000),
            &activations,
        )
        .await?;

    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let mut digests = Vec::new();
    for (table, order) in TABLES {
        let sql = format!(
            "SELECT count(*)::text || ':' || coalesce(md5(string_agg(t::text, '|' ORDER BY t.{order})), '') FROM {}.{table} t",
            env.schema_name
        );
        let row = client.query_one(&sql, &[]).await?;
        digests.push(format!("{table}={}", row.get::<_, String>(0)));
    }
    drop(client);
    driver.abort();
    Ok(digests)
}

fn blob_listing(env: &PostgresTestEnv) -> Result<Vec<(String, Vec<u8>)>> {
    let mut out = Vec::new();
    let mut stack = vec![env.segment_dir.path().to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir)? {
            let path = entry?.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                let rel = path
                    .strip_prefix(env.segment_dir.path())?
                    .to_string_lossy()
                    .into_owned();
                out.push((rel, std::fs::read(&path)?));
            }
        }
    }
    out.sort();
    Ok(out)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn memory_sealed_construction_matches_live_tail_sealing() -> Result<()> {
    // A reorg window longer than the chain leaves no chunk below `tip - window`, so every block
    // is staged in `live_tail_block`; a window of 5 seals the early chunks from memory.
    for (tip, settled) in [(23_u32, 21_u32), (23, 18), (9, 9), (40, 40)] {
        let staged_env = PostgresTestEnv::setup("seal_staged").await?;
        let staged = build_store(&staged_env, 100, tip, settled).await?;
        let staged_blobs = blob_listing(&staged_env)?;
        let memory_env = PostgresTestEnv::setup("seal_memory").await?;
        let memory = build_store(&memory_env, 5, tip, settled).await?;
        let memory_blobs = blob_listing(&memory_env)?;
        assert_eq!(
            staged, memory,
            "rows differ for tip {tip} settled {settled}"
        );
        assert_ne!(staged_blobs.len(), 0);
        assert_eq!(staged_blobs, memory_blobs, "blobs differ for tip {tip}");
        staged_env.cleanup().await?;
        memory_env.cleanup().await?;
    }
    Ok(())
}

/// Loads the first 12 blocks of the parity chain, sealing chunks from memory, and drops the
/// builder without publishing, as a writer crash during construction would.
async fn abandon_construction(env: &PostgresTestEnv) -> Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let blocks = build_synthetic_chain(activations.network(), 23, 7, true);
    let tip_hash = blocks
        .last()
        .map(|block| block.facts.block_header.block_hash)
        .ok_or_else(|| eyre!("missing tip"))?;
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        BlockId::new(BlockHeight::new(23), tip_hash),
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(5)?,
    )?;
    let cfg = env.writer_config("abandoned", 4, Duration::from_secs(1));
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(cfg, plan, CURSOR_AUTH_KEY).await?;
    let mut remaining = blocks.into_iter();
    for _ in 0..4 {
        let batch: Vec<CanonicalBuildBlock> = remaining.by_ref().take(3).collect();
        builder.bulk_load_blocks(batch, Vec::new()).await?;
    }
    drop(builder);
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn abandoned_construction_stays_unready_and_rebuilds_identically() -> Result<()> {
    let network = sample_regtest_upgrade_activations().network();
    let rebuilt_env = PostgresTestEnv::setup("seal_abandoned").await?;
    abandon_construction(&rebuilt_env).await?;
    let sealed_segments = rebuilt_env
        .count_query("SELECT COUNT(*) FROM {schema}.settled_segment_catalog")
        .await?;
    assert_eq!(
        sealed_segments, 3,
        "the abandoned build sealed chunks from memory"
    );
    assert!(!probe_ready_store(&rebuilt_env.read_pool_config(), network).await?);

    // Let the abandoned writer's lease expire, then construct over its rows and blobs.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let rebuilt = build_store(&rebuilt_env, 5, 23, 21).await?;
    let rebuilt_blobs = blob_listing(&rebuilt_env)?;
    assert!(probe_ready_store(&rebuilt_env.read_pool_config(), network).await?);

    let fresh_env = PostgresTestEnv::setup("seal_fresh").await?;
    let fresh = build_store(&fresh_env, 5, 23, 21).await?;
    let fresh_blobs = blob_listing(&fresh_env)?;
    assert_eq!(rebuilt, fresh);
    assert_eq!(rebuilt_blobs, fresh_blobs);
    rebuilt_env.cleanup().await?;
    fresh_env.cleanup().await
}
