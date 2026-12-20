//! A batch replay read of sparse heights reads only the settled segments
//! that hold them and decodes no long stretch between them.

use zinder_postgres::PostgresCanonicalSnapshot;

use super::*;

/// Publishes a 200-block chain sealed in 32-block segments through block
/// 192, and returns the writer and the block hashes.
async fn sealed_chain(
    env: &PostgresTestEnv,
    activations: &NetworkUpgradeActivations,
) -> Result<(PostgresCanonicalWriter, Vec<BlockHash>)> {
    let blocks = build_synthetic_chain(activations.network(), 200, 7, false)?;
    let hashes = blocks
        .iter()
        .map(|block| block.facts.block_header.block_hash)
        .collect::<Vec<_>>();
    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        0,
        BlockId::new(BlockHeight::new(200), hashes[199]),
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    zinder_postgres::upgrade_canonical_schema(&env.write_pool_config(), activations.network())
        .await?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("writer-sparse-replay", 32, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _fence) = builder
        .finish_baseline(
            BlockId::new(BlockHeight::new(192), hashes[191]),
            UnixTimestampMillis::new(1_700_000_000_000),
            activations,
        )
        .await?;
    Ok((writer, hashes))
}

/// Runs `sql`, with `{schema}` naming the test schema, on a direct
/// connection.
pub(super) async fn execute(env: &PostgresTestEnv, sql: &str) -> Result<()> {
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let executed = client
        .batch_execute(&sql.replace("{schema}", &env.schema_name))
        .await;
    drop(client);
    driver.abort();
    Ok(executed?)
}

/// Checks that one batch read of `heights` returns each requested block, in
/// request order.
async fn assert_batch_reads(
    snapshot: &PostgresCanonicalSnapshot,
    heights: &[u32],
    hashes: &[BlockHash],
) -> Result<()> {
    let requested = heights
        .iter()
        .copied()
        .map(BlockHeight::new)
        .collect::<Vec<_>>();
    let read = snapshot
        .block_replay_facts_batch(&requested)
        .await?
        .into_iter()
        .map(|facts| facts.map(|facts| facts.block_header.block_hash))
        .collect::<Vec<_>>();
    let mut expected = Vec::with_capacity(heights.len());
    for height in heights {
        expected.push(hashes.get(usize::try_from(*height)? - 1).copied());
    }
    assert_eq!(read, expected);
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_batch_replay_read_skips_the_segments_and_blocks_between_sparse_heights() -> Result<()> {
    let env = PostgresTestEnv::setup("sparse_replay").await?;
    let activations = sample_regtest_upgrade_activations();
    let (_writer, hashes) = sealed_chain(&env, &activations).await?;
    let (_reader, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.settled_segment_catalog")
            .await?,
        6
    );

    // Blocks 5 and 30 share a segment but are too far apart to share a
    // section, 40 and 50 share both, no requested block lies in the segment
    // of blocks 65 through 96, and block 195 is in the live tail.
    let heights = [150, 5, 195, 40, 30, 100, 50];
    assert_batch_reads(&snapshot, &heights, &hashes).await?;

    // The read needs no header between two sections of one segment.
    execute(&env, "DELETE FROM {schema}.block_header WHERE height = 17").await?;
    assert_batch_reads(&snapshot, &heights, &hashes).await?;

    // It reads no catalog row of a segment that holds no requested block.
    execute(
        &env,
        "UPDATE {schema}.settled_segment_catalog SET end_hash = '\\x00'::bytea \
         WHERE start_height = 65",
    )
    .await?;
    assert_batch_reads(&snapshot, &heights, &hashes).await?;
    env.cleanup().await
}

/// A live-tail block below settled blocks of its segment, as a prune that
/// skipped a locked row leaves, does not widen the settled sections whose
/// headers the read loads.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_live_block_below_settled_blocks_leaves_their_sections_readable() -> Result<()> {
    let env = PostgresTestEnv::setup("mixed_replay").await?;
    let activations = sample_regtest_upgrade_activations();
    let (mut writer, _) = sealed_chain(&env, &activations).await?;
    // Appending through block 234 settles and seals blocks 193 through 224,
    // which the live tail keeps as the newest sealed span.
    let blocks = build_synthetic_chain(activations.network(), 234, 7, false)?;
    let hashes = blocks
        .iter()
        .map(|block| block.facts.block_header.block_hash)
        .collect::<Vec<_>>();
    for block in blocks.into_iter().skip(200) {
        let settled = block.facts.block_header.height.value() - 8;
        let settled_hash = hashes[usize::try_from(settled)? - 1];
        writer
            .commit_live_append(
                LiveAppendCommit {
                    block,
                    subtree_roots: Vec::new(),
                    settled_tip: BlockId::new(BlockHeight::new(settled), settled_hash),
                    created_at: UnixTimestampMillis::new(1_700_000_001_000),
                },
                &activations,
            )
            .await?;
    }
    writer.flush_background_sealer().await?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(224));
    execute(
        &env,
        "DELETE FROM {schema}.live_tail_block WHERE height BETWEEN 194 AND 224",
    )
    .await?;
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.live_tail_block WHERE height = 193")
            .await?,
        1,
        "block 193 stays in the live tail"
    );
    let (_reader, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;

    // Block 193 is read from the live tail, and 208 and 222 share a settled
    // section whose headers the read must load.
    assert_batch_reads(&snapshot, &[193, 208, 222], &hashes).await?;
    env.cleanup().await
}
