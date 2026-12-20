//! Construction that seals settled chunks from memory stores the same rows and blobs as
//! construction that stages every block in `live_tail_block` first.

use super::*;

const TABLES: &[(&str, &str)] = &[
    ("settled_segment_catalog", "start_height"),
    ("settled_raw_block_segment_catalog", "start_height"),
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
    let blocks = build_synthetic_chain(network, tip_height, 7, true)?;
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
    zinder_postgres::upgrade_canonical_schema(&cfg.pool, activations.network()).await?;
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
    let blocks = build_synthetic_chain(activations.network(), 23, 7, true)?;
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
    zinder_postgres::upgrade_canonical_schema(&cfg.pool, activations.network()).await?;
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
    // The third chunk's seal may still be running when the builder drops, which aborts it.
    assert!(
        (2..=3).contains(&sealed_segments),
        "the abandoned build sealed chunks from memory, found {sealed_segments}"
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

/// Delegates to a real blob store but fails its `fail_at`-th put, counted from 1. With a
/// `release` gate, the failing put waits for the gate first, so its seal is still running.
#[derive(Debug)]
struct FailingPutStore {
    inner: Arc<dyn SegmentBlobStore>,
    puts: AtomicUsize,
    fail_at: usize,
    release: Option<Arc<tokio::sync::Notify>>,
}

#[async_trait::async_trait]
impl SegmentBlobStore for FailingPutStore {
    async fn put(&self, key: SegmentBlobKey, content: Bytes) -> Result<(), SegmentBlobError> {
        if self.puts.fetch_add(1, Ordering::SeqCst) + 1 == self.fail_at {
            if let Some(release) = &self.release {
                release.notified().await;
            }
            return Err(SegmentBlobError::Transport {
                operation: "PUT",
                reason: "injected seal upload failure".to_owned(),
                retryable: false,
            });
        }
        self.inner.put(key, content).await
    }

    async fn head(&self, key: SegmentBlobKey) -> Result<Option<u64>, SegmentBlobError> {
        self.inner.head(key).await
    }

    async fn read_range(
        &self,
        key: SegmentBlobKey,
        expected_len: u64,
        offset: u64,
        len: usize,
    ) -> Result<Bytes, SegmentBlobError> {
        self.inner.read_range(key, expected_len, offset, len).await
    }

    async fn verify(&self, key: SegmentBlobKey, expected_len: u64) -> Result<(), SegmentBlobError> {
        self.inner.verify(key, expected_len).await
    }

    async fn usage(&self) -> Result<Option<SegmentBlobStoreUsage>, SegmentBlobError> {
        self.inner.usage().await
    }
}

#[derive(Debug, PartialEq, Eq)]
enum SealFailureSurface {
    BulkLoad,
    FinishBaseline,
}

/// A construction over the 23-block failure chain whose blob store fails put `fail_at`,
/// after waiting for `release` when one is given.
async fn begin_failing_construction(
    env: &PostgresTestEnv,
    fail_at: usize,
    release: Option<Arc<tokio::sync::Notify>>,
) -> Result<(PostgresCanonicalBuilder, Vec<CanonicalBuildBlock>, BlockId)> {
    let activations = sample_regtest_upgrade_activations();
    let blocks = build_synthetic_chain(activations.network(), 23, 7, true)?;
    let hash_at = |height: u32| -> Result<BlockHash> {
        blocks
            .get(usize::try_from(height - 1)?)
            .map(|block| block.facts.block_header.block_hash)
            .ok_or_else(|| eyre!("missing block {height}"))
    };
    let tip = BlockId::new(BlockHeight::new(23), hash_at(23)?);
    let settled = BlockId::new(BlockHeight::new(21), hash_at(21)?);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(5)?,
    )?;
    let mut cfg = env.writer_config("failing", 4, Duration::from_secs(1));
    cfg.blob_store = Arc::new(FailingPutStore {
        inner: Arc::clone(&env.blob_store),
        puts: AtomicUsize::new(0),
        fail_at,
        release,
    });
    zinder_postgres::upgrade_canonical_schema(&cfg.pool, activations.network()).await?;
    let builder = PostgresCanonicalBuilder::begin_construction(cfg, plan, CURSOR_AUTH_KEY).await?;
    Ok((builder, blocks, settled))
}

/// Builds the parity chain through a blob store that fails one put, and reports which builder
/// call returned the failure.
async fn build_with_failing_put(
    env: &PostgresTestEnv,
    fail_at: usize,
    hold_until_publication: bool,
) -> Result<SealFailureSurface> {
    let activations = sample_regtest_upgrade_activations();
    let release = hold_until_publication.then(|| Arc::new(tokio::sync::Notify::new()));
    let (mut builder, blocks, settled) =
        begin_failing_construction(env, fail_at, release.clone()).await?;
    let mut remaining = blocks.into_iter().peekable();
    while remaining.peek().is_some() {
        let batch: Vec<CanonicalBuildBlock> = remaining.by_ref().take(3).collect();
        match builder.bulk_load_blocks(batch, Vec::new()).await {
            Ok(()) => {}
            Err(PostgresStoreError::SegmentStore { .. }) => {
                refuses_work_after_failed_seal(builder, remaining.collect(), settled).await?;
                return Ok(SealFailureSurface::BulkLoad);
            }
            Err(other) => return Err(other.into()),
        }
    }
    if let Some(release) = &release {
        release.notify_one();
    }
    match builder
        .finish_baseline(
            settled,
            UnixTimestampMillis::new(1_700_000_010_000),
            &activations,
        )
        .await
    {
        Ok(_) => Err(eyre!("construction published despite a failed seal upload")),
        Err(PostgresStoreError::SegmentStore { .. }) => Ok(SealFailureSurface::FinishBaseline),
        Err(other) => Err(other.into()),
    }
}

/// Checks that a builder whose seal failed refuses another batch and publication, so no
/// later seal can extend a catalog with a missing chunk.
async fn refuses_work_after_failed_seal(
    mut builder: PostgresCanonicalBuilder,
    remaining: Vec<CanonicalBuildBlock>,
    settled: BlockId,
) -> Result<()> {
    if !remaining.is_empty() {
        match builder.bulk_load_blocks(remaining, Vec::new()).await {
            Err(PostgresStoreError::InvalidRequest { reason })
                if reason.contains("seal failed") => {}
            other => {
                return Err(eyre!(
                    "builder loaded a batch after a failed seal: {other:?}"
                ));
            }
        }
    }
    match builder
        .finish_baseline(
            settled,
            UnixTimestampMillis::new(1_700_000_010_000),
            &sample_regtest_upgrade_activations(),
        )
        .await
    {
        Err(PostgresStoreError::InvalidRequest { reason }) if reason.contains("seal failed") => {
            Ok(())
        }
        Ok(_) => Err(eyre!("builder published after a failed seal")),
        Err(other) => Err(eyre!(
            "unexpected publication error after a failed seal: {other}"
        )),
    }
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn cancelled_seal_wait_refuses_further_work() -> Result<()> {
    let env = PostgresTestEnv::setup("seal_cancel").await?;
    // Put 4 starts the second chunk and never returns, so the batch that must start the third
    // chunk's seal waits on it until the timeout cancels that call and aborts the seal.
    let release = Arc::new(tokio::sync::Notify::new());
    let (mut builder, blocks, settled) = begin_failing_construction(&env, 4, Some(release)).await?;
    let mut remaining = blocks.into_iter().peekable();
    let mut cancelled = false;
    while remaining.peek().is_some() {
        let batch: Vec<CanonicalBuildBlock> = remaining.by_ref().take(3).collect();
        match tokio::time::timeout(
            Duration::from_secs(2),
            builder.bulk_load_blocks(batch, Vec::new()),
        )
        .await
        {
            Ok(loaded) => loaded?,
            Err(_elapsed) => {
                cancelled = true;
                break;
            }
        }
    }
    if !cancelled {
        return Err(eyre!("no batch waited on the held seal"));
    }
    refuses_work_after_failed_seal(builder, remaining.collect(), settled).await?;
    let network = sample_regtest_upgrade_activations().network();
    assert!(!probe_ready_store(&env.read_pool_config(), network).await?);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn failed_overlapping_seal_stays_unready_and_rebuilds_identically() -> Result<()> {
    let network = sample_regtest_upgrade_activations().network();
    let fresh_env = PostgresTestEnv::setup("seal_fail_fresh").await?;
    let fresh = build_store(&fresh_env, 5, 23, 21).await?;
    let fresh_blobs = blob_listing(&fresh_env)?;

    // Each chunk uploads three blobs. Put 4 starts the second chunk, whose seal runs beside the
    // next batch inserts; put 10 starts the last memory chunk, held until publication joins it.
    let cases = [
        ("seal_fail_load", 4, false, SealFailureSurface::BulkLoad, 1),
        (
            "seal_fail_publish",
            10,
            true,
            SealFailureSurface::FinishBaseline,
            3,
        ),
    ];
    for (slug, fail_at, hold, expected_surface, committed_segments) in cases {
        let env = PostgresTestEnv::setup(slug).await?;
        let surface = build_with_failing_put(&env, fail_at, hold).await?;
        assert_eq!(
            surface, expected_surface,
            "failure surface for put {fail_at}"
        );
        let catalog_rows = env
            .count_query("SELECT COUNT(*) FROM {schema}.settled_segment_catalog")
            .await?;
        assert_eq!(
            catalog_rows, committed_segments,
            "only chunks before the failed seal are cataloged"
        );
        assert!(!probe_ready_store(&env.read_pool_config(), network).await?);

        // Let the failed writer's lease expire, then construct over its rows and blobs.
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let rebuilt = build_store(&env, 5, 23, 21).await?;
        assert!(probe_ready_store(&env.read_pool_config(), network).await?);
        assert_eq!(rebuilt, fresh, "rows differ after failing put {fail_at}");
        assert_eq!(
            blob_listing(&env)?,
            fresh_blobs,
            "blobs differ after failing put {fail_at}"
        );
        env.cleanup().await?;
    }
    fresh_env.cleanup().await
}

type SealedCoreDigestRow = (i64, i64, Vec<u8>, Option<Vec<u8>>);

async fn seal_retention_parity_digests(
    slug: &str,
    retention: RawBlobRetention,
) -> Result<Vec<SealedCoreDigestRow>> {
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let env = PostgresTestEnv::setup(slug).await?;
    let mut blocks = build_synthetic_chain(network, 9, 8, true)?;
    if retention == RawBlobRetention::None {
        for block in &mut blocks {
            block.block_blob = None;
            block.transaction_blobs.clear();
        }
    }
    let tip = BlockId::new(
        blocks[8].facts.block_header.height,
        blocks[8].facts.block_header.block_hash,
    );
    let settled_tip = BlockId::new(
        blocks[7].facts.block_header.height,
        blocks[7].facts.block_header.block_hash,
    );
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        retention,
        CanonicalReorgPolicy::new(1)?,
    )?;
    let cfg = env.writer_config("xeng", 4, Duration::from_secs(30));
    zinder_postgres::upgrade_canonical_schema(&cfg.pool, network).await?;
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(cfg, plan, CURSOR_AUTH_KEY).await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (_writer, _fence) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_010_000),
            &activations,
        )
        .await?;

    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let core_rows = client
        .query(
            &format!(
                "SELECT start_height, end_height, shielded_file_sha256, supplement_file_sha256 \
                 FROM {}.settled_segment_catalog ORDER BY start_height",
                env.schema_name
            ),
            &[],
        )
        .await?;
    let raw_count = env
        .count_query("SELECT COUNT(*) FROM {schema}.settled_raw_block_segment_catalog")
        .await?;
    let digests: Vec<SealedCoreDigestRow> = core_rows
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect();
    assert_eq!(digests.len(), 2);
    assert_eq!(
        raw_count,
        if retention == RawBlobRetention::All {
            2
        } else {
            0
        }
    );
    drop(client);
    driver.abort();
    env.cleanup().await?;
    Ok(digests)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn cross_engine_sealing_matches_rocksdb_catalog_across_retention_modes() -> Result<()> {
    let none_digests = seal_retention_parity_digests("xeng_none", RawBlobRetention::None).await?;
    let all_digests = seal_retention_parity_digests("xeng_all", RawBlobRetention::All).await?;
    assert_eq!(
        none_digests, all_digests,
        "ZSHRNG01 and ZSTSUP01 SHA-256 digests must match across RawBlobRetention::None and All"
    );
    Ok(())
}
