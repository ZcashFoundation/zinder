use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use eyre::{Result, eyre};
use tokio::sync::{Notify, Semaphore};
use zinder_core::{BlockHeight, BlockId, NetworkUpgradeActivations, UnixTimestampMillis};
use zinder_postgres::{
    LiveAppendCommit, PostgresCanonicalBuilder, PostgresCanonicalReader, PostgresCanonicalWriter,
    PostgresStoreError, PostgresWriterConfig,
};
use zinder_segment_store::{
    SegmentBlobError, SegmentBlobKey, SegmentBlobStore, SegmentBlobStoreUsage,
};
use zinder_store::{
    CanonicalBuildBlock, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
};
use zinder_testkit::sample_regtest_upgrade_activations;

use super::{CURSOR_AUTH_KEY, PostgresTestEnv, build_synthetic_block, build_synthetic_chain};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug)]
struct ControlledPutBlobStore {
    inner: Arc<dyn SegmentBlobStore>,
    fail_puts: AtomicBool,
    block_puts: AtomicBool,
    put_started: Notify,
    put_finished: Notify,
    release_puts: Semaphore,
    put_calls: AtomicUsize,
    completed_puts: AtomicUsize,
}

impl ControlledPutBlobStore {
    fn new(inner: Arc<dyn SegmentBlobStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fail_puts: AtomicBool::new(false),
            block_puts: AtomicBool::new(false),
            put_started: Notify::new(),
            put_finished: Notify::new(),
            release_puts: Semaphore::new(0),
            put_calls: AtomicUsize::new(0),
            completed_puts: AtomicUsize::new(0),
        })
    }

    fn set_fail_puts(&self, fail: bool) {
        self.fail_puts.store(fail, Ordering::SeqCst);
    }

    fn set_block_puts(&self, block: bool) {
        self.block_puts.store(block, Ordering::SeqCst);
    }

    fn release_blocked_puts(&self, permits: usize) {
        self.release_puts.add_permits(permits);
    }

    async fn wait_for_put_calls(&self, expected: usize) -> Result<()> {
        tokio::time::timeout(TEST_TIMEOUT, async {
            while self.put_calls.load(Ordering::SeqCst) < expected {
                self.put_started.notified().await;
            }
        })
        .await?;
        Ok(())
    }

    async fn wait_for_completed_puts(&self, expected: usize) -> Result<()> {
        tokio::time::timeout(TEST_TIMEOUT, async {
            while self.completed_puts.load(Ordering::SeqCst) < expected {
                self.put_finished.notified().await;
            }
        })
        .await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl SegmentBlobStore for ControlledPutBlobStore {
    async fn put(&self, key: SegmentBlobKey, content: Bytes) -> Result<(), SegmentBlobError> {
        self.put_calls.fetch_add(1, Ordering::SeqCst);
        self.put_started.notify_waiters();
        if self.fail_puts.load(Ordering::SeqCst) {
            return Err(SegmentBlobError::Transport {
                operation: "put",
                reason: "injected object-store outage".to_owned(),
                retryable: true,
            });
        }
        if self.block_puts.load(Ordering::SeqCst) {
            let permit =
                self.release_puts
                    .acquire()
                    .await
                    .map_err(|_| SegmentBlobError::Transport {
                        operation: "put",
                        reason: "put release semaphore closed".to_owned(),
                        retryable: true,
                    })?;
            permit.forget();
        }
        self.inner.put(key, content).await?;
        self.completed_puts.fetch_add(1, Ordering::SeqCst);
        self.put_finished.notify_waiters();
        Ok(())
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

fn writer_config_with_store(
    env: &PostgresTestEnv,
    owner: &str,
    segment_blocks: u32,
    blob_store: Arc<dyn SegmentBlobStore>,
) -> PostgresWriterConfig {
    let mut cfg = PostgresWriterConfig::new(env.write_pool_config(), blob_store, owner);
    cfg.lease_ttl = Duration::from_secs(30);
    cfg.segment_blocks = segment_blocks;
    cfg
}

async fn build_live_baseline(
    env: &PostgresTestEnv,
    activations: &NetworkUpgradeActivations,
    segment_blocks: u32,
    blocks: Vec<CanonicalBuildBlock>,
    blob_store: Arc<dyn SegmentBlobStore>,
) -> Result<PostgresCanonicalWriter> {
    const REORG_WINDOW: u32 = 1;
    let last = blocks
        .last()
        .ok_or_else(|| eyre!("baseline requires at least one block"))?;
    let tip = BlockId::new(
        last.facts.block_header.height,
        last.facts.block_header.block_hash,
    );
    let settled_idx = blocks
        .len()
        .saturating_sub(1 + usize::try_from(REORG_WINDOW)?);
    let settled_blk = &blocks[settled_idx];
    let settled_tip = BlockId::new(
        settled_blk.facts.block_header.height,
        settled_blk.facts.block_header.block_hash,
    );
    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
    )?;
    zinder_postgres::upgrade_canonical_schema(&env.write_pool_config(), activations.network())
        .await?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        writer_config_with_store(env, "async-sealer-init", segment_blocks, blob_store),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            activations,
        )
        .await?;
    Ok(writer)
}

async fn append_one(
    writer: &mut PostgresCanonicalWriter,
    activations: &NetworkUpgradeActivations,
    block: CanonicalBuildBlock,
    settled_tip: BlockId,
) -> Result<()> {
    let ts = 1_700_000_100_000 + u64::from(block.facts.block_header.height.value()) * 1_000;
    writer
        .commit_live_append(
            LiveAppendCommit {
                block,
                subtree_roots: Vec::new(),
                settled_tip,
                created_at: UnixTimestampMillis::new(ts),
            },
            activations,
        )
        .await?;
    Ok(())
}

async fn catalog_row_count(env: &PostgresTestEnv) -> Result<i64> {
    env.count_query("SELECT COUNT(*) FROM {schema}.settled_segment_catalog")
        .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn async_sealer_recovers_after_crash_between_blob_upload_and_catalog_commit() -> Result<()> {
    let env = PostgresTestEnv::setup("async_crash_after_put").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let mut chain = build_synthetic_chain(network, 8, 8, false)?;
    let ids: Vec<BlockId> = chain
        .iter()
        .map(|blk| {
            BlockId::new(
                blk.facts.block_header.height,
                blk.facts.block_header.block_hash,
            )
        })
        .collect();
    let controlled = ControlledPutBlobStore::new(Arc::clone(&env.blob_store));
    let initial: Vec<_> = chain.drain(0..4).collect();
    let mut writer = build_live_baseline(
        &env,
        &activations,
        3,
        initial,
        Arc::clone(&controlled) as Arc<dyn SegmentBlobStore>,
    )
    .await?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(3));
    let baseline_puts = controlled.completed_puts.load(Ordering::SeqCst);

    // Allow the first blob of stride 4..=6 to finish uploading while blocking the second blob
    // so the writer crashes after durable blob upload and before the catalog commit.
    controlled.set_block_puts(true);
    controlled.release_blocked_puts(1);
    for (idx, blk) in chain.into_iter().take(3).enumerate() {
        let settled_id = ids[3 + idx];
        append_one(&mut writer, &activations, blk, settled_id).await?;
    }
    controlled
        .wait_for_completed_puts(baseline_puts + 1)
        .await?;
    assert_eq!(catalog_row_count(&env).await?, 1);

    // Simulate process crash before catalog commit by dropping the writer without flushing.
    drop(writer);
    controlled.set_block_puts(false);
    controlled.release_blocked_puts(4);

    // Reopening with an unsealed settled suffix automatically seals stride 4..=6 and reuses blobs.
    let reopened = PostgresCanonicalWriter::open_ready(
        writer_config_with_store(&env, "async-sealer-init", 3, Arc::clone(&env.blob_store)),
        network,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(1)?,
        &activations,
    )
    .await?;
    reopened.flush_background_sealer().await?;
    assert_eq!(reopened.sealed_tip_height(), BlockHeight::new(6));
    assert_eq!(catalog_row_count(&env).await?, 2);

    let (reader, _, _) = PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    let (snap, _) = reader.refresh_snapshot().await?;
    assert_eq!(snap.chain_epoch().visible_tip_height, BlockHeight::new(7));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn async_sealer_surfaces_fence_loss_during_in_flight_upload() -> Result<()> {
    let env = PostgresTestEnv::setup("async_fence_lost").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let mut chain = build_synthetic_chain(network, 8, 8, false)?;
    let ids: Vec<BlockId> = chain
        .iter()
        .map(|blk| {
            BlockId::new(
                blk.facts.block_header.height,
                blk.facts.block_header.block_hash,
            )
        })
        .collect();
    let controlled = ControlledPutBlobStore::new(Arc::clone(&env.blob_store));
    let initial: Vec<_> = chain.drain(0..4).collect();
    let mut stale_writer = build_live_baseline(
        &env,
        &activations,
        3,
        initial,
        Arc::clone(&controlled) as Arc<dyn SegmentBlobStore>,
    )
    .await?;
    let baseline_puts = controlled.put_calls.load(Ordering::SeqCst);

    // Block stride 4..=6 upload so the stale writer is mid-upload when a successor preempts it.
    controlled.set_block_puts(true);
    for (idx, blk) in chain.drain(0..3).enumerate() {
        append_one(&mut stale_writer, &activations, blk, ids[3 + idx]).await?;
    }
    controlled.wait_for_put_calls(baseline_puts + 1).await?;

    // A successor instance for the writer slot preempts the lease and seals stride 4..=6 cleanly.
    let successor = PostgresCanonicalWriter::open_ready(
        writer_config_with_store(&env, "async-sealer-init", 3, Arc::clone(&env.blob_store)),
        network,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(1)?,
        &activations,
    )
    .await?;
    successor.flush_background_sealer().await?;
    assert_eq!(successor.sealed_tip_height(), BlockHeight::new(6));
    assert_eq!(catalog_row_count(&env).await?, 2);

    // Unblock the stale writer's upload; its catalog commit must fail with WriterFenceLost.
    controlled.set_block_puts(false);
    controlled.release_blocked_puts(8);
    let flush_error = stale_writer.flush_background_sealer().await;
    assert!(
        matches!(flush_error, Err(PostgresStoreError::WriterFenceLost { .. })),
        "expected WriterFenceLost from stale background sealer, got {flush_error:?}"
    );
    let blk8 = chain
        .into_iter()
        .next()
        .ok_or_else(|| eyre!("missing block 8"))?;
    let append_error = append_one(&mut stale_writer, &activations, blk8, ids[6]).await;
    assert!(
        matches!(
            append_error
                .err()
                .and_then(|err| err.downcast::<PostgresStoreError>().ok()),
            Some(PostgresStoreError::WriterFenceLost { .. })
        ),
        "stale writer must surface WriterFenceLost on subsequent live append"
    );
    assert_eq!(catalog_row_count(&env).await?, 2);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn async_sealer_enforces_backlog_ceiling_during_object_store_outage() -> Result<()> {
    let env = PostgresTestEnv::setup("async_outage_backlog").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let mut chain = build_synthetic_chain(network, 12, 12, false)?;
    let ids: Vec<BlockId> = chain
        .iter()
        .map(|blk| {
            BlockId::new(
                blk.facts.block_header.height,
                blk.facts.block_header.block_hash,
            )
        })
        .collect();
    let controlled = ControlledPutBlobStore::new(Arc::clone(&env.blob_store));
    let initial: Vec<_> = chain.drain(0..4).collect();
    let writer = build_live_baseline(
        &env,
        &activations,
        3,
        initial,
        Arc::clone(&controlled) as Arc<dyn SegmentBlobStore>,
    )
    .await?;
    writer.release_lease().await?;

    let mut cfg = writer_config_with_store(
        &env,
        "async-backlog-owner",
        3,
        Arc::clone(&controlled) as Arc<dyn SegmentBlobStore>,
    );
    cfg = cfg.with_max_unsealed_settled_blocks(6);
    let mut writer = PostgresCanonicalWriter::open_ready(
        cfg,
        network,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(1)?,
        &activations,
    )
    .await?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(3));

    // Inject object-store outage: blocks 5..=10 advance settled_tip from 4..=9 (backlog <= 6).
    controlled.set_fail_puts(true);
    let mut remaining = chain.into_iter();
    for settled_h in 4..=9_usize {
        let blk = remaining
            .next()
            .ok_or_else(|| eyre!("missing block for settled_h {settled_h}"))?;
        append_one(&mut writer, &activations, blk, ids[settled_h - 1]).await?;
    }
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(3));

    // Settling height 10 pushes unsealed backlog to 7 > 6 and must fail with backpressure.
    let blk11_first = remaining.next().ok_or_else(|| eyre!("missing block 11"))?;
    let rejected = writer
        .commit_live_append(
            LiveAppendCommit {
                block: blk11_first,
                subtree_roots: Vec::new(),
                settled_tip: ids[9],
                created_at: UnixTimestampMillis::new(1_700_000_200_000),
            },
            &activations,
        )
        .await;
    assert!(
        matches!(rejected, Err(PostgresStoreError::PublicationRefused { .. })),
        "expected backlog backpressure PublicationRefused, got {rejected:?}"
    );

    // Recover the object store, flush the sealer, and confirm block 11 now succeeds.
    controlled.set_fail_puts(false);
    writer.flush_background_sealer().await?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(9));
    assert_eq!(catalog_row_count(&env).await?, 3);
    let blk11_retry = build_synthetic_block(11, 12, ids[9].hash, false)?;
    append_one(&mut writer, &activations, blk11_retry, ids[9]).await?;
    assert_eq!(
        writer.visible_epoch().visible_tip_height,
        BlockHeight::new(11)
    );
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn async_sealer_allows_live_reorg_while_seal_is_in_flight() -> Result<()> {
    let env = PostgresTestEnv::setup("async_reorg_in_flight").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let mut chain = build_synthetic_chain(network, 8, 8, false)?;
    let ids: Vec<BlockId> = chain
        .iter()
        .map(|blk| {
            BlockId::new(
                blk.facts.block_header.height,
                blk.facts.block_header.block_hash,
            )
        })
        .collect();
    let controlled = ControlledPutBlobStore::new(Arc::clone(&env.blob_store));
    let initial: Vec<_> = chain.drain(0..4).collect();
    let mut writer = build_live_baseline(
        &env,
        &activations,
        3,
        initial,
        Arc::clone(&controlled) as Arc<dyn SegmentBlobStore>,
    )
    .await?;
    let baseline_puts = controlled.put_calls.load(Ordering::SeqCst);

    // Append blocks 5..=7 (settled_tip advances to 6 -> triggers background seal of 4..=6).
    controlled.set_block_puts(true);
    for (idx, blk) in chain.drain(0..3).enumerate() {
        append_one(&mut writer, &activations, blk, ids[3 + idx]).await?;
    }
    controlled.wait_for_put_calls(baseline_puts + 1).await?;

    // Reorg unsettled height 7 while stride 4..=6 is still blocked in R2 upload.
    let fork_blk7 = build_synthetic_block(7, 99, ids[5].hash, false)?;
    let fork_hash = fork_blk7.facts.block_header.block_hash;
    let reorg_fence = tokio::time::timeout(
        TEST_TIMEOUT,
        writer.commit_live_replacement(
            BlockHeight::new(7),
            vec![(fork_blk7, Vec::new())],
            &activations,
            UnixTimestampMillis::new(1_700_000_300_000),
        ),
    )
    .await??;
    assert_eq!(
        reorg_fence.visible_tip(),
        BlockId::new(BlockHeight::new(7), fork_hash)
    );
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(3));

    // Unblock stride 4..=6 upload and verify both the sealed stride and reorged tip are valid.
    controlled.set_block_puts(false);
    controlled.release_blocked_puts(8);
    writer.flush_background_sealer().await?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(6));
    assert_eq!(catalog_row_count(&env).await?, 2);

    let (reader, _, _) = PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    let (snap, _) = reader.refresh_snapshot().await?;
    assert_eq!(snap.chain_epoch().visible_tip_height, BlockHeight::new(7));
    assert_eq!(snap.chain_epoch().visible_tip_hash, fork_hash);
    assert_eq!(
        snap.event_fence().sequence_digest(),
        reorg_fence.sequence_digest()
    );
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn async_sealer_keeps_4096_block_seal_boundary_commit_under_two_seconds() -> Result<()> {
    const STRIDE: u32 = 4_096;
    let env = PostgresTestEnv::setup("async_4096_boundary").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();

    let mut chain = build_synthetic_chain(network, STRIDE + 1, 7, false)?;
    let ids: Vec<BlockId> = chain
        .iter()
        .map(|blk| {
            BlockId::new(
                blk.facts.block_header.height,
                blk.facts.block_header.block_hash,
            )
        })
        .collect();
    // Baseline seals block 1 (`sealed_tip = 1`), leaving blocks 2..=4096 unsealed until
    // live-appending block 4097 advances `settled_tip` to the aligned 4,096 boundary.
    let initial: Vec<_> = chain.drain(0..2).collect();
    let mut writer = build_live_baseline(
        &env,
        &activations,
        STRIDE,
        initial,
        Arc::clone(&env.blob_store),
    )
    .await?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(1));

    let boundary_block = chain
        .pop()
        .ok_or_else(|| eyre!("missing 4097th boundary block"))?;
    for (idx, blk) in chain.into_iter().enumerate() {
        let settled_id = ids[1 + idx];
        append_one(&mut writer, &activations, blk, settled_id).await?;
    }
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(1));

    // Appending block 4097 advances settled_tip to 4096 (crossing the 4,096-block seal boundary).
    let commit_started = Instant::now();
    append_one(
        &mut writer,
        &activations,
        boundary_block,
        ids[usize::try_from(STRIDE - 1)?],
    )
    .await?;
    let commit_elapsed = commit_started.elapsed();
    assert!(
        commit_elapsed < Duration::from_secs(2),
        "4,096-block seal-boundary commit_live_append took {commit_elapsed:?}, exceeding 2s budget"
    );

    writer.flush_background_sealer().await?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(STRIDE));
    assert_eq!(catalog_row_count(&env).await?, 2);
    env.cleanup().await
}
