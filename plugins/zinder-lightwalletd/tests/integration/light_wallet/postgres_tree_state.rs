use prost::Message as _;
use tokio_postgres::NoTls;
use tonic::transport::Channel;
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
    SerializedBytesDigest, encode_canonical_block_replay,
};
use zinder_core::{
    CommitmentTreeAccumulator, CommitmentTreeCheckpoint, CommitmentTreeFrontiers, CompactBlock,
    CompactChainMetadata, CompactShieldedAction, CompactTransaction, CompactTransactionData,
    UnixTimestampMillis,
    wire::{decode_rpc_block_hash_hex, encode_internal_block_hash, encode_rpc_block_hash_bytes},
};
use zinder_postgres::{
    PostgresCanonicalBuilder, PostgresCanonicalReader, PostgresCanonicalSnapshot,
    PostgresCanonicalWriter, PostgresPoolConfig, PostgresReaderConfig, PostgresWriterConfig,
};
use zinder_proto::compat::lightwalletd::compact_tx_streamer_client::CompactTxStreamerClient;
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_store::{
    CanonicalBuildBlock, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
    TREE_STATE_CHECKPOINT_STRIDE,
};

use super::*;

pub(super) const TARGET_HEIGHT: u32 = TREE_STATE_CHECKPOINT_STRIDE + 1;
pub(super) const TIP_HEIGHT: u32 = TARGET_HEIGHT + 1;

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_tree_state_reports_replay_damage_as_storage_unavailable() -> Result<()> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let schema = format!("zpg_tree_state_status_{}", std::process::id());
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    let driver = tokio::spawn(connection);
    let segments = tempfile::tempdir()?;
    let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
    let pool = PostgresPoolConfig::new(url.into(), &schema);
    let schedule = one_upgrade_per_height()?;
    let network = schedule.network();
    let config = PostgresWriterConfig::new(pool.clone(), Arc::clone(&blobs), "tree-state-status");
    build_sparse_store(config, &schedule).await?;
    let adapter = open_adapter(pool, blobs, network).await?;
    assert_missing_target_header_unavailable(&client, &schema, &adapter).await?;
    assert_eq!(
        adapter
            .get_tree_state(tree_state_request())
            .await?
            .into_inner()
            .height,
        u64::from(TARGET_HEIGHT)
    );
    assert_damaged_replays_unavailable(&client, &schema, &adapter).await?;
    client
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    driver.abort();
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_tree_state_hash_lookup_distinguishes_reorg_from_damage() -> Result<()> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let schema = format!("zpg_tree_state_hash_{}", std::process::id());
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    let driver = tokio::spawn(connection);
    let segments = tempfile::tempdir()?;
    let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
    let pool = PostgresPoolConfig::new(url.into(), &schema);
    let schedule = one_upgrade_per_height()?;
    let config = PostgresWriterConfig::new(pool.clone(), Arc::clone(&blobs), "tree-state-hash");
    build_sparse_store(config, &schedule).await?;
    let adapter = open_adapter(pool, blobs, schedule.network()).await?;

    let state = adapter
        .get_tree_state(tree_state_request())
        .await?
        .into_inner();
    let target_hash = decode_rpc_block_hash_hex(&state.hash)?;
    assert_eq!(
        adapter
            .get_tree_state(tree_state_request_by_hash(target_hash))
            .await?
            .into_inner()
            .height,
        u64::from(TARGET_HEIGHT)
    );
    let unknown = tree_state_request_by_hash(BlockHash::from_bytes([0x99; 32]));
    let refused = adapter
        .get_tree_state(unknown)
        .await
        .err()
        .ok_or_else(|| eyre!("served tree state for an unknown hash"))?;
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused}");
    assert_eq!(refused.message(), "block hash is not in the best chain");

    let table = format!("{schema}.block_header");
    client
        .batch_execute(&format!(
            "CREATE TEMP TABLE saved_tip_header AS SELECT * FROM {table} WHERE height = {TIP_HEIGHT};
             DELETE FROM {table} WHERE height = {TIP_HEIGHT};"
        ))
        .await?;
    assert_storage_unavailable(
        adapter
            .get_tree_state(tree_state_request_by_hash(target_hash))
            .await,
        "pinned tip height 102 no longer present",
    )?;
    client
        .batch_execute(&format!(
            "INSERT INTO {table} SELECT * FROM saved_tip_header;
             UPDATE {table} SET block_hash = decode(repeat('42', 32), 'hex') WHERE height = {TIP_HEIGHT};"
        ))
        .await?;
    let reorg = adapter
        .get_tree_state(tree_state_request_by_hash(target_hash))
        .await;
    client
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    driver.abort();
    let status = reorg
        .err()
        .ok_or_else(|| eyre!("served tree state through a stale pin"))?;
    assert_reorg_status(&status)
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_get_block_by_hash_reports_a_missing_compact_block() -> Result<()> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let schema = format!("zpg_get_block_hash_{}", std::process::id());
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    let driver = tokio::spawn(connection);
    let segments = tempfile::tempdir()?;
    let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
    let pool = PostgresPoolConfig::new(url.into(), &schema);
    let schedule = one_upgrade_per_height()?;
    let config = PostgresWriterConfig::new(pool.clone(), Arc::clone(&blobs), "get-block-hash");
    let chain = build_sparse_store(config, &schedule).await?;
    let adapter = open_adapter(pool, blobs, schedule.network()).await?;
    let deleted = client
        .execute(
            &format!("DELETE FROM {schema}.live_tail_block WHERE height = {TARGET_HEIGHT}"),
            &[],
        )
        .await?;
    assert_eq!(deleted, 1);
    let outcome = assert_get_block_by_hash_outcomes(&chain, &adapter).await;
    client
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    driver.abort();
    outcome
}

async fn assert_get_block_by_hash_outcomes(
    chain: &ChainFixture,
    adapter: &LightwalletdGrpcAdapter<NodeBackedLightWallet>,
) -> Result<()> {
    let damaged = chain
        .block_at(BlockHeight::new(TARGET_HEIGHT))
        .ok_or_else(|| eyre!("missing fixture block"))?
        .hash;
    let healthy = chain
        .tip_hash()
        .ok_or_else(|| eyre!("missing fixture tip"))?;
    let request = |hash: BlockHash| {
        Request::new(lightwalletd::BlockId {
            height: 0,
            hash: encode_internal_block_hash(hash).to_vec(),
        })
    };
    adapter.get_block(request(healthy)).await?;
    adapter.get_block_nullifiers(request(healthy)).await?;
    for (block_hash, expected_reason) in [
        (damaged, "ARTIFACT_UNAVAILABLE"),
        (BlockHash::from_bytes([0x99; 32]), "BLOCK_NOT_IN_BEST_CHAIN"),
    ] {
        for (method, outcome) in [
            ("GetBlock", adapter.get_block(request(block_hash)).await),
            (
                "GetBlockNullifiers",
                adapter.get_block_nullifiers(request(block_hash)).await,
            ),
        ] {
            let status = outcome
                .err()
                .ok_or_else(|| eyre!("{method} served a block for {expected_reason}"))?;
            assert_eq!(status.code(), Code::NotFound, "{method}: {status}");
            assert_eq!(
                status
                    .get_error_details()
                    .error_info()
                    .map(|detail| detail.reason.as_str()),
                Some(expected_reason),
                "{method}: {status}"
            );
        }
    }
    Ok(())
}

/// Ranges that close before the settled segment holding heights 3 and 4.
const BEFORE_GAP: [(u64, u64); 2] = [(1, 2), (6, 5)];
/// Ranges across that segment, with the first height each order reaches in it.
const ACROSS_GAP: [((u64, u64), u64); 2] = [((1, 6), 3), ((6, 1), 4)];

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_block_ranges_refuse_a_missing_settled_segment() -> Result<()> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let schema = format!("zpg_range_gap_{}", std::process::id());
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    let driver = tokio::spawn(connection);
    let segments = tempfile::tempdir()?;
    let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
    let pool = PostgresPoolConfig::new(url.into(), &schema);
    let schedule = one_upgrade_per_height()?;
    let mut config = PostgresWriterConfig::new(pool.clone(), Arc::clone(&blobs), "range-gap");
    // Two blocks per segment, so one catalog row covers heights 3 and 4.
    config.segment_blocks = 2;
    build_sparse_store(config, &schedule).await?;
    let outcome =
        assert_ranges_stop_at_missing_segment(&client, &schema, (pool, blobs), schedule.network())
            .await;
    client
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    driver.abort();
    outcome
}

async fn assert_ranges_stop_at_missing_segment(
    client: &tokio_postgres::Client,
    schema: &str,
    (pool, blobs): (PostgresPoolConfig, Arc<dyn SegmentBlobStore>),
    network: Network,
) -> Result<()> {
    let healthy = open_adapter(pool.clone(), Arc::clone(&blobs), network).await?;
    let before_gap = super::served_view::with_served_view_client(healthy, async |mut wire| {
        let mut before_gap = Vec::new();
        for nullifiers in [false, true] {
            for range in [(1, 6), (6, 1)].into_iter().chain(BEFORE_GAP) {
                let (blocks, ending) = streamed_range(&mut wire, nullifiers, range).await;
                ending?;
                assert_eq!(
                    block_heights(&blocks),
                    range_heights(range),
                    "nullifiers={nullifiers} {range:?}"
                );
                if BEFORE_GAP.contains(&range) {
                    before_gap.push(blocks);
                }
            }
        }
        Ok(before_gap)
    })
    .await?;
    let deleted = client
        .execute(
            &format!(
                "DELETE FROM {schema}.settled_segment_catalog
                 WHERE start_height = 3 AND end_height = 4"
            ),
            &[],
        )
        .await?;
    assert_eq!(deleted, 1);
    let damaged = open_adapter(pool, blobs, network).await?;
    super::served_view::with_served_view_client(damaged, async |mut wire| {
        let mut healthy_pages = before_gap.iter();
        for nullifiers in [false, true] {
            for range in BEFORE_GAP {
                let (blocks, ending) = streamed_range(&mut wire, nullifiers, range).await;
                ending?;
                assert_eq!(
                    Some(&blocks),
                    healthy_pages.next(),
                    "nullifiers={nullifiers} {range:?}"
                );
            }
            for (range, missing) in ACROSS_GAP {
                let (blocks, ending) = streamed_range(&mut wire, nullifiers, range).await;
                assert!(
                    blocks.is_empty(),
                    "nullifiers={nullifiers} {range:?} sent {:?}",
                    block_heights(&blocks)
                );
                assert_missing_settled_block(ending, missing)?;
            }
        }
        Ok(())
    })
    .await
}

/// Streams `start..=end` through `GetBlockRangeNullifiers` when `nullifiers`
/// is set, and through `GetBlockRange` otherwise, returning the blocks sent
/// and how the stream ended.
#[expect(
    deprecated,
    reason = "GetBlockRangeNullifiers is deprecated in the lightwalletd contract, but wallets still call it."
)]
async fn streamed_range(
    wire: &mut CompactTxStreamerClient<Channel>,
    nullifiers: bool,
    (start, end): (u64, u64),
) -> (Vec<lightwalletd::CompactBlock>, Result<(), Status>) {
    let block_id = |height| lightwalletd::BlockId {
        height,
        hash: Vec::new(),
    };
    let request = lightwalletd::BlockRange {
        start: Some(block_id(start)),
        end: Some(block_id(end)),
        pool_types: Vec::new(),
    };
    let opened = if nullifiers {
        wire.get_block_range_nullifiers(request).await
    } else {
        wire.get_block_range(request).await
    };
    let mut blocks = Vec::new();
    let ending = async {
        let mut stream = opened?.into_inner();
        while let Some(block) = stream.message().await? {
            blocks.push(block);
        }
        Ok::<(), Status>(())
    }
    .await;
    (blocks, ending)
}

fn block_heights(blocks: &[lightwalletd::CompactBlock]) -> Vec<u64> {
    blocks.iter().map(|block| block.height).collect()
}

fn range_heights((start, end): (u64, u64)) -> Vec<u64> {
    if start <= end {
        (start..=end).collect()
    } else {
        (end..=start).rev().collect()
    }
}

fn assert_missing_settled_block(ending: Result<(), Status>, missing: u64) -> Result<()> {
    let status = ending
        .err()
        .ok_or_else(|| eyre!("served a range across missing settled height {missing}"))?;
    assert_eq!(status.code(), Code::DataLoss, "{status}");
    assert_eq!(
        status
            .get_error_details()
            .error_info()
            .map(|detail| detail.reason.as_str()),
        Some("ARTIFACT_CORRUPT"),
        "{status}"
    );
    let detail = status
        .message()
        .strip_prefix("CompactBlock artifact is corrupt: ")
        .ok_or_else(|| eyre!("not a corrupt compact block: {status}"))?;
    let missing = missing.to_string();
    assert!(
        detail.split_whitespace().any(|word| word == missing),
        "{status}"
    );
    Ok(())
}

pub(super) fn tree_state_request_by_hash(hash: BlockHash) -> Request<lightwalletd::BlockId> {
    Request::new(lightwalletd::BlockId {
        height: 0,
        hash: encode_rpc_block_hash_bytes(hash).to_vec(),
    })
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_tree_state_reports_reorg_between_seed_and_replay_plan() -> Result<()> {
    let status = rejected_tree_state_after_pin_change("replace", |schema| {
        format!(
            "UPDATE {schema}.block_header SET block_hash = decode(repeat('42', 32), 'hex')
             WHERE height = {TIP_HEIGHT}"
        )
    })
    .await?;
    assert_reorg_status(&status)
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_tree_state_reports_reorg_when_published_tip_lowers() -> Result<()> {
    let status = rejected_tree_state_after_pin_change("lower", |schema| {
        format!(
            "WITH removed AS (DELETE FROM {schema}.block_header WHERE height = {TIP_HEIGHT}
                 RETURNING height)
             UPDATE {schema}.store_metadata
             SET visible_tip_height = {TARGET_HEIGHT}, visible_tip_hash = (
                 SELECT block_hash FROM {schema}.block_header WHERE height = {TARGET_HEIGHT})
             WHERE id = 1 AND EXISTS (SELECT FROM removed)"
        )
    })
    .await?;
    assert_reorg_status(&status)
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_tree_state_reports_missing_published_tip_as_storage_unavailable() -> Result<()> {
    let status = rejected_tree_state_after_pin_change("missing", |schema| {
        format!("DELETE FROM {schema}.block_header WHERE height = {TIP_HEIGHT}")
    })
    .await?;
    assert_storage_unavailable(Err(status), "pinned tip height 102 no longer present")
}

async fn rejected_tree_state_after_pin_change(
    label: &str,
    change: impl FnOnce(&str) -> String,
) -> Result<Status> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let schema = format!("zpg_tree_state_{label}_{}", std::process::id());
    let (mut client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    let driver = tokio::spawn(connection);
    let segments = tempfile::tempdir()?;
    let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
    let pool = PostgresPoolConfig::new(url.into(), &schema);
    let schedule = one_upgrade_per_height()?;
    let config = PostgresWriterConfig::new(pool.clone(), Arc::clone(&blobs), "tree-state-reorg");
    build_sparse_store(config, &schedule).await?;
    let adapter = open_adapter(pool, blobs, schedule.network()).await?;
    let replacement = lock_seed_read(&mut client, &schema).await?;
    let statement = change(&schema);
    let (outcome, changed) = tokio::join!(
        adapter.get_tree_state(tree_state_request()),
        change_tip_during_seed_read(replacement, &statement),
    );
    client
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    driver.abort();
    changed?;
    outcome
        .err()
        .ok_or_else(|| eyre!("served tree state after losing its replay pin"))
}

pub(super) fn assert_reorg_status(status: &Status) -> Result<()> {
    assert_eq!(status.code(), Code::Unavailable, "{status}");
    assert_eq!(
        status
            .get_error_details()
            .error_info()
            .map(|detail| detail.reason.as_str()),
        Some("SERVED_TIP_MISMATCH"),
        "{status}",
    );
    let delay = status
        .metadata()
        .get("grpc-retry-pushback-ms")
        .ok_or_else(|| eyre!("missing retry pushback: {status}"))?
        .to_str()?
        .parse::<u32>()?;
    assert!((500..=1500).contains(&delay), "{delay}");
    Ok(())
}

async fn change_tip_during_seed_read(
    replacement: tokio_postgres::Transaction<'_>,
    statement: &str,
) -> Result<()> {
    let pid: i32 = replacement
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .get(0);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = replacement
                .query_one(
                    "SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory'
                      AND NOT granted AND $1 = ANY(pg_blocking_pids(pid)))",
                    &[&pid],
                )
                .await?
                .get(0);
            if waiting {
                return Ok::<(), tokio_postgres::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    // The seed statement keeps its old snapshot when the commit releases the lock.
    let changed = replacement.execute(statement, &[]).await?;
    assert_eq!(changed, 1);
    replacement.commit().await?;
    Ok(())
}

async fn lock_seed_read<'a>(
    client: &'a mut tokio_postgres::Client,
    schema: &str,
) -> Result<tokio_postgres::Transaction<'a>> {
    // Pause the seed query after its statement has observed the pinned tip.
    // The exact-height lookup reads no checkpoint row and never takes the lock.
    client
        .batch_execute(&format!(
            "ALTER TABLE {schema}.tree_state_checkpoint RENAME TO replay_checkpoints;
             CREATE FUNCTION {schema}.pause_seed(frontiers bytea) RETURNS bytea
             LANGUAGE plpgsql VOLATILE AS $$
             BEGIN
                 PERFORM pg_advisory_xact_lock({seed_lock});
                 RETURN frontiers;
             END;
             $$;
             CREATE VIEW {schema}.tree_state_checkpoint AS
                 SELECT height, block_hash, block_time,
                        {schema}.pause_seed(frontiers_bytes) AS frontiers_bytes
                 FROM {schema}.replay_checkpoints;",
            seed_lock = std::process::id(),
        ))
        .await?;
    let replacement = client.transaction().await?;
    replacement
        .query_one(
            "SELECT pg_advisory_xact_lock($1)",
            &[&i64::from(std::process::id())],
        )
        .await?;
    Ok(replacement)
}

async fn open_adapter(
    pool: PostgresPoolConfig,
    blobs: Arc<dyn SegmentBlobStore>,
    network: Network,
) -> Result<LightwalletdGrpcAdapter<NodeBackedLightWallet>> {
    let (_, snapshot, _) =
        PostgresCanonicalReader::open(PostgresReaderConfig::new(pool, blobs, network)).await?;
    adapter_at(&slot_at(snapshot), network)
}

pub(super) fn slot_at(snapshot: PostgresCanonicalSnapshot) -> CanonicalReaderSlot {
    CanonicalReaderSlot::new(Arc::new(zinder_query::PostgresSnapshotReader::new(
        snapshot,
    )))
}

pub(super) fn adapter_at(
    slot: &CanonicalReaderSlot,
    network: Network,
) -> Result<LightwalletdGrpcAdapter<NodeBackedLightWallet>> {
    Ok(LightwalletdGrpcAdapter::for_light_wallet(
        slot.clone(),
        ZebraJsonRpcSource::new(
            network,
            "http://127.0.0.1:1",
            NodeAuth::None,
            Duration::from_secs(2),
        )?,
        DEFAULT_TREE_STATE_REPLAY_WAIT,
        DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
        ForwardedReadLimit::default(),
    ))
}

fn tree_state_request() -> Request<lightwalletd::BlockId> {
    Request::new(lightwalletd::BlockId {
        height: u64::from(TARGET_HEIGHT),
        hash: Vec::new(),
    })
}

async fn assert_missing_target_header_unavailable(
    client: &tokio_postgres::Client,
    schema: &str,
    adapter: &LightwalletdGrpcAdapter<NodeBackedLightWallet>,
) -> Result<()> {
    let table = format!("{schema}.block_header");
    client
        .batch_execute(&format!(
            "CREATE TEMP TABLE saved_tree_state_header AS
                 SELECT * FROM {table} WHERE height = {TARGET_HEIGHT};
             DELETE FROM {table} WHERE height = {TARGET_HEIGHT};"
        ))
        .await?;
    assert_storage_unavailable(
        adapter.get_tree_state(tree_state_request()).await,
        "block header at height 101 is absent",
    )?;
    client
        .batch_execute(&format!(
            "INSERT INTO {table} SELECT * FROM saved_tree_state_header;
             DROP TABLE saved_tree_state_header;"
        ))
        .await?;
    Ok(())
}

async fn assert_damaged_replays_unavailable(
    client: &tokio_postgres::Client,
    schema: &str,
    adapter: &LightwalletdGrpcAdapter<NodeBackedLightWallet>,
) -> Result<()> {
    let table = format!("{schema}.live_tail_block");
    let row = client
        .query_one(
            &format!("SELECT compact_block_proto FROM {table} WHERE height = {TARGET_HEIGHT}"),
            &[],
        )
        .await?;
    let original = lightwalletd::CompactBlock::decode(row.get::<_, &[u8]>(0))?;
    let mut without_orchard = original.clone();
    assert_eq!(without_orchard.vtx[0].actions.len(), 1);
    without_orchard.vtx[0].actions.clear();
    for (corrupted, detail) in [
        (without_orchard, "recorded tree sizes"),
        (
            lightwalletd::CompactBlock {
                prev_hash: vec![0; 32],
                ..original.clone()
            },
            "does not link",
        ),
        (
            lightwalletd::CompactBlock {
                hash: vec![0; 32],
                ..original.clone()
            },
            "did not reach target",
        ),
    ] {
        client
            .execute(
                &format!(
                    "UPDATE {table} SET compact_block_proto = $1 WHERE height = {TARGET_HEIGHT}"
                ),
                &[&corrupted.encode_to_vec()],
            )
            .await?;
        assert_storage_unavailable(adapter.get_tree_state(tree_state_request()).await, detail)?;
    }
    client
        .execute(
            &format!("UPDATE {table} SET compact_block_proto = $1 WHERE height = {TARGET_HEIGHT}"),
            &[&original.encode_to_vec()],
        )
        .await?;
    client.batch_execute(&format!(
        "DELETE FROM {schema}.tree_state_checkpoint WHERE height = {TREE_STATE_CHECKPOINT_STRIDE}"
    )).await?;
    assert_storage_unavailable(
        adapter.get_tree_state(tree_state_request()).await,
        "checkpoint at height 100 is absent",
    )?;
    Ok(())
}

fn assert_storage_unavailable(
    outcome: Result<tonic::Response<lightwalletd::TreeState>, Status>,
    detail: &str,
) -> Result<()> {
    let status = outcome
        .err()
        .ok_or_else(|| eyre!("served damaged tree state: {detail}"))?;
    assert_eq!(status.code(), Code::Unavailable, "{status}");
    assert_eq!(
        status
            .get_error_details()
            .error_info()
            .map(|detail| detail.reason.as_str()),
        Some("STORAGE_UNAVAILABLE"),
        "{status}"
    );
    assert!(status.message().contains(detail), "{status}");
    Ok(())
}

async fn build_sparse_store(
    config: PostgresWriterConfig,
    schedule: &zinder_core::NetworkUpgradeActivations,
) -> Result<ChainFixture> {
    let (chain, _) = open_sparse_store(config, schedule).await?;
    Ok(chain)
}

pub(super) async fn open_sparse_store(
    config: PostgresWriterConfig,
    schedule: &zinder_core::NetworkUpgradeActivations,
) -> Result<(ChainFixture, PostgresCanonicalWriter)> {
    let network = schedule.network();
    let chain = ChainFixture::new(network).extend_blocks(TIP_HEIGHT);
    let blocks = sparse_blocks(&chain, schedule)?;
    let settled = &blocks[TREE_STATE_CHECKPOINT_STRIDE as usize - 1]
        .facts
        .block_header;
    let settled_tip = BlockId::new(settled.height, settled.block_hash);
    let header = &blocks
        .last()
        .ok_or_else(|| eyre!("missing fixture tip"))?
        .facts
        .block_header;
    let tip = BlockId::new(header.height, header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        schedule,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    zinder_postgres::upgrade_canonical_schema(&config.pool, schedule.network()).await?;
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(config, plan, [0x42; 32]).await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(settled_tip, UnixTimestampMillis::new(1), schedule)
        .await?;
    Ok((chain, writer))
}

pub(super) fn sparse_blocks(
    chain: &ChainFixture,
    schedule: &zinder_core::NetworkUpgradeActivations,
) -> Result<Vec<CanonicalBuildBlock>> {
    let mut previous_hash = schedule.network().genesis_hash();
    let mut accumulator = CommitmentTreeAccumulator::from_validated_frontiers(
        BlockHeight::new(0),
        &CommitmentTreeFrontiers::default(),
        schedule,
    )?;
    let tip_height = chain.tip_height();
    let mut blocks = Vec::new();
    for fixture in chain.blocks() {
        let mut header = fixture.block_header_artifact();
        header.parent_hash = previous_hash;
        let id = BlockId::new(header.height, header.block_hash);
        let facts = CanonicalBlockFacts {
            block_header: header,
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
            transactions: Vec::new(),
        };
        let mut commitment = [0; 32];
        commitment[0] = 1;
        let (orchard, transactions) = if id.height.value() == TARGET_HEIGHT {
            (
                std::slice::from_ref(&commitment),
                vec![CompactTransaction {
                    index: 0,
                    transaction_id: TransactionId::from_bytes([1; 32]),
                    data: CompactTransactionData {
                        orchard_actions: vec![CompactShieldedAction {
                            nullifier: [0; 32],
                            commitment,
                            ephemeral_key: [0; 32],
                            ciphertext: [0; 52],
                        }],
                        ..CompactTransactionData::default()
                    },
                }],
            )
        } else {
            (&[][..], Vec::new())
        };
        accumulator.append_block_commitments(id.height, &[], orchard, &[])?;
        let tip_metadata = accumulator.tip_metadata();
        let checkpoint =
            if id.height.value() == TREE_STATE_CHECKPOINT_STRIDE || Some(id.height) == tip_height {
                Some(CommitmentTreeCheckpoint::new(
                    id,
                    fixture.block_time_seconds,
                    accumulator.cross_checked_frontiers()?,
                ))
            } else {
                None
            };
        blocks.push(CanonicalBuildBlock {
            proof_input: None,
            compact_block: CompactBlock::new(
                id,
                previous_hash,
                fixture.block_time_seconds,
                transactions,
                CompactChainMetadata {
                    sapling_commitment_tree_size: 0,
                    orchard_commitment_tree_size: tip_metadata.orchard_commitment_tree_size,
                    ironwood_commitment_tree_size: 0,
                },
            )?,
            replay_envelope: encode_canonical_block_replay(
                &facts,
                CanonicalBlockReplayFormatVersion::CURRENT,
                CanonicalBlockFactsDigestVersion::CURRENT,
            )?,
            facts,
            tip_metadata,
            tree_state_checkpoint: checkpoint,
            transaction_blobs: Vec::new(),
            block_blob: None,
        });
        previous_hash = id.hash;
    }
    Ok(blocks)
}
