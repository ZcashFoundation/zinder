use std::num::{NonZeroU16, NonZeroU32};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use eyre::{Result, eyre};
use secrecy::{ExposeSecret as _, SecretString};
use tempfile::TempDir;
use tokio_postgres::{NoTls, Transaction};
use zinder_core::{
    BlockBlobArtifact, BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId,
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
    ChainTipMetadata, CommitmentTreeAccumulator, CommitmentTreeCheckpoint, CommitmentTreeFrontiers,
    CompactBlockArtifact, CompactChainMetadata, CompactSaplingSpend, CompactTransaction,
    CompactTransactionData, ConsensusBranchId, LockTime, MempoolEntry, MempoolEvictionReason,
    MempoolObservation, Network, NetworkUpgradeActivations, PrivacyShape, RawTransactionBytes,
    SerializedBytesDigest, ShieldedProtocol, StandardFee, TransactionBlobArtifact,
    TransactionComponentCounts, TransactionIntrinsicValueBalances, TransactionLocation,
    TransactionPublicFacts, TransactionVersion, UnixTimestampMillis, UnsupportedSection,
    encode_canonical_block_replay,
};
use zinder_postgres::{
    DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES, LiveAppendCommit, PostgresCanonicalBuilder,
    PostgresCanonicalReader, PostgresCanonicalWriter, PostgresMempoolDelta,
    PostgresMempoolTransactionLookup, PostgresPoolConfig, PostgresReaderConfig,
    PostgresRuntimeRole, PostgresSslMode, PostgresStoreError, PostgresWriterConfig,
    PostgresWriterUpgradePark, probe_ready_store,
};
use zinder_proto::wire::decode_projected_block_nullifiers;
use zinder_segment_store::{
    FsSegmentBlobStore, SegmentBlobError, SegmentBlobKey, SegmentBlobStore, SegmentBlobStoreUsage,
};
use zinder_store::{
    CanonicalBuildBlock, CanonicalReorgPolicy, CanonicalStoreBuildPlan, ChainEvent,
    ChainEventStreamFamily, CompactBlockSpliceSelection, EncodedCompactBlockOutput,
    EncodedCompactBlockPayload, EncodedCompactBlockRange, EncodedCompactBlockRangeRequest,
    EventStreamStartPosition, HeightOrder, RawBlobRetention, ShieldedProjectionSelection,
    SnapshotPageCursorAnchor, StreamCursorTokenV1, TreeStateLookup, TreeStateReplayOutcome,
};
use zinder_testkit::{postgres::RuntimeDatabase, sample_regtest_upgrade_activations};

mod fee_commit_proxy;
mod formats;
mod memory_seal_parity;
mod mempool_membership;
mod replica_admission;
mod stalled_tree_state_verification;
mod tree_state_replay;

const CURSOR_AUTH_KEY: [u8; 32] = [0x42; 32];

struct PostgresTestEnv {
    write_url: SecretString,
    read_url: SecretString,
    schema_name: String,
    segment_dir: TempDir,
    blob_store: Arc<dyn SegmentBlobStore>,
}

impl PostgresTestEnv {
    async fn setup(slug: &str) -> Result<Self> {
        let env = Self::empty(slug).await?;
        zinder_postgres::apply_migrations(env.write_pool_config(), Network::ZcashRegtest).await?;
        Ok(env)
    }

    async fn empty(slug: &str) -> Result<Self> {
        let write_raw = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL").map_err(|_| {
            eyre!("ZINDER_TEST_POSTGRES_DATABASE_URL must be set to run ignored postgres tests")
        })?;
        let read_raw = std::env::var("ZINDER_TEST_POSTGRES_READER_DATABASE_URL")
            .unwrap_or_else(|_| write_raw.clone());
        let schema_name = format!("zpg_test_{slug}_{}", std::process::id());
        drop_schema_if_exists(&write_raw, &schema_name).await?;

        let segment_dir = TempDir::new()?;
        let blob_store: Arc<dyn SegmentBlobStore> =
            Arc::new(FsSegmentBlobStore::open(segment_dir.path())?);
        Ok(Self {
            write_url: SecretString::from(write_raw),
            read_url: SecretString::from(read_raw),
            schema_name,
            segment_dir,
            blob_store,
        })
    }

    fn write_pool_config(&self) -> PostgresPoolConfig {
        let mut cfg = PostgresPoolConfig::new(self.write_url.clone(), &self.schema_name);
        cfg.ssl_mode = PostgresSslMode::Prefer;
        cfg.max_connections = NonZeroU16::new(4).unwrap_or(NonZeroU16::MIN);
        cfg
    }

    fn read_pool_config(&self) -> PostgresPoolConfig {
        let mut cfg = PostgresPoolConfig::new(self.read_url.clone(), &self.schema_name);
        cfg.ssl_mode = PostgresSslMode::Prefer;
        cfg.max_connections = NonZeroU16::new(4).unwrap_or(NonZeroU16::MIN);
        cfg
    }

    fn writer_config(
        &self,
        owner: &str,
        segment_blocks: u32,
        lease_ttl: Duration,
    ) -> PostgresWriterConfig {
        let mut cfg = PostgresWriterConfig::new(
            self.write_pool_config(),
            Arc::clone(&self.blob_store),
            owner,
        );
        cfg.segment_blocks = segment_blocks;
        cfg.lease_ttl = lease_ttl;
        cfg
    }

    fn reader_config(&self, network: Network, require_raw_blobs: bool) -> PostgresReaderConfig {
        PostgresReaderConfig {
            pool: self.read_pool_config(),
            blob_store: Arc::clone(&self.blob_store),
            expected_network: network,
            require_raw_blobs,
            min_reorg_window_blocks: 1,
            index_cache_entries: 64,
        }
    }

    /// Returns the direct `PostgreSQL` URL with `statement_timeout` set for
    /// every session, as a role or database setting sets it.
    ///
    /// A transaction-mode pooler refuses the startup option, so both pools
    /// that use it connect directly.
    fn backend_statement_timeout_url(&self, timeout_ms: u32) -> SecretString {
        let url = self.write_url.expose_secret();
        let separator = if url.contains('?') { '&' } else { '?' };
        SecretString::from(format!(
            "{url}{separator}options=-c%20statement_timeout%3D{timeout_ms}"
        ))
    }

    async fn count_query(&self, sql_suffix: &str) -> Result<i64> {
        let (client, connection) =
            tokio_postgres::connect(self.write_url.expose_secret(), NoTls).await?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let full_sql = sql_suffix.replace("{schema}", &self.schema_name);
        let row = client.query_one(&full_sql, &[]).await?;
        let count: i64 = row.get(0);
        drop(client);
        driver.abort();
        Ok(count)
    }

    async fn cleanup(self) -> Result<()> {
        drop_schema_if_exists(self.write_url.expose_secret(), &self.schema_name).await
    }
}

async fn drop_schema_if_exists(url: &str, schema_name: &str) -> Result<()> {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let dropped = zinder_testkit::postgres::drop_test_schema(&client, schema_name).await;
    drop(client);
    driver.abort();
    dropped.map_err(Into::into)
}

fn synthetic_hash(height: u32, salt: u8) -> BlockHash {
    let mut bytes = [salt; 32];
    bytes[..4].copy_from_slice(&height.to_le_bytes());
    BlockHash::from_bytes(bytes)
}

fn make_tx_id(height: u32, salt: u8) -> zinder_core::TransactionId {
    let mut bytes = [salt.wrapping_add(0x10); 32];
    bytes[..4].copy_from_slice(&height.to_le_bytes());
    zinder_core::TransactionId::from_bytes(bytes)
}

fn build_synthetic_block(
    height_val: u32,
    salt: u8,
    parent_hash: BlockHash,
    include_raw: bool,
) -> Result<CanonicalBuildBlock> {
    let height = BlockHeight::new(height_val);
    let block_hash = synthetic_hash(height_val, salt);
    let tx_id = make_tx_id(height_val, salt);
    let raw_tx = vec![
        0x01,
        0x02,
        0x03,
        u8::try_from(height_val % 251).unwrap_or(1),
        salt,
    ];
    let mut raw_block = vec![0xAA, 0xBB, 0xCC, 0xDD];
    raw_block.extend_from_slice(&raw_tx);

    let tx_facts = CanonicalTransactionFactsBuilder::sample(tx_id, &raw_tx);
    let facts = CanonicalBlockFacts {
        block_header: BlockHeaderArtifact::new(
            height,
            block_hash,
            parent_hash,
            [3; 32],
            [4; 32],
            i64::from(height_val) + 1_700_000_000,
            0x1d00_ffff,
            [5; 32],
            4,
            u64::try_from(raw_block.len()).unwrap_or(128),
        ),
        serialized_bytes_digest: if include_raw {
            SerializedBytesDigest::from_serialized_bytes(&raw_block)
        } else {
            SerializedBytesDigest::from_serialized_bytes(&[])
        },
        transactions: if include_raw {
            vec![tx_facts]
        } else {
            Vec::new()
        },
    };
    let replay_envelope = encode_canonical_block_replay(
        &facts,
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    )?;
    let block_time = height_val.saturating_add(1_700_000_000);
    let compact_block = CompactBlockArtifact::empty(
        BlockId::new(height, block_hash),
        parent_hash,
        block_time,
        CompactChainMetadata {
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    );
    Ok(CanonicalBuildBlock {
        compact_block,
        replay_envelope,
        tip_metadata: ChainTipMetadata::new(0, 0, 0),
        tree_state_checkpoint: Some(CommitmentTreeCheckpoint::new(
            BlockId::new(height, block_hash),
            block_time,
            CommitmentTreeFrontiers::default(),
        )),
        transaction_blobs: if include_raw {
            vec![TransactionBlobArtifact::new(
                TransactionLocation::new(tx_id, height, block_hash, 0),
                raw_tx,
            )]
        } else {
            Vec::new()
        },
        block_blob: include_raw
            .then(|| BlockBlobArtifact::new(height, block_hash, parent_hash, raw_block)),
        facts,
    })
}

struct CanonicalTransactionFactsBuilder;

impl CanonicalTransactionFactsBuilder {
    fn sample(
        transaction_id: zinder_core::TransactionId,
        raw_transaction_bytes: &[u8],
    ) -> zinder_core::CanonicalTransactionFacts {
        zinder_core::CanonicalTransactionFacts {
            public_facts: TransactionPublicFacts {
                transaction_id,
                auth_digest: None,
                wtxid: None,
                version: TransactionVersion::Unsupported {
                    effective_version: 0,
                    version_group_id: None,
                },
                consensus_branch_id: None,
                lock_time: LockTime::Unlocked,
                expiry_height: None,
                size_bytes: u32::try_from(raw_transaction_bytes.len()).unwrap_or(u32::MAX),
                counts: TransactionComponentCounts::EMPTY,
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                privacy_shape: PrivacyShape::Unclassified,
                is_coinbase: false,
                unsupported_sections: vec![UnsupportedSection::FutureVersionHeader],
                explicit_fee_zat: None,
                zip233_amount_zat: None,
            },
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
                raw_transaction_bytes,
            ),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
            transparent_inputs: Vec::new(),
            transparent_outputs: Vec::new(),
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        }
    }
}

fn build_synthetic_chain(
    network: Network,
    tip_height: u32,
    salt: u8,
    include_raw: bool,
) -> Result<Vec<CanonicalBuildBlock>> {
    let mut blocks = Vec::with_capacity(usize::try_from(tip_height).unwrap_or(0));
    let mut parent = network.genesis_hash();
    for h in 1..=tip_height {
        let block = build_synthetic_block(h, salt, parent, include_raw)?;
        parent = block.facts.block_header.block_hash;
        blocks.push(block);
    }
    Ok(blocks)
}

async fn build_fee_test_writer(env: &PostgresTestEnv) -> Result<PostgresCanonicalWriter> {
    build_fee_test_writer_with_config(env.writer_config("fee-test", 2, Duration::from_secs(60)))
        .await
}

async fn build_fee_test_writer_with_config(
    mut config: PostgresWriterConfig,
) -> Result<PostgresCanonicalWriter> {
    let activations = sample_regtest_upgrade_activations();
    let blocks = build_synthetic_chain(activations.network(), 2, 1, false)?;
    let tip = BlockId::new(BlockHeight::new(2), blocks[1].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    config.pool.max_connections = NonZeroU16::MIN;
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(config, plan, CURSOR_AUTH_KEY).await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(
            tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            &activations,
        )
        .await?;
    Ok(writer)
}

async fn wait_for_blocked_statement(lock: &Transaction<'_>, pid: i32) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = lock.query_one(
                "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND $1 = ANY(pg_blocking_pids(pid)))",
                &[&pid],
            ).await?.get(0);
            if waiting {
                return Ok::<(), tokio_postgres::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn cancelling_a_blocked_standard_fee_publication_leaves_the_writer_pool_usable() -> Result<()>
{
    let env = PostgresTestEnv::setup("fee_cancel").await?;
    let writer = build_fee_test_writer(&env).await?;
    let publisher = writer.standard_fee_publisher(Arc::default());
    let epoch = writer.visible_epoch();
    let fee = StandardFee::new(2500, 7).ok_or_else(|| eyre!("invalid fixture fee"))?;
    assert!(publisher.publish(epoch, fee, Instant::now()).await?);

    let (mut client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let lock = client.transaction().await?;
    let pid = lock
        .query_one(
            &format!(
                "SELECT pg_backend_pid() FROM {}.canonical_standard_fee WHERE id = 1 FOR UPDATE",
                env.schema_name
            ),
            &[],
        )
        .await?
        .get(0);
    {
        let publication = publisher.publish(epoch, fee, Instant::now());
        tokio::pin!(publication);
        tokio::select! {
            outcome = &mut publication => return Err(eyre!("publication did not block: {outcome:?}")),
            blocked = wait_for_blocked_statement(&lock, pid) => blocked?,
        }
    }
    tokio::time::timeout(Duration::from_secs(5), writer.renew_lease()).await??;
    lock.rollback().await?;
    driver.abort();
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn endpoint_switch_rolls_back_a_standard_fee_publication_blocked_in_sql() -> Result<()> {
    let env = PostgresTestEnv::setup("fee_switch").await?;
    let writer = build_fee_test_writer(&env).await?;
    let publisher = writer.standard_fee_publisher(Arc::default());
    let epoch = writer.visible_epoch();
    let original = StandardFee::new(2500, 7).ok_or_else(|| eyre!("invalid fixture fee"))?;
    let superseded = StandardFee::new(1000, 7).ok_or_else(|| eyre!("invalid fixture fee"))?;
    assert!(publisher.publish(epoch, original, Instant::now()).await?);

    let (mut client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let lock = client.transaction().await?;
    let pid = lock
        .query_one(
            &format!(
                "SELECT pg_backend_pid() FROM {}.canonical_standard_fee WHERE id = 1 FOR UPDATE",
                env.schema_name
            ),
            &[],
        )
        .await?
        .get(0);
    let (switch, generation) = tokio::sync::watch::channel(0_u64);
    let mut interrupted = generation.clone();
    let publication = publisher.publish_until(
        epoch,
        superseded,
        Instant::now(),
        (
            tokio::time::Instant::now() + Duration::from_secs(10),
            async {
                let _ = interrupted.changed().await;
            },
            || matches!(generation.has_changed(), Ok(false)),
        ),
    );
    tokio::pin!(publication);
    tokio::select! {
        outcome = &mut publication => return Err(eyre!("publication did not block: {outcome:?}")),
        blocked = wait_for_blocked_statement(&lock, pid) => blocked?,
    }

    switch.send_replace(1);
    assert!(!tokio::time::timeout(Duration::from_secs(5), publication).await??);
    lock.rollback().await?;
    let (_, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(epoch.network, false)).await?;
    assert_eq!(snapshot.published_standard_fee().await?, Some(original));
    driver.abort();
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn standard_fee_can_age_out_while_publication_waits_for_pool_checkout() -> Result<()> {
    let env = PostgresTestEnv::setup("fee_age").await?;
    let writer = build_fee_test_writer(&env).await?;
    let epoch = writer.visible_epoch();
    let publisher = writer.standard_fee_publisher(Arc::default());
    let fee = StandardFee::new(2500, 7).ok_or_else(|| eyre!("invalid fixture fee"))?;

    let (mut client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let lock = client.transaction().await?;
    let pid = lock
        .query_one(
            &format!(
                "SELECT pg_backend_pid() FROM {}.canonical_writer_fence WHERE id = 1 FOR UPDATE",
                env.schema_name
            ),
            &[],
        )
        .await?
        .get(0);

    let renewal = writer.renew_lease();
    tokio::pin!(renewal);
    tokio::select! {
        outcome = &mut renewal => return Err(eyre!("lease renewal did not block: {outcome:?}")),
        blocked = wait_for_blocked_statement(&lock, pid) => blocked?,
    }

    let observation_started_at = Instant::now()
        .checked_sub(Duration::from_secs(29))
        .ok_or_else(|| eyre!("could not backdate fee observation"))?;
    let publication = publisher.publish(epoch, fee, observation_started_at);
    tokio::pin!(publication);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), &mut publication)
            .await
            .is_err()
    );
    lock.rollback().await?;
    renewal.await?;
    assert!(publication.await?);

    let (_, snapshot, fence) =
        PostgresCanonicalReader::open(env.reader_config(epoch.network, false)).await?;
    assert!(fence.lease_active);
    assert_eq!(snapshot.published_standard_fee().await?, None);
    assert!(publisher.publish(epoch, fee, Instant::now()).await?);
    assert_eq!(snapshot.published_standard_fee().await?, Some(fee));
    driver.abort();
    env.cleanup().await
}

fn make_mempool_entry(
    seed: u8,
    raw_len: usize,
    epoch: zinder_core::ChainEpoch,
) -> Result<MempoolEntry> {
    Ok(MempoolEntry::new(
        zinder_core::TransactionId::from_bytes([seed; 32]),
        None,
        RawTransactionBytes::new(vec![seed; raw_len]),
        CompactTransactionData {
            fee_zat: Some(1_000),
            sapling_spends: Vec::new(),
            sapling_outputs: Vec::new(),
            orchard_actions: Vec::new(),
            ironwood_actions: Vec::new(),
            transparent_inputs: Vec::new(),
            transparent_outputs: Vec::new(),
        },
        MempoolObservation {
            first_seen_unix_millis: UnixTimestampMillis::new(1_700_000_000_000 + u64::from(seed)),
            first_seen_chain_epoch: epoch,
        },
    )?)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn cold_baseline_seals_external_segments_and_serves_settled_and_live_reads() -> Result<()> {
    let env = PostgresTestEnv::setup("baseline").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    assert!(!probe_ready_store(&env.read_pool_config(), network).await?);

    let blocks = build_synthetic_chain(network, 5, 1, true)?;
    let build_tip = BlockId::new(
        BlockHeight::new(5),
        blocks
            .last()
            .ok_or_else(|| eyre!("missing tip"))?
            .facts
            .block_header
            .block_hash,
    );
    let settled_tip = BlockId::new(BlockHeight::new(4), blocks[3].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        build_tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(10)?,
    )?;

    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("builder-1", 4, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (_writer, fence) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_010_000),
            &activations,
        )
        .await?;
    assert_eq!(fence.visible_tip(), build_tip);
    assert!(probe_ready_store(&env.read_pool_config(), network).await?);

    let settled_in_live_tail = env
        .count_query("SELECT COUNT(*) FROM {schema}.live_tail_block WHERE height <= 4")
        .await?;
    assert_eq!(settled_in_live_tail, 0);
    let live_rows = env
        .count_query("SELECT COUNT(*) FROM {schema}.live_tail_block")
        .await?;
    assert_eq!(live_rows, 1);
    let seg_count = env
        .count_query("SELECT COUNT(*) FROM {schema}.settled_segment_catalog")
        .await?;
    assert_eq!(seg_count, 1);

    let (reader, snapshot, fence_status) =
        PostgresCanonicalReader::open(env.reader_config(network, true)).await?;
    assert!(fence_status.lease_active);
    assert_eq!(
        snapshot.chain_epoch().visible_tip_height,
        BlockHeight::new(5)
    );
    assert_eq!(
        snapshot.chain_epoch().settled_tip_height,
        BlockHeight::new(4)
    );

    verify_ready_node_admission_summary(&env, &activations, build_tip, settled_tip).await?;
    verify_settled_and_live_reads(&snapshot, &reader).await?;
    env.cleanup().await
}

/// Gives every transaction of `block` the facts only a version 7 transaction
/// has: an explicit fee, a post-quantum output and input, and a lockbox
/// deposit.
fn with_version_7_facts(mut block: CanonicalBuildBlock) -> Result<CanonicalBuildBlock> {
    for transaction in &mut block.facts.transactions {
        transaction.public_facts.version = TransactionVersion::V7;
        transaction.public_facts.unsupported_sections = Vec::new();
        transaction.public_facts.explicit_fee_zat = Some(21_200);
        transaction.transparent_outputs = vec![zinder_core::TransparentOutputFact::post_quantum(
            0, 9_000, 1, 1, [0x5a; 32],
        )];
        transaction.post_quantum_inputs = vec![zinder_core::TransparentInputFact::new(
            0,
            zinder_core::TransparentOutPoint::new(
                zinder_core::TransactionId::from_bytes([0x99; 32]),
                1,
            ),
        )];
        transaction.lockbox_deposits = vec![zinder_core::LockboxDeposit::new(0, 12_720)];
    }
    block.replay_envelope = encode_canonical_block_replay(
        &block.facts,
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    )?;
    Ok(block)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn version_7_facts_round_trip_through_settled_segments_and_the_live_tail() -> Result<()> {
    let env = PostgresTestEnv::setup("version7").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let blocks = build_synthetic_chain(network, 5, 1, true)?
        .into_iter()
        .map(|block| match block.facts.block_header.height.value() {
            2 | 5 => with_version_7_facts(block),
            _ => Ok(block),
        })
        .collect::<Result<Vec<_>>>()?;
    let expected = [&blocks[1], &blocks[4]].map(|block| Some(block.facts.clone()));
    let build_tip = BlockId::new(BlockHeight::new(5), blocks[4].facts.block_header.block_hash);
    let settled_tip = BlockId::new(BlockHeight::new(4), blocks[3].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        build_tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("builder-version7", 4, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_010_000),
            &activations,
        )
        .await?;
    let settled_in_live_tail = env
        .count_query("SELECT COUNT(*) FROM {schema}.live_tail_block WHERE height <= 4")
        .await?;
    assert_eq!(settled_in_live_tail, 0);

    let (_reader, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(network, true)).await?;
    let read = snapshot
        .block_replay_facts_batch(&[BlockHeight::new(2), BlockHeight::new(5)])
        .await?;

    assert_eq!(read, expected);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn body_free_mined_transaction_read_survives_an_unreadable_body() -> Result<()> {
    let env = PostgresTestEnv::setup("body_free_mined_tx").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let blocks = build_synthetic_chain(network, 5, 1, true)?;
    let build_tip = BlockId::new(
        BlockHeight::new(5),
        blocks
            .last()
            .ok_or_else(|| eyre!("missing tip"))?
            .facts
            .block_header
            .block_hash,
    );
    let settled_tip = BlockId::new(BlockHeight::new(4), blocks[3].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        build_tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("builder-body-free", 4, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (_writer, _fence) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_010_000),
            &activations,
        )
        .await?;

    // Truncate the live-tail block so the body of its transaction cannot be
    // sliced out of it.
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    client
        .batch_execute(&format!(
            "UPDATE \"{}\".live_tail_block SET raw_block_bytes = '\\x00'::bytea \
             WHERE height = 5",
            env.schema_name
        ))
        .await?;
    drop(client);
    driver.abort();

    let (_reader, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(network, true)).await?;
    let live_id = make_tx_id(5, 1);
    assert!(snapshot.mined_transactions(&[live_id]).await.is_err());

    let located = snapshot
        .mined_transactions_without_body(&[live_id, make_tx_id(9, 1)])
        .await?;
    let [Some(live), None] = located.as_slice() else {
        return Err(eyre!(
            "expected the live transaction and a miss, got {located:?}"
        ));
    };
    assert_eq!(live.location.transaction_id, live_id);
    assert_eq!(live.location.block_height, BlockHeight::new(5));
    assert_eq!(
        live.block_header.as_ref().map(|header| header.height),
        Some(BlockHeight::new(5))
    );
    assert!(live.transaction_blob.is_none());
    env.cleanup().await
}

async fn verify_ready_node_admission_summary(
    env: &PostgresTestEnv,
    activations: &NetworkUpgradeActivations,
    visible_tip: BlockId,
    settled_tip: BlockId,
) -> Result<()> {
    let pool = env.read_pool_config();
    let configured = CanonicalReorgPolicy::new(12)?;
    let summary =
        zinder_postgres::probe_ready_store_summary(&pool, activations.network(), configured)
            .await?
            .ok_or_else(|| eyre!("missing READY admission summary"))?;
    assert_eq!(summary.visible_tip(), visible_tip);
    assert_eq!(summary.settled_tip(), settled_tip);
    assert_eq!(summary.first_retained_height(), BlockHeight::new(1));
    assert_eq!(summary.reorg_policy(), configured);
    assert!(summary.follows_activations(activations));
    assert!(matches!(
        zinder_postgres::probe_ready_store_summary(
            &pool,
            activations.network(),
            CanonicalReorgPolicy::new(9)?,
        )
        .await,
        Err(PostgresStoreError::AdmissionRefused { .. })
    ));
    Ok(())
}

async fn verify_repeated_mined_transaction_ids(
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
) -> Result<()> {
    let repeated = [make_tx_id(5, 1), make_tx_id(2, 1), make_tx_id(5, 1)];
    for answered in [
        snapshot.mined_transactions(&repeated).await?,
        snapshot.mined_transactions_without_body(&repeated).await?,
    ] {
        let [Some(first), Some(_), Some(again)] = answered.as_slice() else {
            return Err(eyre!(
                "expected every repeated id to be answered, got {answered:?}"
            ));
        };
        assert_eq!(again.location, first.location);
        assert_eq!(again.block_header, first.block_header);
        assert_eq!(again.transaction_blob, first.transaction_blob);
    }
    Ok(())
}

async fn verify_settled_and_live_reads(
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
    reader: &PostgresCanonicalReader,
) -> Result<()> {
    verify_encoded_range_reads(snapshot).await?;
    verify_compact_plan_by_hash(snapshot).await?;
    let settled_blob = snapshot
        .block_blob_at(BlockHeight::new(2))
        .await?
        .ok_or_else(|| eyre!("missing settled blob"))?;
    assert!(
        settled_blob
            .raw_block_bytes
            .starts_with(&[0xAA, 0xBB, 0xCC, 0xDD])
    );
    let live_blob = snapshot
        .block_blob_at(BlockHeight::new(5))
        .await?
        .ok_or_else(|| eyre!("missing live blob"))?;
    assert!(
        live_blob
            .raw_block_bytes
            .starts_with(&[0xAA, 0xBB, 0xCC, 0xDD])
    );

    let tx_ids = [make_tx_id(2, 1), make_tx_id(5, 1)];
    let located = snapshot.mined_transactions(&tx_ids).await?;
    assert_eq!(located.len(), 2);
    assert!(
        located[0]
            .as_ref()
            .and_then(|tx| tx.transaction_blob.as_ref())
            .is_some()
    );
    assert!(
        located[1]
            .as_ref()
            .and_then(|tx| tx.transaction_blob.as_ref())
            .is_some()
    );
    let without_body = snapshot.mined_transactions_without_body(&tx_ids).await?;
    assert_eq!(without_body.len(), 2);
    for (full, bare) in located.iter().zip(&without_body) {
        let full = full.as_ref().ok_or_else(|| eyre!("missing mined tx"))?;
        let bare = bare
            .as_ref()
            .ok_or_else(|| eyre!("missing body-free mined tx"))?;
        assert_eq!(bare.location, full.location);
        assert_eq!(bare.block_header, full.block_header);
        assert!(bare.transaction_blob.is_none());
    }

    verify_repeated_mined_transaction_ids(snapshot).await?;

    let replay_facts = snapshot
        .block_replay_facts_batch(&[
            BlockHeight::new(5),
            BlockHeight::new(4),
            BlockHeight::new(1),
        ])
        .await?;
    assert_eq!(
        replay_facts[0].as_ref().map(|f| f.block_header.height),
        Some(BlockHeight::new(5))
    );
    assert_eq!(
        replay_facts[1].as_ref().map(|f| f.block_header.height),
        Some(BlockHeight::new(4))
    );
    assert_eq!(
        replay_facts[2].as_ref().map(|f| f.block_header.height),
        Some(BlockHeight::new(1))
    );
    assert!(
        snapshot
            .tree_state_checkpoint_at_or_before(BlockHeight::new(5))
            .await?
            .is_some()
    );

    let (refreshed, _) = reader.refresh_snapshot().await?;
    assert_eq!(
        refreshed.chain_epoch().visible_tip_height,
        BlockHeight::new(5)
    );
    Ok(())
}

async fn verify_compact_plan_by_hash(
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
) -> Result<()> {
    for h in [2, 5] {
        let height = BlockHeight::new(h);
        let hash = synthetic_hash(h, 1);
        let compact = snapshot.compact_block_at(height).await?;
        assert!(compact.is_some());
        assert_eq!(snapshot.compact_block_by_hash(hash).await?, compact);
        let selection = CompactBlockSpliceSelection::BLOCK_NULLIFIERS;
        let encoded = snapshot
            .encoded_compact_block_by_hash(hash, selection)
            .await?;
        let expected = snapshot.encoded_compact_block_at(height, selection).await?;
        assert_eq!(
            encoded.map(|block| block.payload()),
            expected.map(|block| block.payload())
        );
    }
    let missing = synthetic_hash(6, 1);
    assert!(snapshot.compact_block_by_hash(missing).await?.is_none());
    assert!(
        snapshot
            .encoded_compact_block_by_hash(missing, CompactBlockSpliceSelection::BLOCK_NULLIFIERS,)
            .await?
            .is_none()
    );
    Ok(())
}

async fn verify_encoded_range_reads(
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
) -> Result<()> {
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(5));
    let compact = snapshot.compact_blocks_in_range(range).await?;
    assert_eq!(compact.len(), 5);
    let single = snapshot
        .encoded_compact_block_at(
            BlockHeight::new(2),
            CompactBlockSpliceSelection::RANGE_WITH_TRANSPARENT,
        )
        .await?;
    assert!(single.is_some());

    let asc = snapshot
        .encoded_compact_block_range_up_to(
            EncodedCompactBlockRangeRequest {
                range,
                order: HeightOrder::Ascending,
                selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
                include_transparent: true,
                output: EncodedCompactBlockOutput::Blocks,
                max_bytes: usize::MAX,
                enforce_wire_fee_limit: false,
            },
            None,
        )
        .await?
        .ok_or_else(|| eyre!("missing asc range"))?;
    assert_eq!(asc.block_count, 5);
    let desc = snapshot
        .encoded_compact_block_range_up_to(
            EncodedCompactBlockRangeRequest {
                range,
                order: HeightOrder::Descending,
                selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
                include_transparent: false,
                output: EncodedCompactBlockOutput::Blocks,
                max_bytes: usize::MAX,
                enforce_wire_fee_limit: false,
            },
            None,
        )
        .await?
        .ok_or_else(|| eyre!("missing desc range"))?;
    assert_eq!(desc.block_count, 5);

    for h in [2, 4] {
        let block = snapshot
            .encoded_compact_block_at(
                BlockHeight::new(h),
                CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
            )
            .await?
            .ok_or_else(|| eyre!("missing nullifier block at height {h}"))?;
        let decoded = decode_projected_block_nullifiers(&block.payload())?;
        assert_eq!(decoded.height, BlockHeight::new(h));
    }

    let nullifier_range = snapshot
        .encoded_compact_block_range_up_to(
            EncodedCompactBlockRangeRequest {
                range,
                order: HeightOrder::Ascending,
                selection: ShieldedProjectionSelection::DEFAULT_NULLIFIERS,
                include_transparent: false,
                output: EncodedCompactBlockOutput::Blocks,
                max_bytes: usize::MAX,
                enforce_wire_fee_limit: false,
            },
            None,
        )
        .await?
        .ok_or_else(|| eyre!("missing nullifier range"))?;
    assert_eq!(nullifier_range.block_count, 5);
    let EncodedCompactBlockPayload::Blocks(nullifier_blocks) = nullifier_range.payload else {
        return Err(eyre!("expected individual encoded blocks"));
    };
    assert_eq!(nullifier_blocks.len(), 5);
    for (idx, blk) in nullifier_blocks.iter().enumerate() {
        let decoded = decode_projected_block_nullifiers(&blk.payload())?;
        assert_eq!(decoded.height, BlockHeight::new(1 + u32::try_from(idx)?));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn live_append_reorg_displaced_archive_and_snapshot_invalidation() -> Result<()> {
    let env = PostgresTestEnv::setup("reorg").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let initial = build_synthetic_chain(network, 3, 1, false)?;
    let build_tip = BlockId::new(
        BlockHeight::new(3),
        initial[2].facts.block_header.block_hash,
    );
    let settled_tip = BlockId::new(
        BlockHeight::new(2),
        initial[1].facts.block_header.block_hash,
    );
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        build_tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;

    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("writer-reorg", 1, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(initial, Vec::new()).await?;
    let (mut writer, _fence) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            &activations,
        )
        .await?;

    let mut mp_writer = writer.open_mempool_writer().await?;
    mp_writer
        .replace_snapshot(&[], &[], UnixTimestampMillis::now(), build_tip)
        .await?;

    verify_withdrawal_timestamp(&env, &mp_writer).await?;
    let block4 = build_synthetic_block(4, 1, build_tip.hash, false)?;
    let block4_hash = block4.facts.block_header.block_hash;
    writer
        .commit_live_append(
            LiveAppendCommit {
                block: block4,
                subtree_roots: Vec::new(),
                settled_tip,
                created_at: UnixTimestampMillis::new(1_700_000_000_001),
            },
            &activations,
        )
        .await?;

    let (reader, old_snap, _) =
        PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    let pending_txid = verify_mempool_waits_for_appended_tip(&mut mp_writer, &reader).await?;
    let resume = old_snap
        .resolve_wallet_chain_event_stream_start(
            EventStreamStartPosition::LiveTail,
            ChainEventStreamFamily::Visible,
        )
        .await?;
    let old_cursor = resume
        .cursor
        .ok_or_else(|| eyre!("expected live tail cursor"))?;

    verify_reorg_displaced_archive_and_cursor(
        &mut writer,
        &reader,
        &old_snap,
        (settled_tip.hash, block4_hash),
        (&old_cursor, &activations),
    )
    .await?;
    assert_uncertified_reorg_hides_mempool(&env, &reader.mempool_reader(), pending_txid).await?;
    env.cleanup().await
}

/// A displaced block's archive preserves output order across lock kinds.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_displaced_mixed_coinbase_reads_back_every_output_in_order() -> Result<()> {
    let env = PostgresTestEnv::setup("mixedcoinbase").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let initial = build_synthetic_chain(network, 3, 1, true)?;
    let build_tip = BlockId::new(
        BlockHeight::new(3),
        initial[2].facts.block_header.block_hash,
    );
    let settled_tip = BlockId::new(
        BlockHeight::new(2),
        initial[1].facts.block_header.block_hash,
    );
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        build_tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("writer-mixedcoinbase", 1, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(initial, Vec::new()).await?;
    let (mut writer, _fence) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            &activations,
        )
        .await?;

    let block4 = with_mixed_coinbase(build_synthetic_block(4, 1, build_tip.hash, true)?)?;
    let block4_hash = block4.facts.block_header.block_hash;
    let expected = block4
        .facts
        .transactions
        .first()
        .ok_or_else(|| eyre!("block 4 has no coinbase"))?
        .transparent_outputs
        .clone();
    writer
        .commit_live_append(
            LiveAppendCommit {
                block: block4,
                subtree_roots: Vec::new(),
                settled_tip,
                created_at: UnixTimestampMillis::new(1_700_000_000_001),
            },
            &activations,
        )
        .await?;
    let fork_4 = build_synthetic_block(4, 9, build_tip.hash, true)?;
    let fork_5 = build_synthetic_block(5, 9, fork_4.facts.block_header.block_hash, true)?;
    writer
        .commit_live_replacement(
            BlockHeight::new(4),
            vec![(fork_4, Vec::new()), (fork_5, Vec::new())],
            &activations,
            UnixTimestampMillis::new(1_700_000_002_000),
        )
        .await?;

    let (_reader, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(network, true)).await?;
    let page = snapshot
        .displaced_block_summary_page(None, NonZeroU32::new(10).unwrap_or(NonZeroU32::MIN))
        .await?;
    let summary = page
        .blocks
        .iter()
        .find(|summary| summary.block_hash == block4_hash)
        .ok_or_else(|| eyre!("block 4 has no displaced summary"))?;
    assert_eq!(summary.coinbase_outputs, expected);
    let detail = snapshot
        .displaced_block_by_hash(block4_hash)
        .await?
        .ok_or_else(|| eyre!("block 4 has no displaced detail"))?;
    assert_eq!(detail.coinbase_outputs, expected);
    env.cleanup().await
}

fn with_mixed_coinbase(mut block: CanonicalBuildBlock) -> Result<CanonicalBuildBlock> {
    let coinbase = block
        .facts
        .transactions
        .first_mut()
        .ok_or_else(|| eyre!("the block has no transaction"))?;
    coinbase.public_facts.is_coinbase = true;
    coinbase.public_facts.version = TransactionVersion::V7;
    coinbase.public_facts.unsupported_sections = Vec::new();
    coinbase.transparent_outputs = vec![
        zinder_core::TransparentOutputFact::script(0, 1_000, vec![0x76, 0xa9, 0x14, 0x01]),
        zinder_core::TransparentOutputFact::post_quantum(1, 2_000, 1, 1, [0x5a; 32]),
        zinder_core::TransparentOutputFact::script(2, 3_000, vec![0xa9, 0x14, 0x02, 0x87]),
        zinder_core::TransparentOutputFact::post_quantum(3, 4_000, 2, 3, [0x6b; 32]),
    ];
    block.replay_envelope = encode_canonical_block_replay(
        &block.facts,
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    )?;
    Ok(block)
}

async fn verify_withdrawal_timestamp(
    env: &PostgresTestEnv,
    writer: &zinder_postgres::PostgresMempoolWriter,
) -> Result<()> {
    let age_withdrawal = "WITH aged AS (
         UPDATE {schema}.mempool_writer_state SET certification_lost_at = '2000-01-01 00:00:00+00'
         RETURNING id) SELECT COUNT(*) FROM aged";
    assert_eq!(env.count_query(age_withdrawal).await?, 1);
    writer.withdraw_snapshot_certification().await?;
    assert_eq!(
        env.count_query(
            "SELECT COUNT(*) FROM {schema}.mempool_writer_state
             WHERE certified_tip_height IS NULL
               AND certification_lost_at > clock_timestamp() - interval '1 second'",
        )
        .await?,
        1,
    );
    assert_eq!(env.count_query(age_withdrawal).await?, 1);
    writer.withdraw_snapshot_certification().await?;
    writer.refresh_heartbeat().await?;
    assert_eq!(
        env.count_query(
            "SELECT COUNT(*) FROM {schema}.mempool_writer_state
             WHERE certification_lost_at = '2000-01-01 00:00:00+00'",
        )
        .await?,
        1,
    );
    assert_eq!(
        env.count_query(
            "WITH aged AS (UPDATE {schema}.store_metadata
             SET visible_tip_published_at = '2000-01-01 00:00:00+00' RETURNING id)
             SELECT COUNT(*) FROM aged",
        )
        .await?,
        1,
    );
    // A snapshot certified for a tip readers cannot see yet never made the
    // mempool readable, so withdrawing it must not restart their window.
    assert_eq!(
        env.count_query(
            "WITH ahead AS (UPDATE {schema}.mempool_writer_state m
             SET certified_tip_height = s.visible_tip_height + 1,
                 certified_tip_hash = decode(repeat('ab', 32), 'hex')
             FROM {schema}.store_metadata s WHERE m.id = 1 AND s.id = 1 RETURNING m.id)
             SELECT COUNT(*) FROM ahead",
        )
        .await?,
        1,
    );
    writer.withdraw_snapshot_certification().await?;
    assert_eq!(
        env.count_query(
            "SELECT COUNT(*) FROM {schema}.mempool_writer_state
             WHERE certified_tip_height IS NULL
               AND certification_lost_at = '2000-01-01 00:00:00+00'",
        )
        .await?,
        1,
    );
    Ok(())
}

async fn verify_mempool_waits_for_appended_tip(
    mp_writer: &mut zinder_postgres::PostgresMempoolWriter,
    reader: &PostgresCanonicalReader,
) -> Result<zinder_core::TransactionId> {
    let (snap, _) = reader.refresh_snapshot().await?;
    let epoch = snap.chain_epoch();
    let tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
    let mp_reader = reader.mempool_reader();
    assert!(matches!(
        mp_reader.snapshot_page(None, NonZeroU32::MIN, 1_200).await,
        Err(PostgresStoreError::MempoolTipCertificationPending)
    ));
    let opening = mp_reader.snapshot_page_waiting_for_tip(NonZeroU32::MIN, 1_200);
    tokio::pin!(opening);
    tokio::select! {
        biased;
        outcome = &mut opening => return Err(eyre!("snapshot returned before certification: {outcome:?}")),
        () = tokio::time::sleep(Duration::from_millis(150)) => {}
    }
    let entry = make_mempool_entry(1, 128, epoch)?;
    let txid = entry.transaction_id();
    mp_writer
        .replace_snapshot(&[entry], &[], UnixTimestampMillis::now(), tip)
        .await?;
    let certified = opening.await?;
    assert_eq!(certified.chain_epoch_id, epoch.id);
    assert_eq!(certified.entries.len(), 1);
    assert_eq!(certified.entries[0].transaction_id(), txid);
    Ok(txid)
}

async fn assert_uncertified_reorg_hides_mempool(
    env: &PostgresTestEnv,
    reader: &zinder_postgres::PostgresMempoolReader,
    pending_txid: zinder_core::TransactionId,
) -> Result<()> {
    let limit = NonZeroU32::MIN;
    assert!(matches!(
        reader.snapshot_page(None, limit, 4096).await,
        Err(PostgresStoreError::MempoolTipCertificationPending)
    ));
    assert!(matches!(
        reader.events_after(None, limit).await,
        Err(PostgresStoreError::MempoolTipCertificationPending)
    ));

    // Expire the certification window while the writer lease and old snapshot are still live.
    assert_eq!(
        env.count_query(
            "WITH aged AS (UPDATE {schema}.store_metadata
             SET visible_tip_published_at = '2000-01-01 00:00:00+00' RETURNING id)
             SELECT COUNT(*) FROM aged",
        )
        .await?,
        1,
    );
    let (page, lookup) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            reader.snapshot_page_waiting_for_tip(limit, 4096),
            reader.transaction_lookup(pending_txid),
        )
    })
    .await?;
    assert!(matches!(
        page,
        Err(PostgresStoreError::MempoolTipCertificationPending)
    ));
    assert!(matches!(
        lookup,
        Err(PostgresStoreError::MempoolTipCertificationPending)
    ));
    Ok(())
}

async fn verify_reorg_displaced_archive_and_cursor(
    writer: &mut PostgresCanonicalWriter,
    reader: &PostgresCanonicalReader,
    old_snap: &zinder_postgres::PostgresCanonicalSnapshot,
    hashes: (BlockHash, BlockHash),
    cursor_and_activations: (
        &zinder_store::StreamCursorTokenV1,
        &zinder_core::NetworkUpgradeActivations,
    ),
) -> Result<()> {
    let (settled_hash, block4_hash) = hashes;
    let (old_cursor, activations) = cursor_and_activations;
    let cached_height = BlockHeight::new(3);
    assert!(old_snap.compact_block_at(cached_height).await?.is_some());
    assert!(old_snap.block_headers_at(&[cached_height]).await?[0].is_some());
    let fork_3 = build_synthetic_block(3, 9, settled_hash, false)?;
    let fork_4 = build_synthetic_block(4, 9, fork_3.facts.block_header.block_hash, false)?;
    let fork_5 = build_synthetic_block(5, 9, fork_4.facts.block_header.block_hash, false)?;
    writer
        .commit_live_replacement(
            BlockHeight::new(3),
            vec![
                (fork_3, Vec::new()),
                (fork_4, Vec::new()),
                (fork_5, Vec::new()),
            ],
            activations,
            UnixTimestampMillis::new(1_700_000_002_000),
        )
        .await?;

    let stale_read = old_snap.compact_block_at(BlockHeight::new(3)).await;
    assert!(matches!(
        stale_read,
        Err(PostgresStoreError::SnapshotInvalidated { .. })
    ));

    assert!(matches!(
        old_snap.block_headers_at(&[cached_height]).await,
        Err(PostgresStoreError::SnapshotInvalidated { .. })
    ));
    assert!(matches!(
        old_snap.compact_block_by_hash(block4_hash).await,
        Err(PostgresStoreError::SnapshotInvalidated { .. })
    ));

    assert_historical_ranges_invalidated(old_snap).await;

    let (new_snap, _) = reader.refresh_snapshot().await?;
    assert_eq!(
        new_snap.chain_epoch().visible_tip_height,
        BlockHeight::new(5)
    );
    assert_eq!(new_snap.displaced_block_count().await?, 2);
    assert!(
        new_snap
            .displaced_block_by_hash(block4_hash)
            .await?
            .is_some()
    );

    let root_search = new_snap
        .search_displaced_final_note_commitment_roots_page(
            zinder_core::FinalNoteCommitmentRoot::from_bytes([0; 32]),
            None,
            NonZeroU32::new(10).unwrap_or(NonZeroU32::MIN),
        )
        .await?;
    assert!(root_search.coverage.is_some());

    writer.prune_events_before(u64::MAX).await?;
    let (latest_snap, _) = reader.refresh_snapshot().await?;
    let events = latest_snap
        .wallet_chain_event_history(
            Some(old_cursor.clone()),
            ChainEventStreamFamily::Visible,
            NonZeroU32::new(10).unwrap_or(NonZeroU32::MIN),
        )
        .await?;
    assert!(matches!(
        events.first().map(|ev| &ev.event),
        Some(ChainEvent::ChainReorged { .. })
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn writer_fence_rejects_split_brain_and_allows_expired_lease_takeover() -> Result<()> {
    let env = PostgresTestEnv::setup("fence").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let initial = build_synthetic_chain(network, 2, 1, false)?;
    let build_tip = BlockId::new(
        BlockHeight::new(2),
        initial[1].facts.block_header.block_hash,
    );
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        build_tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;

    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("writer-a", 2, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(initial, Vec::new()).await?;
    let (writer_a, _fence) = builder
        .finish_baseline(
            build_tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            &activations,
        )
        .await?;

    let competing = PostgresCanonicalWriter::open_ready(
        env.writer_config("writer-b", 2, Duration::from_secs(30)),
        network,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &activations,
    )
    .await;
    assert!(matches!(
        competing,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));

    let short_writer_a = PostgresCanonicalWriter::open_ready(
        env.writer_config("writer-a", 2, Duration::from_secs(1)),
        network,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &activations,
    )
    .await?;
    assert!(matches!(
        writer_a.open_mempool_writer().await,
        Err(PostgresStoreError::WriterFenceLost { expected_term, .. })
            if expected_term == writer_a.lease_term()
    ));
    tokio::time::sleep(Duration::from_millis(1_300)).await;

    let writer_b = PostgresCanonicalWriter::open_ready(
        env.writer_config("writer-b", 2, Duration::from_secs(30)),
        network,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &activations,
    )
    .await?;
    assert!(writer_b.lease_term() > short_writer_a.lease_term());
    assert!(matches!(
        short_writer_a.open_mempool_writer().await,
        Err(PostgresStoreError::WriterFenceLost { expected_term, .. })
            if expected_term == short_writer_a.lease_term()
    ));
    let _mempool = writer_b.open_mempool_writer().await?;

    assert!(matches!(
        short_writer_a.renew_lease().await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn releasing_writer_leases_allows_immediate_takeover_and_ignores_stale_terms() -> Result<()> {
    let env = PostgresTestEnv::setup("lease_release").await?;
    let activations = sample_regtest_upgrade_activations();
    let writer = build_fee_test_writer(&env).await?;
    let reorg = CanonicalReorgPolicy::new(10)?;
    let open = |owner| {
        PostgresCanonicalWriter::open_ready(
            env.writer_config(owner, 2, Duration::from_secs(60)),
            activations.network(),
            RawBlobRetention::None,
            reorg,
            &activations,
        )
    };
    let current = open("fee-test").await?;
    let _mempool = current.open_mempool_writer().await?;
    writer.release_lease().await?;
    current.renew_lease().await?;
    let term = current.lease_term();
    current.release_lease().await?;
    let (_, _, fence_status) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    assert!(!fence_status.lease_active);
    assert_eq!(fence_status.lease_term, Some(term));
    let successor = open("successor").await?;
    assert!(successor.lease_term() > term);
    let _mempool = successor.open_mempool_writer().await?;
    env.cleanup().await
}

/// Readers report a writer's upgrade park until a writer clears it.
///
/// The park outlives the lease term that recorded it, and a writer that lost
/// its lease can neither record nor clear it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn the_upgrade_park_outlives_the_lease_term_that_recorded_it() -> Result<()> {
    let env = PostgresTestEnv::setup("upgrade_park").await?;
    let activations = sample_regtest_upgrade_activations();
    let lease_ttl = Duration::from_secs(1);
    // Reopening under the same owner with a short lease takes a new term.
    drop(build_fee_test_writer(&env).await?);
    let writer = PostgresCanonicalWriter::open_ready(
        env.writer_config("fee-test", 2, lease_ttl),
        activations.network(),
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &activations,
    )
    .await?;
    let (reader, _, opened) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    assert_eq!(opened.upgrade_not_decodable, None);
    assert_eq!(writer.upgrade_park().await?, None);

    let park = PostgresWriterUpgradePark {
        height: BlockHeight::new(3),
        consensus_branch_id: ConsensusBranchId::new(0xFFFF_FFF0),
        transaction_version: Some(7),
        tip_unconfirmed: false,
    };
    writer.record_upgrade_park(park).await?;
    let (_, held) = reader.refresh_snapshot().await?;
    assert_eq!(held.upgrade_not_decodable, Some(park));
    let (_, _, reopened) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    assert_eq!(reopened.upgrade_not_decodable, Some(park));

    writer.clear_upgrade_park().await?;
    let (_, cleared) = reader.refresh_snapshot().await?;
    assert_eq!(cleared.upgrade_not_decodable, None);

    // A successor writer, such as a restart of the held release, finds the
    // park its predecessor recorded, and readers keep reporting it.
    let unconfirmed = PostgresWriterUpgradePark {
        tip_unconfirmed: true,
        ..park
    };
    writer.record_upgrade_park(unconfirmed).await?;
    tokio::time::sleep(lease_ttl + Duration::from_millis(300)).await;
    let successor = PostgresCanonicalWriter::open_ready(
        env.writer_config("successor", 2, Duration::from_secs(60)),
        activations.network(),
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &activations,
    )
    .await?;
    assert_eq!(successor.upgrade_park().await?, Some(unconfirmed));
    let (_, after_takeover) = reader.refresh_snapshot().await?;
    assert_eq!(after_takeover.lease_term, Some(successor.lease_term()));
    assert_eq!(after_takeover.upgrade_not_decodable, Some(unconfirmed));

    // The predecessor no longer holds the fence, so its writes fail rather
    // than pass for recorded, and the park stays as the successor left it.
    assert!(matches!(
        writer.record_upgrade_park(park).await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    assert!(matches!(
        writer.clear_upgrade_park().await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    let (_, after_stale_writes) = reader.refresh_snapshot().await?;
    assert_eq!(after_stale_writes.upgrade_not_decodable, Some(unconfirmed));

    successor.clear_upgrade_park().await?;
    let (_, after_successor_clear) = reader.refresh_snapshot().await?;
    assert_eq!(after_successor_clear.upgrade_not_decodable, None);
    env.cleanup().await
}

/// Readers and writers read the upgrade park when the backend
/// `statement_timeout` lies inside the read budget, with or without a park.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn the_upgrade_park_reads_under_a_backend_statement_timeout() -> Result<()> {
    let env = PostgresTestEnv::setup("upgrade_park_timeout").await?;
    let activations = sample_regtest_upgrade_activations();
    let timeout_url = env.backend_statement_timeout_url(5_000);
    let mut writer_config = env.writer_config("fee-test", 2, Duration::from_secs(60));
    writer_config.pool.database_url = timeout_url.clone();
    let writer = build_fee_test_writer_with_config(writer_config).await?;
    let mut reader_config = env.reader_config(activations.network(), false);
    reader_config.pool.database_url = timeout_url;
    let (reader, _, opened) = PostgresCanonicalReader::open(reader_config).await?;
    assert_eq!(opened.upgrade_not_decodable, None);
    assert_eq!(writer.upgrade_park().await?, None);
    let (_, refreshed) = reader.refresh_snapshot().await?;
    assert_eq!(refreshed.upgrade_not_decodable, None);

    let park = PostgresWriterUpgradePark {
        height: BlockHeight::new(3),
        consensus_branch_id: ConsensusBranchId::new(0xFFFF_FFF0),
        transaction_version: None,
        tip_unconfirmed: true,
    };
    writer.record_upgrade_park(park).await?;
    assert_eq!(writer.upgrade_park().await?, Some(park));
    let (_, held) = reader.refresh_snapshot().await?;
    assert_eq!(held.upgrade_not_decodable, Some(park));
    env.cleanup().await
}

/// A reader never takes back damage it has read from an older verification
/// record, such as one a lagging standby still serves after the reader saw a
/// newer record elsewhere. Only a newer record clears it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_reader_keeps_damage_an_older_verification_record_does_not_name() -> Result<()> {
    let env = PostgresTestEnv::setup("tsv_revision").await?;
    let activations = sample_regtest_upgrade_activations();
    let writer = build_fee_test_writer(&env).await?;
    let verifier = writer.tree_state_verifier();
    let (reader, _, _) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    let damage = zinder_store::CanonicalStoreDamage {
        site: zinder_store::CanonicalStoreDamageSite::Row(BlockHeight::new(1)),
        pool: Some(ShieldedProtocol::Sapling),
    };
    verifier.record(BlockHeight::new(1), Some(damage)).await?;
    verifier.record(BlockHeight::new(1), Some(damage)).await?;
    assert_eq!(
        reader.refresh_snapshot().await?.1.canonical_store_damaged,
        Some(damage)
    );

    // An endpoint that replayed only the first write serves an older
    // revision; this one also names no damage.
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    client
        .batch_execute(&format!(
            "UPDATE {}.tree_state_verification
             SET revision = 1, damage_site = NULL, damage_height = NULL, damage_pool = NULL",
            env.schema_name
        ))
        .await?;
    assert_eq!(
        reader.refresh_snapshot().await?.1.canonical_store_damaged,
        Some(damage)
    );

    verifier.record(BlockHeight::new(0), None).await?;
    verifier.record(BlockHeight::new(0), None).await?;
    assert_eq!(
        reader.refresh_snapshot().await?.1.canonical_store_damaged,
        None
    );
    driver.abort();
    env.cleanup().await
}

/// A verifier whose writer lost its lease can no longer write the
/// verification record, so it cannot clear damage its successor's readers
/// refuse traffic over.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_verifier_that_lost_its_lease_cannot_change_the_verification_record() -> Result<()> {
    let env = PostgresTestEnv::setup("tsv_fence").await?;
    let activations = sample_regtest_upgrade_activations();
    let lease_ttl = Duration::from_secs(1);
    // Reopening under the same owner with a short lease takes a new term.
    drop(build_fee_test_writer(&env).await?);
    let writer = PostgresCanonicalWriter::open_ready(
        env.writer_config("fee-test", 2, lease_ttl),
        activations.network(),
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &activations,
    )
    .await?;
    let stale_verifier = writer.tree_state_verifier();
    let damage = zinder_store::CanonicalStoreDamage {
        site: zinder_store::CanonicalStoreDamageSite::Row(BlockHeight::new(1)),
        pool: Some(ShieldedProtocol::Sapling),
    };
    stale_verifier
        .record(BlockHeight::new(1), Some(damage))
        .await?;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let record_sql = format!(
        "SELECT revision, next_height, damage_site, damage_height, damage_pool, lease_term
         FROM {}.tree_state_verification WHERE id = 1",
        env.schema_name
    );
    let stored = |row: tokio_postgres::Row| {
        (
            row.get::<_, i64>(0),
            row.get::<_, i64>(1),
            row.get::<_, Option<String>>(2),
            row.get::<_, Option<i64>>(3),
            row.get::<_, Option<String>>(4),
            row.get::<_, i64>(5),
        )
    };
    let recorded = stored(client.query_one(&record_sql, &[]).await?);

    tokio::time::sleep(lease_ttl + Duration::from_millis(300)).await;
    let successor = PostgresCanonicalWriter::open_ready(
        env.writer_config("successor", 2, Duration::from_secs(60)),
        activations.network(),
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &activations,
    )
    .await?;
    assert!(successor.lease_term() > writer.lease_term());

    assert!(matches!(
        stale_verifier.record(BlockHeight::new(0), None).await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    assert_eq!(stored(client.query_one(&record_sql, &[]).await?), recorded);
    let (_, _, fence_status) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    assert_eq!(fence_status.canonical_store_damaged, Some(damage));
    driver.abort();
    env.cleanup().await
}

/// The writer park table is part of the schema: a reader of a store without
/// it fails instead of reporting no hold, and a writer refuses to open it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_store_without_the_upgrade_park_table_is_refused() -> Result<()> {
    let env = PostgresTestEnv::setup("upgrade_park_table").await?;
    let activations = sample_regtest_upgrade_activations();
    let writer = build_fee_test_writer(&env).await?;
    let (reader, _, _) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    client
        .batch_execute(&format!(
            "DROP TABLE {}.canonical_writer_park",
            env.schema_name
        ))
        .await?;
    assert!(matches!(
        reader.refresh_snapshot().await,
        Err(PostgresStoreError::Sql { code: Some(code), .. }) if code == "42P01"
    ));
    assert!(
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false))
            .await
            .is_err()
    );
    drop(writer);
    let refusal = PostgresCanonicalWriter::open_ready(
        env.writer_config("fee-test", 2, Duration::from_secs(60)),
        activations.network(),
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &activations,
    )
    .await
    .err()
    .ok_or_else(|| eyre!("a writer opened a store without the park table"))?;
    assert!(
        matches!(
            &refusal,
            PostgresStoreError::AdmissionRefused { reason } if reason.contains("canonical_writer_park")
        ),
        "{refusal}"
    );
    driver.abort();
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn writer_release_has_a_deadline_when_postgres_holds_the_fence_row() -> Result<()> {
    let env = PostgresTestEnv::setup("lease_release_deadline").await?;
    let writer = build_fee_test_writer(&env).await?;
    let (mut client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let lock = client.transaction().await?;
    lock.query_one(
        &format!(
            "SELECT id FROM {}.canonical_writer_fence WHERE id = 1 FOR UPDATE",
            env.schema_name
        ),
        &[],
    )
    .await?;
    let outcome = tokio::time::timeout(Duration::from_secs(5), writer.release_lease()).await?;
    assert!(matches!(
        outcome,
        Err(PostgresStoreError::WriteDeadlineElapsed { .. })
    ));
    lock.rollback().await?;
    driver.abort();
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn incomplete_construction_reset_truncates_tables() -> Result<()> {
    let env = PostgresTestEnv::setup("truncate_reset").await?;
    let activations = sample_regtest_upgrade_activations();
    let blocks = build_synthetic_chain(activations.network(), 2, 1, false)?;
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        BlockId::new(BlockHeight::new(2), blocks[1].facts.block_header.block_hash),
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let config = env.writer_config("first", 2, Duration::from_secs(60));
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(config, plan.clone(), CURSOR_AUTH_KEY).await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    builder.release_lease().await?;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let trigger_schema = &env.schema_name;
    client
        .batch_execute(&format!(
            "CREATE FUNCTION {trigger_schema}.reject_delete() RETURNS trigger LANGUAGE plpgsql
             AS $$ BEGIN RAISE EXCEPTION 'construction reset must truncate'; END $$;
             CREATE TRIGGER reject_delete BEFORE DELETE ON {trigger_schema}.block_header
             FOR EACH STATEMENT EXECUTE FUNCTION {trigger_schema}.reject_delete();"
        ))
        .await?;

    let config = env.writer_config("restart", 2, Duration::from_secs(60));
    let restarted =
        PostgresCanonicalBuilder::begin_construction(config, plan, CURSOR_AUTH_KEY).await?;
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.block_header")
            .await?,
        0
    );
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.live_tail_block")
            .await?,
        0
    );
    restarted.release_lease().await?;
    driver.abort();
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn stale_construction_probe_preserves_the_published_baseline() -> Result<()> {
    let env = PostgresTestEnv::setup("stale_probe").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let blocks = build_synthetic_chain(network, 2, 1, false)?;
    let tip = BlockId::new(BlockHeight::new(2), blocks[1].facts.block_header.block_hash);
    let reorg = CanonicalReorgPolicy::new(10)?;
    let plan =
        CanonicalStoreBuildPlan::complete(&activations, 0, tip, RawBlobRetention::None, reorg)?;
    let mut first = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("publisher", 2, Duration::from_secs(60)),
        plan.clone(),
        CURSOR_AUTH_KEY,
    )
    .await?;
    assert!(!zinder_postgres::probe_ready_store(&env.write_pool_config(), network).await?);
    first.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, fence) = first
        .finish_baseline(tip, UnixTimestampMillis::new(1), &activations)
        .await?;
    writer.release_lease().await?;

    let successor = env.writer_config("stale-probe", 2, Duration::from_secs(60));
    let attempt =
        PostgresCanonicalBuilder::begin_construction(successor.clone(), plan, [42; 32]).await;
    assert!(matches!(
        attempt,
        Err(PostgresStoreError::StoreAlreadyReady { .. })
    ));
    let reopened = PostgresCanonicalWriter::open_ready(
        successor,
        network,
        RawBlobRetention::None,
        reorg,
        &activations,
    )
    .await?;
    assert_eq!(reopened.event_fence(), fence);
    assert_eq!(
        reopened.block_hash_at_height(tip.height).await?,
        Some(tip.hash)
    );
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.block_header")
            .await?,
        2
    );
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.chain_event")
            .await?,
        1
    );
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn failed_publication_and_ready_admission_release_the_writer_lease() -> Result<()> {
    let env = PostgresTestEnv::setup("admission_release").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let blocks = build_synthetic_chain(network, 2, 1, false)?;
    let tip = BlockId::new(BlockHeight::new(2), blocks[1].facts.block_header.block_hash);
    let reorg = CanonicalReorgPolicy::new(10)?;
    let plan =
        CanonicalStoreBuildPlan::complete(&activations, 0, tip, RawBlobRetention::None, reorg)?;
    let initial = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("unpublished", 2, Duration::from_secs(60)),
        plan.clone(),
        CURSOR_AUTH_KEY,
    )
    .await?;
    let publication = initial
        .finish_baseline(tip, UnixTimestampMillis::new(1), &activations)
        .await;
    assert!(matches!(
        publication,
        Err(PostgresStoreError::InvalidRequest { .. })
    ));
    let mut successor = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("successor", 2, Duration::from_secs(60)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    successor.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = successor
        .finish_baseline(tip, UnixTimestampMillis::new(1), &activations)
        .await?;
    writer.release_lease().await?;

    let rejected = PostgresCanonicalWriter::open_ready(
        env.writer_config("wrong-policy", 2, Duration::from_secs(60)),
        Network::ZcashMainnet,
        RawBlobRetention::None,
        reorg,
        &activations,
    )
    .await;
    assert!(matches!(
        rejected,
        Err(PostgresStoreError::AdmissionRefused { .. })
    ));
    PostgresCanonicalWriter::open_ready(
        env.writer_config("after-rejection", 2, Duration::from_secs(60)),
        network,
        RawBlobRetention::None,
        reorg,
        &activations,
    )
    .await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn construction_refuses_a_writer_missing_truncate_privilege() -> Result<()> {
    let env = PostgresTestEnv::setup("truncate_grant").await?;
    let activations = sample_regtest_upgrade_activations();
    let blocks = build_synthetic_chain(activations.network(), 2, 1, false)?;
    let tip = BlockId::new(BlockHeight::new(2), blocks[1].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("publisher", 2, Duration::from_secs(60)),
        plan.clone(),
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    builder.release_lease().await?;

    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let namespace = &env.schema_name;
    let role = format!("{namespace}_writer");
    client
        .batch_execute(&format!(
            "CREATE ROLE {role};
         GRANT USAGE ON SCHEMA {namespace} TO {role};
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {namespace} TO {role};"
        ))
        .await?;
    let mut restricted = env.writer_config(&role, 2, Duration::from_secs(60));
    let mut url = url::Url::parse(env.write_url.expose_secret())?;
    url.query_pairs_mut()
        .append_pair("options", &format!("-crole={role}"));
    restricted.pool.database_url = SecretString::from(url.to_string());
    let attempt =
        PostgresCanonicalBuilder::begin_construction(restricted, plan, CURSOR_AUTH_KEY).await;
    let rejection = attempt
        .err()
        .ok_or_else(|| eyre!("reset accepted a writer without TRUNCATE"))?;
    assert!(
        matches!(&rejection, PostgresStoreError::AdmissionRefused { reason }
        if reason.contains("requires TRUNCATE") && reason.contains("live_tail_block")),
        "{rejection}"
    );
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.block_header")
            .await?,
        2
    );
    client
        .batch_execute(&format!("DROP OWNED BY {role}; DROP ROLE {role}"))
        .await?;
    driver.abort();
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn mempool_writer_and_reader_enforce_byte_cap_and_heartbeat_liveness() -> Result<()> {
    const {
        assert!(DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES >= 3_670_016);
    }
    let env = PostgresTestEnv::setup("mempool").await?;
    let (writer, reader, epoch) = open_mempool_store(&env, Duration::from_secs(1)).await?;
    let mut mp_writer = writer.open_mempool_writer().await?;
    let mp_reader = reader.mempool_reader();
    verify_mempool_lifecycle(&mut mp_writer, &mp_reader, epoch).await?;
    env.cleanup().await
}

/// Builds a two-block store and opens a reader at its visible tip.
async fn open_mempool_store(
    env: &PostgresTestEnv,
    lease_ttl: Duration,
) -> Result<(
    PostgresCanonicalWriter,
    PostgresCanonicalReader,
    zinder_core::ChainEpoch,
)> {
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let initial = build_synthetic_chain(network, 2, 1, false)?;
    let build_tip = BlockId::new(
        BlockHeight::new(2),
        initial[1].facts.block_header.block_hash,
    );
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        build_tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;

    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("writer-mp", 2, lease_ttl),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(initial, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(
            build_tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            &activations,
        )
        .await?;

    let (reader, snap, _) =
        PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    Ok((writer, reader, snap.chain_epoch()))
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn opaque_mempool_entry_reads_as_pending_until_mined() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_opaque").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let initial = build_synthetic_chain(network, 2, 1, false)?;
    let build_tip = BlockId::new(
        BlockHeight::new(2),
        initial[1].facts.block_header.block_hash,
    );
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        build_tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("writer-mp-opaque", 2, Duration::from_secs(5)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(initial, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(
            build_tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            &activations,
        )
        .await?;
    let (reader, snap, _) =
        PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    let mut mp_writer = writer.open_mempool_writer().await?;
    let mp_reader = reader.mempool_reader();
    verify_opaque_mempool_entry(&mut mp_writer, &mp_reader, snap.chain_epoch()).await?;
    env.cleanup().await
}

/// An opaque row reads as pending, not absent, and a mined removal deletes it.
async fn verify_opaque_mempool_entry(
    mp_writer: &mut zinder_postgres::PostgresMempoolWriter,
    mp_reader: &zinder_postgres::PostgresMempoolReader,
    epoch: zinder_core::ChainEpoch,
) -> Result<()> {
    let tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
    let opaque = MempoolEntry::opaque(
        zinder_core::TransactionId::from_bytes([0xEE; 32]),
        None,
        RawTransactionBytes::new(vec![0xFF; 64]),
        MempoolObservation {
            first_seen_unix_millis: UnixTimestampMillis::new(1_700_000_000_900),
            first_seen_chain_epoch: epoch,
        },
    );
    let entries = vec![make_mempool_entry(1, 64, epoch)?, opaque.clone()];
    mp_writer
        .replace_snapshot(
            &entries,
            &[],
            UnixTimestampMillis::new(1_700_000_001_000),
            tip,
        )
        .await?;

    let PostgresMempoolTransactionLookup::Pending(pending) = mp_reader
        .transaction_lookup(opaque.transaction_id())
        .await?
    else {
        return Err(eyre!("an opaque entry must read as pending"));
    };
    assert_eq!(*pending, opaque);
    let page = mp_reader
        .snapshot_page(
            None,
            NonZeroU32::MIN.saturating_add(9),
            DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
        )
        .await?;
    assert_eq!(
        page.entries
            .iter()
            .filter(|entry| entry.is_opaque())
            .count(),
        1
    );

    let decoded = make_mempool_entry(0xEE, 96, epoch)?;
    verify_opaque_entry_replacement(mp_writer, mp_reader, &entries, &decoded).await?;

    let delta = PostgresMempoolDelta {
        added: Vec::new(),
        invalidated: Vec::new(),
        mined: vec![(
            decoded.transaction_id(),
            tip,
            UnixTimestampMillis::new(1_700_000_002_000),
        )],
    };
    mp_writer.apply_delta(&delta, 100).await?;
    assert!(matches!(
        mp_reader
            .transaction_lookup(decoded.transaction_id())
            .await?,
        PostgresMempoolTransactionLookup::Absent { .. }
    ));
    Ok(())
}

/// A decoded addition replaces an opaque entry once and keeps its first observation.
///
/// Repeating live entries appends no event, and after the replacement
/// repeating the opaque form changes nothing.
async fn verify_opaque_entry_replacement(
    mp_writer: &mut zinder_postgres::PostgresMempoolWriter,
    mp_reader: &zinder_postgres::PostgresMempoolReader,
    live_entries: &[MempoolEntry],
    decoded: &MempoolEntry,
) -> Result<()> {
    let event_count = || async {
        Ok::<_, eyre::Report>(
            mp_reader
                .events_after(None, NonZeroU32::new(64).unwrap_or(NonZeroU32::MIN))
                .await?
                .len(),
        )
    };
    let opaque_observation = live_entries
        .iter()
        .find(|entry| entry.transaction_id() == decoded.transaction_id())
        .map(MempoolEntry::observation)
        .ok_or_else(|| eyre!("the decoded entry must replace a live opaque entry"))?;
    let observed_at = UnixTimestampMillis::new(1_700_000_001_500);
    let repeat = PostgresMempoolDelta {
        added: live_entries
            .iter()
            .map(|entry| (entry.clone(), observed_at))
            .collect(),
        invalidated: Vec::new(),
        mined: Vec::new(),
    };
    let before = event_count().await?;
    mp_writer.apply_delta(&repeat, 100).await?;
    assert_eq!(event_count().await?, before);

    let replacement = PostgresMempoolDelta {
        added: vec![(decoded.clone(), observed_at)],
        invalidated: Vec::new(),
        mined: Vec::new(),
    };
    mp_writer.apply_delta(&replacement, 100).await?;
    assert_eq!(event_count().await?, before + 1);
    let PostgresMempoolTransactionLookup::Pending(pending) = mp_reader
        .transaction_lookup(decoded.transaction_id())
        .await?
    else {
        return Err(eyre!("a replaced entry must read as pending"));
    };
    assert_eq!(
        *pending,
        decoded.clone().with_observation(opaque_observation)
    );

    mp_writer.apply_delta(&repeat, 100).await?;
    assert_eq!(event_count().await?, before + 1);
    Ok(())
}

async fn verify_mempool_lifecycle(
    mp_writer: &mut zinder_postgres::PostgresMempoolWriter,
    mp_reader: &zinder_postgres::PostgresMempoolReader,
    epoch: zinder_core::ChainEpoch,
) -> Result<()> {
    let tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
    let absent = zinder_core::TransactionId::from_bytes([0x99; 32]);
    assert!(matches!(
        mp_reader.events_after(None, NonZeroU32::MIN).await,
        Err(PostgresStoreError::MempoolTipCertificationPending)
    ));
    let entries = vec![
        make_mempool_entry(1, 700, epoch)?,
        make_mempool_entry(2, 700, epoch)?,
        make_mempool_entry(3, 700, epoch)?,
    ];
    mp_writer
        .replace_snapshot(
            &entries,
            &[],
            UnixTimestampMillis::new(1_700_000_001_000),
            tip,
        )
        .await?;

    let page1 = mp_reader
        .snapshot_page(None, NonZeroU32::new(100).unwrap_or(NonZeroU32::MIN), 1_200)
        .await?;
    assert!(page1.entries.len() < 3);

    let full_page = mp_reader
        .snapshot_page(
            None,
            NonZeroU32::new(100).unwrap_or(NonZeroU32::MIN),
            DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
        )
        .await?;
    assert!(full_page.next_cursor.is_none());
    assert_eq!(full_page.entries.len(), 3);

    verify_snapshot_continuation(mp_reader, &page1, epoch.id).await?;
    verify_snapshot_walk_survives_inserts(mp_writer, mp_reader, &page1, epoch).await?;
    mp_writer
        .replace_snapshot(
            &entries,
            &[],
            UnixTimestampMillis::new(1_700_000_001_500),
            tip,
        )
        .await?;
    assert_snapshot_expired(mp_reader, &page1).await?;
    let before_delta = mp_reader
        .snapshot_page(None, NonZeroU32::MIN, 1_200)
        .await?;
    let added = make_mempool_entry(0, 128, epoch)?;
    let delta = PostgresMempoolDelta {
        added: vec![(added, UnixTimestampMillis::new(1_700_000_002_000))],
        invalidated: vec![(
            entries[1].transaction_id(),
            MempoolEvictionReason::Expired,
            UnixTimestampMillis::new(1_700_000_002_000),
        )],
        mined: Vec::new(),
    };
    mp_writer.apply_delta(&delta, 100).await?;
    assert_snapshot_expired(mp_reader, &before_delta).await?;
    assert!(matches!(
        mp_reader
            .transaction_lookup(entries[1].transaction_id())
            .await?,
        PostgresMempoolTransactionLookup::Absent { .. }
    ));
    assert!(matches!(
        mp_reader
            .transaction_lookup(entries[0].transaction_id())
            .await?,
        PostgresMempoolTransactionLookup::Pending(_)
    ));
    assert_membership_history(mp_reader).await?;
    verify_mempool_recertification(mp_writer, mp_reader, tip, absent).await?;

    tokio::time::sleep(Duration::from_millis(1_300)).await;
    assert_mempool_unavailable_without_wait(mp_reader).await
}

async fn assert_membership_history(reader: &zinder_postgres::PostgresMempoolReader) -> Result<()> {
    let events = reader
        .events_after(None, NonZeroU32::new(20).unwrap_or(NonZeroU32::MIN))
        .await?;
    // Seeds 1-3 join with the first snapshot and 0 and 4 with a delta. The
    // second snapshot drops 0 and 4, and the last delta drops 2 and adds 0.
    assert_eq!(
        events
            .iter()
            .map(|envelope| (
                matches!(envelope.event, zinder_store::MempoolEvent::Added { .. }),
                envelope.transaction_id().as_bytes()[0],
            ))
            .collect::<Vec<_>>(),
        [
            (true, 1),
            (true, 2),
            (true, 3),
            (true, 0),
            (true, 4),
            (false, 0),
            (false, 4),
            (false, 2),
            (true, 0),
        ]
    );
    Ok(())
}

async fn assert_mempool_unavailable_without_wait(
    reader: &zinder_postgres::PostgresMempoolReader,
) -> Result<()> {
    let refusal = tokio::time::timeout(
        Duration::from_secs(1),
        reader.snapshot_page_waiting_for_tip(NonZeroU32::MIN, DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES),
    )
    .await?;
    assert!(matches!(
        refusal,
        Err(PostgresStoreError::MempoolUnavailable)
    ));
    let txid = zinder_core::TransactionId::from_bytes([1; 32]);
    let (point, events) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(
            reader.transaction_lookup(txid),
            reader.events_after(None, NonZeroU32::MIN)
        )
    })
    .await?;
    assert!(matches!(point, Err(PostgresStoreError::MempoolUnavailable)));
    assert!(matches!(
        events,
        Err(PostgresStoreError::MempoolUnavailable)
    ));
    Ok(())
}

async fn verify_snapshot_walk_survives_inserts(
    writer: &mut zinder_postgres::PostgresMempoolWriter,
    reader: &zinder_postgres::PostgresMempoolReader,
    first: &zinder_postgres::PostgresMempoolSnapshotPage,
    epoch: zinder_core::ChainEpoch,
) -> Result<()> {
    let now = UnixTimestampMillis::now();
    let before_position = make_mempool_entry(0, 128, epoch)?;
    let after_position = make_mempool_entry(4, 128, epoch)?;
    let added_txids = [
        before_position.transaction_id(),
        after_position.transaction_id(),
    ];
    writer
        .apply_delta(
            &PostgresMempoolDelta {
                added: vec![(before_position, now), (after_position, now)],
                invalidated: Vec::new(),
                mined: Vec::new(),
            },
            100,
        )
        .await?;

    let mut next_cursor = first.next_cursor.clone();
    for seed in [2, 3] {
        let cursor = next_cursor
            .as_ref()
            .ok_or_else(|| eyre!("missing continuation"))?;
        let page = reader
            .snapshot_page(Some(cursor), NonZeroU32::MIN, 1_200)
            .await?;
        assert_eq!(page.events_resume_cursor, first.events_resume_cursor);
        assert_eq!(page.entries, [make_mempool_entry(seed, 700, epoch)?]);
        next_cursor = page.next_cursor;
    }
    assert!(next_cursor.is_none());

    let anchor = first
        .events_resume_cursor
        .as_ref()
        .ok_or_else(|| eyre!("missing event anchor"))?;
    let events = reader
        .events_after(Some(reader.decode_event_cursor(anchor)?), NonZeroU32::MAX)
        .await?;
    assert_eq!(
        events
            .iter()
            .map(zinder_store::MempoolEventEnvelope::transaction_id)
            .collect::<Vec<_>>(),
        added_txids
    );

    // Adding a transaction that is already live changes nothing, so the
    // snapshot walk stays valid; removing one expires it.
    writer
        .apply_delta(
            &PostgresMempoolDelta {
                added: vec![(make_mempool_entry(2, 128, epoch)?, now)],
                invalidated: Vec::new(),
                mined: Vec::new(),
            },
            100,
        )
        .await?;
    let repeated = reader
        .events_after(Some(reader.decode_event_cursor(anchor)?), NonZeroU32::MAX)
        .await?;
    assert_eq!(repeated.len(), added_txids.len());
    let resumed = reader
        .snapshot_page(first.next_cursor.as_ref(), NonZeroU32::MIN, 1_200)
        .await?;
    assert_eq!(resumed.entries, [make_mempool_entry(2, 700, epoch)?]);
    Ok(())
}

async fn assert_snapshot_expired(
    reader: &zinder_postgres::PostgresMempoolReader,
    page: &zinder_postgres::PostgresMempoolSnapshotPage,
) -> Result<()> {
    let cursor = page
        .next_cursor
        .as_ref()
        .ok_or_else(|| eyre!("missing continuation"))?;
    assert!(matches!(
        reader
            .snapshot_page(Some(cursor), NonZeroU32::MIN, 1_200)
            .await,
        Err(PostgresStoreError::SnapshotCursorExpired)
    ));
    Ok(())
}

async fn verify_mempool_recertification(
    writer: &mut zinder_postgres::PostgresMempoolWriter,
    reader: &zinder_postgres::PostgresMempoolReader,
    tip: BlockId,
    missing: zinder_core::TransactionId,
) -> Result<()> {
    let certified = reader.snapshot_page(None, NonZeroU32::MIN, 1_200).await?;
    writer.withdraw_snapshot_certification().await?;
    writer.refresh_heartbeat().await?;
    assert!(reader.live_heartbeat_age().await?.is_some());
    assert_snapshot_expired(reader, &certified).await?;
    assert!(matches!(
        reader.snapshot_page(None, NonZeroU32::MIN, 1_200).await,
        Err(PostgresStoreError::MempoolTipCertificationPending)
    ));
    assert!(matches!(
        reader.events_after(None, NonZeroU32::MIN).await,
        Err(PostgresStoreError::MempoolTipCertificationPending)
    ));
    let different_tip = BlockId::new(tip.height, BlockHash::from_bytes([0x42; 32]));
    writer
        .replace_snapshot(&[], &[], UnixTimestampMillis::now(), different_tip)
        .await?;
    assert!(matches!(
        reader.events_after(None, NonZeroU32::MIN).await,
        Err(PostgresStoreError::MempoolTipCertificationPending)
    ));
    writer
        .replace_snapshot(&[], &[], UnixTimestampMillis::now(), tip)
        .await?;
    assert!(matches!(
        reader.transaction_lookup(missing).await?,
        PostgresMempoolTransactionLookup::Absent { .. }
    ));
    Ok(())
}

async fn verify_snapshot_continuation(
    reader: &zinder_postgres::PostgresMempoolReader,
    first: &zinder_postgres::PostgresMempoolSnapshotPage,
    epoch_id: zinder_core::ChainEpochId,
) -> Result<()> {
    assert_eq!(first.chain_epoch_id, epoch_id);
    let cursor = first
        .next_cursor
        .as_ref()
        .ok_or_else(|| eyre!("missing continuation"))?;
    let (position, generation) =
        cursor.decode_snapshot_page_with_generation(Network::ZcashRegtest, CURSOR_AUTH_KEY)?;
    let second = reader
        .snapshot_page(Some(cursor), NonZeroU32::MIN, 1_200)
        .await?;
    let anchor = first
        .events_resume_cursor
        .as_ref()
        .ok_or_else(|| eyre!("missing resume anchor"))?;
    assert_eq!(reader.decode_event_cursor(anchor)?, first.latest_sequence);
    assert_eq!(generation.1, first.latest_sequence);
    assert_eq!(second.latest_sequence, first.latest_sequence);
    assert_eq!(second.events_resume_cursor, first.events_resume_cursor);
    assert_eq!(second.entries.len(), 1);
    assert!(second.entries[0].transaction_id() > position.after_transaction_id);
    let no_anchor = StreamCursorTokenV1::snapshot_page_with_generation(
        SnapshotPageCursorAnchor {
            network: Network::ZcashRegtest,
            events_resume_anchor: None,
            after_transaction_id: position.after_transaction_id,
        },
        CURSOR_AUTH_KEY,
        generation,
    )?;
    let page = reader
        .snapshot_page(Some(&no_anchor), NonZeroU32::MIN, 1_200)
        .await?;
    assert!(page.events_resume_cursor.is_none());
    let continuation = page
        .next_cursor
        .as_ref()
        .ok_or_else(|| eyre!("missing continuation"))?;
    let last = reader
        .snapshot_page(Some(continuation), NonZeroU32::MIN, 1_200)
        .await?;
    assert!(last.events_resume_cursor.is_none());

    let mut tampered = no_anchor.as_bytes().to_vec();
    let generation_byte = zinder_store::SNAPSHOT_PAGE_CURSOR_LEN - 32;
    tampered[generation_byte] ^= 1;
    let invalid = StreamCursorTokenV1::from_bytes(tampered);
    assert!(matches!(
        reader
            .snapshot_page(Some(&invalid), NonZeroU32::MIN, 1_200)
            .await,
        Err(PostgresStoreError::EventCursorInvalid { .. })
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn fixed_tip_confirmation_rejects_different_partial_frontier() -> Result<()> {
    let env = PostgresTestEnv::setup("frontier").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let mut block = build_synthetic_block(1, 1, network.genesis_hash(), false)?;
    let height = block.facts.block_header.height;
    let tip = BlockId::new(height, block.facts.block_header.block_hash);
    let time = block.compact_block.time();
    let frontier = |commitment| -> Result<_> {
        let mut accumulator = CommitmentTreeAccumulator::from_validated_frontiers(
            BlockHeight::new(0),
            &CommitmentTreeFrontiers::default(),
            &activations,
        )?;
        accumulator.append_block_commitments(height, &[commitment], &[], &[])?;
        assert_eq!(accumulator.completed_subtree_roots(), []);
        Ok(accumulator.cross_checked_frontiers()?)
    };
    let constructed = CommitmentTreeCheckpoint::new(tip, time, frontier([1; 32])?);
    let observed = CommitmentTreeCheckpoint::new(tip, time, frontier([2; 32])?);
    assert_eq!(constructed.tip_metadata(), observed.tip_metadata());
    block.tip_metadata = constructed.tip_metadata();
    block.tree_state_checkpoint = Some(constructed.clone());

    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("checkpoint", 2, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(vec![block], Vec::new()).await?;
    assert!(matches!(
        builder.confirm_source_tip_checkpoint(&observed).await,
        Err(PostgresStoreError::InvalidRequest { .. })
    ));
    assert!(!probe_ready_store(&env.read_pool_config(), network).await?);
    builder.confirm_source_tip_checkpoint(&constructed).await?;
    drop(builder);
    env.cleanup().await
}

fn build_none_retention_block(
    height_val: u32,
    salt: u8,
    parent_hash: BlockHash,
    checkpoint_frontiers: Option<CommitmentTreeFrontiers>,
) -> Result<CanonicalBuildBlock> {
    let mut blk = build_synthetic_block(height_val, salt, parent_hash, true)?;
    blk.block_blob = None;
    blk.transaction_blobs.clear();
    blk.tree_state_checkpoint = checkpoint_frontiers.map(|frontiers| {
        CommitmentTreeCheckpoint::new(
            BlockId::new(
                BlockHeight::new(height_val),
                blk.facts.block_header.block_hash,
            ),
            height_val.saturating_add(1_700_000_000),
            frontiers,
        )
    });
    Ok(blk)
}

fn empty_frontiers_after_height(
    height_val: u32,
    activations: &NetworkUpgradeActivations,
) -> Result<CommitmentTreeFrontiers> {
    let mut acc = CommitmentTreeAccumulator::from_validated_frontiers(
        BlockHeight::new(0),
        &CommitmentTreeFrontiers::default(),
        activations,
    )?;
    for step in 1..=height_val {
        acc.append_block_commitments(BlockHeight::new(step), &[], &[], &[])?;
    }
    Ok(acc.cross_checked_frontiers()?)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn none_retention_preserves_tx_digests_and_replays_early_tree_state() -> Result<()> {
    let env = PostgresTestEnv::setup("none_early_replay").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let cp1 = empty_frontiers_after_height(1, &activations)?;
    let cp5 = empty_frontiers_after_height(5, &activations)?;
    let cp6 = empty_frontiers_after_height(6, &activations)?;
    let mut parent = network.genesis_hash();
    let mut blocks = Vec::with_capacity(5);
    for h in 1..=5 {
        let cp = match h {
            1 => Some(cp1.clone()),
            5 => Some(cp5.clone()),
            _ => None,
        };
        let blk = build_none_retention_block(h, 7, parent, cp)?;
        parent = blk.facts.block_header.block_hash;
        blocks.push(blk);
    }
    let build_tip = BlockId::new(BlockHeight::new(5), parent);
    let settled_tip = BlockId::new(BlockHeight::new(4), blocks[3].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        build_tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("writer-none", 4, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (mut writer, _fence) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_010_000),
            &activations,
        )
        .await?;
    let blk6 = build_none_retention_block(6, 7, parent, Some(cp6))?;
    writer
        .commit_live_append(
            LiveAppendCommit {
                block: blk6,
                subtree_roots: Vec::new(),
                settled_tip,
                created_at: UnixTimestampMillis::new(1_700_000_011_000),
            },
            &activations,
        )
        .await?;
    let (_, snap, _) = PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    assert_none_tx_digests_and_early_tree(&snap, network.genesis_hash()).await?;
    env.cleanup().await
}

async fn assert_none_tx_digests_and_early_tree(
    snap: &zinder_postgres::PostgresCanonicalSnapshot,
    genesis_hash: BlockHash,
) -> Result<()> {
    let ids = [make_tx_id(2, 7), make_tx_id(6, 7)];
    let mined = snap.mined_transactions(&ids).await?;
    let locs = snap.transaction_locations(&ids).await?;
    for (idx, h) in [2_u32, 6_u32].into_iter().enumerate() {
        let raw_tx = vec![0x01, 0x02, 0x03, u8::try_from(h % 251).unwrap_or(1), 7];
        let want_digest = SerializedBytesDigest::from_serialized_bytes(&raw_tx).as_bytes();
        let entry = mined[idx]
            .as_ref()
            .ok_or_else(|| eyre!("missing mined tx"))?;
        assert!(entry.transaction_blob.is_none());
        assert_eq!(entry.location.serialized_bytes_sha256, Some(want_digest));
        let loc_only = locs[idx].ok_or_else(|| eyre!("missing tx location"))?;
        assert_eq!(loc_only.serialized_bytes_sha256, Some(want_digest));
    }
    let zero_state = snap
        .stored_tree_state_at(BlockHeight::new(0))
        .await?
        .ok_or_else(|| eyre!("missing genesis predecessor tree state"))?;
    assert_eq!(zero_state.block_id().hash, genesis_hash);
    let lookup = snap
        .tree_state_lookup(BlockHeight::new(3))
        .await?
        .ok_or_else(|| eyre!("missing tree_state_lookup(3)"))?;
    let TreeStateLookup::Replay(replay) = lookup else {
        return Err(eyre!("expected replay for sparse height 3"));
    };
    assert_eq!(replay.seed().block_id.height, BlockHeight::new(1));
    let prepared = snap
        .prepare_tree_state(BlockHeight::new(3), None)
        .await?
        .ok_or_else(|| eyre!("missing prepared replay"))?;
    let zinder_postgres::PreparedTreeState::Replay(prepared) = prepared else {
        return Err(eyre!("expected prepared replay for sparse height 3"));
    };
    let outcome = prepared.reconstruct(None)?;
    assert_eq!(
        Some(&outcome),
        snap.replay_tree_state(&replay, None).await?.as_ref()
    );
    let TreeStateReplayOutcome::Replayed { tree_state, .. } = outcome else {
        return Err(eyre!("expected replayed outcome"));
    };
    assert_eq!(tree_state.block_id().height, BlockHeight::new(3));
    assert_eq!(tree_state.block_time_seconds(), 1_700_000_003);
    let expected = empty_frontiers_after_height(3, &sample_regtest_upgrade_activations())?;
    for (pool, frontier) in [
        (ShieldedProtocol::Sapling, expected.sapling()),
        (ShieldedProtocol::Orchard, expected.orchard()),
        (ShieldedProtocol::Ironwood, expected.ironwood()),
    ] {
        assert_eq!(
            tree_state.final_state_bytes(pool),
            frontier.map(zinder_core::CommitmentTreeFrontier::final_state_bytes),
        );
    }
    Ok(())
}

fn replace_postgres_credentials(base_url: &str, role: &str, pass: &str) -> Result<SecretString> {
    let (scheme, rest) = base_url
        .split_once("://")
        .ok_or_else(|| eyre!("postgres url missing scheme"))?;
    let (_old_auth, host_and_db) = rest
        .split_once('@')
        .ok_or_else(|| eyre!("postgres url missing @ authority separator"))?;
    Ok(SecretString::from(format!(
        "{scheme}://{role}:{pass}@{host_and_db}"
    )))
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn writer_cannot_initialize_an_empty_schema_even_when_it_owns_it() -> Result<()> {
    let env = PostgresTestEnv::empty("precreated_schema").await?;
    let role = format!("zpg_lim_{}", std::process::id());
    let pass = "local_test_pass_only_1";
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let setup_sql = format!(
        "DROP ROLE IF EXISTS \"{role}\"; \
         CREATE ROLE \"{role}\" LOGIN PASSWORD '{pass}' NOSUPERUSER NOCREATEDB NOCREATEROLE; \
         GRANT CONNECT ON DATABASE \"{}\" TO \"{role}\"; \
         CREATE SCHEMA \"{}\" AUTHORIZATION \"{role}\";",
        db_name_from_client(&client).await?,
        env.schema_name
    );
    client.batch_execute(&setup_sql).await?;
    let priv_row = client
        .query_one(
            "SELECT has_database_privilege($1, current_database(), 'CREATE')",
            &[&role],
        )
        .await?;
    assert!(!priv_row.get::<_, bool>(0));

    let limited_url = replace_postgres_credentials(env.write_url.expose_secret(), &role, pass)?;
    let mut pool = env.write_pool_config();
    pool.database_url = limited_url;
    let mut cfg = env.writer_config("not-a-migrator", 2, Duration::from_secs(60));
    cfg.pool = pool.clone();
    let attempt = PostgresCanonicalWriter::open_ready(
        cfg,
        Network::ZcashRegtest,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &sample_regtest_upgrade_activations(),
    )
    .await;
    assert!(
        matches!(attempt, Err(PostgresStoreError::AdmissionRefused { reason })
        if reason.contains("migrate apply"))
    );
    assert!(
        matches!(probe_ready_store(&pool, Network::ZcashRegtest).await, Err(PostgresStoreError::AdmissionRefused { reason })
        if reason.contains("migrate apply"))
    );
    assert_eq!(
        zinder_postgres::migration_status(pool, Network::ZcashRegtest).await?,
        None
    );
    assert!(
        zinder_postgres::check_runtime_role(env.write_pool_config(), PostgresRuntimeRole::Writer)
            .await
            .is_err()
    );
    let cleanup_sql = format!(
        "DROP SCHEMA IF EXISTS \"{}\" CASCADE; DROP ROLE IF EXISTS \"{role}\";",
        env.schema_name
    );
    let _ = client.batch_execute(&cleanup_sql).await;
    drop(client);
    driver.abort();
    Ok(())
}

async fn db_name_from_client(client: &tokio_postgres::Client) -> Result<String> {
    let row = client.query_one("SELECT current_database()", &[]).await?;
    Ok(row.get(0))
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn live_append_buffers_settled_blocks_until_full_segment_chunk() -> Result<()> {
    let env = PostgresTestEnv::setup("buffered_sealing").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let mut blocks = build_synthetic_chain(network, 11, 11, false)?;
    let blk4_id = BlockId::new(BlockHeight::new(4), blocks[3].facts.block_header.block_hash);
    let blk5_id = BlockId::new(BlockHeight::new(5), blocks[4].facts.block_header.block_hash);
    let initial: Vec<_> = blocks.drain(0..3).collect();
    let tip3 = BlockId::new(
        BlockHeight::new(3),
        initial[2].facts.block_header.block_hash,
    );
    let settled2 = BlockId::new(
        BlockHeight::new(2),
        initial[1].facts.block_header.block_hash,
    );
    let mut writer =
        build_buffered_sealing_baseline(&env, &activations, initial, tip3, settled2).await?;
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(2));

    let [blk4, blk5, blk6, blk7, blk8, blk9, blk10, blk11]: [_; 8] = blocks
        .try_into()
        .map_err(|_| eyre!("expected 8 remaining synthetic blocks"))?;
    for (idx, (blk, settled_id)) in [(blk4, tip3), (blk5, blk4_id)].into_iter().enumerate() {
        let ts = 1_700_000_001_000 + u64::try_from(idx)? * 1_000;
        writer
            .commit_live_append(
                LiveAppendCommit {
                    block: blk,
                    subtree_roots: Vec::new(),
                    settled_tip: settled_id,
                    created_at: UnixTimestampMillis::new(ts),
                },
                &activations,
            )
            .await?;
    }
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(2));
    assert_eq!(writer.sequence_digest().block_count(), 2);
    assert_buffered_settled_state(&env, network, 1, 3, 5).await?;
    drop(writer);

    let mut reopened = PostgresCanonicalWriter::open_ready(
        env.writer_config("writer-buf", 3, Duration::from_secs(30)),
        network,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(1)?,
        &activations,
    )
    .await?;
    assert_eq!(reopened.sealed_tip_height(), BlockHeight::new(2));
    reopened
        .commit_live_append(
            LiveAppendCommit {
                block: blk6,
                subtree_roots: Vec::new(),
                settled_tip: blk5_id,
                created_at: UnixTimestampMillis::new(1_700_000_003_000),
            },
            &activations,
        )
        .await?;
    assert_eq!(reopened.sealed_tip_height(), BlockHeight::new(5));
    assert_eq!(reopened.sequence_digest().block_count(), 5);
    assert_buffered_settled_state(&env, network, 2, 4, 6).await?;
    assert_overlap_point_reads(&env, network, blk5_id).await?;
    Box::pin(advance_overlap_with_blocked_prune(
        &env,
        &mut reopened,
        &activations,
        [blk7, blk8, blk9, blk10, blk11],
    ))
    .await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn tail_prune_shrinks_after_timeout_and_drains_a_backlog_after_reopen() -> Result<()> {
    let env = PostgresTestEnv::setup("prune_backlog").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let mut blocks = build_synthetic_chain(network, 10, 11, false)?;
    let initial: Vec<_> = blocks.drain(..3).collect();
    let tip3 = BlockId::new(
        BlockHeight::new(3),
        initial[2].facts.block_header.block_hash,
    );
    let settled2 = BlockId::new(
        BlockHeight::new(2),
        initial[1].facts.block_header.block_hash,
    );
    let mut writer =
        build_buffered_sealing_baseline(&env, &activations, initial, tip3, settled2).await?;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let namespace = &env.schema_name;
    seed_stale_prune_rows(&client, namespace, 350).await?;
    slow_prune_trigger(&client, namespace, 32).await?;

    let mut blocks = blocks.into_iter();
    let mut visible = tip3;
    let stale_count = "SELECT COUNT(*) FROM {schema}.live_tail_block WHERE height < 0";
    for expected in [318, 286] {
        let block = blocks.next().ok_or_else(|| eyre!("missing block"))?;
        visible = append_prune_test_block(&mut writer, &activations, visible, block).await?;
        assert_eq!(env.count_query(stale_count).await?, expected);
    }
    client
        .batch_execute(&format!(
            "DROP TRIGGER slow_prune ON {namespace}.live_tail_block"
        ))
        .await?;
    writer.release_lease().await?;
    let mut reopened = PostgresCanonicalWriter::open_ready(
        env.writer_config("drain", 3, Duration::from_secs(60)),
        network,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(1)?,
        &activations,
    )
    .await?;

    for (block, expected) in blocks.zip([222, 158, 94, 30, 0]) {
        visible = append_prune_test_block(&mut reopened, &activations, visible, block).await?;
        assert_eq!(env.count_query(stale_count).await?, expected);
    }
    assert_eq!(visible.height, BlockHeight::new(10));
    driver.abort();
    env.cleanup().await
}

async fn seed_stale_prune_rows(
    client: &tokio_postgres::Client,
    namespace: &str,
    stale_rows: u32,
) -> Result<()> {
    client.batch_execute(&format!(
        "INSERT INTO {namespace}.live_tail_block
         SELECT stale.height, block_hash, previous_block_hash, compact_block_bytes, compact_block_proto,
                canonical_replay_bytes, raw_block_bytes, raw_tx_slices_bytes
         FROM {namespace}.live_tail_block CROSS JOIN generate_series(-{stale_rows}, -1) AS stale(height)
         WHERE {namespace}.live_tail_block.height = 3"
    )).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn timing_out_a_prune_leaves_a_short_lease_usable_for_the_next_append() -> Result<()> {
    let env = PostgresTestEnv::setup("short_prune_lease").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let mut blocks = build_synthetic_chain(network, 5, 11, false)?;
    let initial: Vec<_> = blocks.drain(..3).collect();
    let tip = BlockId::new(
        BlockHeight::new(3),
        initial[2].facts.block_header.block_hash,
    );
    let settled = BlockId::new(
        BlockHeight::new(2),
        initial[1].facts.block_header.block_hash,
    );
    let fixture =
        build_buffered_sealing_baseline(&env, &activations, initial, tip, settled).await?;
    fixture.release_lease().await?;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    seed_stale_prune_rows(&client, &env.schema_name, 8).await?;
    slow_prune_trigger(&client, &env.schema_name, 1).await?;
    let mut writer = PostgresCanonicalWriter::open_ready(
        env.writer_config("short-lease", 3, Duration::from_secs(1)),
        network,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(1)?,
        &activations,
    )
    .await?;
    let [first, second]: [_; 2] = blocks
        .try_into()
        .map_err(|_| eyre!("expected two appends"))?;
    let first = append_prune_test_block(&mut writer, &activations, tip, first).await?;
    let final_tip = append_prune_test_block(&mut writer, &activations, first, second).await?;
    assert_eq!(final_tip.height.value(), 5);
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.live_tail_block WHERE height < 0")
            .await?,
        8,
        "both timed-out deletes should have rolled back",
    );
    assert!(slow_prune_attempts(&env).await? >= 2);
    driver.abort();
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn live_tail_remains_bounded_when_only_single_row_prunes_fit() -> Result<()> {
    let env = PostgresTestEnv::setup("single_row_prunes").await?;
    let activations = sample_regtest_upgrade_activations();
    let mut blocks = build_synthetic_chain(activations.network(), 36, 11, false)?;
    let initial: Vec<_> = blocks.drain(..3).collect();
    let mut visible = BlockId::new(
        BlockHeight::new(3),
        initial[2].facts.block_header.block_hash,
    );
    let settled = BlockId::new(
        BlockHeight::new(2),
        initial[1].facts.block_header.block_hash,
    );
    let mut writer =
        build_buffered_sealing_baseline(&env, &activations, initial, visible, settled).await?;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    slow_prune_trigger(&client, &env.schema_name, 1).await?;

    let mut largest_warmup_tail = 0;
    for block in blocks {
        visible = append_prune_test_block(&mut writer, &activations, visible, block).await?;
        let rows = env
            .count_query("SELECT COUNT(*) FROM {schema}.live_tail_block")
            .await?;
        if visible.height.value() <= 18 {
            largest_warmup_tail = largest_warmup_tail.max(rows);
        } else {
            assert!(
                rows <= largest_warmup_tail,
                "tail grew to {rows} at height {}",
                visible.height.value()
            );
        }
    }
    assert_eq!(visible.height.value(), 36);
    assert!(
        slow_prune_attempts(&env).await? > 0,
        "slow deletes never ran"
    );
    driver.abort();
    env.cleanup().await
}

async fn slow_prune_attempts(env: &PostgresTestEnv) -> Result<i64> {
    env.count_query(
        "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM {schema}.slow_prune_attempts",
    )
    .await
}

async fn slow_prune_trigger(
    client: &tokio_postgres::Client,
    namespace: &str,
    max_fast_rows: u32,
) -> Result<()> {
    client
        .batch_execute(&format!(
            "CREATE SEQUENCE {namespace}.slow_prune_attempts;
         CREATE FUNCTION {namespace}.slow_prune() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF (SELECT count(*) FROM pruned) > {max_fast_rows} THEN
                 PERFORM nextval('{namespace}.slow_prune_attempts');
                 PERFORM pg_sleep(3);
             END IF;
             RETURN NULL;
         END $$;
         CREATE TRIGGER slow_prune AFTER DELETE ON {namespace}.live_tail_block
         REFERENCING OLD TABLE AS pruned FOR EACH STATEMENT
         EXECUTE FUNCTION {namespace}.slow_prune()"
        ))
        .await?;
    Ok(())
}

async fn append_prune_test_block(
    writer: &mut PostgresCanonicalWriter,
    activations: &NetworkUpgradeActivations,
    settled_tip: BlockId,
    block: CanonicalBuildBlock,
) -> Result<BlockId> {
    Ok(writer
        .commit_live_append(
            LiveAppendCommit {
                block,
                subtree_roots: Vec::new(),
                settled_tip,
                created_at: UnixTimestampMillis::new(1_700_000_005_000),
            },
            activations,
        )
        .await?
        .visible_tip())
}

async fn assert_overlap_pruned_and_falls_back(
    env: &PostgresTestEnv,
    network: Network,
) -> Result<()> {
    assert_eq!(
        env.count_query("SELECT MIN(height) FROM {schema}.live_tail_block")
            .await?,
        6,
    );
    assert_buffered_settled_state(env, network, 3, 6, 11).await?;
    let removed = env.count_query(
        "WITH removed AS (DELETE FROM {schema}.live_tail_block WHERE height = 7 RETURNING height)
         SELECT COUNT(*) FROM removed",
    ).await?;
    assert_eq!(removed, 1);
    assert_buffered_settled_state(env, network, 3, 5, 11).await?;

    Ok(())
}

async fn assert_overlap_point_reads(
    env: &PostgresTestEnv,
    network: Network,
    block: BlockId,
) -> Result<()> {
    let empty_segments = TempDir::new()?;
    let config = PostgresReaderConfig {
        blob_store: Arc::new(FsSegmentBlobStore::open(empty_segments.path())?),
        ..env.reader_config(network, false)
    };
    let (_, snapshot, _) = PostgresCanonicalReader::open(config).await?;
    let by_hash = snapshot
        .encoded_compact_block_by_hash(block.hash, CompactBlockSpliceSelection::FULL_BLOCK)
        .await?;
    let by_height = snapshot
        .encoded_compact_block_at(block.height, CompactBlockSpliceSelection::FULL_BLOCK)
        .await?;
    assert!(by_hash.is_some());
    assert_eq!(by_hash, by_height);
    let next = block.height.value() + 1;
    let request = EncodedCompactBlockRangeRequest {
        range: BlockHeightRange::inclusive(block.height, BlockHeight::new(next)),
        ..encoded_range_request(next, HeightOrder::Ascending)
    };
    let range = snapshot
        .encoded_compact_block_range_up_to(request, None)
        .await?
        .ok_or_else(|| eyre!("missing range crossing the seal"))?;
    assert_eq!(encoded_heights(range)?, vec![block.height.value(), next]);
    Ok(())
}

async fn advance_overlap_with_blocked_prune(
    env: &PostgresTestEnv,
    writer: &mut PostgresCanonicalWriter,
    activations: &NetworkUpgradeActivations,
    [blk7, blk8, blk9, blk10, blk11]: [CanonicalBuildBlock; 5],
) -> Result<()> {
    let (mut client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let lock = client.transaction().await?;
    lock.query_one(
        &format!(
            "SELECT height FROM {}.live_tail_block WHERE height = 3 FOR UPDATE",
            env.schema_name
        ),
        &[],
    )
    .await?;

    let mut settled = BlockId::new(BlockHeight::new(6), blk7.facts.block_header.parent_hash);
    for block in [blk7, blk8, blk9, blk10] {
        let header = &block.facts.block_header;
        let next = BlockId::new(header.height, header.block_hash);
        writer
            .commit_live_append(
                LiveAppendCommit {
                    block,
                    subtree_roots: Vec::new(),
                    settled_tip: settled,
                    created_at: UnixTimestampMillis::new(
                        1_700_000_004_000 + u64::from(next.height.value()),
                    ),
                },
                activations,
            )
            .await?;
        settled = next;
    }
    assert_eq!(writer.sealed_tip_height(), BlockHeight::new(8));
    let network = activations.network();
    assert_buffered_settled_state(env, network, 3, 6, 10).await?;
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.live_tail_block WHERE height < 6")
            .await?,
        1
    );
    lock.rollback().await?;
    driver.abort();

    writer
        .commit_live_append(
            LiveAppendCommit {
                block: blk11,
                subtree_roots: Vec::new(),
                settled_tip: settled,
                created_at: UnixTimestampMillis::new(1_700_000_005_000),
            },
            activations,
        )
        .await?;
    assert_overlap_pruned_and_falls_back(env, network).await
}

async fn build_buffered_sealing_baseline(
    env: &PostgresTestEnv,
    activations: &zinder_core::NetworkUpgradeActivations,
    initial: Vec<CanonicalBuildBlock>,
    tip3: BlockId,
    settled2: BlockId,
) -> Result<PostgresCanonicalWriter> {
    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        0,
        tip3,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(1)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("writer-buf", 3, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(initial, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(
            settled2,
            UnixTimestampMillis::new(1_700_000_000_000),
            activations,
        )
        .await?;
    Ok(writer)
}

async fn assert_buffered_settled_state(
    env: &PostgresTestEnv,
    network: Network,
    expected_segments: i64,
    expected_live_rows: i64,
    expected_tip: u32,
) -> Result<()> {
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.settled_segment_catalog")
            .await?,
        expected_segments
    );
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.live_tail_block")
            .await?,
        expected_live_rows
    );
    let (_, snap, _) = PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    for h in [2_u32, 3, 4, expected_tip] {
        assert!(
            snap.encoded_compact_block_at(
                BlockHeight::new(h),
                CompactBlockSpliceSelection::RANGE_WITH_TRANSPARENT,
            )
            .await?
            .is_some(),
            "missing block at height {h}"
        );
    }
    let full = snap
        .encoded_compact_block_range_up_to(
            EncodedCompactBlockRangeRequest {
                range: BlockHeightRange::inclusive(
                    BlockHeight::new(1),
                    BlockHeight::new(expected_tip),
                ),
                order: HeightOrder::Ascending,
                selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
                include_transparent: false,
                output: EncodedCompactBlockOutput::Blocks,
                max_bytes: usize::MAX,
                enforce_wire_fee_limit: false,
            },
            None,
        )
        .await?
        .ok_or_else(|| eyre!("missing range up to {expected_tip}"))?;
    assert_eq!(full.block_count, usize::try_from(expected_tip)?);
    let lossless = snap
        .compact_blocks_in_range(BlockHeightRange::inclusive(
            BlockHeight::new(1),
            BlockHeight::new(expected_tip),
        ))
        .await?;
    assert!(
        lossless
            .iter()
            .map(|block| block.height().value())
            .eq(1..=expected_tip)
    );
    let descending = snap
        .encoded_compact_block_range_up_to(
            encoded_range_request(expected_tip, HeightOrder::Descending),
            None,
        )
        .await?
        .ok_or_else(|| eyre!("missing descending range"))?;
    assert!(
        encoded_heights(descending)?
            .into_iter()
            .eq((1..=expected_tip).rev())
    );
    Ok(())
}

#[derive(Debug)]
struct SegmentRangeProbe {
    inner: Arc<dyn SegmentBlobStore>,
    keys: Vec<SegmentBlobKey>,
    calls: [AtomicUsize; 4],
    waiting: AtomicUsize,
    started: tokio::sync::Notify,
    gate: tokio::sync::Semaphore,
}

struct PendingRange<'a>(&'a AtomicUsize);

impl Drop for PendingRange<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl SegmentBlobStore for SegmentRangeProbe {
    async fn put(&self, key: SegmentBlobKey, content: Bytes) -> Result<(), SegmentBlobError> {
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
        if let Some(position) = self.keys.iter().position(|candidate| *candidate == key) {
            let previous = self.calls[position].fetch_add(1, Ordering::SeqCst);
            if (position == 0 && previous >= 2) || position == 1 {
                self.waiting.fetch_add(1, Ordering::SeqCst);
                let _pending = PendingRange(&self.waiting);
                self.started.notify_one();
                let _permit = self.gate.acquire().await;
            } else {
                self.started.notify_one();
            }
        }
        self.inner.read_range(key, expected_len, offset, len).await
    }

    async fn verify(&self, key: SegmentBlobKey, expected_len: u64) -> Result<(), SegmentBlobError> {
        self.inner.verify(key, expected_len).await
    }

    async fn usage(&self) -> Result<Option<SegmentBlobStoreUsage>, SegmentBlobError> {
        self.inner.usage().await
    }
}

async fn build_prefetch_baseline(env: &PostgresTestEnv) -> Result<(Network, Vec<SegmentBlobKey>)> {
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let mut blocks = build_synthetic_chain(network, 8, 21, false)?;
    for block in &mut blocks {
        let compact = &block.compact_block;
        let txid = make_tx_id(compact.height().value(), 21);
        block.compact_block = CompactBlockArtifact::new(
            BlockId::new(compact.height(), compact.block_hash()),
            compact.previous_block_hash(),
            compact.time(),
            vec![CompactTransaction {
                index: 0,
                transaction_id: txid,
                data: CompactTransactionData {
                    sapling_spends: vec![CompactSaplingSpend {
                        nullifier: [u8::try_from(compact.height().value())?; 32],
                    }],
                    ..CompactTransactionData::default()
                },
            }],
            compact.chain_metadata(),
        )?;
        let mut facts = CanonicalTransactionFactsBuilder::sample(txid, &[0]);
        facts.public_facts.counts.sapling_spend_count = 1;
        block.facts.transactions.push(facts);
        block.replay_envelope = encode_canonical_block_replay(
            &block.facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
    }
    let tip = BlockId::new(BlockHeight::new(8), blocks[7].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(1)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("prefetch", 2, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (_writer, _) = builder
        .finish_baseline(
            tip,
            UnixTimestampMillis::new(1_700_000_010_000),
            &activations,
        )
        .await?;
    let (client, conn) = tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(conn);
    let keys = client.query(&format!(
        "SELECT shielded_content_sha256 FROM {}.settled_segment_catalog ORDER BY start_height",
        env.schema_name,
    ), &[]).await?.iter().map(|row| {
        let digest: &[u8] = row.get(0);
        Ok(SegmentBlobKey::from_sha256(digest.try_into()?))
    }).collect::<Result<Vec<_>>>()?;
    driver.abort();
    assert_eq!(keys.len(), 4);
    Ok((network, keys))
}

fn encoded_range_request(end: u32, order: HeightOrder) -> EncodedCompactBlockRangeRequest {
    EncodedCompactBlockRangeRequest {
        range: BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(end)),
        order,
        selection: ShieldedProjectionSelection::DEFAULT_NULLIFIERS,
        include_transparent: false,
        output: EncodedCompactBlockOutput::Blocks,
        max_bytes: usize::MAX,
        enforce_wire_fee_limit: false,
    }
}

fn encoded_heights(range: EncodedCompactBlockRange) -> Result<Vec<u32>> {
    let EncodedCompactBlockPayload::Blocks(blocks) = range.payload else {
        return Err(eyre!("expected individual encoded blocks"));
    };
    blocks
        .into_iter()
        .map(|block| {
            Ok(decode_projected_block_nullifiers(&block.payload())?
                .height
                .value())
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn settled_prefetch_is_bounded_cancellable_ordered_and_cached() -> Result<()> {
    let env = PostgresTestEnv::setup("prefetch").await?;
    let (network, keys) = build_prefetch_baseline(&env).await?;
    let probe = Arc::new(SegmentRangeProbe {
        inner: Arc::clone(&env.blob_store),
        keys,
        calls: std::array::from_fn(|_| AtomicUsize::new(0)),
        waiting: AtomicUsize::new(0),
        started: tokio::sync::Notify::new(),
        gate: tokio::sync::Semaphore::new(0),
    });
    let config = PostgresReaderConfig {
        blob_store: Arc::clone(&probe) as Arc<dyn SegmentBlobStore>,
        ..env.reader_config(network, false)
    };
    let (_reader, snap, _) = PostgresCanonicalReader::open(config).await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while probe.calls[3].load(Ordering::SeqCst) < 2 {
            probe.started.notified().await;
        }
    })
    .await?;
    assert_eq!(probe.calls[0].load(Ordering::SeqCst), 0);
    let request = encoded_range_request(6, HeightOrder::Ascending);
    assert_prefetch_cancels(&snap, &probe, request).await?;
    probe.gate.close();

    for order in [HeightOrder::Ascending, HeightOrder::Descending] {
        let request = encoded_range_request(6, order);
        let full = snap
            .encoded_compact_block_range_up_to(request, None)
            .await?
            .ok_or_else(|| eyre!("missing settled range"))?;
        let expected = match order {
            HeightOrder::Ascending => vec![1, 2, 3, 4, 5, 6],
            HeightOrder::Descending => vec![6, 5, 4, 3, 2, 1],
        };
        assert_eq!(encoded_heights(full)?, expected);
        let calls = probe
            .calls
            .each_ref()
            .map(|count| count.load(Ordering::SeqCst));
        let cached = snap
            .encoded_compact_block_range_up_to(request, None)
            .await?
            .ok_or_else(|| eyre!("missing cached settled range"))?;
        assert_eq!(encoded_heights(cached)?, expected);
        for (index, call_count) in calls[..3].iter().enumerate() {
            assert_eq!(probe.calls[index].load(Ordering::SeqCst), *call_count);
        }
    }
    let limited = EncodedCompactBlockRangeRequest {
        max_bytes: 1,
        ..request
    };
    let first = snap
        .encoded_compact_block_range_up_to(limited, None)
        .await?
        .ok_or_else(|| eyre!("missing first settled block"))?;
    assert_eq!(encoded_heights(first)?, vec![1]);
    assert_historical_range_skips_catalog_query(&env, &snap, request).await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn reader_refresh_requires_readmission_after_store_rebuilds() -> Result<()> {
    let env = PostgresTestEnv::setup("rebuild_catalog").await?;
    let network = sample_regtest_upgrade_activations().network();
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let meta = format!("{}.store_metadata", env.schema_name);
    let _ = rebuild_catalog_fixture(&env, 8, 21, 2, CURSOR_AUTH_KEY).await?;
    let (mut reader, mut opening, _) =
        PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    assert_historical_range_hash(&opening, 21).await?;

    client
        .batch_execute(&format!("UPDATE {meta} SET ready = FALSE"))
        .await?;
    assert_snapshot_reads_invalidated(&opening).await;
    assert!(matches!(
        reader.refresh_snapshot().await,
        Err(PostgresStoreError::StoreNotReady { .. })
    ));
    client
        .batch_execute(&format!("UPDATE {meta} SET ready = TRUE"))
        .await?;

    for (tip, salt) in [(8, 21), (8, 22), (6, 23), (10, 24)] {
        let _ = rebuild_catalog_fixture(&env, tip, salt, 1, CURSOR_AUTH_KEY).await?;
        assert_snapshot_reads_invalidated(&opening).await;
        assert!(matches!(
            reader.refresh_snapshot().await,
            Err(PostgresStoreError::AdmissionRefused { .. })
        ));
        assert!(matches!(
            opening.block_headers_at(&[]).await,
            Err(PostgresStoreError::AdmissionRefused { .. })
        ));
        (reader, opening, _) =
            PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
        assert_historical_range_hash(&opening, salt).await?;
    }
    driver.abort();
    if let Ok(standby_url) = std::env::var("ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL") {
        replica_admission::verify_lagging_replica(&env, &standby_url).await?;
    }
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn incompatible_header_revokes_captured_snapshots() -> Result<()> {
    let env = PostgresTestEnv::setup("header_revoked").await?;
    let _writer = rebuild_catalog_fixture(&env, 4, 21, 2, CURSOR_AUTH_KEY).await?;
    let (reader, opening, _) =
        PostgresCanonicalReader::open(env.reader_config(Network::ZcashRegtest, false)).await?;
    assert_historical_range_hash(&opening, 21).await?;
    env.count_query(
        "WITH changed AS (UPDATE {schema}.store_metadata SET schema_version = 2, compat_floor = 2 RETURNING id)
         SELECT COUNT(*) FROM changed",
    ).await?;
    assert!(matches!(
        reader.refresh_snapshot().await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::StoreNewerThanBinary
        ))
    ));
    assert!(matches!(
        opening.block_headers_at(&[]).await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::StoreNewerThanBinary
        ))
    ));
    env.count_query(
        "WITH changed AS (UPDATE {schema}.store_metadata SET compat_floor = 1 RETURNING id)
         SELECT COUNT(*) FROM changed",
    )
    .await?;
    assert!(matches!(
        opening.validate_pin().await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::StoreNewerThanBinary
        ))
    ));
    assert!(matches!(
        reader.refresh_snapshot().await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::StoreNewerThanBinary
        ))
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn first_construction_publishes_the_writer_fence_and_header_together() -> Result<()> {
    let env = PostgresTestEnv::setup("initial_header").await?;
    let (mut client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let lock = client.transaction().await?;
    // Pause the reset after acquiring the lease but before writing store_metadata.
    lock.batch_execute(&format!(
        "LOCK TABLE {}.mempool_writer_state IN SHARE MODE",
        env.schema_name
    ))
    .await?;
    let pid = lock.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    let network = Network::ZcashRegtest;
    let writer = {
        let construction = rebuild_catalog_fixture(&env, 4, 21, 2, CURSOR_AUTH_KEY);
        tokio::pin!(construction);
        tokio::select! {
            _ = &mut construction => return Err(eyre!("construction did not wait for the table lock")),
            blocked = wait_for_blocked_statement(&lock, pid) => blocked?,
        }
        assert!(!probe_ready_store(&env.read_pool_config(), network).await?);
        assert_eq!(
            env.count_query("SELECT COUNT(*) FROM {schema}.canonical_writer_fence")
                .await?,
            0
        );
        lock.commit().await?;
        construction.await?
    };
    assert!(probe_ready_store(&env.read_pool_config(), network).await?);
    writer.release_lease().await?;
    driver.abort();
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn missing_header_cannot_reset_a_populated_store() -> Result<()> {
    let env = PostgresTestEnv::setup("missing_header").await?;
    let network = Network::ZcashRegtest;
    assert!(!probe_ready_store(&env.read_pool_config(), network).await?);
    let writer = rebuild_catalog_fixture(&env, 4, 21, 2, CURSOR_AUTH_KEY).await?;
    writer.release_lease().await?;
    assert_eq!(
        env.count_query(
            "WITH removed AS (DELETE FROM {schema}.store_metadata RETURNING id)
         SELECT COUNT(*) FROM removed",
        )
        .await?,
        1
    );
    let rebuild = rebuild_catalog_fixture(&env, 2, 22, 2, CURSOR_AUTH_KEY).await;
    assert!(matches!(
        rebuild
            .as_ref()
            .err()
            .and_then(|error| error.downcast_ref::<PostgresStoreError>()),
        Some(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::RebuildRequired
        ))
    ));
    assert!(matches!(
        probe_ready_store(&env.read_pool_config(), network).await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::RebuildRequired
        ))
    ));
    assert_eq!(
        env.count_query(
            "SELECT COUNT(*) FROM {schema}.canonical_writer_fence WHERE lease_term = 1"
        )
        .await?,
        1
    );
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.block_header")
            .await?,
        4
    );
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.store_metadata")
            .await?,
        0
    );
    env.count_query(
        "WITH removed AS (DELETE FROM {schema}.canonical_writer_fence RETURNING id)
         SELECT COUNT(*) FROM removed",
    )
    .await?;
    assert!(matches!(
        PostgresCanonicalReader::open(env.reader_config(network, false)).await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::RebuildRequired
        ))
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn refresh_admits_the_header_before_readiness_and_application_tables() -> Result<()> {
    let env = PostgresTestEnv::setup("refresh_header").await?;
    let _writer = rebuild_catalog_fixture(&env, 4, 21, 2, CURSOR_AUTH_KEY).await?;
    let (reader, opening, _) =
        PostgresCanonicalReader::open(env.reader_config(Network::ZcashRegtest, false)).await?;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let schema = &env.schema_name;
    client
        .batch_execute(&format!(
            "UPDATE {schema}.store_metadata SET migration_journal = ''::bytea, ready = FALSE"
        ))
        .await?;
    assert!(matches!(
        reader.refresh_snapshot().await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::MigrationInProgress
        ))
    ));
    assert!(matches!(
        opening.validate_pin().await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::MigrationInProgress
        ))
    ));
    client
        .batch_execute(&format!(
            "ALTER TABLE {schema}.settled_segment_catalog RENAME TO migrating_catalog"
        ))
        .await?;
    assert!(matches!(
        reader.refresh_snapshot().await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::MigrationInProgress
        ))
    ));
    client
        .batch_execute(&format!(
            "ALTER TABLE {schema}.migrating_catalog RENAME TO settled_segment_catalog;
         UPDATE {schema}.store_metadata SET migration_journal = NULL, ready = TRUE"
        ))
        .await?;
    let (resumed, _) = reader.refresh_snapshot().await?;
    assert_historical_range_hash(&resumed, 21).await?;
    drop(client);
    driver.await??;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn migration_refuses_schemas_containing_only_non_relational_objects() -> Result<()> {
    let env = PostgresTestEnv::empty("objects").await?;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let schema = &env.schema_name;
    for ddl in [
        format!(r#"CREATE COLLATION {schema}.custom FROM "C""#),
        format!(
            "CREATE OPERATOR {schema}.=== (FUNCTION=pg_catalog.int4eq, LEFTARG=integer, RIGHTARG=integer)"
        ),
        format!("CREATE OPERATOR FAMILY {schema}.custom USING btree"),
        format!("CREATE TEXT SEARCH CONFIGURATION {schema}.custom (COPY=pg_catalog.simple)"),
        format!("CREATE TEXT SEARCH DICTIONARY {schema}.custom (TEMPLATE=pg_catalog.simple)"),
        format!(
            "CREATE CONVERSION {schema}.custom FOR 'LATIN1' TO 'UTF8' FROM pg_catalog.iso8859_1_to_utf8"
        ),
        format!("CREATE TYPE {schema}.custom AS ENUM ('value')"),
        format!("CREATE FUNCTION {schema}.custom() RETURNS integer AS 'SELECT 1' LANGUAGE sql"),
    ] {
        client
            .batch_execute(&format!("CREATE SCHEMA {schema}"))
            .await?;
        client.batch_execute(&ddl).await?;
        assert!(
            matches!(
                probe_ready_store(&env.read_pool_config(), Network::ZcashRegtest).await,
                Err(PostgresStoreError::Header(
                    zinder_store::StoreAdmissionError::RebuildRequired
                ))
            ),
            "accepted {ddl}"
        );
        assert!(
            matches!(
                zinder_postgres::apply_migrations(env.write_pool_config(), Network::ZcashRegtest)
                    .await,
                Err(PostgresStoreError::Header(
                    zinder_store::StoreAdmissionError::RebuildRequired
                ))
            ),
            "migrated {ddl}"
        );
        assert_eq!(
            env.count_query(&format!(
                "SELECT COUNT(*) FROM pg_class WHERE relnamespace = '{schema}'::regnamespace"
            ))
            .await?,
            0
        );
        zinder_testkit::postgres::drop_test_schema(&client, schema).await?;
    }
    drop(client);
    driver.await??;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn permanent_connection_refusals_end_runtime_startup() -> Result<()> {
    check_runtime_database("login_refusal", async |env, db| {
        let login = db.login("zinder_reader").await?;
        let mut bad_password = login.clone();
        bad_password
            .set_password(Some("invalid-fixture-password"))
            .map_err(|()| eyre!("invalid test URL"))?;
        let mut absent_db = login.clone();
        absent_db.set_path(login.username());
        let disabled = db.login("zinder_reader").await?;
        db.admin
            .batch_execute(&format!("ALTER ROLE {} NOLOGIN", disabled.username()))
            .await?;
        db.admin
            .batch_execute(&format!(
                "REVOKE CONNECT ON DATABASE {} FROM PUBLIC",
                db.url.path().trim_start_matches('/')
            ))
            .await?;
        for (url, reason) in [
            (bad_password, "POSTGRES_AUTHENTICATION_FAILED"),
            (disabled, "POSTGRES_AUTHENTICATION_FAILED"),
            (absent_db, "POSTGRES_DATABASE_NOT_FOUND"),
            (login.clone(), "POSTGRES_CONNECT_DENIED"),
        ] {
            let pool = PostgresPoolConfig::new(url.as_str().to_owned().into(), &env.schema_name);
            let error = tokio::time::timeout(
                Duration::from_secs(5),
                zinder_postgres::wait_for_runtime_role(&pool, PostgresRuntimeRole::Reader),
            )
            .await?
            .err()
            .ok_or_else(|| eyre!("expected {reason}"))?;
            assert!(error.is_fatal_for_reader() && error.is_fatal_for_writer());
            assert!(matches!(
                error,
                PostgresStoreError::AdmissionRefused { reason: actual } if actual == reason
            ));
        }
        let mut offline = login;
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        offline.set_host(Some("127.0.0.1"))?;
        offline
            .set_port(Some(listener.local_addr()?.port()))
            .map_err(|()| eyre!("invalid test port"))?;
        drop(listener);
        let pool = PostgresPoolConfig::new(offline.as_str().to_owned().into(), &env.schema_name);
        let error = zinder_postgres::check_runtime_role(pool, PostgresRuntimeRole::Reader)
            .await
            .err()
            .ok_or_else(|| eyre!("expected connection failure"))?;
        assert!(!error.is_fatal_for_reader() && !error.is_fatal_for_writer());
        assert!(matches!(error, PostgresStoreError::Connect { .. }));
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn pre_header_metadata_is_refused_before_any_application_table_is_read() -> Result<()> {
    let env = PostgresTestEnv::empty("pre_header").await?;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    client
        .batch_execute(&format!(
            "CREATE SCHEMA {schema};
         CREATE TABLE {schema}.store_metadata (id SMALLINT PRIMARY KEY, schema_version INT4);
         INSERT INTO {schema}.store_metadata VALUES (1, 1)",
            schema = env.schema_name,
        ))
        .await?;
    drop(client);
    driver.await??;
    let network = Network::ZcashRegtest;
    assert!(matches!(
        probe_ready_store(&env.read_pool_config(), network).await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::RebuildRequired
        ))
    ));
    assert!(matches!(
        PostgresCanonicalReader::open(env.reader_config(network, false)).await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::RebuildRequired
        ))
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn compatible_newer_header_admits_until_a_journal_appears() -> Result<()> {
    let env = PostgresTestEnv::setup("journal").await?;
    let _writer = rebuild_catalog_fixture(&env, 4, 21, 2, CURSOR_AUTH_KEY).await?;
    let network = Network::ZcashRegtest;
    env.count_query(
        "WITH changed AS (UPDATE {schema}.store_metadata SET schema_version = 2 RETURNING id)
         SELECT COUNT(*) FROM changed",
    )
    .await?;
    assert!(probe_ready_store(&env.read_pool_config(), network).await?);
    PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    env.count_query(
        "WITH changed AS (UPDATE {schema}.store_metadata SET migration_journal = ''::bytea RETURNING id)
         SELECT COUNT(*) FROM changed",
    ).await?;
    assert!(matches!(
        probe_ready_store(&env.read_pool_config(), network).await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::MigrationInProgress
        ))
    ));
    assert!(matches!(
        PostgresCanonicalReader::open(env.reader_config(network, false)).await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::MigrationInProgress
        ))
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn incompatible_canonical_header_is_refused_without_acquiring_the_writer_lease() -> Result<()>
{
    let env = PostgresTestEnv::setup("schema_version").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let _writer = rebuild_catalog_fixture(&env, 4, 21, 2, CURSOR_AUTH_KEY).await?;
    assert_eq!(
        env.count_query(
            "WITH older AS (UPDATE {schema}.store_metadata SET schema_version = 2, compat_floor = 2 RETURNING id)
             SELECT COUNT(*) FROM older",
        )
        .await?,
        1,
    );
    assert!(matches!(
        PostgresCanonicalReader::open(env.reader_config(network, false)).await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::StoreNewerThanBinary
        ))
    ));
    assert!(matches!(
        PostgresCanonicalWriter::open_ready(
            env.writer_config("version-check", 2, Duration::from_secs(30)),
            network,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(1)?,
            &activations,
        )
        .await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::StoreNewerThanBinary
        ))
    ));
    assert_eq!(
        env.count_query(
            "SELECT COUNT(*) FROM {schema}.canonical_writer_fence
             WHERE owner_id = 'catalog-rebuild' AND lease_term = 1",
        )
        .await?,
        1,
    );
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn retained_mempool_reader_refuses_a_rebuilt_store_with_a_rotated_key() -> Result<()> {
    let env = PostgresTestEnv::setup("mempool_rebuild").await?;
    let config = env.reader_config(Network::ZcashRegtest, false);
    let writer = rebuild_catalog_fixture(&env, 4, 21, 2, CURSOR_AUTH_KEY).await?;
    let (reader, _, _) = PostgresCanonicalReader::open(config.clone()).await?;
    let retained = reader.mempool_reader();
    let rotate = [0x43; 32];
    let limit = NonZeroU32::MIN;
    publish_fixture_mempool(&writer).await?;
    assert_eq!(
        retained
            .snapshot_page(None, limit, 4096)
            .await?
            .entries
            .len(),
        1
    );
    assert_eq!(
        env.count_query(
            "WITH updated AS (UPDATE {schema}.store_metadata SET ready = FALSE RETURNING id)
             SELECT COUNT(*) FROM updated",
        )
        .await?,
        1,
    );
    assert!(matches!(
        retained.snapshot_page(None, limit, 4096).await,
        Err(PostgresStoreError::MempoolUnavailable)
    ));
    drop(writer);

    let rebuilt = rebuild_catalog_fixture(&env, 4, 21, 2, rotate).await?;
    let (fresh, _, _) = PostgresCanonicalReader::open(config).await?;
    let current = fresh.mempool_reader();
    let txid = verify_mempool_publication_gap(&env, &rebuilt, &current).await?;
    assert_eq!(
        current
            .snapshot_page(None, limit, 4096)
            .await?
            .entries
            .len(),
        1
    );
    assert!(matches!(
        retained.snapshot_page(None, limit, 4096).await,
        Err(PostgresStoreError::MempoolUnavailable)
    ));
    assert!(matches!(
        retained.events_after(None, limit).await,
        Err(PostgresStoreError::MempoolUnavailable)
    ));
    assert!(matches!(
        retained
            .transaction_lookup(zinder_core::TransactionId::from_bytes([1; 32]))
            .await,
        Err(PostgresStoreError::MempoolUnavailable)
    ));
    assert!(retained.live_heartbeat_age().await?.is_none());
    assert!(matches!(
        reader.refresh_snapshot().await,
        Err(PostgresStoreError::AdmissionRefused { .. })
    ));
    assert!(matches!(
        retained.transaction_lookup(txid).await,
        Err(PostgresStoreError::AdmissionRefused { .. })
    ));

    env.cleanup().await
}

async fn verify_mempool_publication_gap(
    env: &PostgresTestEnv,
    rebuilt: &PostgresCanonicalWriter,
    current: &zinder_postgres::PostgresMempoolReader,
) -> Result<zinder_core::TransactionId> {
    let txid = make_mempool_entry(1, 100, rebuilt.visible_epoch())?.transaction_id();
    assert!(matches!(
        current.snapshot_page(None, NonZeroU32::MIN, 4096).await,
        Err(PostgresStoreError::MempoolUnavailable)
    ));
    assert_eq!(
        env.count_query(
            "WITH aged AS (UPDATE {schema}.store_metadata
             SET visible_tip_published_at = '2000-01-01 00:00:00+00' RETURNING id)
             SELECT COUNT(*) FROM aged",
        )
        .await?,
        1,
    );
    let mut new_writer = rebuilt.open_mempool_writer().await?;
    assert!(current.live_heartbeat_age().await?.is_some());
    let lookup = current.transaction_lookup(txid);
    tokio::pin!(lookup);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut lookup)
            .await
            .is_err()
    );
    assert!(matches!(
        current.events_after(None, NonZeroU32::MIN).await,
        Err(PostgresStoreError::MempoolTipCertificationPending)
    ));
    new_writer
        .replace_snapshot(
            &[make_mempool_entry(1, 100, rebuilt.visible_epoch())?],
            &[],
            UnixTimestampMillis::now(),
            rebuilt.event_fence().visible_tip(),
        )
        .await?;
    assert!(matches!(
        lookup.await?,
        PostgresMempoolTransactionLookup::Pending(_)
    ));
    Ok(txid)
}

async fn publish_fixture_mempool(writer: &PostgresCanonicalWriter) -> Result<()> {
    let mut mempool = writer.open_mempool_writer().await?;
    let entry = make_mempool_entry(1, 100, writer.visible_epoch())?;
    mempool
        .replace_snapshot(
            &[entry],
            &[],
            UnixTimestampMillis::now(),
            writer.event_fence().visible_tip(),
        )
        .await?;
    Ok(())
}

async fn rebuild_catalog_fixture(
    env: &PostgresTestEnv,
    tip: u32,
    salt: u8,
    segment_blocks: u32,
    cursor_auth_key: [u8; 32],
) -> Result<PostgresCanonicalWriter> {
    if env.count_query(
        "SELECT COUNT(*) FROM pg_catalog.pg_class WHERE oid = to_regclass('{schema}.store_metadata')",
    ).await? != 0 {
        env.count_query(
            "WITH demoted AS (UPDATE {schema}.store_metadata SET ready = FALSE RETURNING id)
             SELECT COUNT(*) FROM demoted",
        ).await?;
    }
    let activations = sample_regtest_upgrade_activations();
    let blocks = build_synthetic_chain(activations.network(), tip, salt, false)?;
    let last = blocks.last().ok_or_else(|| eyre!("missing fixture tip"))?;
    let tip = BlockId::new(
        last.facts.block_header.height,
        last.facts.block_header.block_hash,
    );
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(1)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("catalog-rebuild", segment_blocks, Duration::from_secs(30)),
        plan,
        cursor_auth_key,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(
            tip,
            UnixTimestampMillis::new(1_700_000_010_000),
            &activations,
        )
        .await?;
    Ok(writer)
}

async fn assert_historical_range_hash(
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
    salt: u8,
) -> Result<()> {
    let request = encoded_range_request(1, HeightOrder::Ascending);
    let decoded = snapshot.compact_blocks_in_range(request.range).await?;
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].block_hash(), synthetic_hash(1, salt));
    let encoded = snapshot
        .encoded_compact_block_range_up_to(request, None)
        .await?
        .ok_or_else(|| eyre!("missing historical range"))?;
    assert_eq!(encoded.first_link.block_hash, synthetic_hash(1, salt));
    Ok(())
}

async fn assert_historical_ranges_invalidated(
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
) {
    let request = encoded_range_request(1, HeightOrder::Ascending);
    assert!(matches!(
        snapshot.compact_blocks_in_range(request.range).await,
        Err(PostgresStoreError::SnapshotInvalidated { .. })
    ));
    assert!(matches!(
        snapshot
            .encoded_compact_block_range_up_to(request, None)
            .await,
        Err(PostgresStoreError::SnapshotInvalidated { .. })
    ));
}

async fn assert_snapshot_reads_invalidated(snapshot: &zinder_postgres::PostgresCanonicalSnapshot) {
    assert_historical_ranges_invalidated(snapshot).await;
    let tip = snapshot.chain_epoch().visible_tip_height;
    let boundary = encoded_range_request(tip.value(), HeightOrder::Ascending);
    assert!(matches!(
        snapshot
            .encoded_compact_block_at(tip, CompactBlockSpliceSelection::RANGE_WITH_TRANSPARENT)
            .await,
        Err(PostgresStoreError::SnapshotInvalidated { .. })
    ));
    assert!(matches!(
        snapshot
            .encoded_compact_block_range_up_to(boundary, None)
            .await,
        Err(PostgresStoreError::SnapshotInvalidated { .. })
    ));
    assert!(matches!(
        snapshot.compact_blocks_in_range(boundary.range).await,
        Err(PostgresStoreError::SnapshotInvalidated { .. })
    ));
    assert!(matches!(
        snapshot.validate_pin().await,
        Err(PostgresStoreError::SnapshotInvalidated {
            reason: zinder_postgres::PostgresSnapshotInvalidation::StoreGenerationChanged,
            ..
        })
    ));
    assert!(matches!(
        snapshot.stored_tree_state_at(tip).await,
        Err(PostgresStoreError::SnapshotInvalidated { .. })
    ));
    assert!(matches!(
        snapshot.prepare_tree_state(tip, None).await,
        Err(PostgresStoreError::SnapshotInvalidated { .. })
    ));
    assert!(matches!(
        snapshot.displaced_block_count().await,
        Err(PostgresStoreError::SnapshotInvalidated { .. })
    ));
}

async fn assert_historical_range_skips_catalog_query(
    env: &PostgresTestEnv,
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
    request: EncodedCompactBlockRangeRequest,
) -> Result<()> {
    let (client, conn) = tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(conn);
    client
        .batch_execute(&format!(
            "ALTER TABLE {}.settled_segment_catalog RENAME TO unavailable_catalog",
            env.schema_name,
        ))
        .await?;
    let history = snapshot
        .encoded_compact_block_range_up_to(request, None)
        .await?;
    assert_eq!(
        encoded_heights(history.ok_or_else(|| eyre!("missing historical range"))?)?,
        vec![1, 2, 3, 4, 5, 6]
    );
    assert!(matches!(
        snapshot.encoded_compact_block_range_up_to(encoded_range_request(7, HeightOrder::Ascending), None).await,
        Err(PostgresStoreError::Sql { code: Some(code), .. }) if code == "42P01"
    ));
    driver.abort();
    Ok(())
}

async fn assert_prefetch_cancels(
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
    probe: &SegmentRangeProbe,
    request: EncodedCompactBlockRangeRequest,
) -> Result<()> {
    let cancel = AtomicBool::new(false);
    let mut read = Box::pin(snapshot.encoded_compact_block_range_up_to(request, Some(&cancel)));
    tokio::select! {
        observed = &mut read => return Err(eyre!("read ended before prefetch overlap: {observed:?}")),
        overlap = tokio::time::timeout(Duration::from_secs(5), async {
            while probe.waiting.load(Ordering::SeqCst) < 2 {
                probe.started.notified().await;
            }
        }) => overlap?,
    }
    assert_eq!(probe.calls[0].load(Ordering::SeqCst), 3);
    assert_eq!(probe.calls[1].load(Ordering::SeqCst), 1);
    assert_eq!(probe.calls[2].load(Ordering::SeqCst), 0);
    cancel.store(true, Ordering::SeqCst);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), read).await?,
        Err(PostgresStoreError::Cancelled)
    ));
    assert_eq!(probe.waiting.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn migration_rejects_the_wrong_network_inside_the_apply_transaction() -> Result<()> {
    let env = PostgresTestEnv::setup("wrong_network").await?;
    let writer = build_fee_test_writer(&env).await?;
    assert!(matches!(
        zinder_postgres::apply_migrations(env.write_pool_config(), Network::ZcashMainnet).await,
        Err(PostgresStoreError::AdmissionRefused { reason }) if reason.contains("stored network")
    ));
    assert_eq!(
        zinder_postgres::migration_status(env.read_pool_config(), writer.network()).await?,
        Some(zinder_postgres::CANONICAL_SCHEMA_FORMAT_VERSION)
    );
    drop(writer);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn migration_reapply_serializes_with_first_header_publication() -> Result<()> {
    check_runtime_database("migration_race", async |env, db| {
        let proxy = fee_commit_proxy::CommitProxy::start(&db.url).await?;
        let mut pool = PostgresPoolConfig::new(proxy.writer_url(db.url.clone())?, &env.schema_name);
        pool.ssl_mode = PostgresSslMode::Disable;
        let (header_read, resume) = proxy.pause_empty_select();
        let apply = zinder_postgres::apply_migrations(pool, Network::ZcashRegtest);
        tokio::pin!(apply);
        tokio::select! {
            result = &mut apply => return Err(eyre!("migration ended before reading the header: {result:?}")),
            seen = header_read => seen?,
        }

        // The first empty result is the absent header. Start a writer before
        // the migration can check whether the application tables contain rows.
        let mut config = env.writer_config("race", 2, Duration::from_secs(60));
        config.pool.database_url = db.login("zinder_writer").await?.to_string().into();
        let lock = db.admin.transaction().await?;
        let pid = lock.query_one(
            "SELECT pid FROM pg_locks WHERE relation = to_regclass($1)
             AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
             AND mode = 'AccessShareLock' AND granted",
            &[&format!("{}.store_metadata", env.schema_name)],
        ).await?.get(0);
        let mut writer = Box::pin(build_fee_test_writer_with_config(config));
        tokio::select! {
            result = &mut writer => {
                let _writer = result?;
                let _ = resume.send(());
                apply.await?;
                return Err(eyre!("writer published during migration admission"));
            }
            blocked = wait_for_blocked_statement(&lock, pid) => blocked?,
        }
        let _ = resume.send(());
        apply.await?;
        let _writer = writer.await?;
        let direct = PostgresPoolConfig::new(db.url.as_str().to_owned().into(), &env.schema_name);
        zinder_postgres::apply_migrations(direct, Network::ZcashRegtest).await?;
        Ok(())
    }).await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn migration_deadline_bounds_body_and_unknown_commit_and_allows_reapply() -> Result<()> {
    use zinder_postgres::{apply_migrations, migration_status};

    zinder_testkit::postgres::with_runtime_database(async |db| {
        let direct = PostgresPoolConfig::new(db.url.as_str().to_owned().into(), "canonical");
        let proxy = fee_commit_proxy::CommitProxy::start(&db.url).await?;
        let mut pool = direct.clone();
        pool.database_url = proxy.writer_url(db.url.clone())?;
        pool.ssl_mode = PostgresSslMode::Disable;
        pool.statement_timeout = Duration::from_secs(1);

        let mut commit = proxy.withhold_next_commit_response();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            apply_migrations(pool.clone(), Network::ZcashRegtest),
        )
        .await?;
        assert!(commit.try_recv().is_ok(), "the server must have committed");
        assert!(
            matches!(result, Err(PostgresStoreError::WriteDeadlineElapsed { .. })),
            "{result:?}"
        );
        assert_eq!(
            migration_status(direct.clone(), Network::ZcashRegtest).await?,
            Some(1)
        );

        let (mut header, _resume) = proxy.pause_empty_select();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            apply_migrations(pool, Network::ZcashRegtest),
        )
        .await?;
        assert!(
            header.try_recv().is_ok(),
            "the header response must be held"
        );
        assert!(
            matches!(result, Err(PostgresStoreError::WriteDeadlineElapsed { .. })),
            "{result:?}"
        );
        // The stalled transaction held the migration lock. A new apply must be able to acquire it.
        apply_migrations(direct, Network::ZcashRegtest).await?;
        let ledger = db
            .admin
            .query_one("SELECT COUNT(*) FROM canonical.schema_migrations", &[])
            .await?;
        assert_eq!(ledger.get::<_, i64>(0), 1);
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn migration_checks_the_ledger_even_with_a_current_header() -> Result<()> {
    use zinder_postgres::{apply_migrations, migration_status};
    let env = PostgresTestEnv::empty("ledger").await?;
    assert_eq!(
        migration_status(env.write_pool_config(), Network::ZcashRegtest).await?,
        None
    );
    apply_migrations(env.write_pool_config(), Network::ZcashRegtest).await?;
    let writer = build_fee_test_writer(&env).await?;
    apply_migrations(env.write_pool_config(), Network::ZcashRegtest).await?;
    assert_eq!(
        migration_status(env.write_pool_config(), Network::ZcashRegtest).await?,
        Some(1)
    );
    assert_eq!(
        env.count_query(&format!(
            "SELECT COUNT(instance_id) FROM {}.canonical_writer_fence",
            env.schema_name
        ))
        .await?,
        1
    );
    assert_eq!(
        env.count_query(&format!(
            "SELECT COUNT(*) FROM {}.schema_migrations",
            env.schema_name
        ))
        .await?,
        1
    );
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let schema = &env.schema_name;
    client
        .batch_execute(&format!(
            "UPDATE {schema}.schema_migrations SET checksum = repeat('x', 32)::bytea"
        ))
        .await?;
    assert!(
        matches!(apply_migrations(env.write_pool_config(), Network::ZcashRegtest).await, Err(PostgresStoreError::AdmissionRefused { reason }) if reason.contains("checksum"))
    );
    client
        .batch_execute(&format!("DROP TABLE {schema}.schema_migrations"))
        .await?;
    assert!(matches!(
        apply_migrations(env.write_pool_config(), Network::ZcashRegtest).await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::RebuildRequired
        ))
    ));
    assert!(matches!(
        probe_ready_store(&env.read_pool_config(), Network::ZcashRegtest).await,
        Err(PostgresStoreError::Header(
            zinder_store::StoreAdmissionError::RebuildRequired
        ))
    ));
    drop(writer);
    driver.abort();
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn migration_separates_runtime_roles_and_refuses_create_grants() -> Result<()> {
    check_runtime_database("privileges", check_runtime_grants).await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn migration_overrides_permissive_owner_defaults() -> Result<()> {
    // Install the cluster groups before assigning them defaults in an isolated database.
    let env = PostgresTestEnv::setup("defaults").await?;
    let outcome = zinder_testkit::postgres::with_runtime_database(async |db| {
        db.admin
            .batch_execute(
                "ALTER DEFAULT PRIVILEGES GRANT ALL ON SCHEMAS TO PUBLIC, zinder_reader, zinder_writer;
                 ALTER DEFAULT PRIVILEGES GRANT ALL ON TABLES TO PUBLIC, zinder_reader, zinder_writer;
                 ALTER DEFAULT PRIVILEGES GRANT ALL ON SEQUENCES TO PUBLIC, zinder_reader, zinder_writer;",
            )
            .await?;
        let pool = PostgresPoolConfig::new(db.url.as_str().to_owned().into(), &env.schema_name);
        zinder_postgres::apply_migrations(pool, Network::ZcashRegtest).await?;
        let grants = db.admin
            .query_one(
                "SELECT has_schema_privilege('zinder_reader', $1::text, 'CREATE') AS reader_create,
                        has_table_privilege('zinder_reader', $1 || '.block_header',
                                            'INSERT,UPDATE,DELETE') AS reader_write,
                        has_table_privilege('zinder_writer', $1 || '.schema_migrations',
                                            'INSERT,UPDATE,DELETE,TRUNCATE') AS ledger_write,
                        has_column_privilege('zinder_writer', $1 || '.store_metadata',
                                             'schema_version', 'UPDATE') AS version_write",
                &[&env.schema_name],
            )
            .await?;
        for grant in ["reader_create", "reader_write", "ledger_write", "version_write"] {
            assert!(!grants.get::<_, bool>(grant), "default privilege {grant} survived migration");
        }
        check_runtime_grants(&env, db).await
    })
    .await;
    env.cleanup().await?;
    outcome
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn runtime_refuses_excess_table_and_column_grants() -> Result<()> {
    use PostgresRuntimeRole::{Reader, Writer};

    check_runtime_database("runtime_grants", async |env, db| {
        let schema = &env.schema_name;
        let reader = db.login("zinder_reader").await?;
        let writer = db.login("zinder_writer").await?;
        let writer_pool = PostgresPoolConfig::new(writer.as_str().to_owned().into(), schema);
        zinder_postgres::check_runtime_role(writer_pool.clone(), Writer).await?;
        assert!(matches!(
            zinder_postgres::check_runtime_role(writer_pool, Reader).await,
            Err(PostgresStoreError::AdmissionRefused { .. })
        ));
        db.admin
            .batch_execute(&format!("CREATE SEQUENCE {schema}.extra"))
            .await?;
        for (role, grantee, grant) in [
            (Reader, "PUBLIC", format!("DELETE ON {schema}.chain_epoch")),
            (
                Reader,
                "zinder_reader",
                format!("UPDATE (ready) ON {schema}.store_metadata"),
            ),
            (
                Writer,
                "zinder_writer",
                format!("UPDATE (schema_version) ON {schema}.store_metadata"),
            ),
            (
                Writer,
                writer.username(),
                format!("DELETE ON {schema}.schema_migrations"),
            ),
            (
                Writer,
                writer.username(),
                format!("TRUNCATE ON {schema}.canonical_writer_fence"),
            ),
            (
                Writer,
                writer.username(),
                format!("TRIGGER ON {schema}.chain_epoch"),
            ),
            (
                Reader,
                "PUBLIC",
                format!("USAGE ON SEQUENCE {schema}.extra"),
            ),
        ] {
            let login = match role {
                Reader => &reader,
                Writer => &writer,
            };
            let pool = PostgresPoolConfig::new(login.as_str().to_owned().into(), schema);
            db.admin
                .batch_execute(&format!("GRANT {grant} TO {grantee}"))
                .await?;
            let result = zinder_postgres::check_runtime_role(pool.clone(), role).await;
            assert!(
                matches!(result, Err(PostgresStoreError::AdmissionRefused { reason })
                if reason.contains("data grants")),
                "accepted {grant} for {role:?}"
            );
            db.admin
                .batch_execute(&format!("REVOKE {grant} FROM {grantee}"))
                .await?;
            zinder_postgres::check_runtime_role(pool, role).await?;
        }
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn runtime_refuses_a_database_owner_after_revoking_create_and_temp() -> Result<()> {
    check_runtime_database("database_owner", async |env, db| {
        let login = db.login("zinder_reader").await?;
        let owner = login.username();
        let database = db.url.path().trim_start_matches('/');
        db.admin
            .batch_execute(&format!(
                "ALTER SCHEMA public OWNER TO CURRENT_USER;
             ALTER DATABASE {database} OWNER TO {owner};
             REVOKE CREATE, TEMP ON DATABASE {database} FROM {owner}"
            ))
            .await?;
        let row = db
            .admin
            .query_one(
                "SELECT has_database_privilege($1::name, current_database(), 'CREATE,TEMP')",
                &[&owner],
            )
            .await?;
        assert!(!row.get::<_, bool>(0));
        runtime_refuses_login(&login, &env.schema_name).await
    })
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn runtime_refuses_another_schema_owner_after_revoking_create() -> Result<()> {
    check_runtime_database("other_owner", async |env, db| {
        let login = db.login("zinder_reader").await?;
        let owner = login.username();
        db.admin
            .batch_execute(&format!(
                "CREATE SCHEMA other AUTHORIZATION {owner};
             REVOKE CREATE ON SCHEMA other FROM {owner}"
            ))
            .await?;
        let row = db
            .admin
            .query_one(
                "SELECT has_schema_privilege($1::name, 'other', 'CREATE')",
                &[&owner],
            )
            .await?;
        assert!(!row.get::<_, bool>(0));
        runtime_refuses_login(&login, &env.schema_name).await?;
        let member = db.login("zinder_writer").await?;
        db.admin
            .batch_execute(&format!(
                "GRANT {owner} TO {} WITH INHERIT FALSE, SET FALSE",
                member.username()
            ))
            .await?;
        runtime_refuses_login(&member, &env.schema_name).await
    })
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn runtime_role_admission_uses_the_catalog_despite_the_login_search_path() -> Result<()> {
    check_runtime_database("catalog_path", async |env, db| {
        db.admin
            .batch_execute(
                "CREATE SCHEMA reporting;
                 CREATE VIEW reporting.pg_roles AS SELECT * FROM pg_catalog.pg_roles WHERE false;
                 CREATE VIEW reporting.pg_auth_members AS SELECT * FROM pg_catalog.pg_auth_members WHERE false;
                 CREATE VIEW reporting.pg_class AS SELECT * FROM pg_catalog.pg_class WHERE false;
                 CREATE VIEW reporting.pg_depend AS SELECT * FROM pg_catalog.pg_depend WHERE false;
                 GRANT USAGE ON SCHEMA reporting TO zinder_reader;
                 GRANT SELECT ON ALL TABLES IN SCHEMA reporting TO zinder_reader",
            )
            .await?;
        let mut reader = db.login("zinder_reader").await?;
        let mut owner = db.url.clone();
        for login in [&mut reader, &mut owner] {
            login
                .query_pairs_mut()
                .append_pair("options", "-csearch_path=reporting,pg_catalog");
        }
        let schema = &env.schema_name;
        let pool = PostgresPoolConfig::new(reader.to_string().into(), schema);
        zinder_postgres::check_runtime_role(pool.clone(), PostgresRuntimeRole::Reader).await?;
        runtime_refuses_login(&owner, schema).await?;
        assert_eq!(
            zinder_postgres::migration_status(pool.clone(), Network::ZcashRegtest).await?,
            Some(1)
        );

        let member = reader.username();
        let intermediary = db.fresh_role_name();
        db.admin
            .batch_execute(&format!(
                "CREATE ROLE {intermediary} NOLOGIN;
                 GRANT pg_monitor TO {intermediary};
                 GRANT {intermediary} TO {member} WITH INHERIT FALSE, SET FALSE"
            ))
            .await?;
        assert_privileged_role_refused(&pool, PostgresRuntimeRole::Reader, "pg_monitor").await?;
        db.admin
            .batch_execute(&format!("REVOKE pg_monitor FROM {intermediary}"))
            .await?;
        zinder_postgres::check_runtime_role(pool, PostgresRuntimeRole::Reader).await?;

        let creator = db.login("zinder_reader").await?;
        let role = creator.username();
        db.admin
            .batch_execute(&format!(
                "GRANT {role} TO {member} WITH INHERIT TRUE, SET FALSE;
                 GRANT CREATE ON SCHEMA {schema} TO {role}"
            ))
            .await?;
        runtime_refuses_login(&reader, schema).await
    })
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn runtime_role_admission_bounds_a_stalled_response() -> Result<()> {
    check_runtime_database("stalled_role", async |env, db| {
        let mut login = db.login("zinder_reader").await?;
        login
            .query_pairs_mut()
            .append_pair("options", "-cstatement_timeout=0");
        let proxy = fee_commit_proxy::CommitProxy::start(&login).await?;
        let mut pool = PostgresPoolConfig::new(proxy.writer_url(login)?, &env.schema_name);
        pool.ssl_mode = PostgresSslMode::Disable;
        pool.statement_timeout = Duration::from_secs(1);
        let mut withheld = proxy.withhold_next_commit_response();
        let error = tokio::time::timeout(
            pool.statement_timeout * 3,
            zinder_postgres::check_runtime_role(pool.clone(), PostgresRuntimeRole::Reader),
        )
        .await?
        .err()
        .ok_or_else(|| eyre!("admitted without a complete role check"))?;
        assert!(withheld.try_recv().is_ok());
        assert!(matches!(
            error,
            PostgresStoreError::ReadDeadlineElapsed { .. }
        ));
        assert!(!error.is_fatal_for_reader());
        assert!(!error.is_fatal_for_writer());

        let mut stalled_attempt = proxy.withhold_next_commit_response();
        tokio::time::timeout(
            Duration::from_secs(5),
            zinder_postgres::wait_for_runtime_role(&pool, PostgresRuntimeRole::Reader),
        )
        .await??;
        assert!(stalled_attempt.try_recv().is_ok());
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn runtime_refuses_a_schema_owner_after_revoking_create() -> Result<()> {
    check_runtime_database("owner", async |env, db| {
        let schema = &env.schema_name;
        let login = db.login("zinder_writer").await?;
        let owner = login.username();
        db.admin
            .batch_execute(&format!(
                "ALTER SCHEMA {schema} OWNER TO {owner};
             REVOKE CREATE ON SCHEMA {schema} FROM {owner}"
            ))
            .await?;
        runtime_refuses_login(&login, schema).await
    })
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn runtime_refuses_membership_in_a_relation_owner_without_inheritance() -> Result<()> {
    check_runtime_database("member", async |env, db| {
        let schema = &env.schema_name;
        let owner_login = db.login("zinder_writer").await?;
        let owner = owner_login.username();
        let login = db.login("zinder_reader").await?;
        let member = login.username();
        db.admin.batch_execute(&format!(
            "GRANT {owner} TO {member} WITH INHERIT FALSE, SET TRUE;
             ALTER TABLE {schema}.block_header OWNER TO {owner}"
        )).await?;
        let membership = db.admin.query_one(
            "SELECT pg_has_role($1::name, $2::name, 'MEMBER'), pg_has_role($1::name, $2::name, 'USAGE')",
            &[&member, &owner],
        ).await?;
        assert!(membership.get::<_, bool>(0));
        assert!(!membership.get::<_, bool>(1));
        runtime_refuses_login(&login, schema).await
    }).await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn runtime_refuses_an_admin_session_even_with_a_reader_startup_role() -> Result<()> {
    check_runtime_database("reset_role", async |env, db| {
        let mut url = db.url.clone();
        url.query_pairs_mut()
            .append_pair("options", "-crole=zinder_reader");
        let (client, connection) = tokio_postgres::connect(url.as_str(), NoTls).await?;
        let driver = tokio::spawn(connection);
        let row = client
            .query_one("SELECT current_user, session_user <> current_user", &[])
            .await?;
        assert_eq!(row.get::<_, &str>(0), "zinder_reader");
        assert!(row.get::<_, bool>(1));
        driver.abort();
        runtime_refuses_login(&url, &env.schema_name).await
    })
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn runtime_refuses_create_reachable_only_through_set_role() -> Result<()> {
    check_runtime_database("switch_role", async |env, db| {
        let schema = &env.schema_name;
        let login = db.login("zinder_reader").await?;
        let creator = db.login("zinder_reader").await?;
        let role = creator.username();
        let member = login.username();
        db.admin.batch_execute(&format!(
            "GRANT {role} TO {member} WITH INHERIT FALSE, SET TRUE;
             GRANT CREATE ON SCHEMA {schema} TO {role}"
        )).await?;
        let row = db.admin.query_one(
            "SELECT has_schema_privilege($1::name, $2::text, 'CREATE'), pg_has_role($1::name, $3::name, 'SET')",
            &[&member, &schema, &role],
        ).await?;
        assert!(!row.get::<_, bool>(0));
        assert!(row.get::<_, bool>(1));
        runtime_refuses_login(&login, schema).await
    }).await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn runtime_refuses_privileged_roles_for_readers_and_writers() -> Result<()> {
    check_runtime_database("server_access", async |env, db| {
        for (group, role, membership) in [
            (
                "zinder_reader",
                PostgresRuntimeRole::Reader,
                "INHERIT TRUE, SET FALSE",
            ),
            (
                "zinder_writer",
                PostgresRuntimeRole::Writer,
                "INHERIT FALSE, SET TRUE",
            ),
        ] {
            let login = db.login(group).await?;
            let pool = PostgresPoolConfig::new(login.as_str().to_owned().into(), &env.schema_name);
            let name = login.username();
            for elevated in [
                "pg_signal_backend",
                "pg_monitor",
                "pg_read_all_stats",
                "pg_read_server_files",
                "pg_write_server_files",
                "pg_execute_server_program",
            ] {
                db.admin
                    .batch_execute(&format!("GRANT {elevated} TO {name} WITH {membership}"))
                    .await?;
                assert_privileged_role_refused(&pool, role, elevated).await?;
                db.admin
                    .batch_execute(&format!("REVOKE {elevated} FROM {name}"))
                    .await?;
                zinder_postgres::check_runtime_role(pool.clone(), role).await?;
            }

            let intermediary = db.fresh_role_name();
            let indirect = db.fresh_role_name();
            db.admin
                .batch_execute(&format!(
                    "CREATE ROLE {intermediary} NOLOGIN;
                     CREATE ROLE {indirect} NOLOGIN;
                     GRANT {indirect} TO {intermediary};
                     GRANT {intermediary} TO {name} WITH {membership}"
                ))
                .await?;
            for principal in [name, indirect.as_str()] {
                for attribute in ["REPLICATION", "BYPASSRLS"] {
                    db.admin
                        .batch_execute(&format!("ALTER ROLE {principal} {attribute}"))
                        .await?;
                    assert_privileged_role_refused(&pool, role, attribute).await?;
                    db.admin
                        .batch_execute(&format!("ALTER ROLE {principal} NO{attribute}"))
                        .await?;
                    zinder_postgres::check_runtime_role(pool.clone(), role).await?;
                }
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn runtime_refuses_admin_membership_without_inherit_or_set() -> Result<()> {
    check_runtime_database("admin_member", async |env, db| {
        let login = db.login("zinder_reader").await?;
        let creator = db.login("zinder_reader").await?;
        let role = creator.username();
        let member = login.username();
        let schema = &env.schema_name;
        db.admin
            .batch_execute(&format!(
                "GRANT {role} TO {member} WITH ADMIN TRUE, INHERIT FALSE, SET FALSE;
             GRANT CREATE ON SCHEMA {schema} TO {role}"
            ))
            .await?;
        let row = db
            .admin
            .query_one(
                "SELECT has_schema_privilege($1::name, $2::text, 'CREATE'),
                    pg_has_role($1::name, $3::name, 'SET')",
                &[&member, &schema, &role],
            )
            .await?;
        assert!(!row.get::<_, bool>(0));
        assert!(!row.get::<_, bool>(1));
        runtime_refuses_login(&login, schema).await
    })
    .await
}

async fn assert_privileged_role_refused(
    pool: &PostgresPoolConfig,
    role: PostgresRuntimeRole,
    elevated: &str,
) -> Result<()> {
    let error = zinder_postgres::check_runtime_role(pool.clone(), role)
        .await
        .err()
        .ok_or_else(|| eyre!("admitted {elevated} for {role:?}"))?;
    assert!(error.is_fatal_for_reader() && error.is_fatal_for_writer());
    let expected = if elevated.starts_with("pg_") {
        "predefined PostgreSQL role"
    } else {
        elevated
    };
    assert!(
        matches!(error, PostgresStoreError::AdmissionRefused { reason }
        if reason.contains(expected))
    );
    Ok(())
}

async fn runtime_refuses_login(url: &url::Url, schema: &str) -> Result<()> {
    let pool = PostgresPoolConfig::new(url.as_str().to_owned().into(), schema);
    let error = zinder_postgres::check_runtime_role(pool, PostgresRuntimeRole::Reader)
        .await
        .err()
        .ok_or_else(|| eyre!("accepted a privileged runtime login"))?;
    assert!(error.is_fatal_for_reader());
    assert!(error.is_fatal_for_writer());
    assert!(
        matches!(error, PostgresStoreError::AdmissionRefused { reason } if reason.contains("create objects"))
    );
    Ok(())
}

async fn check_runtime_database(
    label: &str,
    check: impl AsyncFnOnce(&PostgresTestEnv, &mut RuntimeDatabase) -> Result<()>,
) -> Result<()> {
    let env = PostgresTestEnv::empty(label).await?;
    zinder_testkit::postgres::with_runtime_database(async |db| {
        let pool = PostgresPoolConfig::new(db.url.as_str().to_owned().into(), &env.schema_name);
        zinder_postgres::apply_migrations(pool, Network::ZcashRegtest).await?;
        check(&env, db).await
    })
    .await
}

async fn check_runtime_grants(env: &PostgresTestEnv, db: &mut RuntimeDatabase) -> Result<()> {
    use zinder_postgres::check_runtime_role;
    let schema = &env.schema_name;
    let pool = PostgresPoolConfig::new(db.url.as_str().to_owned().into(), schema);
    assert!(
        check_runtime_role(pool, PostgresRuntimeRole::Writer)
            .await
            .is_err()
    );
    for (role, access) in [
        ("zinder_writer", PostgresRuntimeRole::Writer),
        ("zinder_reader", PostgresRuntimeRole::Reader),
    ] {
        let runtime = db.login(role).await?;
        let pool = PostgresPoolConfig::new(runtime.as_str().to_owned().into(), schema);
        check_runtime_role(pool.clone(), access).await?;
        let (client, connection) = tokio_postgres::connect(runtime.as_str(), NoTls).await?;
        let runtime_driver = tokio::spawn(connection);
        for sql in [
            format!("CREATE TABLE {schema}.forbidden (id INT)"),
            format!("DELETE FROM {schema}.schema_migrations"),
            format!("UPDATE {schema}.store_metadata SET schema_version = 99"),
        ] {
            let error = client
                .batch_execute(&sql)
                .await
                .err()
                .ok_or_else(|| eyre!("{role} executed {sql}"))?;
            assert_eq!(
                error.code(),
                Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)
            );
        }
        if role == "zinder_writer" {
            let mut cfg = env.writer_config("limited", 2, Duration::from_secs(60));
            cfg.pool = pool.clone();
            build_fee_test_writer_with_config(cfg).await?;
        } else {
            assert!(
                client
                    .batch_execute(&format!("DELETE FROM {schema}.block_header"))
                    .await
                    .is_err()
            );
            assert!(probe_ready_store(&pool, Network::ZcashRegtest).await?);
        }
        db.admin
            .batch_execute(&format!("GRANT CREATE ON SCHEMA {schema} TO {role}"))
            .await?;
        assert!(
            matches!(check_runtime_role(pool, access).await, Err(PostgresStoreError::AdmissionRefused{reason}) if reason.contains("create objects"))
        );
        runtime_driver.abort();
    }
    Ok(())
}
