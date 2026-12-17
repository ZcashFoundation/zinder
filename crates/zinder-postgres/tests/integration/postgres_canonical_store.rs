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
    CompactBlock, CompactChainMetadata, CompactSaplingSpend, CompactTransaction,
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
    PostgresMempoolTransactionLookup, PostgresPoolConfig, PostgresReaderConfig, PostgresSslMode,
    PostgresStoreError, PostgresWriterConfig, PostgresWriterFreshnessPublisher,
    PostgresWriterReorgHalt, PostgresWriterUpgradePark, probe_ready_store,
};
use zinder_proto::wire::decode_projected_block_nullifiers;
use zinder_segment_store::{
    FsSegmentBlobStore, SegmentBlobError, SegmentBlobKey, SegmentBlobStore, SegmentBlobStoreUsage,
};
use zinder_store::{
    ArtifactFamily, CanonicalBuildBlock, CanonicalReorgPolicy, CanonicalStoreBuildPlan, ChainEvent,
    ChainEventStreamFamily, CompactBlockSpliceSelection, EncodedCompactBlockOutput,
    EncodedCompactBlockPayload, EncodedCompactBlockRange, EncodedCompactBlockRangeRequest,
    EventStreamStartPosition, HeightOrder, RawBlobRetention, ShieldedProjectionSelection,
    SnapshotPageCursorAnchor, StreamCursorTokenV1, TreeStateLookup, TreeStateReplayOutcome,
    encode_compact_block_artifact,
};
use zinder_testkit::sample_regtest_upgrade_activations;

mod chain_event_retention;
mod fee_commit_proxy;
mod historical_snapshot;
mod light_client_proofs;
mod memory_seal_parity;
mod mempool_membership;
mod reader_snapshot_admission;
mod reorg_window_admission;
mod replay_facts_batch;
mod replica_admission;
mod runtime_admission;
mod runtime_admission_writer;
mod schema_inspection;
mod spent_output_record;
mod stalled_tree_state_verification;
mod tree_state_replay;
mod writer_freshness;
mod writer_recovery;

const CURSOR_AUTH_KEY: [u8; 32] = [0x42; 32];

const REORG_HALT: PostgresWriterReorgHalt = PostgresWriterReorgHalt {
    required_depth: 3,
    configured_window_blocks: 10,
    covered_depth_blocks: 2,
};

struct PostgresTestEnv {
    write_url: SecretString,
    read_url: SecretString,
    schema_name: String,
    segment_dir: TempDir,
    blob_store: Arc<dyn SegmentBlobStore>,
}

impl PostgresTestEnv {
    async fn setup(slug: &str) -> Result<Self> {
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
            required_history_from: None,
            require_complete_subtree_root_prefix: false,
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

    async fn execute_sql(&self, sql_template: &str) -> Result<()> {
        let (client, connection) =
            tokio_postgres::connect(self.write_url.expose_secret(), NoTls).await?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let full_sql = sql_template.replace("{schema}", &self.schema_name);
        client.batch_execute(&full_sql).await?;
        drop(client);
        driver.abort();
        Ok(())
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
    let compact_block = CompactBlock::empty(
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
        proof_input: None,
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
    config: PostgresWriterConfig,
) -> Result<PostgresCanonicalWriter> {
    build_test_writer(config, CanonicalReorgPolicy::new(10)?).await
}

/// Builds a two-block store that holds `reorg_policy`'s window.
async fn build_test_writer(
    mut config: PostgresWriterConfig,
    reorg_policy: CanonicalReorgPolicy,
) -> Result<PostgresCanonicalWriter> {
    let activations = sample_regtest_upgrade_activations();
    let blocks = build_synthetic_chain(activations.network(), 2, 1, false)?;
    let tip = BlockId::new(BlockHeight::new(2), blocks[1].facts.block_header.block_hash);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::None,
        reorg_policy,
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

async fn wait_for_lock_waiter(lock: &Transaction<'_>, pid: i32) -> Result<()> {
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
            blocked = wait_for_lock_waiter(&lock, pid) => blocked?,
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
        blocked = wait_for_lock_waiter(&lock, pid) => blocked?,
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
        blocked = wait_for_lock_waiter(&lock, pid) => blocked?,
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
            ..CompactTransactionData::default()
        },
        MempoolObservation {
            first_seen_unix_millis: UnixTimestampMillis::new(1_700_000_000_000 + u64::from(seed)),
            first_seen_chain_epoch: epoch,
        },
    )?)
}

/// A store probe whose connection opens and then gets no answer fails at
/// the read deadline instead of holding startup.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_store_probe_that_gets_no_answer_fails_at_its_deadline() -> Result<()> {
    const STATEMENT_TIMEOUT: Duration = Duration::from_secs(1);
    let env = PostgresTestEnv::setup("probe_no_answer").await?;
    let upstream = url::Url::parse(env.read_url.expose_secret())?;
    let proxy = fee_commit_proxy::CommitProxy::start(&upstream).await?;
    proxy.stop_answering_after_startup();
    let mut pool = env.read_pool_config();
    pool.database_url = proxy.proxied_url(upstream)?;
    pool.ssl_mode = PostgresSslMode::Disable;
    pool.statement_timeout = STATEMENT_TIMEOUT;

    let probe = probe_ready_store(&pool, Network::ZcashRegtest);
    let outcome = tokio::time::timeout(STATEMENT_TIMEOUT * 3, probe).await?;
    assert!(
        matches!(outcome, Err(PostgresStoreError::ReadDeadlineElapsed { .. })),
        "{outcome:?}"
    );
    env.cleanup().await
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
        let counts = &mut transaction.public_facts.counts;
        let existing_legacy_inputs = counts.transparent_input_count;
        if existing_legacy_inputs > 0 {
            counts.transparent_legacy_input_size_bytes = counts
                .transparent_legacy_input_size_bytes
                .max(existing_legacy_inputs.saturating_mul(43));
        }
        counts.transparent_input_count = existing_legacy_inputs.saturating_add(1);
        counts.transparent_pq_input_size_bytes = 7_903;
        counts.transparent_output_count = 1;
        counts.transparent_output_size_bytes = 42;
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

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_resolved_hash_without_its_compact_block_reports_the_block_unavailable() -> Result<()> {
    let env = PostgresTestEnv::setup("resolved_hash").await?;
    let activations = sample_regtest_upgrade_activations();
    let _writer = build_two_segment_store(&env, &activations).await?;
    let (_, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    remove_settled_and_live_compact_blocks(&env).await?;

    for height in [2, 5] {
        verify_missing_compact_block_by_hash(&snapshot, height).await?;
    }
    let unknown = synthetic_hash(7, 1);
    assert!(snapshot.compact_block_by_hash(unknown).await?.is_none());
    for selection in [
        CompactBlockSpliceSelection::FULL_BLOCK,
        CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
    ] {
        assert!(
            snapshot
                .encoded_compact_block_by_hash(unknown, selection)
                .await?
                .is_none()
        );
        for height in [4, 6] {
            let by_hash = snapshot
                .encoded_compact_block_by_hash(synthetic_hash(height, 1), selection)
                .await?;
            assert!(by_hash.is_some(), "height {height} must serve by hash");
            let by_height = snapshot
                .encoded_compact_block_at(BlockHeight::new(height), selection)
                .await?;
            assert_eq!(by_hash, by_height);
        }
    }
    env.cleanup().await
}

/// Builds heights 1 to 6 with two settled segments, 1 to 2 and 3 to 4, and a
/// live tail of 5 and 6.
async fn build_two_segment_store(
    env: &PostgresTestEnv,
    activations: &NetworkUpgradeActivations,
) -> Result<PostgresCanonicalWriter> {
    let blocks = build_synthetic_chain(activations.network(), 6, 1, true)?;
    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        0,
        BlockId::new(BlockHeight::new(6), synthetic_hash(6, 1)),
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("builder-resolved-hash", 2, Duration::from_secs(30)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(
            BlockId::new(BlockHeight::new(4), synthetic_hash(4, 1)),
            UnixTimestampMillis::new(1_700_000_010_000),
            activations,
        )
        .await?;
    Ok(writer)
}

// Keep both block headers so their hashes still resolve.
async fn remove_settled_and_live_compact_blocks(env: &PostgresTestEnv) -> Result<()> {
    let removed_segment = env
        .count_query(
            "WITH removed AS (DELETE FROM {schema}.settled_segment_catalog
                 WHERE start_height <= 2 AND end_height >= 2 RETURNING start_height)
             SELECT COUNT(*) FROM removed",
        )
        .await?;
    assert_eq!(removed_segment, 1);
    let newest_segment = env
        .count_query(
            "SELECT COUNT(*) FROM {schema}.settled_segment_catalog
             WHERE start_height > 2 AND end_height = 4",
        )
        .await?;
    assert_eq!(
        newest_segment, 1,
        "height 2 must sit below the newest segment"
    );
    let removed_live = env
        .count_query(
            "WITH removed AS (DELETE FROM {schema}.live_tail_block WHERE height = 5
                 RETURNING height)
             SELECT COUNT(*) FROM removed",
        )
        .await?;
    assert_eq!(removed_live, 1);
    Ok(())
}

async fn verify_missing_compact_block_by_hash(
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
    height: u32,
) -> Result<()> {
    let hash = synthetic_hash(height, 1);
    let block_height = BlockHeight::new(height);
    let is_missing_here = |error: &PostgresStoreError| {
        matches!(
            error,
            PostgresStoreError::ArtifactUnavailable {
                family: ArtifactFamily::CompactBlock,
                height: missing,
            } if *missing == block_height
        )
    };
    let lossless = snapshot.compact_block_by_hash(hash).await;
    assert!(
        lossless.as_ref().is_err_and(is_missing_here),
        "lossless read of height {height} by hash returned {lossless:?}"
    );
    for selection in [
        CompactBlockSpliceSelection::FULL_BLOCK,
        CompactBlockSpliceSelection::BLOCK_NULLIFIERS,
    ] {
        let encoded = snapshot
            .encoded_compact_block_by_hash(hash, selection)
            .await;
        assert!(
            encoded.as_ref().is_err_and(is_missing_here),
            "encoded read of height {height} by hash returned {encoded:?}"
        );
        assert!(
            snapshot
                .encoded_compact_block_at(block_height, selection)
                .await?
                .is_none()
        );
    }
    assert!(snapshot.compact_block_at(block_height).await?.is_none());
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

    let range_req = |order, selection, include_transparent| EncodedCompactBlockRangeRequest {
        range,
        order,
        selection,
        include_transparent,
        include_pq_transparent: false,
        output: EncodedCompactBlockOutput::Blocks,
        max_bytes: usize::MAX,
        enforce_wire_fee_limit: false,
    };

    let asc = snapshot
        .encoded_compact_block_range_up_to(
            range_req(
                HeightOrder::Ascending,
                ShieldedProjectionSelection::DEFAULT_SHIELDED,
                true,
            ),
            None,
        )
        .await?
        .ok_or_else(|| eyre!("missing asc range"))?;
    assert_eq!(asc.block_count, 5);
    let desc = snapshot
        .encoded_compact_block_range_up_to(
            range_req(
                HeightOrder::Descending,
                ShieldedProjectionSelection::DEFAULT_SHIELDED,
                false,
            ),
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
            range_req(
                HeightOrder::Ascending,
                ShieldedProjectionSelection::DEFAULT_NULLIFIERS,
                false,
            ),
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
    // The appended tip was just published, so the writer is uncertified only
    // since then, not since its last withdrawal.
    assert!(matches!(
        mp_reader.uncertified_for().await?,
        Some(uncertified) if uncertified < Duration::from_secs(30)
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
    assert_eq!(mp_reader.uncertified_for().await?, None);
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
    assert_eq!(
        env.count_query(
            "WITH aged AS (UPDATE {schema}.mempool_writer_state
             SET certification_lost_at = '2000-01-01 00:00:00+00' RETURNING id)
             SELECT COUNT(*) FROM aged",
        )
        .await?,
        1,
    );
    assert!(matches!(
        reader.uncertified_for().await?,
        Some(uncertified) if uncertified > Duration::from_secs(30)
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
async fn a_pin_read_behind_its_epoch_is_retryable_while_a_reorg_refuses_it() -> Result<()> {
    let env = PostgresTestEnv::setup("pin_behind").await?;
    let activations = sample_regtest_upgrade_activations();
    let mut writer = build_fee_test_writer(&env).await?;
    let baseline = writer.visible_epoch();
    let settled = BlockId::new(baseline.visible_tip_height, baseline.visible_tip_hash);
    let block = build_synthetic_block(3, 1, settled.hash, false)?;
    append_live(&mut writer, &activations, block, settled).await?;
    let config = PostgresReaderConfig {
        pool: env.write_pool_config(),
        ..env.reader_config(activations.network(), false)
    };
    let (_reader, snapshot, _) = PostgresCanonicalReader::open(config).await?;
    assert!(snapshot.chain_epoch().id > baseline.id);
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    check_older_pin_observations(&client, &env.schema_name, &snapshot, baseline.id.value()).await?;
    driver.abort();
    snapshot.validate_pin().await?;
    snapshot.displaced_block_count().await?;

    let fork = build_synthetic_block(3, 9, settled.hash, false)?;
    writer
        .commit_live_replacement(
            BlockHeight::new(3),
            vec![(fork, Vec::new())],
            &activations,
            UnixTimestampMillis::new(1_700_000_002_000),
        )
        .await?;
    for error in pin_errors(&snapshot).await {
        assert!(matches!(
            error,
            Some(PostgresStoreError::SnapshotInvalidated {
                epoch_id,
                reason: zinder_postgres::PostgresSnapshotInvalidation::TipReplaced { pinned_height },
            }) if epoch_id == snapshot.chain_epoch().id.value() && pinned_height == BlockHeight::new(3)
        ));
    }
    env.cleanup().await
}

async fn check_older_pin_observations(
    client: &tokio_postgres::Client,
    schema: &str,
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
    earlier_epoch: u64,
) -> Result<()> {
    // Change only the columns the two pin checks observe. A standby can
    // show the same hash, a displaced hash, or no block at the pinned height.
    let pinned_epoch = snapshot.chain_epoch().id.value();
    client
        .batch_execute(&format!(
        "CREATE TEMP TABLE saved_header AS SELECT * FROM {schema}.block_header WHERE height = 3;
         CREATE TEMP TABLE saved_metadata AS SELECT canonical_identity FROM {schema}.store_metadata;"
    ))
        .await?;
    for change in [
        format!("UPDATE {schema}.store_metadata SET visible_epoch_id = {earlier_epoch}"),
        format!(
            "UPDATE {schema}.block_header SET block_hash = decode(repeat('00', 32), 'hex') WHERE height = 3"
        ),
        format!(
            "DELETE FROM {schema}.block_header WHERE height = 3;
                 UPDATE {schema}.store_metadata SET visible_tip_height = 2"
        ),
    ] {
        client.batch_execute(&change).await?;
        for error in pin_errors(snapshot).await {
            assert!(
                matches!(error, Some(PostgresStoreError::StoreNotReady { .. })),
                "{change}: {error:?}"
            );
        }
    }

    client
        .batch_execute(&format!(
            "UPDATE {schema}.store_metadata SET canonical_identity = 'another-store'"
        ))
        .await?;
    for error in pin_errors(snapshot).await {
        assert!(matches!(
            error,
            Some(PostgresStoreError::SnapshotInvalidated {
                reason: zinder_postgres::PostgresSnapshotInvalidation::StoreGenerationChanged,
                ..
            })
        ));
    }
    client
        .batch_execute(&format!(
            "UPDATE {schema}.store_metadata SET visible_epoch_id = {pinned_epoch},
         canonical_identity = (SELECT canonical_identity FROM saved_metadata)"
        ))
        .await?;
    for error in pin_errors(snapshot).await {
        assert!(matches!(
            error,
            Some(PostgresStoreError::SnapshotInvalidated {
                reason: zinder_postgres::PostgresSnapshotInvalidation::TipLowered { .. },
                ..
            })
        ));
    }
    client
        .batch_execute(&format!(
            "INSERT INTO {schema}.block_header SELECT * FROM saved_header;
         UPDATE {schema}.store_metadata SET visible_tip_height = 3"
        ))
        .await?;
    Ok(())
}

async fn pin_errors(
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
) -> [Option<PostgresStoreError>; 2] {
    [
        snapshot.validate_pin().await.err(),
        snapshot.displaced_block_count().await.err(),
    ]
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

/// A reorg halt outlives the lease term that recorded it, and a writer that
/// takes the fence keeps it until it clears it. A writer that lost its lease
/// can neither record nor clear it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn the_reorg_halt_outlives_the_lease_term_that_recorded_it() -> Result<()> {
    let env = PostgresTestEnv::setup("reorg_halt").await?;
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
    assert_eq!(opened.reorg_window_exceeded, None);
    assert_eq!(writer.reorg_halt().await?, None);
    assert!(!writer.clear_reorg_halt().await?);

    // Recording publishes no epoch, so readers learn the halt from the row
    // on a refresh that finds the epoch unchanged.
    writer.record_reorg_halt(REORG_HALT).await?;
    let (_, halted) = reader.refresh_snapshot().await?;
    assert_eq!(halted.epoch, opened.epoch);
    assert_eq!(halted.reorg_window_exceeded, Some(REORG_HALT));
    let (_, _, reopened) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    assert_eq!(reopened.reorg_window_exceeded, Some(REORG_HALT));

    // The lease the halt was recorded under expires, and a successor that
    // takes the fence finds the halt without clearing it.
    tokio::time::sleep(lease_ttl + Duration::from_millis(300)).await;
    let successor = PostgresCanonicalWriter::open_ready(
        env.writer_config("successor", 2, Duration::from_secs(60)),
        activations.network(),
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
        &activations,
    )
    .await?;
    assert_eq!(successor.reorg_halt().await?, Some(REORG_HALT));
    let (_, after_takeover) = reader.refresh_snapshot().await?;
    assert_eq!(after_takeover.lease_term, Some(successor.lease_term()));
    assert_eq!(after_takeover.reorg_window_exceeded, Some(REORG_HALT));

    // The predecessor no longer holds the fence, so its writes fail rather
    // than pass for recorded, and the halt stays as it was.
    let deeper = PostgresWriterReorgHalt {
        required_depth: 12,
        ..REORG_HALT
    };
    assert!(matches!(
        writer.record_reorg_halt(deeper).await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    assert!(matches!(
        writer.clear_reorg_halt().await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    let (_, after_stale_writes) = reader.refresh_snapshot().await?;
    assert_eq!(after_stale_writes.reorg_window_exceeded, Some(REORG_HALT));

    assert!(successor.clear_reorg_halt().await?);
    let (_, cleared) = reader.refresh_snapshot().await?;
    assert_eq!(cleared.reorg_window_exceeded, None);
    assert_eq!(successor.reorg_halt().await?, None);
    assert!(!successor.clear_reorg_halt().await?);
    env.cleanup().await
}

/// A reader never takes back a reorg halt over an older record, such as one
/// a lagging standby still serves, and refuses over an endpoint whose record
/// still names a halt a newer record cleared.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_reader_keeps_a_reorg_halt_an_older_record_does_not_name() -> Result<()> {
    let env = PostgresTestEnv::setup("reorg_halt_revision").await?;
    let activations = sample_regtest_upgrade_activations();
    let writer = build_fee_test_writer(&env).await?;
    let (reader, _, _) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    writer.record_reorg_halt(REORG_HALT).await?;
    writer.record_reorg_halt(REORG_HALT).await?;
    assert_eq!(
        reader.refresh_snapshot().await?.1.reorg_window_exceeded,
        Some(REORG_HALT)
    );

    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let serve_record = |revision: i64, halt: Option<PostgresWriterReorgHalt>| {
        let detail = halt.map_or_else(
            || "NULL, NULL, NULL".to_owned(),
            |halt| {
                format!(
                    "{}, {}, {}",
                    halt.required_depth, halt.configured_window_blocks, halt.covered_depth_blocks
                )
            },
        );
        format!(
            "UPDATE {}.canonical_writer_reorg_halt
             SET (revision, required_depth, configured_window_blocks, covered_depth_blocks)
                 = ({revision}, {detail})",
            env.schema_name
        )
    };
    // An endpoint that serves an older revision naming no halt.
    client.batch_execute(&serve_record(1, None)).await?;
    assert_eq!(
        reader.refresh_snapshot().await?.1.reorg_window_exceeded,
        Some(REORG_HALT)
    );

    writer.record_reorg_halt(REORG_HALT).await?;
    assert!(writer.clear_reorg_halt().await?);
    assert_eq!(
        reader.refresh_snapshot().await?.1.reorg_window_exceeded,
        None
    );

    // An endpoint that has not replayed the clear still names the halt.
    client
        .batch_execute(&serve_record(2, Some(REORG_HALT)))
        .await?;
    assert_eq!(
        reader.refresh_snapshot().await?.1.reorg_window_exceeded,
        Some(REORG_HALT)
    );
    client.batch_execute(&serve_record(3, None)).await?;
    assert_eq!(
        reader.refresh_snapshot().await?.1.reorg_window_exceeded,
        None
    );
    driver.abort();
    env.cleanup().await
}

/// The reorg halt table is part of the schema: a reader of a store without
/// it fails instead of reporting no halt, and a writer refuses to open it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_store_without_the_reorg_halt_table_is_refused() -> Result<()> {
    let env = PostgresTestEnv::setup("reorg_halt_table").await?;
    let activations = sample_regtest_upgrade_activations();
    let writer = build_fee_test_writer(&env).await?;
    let (reader, _, _) =
        PostgresCanonicalReader::open(env.reader_config(activations.network(), false)).await?;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    client
        .batch_execute(&format!(
            "DROP TABLE {}.canonical_writer_reorg_halt",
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
    .ok_or_else(|| eyre!("a writer opened a store without the reorg halt table"))?;
    assert!(
        matches!(
            &refusal,
            PostgresStoreError::AdmissionRefused { reason }
                if reason.contains("canonical_writer_reorg_halt")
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
async fn missing_metadata_cannot_reset_a_populated_store() -> Result<()> {
    let env = PostgresTestEnv::setup("missing_metadata").await?;
    let writer = rebuild_catalog_fixture(&env, 4, 21, 2, CURSOR_AUTH_KEY).await?;
    writer.record_reorg_halt(REORG_HALT).await?;
    let term = i64::try_from(writer.lease_term())?;
    writer.release_lease().await?;
    env.execute_sql("DELETE FROM {schema}.store_metadata WHERE id = 1")
        .await?;

    let rebuild = rebuild_catalog_fixture(&env, 2, 22, 2, CURSOR_AUTH_KEY).await;
    assert_eq!(
        env.count_query(
            "SELECT COUNT(*) FROM {schema}.canonical_writer_reorg_halt WHERE required_depth = 3"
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
        env.count_query("SELECT lease_term FROM {schema}.canonical_writer_fence WHERE id = 1")
            .await?,
        term
    );
    assert!(matches!(
        rebuild
            .err()
            .and_then(|error| error.downcast::<PostgresStoreError>().ok()),
        Some(PostgresStoreError::AdmissionRefused { .. })
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_unversioned_store_keeps_its_halt_without_adding_a_freshness_table() -> Result<()> {
    let env = PostgresTestEnv::setup("halt_without_version").await?;
    env.execute_sql(&zinder_postgres::render_schema_ddl(&env.schema_name))
        .await?;
    env.execute_sql(
        "INSERT INTO {schema}.canonical_writer_reorg_halt
         (id, required_depth, configured_window_blocks, covered_depth_blocks,
          lease_term, revision, recorded_at)
         VALUES (1, 3, 10, 2, 1, 1, clock_timestamp())",
    )
    .await?;
    for missing_freshness in [false, true] {
        if missing_freshness {
            env.execute_sql("DROP TABLE {schema}.writer_freshness")
                .await?;
        }
        let build = build_fee_test_writer(&env).await;
        assert!(matches!(
            build
                .err()
                .and_then(|error| error.downcast::<PostgresStoreError>().ok()),
            Some(PostgresStoreError::AdmissionRefused { .. })
        ));
        assert_eq!(
            env.count_query(
                "SELECT COUNT(*) FROM {schema}.canonical_writer_reorg_halt WHERE required_depth = 3"
            )
            .await?,
            1
        );
        assert_eq!(
            env.count_query("SELECT COUNT(*) FROM {schema}.canonical_writer_fence")
                .await?,
            0
        );
        assert_eq!(
            env.count_query("SELECT COUNT(to_regclass('{schema}.writer_freshness'))")
                .await?,
            i64::from(!missing_freshness)
        );
    }
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn missing_metadata_table_is_not_recreated_over_existing_rows() -> Result<()> {
    let env = PostgresTestEnv::setup("missing_table").await?;
    env.execute_sql(&zinder_postgres::render_schema_ddl(&env.schema_name))
        .await?;
    env.execute_sql(
        "DROP TABLE {schema}.store_metadata;
         INSERT INTO {schema}.block_spent_output_script VALUES (42, 0, '')",
    )
    .await?;
    let rebuild = rebuild_catalog_fixture(&env, 2, 22, 2, CURSOR_AUTH_KEY).await;
    assert!(matches!(
        rebuild
            .err()
            .and_then(|error| error.downcast::<PostgresStoreError>().ok()),
        Some(PostgresStoreError::AdmissionRefused { .. })
    ));
    assert_eq!(
        env.count_query("SELECT COUNT(to_regclass('{schema}.store_metadata'))")
            .await?,
        0
    );
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.block_spent_output_script")
            .await?,
        1
    );
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn first_construction_retries_after_only_the_writer_fence_committed() -> Result<()> {
    let env = PostgresTestEnv::setup("fence_only").await?;
    env.execute_sql(&zinder_postgres::render_schema_ddl(&env.schema_name))
        .await?;
    env.execute_sql(
        "INSERT INTO {schema}.canonical_writer_fence
         (id, owner_id, lease_term, lease_expires_at) VALUES (1, 'interrupted', 1, '-infinity')",
    )
    .await?;
    let writer = rebuild_catalog_fixture(&env, 4, 21, 2, CURSOR_AUTH_KEY).await?;
    assert_eq!(writer.lease_term(), 2);
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn construction_rechecks_for_rows_after_acquiring_the_fence() -> Result<()> {
    let env = PostgresTestEnv::setup("reset_recheck").await?;
    env.execute_sql(&zinder_postgres::render_schema_ddl(&env.schema_name))
        .await?;
    env.execute_sql(
        "CREATE FUNCTION {schema}.populate() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO {schema}.block_spent_output VALUES (42, '');
             RETURN NEW;
         END $$;
         CREATE TRIGGER populate AFTER INSERT ON {schema}.canonical_writer_fence
         FOR EACH ROW EXECUTE FUNCTION {schema}.populate()",
    )
    .await?;
    let rebuild = rebuild_catalog_fixture(&env, 2, 22, 2, CURSOR_AUTH_KEY).await;
    assert_eq!(
        env.count_query("SELECT COUNT(*) FROM {schema}.block_spent_output WHERE height = 42")
            .await?,
        1
    );
    assert!(matches!(
        rebuild
            .err()
            .and_then(|error| error.downcast::<PostgresStoreError>().ok()),
        Some(PostgresStoreError::AdmissionRefused { .. })
    ));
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

/// A node on a fork that shares the Testnet genesis but activates NU8 at or
/// below the store's tip is refused when the writer opens the store, and the
/// store keeps its tip and schedule.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn ready_admission_refuses_a_fork_that_activates_an_upgrade_by_the_tip() -> Result<()> {
    let env = PostgresTestEnv::setup("fork_schedule").await?;
    let public = NetworkUpgradeActivations::new(
        Network::ZcashTestnet,
        sample_regtest_upgrade_activations().activations().to_vec(),
    )?;
    let network = public.network();
    let blocks = build_synthetic_chain(network, 2, 1, false)?;
    let tip = BlockId::new(BlockHeight::new(2), blocks[1].facts.block_header.block_hash);
    let reorg = CanonicalReorgPolicy::new(10)?;
    let plan = CanonicalStoreBuildPlan::complete(&public, 0, tip, RawBlobRetention::None, reorg)?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config("publisher", 2, Duration::from_secs(60)),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(tip, UnixTimestampMillis::new(1), &public)
        .await?;
    let fence = writer.event_fence();
    writer.release_lease().await?;

    let fork_activating_at = |height: BlockHeight| {
        let mut entries = public.activations().to_vec();
        entries.push(zinder_core::NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(0x42e1_3092),
            activation_height: height,
            name: "NU8".to_owned(),
        });
        NetworkUpgradeActivations::new(network, entries)
    };
    let fork = fork_activating_at(tip.height)?;
    // A refused open must not persist the larger window it requested either.
    let refused = PostgresCanonicalWriter::open_ready(
        env.writer_config("fork", 2, Duration::from_secs(60)),
        network,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(1_000)?,
        &fork,
    )
    .await;
    assert!(
        matches!(
            &refused,
            Err(PostgresStoreError::NetworkUpgradeScheduleConflict {
                admitted_revision: 1,
                canonical_tip_height,
            }) if *canonical_tip_height == tip.height
        ),
        "{:?}",
        refused.err()
    );

    let reopened = PostgresCanonicalWriter::open_ready(
        env.writer_config("public", 2, Duration::from_secs(60)),
        network,
        RawBlobRetention::None,
        reorg,
        &public,
    )
    .await?;
    assert_eq!(reopened.event_fence(), fence);
    assert_eq!(reopened.reorg_policy(), reorg);
    reopened.release_lease().await?;
    let schedule = admitted_schedule(&env, network).await?;
    assert_eq!(schedule.revision(), 1);
    assert_eq!(schedule.activations(), &public);

    let above_tip = fork_activating_at(BlockHeight::new(tip.height.value() + 1))?;
    admit_an_above_tip_fork_with_a_raised_window(&env, &above_tip, reorg).await?;
    env.cleanup().await
}

/// Above the tip, a fork's table cannot be told from a node release that
/// announces an upgrade, so it is admitted as the next revision, and the
/// larger window that open requests is persisted with it.
async fn admit_an_above_tip_fork_with_a_raised_window(
    env: &PostgresTestEnv,
    above_tip: &NetworkUpgradeActivations,
    reorg: CanonicalReorgPolicy,
) -> Result<()> {
    let network = above_tip.network();
    let raised = CanonicalReorgPolicy::new(1_000)?;
    let admitted = PostgresCanonicalWriter::open_ready(
        env.writer_config("above-tip", 2, Duration::from_secs(60)),
        network,
        RawBlobRetention::None,
        raised,
        above_tip,
    )
    .await?;
    assert_eq!(admitted.reorg_policy(), raised);
    admitted.release_lease().await?;
    assert!(matches!(
        PostgresCanonicalWriter::open_ready(
            env.writer_config("lowered", 2, Duration::from_secs(60)),
            network,
            RawBlobRetention::None,
            reorg,
            above_tip,
        )
        .await,
        Err(PostgresStoreError::AdmissionRefused { .. })
    ));
    let schedule = admitted_schedule(env, network).await?;
    assert_eq!(schedule.revision(), 2);
    assert_eq!(schedule.activations(), above_tip);
    Ok(())
}

/// Reads the schedule revision the writer admitted, as a reader serves it.
async fn admitted_schedule(
    env: &PostgresTestEnv,
    network: Network,
) -> Result<zinder_store::CanonicalActivationSchedule> {
    let (_, snapshot, _) = PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    snapshot
        .network_upgrade_schedule()
        .cloned()
        .ok_or_else(|| eyre!("the store must keep its admitted schedule"))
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

/// A writer that owns an older store's tables adds its missing mempool columns.
///
/// The store predates `snapshot_certified_at`, `snapshot_certified_term`,
/// and `snapshot_wire_bytes`. A writer that does not own its tables refuses,
/// naming the statements its owner must run.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn writer_adds_the_missing_mempool_columns_to_an_existing_store() -> Result<()> {
    let env = PostgresTestEnv::setup("certification_time").await?;
    build_fee_test_writer(&env).await?.release_lease().await?;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let namespace = &env.schema_name;
    let role = format!("{namespace}_writer");
    client
        .batch_execute(&format!(
            "ALTER TABLE {namespace}.mempool_writer_state DROP COLUMN snapshot_certified_at;
         ALTER TABLE {namespace}.mempool_writer_state DROP COLUMN snapshot_certified_term;
         ALTER TABLE {namespace}.mempool_tx DROP COLUMN snapshot_wire_bytes;
         CREATE ROLE {role};
         GRANT USAGE ON SCHEMA {namespace} TO {role};
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {namespace} TO {role};"
        ))
        .await?;
    let activations = sample_regtest_upgrade_activations();
    let reorg_policy = CanonicalReorgPolicy::new(10)?;
    let open = |config| {
        PostgresCanonicalWriter::open_ready(
            config,
            activations.network(),
            RawBlobRetention::None,
            reorg_policy,
            &activations,
        )
    };

    let mut restricted = env.writer_config(&role, 3, Duration::from_secs(60));
    let mut url = url::Url::parse(env.write_url.expose_secret())?;
    url.query_pairs_mut()
        .append_pair("options", &format!("-crole={role}"));
    restricted.pool.database_url = SecretString::from(url.to_string());
    let rejection = open(restricted)
        .await
        .err()
        .ok_or_else(|| eyre!("a writer that does not own the tables cannot add the column"))?;
    assert!(
        matches!(&rejection, PostgresStoreError::AdmissionRefused { reason }
            if reason.contains("ADD COLUMN IF NOT EXISTS snapshot_certified_at")
                && reason.contains("ADD COLUMN IF NOT EXISTS snapshot_certified_term")
                && reason.contains("ADD COLUMN IF NOT EXISTS snapshot_wire_bytes")),
        "{rejection}"
    );

    open(env.writer_config("owner", 4, Duration::from_secs(60)))
        .await?
        .release_lease()
        .await?;
    assert_eq!(
        env.count_query(
            "SELECT COUNT(*) FROM pg_attribute \
             WHERE (attrelid = '{schema}.mempool_writer_state'::regclass \
                    AND attname IN ('snapshot_certified_at', 'snapshot_certified_term') \
                    OR attrelid = '{schema}.mempool_tx'::regclass \
                    AND attname = 'snapshot_wire_bytes') \
               AND NOT attisdropped"
        )
        .await?,
        3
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

    let PostgresMempoolTransactionLookup::Pending { entry: pending, .. } = mp_reader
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
                .events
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
    let PostgresMempoolTransactionLookup::Pending { entry: pending, .. } = mp_reader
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
        PostgresMempoolTransactionLookup::Pending { .. }
    ));
    assert_membership_history(mp_reader).await?;
    verify_mempool_recertification(mp_writer, mp_reader, tip, absent).await?;

    tokio::time::sleep(Duration::from_millis(1_300)).await;
    assert_mempool_unavailable_without_wait(mp_reader).await
}

async fn assert_membership_history(reader: &zinder_postgres::PostgresMempoolReader) -> Result<()> {
    let events = reader
        .events_after(None, NonZeroU32::new(20).unwrap_or(NonZeroU32::MIN))
        .await?
        .events;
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
        .await?
        .events;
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
        .await?
        .events;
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
        .tree_state_lookup(BlockHeight::new(3), None)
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
async fn precreated_empty_schema_initializes_without_database_create_privilege() -> Result<()> {
    let env = PostgresTestEnv::setup("precreated_schema").await?;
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
    let outcome = run_precreated_schema_construction(&env, limited_url).await;
    let cleanup_sql = format!(
        "DROP SCHEMA IF EXISTS \"{}\" CASCADE; DROP ROLE IF EXISTS \"{role}\";",
        env.schema_name
    );
    let _ = client.batch_execute(&cleanup_sql).await;
    drop(client);
    driver.abort();
    outcome
}

async fn db_name_from_client(client: &tokio_postgres::Client) -> Result<String> {
    let row = client.query_one("SELECT current_database()", &[]).await?;
    Ok(row.get(0))
}

async fn run_precreated_schema_construction(
    env: &PostgresTestEnv,
    limited_url: SecretString,
) -> Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let initial = build_synthetic_chain(activations.network(), 2, 3, false)?;
    let tip = BlockId::new(
        BlockHeight::new(2),
        initial[1].facts.block_header.block_hash,
    );
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let mut pool_cfg = PostgresPoolConfig::new(limited_url, &env.schema_name);
    pool_cfg.ssl_mode = PostgresSslMode::Prefer;
    pool_cfg.max_connections = NonZeroU16::new(4).unwrap_or(NonZeroU16::MIN);
    let mut writer_cfg = PostgresWriterConfig::new(pool_cfg, Arc::clone(&env.blob_store), "lim-1");
    writer_cfg.segment_blocks = 2;
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(writer_cfg, plan, CURSOR_AUTH_KEY).await?;
    builder.bulk_load_blocks(initial, Vec::new()).await?;
    let (_writer, fence) = builder
        .finish_baseline(
            tip,
            UnixTimestampMillis::new(1_700_000_005_000),
            &activations,
        )
        .await?;
    assert_eq!(fence.visible_tip(), tip);
    Ok(())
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
    let (_, snap, _) = PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    assert_bounded_overlap_reads(&snap, 6, 11).await?;

    // Both ends can fill a small page without reaching the hole at 7.
    let empty_segments = TempDir::new()?;
    let (_, snap, _) = PostgresCanonicalReader::open(PostgresReaderConfig {
        blob_store: Arc::new(FsSegmentBlobStore::open(empty_segments.path())?),
        ..env.reader_config(network, false)
    })
    .await?;
    for (order, expected) in [(HeightOrder::Ascending, 6), (HeightOrder::Descending, 8)] {
        let page = snap
            .compact_blocks_in_range_up_to(heights(6, 8), order, 1)
            .await?;
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].height().value(), expected);
    }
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
    assert_bounded_overlap_reads(&snapshot, block.height.value(), next).await
}

async fn assert_bounded_overlap_reads(
    snapshot: &zinder_postgres::PostgresCanonicalSnapshot,
    start: u32,
    end: u32,
) -> Result<()> {
    let range = heights(start, end);
    for order in [HeightOrder::Ascending, HeightOrder::Descending] {
        let blocks = snapshot
            .compact_blocks_in_range_up_to(range, order, PAGE_BYTES)
            .await?;
        assert!(
            blocks
                .iter()
                .map(|block| block.height().value())
                .eq(start..=end)
        );
        let request = EncodedCompactBlockRangeRequest {
            range,
            max_bytes: PAGE_BYTES,
            ..encoded_range_request(end, order)
        };
        let page = snapshot
            .encoded_compact_block_range_up_to(request, None)
            .await?
            .ok_or_else(|| eyre!("missing bounded range crossing the seal"))?;
        let mut actual = encoded_heights(page)?;
        if order == HeightOrder::Descending {
            actual.reverse();
        }
        assert!(actual.into_iter().eq(start..=end));
    }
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
                include_pq_transparent: false,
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

/// A byte-bounded compact page reads only the segments holding the blocks
/// it keeps, from the end its order names, and a page its kept blocks fill
/// never opens the next segment.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_bounded_compact_page_reads_only_the_segments_it_keeps() -> Result<()> {
    let env = PostgresTestEnv::setup("bounded_compact_page").await?;
    let (network, keys) = build_prefetch_baseline(&env).await?;
    let store = Arc::new(SegmentReadRefusal {
        inner: Arc::clone(&env.blob_store),
        keys,
        refused: AtomicUsize::new(0),
    });
    let config = PostgresReaderConfig {
        blob_store: Arc::clone(&store) as Arc<dyn SegmentBlobStore>,
        ..env.reader_config(network, false)
    };
    let (_reader, snap, _) = PostgresCanonicalReader::open(config).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(6));
    // Segments hold heights 1-2, 3-4, 5-6, and 7-8. Each one-block page
    // refuses the segments it must not read.
    for (order, refused_segments, kept_height) in [
        (HeightOrder::Ascending, 0b0110, 1),
        (HeightOrder::Descending, 0b0011, 6),
    ] {
        store.refused.store(refused_segments, Ordering::SeqCst);
        let page = snap.compact_blocks_in_range_up_to(range, order, 1).await?;
        assert_eq!(
            page.iter()
                .map(|block| block.height().value())
                .collect::<Vec<_>>(),
            [kept_height],
            "{order:?}"
        );
    }
    // A one-block section whose block fills the budget exactly, or exceeds
    // it alone, closes the page before the next segment opens.
    for (order, range, refused_segments, kept_height) in [
        (HeightOrder::Ascending, heights(2, 6), 0b0110, 2),
        (HeightOrder::Descending, heights(1, 5), 0b0011, 5),
    ] {
        store.refused.store(0, Ordering::SeqCst);
        let kept = snap
            .compact_blocks_in_range(heights(kept_height, kept_height))
            .await?;
        let exact_bytes = kept
            .iter()
            .map(|block| encode_compact_block_artifact(block).len())
            .sum();
        store.refused.store(refused_segments, Ordering::SeqCst);
        for max_bytes in [1, exact_bytes] {
            let page = snap
                .compact_blocks_in_range_up_to(range, order, max_bytes)
                .await?;
            assert_eq!(
                page.iter()
                    .map(|block| block.height().value())
                    .collect::<Vec<_>>(),
                [kept_height],
                "{order:?} within {max_bytes} bytes"
            );
        }
    }
    store.refused.store(0, Ordering::SeqCst);
    let whole = snap
        .compact_blocks_in_range_up_to(range, HeightOrder::Descending, usize::MAX)
        .await?;
    assert!(whole.iter().map(|block| block.height().value()).eq(1..=6));
    Ok(())
}

/// Decoded and encoded pages stop at the same hole in the settled catalog.
///
/// `RocksDB` rejects a non-contiguous index on open and catch-up. `PostgreSQL`
/// can open this catalog, so the reader must check the heights it reaches.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_bounded_compact_page_refuses_a_missing_settled_segment() -> Result<()> {
    let env = PostgresTestEnv::setup("bounded_compact_page_gap").await?;
    let (network, _) = build_prefetch_baseline(&env).await?;
    // Segments hold heights 1-2, 3-4, 5-6, and 7-8. The catalog loses 3-4.
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let deleted = client
        .execute(
            &format!(
                "DELETE FROM {}.settled_segment_catalog WHERE start_height = 3",
                env.schema_name
            ),
            &[],
        )
        .await?;
    driver.abort();
    assert_eq!(deleted, 1);
    let (_reader, snap, _) =
        PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    for (order, missing, before_gap) in [
        (HeightOrder::Ascending, 3, [1, 2]),
        (HeightOrder::Descending, 4, [6, 5]),
    ] {
        for range in [heights(1, 6), heights(3, 6), heights(1, 4), heights(3, 4)] {
            let decoded = snap
                .compact_blocks_in_range_up_to(range, order, usize::MAX)
                .await;
            assert_settled_gap(&decoded, missing);
            let request = EncodedCompactBlockRangeRequest {
                range,
                ..encoded_range_request(6, order)
            };
            assert_settled_gap(
                &snap.encoded_compact_block_range_up_to(request, None).await,
                missing,
            );
        }
        check_page_before_gap(&snap, order, before_gap, missing).await?;
    }
    env.cleanup().await
}

fn assert_settled_gap<T: std::fmt::Debug>(outcome: &Result<T, PostgresStoreError>, missing: u32) {
    assert!(
        matches!(
            outcome,
            Err(PostgresStoreError::ArtifactCorrupt {
                family: ArtifactFamily::CompactBlock,
                reason,
            }) if *reason == format!("settled compact block {missing} is in no settled segment below the sealed tip")
        ),
        "expected the first missing settled height {missing}, got {outcome:?}"
    );
}

async fn check_page_before_gap(
    snap: &zinder_postgres::PostgresCanonicalSnapshot,
    order: HeightOrder,
    before_gap: [u32; 2],
    missing: u32,
) -> Result<()> {
    let request = encoded_range_request(6, order);
    let adjacent = heights(
        before_gap[0].min(before_gap[1]),
        before_gap[0].max(before_gap[1]),
    );
    let blocks = snap.compact_blocks_in_range(adjacent).await?;
    let exact = blocks
        .iter()
        .map(|block| encode_compact_block_artifact(block).len())
        .sum::<usize>();
    for (max_bytes, expected) in [(1, &before_gap[..1]), (exact, &before_gap[..])] {
        let decoded = snap
            .compact_blocks_in_range_up_to(request.range, order, max_bytes)
            .await?;
        let mut ids = decoded
            .iter()
            .map(|block| block.height().value())
            .collect::<Vec<_>>();
        if order == HeightOrder::Descending {
            ids.reverse();
        }
        assert_eq!(ids, expected);
        let page = snap
            .encoded_compact_block_range_up_to(
                EncodedCompactBlockRangeRequest {
                    max_bytes,
                    ..request
                },
                None,
            )
            .await?
            .ok_or_else(|| eyre!("missing page before settled gap"))?;
        assert_eq!(encoded_heights(page)?, expected);
    }
    let next = EncodedCompactBlockRangeRequest {
        max_bytes: exact + 1,
        ..request
    };
    assert_settled_gap(
        &snap.encoded_compact_block_range_up_to(next, None).await,
        missing,
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_compact_page_rereads_live_rows_sealed_after_planning() -> Result<()> {
    Box::pin(check_suffix_change(
        "sealed_after_planning",
        PageShape::Decoded(usize::MAX),
        SuffixChange::Seal,
    ))
    .await
}

// Large enough to include the live suffix, but finite so it must be replanned.
const PAGE_BYTES: usize = 64 * 1024;

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_decoded_page_reads_a_suffix_sealed_after_its_settled_read() -> Result<()> {
    Box::pin(check_suffix_change(
        "pin_seal_decoded",
        PageShape::Decoded(PAGE_BYTES),
        SuffixChange::Seal,
    ))
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_encoded_page_reads_a_suffix_sealed_after_its_settled_read() -> Result<()> {
    Box::pin(check_suffix_change(
        "pin_seal_encoded",
        PageShape::Encoded,
        SuffixChange::Seal,
    ))
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_decoded_page_refuses_a_suffix_replaced_after_its_settled_read() -> Result<()> {
    Box::pin(check_suffix_change(
        "pin_replace_decoded",
        PageShape::Decoded(PAGE_BYTES),
        SuffixChange::ReplaceTip,
    ))
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_encoded_page_refuses_a_suffix_replaced_after_its_settled_read() -> Result<()> {
    Box::pin(check_suffix_change(
        "pin_replace_encoded",
        PageShape::Encoded,
        SuffixChange::ReplaceTip,
    ))
    .await
}

enum PageShape {
    Decoded(usize),
    Encoded,
}

#[derive(Clone, Copy)]
enum SuffixChange {
    Seal,
    ReplaceTip,
}

async fn check_suffix_change(slug: &str, shape: PageShape, change: SuffixChange) -> Result<()> {
    let env = PostgresTestEnv::setup(slug).await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let mut blocks = build_synthetic_chain(network, 9, 11, false)?;
    let ids: Vec<_> = blocks
        .iter()
        .map(|block| {
            let header = &block.facts.block_header;
            BlockId::new(header.height, header.block_hash)
        })
        .collect();
    let pinned: Vec<_> = blocks[..6]
        .iter()
        .map(|block| compact_link(&block.compact_block))
        .collect();
    let initial: Vec<_> = blocks.drain(0..3).collect();
    let mut writer =
        build_buffered_sealing_baseline(&env, &activations, initial, ids[2], ids[1]).await?;
    let mut later = blocks.into_iter().zip(ids[2..].iter().copied());
    // Segments cover 1-2 and 3-5. The live tail still holds 3-6, so the
    // initial plan can use the live overlap for the entire suffix.
    for (block, settled) in later.by_ref().take(3) {
        append_live(&mut writer, &activations, block, settled).await?;
    }
    assert_buffered_settled_state(&env, network, 2, 4, 6).await?;

    let store = hold_first_segment(&env).await?;
    let config = PostgresReaderConfig {
        blob_store: Arc::clone(&store) as Arc<dyn SegmentBlobStore>,
        ..env.reader_config(network, false)
    };
    let (_reader, snap, _) = PostgresCanonicalReader::open(config).await?;

    store.armed.store(true, Ordering::SeqCst);
    let page = read_page_links(&snap, shape);
    tokio::pin!(page);
    tokio::select! {
        early = &mut page => return Err(eyre!("page finished before the first segment was held: {early:?}")),
        started = tokio::time::timeout(Duration::from_secs(5), store.started.notified()) => started?,
    }
    match change {
        SuffixChange::Seal => {
            for (block, settled) in later {
                append_live(&mut writer, &activations, block, settled).await?;
            }
        }
        SuffixChange::ReplaceTip => {
            let fork = build_synthetic_block(6, 9, ids[4].hash, false)?;
            writer
                .commit_live_replacement(
                    BlockHeight::new(6),
                    vec![(fork, Vec::new())],
                    &activations,
                    UnixTimestampMillis::new(1_700_000_002_000),
                )
                .await?;
        }
    }
    store.release.add_permits(1);
    let page = page.await;
    match change {
        SuffixChange::Seal => {
            assert_eq!(writer.sealed_tip_height(), BlockHeight::new(8));
            assert_eq!(
                env.count_query("SELECT COUNT(*) FROM {schema}.live_tail_block WHERE height < 6")
                    .await?,
                0,
                "the writer must prune the live rows the page planned to read"
            );
            assert_eq!(page?, pinned);
        }
        SuffixChange::ReplaceTip => assert_tip_replaced(&page, snap.chain_epoch().id.value()),
    }
    env.cleanup().await
}

fn assert_tip_replaced(
    page: &Result<Vec<zinder_store::EncodedCompactBlockLink>>,
    expected_epoch: u64,
) {
    assert!(
        matches!(
            page.as_ref().err().and_then(|error| error.downcast_ref::<PostgresStoreError>()),
            Some(PostgresStoreError::SnapshotInvalidated {
                epoch_id,
                reason: zinder_postgres::PostgresSnapshotInvalidation::TipReplaced { pinned_height },
            }) if *epoch_id == expected_epoch && *pinned_height == BlockHeight::new(6)
        ),
        "{page:?}"
    );
}

async fn hold_first_segment(env: &PostgresTestEnv) -> Result<Arc<HeldSegmentRead>> {
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let digest: Vec<u8> = client
        .query_one(
            &format!(
                "SELECT shielded_content_sha256 FROM {}.settled_segment_catalog \
                 WHERE start_height = 1",
                env.schema_name
            ),
            &[],
        )
        .await?
        .get(0);
    driver.abort();
    Ok(Arc::new(HeldSegmentRead {
        inner: Arc::clone(&env.blob_store),
        held: SegmentBlobKey::from_sha256(digest.as_slice().try_into()?),
        armed: AtomicBool::new(false),
        started: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    }))
}

fn compact_link(block: &CompactBlock) -> zinder_store::EncodedCompactBlockLink {
    zinder_store::EncodedCompactBlockLink {
        height: block.height(),
        block_hash: block.block_hash(),
        previous_block_hash: block.previous_block_hash(),
    }
}

async fn read_page_links(
    snap: &zinder_postgres::PostgresCanonicalSnapshot,
    shape: PageShape,
) -> Result<Vec<zinder_store::EncodedCompactBlockLink>> {
    if let PageShape::Decoded(max_bytes) = shape {
        let blocks = snap
            .compact_blocks_in_range_up_to(heights(1, 6), HeightOrder::Ascending, max_bytes)
            .await?;
        return Ok(blocks.iter().map(compact_link).collect());
    }
    let request = EncodedCompactBlockRangeRequest {
        max_bytes: PAGE_BYTES,
        ..encoded_range_request(6, HeightOrder::Ascending)
    };
    let page = snap
        .encoded_compact_block_range_up_to(request, None)
        .await?
        .ok_or_else(|| eyre!("missing encoded page"))?;
    assert_eq!(page.covered, request.range);
    assert_eq!(page.block_count, 6);
    let EncodedCompactBlockPayload::Blocks(blocks) = page.payload else {
        return Err(eyre!("expected individual encoded blocks"));
    };
    let links = blocks
        .into_iter()
        .map(|block| {
            let decoded = decode_projected_block_nullifiers(&block.payload())?;
            Ok(zinder_store::EncodedCompactBlockLink {
                height: decoded.height,
                block_hash: decoded.block_hash,
                previous_block_hash: decoded.previous_block_hash,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(links.first(), Some(&page.first_link));
    assert_eq!(links.last(), Some(&page.last_link));
    Ok(links)
}

/// Appends `block` above the writer's tip with `settled` as its settled tip.
async fn append_live(
    writer: &mut PostgresCanonicalWriter,
    activations: &NetworkUpgradeActivations,
    block: CanonicalBuildBlock,
    settled: BlockId,
) -> Result<()> {
    let created_at = 1_700_000_001_000 + u64::from(block.facts.block_header.height.value());
    writer
        .commit_live_append(
            LiveAppendCommit {
                block,
                subtree_roots: Vec::new(),
                settled_tip: settled,
                created_at: UnixTimestampMillis::new(created_at),
            },
            activations,
        )
        .await?;
    Ok(())
}

const fn heights(start: u32, end: u32) -> BlockHeightRange {
    BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end))
}

/// Delegates to a real blob store but refuses reads of the segments whose
/// bit is set in `refused`, numbered in `keys` order.
#[derive(Debug)]
struct SegmentReadRefusal {
    inner: Arc<dyn SegmentBlobStore>,
    keys: Vec<SegmentBlobKey>,
    refused: AtomicUsize,
}

#[async_trait::async_trait]
impl SegmentBlobStore for SegmentReadRefusal {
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
        let refused = self.refused.load(Ordering::SeqCst);
        if let Some(position) = self.keys.iter().position(|candidate| *candidate == key)
            && refused & (1 << position) != 0
        {
            return Err(SegmentBlobError::Transport {
                operation: "GET",
                reason: format!("segment {position} must not be read"),
                retryable: false,
            });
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

/// Delegates to a real blob store, but holds the first read of `held` after
/// `armed` is set until the test releases it.
#[derive(Debug)]
struct HeldSegmentRead {
    inner: Arc<dyn SegmentBlobStore>,
    held: SegmentBlobKey,
    armed: AtomicBool,
    started: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

#[async_trait::async_trait]
impl SegmentBlobStore for HeldSegmentRead {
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
        if key == self.held && self.armed.swap(false, Ordering::SeqCst) {
            self.started.notify_one();
            let _permit = self.release.acquire().await;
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
        block.compact_block = CompactBlock::new(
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
        include_pq_transparent: false,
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
    if let Some(standby_url) = standby_database_url()? {
        replica_admission::verify_lagging_replica(&env, &standby_url).await?;
        replica_admission::verify_standby_reorg_window_raise(&env, &standby_url).await?;
        replica_admission::verify_standby_reorg_halt(&standby_url).await?;
    }
    env.cleanup().await
}

/// The standby in `ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL`, or `None`
/// when the variable is unset. A set but empty value is an error, so a run
/// that meant to name a standby cannot skip its checks.
fn standby_database_url() -> Result<Option<String>> {
    match std::env::var("ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL") {
        Ok(url) if url.trim().is_empty() => Err(eyre!(
            "ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL is set but empty"
        )),
        Ok(url) => Ok(Some(url)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error @ std::env::VarError::NotUnicode(_)) => Err(error.into()),
    }
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn incompatible_canonical_schemas_are_refused_before_ddl_or_lease_acquisition() -> Result<()>
{
    let env = PostgresTestEnv::setup("schema_version").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let _writer = rebuild_catalog_fixture(&env, 4, 21, 2, CURSOR_AUTH_KEY).await?;
    // A version mismatch must win over missing tables, including the ones
    // the writer could otherwise create before it takes the lease.
    env.execute_sql("DROP TABLE {schema}.canonical_writer_reorg_halt, {schema}.writer_freshness")
        .await?;
    let current = zinder_postgres::CANONICAL_SCHEMA_FORMAT_VERSION;
    for version in (4..=current + 1).rev().filter(|v| *v != current) {
        env.execute_sql(&format!(
            "UPDATE {{schema}}.store_metadata SET schema_version = {version}"
        ))
        .await?;
        if version == 5 {
            env.execute_sql("ALTER TABLE {schema}.canonical_writer_fence DROP COLUMN instance_id")
                .await?;
        }
        let mismatch = format!("unsupported schema_version {version}");
        assert!(matches!(
            probe_ready_store(&env.read_pool_config(), network).await,
            Err(PostgresStoreError::AdmissionRefused { reason })
                if reason.contains(&format!("schema_version {version} != "))
        ));
        assert!(matches!(
            PostgresCanonicalReader::open(env.reader_config(network, false)).await,
            Err(PostgresStoreError::AdmissionRefused { reason })
                if reason == format!("{mismatch} != {current}")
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
            Err(PostgresStoreError::AdmissionRefused { reason }) if reason == mismatch
        ));
        let build = rebuild_catalog_fixture(&env, 4, 21, 2, CURSOR_AUTH_KEY).await;
        assert!(matches!(
            build.err().and_then(|error| error.downcast::<PostgresStoreError>().ok()),
            Some(PostgresStoreError::AdmissionRefused { reason }) if reason == mismatch
        ));
        assert_eq!(
            env.count_query(
                "SELECT COUNT(*) FROM {schema}.canonical_writer_fence
                 WHERE owner_id = 'catalog-rebuild' AND lease_term = 1",
            )
            .await?,
            1,
        );
    }
    assert_eq!(
        env.count_query(
            "SELECT COUNT(*) FROM information_schema.tables
             WHERE table_schema = '{schema}'
             AND table_name IN ('writer_freshness', 'canonical_writer_reorg_halt')",
        )
        .await?,
        0,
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

/// A reader retained across a same-schema rebuild reads no writer
/// attestation from the rebuilt store.
///
/// Revisions count from 1 in each store, so the rebuilt store reports the
/// revision the retained reader's store held, for a different table. The
/// attestation read is bound to the reader's store generation, and the
/// rebuilt store's attestation carries its own table's fingerprint.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_retained_reader_reads_no_attestation_from_a_store_rebuilt_at_the_same_revision()
-> Result<()> {
    let env = PostgresTestEnv::setup("freshness_rebuild").await?;
    let config = env.reader_config(Network::ZcashRegtest, false);
    let original = sample_regtest_upgrade_activations();
    let mut entries = original.activations().to_vec();
    let last = entries
        .last_mut()
        .filter(|upgrade| upgrade.activation_height > BlockHeight::new(4))
        .ok_or_else(|| eyre!("the last upgrade must activate above the tip"))?;
    last.activation_height = BlockHeight::new(last.activation_height.value() + 1);
    let rebuilt_table = NetworkUpgradeActivations::new(original.network(), entries)?;
    let current = zinder_core::ChainFreshness::observed(
        zinder_core::ChainFreshnessState::Current,
        std::time::SystemTime::now(),
        Duration::ZERO,
        None,
        zinder_core::UpstreamHeights::default(),
    );

    let writer = rebuild_catalog(
        &env,
        CatalogRebuild {
            tip: 4,
            salt: 21,
            segment_blocks: 2,
            cursor_auth_key: CURSOR_AUTH_KEY,
            activations: &original,
        },
    )
    .await?;
    let (reader, _, _) = PostgresCanonicalReader::open(config.clone()).await?;
    let retained = reader.mempool_reader();
    assert!(
        writer
            .writer_freshness_publisher()
            .publish(&current, Duration::ZERO)
            .await?
    );
    let held = retained
        .writer_attestation()
        .await?
        .ok_or_else(|| eyre!("the original writer's attestation was not read"))?;
    drop(writer);

    let rebuilt = rebuild_catalog(
        &env,
        CatalogRebuild {
            tip: 4,
            salt: 21,
            segment_blocks: 2,
            cursor_auth_key: CURSOR_AUTH_KEY,
            activations: &rebuilt_table,
        },
    )
    .await?;
    assert!(
        rebuilt
            .writer_freshness_publisher()
            .publish(&current, Duration::ZERO)
            .await?
    );
    let (fresh, _, _) = PostgresCanonicalReader::open(config).await?;
    let rebuilt_attestation = fresh
        .mempool_reader()
        .writer_attestation()
        .await?
        .ok_or_else(|| eyre!("the rebuilt writer's attestation was not read"))?;
    assert_eq!(
        rebuilt_attestation.network_upgrade_schedule_revision,
        held.network_upgrade_schedule_revision
    );
    assert_ne!(
        rebuilt_attestation.network_upgrade_schedule_fingerprint,
        held.network_upgrade_schedule_fingerprint
    );
    assert!(
        !matches!(retained.writer_attestation().await, Ok(Some(_))),
        "the retained reader read the rebuilt store's attestation"
    );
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
        PostgresMempoolTransactionLookup::Pending { .. }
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
    rebuild_catalog(
        env,
        CatalogRebuild {
            tip,
            salt,
            segment_blocks,
            cursor_auth_key,
            activations: &sample_regtest_upgrade_activations(),
        },
    )
    .await
}

/// How [`rebuild_catalog`] rebuilds the store.
struct CatalogRebuild<'a> {
    tip: u32,
    salt: u8,
    segment_blocks: u32,
    cursor_auth_key: [u8; 32],
    /// The schedule the rebuilt store admits.
    activations: &'a NetworkUpgradeActivations,
}

/// Rebuilds the store as [`rebuild_catalog_fixture`] does, admitting
/// `rebuild.activations` as its schedule.
async fn rebuild_catalog(
    env: &PostgresTestEnv,
    rebuild: CatalogRebuild<'_>,
) -> Result<PostgresCanonicalWriter> {
    let CatalogRebuild {
        tip,
        salt,
        segment_blocks,
        cursor_auth_key,
        activations,
    } = rebuild;
    if env.count_query(
        "SELECT COUNT(*) FROM pg_catalog.pg_class WHERE oid = to_regclass('{schema}.store_metadata')",
    ).await? != 0 {
        env.count_query(
            "WITH demoted AS (UPDATE {schema}.store_metadata SET ready = FALSE RETURNING id)
             SELECT COUNT(*) FROM demoted",
        ).await?;
    }
    let blocks = build_synthetic_chain(activations.network(), tip, salt, false)?;
    let last = blocks.last().ok_or_else(|| eyre!("missing fixture tip"))?;
    let tip = BlockId::new(
        last.facts.block_header.height,
        last.facts.block_header.block_hash,
    );
    let plan = CanonicalStoreBuildPlan::complete(
        activations,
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
            activations,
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
