#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

use std::{collections::BTreeMap, num::NonZeroU32, path::Path, sync::Arc, time::Duration};

use async_trait::async_trait;
use eyre::{Result, eyre};
use serde_json::Value;
use tempfile::{TempDir, tempdir};
use zebra_chain::{
    block::Block,
    serialization::{ZcashDeserialize, ZcashSerialize},
    transaction::{self, Transaction},
};
use zinder_bench::{
    capture::measure_fixture_blocks,
    compact_block_range_output::{CompactBlockRangeOutputEvidence, compact_block_range_output},
    fixture::{
        FIXTURE_CONTRACT_IDENTITY, FIXTURE_FORMAT_VERSION, FixtureManifest, FixtureNodeSource,
        SubtreeRootSet, read_segment_blocks, write_segment,
    },
    postgres::{
        PostgresConfig, RangeStreamingConfig,
        database::{close_postgres, connect_postgres},
        loader::{
            BulkStreamConfig, PendingSealTransition, SealLayout, StreamingPrepareState,
            TipCommitPayload, WriterFenceHandle, acquire_post_finalize_writer_term,
            execute_streaming_bulk_load, persist_sealed_tail_transition, persist_tip_block_in_txn,
            prepare_block_range_from_source,
        },
        reader::{
            ReaderConnectionMode, ValidationExpectations, validate_persisted_state_read_only,
        },
        run_postgres_benchmark,
        schema::{BENCHMARK_LEASE_DURATION_MS, MAX_SETTLED_SEGMENT_BYTES},
        segment_blob_store::{LocalSegmentBlobStore, SegmentBlobKey, SegmentBlobStore},
        segment_builder::PreparedSettledBlock,
        tip_follow::{TipAdvanceTarget, TipFollowParameters, TipFollowState},
        vacuum_build_and_renew_writer_term,
        wallet_projection::ProvisionalWalletProjection,
        wallet_tables::decode_output_spends,
    },
    range_streaming::{RANGE_STREAMING_WARM_CACHE_TREATMENT, RangeStreamingSummary},
    report::{
        BenchmarkReport, FixtureSummary, PostgresReportInputs, PostgresRuntimeEvidence,
        PostgresStreamingBaselineInput, build_postgres_storage_report,
    },
    rss::peak_rss,
};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, CommitmentTreeAccumulator, CommitmentTreeCheckpoint,
    CommitmentTreeFrontiers, Network, NetworkUpgradeActivations, ShieldedProtocol,
    SubtreeRootIndex, SubtreeRootRange, UnixTimestampMillis, wire::encode_zinder_native_chain_name,
};
use zinder_ingest::{
    CanonicalConstructionConfig, CommitmentTreeSizes, RawBlobPolicy, load_fresh_canonical,
    position_canonical_block, prepare_canonical_block,
};
use zinder_source::{
    NodeCapabilities, NodeSource, NodeStorageMode, SourceBlock, SourceChainSegment,
    SourceChainSegmentLimits, SourceError, SourceSubtreeRoots,
};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
    RocksDbCanonicalBuilder, RocksDbCanonicalStore, RocksDbResourceBudget,
};
use zinder_testkit::{
    P2pkhSpendArgs, TRANSPARENT_BROADCAST_TEST_SEED, TransparentTestKey,
    ZIP317_FEE_ONE_IN_ONE_OUT_ZATS, postgres::drop_test_schema, recompute_block_merkle_root,
    sample_regtest_upgrade_activations,
};

use crate::common::regtest_activation_records;

mod attach;
mod seal_and_reorg;

const DATABASE_URL_ENV: &str = "ZINDER_TEST_POSTGRES_DATABASE_URL";
/// Default PostgreSQL WAL segment size, which the CI servers keep.
const WAL_SEGMENT_BYTES: u64 = 16 * 1024 * 1024;
const READER_DATABASE_URL_ENV: &str = "ZINDER_TEST_POSTGRES_READER_DATABASE_URL";
const POOLER_ADMIN_DATABASE_URL_ENV: &str = "ZINDER_TEST_POSTGRES_POOLER_ADMIN_DATABASE_URL";

/// The pooler admin console URL of a pooled run, which confirms that its
/// readers connect through `PgBouncer`.
fn pooler_admin_url(reader_url: Option<&String>) -> Option<String> {
    reader_url.and_then(|_| std::env::var(POOLER_ADMIN_DATABASE_URL_ENV).ok())
}

/// Drops the schemas an earlier run against the same database left behind,
/// because the benchmark refuses to build into an existing schema.
pub(super) async fn drop_leftover_schemas(database_url: &str, schemas: &[&str]) -> Result<()> {
    let admin = connect_postgres(database_url, "dropping leftover test schemas").await?;
    for schema in schemas {
        drop_test_schema(&admin.client, schema).await?;
    }
    close_postgres(admin).await?;
    Ok(())
}

const REGTEST_BLOCK_1: &str =
    include_str!("../../../zinder-ingest/tests/fixtures/z3-regtest-block-1.json");
/// Mainnet block whose transaction at index 3 is a fully shielded Sapling
/// transfer: one spend, two outputs, and no transparent inputs.
const SAPLING_TRANSFER_BLOCK: &str = include_str!(
    "../../../zinder-ingest/tests/fixtures/zcash-mainnet-sapling-spend-block-419202.json"
);
const SAPLING_TRANSFER_INDEX: usize = 3;
/// Offset of the first spend's nullifier in that version 4 transaction.
///
/// The header, version group, empty transparent counts, lock time, expiry,
/// value balance, spend count, and the spend's value commitment and anchor
/// come before it.
const SAPLING_TRANSFER_NULLIFIER_OFFSET: usize = 4 + 4 + 1 + 1 + 4 + 4 + 8 + 1 + 32 + 32;
const SERIALIZED_HEADER_PARENT_OFFSET: usize = 4;
const SERIALIZED_HEADER_PARENT_END: usize = SERIALIZED_HEADER_PARENT_OFFSET + 32;
const COINBASE_HEIGHT_OPCODE_OFFSET: usize = 1_534;
const SPEND_OUTPUT_VALUE_ZATS: u64 = 12_345;
const SPEND_TARGET_HEIGHT: u32 = 120;

fn write_postgres_regtest_fixture(block_count: u32) -> Result<TempDir> {
    let ordered_blocks = regtest_chain_blocks(block_count, &[4, 9])?;
    let fixture_dir = tempdir()?;
    let activations = sample_regtest_upgrade_activations();
    write_fixture_dir(fixture_dir.path(), &ordered_blocks, &activations)?;
    Ok(fixture_dir)
}

/// Builds a linked synthetic Regtest chain from height 1; each block in
/// `spend_heights` also spends the coinbase of the block below it.
pub(super) fn regtest_chain_blocks(
    block_count: u32,
    spend_heights: &[u32],
) -> Result<Vec<SourceBlock>> {
    regtest_chain_blocks_with_sapling_transfers(block_count, spend_heights, &[])
}

/// Builds the chain [`regtest_chain_blocks`] builds; each block in
/// `sapling_heights` also carries its own copy of the Mainnet Sapling
/// transfer, adding two Sapling note commitments.
pub(super) fn regtest_chain_blocks_with_sapling_transfers(
    block_count: u32,
    spend_heights: &[u32],
    sapling_heights: &[u32],
) -> Result<Vec<SourceBlock>> {
    let fixture: Value = serde_json::from_str(REGTEST_BLOCK_1)?;
    let raw_block_bytes = hex::decode(
        fixture
            .get("raw_block_hex")
            .and_then(Value::as_str)
            .ok_or_else(|| eyre!("fixture raw_block_hex must be a string"))?,
    )?;
    let mut parent_hash = Network::ZcashRegtest.genesis_hash();
    let mut blocks_by_height = BTreeMap::new();
    let mut ordered_blocks = Vec::with_capacity(usize::try_from(block_count)?);

    for height_num in 1..=block_count {
        let mut block_bytes = raw_block_bytes.clone();
        block_bytes[SERIALIZED_HEADER_PARENT_OFFSET..SERIALIZED_HEADER_PARENT_END]
            .copy_from_slice(&parent_hash.as_bytes());
        block_bytes[COINBASE_HEIGHT_OPCODE_OFFSET] =
            0x50_u8.saturating_add(u8::try_from(height_num)?);
        if spend_heights.contains(&height_num) {
            let below = blocks_by_height
                .get(&BlockHeight::new(height_num - 1))
                .ok_or_else(|| eyre!("missing prior block for coinbase spend"))?;
            block_bytes = with_coinbase_spends(&block_bytes, below)?;
        }
        if sapling_heights.contains(&height_num) {
            block_bytes = with_sapling_transfer(&block_bytes, height_num)?;
        }
        let height = BlockHeight::new(height_num);
        let block = SourceBlock::from_raw_block_bytes(
            Network::ZcashRegtest,
            height,
            recompute_block_merkle_root(&block_bytes)?,
        )?;
        parent_hash = block.hash;
        blocks_by_height.insert(height, block.clone());
        ordered_blocks.push(block);
    }
    Ok(ordered_blocks)
}

fn with_coinbase_spends(block_bytes: &[u8], below: &SourceBlock) -> Result<Vec<u8>> {
    let coinbase = Block::zcash_deserialize(below.raw_block_bytes.as_slice())?
        .transactions
        .first()
        .ok_or_else(|| eyre!("a block must hold a coinbase"))?
        .hash();
    let spend = p2pkh_spend(
        coinbase,
        SPEND_OUTPUT_VALUE_ZATS + ZIP317_FEE_ONE_IN_ONE_OUT_ZATS,
    )?;
    let descendant = p2pkh_spend(spend.hash(), SPEND_OUTPUT_VALUE_ZATS)?;
    let mut block = Block::zcash_deserialize(block_bytes)?;
    block
        .transactions
        .extend([Arc::new(spend), Arc::new(descendant)]);
    Ok(block.zcash_serialize_to_vec()?)
}

/// Appends a copy of the Mainnet Sapling transfer whose nullifier is tagged
/// with `height`, so every copy has its own transaction ID and nullifier.
fn with_sapling_transfer(block_bytes: &[u8], height: u32) -> Result<Vec<u8>> {
    let fixture: Value = serde_json::from_str(SAPLING_TRANSFER_BLOCK)?;
    let source_block = Block::zcash_deserialize(
        hex::decode(
            fixture
                .get("raw_block_hex")
                .and_then(Value::as_str)
                .ok_or_else(|| eyre!("Sapling fixture raw_block_hex must be a string"))?,
        )?
        .as_slice(),
    )?;
    let transfer = source_block
        .transactions
        .get(SAPLING_TRANSFER_INDEX)
        .ok_or_else(|| eyre!("Sapling fixture lacks its shielded transfer"))?;
    let mut transfer_bytes = transfer.zcash_serialize_to_vec()?;
    let tag = transfer_bytes
        .get_mut(SAPLING_TRANSFER_NULLIFIER_OFFSET..SAPLING_TRANSFER_NULLIFIER_OFFSET + 4)
        .ok_or_else(|| eyre!("Sapling transfer is shorter than its first nullifier"))?;
    tag.copy_from_slice(&height.to_le_bytes());
    let tagged = Transaction::zcash_deserialize(transfer_bytes.as_slice())?;
    let mut block = Block::zcash_deserialize(block_bytes)?;
    block.transactions.push(Arc::new(tagged));
    Ok(block.zcash_serialize_to_vec()?)
}

fn p2pkh_spend(spent: transaction::Hash, spent_value_zats: u64) -> Result<Transaction> {
    let key = TransparentTestKey::from_seed(&TRANSPARENT_BROADCAST_TEST_SEED)?;
    let recipient = key.scratch_recipient_address(1);
    let bytes = key.build_p2pkh_spend(&P2pkhSpendArgs {
        coinbase_txid_be: spent.0,
        coinbase_vout: 0,
        coinbase_value_zats: spent_value_zats,
        recipient: &recipient,
        target_height: SPEND_TARGET_HEIGHT,
    })?;
    Ok(Transaction::zcash_deserialize(bytes.as_slice())?)
}

pub(super) fn write_fixture_dir(
    directory: &Path,
    blocks: &[SourceBlock],
    activations: &NetworkUpgradeActivations,
) -> Result<()> {
    write_fixture_dir_with_subtree_roots(directory, blocks, activations, SubtreeRootSet::default())
}

pub(super) fn write_fixture_dir_with_subtree_roots(
    directory: &Path,
    blocks: &[SourceBlock],
    activations: &NetworkUpgradeActivations,
    subtree_roots: SubtreeRootSet,
) -> Result<()> {
    let first = blocks.first().ok_or_else(|| eyre!("empty blocks"))?;
    let last = blocks.last().ok_or_else(|| eyre!("empty blocks"))?;
    let descriptor = write_segment(directory, 0, blocks)?;
    let measurements = measure_fixture_blocks(blocks, activations)?;
    FixtureManifest {
        contract_identity: FIXTURE_CONTRACT_IDENTITY.to_owned(),
        fixture_format_version: FIXTURE_FORMAT_VERSION,
        network: encode_zinder_native_chain_name(Network::ZcashRegtest).to_owned(),
        from_height: first.height.value(),
        to_height: last.height.value(),
        block_count: u32::try_from(blocks.len())?,
        workload_density: measurements.workload_density,
        canonical_artifact_schema_version: zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION.value(),
        canonical_block_facts_digest_evidence: measurements
            .canonical_block_facts_digest_evidence()?,
        tip_hash_hex: hex::encode(last.hash.as_bytes()),
        network_upgrade_activations: regtest_activation_records(),
        segments: vec![descriptor],
        subtree_roots,
    }
    .write(directory)?;
    Ok(())
}

#[derive(Clone)]
struct CompleteFixtureRocksDbSource {
    fixture_source: FixtureNodeSource,
    tip_checkpoint: CommitmentTreeCheckpoint,
}

#[async_trait]
impl NodeSource for CompleteFixtureRocksDbSource {
    async fn fetch_storage_mode(&self) -> Result<NodeStorageMode, SourceError> {
        self.fixture_source.fetch_storage_mode().await
    }

    fn capabilities(&self) -> NodeCapabilities {
        self.fixture_source.capabilities()
    }

    async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
        self.fixture_source.fetch_block_at(height).await
    }

    async fn fetch_chain_segment(
        &self,
        limits: SourceChainSegmentLimits,
    ) -> Result<SourceChainSegment, SourceError> {
        self.fixture_source.fetch_chain_segment(limits).await
    }

    async fn fetch_chain_checkpoint(
        &self,
        height: BlockHeight,
        _network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        if height == self.tip_checkpoint.block_id.height {
            return Ok(self.tip_checkpoint.clone());
        }
        Err(SourceError::BlockUnavailable {
            height,
            reason: "complete fixture source only provides the build-tip checkpoint".to_owned(),
        })
    }

    async fn tip_id(&self) -> Result<BlockId, SourceError> {
        self.fixture_source.tip_id().await
    }

    async fn fetch_subtree_roots(
        &self,
        protocol: ShieldedProtocol,
        start_index: SubtreeRootIndex,
        max_entries: NonZeroU32,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        self.fixture_source
            .fetch_subtree_roots(protocol, start_index, max_entries)
            .await
    }

    async fn fetch_subtree_root_range(
        &self,
        range: SubtreeRootRange,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        self.fixture_source.fetch_subtree_root_range(range).await
    }
}

fn load_fixture_blocks_and_tip_checkpoint(
    fixture_path: &Path,
    manifest: &FixtureManifest,
    activations: &NetworkUpgradeActivations,
) -> Result<(Vec<SourceBlock>, CommitmentTreeCheckpoint)> {
    let network = manifest.network_typed()?;
    let mut accumulator = CommitmentTreeAccumulator::from_validated_frontiers(
        BlockHeight::new(0),
        &CommitmentTreeFrontiers::default(),
        activations,
    )?;
    let mut running_sizes = CommitmentTreeSizes::default();
    let mut all_blocks = Vec::with_capacity(manifest.block_count as usize);
    for descriptor in &manifest.segments {
        for block in read_segment_blocks(fixture_path, descriptor, network)? {
            let prepared = prepare_canonical_block(&block, activations, RawBlobPolicy::None)?;
            let positioned = position_canonical_block(prepared, &mut running_sizes)?;
            let mut sapling = Vec::new();
            let mut orchard = Vec::new();
            let mut ironwood = Vec::new();
            for tx in positioned.compact_block.transactions() {
                sapling.extend(
                    tx.data
                        .sapling_outputs
                        .iter()
                        .map(|output| output.commitment),
                );
                orchard.extend(
                    tx.data
                        .orchard_actions
                        .iter()
                        .map(|action| action.commitment),
                );
                ironwood.extend(
                    tx.data
                        .ironwood_actions
                        .iter()
                        .map(|action| action.commitment),
                );
            }
            accumulator.append_block_commitments(block.height, &sapling, &orchard, &ironwood)?;
            all_blocks.push(block);
        }
    }
    let last_block = all_blocks.last().ok_or_else(|| eyre!("empty fixture"))?;
    let tip_checkpoint = CommitmentTreeCheckpoint::new(
        BlockId::new(last_block.height, last_block.hash),
        last_block.block_time_seconds,
        accumulator.validated_frontiers()?,
    );
    Ok((all_blocks, tip_checkpoint))
}

async fn build_and_reopen_rocksdb_fixture_digest(fixture_path: &Path) -> Result<String> {
    const REORG_DEPTH: u32 = 4;

    let manifest = FixtureManifest::read(fixture_path)?;
    let activations = manifest.activations_typed()?;
    let (all_blocks, tip_checkpoint) =
        load_fixture_blocks_and_tip_checkpoint(fixture_path, &manifest, &activations)?;
    let first_block = all_blocks.first().ok_or_else(|| eyre!("empty fixture"))?;
    let last_block = all_blocks.last().ok_or_else(|| eyre!("empty fixture"))?;
    let settled_height = last_block.height.value().saturating_sub(REORG_DEPTH);
    let settled_block = all_blocks
        .iter()
        .find(|block| block.height.value() == settled_height)
        .ok_or_else(|| eyre!("missing settled block at height {settled_height}"))?;
    let source = CompleteFixtureRocksDbSource {
        fixture_source: FixtureNodeSource::open(fixture_path, &manifest)?,
        tip_checkpoint,
    };

    let rocksdb_store_parent = tempdir()?;
    let rocksdb_path = rocksdb_store_parent.path().join("rocksdb-oracle");
    let reorg_policy = CanonicalReorgPolicy::new(REORG_DEPTH)?;
    let build_plan = CanonicalStoreBuildPlan::complete(
        &activations,
        first_block.block_time_seconds.saturating_sub(1),
        manifest.tip_id()?,
        RawBlobRetention::None,
        reorg_policy,
    )?;
    let builder = RocksDbCanonicalBuilder::create_fresh(
        &rocksdb_path,
        build_plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let construction = CanonicalConstructionConfig::for_local_tests(
        Duration::from_secs(10),
        Arc::new(activations.clone()),
    );
    let built = load_fresh_canonical(builder, &source, &construction).await?;
    let validated = built.builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        BlockId::new(settled_block.height, settled_block.hash),
        UnixTimestampMillis::now(),
    ))?;
    let canonical = validated.publish_baseline(publication)?;
    drop(canonical);

    let reopened = RocksDbCanonicalStore::open_ready(
        &rocksdb_path,
        &activations,
        RawBlobRetention::None,
        reorg_policy,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    Ok(hex::encode(
        reopened.ready_evidence().visible_sequence_digest,
    ))
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn postgres_matches_rocksdb_digest_and_rejects_schema_reuse() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let reader_url = std::env::var(READER_DATABASE_URL_ENV).ok();
    let reader_mode = if reader_url.is_some() {
        ReaderConnectionMode::PgbouncerTransaction
    } else {
        ReaderConnectionMode::Direct
    };

    let fixture_dir = write_postgres_regtest_fixture(12)?;
    let fixture_digest_hex = FixtureManifest::read(fixture_dir.path())?
        .canonical_block_facts_digest_evidence
        .sequence_digest_sha256;
    let rocksdb_digest_hex = build_and_reopen_rocksdb_fixture_digest(fixture_dir.path()).await?;
    assert_eq!(rocksdb_digest_hex, fixture_digest_hex);

    let schema_name = "zinder_bench_seg_compact".to_owned();
    drop_leftover_schemas(&database_url, &[schema_name.as_str()]).await?;
    let config = PostgresConfig {
        fixture_directory: fixture_dir.path().to_path_buf(),
        database_url: database_url.clone(),
        pooler_admin_database_url: pooler_admin_url(reader_url.as_ref()),
        reader_database_url: reader_url.clone(),
        schema_name: schema_name.clone(),
        segment_blob_directory: fixture_dir.path().join("segment-blobs"),
        reader_mode,
        full_blocks: false,
        max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
        settled_segment_blocks: 3,
        live_tail_max_blocks: 3,
        tip_follow_blocks: Some(6),
        concurrent_readers: 4,
        mempool_churn_txs_per_block: 4,
        min_commit_samples_per_phase: 3,
        range_streaming: None,
        block_prepare_concurrency: NonZeroU32::MIN,
        attach: None,
        phase_log: None,
        uncontended_database_url: None,
    };

    let run_started = UnixTimestampMillis::now().value();
    let seg_run = run_postgres_benchmark(config.clone()).await?;
    let run_completed = UnixTimestampMillis::now().value();

    assert_compact_postgres_run(&seg_run, &rocksdb_digest_hex);
    verify_compact_report_and_schema_reuse(CompactVerificationContext {
        fixture_path: fixture_dir.path(),
        config,
        seg_run,
        run_started,
        run_completed,
    })
    .await
}

struct CompactVerificationContext<'a> {
    fixture_path: &'a Path,
    config: PostgresConfig,
    seg_run: zinder_bench::postgres::PostgresRunReport,
    run_started: u64,
    run_completed: u64,
}

fn assert_compact_postgres_run(
    seg_run: &zinder_bench::postgres::PostgresRunReport,
    rocksdb_digest_hex: &str,
) {
    assert_eq!(seg_run.persisted_sequence_digest_hex, rocksdb_digest_hex);
    assert_eq!(seg_run.total_block_count, 12);
    assert_eq!(seg_run.bulk_block_count, 6);
    assert_eq!(seg_run.tip_follow_block_count, 6);
    assert_eq!(
        seg_run.settled_blocks_verified + seg_run.live_tail_blocks_verified,
        12
    );
    assert!(seg_run.tip_follow.tail_seal_transitions >= 1);
    assert!(seg_run.tip_follow.mempool_admits > 0);
    assert!(seg_run.tip_follow.mempool_evictions > 0);
    assert_eq!(seg_run.reader_workload.ready_workers, 4);
    assert_eq!(seg_run.reader_workload.overlapping_workers, 4);
    assert!(seg_run.reader_workload.completed_transactions >= 4);
    assert!(seg_run.reader_workload.per_reader_blocks_per_second_mean > 0.0);
    assert!(seg_run.reader_workload.per_reader_bytes_per_second_mean > 0.0);
    assert!(seg_run.footprint.live_tail_rows <= 3);
    assert!(seg_run.footprint.settled_shielded_segments >= 2);
    assert!(seg_run.footprint.settled_supplement_segments >= 2);
    assert_eq!(seg_run.footprint.settled_raw_block_segments, 0);
    assert!(seg_run.footprint.wallet_storage_bytes > 0);
    assert!(seg_run.footprint.bulk_wal_bytes > 0);
    assert!(seg_run.footprint.tip_follow_wal_bytes > 0);
    assert!(seg_run.timings.schema_create_seconds > 0.0);
    assert!(seg_run.timings.tip_prepare_seconds >= 0.0);
    assert!(seg_run.timings.wallet_projection_seconds >= 0.0);
    assert_eq!(
        seg_run.footprint.total_storage_bytes,
        seg_run.footprint.canonical_storage_bytes + seg_run.footprint.wallet_storage_bytes
    );
    assert!(seg_run.preparation.commitment_tree_hashing);
    assert_eq!(seg_run.preparation.timers.blocks, 12);
    assert_eq!(
        seg_run.footprint.total_storage_bytes_with_recovery_wal,
        seg_run
            .footprint
            .recovery_wal_bytes
            .map(|wal| seg_run.footprint.total_storage_bytes + wal)
    );
    // Recovery WAL counts whole segments, never the recycled ones `pg_wal` keeps.
    assert!(
        seg_run
            .footprint
            .recovery_wal_bytes
            .is_some_and(|wal| wal > 0 && wal % WAL_SEGMENT_BYTES == 0)
    );
    assert!(seg_run.timings.wallet_copy_seconds <= seg_run.timings.bulk_copy_seconds);
    assert!(seg_run.timings.wallet_finalize_seconds <= seg_run.timings.finalize_seconds);
}

async fn verify_compact_report_and_schema_reuse(ctx: CompactVerificationContext<'_>) -> Result<()> {
    let manifest = FixtureManifest::read(ctx.fixture_path)?;
    let fixture_summary = FixtureSummary::try_from(&manifest)?;
    let report = build_postgres_storage_report(
        fixture_summary,
        PostgresReportInputs {
            run: ctx.seg_run,
            baseline: None,
            streaming_baseline: None,
            construction_stage_metrics: Vec::new(),
            pooler_settings: None,
            runtime_evidence: PostgresRuntimeEvidence {
                database_image_reference: None,
                pooler_image_reference: None,
                client_cpu_limit_cores: None,
                client_memory_limit_bytes: None,
                database_cpu_limit_cores: None,
                database_memory_limit_bytes: None,
                pooler_cpu_limit_cores: None,
                pooler_memory_limit_bytes: None,
            },
            benchmark_client_peak_rss: peak_rss(),
            software_revision: None,
            trial_id: None,
            fixture_cache_policy: None,
            run_started_at_unix_millis: ctx.run_started,
            run_completed_at_unix_millis: ctx.run_completed,
            runner_id: None,
            runner_host: None,
            cpu_limit_cores: None,
            memory_limit_bytes: None,
            storage_class: None,
            image_reference: None,
        },
    );
    report.validate()?;
    assert_report_validator_accepts(&report)?;
    let seg_report = report
        .postgres_storage()
        .ok_or_else(|| eyre!("expected postgres report variant"))?;
    assert_eq!(
        seg_report
            .adr0004_gate_evaluation
            .tip_commit_latency_under_2s,
        Some(true)
    );
    if ctx.config.pooler_admin_database_url.is_some() {
        let contended_clients = seg_report
            .pooled_reader_clients
            .and_then(|clients| clients.contended_phase);
        assert!(contended_clients >= Some(u64::from(ctx.config.concurrent_readers)));
    }

    let database_url = ctx.config.database_url.clone();
    let reader_url = ctx.config.reader_database_url.clone();
    let blob_store = LocalSegmentBlobStore::open(&ctx.config.segment_blob_directory)?;
    verify_corrupt_segment_blob_rejected(&ctx.config, seg_report, &blob_store).await?;
    verify_tampered_live_segment_kind_rejected(
        (&database_url, &ctx.config.schema_name),
        seg_report,
        &blob_store,
    )
    .await?;

    let Some(reuse_err) = run_postgres_benchmark(ctx.config).await.err() else {
        return Err(eyre!("existing schema must reject rerun"));
    };
    let reuse_msg = reuse_err.to_string();
    assert!(reuse_msg.contains("already exists"));
    assert!(!reuse_msg.contains(database_url.as_str()));
    if let Some(ref r_url) = reader_url {
        assert!(!reuse_msg.contains(r_url.as_str()));
    }
    Ok(())
}

/// Expectations that pass validation of the schema as it stands, built from
/// its persisted row counts and the report.
async fn persisted_expectations(
    client: &tokio_postgres::Client,
    schema_name: &str,
    seg_report: &zinder_bench::report::PostgresStorageReport,
) -> Result<ValidationExpectations> {
    let counts = client
        .query_one(
            &format!(
                "SELECT
                    (SELECT COUNT(*)::BIGINT FROM {schema_name}.transaction_location),
                    (SELECT COUNT(*)::BIGINT FROM {schema_name}.block_header),
                    (SELECT COUNT(*)::BIGINT FROM {schema_name}.tree_state_checkpoint),
                    (SELECT COUNT(*)::BIGINT FROM {schema_name}.subtree_root),
                    (SELECT COUNT(*)::BIGINT FROM {schema_name}.wallet_unspent_output),
                    (SELECT COALESCE(SUM(octet_length(spends) / 40), 0)::BIGINT
                     FROM {schema_name}.wallet_tx_spends),
                    (SELECT COALESCE(SUM(entry_count), 0)::BIGINT
                     FROM {schema_name}.wallet_address_tx_chunk)
                      + (SELECT COUNT(*)::BIGINT FROM {schema_name}.wallet_live_address_tx)"
            ),
            &[],
        )
        .await?;
    let count = |column: usize| u64::try_from(counts.get::<_, i64>(column));
    let tip_hash = zinder_core::wire::decode_internal_block_hash(
        hex::decode(&seg_report.validation.tip_hash_hex)?.as_slice(),
    )?;
    Ok(ValidationExpectations {
        schema_name: schema_name.to_owned(),
        network: zinder_core::Network::ZcashRegtest,
        full_blocks: seg_report.configuration.full_blocks,
        max_segment_bytes: seg_report.configuration.max_segment_bytes,
        live_tail_max_blocks: seg_report.configuration.live_tail_max_blocks,
        expected_first_height: BlockHeight::new(seg_report.validation.first_height),
        expected_tip_height: BlockHeight::new(seg_report.validation.tip_height),
        expected_tip_hash: tip_hash,
        expected_sequence_digest_hex: seg_report.validation.persisted_sequence_digest_hex.clone(),
        expected_transaction_location_rows: count(0)?,
        expected_block_header_rows: count(1)?,
        expected_tree_state_checkpoint_rows: count(2)?,
        expected_subtree_root_rows: count(3)?,
        expected_unspent_outputs: count(4)?,
        expected_spent_outputs: count(5)?,
        expected_address_tx_entries: count(6)?,
    })
}

/// A settled segment blob that is damaged in place or missing fails
/// validation, and the restored blob validates again.
async fn verify_corrupt_segment_blob_rejected(
    config: &PostgresConfig,
    seg_report: &zinder_bench::report::PostgresStorageReport,
    blob_store: &LocalSegmentBlobStore,
) -> Result<()> {
    let schema_name = config.schema_name.as_str();
    let conn = connect_postgres(&config.database_url, "corrupting a segment blob").await?;
    let expectations = persisted_expectations(&conn.client, schema_name, seg_report).await?;
    let pinned = conn
        .client
        .query_one(
            &format!(
                "SELECT content_sha256 FROM {schema_name}.canonical_settled_segment
                 WHERE segment_kind = 'supplement' ORDER BY start_height LIMIT 1"
            ),
            &[],
        )
        .await?;
    let key = SegmentBlobKey::from_sha256(pinned.get::<_, &[u8]>(0).try_into()?);
    let blob_path = blob_store.blob_path(key);
    let original = std::fs::read(&blob_path)?;
    validate_persisted_state_read_only(&conn.client, &expectations, blob_store).await?;

    let mut damaged = original.clone();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 0x01;
    std::fs::write(&blob_path, &damaged)?;
    let corrupt = validate_persisted_state_read_only(&conn.client, &expectations, blob_store)
        .await
        .err();
    std::fs::remove_file(&blob_path)?;
    let missing = validate_persisted_state_read_only(&conn.client, &expectations, blob_store)
        .await
        .err();
    std::fs::write(&blob_path, &original)?;
    let restored =
        validate_persisted_state_read_only(&conn.client, &expectations, blob_store).await;
    close_postgres(conn).await?;

    let corrupt = corrupt.ok_or_else(|| eyre!("a corrupt segment blob must fail validation"))?;
    assert!(corrupt.to_string().contains("corrupt"), "{corrupt}");
    let missing = missing.ok_or_else(|| eyre!("a missing segment blob must fail validation"))?;
    assert!(missing.to_string().contains("is missing"), "{missing}");
    restored?;
    Ok(())
}

async fn verify_tampered_live_segment_kind_rejected(
    (database_url, schema_name): (&str, &str),
    seg_report: &zinder_bench::report::PostgresStorageReport,
    blob_store: &dyn SegmentBlobStore,
) -> Result<()> {
    let conn = connect_postgres(
        database_url,
        "tampering live transaction_location segment_kind",
    )
    .await?;
    let expectations = persisted_expectations(&conn.client, schema_name, seg_report).await?;
    let updated = conn
        .client
        .execute(
            &format!(
                "UPDATE {schema_name}.transaction_location SET segment_kind = 1 WHERE segment_kind = 0"
            ),
            &[],
        )
        .await?;
    assert!(updated > 0, "expected live tail transaction_location rows");
    assert_wallet_utxo_spent_and_live_counts(&conn.client, schema_name).await?;
    assert_checkpoints_carry_frontiers(&conn.client, schema_name).await?;
    let err = validate_persisted_state_read_only(&conn.client, &expectations, blob_store)
        .await
        .err();
    close_postgres(conn).await?;
    let err = err.ok_or_else(|| eyre!("tampered live segment_kind must be rejected"))?;
    assert!(
        err.to_string()
            .contains("transaction_location segment_kind mismatch"),
        "unexpected error: {err}"
    );
    Ok(())
}

/// Every tree-state checkpoint stores the Sapling frontier, and every
/// tip-followed block carries a checkpoint, as the `RocksDB` tip path does.
async fn assert_checkpoints_carry_frontiers(
    client: &tokio_postgres::Client,
    schema_name: &str,
) -> Result<()> {
    let row = client
        .query_one(
            &format!(
                "SELECT
                    COUNT(*)::BIGINT,
                    COUNT(*) FILTER (WHERE sapling_frontier IS NOT NULL)::BIGINT,
                    COUNT(*) FILTER (WHERE height > 6)::BIGINT
                 FROM {schema_name}.tree_state_checkpoint"
            ),
            &[],
        )
        .await?;
    let checkpoints = row.get::<_, i64>(0);
    assert!(checkpoints > 0, "expected tree-state checkpoints");
    assert_eq!(row.get::<_, i64>(1), checkpoints);
    assert_eq!(
        row.get::<_, i64>(2),
        6,
        "every tip-followed block checkpoints"
    );
    Ok(())
}

async fn assert_wallet_utxo_spent_and_live_counts(
    client: &tokio_postgres::Client,
    schema_name: &str,
) -> Result<()> {
    let spend_rows = client
        .query(
            &format!("SELECT spends FROM {schema_name}.wallet_tx_spends"),
            &[],
        )
        .await?;
    let mut spends_at = BTreeMap::<u32, usize>::new();
    for row in spend_rows {
        for spend in decode_output_spends(row.get(0))? {
            *spends_at.entry(spend.spending_height).or_default() += 1;
        }
    }
    assert!(
        spends_at.get(&4).copied().unwrap_or(0) >= 2,
        "expected bulk-staged spends at height 4: {spends_at:?}"
    );
    assert!(
        spends_at.get(&9).copied().unwrap_or(0) >= 2,
        "expected tip-follow spends at height 9: {spends_at:?}"
    );
    let unspent: i64 = client
        .query_one(
            &format!("SELECT COUNT(*)::BIGINT FROM {schema_name}.wallet_unspent_output"),
            &[],
        )
        .await?
        .get(0);
    assert!(unspent > 0, "expected live unspent outputs");
    Ok(())
}

/// Positions every fixture block once and returns the output evidence a
/// correct engine must stream for `range`.
async fn fixture_compact_block_oracle(
    fixture_path: &Path,
    range: BlockHeightRange,
) -> Result<CompactBlockRangeOutputEvidence> {
    let manifest = FixtureManifest::read(fixture_path)?;
    let source = FixtureNodeSource::open(fixture_path, &manifest)?;
    let mut prepare_state = StreamingPrepareState::new(
        manifest.activations_typed()?,
        false,
        BlockHeight::new(manifest.from_height),
    );
    let prepared = prepare_block_range_from_source(
        &source,
        &mut prepare_state,
        manifest.from_height,
        manifest.to_height,
    )
    .await?;
    let blocks: Vec<_> = prepared
        .into_iter()
        .filter(|block| block.height >= range.start && block.height <= range.end)
        .map(|block| block.compact_block)
        .collect();
    let count = u32::try_from(blocks.len())?;
    Ok(compact_block_range_output(&blocks, range, count)?)
}

/// Passes a report the Rust code produced through the campaign script's
/// `--report` contract, so the Rust and `jq` contracts cannot drift.
pub(super) fn assert_report_validator_accepts(report: &BenchmarkReport) -> Result<()> {
    let report_file = tempfile::NamedTempFile::new()?;
    serde_json::to_writer(report_file.as_file(), report)?;
    let validator = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/validate-storage-benchmark-campaign.sh");
    let output = std::process::Command::new("bash")
        .arg(validator)
        .arg("--report")
        .arg(report_file.path())
        .output()?;
    if !output.status.success() {
        return Err(eyre!(
            "the report validator rejected a produced report: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(())
}

/// Report inputs carrying no provenance, resource partition, or baseline.
pub(super) fn bare_report_inputs(
    run: zinder_bench::postgres::PostgresRunReport,
) -> PostgresReportInputs {
    PostgresReportInputs {
        run,
        baseline: None,
        streaming_baseline: None,
        construction_stage_metrics: Vec::new(),
        pooler_settings: None,
        runtime_evidence: PostgresRuntimeEvidence {
            database_image_reference: None,
            pooler_image_reference: None,
            client_cpu_limit_cores: None,
            client_memory_limit_bytes: None,
            database_cpu_limit_cores: None,
            database_memory_limit_bytes: None,
            pooler_cpu_limit_cores: None,
            pooler_memory_limit_bytes: None,
        },
        benchmark_client_peak_rss: peak_rss(),
        software_revision: None,
        trial_id: None,
        fixture_cache_policy: None,
        run_started_at_unix_millis: UnixTimestampMillis::now().value(),
        run_completed_at_unix_millis: UnixTimestampMillis::now().value(),
        runner_id: None,
        runner_host: None,
        cpu_limit_cores: None,
        memory_limit_bytes: None,
        storage_class: None,
        image_reference: None,
    }
}

/// A warm `RocksDB` baseline over the same range that streamed half as fast.
fn half_rate_streaming_baseline(
    fixture_summary: &FixtureSummary,
    streamed: &RangeStreamingSummary,
    oracle: CompactBlockRangeOutputEvidence,
) -> PostgresStreamingBaselineInput {
    PostgresStreamingBaselineInput {
        fixture_manifest_sha256: fixture_summary.digest_sha256.clone(),
        full_blocks: false,
        start_height: streamed.start_height,
        end_height: streamed.end_height,
        reader_count: streamed.reader_count,
        chunk_blocks: streamed.chunk_blocks,
        per_reader_blocks_per_second_mean: streamed.per_reader_blocks_per_second_mean / 2.0,
        page_cache_eviction: "not-requested".to_owned(),
        per_reader_bytes_per_second_mean: streamed.per_reader_bytes_per_second_mean / 2.0,
        output_block_count: oracle.block_count,
        output_digest_sha256: oracle.digest_sha256,
        cache_treatment: RANGE_STREAMING_WARM_CACHE_TREATMENT.to_owned(),
        cpu_limit_cores: None,
        memory_limit_bytes: None,
        report_sha256: "66".repeat(32),
    }
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn postgres_streams_a_contiguous_range_matching_the_fixture_oracle() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let reader_url = std::env::var(READER_DATABASE_URL_ENV).ok();
    let reader_mode = if reader_url.is_some() {
        ReaderConnectionMode::PgbouncerTransaction
    } else {
        ReaderConnectionMode::Direct
    };
    let fixture_dir = write_postgres_regtest_fixture(12)?;
    let schema = "zinder_bench_seg_stream";
    drop_leftover_schemas(&database_url, &[schema]).await?;
    let run = run_postgres_benchmark(PostgresConfig {
        fixture_directory: fixture_dir.path().to_path_buf(),
        database_url,
        pooler_admin_database_url: pooler_admin_url(reader_url.as_ref()),
        reader_database_url: reader_url,
        schema_name: schema.to_owned(),
        segment_blob_directory: fixture_dir.path().join("segment-blobs"),
        reader_mode,
        full_blocks: false,
        max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
        settled_segment_blocks: 3,
        live_tail_max_blocks: 3,
        tip_follow_blocks: Some(0),
        concurrent_readers: 0,
        mempool_churn_txs_per_block: 0,
        min_commit_samples_per_phase: 1,
        range_streaming: Some(RangeStreamingConfig {
            start_height: BlockHeight::new(2),
            reader_count: NonZeroU32::new(3).ok_or_else(|| eyre!("three readers"))?,
            chunk_blocks: NonZeroU32::new(4).ok_or_else(|| eyre!("four-block chunks"))?,
            pre_read: true,
        }),
        block_prepare_concurrency: NonZeroU32::MIN,
        attach: None,
        phase_log: None,
        uncontended_database_url: None,
    })
    .await?;
    assert!(
        run.writer_state_released.is_some(),
        "the run must release its writer session before streaming"
    );
    let streamed = run
        .range_streaming
        .clone()
        .ok_or_else(|| eyre!("streaming summary must be present"))?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(12));
    let oracle = fixture_compact_block_oracle(fixture_dir.path(), range).await?;
    assert_eq!(streamed.output, oracle);
    assert_eq!(streamed.readers.len(), 3);
    assert!(
        streamed
            .readers
            .iter()
            .all(|reader| reader.fetched_bytes > 0)
    );
    assert_eq!(streamed.chunk_latencies_ms.sample_count, 9);

    let manifest = FixtureManifest::read(fixture_dir.path())?;
    let fixture_summary = FixtureSummary::try_from(&manifest)?;
    let mut inputs = bare_report_inputs(run);
    inputs.streaming_baseline = Some(half_rate_streaming_baseline(
        &fixture_summary,
        &streamed,
        oracle,
    ));
    let report = build_postgres_storage_report(fixture_summary, inputs);
    report.validate()?;
    assert_report_validator_accepts(&report)?;
    let gate = &report
        .postgres_storage()
        .ok_or_else(|| eyre!("expected postgres report variant"))?
        .adr0004_gate_evaluation;
    assert_eq!(gate.streaming_output_digest_matches_rocksdb, Some(true));
    assert_eq!(gate.streaming_throughput_gate_passed, Some(true));
    assert!(
        gate.streaming_throughput_ratio_vs_rocksdb
            .is_some_and(|ratio| (ratio - 2.0).abs() < 1e-9)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn postgres_refuses_a_direct_reader_url_labelled_pooled() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let Ok(admin_url) = std::env::var(POOLER_ADMIN_DATABASE_URL_ENV) else {
        return Ok(());
    };
    let fixture_dir = write_postgres_regtest_fixture(8)?;
    let refused = run_postgres_benchmark(PostgresConfig {
        fixture_directory: fixture_dir.path().to_path_buf(),
        reader_database_url: Some(database_url.clone()),
        database_url,
        pooler_admin_database_url: Some(admin_url),
        schema_name: "zinder_bench_seg_mislabelled".to_owned(),
        segment_blob_directory: fixture_dir.path().join("segment-blobs"),
        reader_mode: ReaderConnectionMode::PgbouncerTransaction,
        full_blocks: false,
        max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
        settled_segment_blocks: 3,
        live_tail_max_blocks: 3,
        tip_follow_blocks: Some(4),
        concurrent_readers: 2,
        mempool_churn_txs_per_block: 2,
        min_commit_samples_per_phase: 2,
        range_streaming: None,
        block_prepare_concurrency: NonZeroU32::MIN,
        attach: None,
        phase_log: None,
        uncontended_database_url: None,
    })
    .await
    .err()
    .ok_or_else(|| eyre!("a direct reader URL labelled pooled must be refused"))?;
    assert!(
        refused
            .to_string()
            .contains("does not go through the pooler"),
        "{refused}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn postgres_full_blocks_verifies_raw_block_segments() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let fixture_dir = write_postgres_regtest_fixture(10)?;
    let schema = "zinder_bench_seg_full";
    drop_leftover_schemas(&database_url, &[schema]).await?;

    let run_report = run_postgres_benchmark(PostgresConfig {
        fixture_directory: fixture_dir.path().to_path_buf(),
        database_url,
        reader_database_url: None,
        pooler_admin_database_url: None,
        schema_name: schema.to_owned(),
        segment_blob_directory: fixture_dir.path().join("segment-blobs"),
        reader_mode: ReaderConnectionMode::Direct,
        full_blocks: true,
        max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
        settled_segment_blocks: 3,
        live_tail_max_blocks: 2,
        tip_follow_blocks: Some(4),
        concurrent_readers: 2,
        mempool_churn_txs_per_block: 2,
        min_commit_samples_per_phase: 2,
        range_streaming: None,
        block_prepare_concurrency: NonZeroU32::MIN,
        attach: None,
        phase_log: None,
        uncontended_database_url: None,
    })
    .await?;

    assert!(run_report.raw_blocks_verified > 0);
    assert!(run_report.footprint.settled_raw_block_segments >= 1);
    assert!(run_report.footprint.live_tail_rows <= 2);
    assert!(run_report.footprint.max_segment_byte_len <= MAX_SETTLED_SEGMENT_BYTES);

    let manifest = FixtureManifest::read(fixture_dir.path())?;
    let report = build_postgres_storage_report(
        FixtureSummary::try_from(&manifest)?,
        PostgresReportInputs {
            run: run_report,
            baseline: None,
            streaming_baseline: None,
            construction_stage_metrics: Vec::new(),
            pooler_settings: None,
            runtime_evidence: PostgresRuntimeEvidence {
                database_image_reference: None,
                pooler_image_reference: None,
                client_cpu_limit_cores: None,
                client_memory_limit_bytes: None,
                database_cpu_limit_cores: None,
                database_memory_limit_bytes: None,
                pooler_cpu_limit_cores: None,
                pooler_memory_limit_bytes: None,
            },
            benchmark_client_peak_rss: peak_rss(),
            software_revision: None,
            trial_id: None,
            fixture_cache_policy: None,
            run_started_at_unix_millis: UnixTimestampMillis::now().value(),
            run_completed_at_unix_millis: UnixTimestampMillis::now().value(),
            runner_id: None,
            runner_host: None,
            cpu_limit_cores: None,
            memory_limit_bytes: None,
            storage_class: None,
            image_reference: None,
        },
    );
    report.validate()?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn postgres_renews_lease_after_long_build_and_fences_settlement() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let fixture_dir = write_postgres_regtest_fixture(10)?;
    let manifest = FixtureManifest::read(fixture_dir.path())?;
    let manifest_sha256 = manifest.digest_sha256()?;
    let source = FixtureNodeSource::open(fixture_dir.path(), &manifest)?;
    let schema = "zinder_bench_seg_fence";
    drop_leftover_schemas(&database_url, &[schema]).await?;
    let blob_store = LocalSegmentBlobStore::open_shared(&fixture_dir.path().join("segment-blobs"))?;

    let mut conn = connect_postgres(&database_url, "connect fence regression test").await?;
    let mut wallet_projection = ProvisionalWalletProjection::new();
    let mut bulk = execute_streaming_bulk_load(
        &mut conn.client,
        &source,
        &BulkStreamConfig {
            manifest: &manifest,
            manifest_sha256: &manifest_sha256,
            schema_name: schema,
            full_blocks: false,
            max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
            settled_segment_blocks: 3,
            live_tail_max_blocks: 3,
            bulk_block_count: 6,
            seed_lease_duration_ms: 1,
            post_finalize_lease_duration_ms: BENCHMARK_LEASE_DURATION_MS,
            segment_blob_store: Arc::clone(&blob_store),
        },
        StreamingPrepareState::new(
            manifest.activations_typed()?,
            false,
            BlockHeight::new(manifest.from_height),
        ),
        &mut wallet_projection,
    )
    .await?;
    assert_eq!(bulk.writer_epoch, 2);
    assert!(
        wallet_projection.live_utxo_count() < wallet_projection.utxo_count(),
        "bulk load must evict spent height-4 outputs from the in-memory live UTXO map"
    );
    assert_eq!(wallet_projection.pending_spent_utxo_count(), 0);
    assert_eq!(wallet_projection.pending_address_tx_count(), 0);

    assert_initial_segment_kind_classification(&conn.client, schema).await?;
    let fence = WriterFenceHandle {
        writer_epoch: bulk.writer_epoch,
        lease_duration_ms: BENCHMARK_LEASE_DURATION_MS,
    };
    let tail_for_seal_test = bulk.initial_tail[..2].to_vec();
    let mut tip_state = TipFollowState::new(
        regtest_tip_follow_parameters(schema, fence, &blob_store),
        std::mem::take(&mut bulk.initial_tail),
        bulk.initial_max_segment_bytes,
    );
    let mut target = TipAdvanceTarget {
        source: &source,
        prepare_state: &mut bulk.prepare_state,
        wallet_projection: &mut wallet_projection,
    };
    let phase = tip_state
        .advance_height_range(&mut conn.client, &mut target, Some((7, 8)))
        .await?;
    assert_commits_timed_by_height(&phase, &[7, 8]);

    verify_expired_tip_rejection(&mut conn.client, schema, fence, &mut target).await?;
    verify_settlement_fence_rejections(
        &mut conn.client,
        schema,
        fence,
        (&tail_for_seal_test, &blob_store),
    )
    .await?;
    close_postgres(conn).await?;
    Ok(())
}

/// Tip following with the layout of [`regtest_seal_layout`] and one
/// synthetic mempool transaction per block.
fn regtest_tip_follow_parameters(
    schema: &str,
    fence: WriterFenceHandle,
    blob_store: &Arc<dyn SegmentBlobStore>,
) -> TipFollowParameters {
    TipFollowParameters {
        network: Network::ZcashRegtest,
        schema_name: schema.to_owned(),
        fence,
        full_blocks: false,
        max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
        settled_segment_blocks: 3,
        live_tail_max_blocks: 3,
        mempool_churn_txs_per_block: 1,
        segment_blob_store: Arc::clone(blob_store),
    }
}

/// The settled segment layout the Regtest fence and seal tests use.
const fn regtest_seal_layout(full_blocks: bool) -> SealLayout {
    SealLayout {
        network: Network::ZcashRegtest,
        settled_segment_blocks: 3,
        full_blocks,
        max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
    }
}

/// A direct build run of `fixture` that follows no tip blocks.
fn direct_build_config(fixture: &Path, database_url: String, schema: &str) -> PostgresConfig {
    PostgresConfig {
        fixture_directory: fixture.to_path_buf(),
        database_url,
        reader_database_url: None,
        pooler_admin_database_url: None,
        schema_name: schema.to_owned(),
        segment_blob_directory: fixture.join("segment-blobs"),
        reader_mode: ReaderConnectionMode::Direct,
        full_blocks: false,
        max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
        settled_segment_blocks: 3,
        live_tail_max_blocks: 3,
        tip_follow_blocks: Some(0),
        concurrent_readers: 0,
        mempool_churn_txs_per_block: 0,
        min_commit_samples_per_phase: 1,
        range_streaming: None,
        block_prepare_concurrency: NonZeroU32::MIN,
        attach: None,
        phase_log: None,
        uncontended_database_url: None,
    }
}

/// `url` with its user and password replaced, or `None` when it names none.
fn with_role(url: &str, user: &str, password: &str) -> Option<String> {
    let host_start = url.find("://")? + 3;
    let at = host_start + url[host_start..].find('@')?;
    Some(format!(
        "{}{user}:{password}{}",
        &url[..host_start],
        &url[at..]
    ))
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn postgres_refuses_a_role_without_the_measuring_privileges() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let database: tokio_postgres::Config = database_url.parse()?;
    let role = format!(
        "{}_unprivileged",
        database.get_dbname().unwrap_or("zinder_bench")
    );
    let password = "zinder_bench_unprivileged_local_only";
    let Some(role_url) = with_role(&database_url, &role, password) else {
        return Ok(());
    };
    let admin = connect_postgres(&database_url, "creating an unprivileged role").await?;
    admin
        .client
        .batch_execute(&format!(
            "DROP ROLE IF EXISTS {role}; CREATE ROLE {role} LOGIN PASSWORD '{password}'"
        ))
        .await?;
    let schema = "zinder_bench_seg_unprivileged";
    let fixture_dir = write_postgres_regtest_fixture(10)?;
    let config = direct_build_config(fixture_dir.path(), role_url.clone(), schema);
    let unmonitored = run_postgres_benchmark(config.clone()).await.err();

    admin
        .client
        .batch_execute(&format!("GRANT pg_monitor TO {role}"))
        .await?;
    let replayed = PostgresConfig {
        attach: Some(zinder_bench::postgres::attach::AttachConfig {
            build_fixture_directory: fixture_dir.path().to_path_buf(),
        }),
        tip_follow_blocks: None,
        uncontended_database_url: Some(role_url),
        ..config
    };
    let uncheckpointed = run_postgres_benchmark(replayed).await.err();
    let schema_created: bool = admin
        .client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
            &[&schema],
        )
        .await?
        .get(0);
    admin
        .client
        .batch_execute(&format!("REVOKE pg_monitor FROM {role}; DROP ROLE {role}"))
        .await?;
    close_postgres(admin).await?;

    let unmonitored =
        unmonitored.ok_or_else(|| eyre!("a role without pg_monitor must be refused"))?;
    assert!(
        unmonitored.to_string().contains("pg_monitor"),
        "{unmonitored}"
    );
    let uncheckpointed = uncheckpointed
        .ok_or_else(|| eyre!("a replayed layout without pg_checkpoint must be refused"))?;
    assert!(
        uncheckpointed.to_string().contains("pg_checkpoint"),
        "{uncheckpointed}"
    );
    assert!(!schema_created, "the refused runs must not build anything");
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn postgres_renews_the_writer_term_after_post_build_maintenance() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let fixture_dir = write_postgres_regtest_fixture(10)?;
    let manifest = FixtureManifest::read(fixture_dir.path())?;
    let manifest_sha256 = manifest.digest_sha256()?;
    let source = FixtureNodeSource::open(fixture_dir.path(), &manifest)?;
    let schema = "zinder_bench_seg_maintenance_lease";
    drop_leftover_schemas(&database_url, &[schema]).await?;
    let blob_store = LocalSegmentBlobStore::open_shared(&fixture_dir.path().join("segment-blobs"))?;

    let mut conn = connect_postgres(&database_url, "connect maintenance lease test").await?;
    let mut wallet_projection = ProvisionalWalletProjection::new();
    // The build grants a lease shorter than any maintenance, as a long
    // VACUUM and CHECKPOINT outlast the real 30-second lease.
    let mut bulk = execute_streaming_bulk_load(
        &mut conn.client,
        &source,
        &BulkStreamConfig {
            manifest: &manifest,
            manifest_sha256: &manifest_sha256,
            schema_name: schema,
            full_blocks: false,
            max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
            settled_segment_blocks: 3,
            live_tail_max_blocks: 3,
            bulk_block_count: 6,
            seed_lease_duration_ms: 1,
            post_finalize_lease_duration_ms: 1,
            segment_blob_store: Arc::clone(&blob_store),
        },
        StreamingPrepareState::new(
            manifest.activations_typed()?,
            false,
            BlockHeight::new(manifest.from_height),
        ),
        &mut wallet_projection,
    )
    .await?;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let lease_expired: bool = conn
        .client
        .query_one(
            &format!(
                "SELECT lease_expires_at <= clock_timestamp() FROM {schema}.canonical_writer_fence WHERE singleton"
            ),
            &[],
        )
        .await?
        .get(0);
    assert!(lease_expired, "the build's 1 ms lease must have expired");
    let (_, renewed_epoch) =
        vacuum_build_and_renew_writer_term(&conn.client, schema, bulk.writer_epoch).await?;
    assert_eq!(renewed_epoch, bulk.writer_epoch + 1);

    let mut tip_state = TipFollowState::new(
        regtest_tip_follow_parameters(
            schema,
            WriterFenceHandle {
                writer_epoch: renewed_epoch,
                lease_duration_ms: BENCHMARK_LEASE_DURATION_MS,
            },
            &blob_store,
        ),
        std::mem::take(&mut bulk.initial_tail),
        bulk.initial_max_segment_bytes,
    );
    let mut target = TipAdvanceTarget {
        source: &source,
        prepare_state: &mut bulk.prepare_state,
        wallet_projection: &mut wallet_projection,
    };
    let phase = tip_state
        .advance_height_range(&mut conn.client, &mut target, Some((7, 8)))
        .await?;
    assert_commits_timed_by_height(&phase, &[7, 8]);
    close_postgres(conn).await?;
    Ok(())
}

/// Every commit of the phase appears once, in height order, with operation
/// times that fit inside its total.
fn assert_commits_timed_by_height(
    phase: &zinder_bench::postgres::tip_follow::TipPhaseCommits,
    heights: &[u32],
) {
    assert_eq!(
        phase.latencies_ms.sample_count,
        u64::try_from(heights.len()).unwrap_or(u64::MAX)
    );
    assert_eq!(
        phase
            .commits
            .iter()
            .map(|commit| commit.height)
            .collect::<Vec<_>>(),
        heights
    );
    assert!(phase.commits.iter().all(|commit| {
        commit.block_transaction_ms > 0.0
            && commit.block_transaction_ms <= commit.total_ms
            && commit.seal_write_ms <= commit.block_transaction_ms
    }));
}

async fn assert_initial_segment_kind_classification(
    client: &tokio_postgres::Client,
    schema: &str,
) -> Result<()> {
    let settled_cnt: i64 = client
        .query_one(
            &format!(
                "SELECT COUNT(*)::BIGINT FROM {schema}.transaction_location WHERE block_height <= 3 AND segment_kind = 1"
            ),
            &[],
        )
        .await?
        .get(0);
    let live_cnt: i64 = client
        .query_one(
            &format!(
                "SELECT COUNT(*)::BIGINT FROM {schema}.transaction_location WHERE block_height > 3 AND segment_kind = 0"
            ),
            &[],
        )
        .await?
        .get(0);
    let tail_cnt: i64 = client
        .query_one(
            &format!("SELECT COUNT(*)::BIGINT FROM {schema}.canonical_live_tail"),
            &[],
        )
        .await?
        .get(0);
    assert!(settled_cnt >= 3);
    assert!(live_cnt >= 3);
    assert_eq!(tail_cnt, 3);
    Ok(())
}

async fn verify_expired_tip_rejection(
    client: &mut tokio_postgres::Client,
    schema: &str,
    fence: WriterFenceHandle,
    target: &mut TipAdvanceTarget<'_>,
) -> Result<()> {
    client
        .execute(
            &format!(
                "UPDATE {schema}.canonical_writer_fence SET lease_expires_at = clock_timestamp() - INTERVAL '5 seconds'"
            ),
            &[],
        )
        .await?;

    let prepared_block_9 =
        prepare_block_range_from_source(target.source, target.prepare_state, 9, 9).await?;
    let block_9 = prepared_block_9
        .first()
        .ok_or_else(|| eyre!("expected prepared block 9"))?;
    let staged_wallet = target.wallet_projection.stage_block(&block_9.facts)?;
    let tip_txn = client.transaction().await?;
    let expired_tip = persist_tip_block_in_txn(
        &tip_txn,
        schema,
        &TipCommitPayload {
            fence,
            full_blocks: false,
            block: block_9,
            wallet_delta: &staged_wallet.delta,
            evicted_mempool_txids: &[],
            pending_seal: None,
        },
    )
    .await
    .err()
    .ok_or_else(|| eyre!("expired writer lease must fail tip commit"))?;
    assert!(expired_tip.to_string().contains("lease expired"));
    tip_txn.rollback().await?;
    Ok(())
}

async fn verify_settlement_fence_rejections(
    client: &mut tokio_postgres::Client,
    schema: &str,
    fence: WriterFenceHandle,
    (tail_slice, blob_store): (&[PreparedSettledBlock], &Arc<dyn SegmentBlobStore>),
) -> Result<()> {
    let pending_seal = PendingSealTransition::seal_and_persist(
        regtest_seal_layout(false),
        tail_slice.to_vec(),
        Arc::clone(blob_store),
    )
    .await?;

    let expired_seal = persist_sealed_tail_transition(client, schema, fence, false, &pending_seal)
        .await
        .err()
        .ok_or_else(|| eyre!("expired writer lease must fail settlement"))?;
    assert!(expired_seal.to_string().contains("lease expired"));

    client
        .execute(
            &format!(
                "UPDATE {schema}.canonical_writer_fence SET writer_epoch = $1, writer_id = 'competing-writer', lease_expires_at = clock_timestamp() + INTERVAL '30 seconds'",
            ),
            &[&(fence.writer_epoch + 1)],
        )
        .await?;

    let superseded_seal =
        persist_sealed_tail_transition(client, schema, fence, false, &pending_seal)
            .await
            .err()
            .ok_or_else(|| eyre!("superseded writer_epoch must fail settlement"))?;
    assert!(
        superseded_seal
            .to_string()
            .contains("fenced by another epoch")
    );

    let superseded_term = acquire_post_finalize_writer_term(
        client,
        schema,
        fence.writer_epoch,
        BENCHMARK_LEASE_DURATION_MS,
    )
    .await
    .err()
    .ok_or_else(|| eyre!("superseded writer_epoch must fail term acquisition"))?;
    assert!(superseded_term.to_string().contains("superseded"));
    Ok(())
}
