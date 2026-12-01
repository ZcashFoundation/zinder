//! Attach runs that continue a completed segmented `PostgreSQL` build, and the
//! phase log a run keeps when it fails after the build.

use std::{num::NonZeroU32, path::Path, sync::Arc};

use async_trait::async_trait;
use eyre::{Result, eyre};
use tempfile::{TempDir, tempdir};
use zebra_chain::{block::Block, serialization::ZcashDeserializeInto};
use zinder_bench::{
    canonical_fixture_replay::capture_canonical_fixture_replay_plan,
    fixture::{
        CapturedBlockId, CapturedSubtreeRoot, FixtureManifest, FixtureNodeSource, SubtreeRootSet,
    },
    postgres_segmented::{
        PostgresSegmentedConfig, PostgresSegmentedRunReport, RangeStreamingConfig, TipPhaseLayout,
        attach::{AttachConfig, attach_writer_session},
        database::{close_postgres, connect_postgres},
        loader::{WriterFenceHandle, mark_schema_completed},
        mark_build_report_validated,
        pooler::read_pgbouncer_settings,
        reader::{
            ReaderConnectionMode, ValidationExpectations, validate_persisted_state_read_only,
        },
        run_postgres_segmented_benchmark,
        schema::{BENCHMARK_LEASE_DURATION_MS, MAX_SETTLED_SEGMENT_BYTES},
        segment_blob_store::LocalSegmentBlobStore,
        tip_follow::{TipAdvanceTarget, TipFollowParameters, TipFollowState},
        wallet_tables::decode_output_spends,
    },
    report::{FixtureSummary, build_postgres_segmented_storage_report},
};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, CommitmentTreeCheckpoint, CommitmentTreeFrontier,
    CommitmentTreeFrontiers, Network, NetworkUpgradeActivations, ShieldedProtocol,
};
use zinder_source::{NodeCapabilities, NodeSource, SourceBlock, SourceError};
use zinder_testkit::{frontier_from_note_commitments, sample_regtest_upgrade_activations};

use super::{
    assert_report_validator_accepts, bare_report_inputs, fixture_compact_block_oracle,
    regtest_chain_blocks_with_sapling_transfers, write_fixture_dir_with_subtree_roots,
};

const DATABASE_URL_ENV: &str = "ZINDER_TEST_POSTGRES_DATABASE_URL";
const READER_DATABASE_URL_ENV: &str = "ZINDER_TEST_POSTGRES_READER_DATABASE_URL";
const POOLER_ADMIN_DATABASE_URL_ENV: &str = "ZINDER_TEST_POSTGRES_POOLER_ADMIN_DATABASE_URL";
const BUILD_BLOCKS: usize = 6;
/// Heights that carry a Sapling transfer: one inside the build, so the build
/// stores a nonempty frontier at its tip, and one the attach run appends.
const SAPLING_TRANSFER_HEIGHTS: [u32; 2] = [5, 8];
/// First height an attach run streams; its range ends at the build tip.
const ATTACH_STREAMING_START: BlockHeight = BlockHeight::new(2);

/// Serves the tree-state checkpoints a replay plan captures.
struct CheckpointSource {
    checkpoints: Vec<CommitmentTreeCheckpoint>,
}

#[async_trait]
impl NodeSource for CheckpointSource {
    fn capabilities(&self) -> NodeCapabilities {
        NodeCapabilities::default()
    }

    async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
        Err(SourceError::BlockUnavailable {
            height,
            reason: "checkpoint source serves only tree state".to_owned(),
        })
    }

    async fn fetch_chain_checkpoint(
        &self,
        height: BlockHeight,
        _network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        self.checkpoints
            .iter()
            .find(|checkpoint| checkpoint.block_id.height == height)
            .cloned()
            .ok_or_else(|| SourceError::BlockUnavailable {
                height,
                reason: "checkpoint source has no tree state at this height".to_owned(),
            })
    }

    async fn tip_id(&self) -> Result<BlockId, SourceError> {
        self.checkpoints
            .last()
            .map(|checkpoint| checkpoint.block_id)
            .ok_or_else(|| SourceError::NodeUnavailable {
                reason: "checkpoint source is empty".to_owned(),
            })
    }
}

/// The fixtures and expected trees one attach test runs against.
///
/// A build fixture (heights 1 to 6), a tip fixture (7 to 12) with its replay
/// plan, the whole chain as one fixture for its sequence digest, and the
/// commitment-tree checkpoint after every block from the build tip.
struct AttachFixtures {
    build: TempDir,
    tip: TempDir,
    chain: TempDir,
    checkpoints: Vec<CommitmentTreeCheckpoint>,
}

async fn write_attach_fixtures() -> Result<AttachFixtures> {
    // Height 7 spends the coinbase created at height 6, so the attach run
    // must find that output in the wallet state it reloaded.
    let blocks =
        regtest_chain_blocks_with_sapling_transfers(12, &[4, 7], &SAPLING_TRANSFER_HEIGHTS)?;
    let activations = sample_regtest_upgrade_activations();
    let (build_blocks, tip_blocks) = blocks.split_at(BUILD_BLOCKS);
    let fixtures = AttachFixtures {
        build: tempdir()?,
        tip: tempdir()?,
        chain: tempdir()?,
        checkpoints: checkpoints_from_build_tip(&blocks)?,
    };
    for (directory, fixture_blocks) in [
        (fixtures.build.path(), build_blocks),
        (fixtures.tip.path(), tip_blocks),
        (fixtures.chain.path(), blocks.as_slice()),
    ] {
        write_fixture_dir_with_subtree_roots(
            directory,
            fixture_blocks,
            &activations,
            subtree_roots_before_the_chain(),
        )?;
    }
    let source = CheckpointSource {
        checkpoints: [build_blocks.last(), tip_blocks.last()]
            .into_iter()
            .flatten()
            .filter_map(|block| fixtures.checkpoint_at(block.height))
            .cloned()
            .collect(),
    };
    capture_canonical_fixture_replay_plan(fixtures.tip.path(), &source, &activations).await?;
    Ok(fixtures)
}

/// Every fixture lists every subtree root from index 0, so the build and tip
/// fixtures share this one. It completes below the first fixture block, where
/// the blocks the runs hash derive no roots.
fn subtree_roots_before_the_chain() -> SubtreeRootSet {
    SubtreeRootSet {
        sapling: vec![CapturedSubtreeRoot {
            protocol: ShieldedProtocol::Sapling.rpc_pool_name().to_owned(),
            index: 0,
            root_hash_hex: "5a".repeat(32),
            completing_block: CapturedBlockId {
                height: 0,
                hash_hex: hex::encode(Network::ZcashRegtest.genesis_hash().as_bytes()),
            },
        }],
        ..SubtreeRootSet::default()
    }
}

/// Derives the checkpoint after every block from the build tip.
///
/// Each block's Sapling note commitments, decoded from its raw bytes, append
/// to an empty tree. Only the Sapling transfers add commitments, and the
/// Orchard tree stays empty.
fn checkpoints_from_build_tip(blocks: &[SourceBlock]) -> Result<Vec<CommitmentTreeCheckpoint>> {
    let mut sapling_commitments = Vec::new();
    let mut checkpoints = Vec::new();
    for block in blocks {
        let parsed: Block = block.raw_block_bytes.as_slice().zcash_deserialize_into()?;
        for transaction in &parsed.transactions {
            for commitment in transaction.sapling_note_commitments() {
                sapling_commitments.push(commitment.to_bytes());
            }
        }
        if block.height < BlockHeight::new(u32::try_from(BUILD_BLOCKS)?) {
            continue;
        }
        let frontiers = CommitmentTreeFrontiers::from_validated_parts(
            Some(frontier_from_note_commitments(
                ShieldedProtocol::Sapling,
                &sapling_commitments,
            )?),
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Orchard)),
            None,
        )?;
        checkpoints.push(CommitmentTreeCheckpoint::new(
            BlockId::new(block.height, block.hash),
            block.block_time_seconds,
            frontiers,
        ));
    }
    Ok(checkpoints)
}

impl AttachFixtures {
    fn checkpoint_at(&self, height: BlockHeight) -> Option<&CommitmentTreeCheckpoint> {
        self.checkpoints
            .iter()
            .find(|checkpoint| checkpoint.block_id.height == height)
    }
}

fn segmented_config(
    fixture: &Path,
    database_url: &str,
    schema_name: &str,
    phase_log: &Path,
) -> PostgresSegmentedConfig {
    PostgresSegmentedConfig {
        fixture_directory: fixture.to_path_buf(),
        database_url: database_url.to_owned(),
        reader_database_url: None,
        pooler_admin_database_url: None,
        schema_name: schema_name.to_owned(),
        // Every run of one test shares its log directory, so an attach run
        // reads the blobs its build sealed.
        segment_blob_directory: phase_log.with_file_name("segment-blobs"),
        reader_mode: ReaderConnectionMode::Direct,
        full_blocks: false,
        max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
        settled_segment_blocks: 2,
        live_tail_max_blocks: 3,
        tip_follow_blocks: Some(0),
        concurrent_readers: 0,
        mempool_churn_txs_per_block: 0,
        min_commit_samples_per_phase: 1,
        range_streaming: None,
        block_prepare_concurrency: NonZeroU32::MIN,
        attach: None,
        phase_log: Some(phase_log.to_path_buf()),
        uncontended_database_url: None,
    }
}

fn attach_config(
    fixtures: &AttachFixtures,
    database_url: &str,
    schema_name: &str,
    phase_log: &Path,
) -> PostgresSegmentedConfig {
    let reader_url = std::env::var(READER_DATABASE_URL_ENV).ok();
    PostgresSegmentedConfig {
        reader_mode: if reader_url.is_some() {
            ReaderConnectionMode::PgbouncerTransaction
        } else {
            ReaderConnectionMode::Direct
        },
        pooler_admin_database_url: reader_url
            .as_ref()
            .and_then(|_| std::env::var(POOLER_ADMIN_DATABASE_URL_ENV).ok()),
        reader_database_url: reader_url,
        tip_follow_blocks: None,
        concurrent_readers: 4,
        mempool_churn_txs_per_block: 4,
        range_streaming: Some(RangeStreamingConfig {
            start_height: ATTACH_STREAMING_START,
            reader_count: NonZeroU32::MIN.saturating_add(1),
            chunk_blocks: NonZeroU32::MIN.saturating_add(1),
            pre_read: true,
        }),
        attach: Some(AttachConfig {
            build_fixture_directory: fixtures.build.path().to_path_buf(),
        }),
        ..segmented_config(fixtures.tip.path(), database_url, schema_name, phase_log)
    }
}

fn logged_phases(path: &Path) -> Result<Vec<String>> {
    std::fs::read_to_string(path)?
        .lines()
        .map(|line| {
            let entry: serde_json::Value = serde_json::from_str(line)?;
            entry
                .get("phase")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| eyre!("phase log line lacks a phase"))
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn attach_continues_a_completed_build_without_rebuilding() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let fixtures = write_attach_fixtures().await?;
    let logs = tempdir()?;
    let schema = "zinder_bench_seg_attach";

    let build_log = logs.path().join("build.phases.jsonl");
    let build = run_postgres_segmented_benchmark(segmented_config(
        fixtures.build.path(),
        &database_url,
        schema,
        &build_log,
    ))
    .await?;
    assert_eq!(
        logged_phases(&build_log)?,
        ["build", "footprint", "fresh_validation"]
    );
    assert_build_tables_frozen(&build, &database_url, schema).await?;

    // The CLI marks a build validated only once its report validates; until
    // then no attach run may continue it.
    let unfinished = run_postgres_segmented_benchmark(attach_config(
        &fixtures,
        &database_url,
        schema,
        &logs.path().join("unfinished.phases.jsonl"),
    ))
    .await
    .err()
    .ok_or_else(|| eyre!("an attach run must refuse a build that was not marked completed"))?;
    assert!(
        unfinished.to_string().contains("not a completed build"),
        "unexpected error: {unfinished}"
    );
    mark_build_report_validated(&database_url, schema).await?;

    refuse_attach_to_a_different_build(&fixtures, &database_url, schema, logs.path()).await?;

    let attach_log = logs.path().join("attach.phases.jsonl");
    let attached = run_postgres_segmented_benchmark(attach_config(
        &fixtures,
        &database_url,
        schema,
        &attach_log,
    ))
    .await?;
    assert_attached_run(&attached, &fixtures, &attach_log)?;
    assert!(build.build_recorded_at_unix_micros > 0);
    assert_eq!(
        attached.build_recorded_at_unix_micros,
        build.build_recorded_at_unix_micros
    );
    let streamed = attached
        .range_streaming
        .as_ref()
        .ok_or_else(|| eyre!("an attach run with a streaming start height must stream"))?;
    let build_range = BlockHeightRange::inclusive(
        ATTACH_STREAMING_START,
        BlockHeight::new(u32::try_from(BUILD_BLOCKS)?),
    );
    assert_eq!(
        streamed.output,
        fixture_compact_block_oracle(fixtures.chain.path(), build_range).await?
    );
    assert_reloaded_output_was_spent(&database_url, schema).await?;
    assert_persisted_frontiers_match(&fixtures, &database_url, schema).await?;

    let reused = run_postgres_segmented_benchmark(attach_config(
        &fixtures,
        &database_url,
        schema,
        &logs.path().join("reused.phases.jsonl"),
    ))
    .await
    .err()
    .ok_or_else(|| eyre!("an attach run must refuse a build another attach run continued"))?;
    assert!(
        reused
            .to_string()
            .contains("differs from the build fixture tip"),
        "unexpected error: {reused}"
    );
    assert_pooler_settings_read().await
}

/// `url` with its database name replaced by `database`.
fn with_database(url: &str, database: &str) -> Result<String> {
    let (base, query) = url
        .split_once('?')
        .map_or((url, None), |(base, query)| (base, Some(query)));
    let host_start = base
        .find("://")
        .ok_or_else(|| eyre!("expected a postgresql:// URL"))?
        + 3;
    let path_start = base[host_start..]
        .find('/')
        .map_or(base.len(), |offset| host_start + offset);
    let mut replaced = format!("{}/{database}", &base[..path_start]);
    if let Some(query) = query {
        replaced.push('?');
        replaced.push_str(query);
    }
    Ok(replaced)
}

/// Creates `copies` of `source` after closing every session on it.
async fn copy_database(admin_url: &str, source: &str, copies: &[&str]) -> Result<()> {
    let admin = connect_postgres(admin_url, "connecting to copy the build").await?;
    admin
        .client
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE datname = $1 AND pid <> pg_backend_pid()",
            &[&source],
        )
        .await?;
    for copy in copies {
        admin
            .client
            .batch_execute(&format!("DROP DATABASE IF EXISTS {copy} WITH (FORCE)"))
            .await?;
        admin
            .client
            .batch_execute(&format!("CREATE DATABASE {copy} TEMPLATE {source}"))
            .await?;
    }
    close_postgres(admin).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn attach_replays_the_tip_on_two_copies_of_one_build() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let config: tokio_postgres::Config = database_url.parse()?;
    let prefix = config.get_dbname().unwrap_or("zinder_bench").to_owned();
    let (source, uncontended, contended) = (
        format!("{prefix}_replay_build"),
        format!("{prefix}_replay_uncontended"),
        format!("{prefix}_replay_contended"),
    );
    copy_database(&database_url, "template0", &[source.as_str()]).await?;
    let fixtures = write_attach_fixtures().await?;
    let logs = tempdir()?;
    let schema = "zinder_bench_seg_replay";
    let source_url = with_database(&database_url, &source)?;
    run_postgres_segmented_benchmark(segmented_config(
        fixtures.build.path(),
        &source_url,
        schema,
        &logs.path().join("build.phases.jsonl"),
    ))
    .await?;
    mark_build_report_validated(&source_url, schema).await?;
    copy_database(&database_url, &source, &[&uncontended, &contended]).await?;

    let attach_log = logs.path().join("replay.phases.jsonl");
    let contended_url = with_database(&database_url, &contended)?;
    let mut config = attach_config(&fixtures, &contended_url, schema, &attach_log);
    config.reader_database_url = config
        .reader_database_url
        .as_deref()
        .map(|reader_url| with_database(reader_url, &contended))
        .transpose()?;
    config.uncontended_database_url = Some(with_database(&database_url, &uncontended)?);
    let replayed = run_postgres_segmented_benchmark(config).await?;

    assert_eq!(replayed.tip_phase_layout, TipPhaseLayout::ReplayedOnCopies);
    assert_eq!(replayed.tip_phase_heights, (Some((7, 12)), Some((7, 12))));
    assert_eq!(replayed.tip_follow.uncontended.latencies_ms.sample_count, 6);
    assert_eq!(replayed.tip_follow.contended.latencies_ms.sample_count, 6);
    assert_eq!(replayed.tip_follow.mempool_admits, 2 * 6 * 4);
    assert!(replayed.uncontended_copy_attach_duration.is_some());
    assert!(replayed.checkpoint_between_copies_duration.is_some());
    assert!(replayed.writer_state_released.is_some());
    assert_eq!(
        logged_phases(&attach_log)?,
        [
            "attach",
            "uncontended_tip_follow",
            "checkpoint_between_copies",
            "attach",
            "contended_tip_follow",
            "footprint",
            "fresh_validation",
            "range_streaming"
        ]
    );
    let tip = FixtureManifest::read(fixtures.tip.path())?;
    let report = build_postgres_segmented_storage_report(
        FixtureSummary::try_from(&tip)?,
        bare_report_inputs(replayed),
    );
    report.validate()?;
    assert_report_validator_accepts(&report)?;

    let admin = connect_postgres(&database_url, "dropping the replay copies").await?;
    for database in [&source, &uncontended, &contended] {
        admin
            .client
            .batch_execute(&format!("DROP DATABASE IF EXISTS {database} WITH (FORCE)"))
            .await?;
    }
    close_postgres(admin).await?;
    Ok(())
}

/// The attach run continued the 6-block build with the 6 tip blocks and
/// persisted exactly the chain a single 12-block fixture describes.
fn assert_attached_run(
    attached: &PostgresSegmentedRunReport,
    fixtures: &AttachFixtures,
    attach_log: &Path,
) -> Result<()> {
    let chain = FixtureManifest::read(fixtures.chain.path())?;
    let tip = FixtureManifest::read(fixtures.tip.path())?;
    assert_eq!(
        attached.persisted_sequence_digest_hex,
        chain
            .canonical_block_facts_digest_evidence
            .sequence_digest_sha256
    );
    assert_eq!(
        attached.run_sequence_digest_hex,
        tip.canonical_block_facts_digest_evidence
            .sequence_digest_sha256
    );
    assert_eq!(
        (attached.bulk_block_count, attached.tip_follow_block_count),
        (0, 6)
    );
    assert_eq!(attached.first_height, BlockHeight::new(1));
    assert_eq!(attached.tip_height, BlockHeight::new(12));
    assert_eq!(attached.timings.schema_create_seconds, 0.0);
    assert_eq!(attached.timings.bulk_copy_seconds, 0.0);
    assert!(attached.preparation.commitment_tree_hashing);
    assert_eq!(
        attached
            .attached_build
            .as_ref()
            .map(|evidence| evidence.build_tip_height),
        Some(BlockHeight::new(6))
    );
    assert_eq!(
        logged_phases(attach_log)?,
        [
            "attach",
            "uncontended_tip_follow",
            "contended_tip_follow",
            "footprint",
            "fresh_validation",
            "range_streaming"
        ]
    );
    let attach_report = build_postgres_segmented_storage_report(
        FixtureSummary::try_from(&tip)?,
        bare_report_inputs(attached.clone()),
    );
    attach_report.validate()?;
    assert_report_validator_accepts(&attach_report)
}

/// Refuses a run that stores another module set, and a schema whose recorded
/// build fixture differs, without claiming the build.
async fn refuse_attach_to_a_different_build(
    fixtures: &AttachFixtures,
    database_url: &str,
    schema: &str,
    logs: &Path,
) -> Result<()> {
    let mut full_blocks = attach_config(
        fixtures,
        database_url,
        schema,
        &logs.join("full-blocks.phases.jsonl"),
    );
    full_blocks.full_blocks = true;
    let module_set = run_postgres_segmented_benchmark(full_blocks)
        .await
        .err()
        .ok_or_else(|| eyre!("an attach run must refuse another stored module set"))?;
    assert!(
        module_set.to_string().contains("different module set"),
        "unexpected error: {module_set}"
    );

    let conn = connect_postgres(database_url, "tampering schema_meta").await?;
    let recorded: String = conn
        .client
        .query_one(
            &format!("SELECT fixture_manifest_sha256 FROM {schema}.schema_meta"),
            &[],
        )
        .await?
        .get(0);
    let set_digest = format!("UPDATE {schema}.schema_meta SET fixture_manifest_sha256 = $1");
    conn.client
        .execute(&set_digest, &[&"ab".repeat(32)])
        .await?;
    let other_fixture = run_postgres_segmented_benchmark(attach_config(
        fixtures,
        database_url,
        schema,
        &logs.join("other-fixture.phases.jsonl"),
    ))
    .await
    .err()
    .ok_or_else(|| eyre!("an attach run must refuse a build of another fixture"))?;
    conn.client.execute(&set_digest, &[&recorded]).await?;
    close_postgres(conn).await?;
    assert!(
        other_fixture
            .to_string()
            .contains("was built from fixture manifest"),
        "unexpected error: {other_fixture}"
    );
    refuse_attach_to_different_subtree_roots(fixtures, database_url, schema, logs).await
}

/// Refuses a build whose stored subtree roots are not the prefix the tip
/// fixture lists, without claiming the build.
async fn refuse_attach_to_different_subtree_roots(
    fixtures: &AttachFixtures,
    database_url: &str,
    schema: &str,
    logs: &Path,
) -> Result<()> {
    let conn = connect_postgres(database_url, "tampering subtree_root").await?;
    let set_root = format!("UPDATE {schema}.subtree_root SET root_hash = $1");
    conn.client
        .execute(&set_root, &[&[0xa5_u8; 32].as_slice()])
        .await?;
    let other_roots = run_postgres_segmented_benchmark(attach_config(
        fixtures,
        database_url,
        schema,
        &logs.join("other-roots.phases.jsonl"),
    ))
    .await
    .err()
    .ok_or_else(|| eyre!("an attach run must refuse a build with other subtree roots"))?;
    conn.client
        .execute(&set_root, &[&[0x5a_u8; 32].as_slice()])
        .await?;
    close_postgres(conn).await?;
    assert!(
        other_roots
            .to_string()
            .contains("do not begin with the 1 roots the build stored"),
        "unexpected error: {other_roots}"
    );
    Ok(())
}

/// The build persisted only its own chain and vacuumed every table it wrote,
/// so insert-triggered autovacuum has nothing left to do while attach runs
/// measure.
async fn assert_build_tables_frozen(
    build: &PostgresSegmentedRunReport,
    database_url: &str,
    schema: &str,
) -> Result<()> {
    assert_eq!(build.tip_follow_block_count, 0);
    assert_eq!(
        build.run_sequence_digest_hex,
        build.persisted_sequence_digest_hex
    );
    assert!(build.timings.post_build_vacuum_seconds > 0.0);
    let conn = connect_postgres(database_url, "reading built table vacuum state").await?;
    let unvacuumed: Vec<String> = conn
        .client
        .query(
            "SELECT relname FROM pg_stat_user_tables
             WHERE schemaname = $1 AND (last_vacuum IS NULL OR n_ins_since_vacuum > 0)",
            &[&schema],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    let autovacuum_off: Vec<String> = conn
        .client
        .query(
            "SELECT c.relname FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
             LEFT JOIN pg_class t ON t.oid = c.reltoastrelid
             WHERE n.nspname = $1 AND c.relkind = 'r'
               AND (c.reloptions IS NOT NULL OR t.reloptions IS NOT NULL)",
            &[&schema],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    close_postgres(conn).await?;
    assert!(
        unvacuumed.is_empty(),
        "tables not vacuumed after the build: {unvacuumed:?}"
    );
    assert!(
        autovacuum_off.is_empty(),
        "tables that keep the build's autovacuum setting: {autovacuum_off:?}"
    );
    Ok(())
}

/// The build stored a nonempty Sapling frontier at its tip, and the attach
/// run, seeded from it, persisted at every tip block the tree sizes and
/// frontiers derived independently from the raw blocks.
async fn assert_persisted_frontiers_match(
    fixtures: &AttachFixtures,
    database_url: &str,
    schema: &str,
) -> Result<()> {
    let conn = connect_postgres(database_url, "reading attached tree-state checkpoints").await?;
    let rows = conn
        .client
        .query(
            &format!(
                "SELECT height, sapling_tree_size, orchard_tree_size,
                        sapling_frontier, orchard_frontier
                 FROM {schema}.tree_state_checkpoint
                 WHERE height >= {BUILD_BLOCKS} ORDER BY height"
            ),
            &[],
        )
        .await?;
    close_postgres(conn).await?;
    assert_eq!(rows.len(), fixtures.checkpoints.len());
    for (row, expected) in rows.iter().zip(&fixtures.checkpoints) {
        let sizes = expected.tip_metadata();
        let frontier_bytes = |frontier: Option<&CommitmentTreeFrontier>| {
            frontier.map(|stored| stored.final_state_bytes().to_vec())
        };
        assert_eq!(
            row.get::<_, i64>(0),
            i64::from(expected.block_id.height.value())
        );
        assert_eq!(
            (row.get::<_, i64>(1), row.get::<_, i64>(2)),
            (
                i64::from(sizes.sapling_commitment_tree_size),
                i64::from(sizes.orchard_commitment_tree_size)
            ),
            "tree sizes at height {}",
            expected.block_id.height.value()
        );
        assert_eq!(
            row.get::<_, Option<Vec<u8>>>(3),
            frontier_bytes(expected.frontiers.sapling()),
            "Sapling frontier at height {}",
            expected.block_id.height.value()
        );
        assert_eq!(
            row.get::<_, Option<Vec<u8>>>(4),
            frontier_bytes(expected.frontiers.orchard())
        );
    }
    let sapling_sizes: Vec<u32> = fixtures
        .checkpoints
        .iter()
        .map(|checkpoint| checkpoint.tip_metadata().sapling_commitment_tree_size)
        .collect();
    assert_eq!(sapling_sizes, [2, 2, 4, 4, 4, 4, 4]);
    Ok(())
}

async fn assert_reloaded_output_was_spent(database_url: &str, schema: &str) -> Result<()> {
    let conn = connect_postgres(database_url, "reading attached wallet rows").await?;
    let creators_from_build = conn
        .client
        .query(
            &format!(
                "SELECT s.spends FROM {schema}.wallet_tx_spends AS s
                 JOIN {schema}.transaction_location AS t ON t.txid = s.creating_txid
                 WHERE t.block_height <= {BUILD_BLOCKS}"
            ),
            &[],
        )
        .await?;
    close_postgres(conn).await?;
    let mut spent_from_build = 0_usize;
    for row in creators_from_build {
        spent_from_build += decode_output_spends(row.get(0))?
            .iter()
            .filter(|spend| spend.spending_height == 7)
            .count();
    }
    assert!(
        spent_from_build >= 1,
        "a tip block must spend an output the build created"
    );
    Ok(())
}

async fn assert_pooler_settings_read() -> Result<()> {
    let Ok(admin_url) = std::env::var(POOLER_ADMIN_DATABASE_URL_ENV) else {
        return Ok(());
    };
    let reader_url = std::env::var(READER_DATABASE_URL_ENV).map_err(|_| {
        eyre!("set {READER_DATABASE_URL_ENV} beside {POOLER_ADMIN_DATABASE_URL_ENV}")
    })?;
    let settings = read_pgbouncer_settings(&admin_url, &reader_url).await?;
    assert_eq!(settings.pool_mode, "transaction");
    assert!(settings.default_pool_size > 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn a_run_that_fails_after_the_build_keeps_its_completed_phases() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let fixtures = write_attach_fixtures().await?;
    let logs = tempdir()?;
    let phase_log = logs.path().join("failed.phases.jsonl");
    let reader_count = NonZeroU32::new(2).ok_or_else(|| eyre!("2 must be non-zero"))?;
    let mut config = segmented_config(
        fixtures.build.path(),
        &database_url,
        "zinder_bench_seg_interrupted",
        &phase_log,
    );
    // A start height above the build tip fails only once streaming begins,
    // after the build and its validation have finished.
    config.range_streaming = Some(RangeStreamingConfig {
        start_height: BlockHeight::new(100),
        reader_count,
        chunk_blocks: reader_count,
        pre_read: false,
    });
    assert!(run_postgres_segmented_benchmark(config).await.is_err());
    assert_eq!(
        logged_phases(&phase_log)?,
        ["build", "footprint", "fresh_validation"]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn attach_rolls_back_inherited_live_tail_and_replays_cleanly() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let fixtures = write_attach_fixtures().await?;
    let logs = tempdir()?;
    let schema = "zinder_bench_seg_attach_rollback";

    let mut build_cfg = segmented_config(
        fixtures.build.path(),
        &database_url,
        schema,
        &logs.path().join("build.phases.jsonl"),
    );
    build_cfg.settled_segment_blocks = 4;
    build_cfg.live_tail_max_blocks = 4;
    let _ = run_postgres_segmented_benchmark(build_cfg).await?;
    mark_build_report_validated(&database_url, schema).await?;

    let mut attach_cfg = attach_config(
        &fixtures,
        &database_url,
        schema,
        &logs.path().join("attach.phases.jsonl"),
    );
    attach_cfg.settled_segment_blocks = 4;
    attach_cfg.live_tail_max_blocks = 4;
    attach_cfg.range_streaming = None;
    let mut attached = attach_writer_session(&attach_cfg).await?;
    assert_eq!(attached.initial_tail.len(), 4);
    assert!(
        attached
            .initial_tail
            .iter()
            .all(|block| block.pre_block_checkpoint.is_some()),
        "replayed attached live tail must carry pre-block checkpoints"
    );

    let blob_store = LocalSegmentBlobStore::open_shared(&attach_cfg.segment_blob_directory)?;
    let mut tip_state = TipFollowState::new(
        TipFollowParameters {
            network: Network::ZcashRegtest,
            schema_name: schema.to_owned(),
            fence: WriterFenceHandle {
                writer_epoch: attached.writer_epoch,
                lease_duration_ms: BENCHMARK_LEASE_DURATION_MS,
            },
            full_blocks: false,
            max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
            settled_segment_blocks: 4,
            live_tail_max_blocks: 4,
            mempool_churn_txs_per_block: 0,
            segment_blob_store: Arc::clone(&blob_store),
        },
        attached.initial_tail.clone(),
        attached.initial_max_segment_bytes,
    );
    let (removed, rollback) = tip_state
        .rollback_live_tail(
            &mut attached.writer_conn.client,
            &mut attached.prepare_state,
            &mut attached.wallet_projection,
            BlockHeight::new(2),
        )
        .await?;
    assert_eq!(removed.len(), 4);
    assert_eq!(rollback.removed_blocks, 4);
    replay_and_validate_attached_rollback(
        &database_url,
        schema,
        &fixtures,
        &mut tip_state,
        (attached, blob_store.as_ref()),
    )
    .await
}

async fn replay_and_validate_attached_rollback(
    database_url: &str,
    schema: &str,
    fixtures: &AttachFixtures,
    tip_state: &mut TipFollowState,
    (mut attached, blob_store): (
        zinder_bench::postgres_segmented::attach::AttachedTipSession,
        &dyn zinder_bench::postgres_segmented::segment_blob_store::SegmentBlobStore,
    ),
) -> Result<()> {
    let chain_manifest = FixtureManifest::read(fixtures.chain.path())?;
    let tip_manifest = FixtureManifest::read(fixtures.tip.path())?;
    let chain_source = FixtureNodeSource::open(fixtures.chain.path(), &chain_manifest)?;
    let mut target = TipAdvanceTarget {
        source: &chain_source,
        prepare_state: &mut attached.prepare_state,
        wallet_projection: &mut attached.wallet_projection,
    };
    tip_state
        .advance_height_range(&mut attached.writer_conn.client, &mut target, Some((3, 12)))
        .await?;
    let expected_seq = chain_manifest
        .canonical_block_facts_digest_evidence
        .sequence_digest_sha256;
    assert_eq!(
        hex::encode(
            attached
                .prepare_state
                .sequence_builder
                .clone()
                .finish()
                .as_bytes()
        ),
        expected_seq
    );
    assert_eq!(
        hex::encode(
            attached
                .prepare_state
                .run_sequence_builder
                .clone()
                .finish()
                .as_bytes()
        ),
        tip_manifest
            .canonical_block_facts_digest_evidence
            .sequence_digest_sha256
    );
    mark_schema_completed(&attached.writer_conn.client, schema, &expected_seq).await?;
    close_postgres(attached.writer_conn).await?;

    let (tip_height, tip_hash, _) = attached
        .prepare_state
        .last_block_meta
        .ok_or_else(|| eyre!("missing tip meta after attach replay"))?;
    let expectations = ValidationExpectations {
        schema_name: schema.to_owned(),
        network: Network::ZcashRegtest,
        full_blocks: false,
        max_segment_bytes: MAX_SETTLED_SEGMENT_BYTES,
        live_tail_max_blocks: 4,
        expected_first_height: attached.evidence.build_first_height,
        expected_tip_height: tip_height,
        expected_tip_hash: tip_hash,
        expected_sequence_digest_hex: expected_seq,
        expected_transaction_location_rows: attached.prepare_state.total_tx_count,
        expected_block_header_rows: 12,
        expected_tree_state_checkpoint_rows: attached.prepare_state.total_checkpoint_count,
        expected_subtree_root_rows: attached.prepare_state.total_subtree_root_count,
        expected_unspent_outputs: attached.wallet_projection.live_utxo_count(),
        expected_spent_outputs: attached.wallet_projection.utxo_count()
            - attached.wallet_projection.live_utxo_count(),
        expected_address_tx_entries: attached.wallet_projection.address_tx_count(),
    };
    let reader_conn = connect_postgres(database_url, "fresh attach rollback reader").await?;
    validate_persisted_state_read_only(&reader_conn.client, &expectations, blob_store).await?;
    close_postgres(reader_conn).await?;
    assert_persisted_frontiers_match(fixtures, database_url, schema).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn attach_failure_before_claim_preserves_completed_build_for_retry() -> Result<()> {
    let database_url = std::env::var(DATABASE_URL_ENV)
        .map_err(|_| eyre!("set {DATABASE_URL_ENV} to a fresh disposable database"))?;
    let fixtures = write_attach_fixtures().await?;
    let logs = tempdir()?;
    let schema = "zinder_bench_seg_attach_claim_retry";

    let build_cfg = segmented_config(
        fixtures.build.path(),
        &database_url,
        schema,
        &logs.path().join("build.phases.jsonl"),
    );
    let _ = run_postgres_segmented_benchmark(build_cfg).await?;
    mark_build_report_validated(&database_url, schema).await?;

    let conn = connect_postgres(&database_url, "corrupt and restore attach anchor").await?;
    let original_anchor: String = conn
        .client
        .query_one(
            &format!("SELECT live_tail_base_anchor_json FROM {schema}.schema_meta WHERE singleton"),
            &[],
        )
        .await?
        .get(0);
    conn.client
        .execute(
            &format!(
                "UPDATE {schema}.schema_meta SET live_tail_base_anchor_json = '{{invalid' WHERE singleton"
            ),
            &[],
        )
        .await?;

    let mut attach_cfg = attach_config(
        &fixtures,
        &database_url,
        schema,
        &logs.path().join("attach.phases.jsonl"),
    );
    attach_cfg.range_streaming = None;
    assert!(attach_writer_session(&attach_cfg).await.is_err());

    let row = conn
        .client
        .query_one(
            &format!(
                "SELECT completed, build_report_validated FROM {schema}.schema_meta WHERE singleton"
            ),
            &[],
        )
        .await?;
    assert!(row.get::<_, bool>(0));
    assert!(row.get::<_, bool>(1));

    conn.client
        .execute(
            &format!(
                "UPDATE {schema}.schema_meta SET live_tail_base_anchor_json = $1 WHERE singleton"
            ),
            &[&original_anchor],
        )
        .await?;
    close_postgres(conn).await?;

    let attached = attach_writer_session(&attach_cfg).await?;
    close_postgres(attached.writer_conn).await?;
    Ok(())
}
