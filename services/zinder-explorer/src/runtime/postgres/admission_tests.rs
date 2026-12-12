use zinder_core::{
    BlockHeight, BlockId, CanonicalBlockFacts, CanonicalBlockFactsDigestVersion,
    CanonicalBlockReplayFormatVersion, ChainTipMetadata, CommitmentTreeCheckpoint,
    CommitmentTreeFrontiers, CompactBlockArtifact, ConsensusBranchId, SerializedBytesDigest,
    UnixTimestampMillis, encode_canonical_block_replay,
};
use zinder_postgres::{PostgresCanonicalBuilder, PostgresPoolConfig, PostgresWriterConfig};
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_store::{
    CanonicalBuildBlock, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
};
use zinder_testkit::{
    ChainFixture, postgres::with_runtime_database, sample_regtest_upgrade_activations,
};

use super::*;

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn startup_reports_the_hold_even_when_the_writer_lease_has_expired() -> eyre::Result<()> {
    let (report, park, has_reader) = with_runtime_database(async |mut url| {
        let schema = "zpg_explorer_expired_lease";
        let pool = PostgresPoolConfig::new(url.as_str().to_owned().into(), schema);
        zinder_postgres::apply_migrations(pool.clone()).await?;
        let segments = tempfile::tempdir()?;
        let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
        url.query_pairs_mut()
            .append_pair("options", "-crole=zinder_reader");
        let reader = PostgresPoolConfig::new(url.as_str().to_owned().into(), schema);
        observe_initial_catch_up(pool, reader, blobs).await
    })
    .await?;
    assert!(!has_reader);
    assert!(!report.is_ready);
    assert_eq!(report.cause, ReadinessCause::WriterStatusUnavailable);
    assert_eq!(report.upgrade_hold, Some(park.readiness_detail()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn migration_journal_blocks_explorer_until_it_clears() -> eyre::Result<()> {
    with_runtime_database(async |mut url| {
        let schema = "zpg_explorer_migration";
        let pool = PostgresPoolConfig::new(url.as_str().to_owned().into(), schema);
        zinder_postgres::apply_migrations(pool.clone()).await?;
        let segments = tempfile::tempdir()?;
        let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
        let (client, connection) =
            tokio_postgres::connect(url.as_str(), tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(connection);
        let _writer = build_store(&pool, &blobs).await?;
        url.query_pairs_mut()
            .append_pair("options", "-crole=zinder_reader");
        let reader = PostgresPoolConfig::new(url.as_str().to_owned().into(), schema);
        let outcome = check_migration(&client, reader, blobs).await;
        driver.abort();
        outcome
    })
    .await
}

async fn check_migration(
    client: &tokio_postgres::Client,
    pool: PostgresPoolConfig,
    blobs: Arc<dyn SegmentBlobStore>,
) -> eyre::Result<()> {
    let schema = pool.schema_name.clone();
    let network = sample_regtest_upgrade_activations().network();
    let state = Arc::new(Mutex::new(PostgresSlotState {
        config: PostgresReaderConfig::new(pool, blobs, network),
        reader: None,
        last_epoch_key: None,
        last_active_lease_at: None,
        staleness_ceiling: Duration::from_secs(30),
    }));
    let slot = Arc::new(ArcSwapOption::empty());
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[ReadinessInput::CanonicalCatchup]);
    composed.publish_admission(ReadinessState::ready(None));

    for _ in 0..2 {
        client
            .batch_execute(&format!(
                "UPDATE {schema}.store_metadata SET migration_journal = ''::bytea"
            ))
            .await?;
        let refusal = refresh_slot_once(&slot, &state, &composed)
            .await
            .err()
            .ok_or_else(|| eyre::eyre!("journal admitted"))?;
        assert!(!refusal.is_fatal_for_reader());
        assert!(!readiness.report().is_ready);
        assert_eq!(
            readiness.report().cause,
            ReadinessCause::MigrationInProgress
        );
        assert!(slot.load().is_none());

        client
            .batch_execute(&format!(
                "UPDATE {schema}.store_metadata SET migration_journal = NULL"
            ))
            .await?;
        refresh_slot_once(&slot, &state, &composed).await?;
        assert!(readiness.report().is_ready);
        assert!(slot.load().is_some());
    }
    client
        .batch_execute(&format!(
            "UPDATE {schema}.store_metadata SET schema_version = 2, compat_floor = 2"
        ))
        .await?;
    let refusal = refresh_slot_once(&slot, &state, &composed)
        .await
        .err()
        .ok_or_else(|| eyre::eyre!("incompatible store admitted"))?;
    assert!(refusal.is_fatal_for_reader());
    assert_eq!(
        readiness.report().cause,
        ReadinessCause::StoreNewerThanBinary
    );
    assert!(slot.load().is_none());
    Ok(())
}

async fn build_store(
    pool: &PostgresPoolConfig,
    blobs: &Arc<dyn SegmentBlobStore>,
) -> eyre::Result<zinder_postgres::PostgresCanonicalWriter> {
    let schedule = sample_regtest_upgrade_activations();
    let network = schedule.network();
    let chain = ChainFixture::new(network).extend_blocks(1);
    let block = chain
        .blocks()
        .first()
        .ok_or_else(|| eyre::eyre!("missing fixture block"))?;
    let tip = BlockId::new(block.height, block.hash);
    let mut header = block.block_header_artifact();
    header.parent_hash = network.genesis_hash();
    let facts = CanonicalBlockFacts {
        block_header: header,
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
        transactions: Vec::new(),
    };
    let prepared = CanonicalBuildBlock {
        replay_envelope: encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?,
        compact_block: CompactBlockArtifact::empty(
            tip,
            facts.block_header.parent_hash,
            block.block_time_seconds,
            block.compact_block_artifact().chain_metadata(),
        ),
        facts,
        tip_metadata: ChainTipMetadata::empty(),
        tree_state_checkpoint: Some(CommitmentTreeCheckpoint::new(
            tip,
            block.block_time_seconds,
            CommitmentTreeFrontiers::default(),
        )),
        transaction_blobs: Vec::new(),
        block_blob: None,
    };
    let plan = CanonicalStoreBuildPlan::complete(
        &schedule,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(1)?,
    )?;
    let config = PostgresWriterConfig::new(pool.clone(), Arc::clone(blobs), "writer");
    let mut builder = PostgresCanonicalBuilder::begin_construction(config, plan, [42; 32]).await?;
    builder.bulk_load_blocks(vec![prepared], Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(tip, UnixTimestampMillis::new(1), &schedule)
        .await?;
    Ok(writer)
}

async fn observe_initial_catch_up(
    writer_pool: PostgresPoolConfig,
    pool: PostgresPoolConfig,
    blobs: Arc<dyn SegmentBlobStore>,
) -> eyre::Result<(
    zinder_runtime::ReadinessReport,
    PostgresWriterUpgradePark,
    bool,
)> {
    let network = sample_regtest_upgrade_activations().network();
    let writer = build_store(&writer_pool, &blobs).await?;
    let park = PostgresWriterUpgradePark {
        height: BlockHeight::new(2),
        consensus_branch_id: ConsensusBranchId::new(0xFFFF_FFF0),
        transaction_version: Some(8),
        tip_unconfirmed: true,
    };
    writer.record_upgrade_park(park).await?;
    writer.release_lease().await?;

    let state = Arc::new(Mutex::new(PostgresSlotState {
        config: PostgresReaderConfig::new(pool, blobs, network),
        reader: None,
        last_epoch_key: None,
        last_active_lease_at: None,
        staleness_ceiling: Duration::from_secs(30),
    }));
    let slot = Arc::new(ArcSwapOption::empty());
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[ReadinessInput::CanonicalCatchup]);

    refresh_slot_once(&slot, &state, &composed).await?;
    composed.publish_admission(ReadinessState::ready(None));
    Ok((readiness.report(), park, slot.load().is_some()))
}
