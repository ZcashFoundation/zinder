use zinder_core::{BlockHeight, ConsensusBranchId};
use zinder_postgres::PostgresPoolConfig;
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_testkit::postgres::drop_test_schema;

use super::test_store::one_block_store;
use super::*;

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn startup_reports_the_hold_even_when_the_writer_lease_has_expired() -> eyre::Result<()> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let schema = format!("zpg_explorer_expired_lease_{}", std::process::id());
    let pool = PostgresPoolConfig::new(url.clone().into(), &schema);
    let segments = tempfile::tempdir()?;
    let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segments.path())?);
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(connection);

    let startup = observe_initial_catch_up(pool, blobs).await;
    let cleanup = drop_test_schema(&client, &schema).await;
    driver.abort();
    let (report, park, has_reader) = startup?;
    cleanup?;

    assert!(!has_reader);
    assert!(!report.is_ready);
    assert_eq!(report.cause, ReadinessCause::WriterStatusUnavailable);
    assert_eq!(report.upgrade_hold, Some(park.readiness_detail()));
    Ok(())
}

async fn observe_initial_catch_up(
    pool: PostgresPoolConfig,
    blobs: Arc<dyn SegmentBlobStore>,
) -> eyre::Result<(
    zinder_runtime::ReadinessReport,
    PostgresWriterUpgradePark,
    bool,
)> {
    let (writer, network, _) = one_block_store(pool.clone(), Arc::clone(&blobs)).await?;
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
        writer_freshness: Arc::new(ArcSwapOption::empty()),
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
