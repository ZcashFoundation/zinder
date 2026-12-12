use zinder_postgres::PostgresFeeCommitFence;
use zinder_testkit::postgres::CommitProxy;

use super::*;

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn withheld_standard_fee_commit_response_requires_fencing_before_activation() -> Result<()> {
    let env = PostgresTestEnv::setup("fee_commit").await?;
    let proxy = CommitProxy::start(&env.write_url).await?;
    let mut config = env.writer_config("fee-test", 2, Duration::from_secs(60));
    config.pool.database_url = proxy.writer_url();
    config.pool.ssl_mode = PostgresSslMode::Disable;
    let writer = build_fee_test_writer_with_config(config).await?;
    let fence = Arc::new(PostgresFeeCommitFence::default());
    let publisher = writer.standard_fee_publisher(Arc::clone(&fence));
    let epoch = writer.visible_epoch();
    let fee = StandardFee::new(2500, 7).ok_or_else(|| eyre!("invalid fixture fee"))?;
    let response = proxy.withhold_next_commit_response();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let publication = publisher.publish_until(
        epoch,
        fee,
        Instant::now(),
        (deadline, std::future::pending(), || true),
    );
    tokio::pin!(publication);
    tokio::select! {
        outcome = &mut publication => return Err(eyre!("publication did not stall: {outcome:?}")),
        withheld = response => withheld?,
    }
    assert!(fence.try_activate(|| ()).is_none());
    let outcome = tokio::time::timeout_at(deadline + Duration::from_secs(2), publication).await?;
    assert!(matches!(
        outcome,
        Err(PostgresStoreError::WriteDeadlineElapsed { .. })
    ));
    assert!(fence.try_activate(|| ()).is_none());

    let (_, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(epoch.network, false)).await?;
    assert_eq!(snapshot.published_standard_fee().await?, Some(fee));
    tokio::time::timeout(Duration::from_secs(3), writer.renew_lease()).await??;
    assert_blocked_invalidation_preserves_lease_renewal(&env, &writer, &publisher).await?;
    assert!(fence.try_activate(|| ()).is_none());
    publisher
        .resolve_unknown_commit(tokio::time::Instant::now() + Duration::from_secs(3))
        .await?;
    assert_eq!(fence.try_activate(|| ()), Some(()));
    assert_eq!(snapshot.published_standard_fee().await?, None);
    assert!(publisher.publish(epoch, fee, Instant::now()).await?);
    assert_eq!(snapshot.published_standard_fee().await?, Some(fee));
    env.cleanup().await
}

async fn assert_blocked_invalidation_preserves_lease_renewal(
    env: &PostgresTestEnv,
    writer: &PostgresCanonicalWriter,
    publisher: &zinder_postgres::PostgresStandardFeePublisher,
) -> Result<()> {
    let (mut client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let lock = client.transaction().await?;
    let pid = lock.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    lock.batch_execute(&format!(
        "LOCK TABLE {}.canonical_standard_fee IN ROW EXCLUSIVE MODE",
        env.schema_name,
    ))
    .await?;
    let invalidate =
        publisher.resolve_unknown_commit(tokio::time::Instant::now() + Duration::from_secs(2));
    tokio::pin!(invalidate);
    tokio::select! {
        outcome = &mut invalidate => return Err(eyre!("invalidation did not block: {outcome:?}")),
        blocked = wait_for_fee_test_blocker(&lock, pid) => blocked?,
    }
    tokio::time::timeout(Duration::from_secs(3), writer.renew_lease()).await??;
    assert!(matches!(
        invalidate.await,
        Err(PostgresStoreError::WriteDeadlineElapsed { .. })
    ));
    lock.rollback().await?;
    driver.abort();
    Ok(())
}
