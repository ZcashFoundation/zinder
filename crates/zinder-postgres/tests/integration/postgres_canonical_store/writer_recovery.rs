use zinder_testkit::postgres::CommitProxy;

use super::*;

const TIMEOUT: Duration = Duration::from_secs(5);

async fn proxied_writer(env: &PostgresTestEnv) -> Result<(CommitProxy, PostgresWriterConfig)> {
    let proxy = CommitProxy::start(&env.write_url).await?;
    let mut config = env.writer_config("fee-test", 2, Duration::from_secs(60));
    config.pool.database_url = proxy.writer_url();
    config.pool.ssl_mode = PostgresSslMode::Disable;
    config.pool.statement_timeout = Duration::from_secs(1);
    Ok((proxy, config))
}

async fn open(
    config: PostgresWriterConfig,
    reorg: CanonicalReorgPolicy,
) -> Result<PostgresCanonicalWriter, PostgresStoreError> {
    let activations = sample_regtest_upgrade_activations();
    PostgresCanonicalWriter::open_ready(
        config,
        activations.network(),
        RawBlobRetention::None,
        reorg,
        &activations,
    )
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn stalled_live_append_commit_discards_the_connection_without_replaying() -> Result<()> {
    let env = PostgresTestEnv::setup("stalled_append").await?;
    let (proxy, config) = proxied_writer(&env).await?;
    let mut writer = build_fee_test_writer_with_config(config).await?;
    let before = writer.visible_epoch();
    let block = build_synthetic_block(3, 1, before.visible_tip_hash, false)?;
    let hash = block.facts.block_header.block_hash;
    let activations = sample_regtest_upgrade_activations();
    let mut withheld = proxy.withhold_next_commit_response();
    let append = append_live(
        &mut writer,
        &activations,
        block,
        BlockId::new(before.settled_tip_height, before.settled_tip_hash),
    );
    let outcome = tokio::time::timeout(TIMEOUT, append).await;
    assert!(withheld.try_recv().is_ok());
    let failure = outcome?
        .err()
        .ok_or_else(|| eyre!("expected a stalled commit"))?;
    let error = failure.downcast::<PostgresStoreError>()?;
    assert!(matches!(
        error,
        PostgresStoreError::WriteDeadlineElapsed { .. }
    ));
    assert!(error.is_fatal_for_writer());
    assert!(!error.is_connection_failure());
    assert_eq!(writer.visible_epoch(), before);
    tokio::time::timeout(TIMEOUT, writer.renew_lease()).await??;
    let (_, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(before.network, false)).await?;
    assert_eq!(snapshot.chain_epoch().visible_tip_hash, hash);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn stalled_writer_read_reconnects_from_the_published_tip() -> Result<()> {
    let env = PostgresTestEnv::setup("stalled_writer").await?;
    let reorg = CanonicalReorgPolicy::new(10)?;
    let initial = build_fee_test_writer(&env).await?;
    let (proxy, config) = proxied_writer(&env).await?;
    let writer = open(config.clone(), reorg).await?;
    let mut withheld = proxy.withhold_next_commit_response();
    let failure = tokio::time::timeout(TIMEOUT, writer.upgrade_park()).await?;
    assert!(withheld.try_recv().is_ok());
    let error = failure
        .err()
        .ok_or_else(|| eyre!("expected a stalled read"))?;
    assert!(matches!(
        error,
        PostgresStoreError::ReadDeadlineElapsed { .. }
    ));
    assert!(error.is_connection_failure(), "{error}");
    drop(writer);
    let recovered = open(config, reorg).await?;
    assert_eq!(recovered.visible_epoch(), initial.visible_epoch());
    assert!(recovered.upgrade_park().await?.is_none());
    env.cleanup().await
}

async fn lose_first_commit_response(
    env: &PostgresTestEnv,
    reorg: CanonicalReorgPolicy,
) -> Result<PostgresWriterConfig> {
    let (proxy, mut config) = proxied_writer(env).await?;
    let committed = proxy.withhold_next_commit_response();
    let attempt = open(config.clone(), reorg);
    tokio::pin!(attempt);
    tokio::select! {
        outcome = &mut attempt => return Err(eyre!("expected a withheld commit, got {:?}", outcome.err())),
        withheld = tokio::time::timeout(TIMEOUT, committed) => withheld??,
    }
    drop(proxy);
    let failure = tokio::time::timeout(TIMEOUT, attempt).await?;
    assert!(failure.is_err_and(|error| error.is_connection_failure()));
    config.pool = env.write_pool_config();
    Ok(config)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn lost_first_commit_response_cannot_displace_a_replacement() -> Result<()> {
    let env = PostgresTestEnv::setup("first_commit").await?;
    let reorg = CanonicalReorgPolicy::new(10)?;
    let initial = build_fee_test_writer(&env).await?;
    let config = lose_first_commit_response(&env, reorg).await?;
    let replacement = open(
        env.writer_config("fee-test", 2, Duration::from_secs(60)),
        reorg,
    )
    .await?;
    assert_eq!(replacement.lease_term(), initial.lease_term() + 2);

    assert!(matches!(
        open(config, reorg).await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    replacement.renew_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn lost_first_commit_response_preserves_the_instance_on_retry() -> Result<()> {
    let env = PostgresTestEnv::setup("retry_commit").await?;
    let reorg = CanonicalReorgPolicy::new(10)?;
    let initial = build_fee_test_writer(&env).await?;
    let config = lose_first_commit_response(&env, reorg).await?;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let query = format!(
        "SELECT instance_id::text FROM {}.canonical_writer_fence WHERE id = 1",
        env.schema_name
    );
    let before: String = client.query_one(&query, &[]).await?.get(0);
    let recovered = open(config, reorg).await?;
    let after: String = client.query_one(&query, &[]).await?.get(0);
    assert_eq!(before, after);
    assert_eq!(recovered.lease_term(), initial.lease_term() + 2);
    driver.abort();
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_rolled_back_first_claim_can_retry_against_the_preceding_term() -> Result<()> {
    let env = PostgresTestEnv::setup("rollback_claim").await?;
    let reorg = CanonicalReorgPolicy::new(10)?;
    let initial = build_fee_test_writer(&env).await?;
    let config = env.writer_config("fee-test", 2, Duration::from_secs(60));
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let schema = &env.schema_name;
    // The deferred trigger runs after RETURNING but before COMMIT becomes durable.
    client
        .batch_execute(&format!(
            "CREATE FUNCTION {schema}.disconnect() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_terminate_backend(pg_backend_pid());
             RETURN NEW;
         END $$;
         CREATE CONSTRAINT TRIGGER disconnect AFTER UPDATE ON {schema}.canonical_writer_fence
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION {schema}.disconnect();"
        ))
        .await?;
    let failure = open(config.clone(), reorg).await;
    assert!(failure.is_err_and(|error| error.is_connection_failure()));
    client
        .batch_execute(&format!(
            "DROP TRIGGER disconnect ON {schema}.canonical_writer_fence"
        ))
        .await?;
    let recovered = open(config, reorg).await?;
    assert_eq!(recovered.lease_term(), initial.lease_term() + 1);
    driver.abort();
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn disconnect_before_returning_cannot_displace_a_replacement() -> Result<()> {
    for vacant in [false, true] {
        check_pre_returning_disconnect(vacant).await?;
    }
    Ok(())
}

async fn check_pre_returning_disconnect(vacant: bool) -> Result<()> {
    let env = PostgresTestEnv::setup("claim_sent").await?;
    let reorg = CanonicalReorgPolicy::new(10)?;
    let initial = build_fee_test_writer(&env).await?;
    let schema = &env.schema_name;
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let initial_term = if vacant {
        client
            .batch_execute(&format!("DELETE FROM {schema}.canonical_writer_fence"))
            .await?;
        0
    } else {
        initial.lease_term()
    };
    client
        .batch_execute(&format!(
            "CREATE FUNCTION {schema}.disconnect() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_terminate_backend(pg_backend_pid());
             RETURN NEW;
         END $$;
         CREATE TRIGGER disconnect BEFORE INSERT OR UPDATE ON {schema}.canonical_writer_fence
             FOR EACH ROW EXECUTE FUNCTION {schema}.disconnect();"
        ))
        .await?;
    let new_config = || env.writer_config("fee-test", 2, Duration::from_secs(60));
    let original = new_config();
    let failure = open(original.clone(), reorg).await;
    assert!(failure.is_err_and(|error| error.is_connection_failure()));
    client
        .batch_execute(&format!(
            "DROP TRIGGER disconnect ON {schema}.canonical_writer_fence"
        ))
        .await?;
    let replacement = open(new_config(), reorg).await?;
    assert_eq!(replacement.lease_term(), initial_term + 1);
    assert!(matches!(
        open(original, reorg).await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    replacement.renew_lease().await?;
    driver.abort();
    env.cleanup().await
}
