use super::{fee_commit_proxy::CommitProxy, *};

const TIMEOUT: Duration = Duration::from_secs(5);

async fn proxied_writer(env: &PostgresTestEnv) -> Result<(CommitProxy, PostgresWriterConfig)> {
    let upstream = url::Url::parse(env.write_url.expose_secret())?;
    let proxy = CommitProxy::start(&upstream).await?;
    let mut config = env.writer_config("fee-test", 2, Duration::from_secs(60));
    config.pool.database_url = proxy.writer_url(upstream)?;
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
