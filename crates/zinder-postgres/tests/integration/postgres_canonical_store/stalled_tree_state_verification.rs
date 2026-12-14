//! A connection that stops answering fails a tree-state verification read or
//! record write at its deadline instead of holding the pass.

use super::{fee_commit_proxy::CommitProxy, *};

/// Statement timeout of the stalled writer, which bounds each wait below.
pub(super) const STATEMENT_TIMEOUT: Duration = Duration::from_secs(1);

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_verification_read_whose_response_never_arrives_fails_at_its_deadline() -> Result<()> {
    let (env, proxy, writer) = stalled_writer("tsv_stalled_read").await?;
    let verifier = writer.tree_state_verifier();
    let activations = Arc::new(sample_regtest_upgrade_activations());

    let mut withheld = proxy.withhold_next_commit_response();
    let read = verifier.verify_tree_state_checkpoints(
        BlockHeight::new(0),
        NonZeroU32::MIN,
        Arc::clone(&activations),
    );
    let outcome = tokio::time::timeout(STATEMENT_TIMEOUT * 3, read).await?;

    assert!(
        withheld.try_recv().is_ok(),
        "the read must reach its commit"
    );
    assert!(
        matches!(outcome, Err(PostgresStoreError::ReadDeadlineElapsed { .. })),
        "{outcome:?}"
    );
    drop(writer);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_verification_record_whose_commit_response_never_arrives_fails_at_its_deadline()
-> Result<()> {
    let (env, proxy, writer) = stalled_writer("tsv_stalled_write").await?;
    let verifier = writer.tree_state_verifier();

    let mut withheld = proxy.withhold_next_commit_response();
    let record = verifier.record(BlockHeight::new(1), None);
    let outcome = tokio::time::timeout(STATEMENT_TIMEOUT * 3, record).await?;

    assert!(
        withheld.try_recv().is_ok(),
        "the write must reach its commit"
    );
    assert!(
        matches!(
            outcome,
            Err(PostgresStoreError::WriteDeadlineElapsed { .. })
        ),
        "{outcome:?}"
    );
    drop(writer);
    env.cleanup().await
}

/// A READY store whose writer connects through a proxy that can withhold a
/// commit response.
pub(super) async fn stalled_writer(
    label: &str,
) -> Result<(PostgresTestEnv, CommitProxy, PostgresCanonicalWriter)> {
    let env = PostgresTestEnv::setup(label).await?;
    let upstream = url::Url::parse(env.write_url.expose_secret())?;
    let proxy = CommitProxy::start(&upstream).await?;
    let mut config = env.writer_config("tsv-test", 2, Duration::from_secs(60));
    config.pool.database_url = proxy.proxied_url(upstream)?;
    config.pool.ssl_mode = PostgresSslMode::Disable;
    config.pool.statement_timeout = STATEMENT_TIMEOUT;
    let writer = build_fee_test_writer_with_config(config).await?;
    Ok((env, proxy, writer))
}
