use std::{sync::Arc, time::Duration};

use secrecy::ExposeSecret as _;
use tokio::time::timeout;
use zinder_postgres::{PostgresCanonicalWriter, PostgresStoreError, PostgresWriterConfig};
use zinder_runtime::ComposedReadiness;

use super::SlowNodeFollower;

const SLOT: &str = "index-0";
#[cfg(unix)]
const CHILD_SCHEMA: &str = "ZINDER_TEST_WRITER_SCHEMA";

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn same_slot_commits_within_ten_seconds_after_sigkill() -> eyre::Result<()> {
    use std::os::unix::process::ExitStatusExt as _;

    if let Ok(schema) = std::env::var(CHILD_SCHEMA) {
        return Box::pin(run_child(schema)).await;
    }
    let follower = SlowNodeFollower::start("killed").await?;
    let child_test = "runtime::postgres_ingest_tests::lease_recovery::same_slot_commits_within_ten_seconds_after_sigkill";
    let spawn = || {
        tokio::process::Command::new(std::env::current_exe()?)
            .args(["--ignored", "--exact", child_test])
            .env(CHILD_SCHEMA, &follower.config.pool.schema_name)
            .env("ZINDER_TEST_WRITER_NODE", follower.fixture.server.url())
            .env(
                "ZINDER_TEST_WRITER_STORE",
                follower.fixture.temporary.path(),
            )
            .kill_on_drop(true)
            .spawn()
    };
    let mut first = spawn()?;
    let arrived = timeout(Duration::from_secs(10), follower.checkpoint_read.arrived()).await;
    let killed = first.kill().await;
    follower.checkpoint_read.answer();
    arrived?;
    killed?;
    assert_eq!(first.wait().await?.signal(), Some(9));
    let competing = super::open_successor_writer(
        follower.config.clone(),
        follower.reorg,
        &follower.activations,
    )
    .await;
    assert!(matches!(
        competing
            .as_ref()
            .err()
            .and_then(|error| error.downcast_ref::<PostgresStoreError>()),
        Some(PostgresStoreError::WriterFenceLost {
            expected_term: 0,
            ..
        })
    ));
    let restarted = timeout(Duration::from_secs(10), async { spawn()?.wait().await }).await??;
    assert!(restarted.success(), "{restarted}");
    follower.assert_visible_tip(3).await
}

#[cfg(unix)]
async fn run_child(schema: String) -> eyre::Result<()> {
    let config = super::fixture_ingest_config(
        Some(3),
        std::env::var("ZINDER_TEST_WRITER_NODE")?,
        schema,
        std::env::var("ZINDER_TEST_WRITER_STORE")?,
        Some(SLOT),
    )?;
    let (nodes, _) = super::super::connect_node_set(&config.runtime_config)?;
    let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    super::run_fixture_writer(
        &config,
        &nodes,
        super::pre_upgrade_activations()?,
        None,
        (&readiness, &tokio_util::sync::CancellationToken::new()),
    )
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn disconnected_writer_cannot_reclaim_from_its_replacement() -> eyre::Result<()> {
    let follower = SlowNodeFollower::start("replaced").await?;
    let new_instance = || {
        PostgresWriterConfig::new(
            follower.config.pool.clone(),
            Arc::clone(&follower.config.blob_store),
            SLOT,
        )
    };
    let open = |config| {
        PostgresCanonicalWriter::open_ready(
            config,
            follower.activations.network(),
            zinder_store::RawBlobRetention::None,
            follower.reorg,
            &follower.activations,
        )
    };
    let original = new_instance();
    let old = open(original.clone()).await?;
    let old_mempool = old.open_mempool_writer().await?;
    let replacement = open(new_instance()).await?;
    let current_mempool = replacement.open_mempool_writer().await?;
    assert!(replacement.lease_term() > old.lease_term());
    assert!(matches!(
        old.renew_lease().await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    assert!(matches!(
        old_mempool.refresh_heartbeat().await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    assert!(matches!(
        open(original).await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    old.release_lease().await?;
    replacement.renew_lease().await?;
    current_mempool.refresh_heartbeat().await?;
    replacement.release_lease().await?;
    follower.assert_visible_tip(2).await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn writer_reopens_the_published_tip_after_repeated_connection_loss() -> eyre::Result<()> {
    let mut follower = SlowNodeFollower::start("disconnect").await?;
    follower.checkpoint_read.answer();
    follower
        .fixture
        .command_config
        .runtime_config
        .run_overrides
        .target_height = Some(follower.next_tip.height);
    let pool = &follower.config.pool;
    let schema = &pool.schema_name;
    let (client, conn) =
        tokio_postgres::connect(pool.database_url.expose_secret(), tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(conn);
    // Sequence increments survive the disconnect that rolls back the append.
    client
        .batch_execute(&format!(
            "CREATE SEQUENCE {schema}.attempts;
         CREATE FUNCTION {schema}.disconnect() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF nextval('{schema}.attempts') <= 2 THEN
                 PERFORM pg_terminate_backend(pg_backend_pid());
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER disconnect BEFORE INSERT ON {schema}.block_header
             FOR EACH ROW EXECUTE FUNCTION {schema}.disconnect();"
        ))
        .await?;
    let readiness = ComposedReadiness::new(zinder_runtime::Readiness::default(), &[]);
    let run = Box::pin(
        follower
            .fixture
            .run_with_readiness(Arc::clone(&follower.activations), &readiness),
    );
    let observe = async {
        while readiness.runtime_readiness().report().cause
            != zinder_runtime::ReadinessCause::StorageUnavailable
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        client
            .execute(
                &format!(
                    "UPDATE {schema}.canonical_writer_fence SET lease_expires_at = '-infinity'"
                ),
                &[],
            )
            .await?;
        eyre::Ok(())
    };
    timeout(Duration::from_secs(10), async {
        tokio::try_join!(run, observe)
    })
    .await??;
    let attempts: i64 = client
        .query_one(&format!("SELECT last_value FROM {schema}.attempts"), &[])
        .await?
        .get(0);
    assert_eq!(attempts, 3);
    driver.abort();
    follower.assert_visible_tip(3).await
}
