//! A reader admits the reorg window the store holds when it opens and
//! refuses every call once the writer raises it.

use zinder_postgres::PostgresWriterFenceStatus;
use zinder_store::DEFAULT_REORG_WINDOW_BLOCKS;

use super::*;

const STORED_WINDOW: u32 = 100;

type OpenOutcome = Result<
    (
        PostgresCanonicalReader,
        zinder_postgres::PostgresCanonicalSnapshot,
        PostgresWriterFenceStatus,
    ),
    PostgresStoreError,
>;

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn readers_bind_to_the_reorg_window_they_open_with() -> Result<()> {
    let env = PostgresTestEnv::setup("reorg_window").await?;
    let network = sample_regtest_upgrade_activations().network();
    let writer = build_test_writer(
        env.writer_config("reorg-window", 2, Duration::from_secs(60)),
        CanonicalReorgPolicy::new(STORED_WINDOW)?,
    )
    .await?;
    let built_epoch = writer.visible_epoch();
    writer.release_lease().await?;
    verify_open_admission(&env, network).await?;
    verify_a_raise_refuses_open_readers(&env, network, built_epoch).await?;
    env.cleanup().await
}

async fn open_exact(env: &PostgresTestEnv, network: Network, blocks: u32) -> Result<OpenOutcome> {
    Ok(PostgresCanonicalReader::open_with_reorg_policy(
        env.reader_config(network, false),
        CanonicalReorgPolicy::new(blocks)?,
    )
    .await)
}

fn refused<T>(outcome: &Result<T, PostgresStoreError>) -> bool {
    matches!(outcome, Err(PostgresStoreError::AdmissionRefused { .. }))
}

async fn verify_open_admission(env: &PostgresTestEnv, network: Network) -> Result<()> {
    for (blocks, admitted) in [
        (STORED_WINDOW - 1, false),
        (STORED_WINDOW, true),
        (STORED_WINDOW + 1, false),
        (DEFAULT_REORG_WINDOW_BLOCKS, false),
    ] {
        let outcome = open_exact(env, network, blocks).await?;
        eyre::ensure!(
            if admitted {
                outcome.is_ok()
            } else {
                refused(&outcome)
            },
            "exact window {blocks} against a {STORED_WINDOW}-block store: {:?}",
            outcome.err(),
        );
    }
    let mut floor = env.reader_config(network, false);
    for (blocks, admitted) in [
        (1, true),
        (STORED_WINDOW - 1, true),
        (STORED_WINDOW, true),
        (STORED_WINDOW + 1, false),
    ] {
        floor.min_reorg_window_blocks = blocks;
        let outcome = PostgresCanonicalReader::open(floor.clone()).await;
        eyre::ensure!(
            if admitted {
                outcome.is_ok()
            } else {
                refused(&outcome)
            },
            "window floor {blocks} against a {STORED_WINDOW}-block store: {:?}",
            outcome.err(),
        );
    }
    eyre::ensure!(
        refused(
            &PostgresCanonicalReader::open_with_reorg_policy(
                floor,
                CanonicalReorgPolicy::new(STORED_WINDOW)?,
            )
            .await
        ),
        "the configured floor must still apply beside an exact window",
    );
    Ok(())
}

async fn verify_a_raise_refuses_open_readers(
    env: &PostgresTestEnv,
    network: Network,
    built_epoch: zinder_core::ChainEpoch,
) -> Result<()> {
    let (exact, exact_snapshot, _) = open_exact(env, network, STORED_WINDOW).await??;
    let (adopted, _, _) = PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    let raised = CanonicalReorgPolicy::new(DEFAULT_REORG_WINDOW_BLOCKS)?;
    let writer = PostgresCanonicalWriter::open_ready(
        env.writer_config("reorg-raise", 2, Duration::from_secs(60)),
        network,
        RawBlobRetention::None,
        raised,
        &sample_regtest_upgrade_activations(),
    )
    .await?;
    eyre::ensure!(
        writer.visible_epoch() == built_epoch,
        "the raise must not publish a new epoch",
    );
    writer.release_lease().await?;
    for reader in [&exact, &adopted] {
        for _ in 0..3 {
            eyre::ensure!(
                refused(&reader.refresh_snapshot().await),
                "every refresh of an open reader must refuse the raised window",
            );
        }
    }
    eyre::ensure!(
        refused(&exact_snapshot.block_headers_at(&[]).await),
        "an existing snapshot must carry the refusal",
    );
    eyre::ensure!(
        refused(&open_exact(env, network, STORED_WINDOW).await?),
        "a new reader configured with the old window must be refused",
    );
    let (reopened, _, _) = open_exact(env, network, DEFAULT_REORG_WINDOW_BLOCKS).await??;
    let _ = reopened.refresh_snapshot().await?;
    let (adopting, _, _) = PostgresCanonicalReader::open(env.reader_config(network, false)).await?;
    let _ = adopting.refresh_snapshot().await?;

    let requested = CanonicalReorgPolicy::new(DEFAULT_REORG_WINDOW_BLOCKS + 1)?;
    let summary =
        zinder_postgres::probe_ready_store_summary(&env.read_pool_config(), network, requested)
            .await?
            .ok_or_else(|| eyre!("missing READY admission summary"))?;
    eyre::ensure!(
        summary.reorg_policy() == requested,
        "a writer may still request a window above the stored one",
    );
    Ok(())
}
