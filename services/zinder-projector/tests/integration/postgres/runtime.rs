use std::time::Duration;

use eyre::{Result, eyre};
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, BlockId, ChainEpochId, Network, UnixTimestampMillis};
use zinder_postgres::{
    PostgresCanonicalBuilder, PostgresCanonicalWriter, PostgresStoreError, PostgresWalletStore,
    probe_ready_wallet_store,
};
use zinder_projector::{
    postgres_follow::PostgresWalletFollowError,
    runtime::{
        ProjectorConfig, ProjectorConfigOverrides, ProjectorError, load_projector_config_with_env,
        run_owned_projector,
    },
};
use zinder_runtime::{Readiness, ReadinessCause};
use zinder_store::{CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention};
use zinder_wallet_projection::WalletProjectionBuildState;

use super::{
    CURSOR_AUTH_KEY, ChainFixture, PgBuildTestEnv, assert_pg_matches_oracle_all_families,
    assert_wallet_fence_released, build_blocks_from_facts, build_rich_chain_fixture,
    collect_probe_keys, fixture_regtest_activations,
    follow::{append_canonical_block, block_id_of},
    run_from_scratch_oracle,
};

fn projector_env(env: &PgBuildTestEnv, writer_id: &str) -> Vec<(String, String)> {
    vec![
        (
            "ZINDER_NETWORK__NAME".to_owned(),
            "zcash-regtest".to_owned(),
        ),
        ("ZINDER_STORAGE__ENGINE".to_owned(), "postgres".to_owned()),
        (
            "ZINDER_STORAGE__POSTGRES__READ_URL".to_owned(),
            env.url.clone(),
        ),
        (
            "ZINDER_STORAGE__POSTGRES__WRITE_URL".to_owned(),
            env.url.clone(),
        ),
        (
            "ZINDER_STORAGE__POSTGRES__SCHEMA".to_owned(),
            env.canonical_schema.clone(),
        ),
        (
            "ZINDER_STORAGE__POSTGRES__SSL_MODE".to_owned(),
            "disable".to_owned(),
        ),
        (
            "ZINDER_STORAGE__SECONDARY_CATCHUP_INTERVAL_MS".to_owned(),
            "50".to_owned(),
        ),
        (
            "ZINDER_STORAGE__SEGMENT_STORE__BACKEND".to_owned(),
            "fs".to_owned(),
        ),
        (
            "ZINDER_STORAGE__SEGMENT_STORE__PATH".to_owned(),
            env.segment_dir.path().display().to_string(),
        ),
        (
            "ZINDER_WALLET__POSTGRES__SCHEMA".to_owned(),
            env.wallet_schema.clone(),
        ),
        (
            "ZINDER_WALLET__POSTGRES__WRITER_ID".to_owned(),
            writer_id.to_owned(),
        ),
        (
            "ZINDER_PROJECTOR__REORG_WINDOW_BLOCKS".to_owned(),
            "16".to_owned(),
        ),
    ]
}

fn load_test_projector_config(env: &PgBuildTestEnv, writer_id: &str) -> Result<ProjectorConfig> {
    Ok(load_projector_config_with_env(
        None,
        ProjectorConfigOverrides::default(),
        projector_env(env, writer_id),
    )?)
}

async fn setup_canonical_chain(
    slug: &str,
    total_blocks: u32,
    settled_count: usize,
) -> Result<(
    PgBuildTestEnv,
    zinder_core::NetworkUpgradeActivations,
    ChainFixture,
    PostgresCanonicalWriter,
    ChainEpochId,
    u64,
)> {
    let env = PgBuildTestEnv::setup(slug).await?;
    let activations = fixture_regtest_activations();
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, total_blocks)?;
    let blocks = build_blocks_from_facts(&fixture.facts, &activations)?;
    let last_hdr = &blocks
        .last()
        .ok_or_else(|| eyre!("empty fixture"))?
        .facts
        .block_header;
    let visible_tip = BlockId::new(last_hdr.height, last_hdr.block_hash);
    let settled_hdr = &blocks[settled_count - 1].facts.block_header;
    let settled_tip = BlockId::new(settled_hdr.height, settled_hdr.block_hash);

    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        visible_tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(8)?,
    )?;
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(env.writer_config(2), plan, CURSOR_AUTH_KEY)
            .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, fence) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            &activations,
        )
        .await?;
    Ok((
        env,
        activations,
        fixture,
        writer,
        fence.chain_epoch_id(),
        fence.chain_event_sequence(),
    ))
}

async fn wait_for_ready_height(readiness: &Readiness, expected_height: u32) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let report = readiness.report();
            if report.is_ready
                && report.cause == ReadinessCause::Ready
                && report.current_height == Some(expected_height)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .map_err(|_| eyre!("timed out waiting for READY at height {expected_height}"))
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_builds_from_empty_schema_matches_oracle_and_releases_fence()
-> Result<()> {
    let (env, _, fixture, writer, epoch_id, event_sequence) =
        Box::pin(setup_canonical_chain("rt_empty", 6, 4)).await?;
    let network = Network::ZcashRegtest;

    // Drop the wallet schema so the runtime proves automatic empty-schema initialization.
    zinder_testkit::postgres::drop_test_schema(&env.client, &env.wallet_schema).await?;
    assert!(!probe_ready_wallet_store(&env.wallet_pool(), network).await?);

    let config = load_test_projector_config(&env, "runtime-empty-1")?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let task_readiness = readiness.clone();
    let task_cancel = cancel.clone();
    let task_config = config.clone();
    let task = tokio::spawn(async move {
        run_owned_projector(&task_config, &task_readiness, task_cancel).await
    });

    wait_for_ready_height(&readiness, 6).await?;
    assert!(probe_ready_wallet_store(&env.wallet_pool(), network).await?);

    let wallet_store = PostgresWalletStore::open(env.wallet_pool(), network, None).await?;
    let oracle = run_from_scratch_oracle(
        network,
        &fixture.facts,
        block_id_of(&fixture.facts[3]),
        (epoch_id, event_sequence, 16),
    )?;
    let probe_keys = collect_probe_keys(&fixture, &oracle, 6);
    assert_pg_matches_oracle_all_families(&wallet_store, &oracle, probe_keys).await?;
    drop(wallet_store);

    cancel.cancel();
    task.await??;
    assert_wallet_fence_released(&env).await?;
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_rebuilds_from_interrupted_building_state() -> Result<()> {
    let (env, _, fixture, writer, epoch_id, event_sequence) =
        Box::pin(setup_canonical_chain("rt_bldg", 6, 4)).await?;
    let network = Network::ZcashRegtest;

    let fence = PostgresWalletStore::claim_writer_fence(
        &env.wallet_pool(),
        "crashed-builder",
        Duration::from_secs(30),
    )
    .await?;
    let session = PostgresWalletStore::begin_cold_build(
        env.wallet_pool(),
        network,
        16,
        BlockId::new(BlockHeight::new(0), network.genesis_hash()),
        fence.clone(),
    )
    .await?;
    assert!(matches!(
        session.control().build_state,
        WalletProjectionBuildState::Building(_)
    ));
    drop(session);
    PostgresWalletStore::release_writer_fence(&env.wallet_pool(), &fence).await?;
    assert!(!probe_ready_wallet_store(&env.wallet_pool(), network).await?);

    let config = load_test_projector_config(&env, "runtime-rebuild-1")?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let task_readiness = readiness.clone();
    let task_cancel = cancel.clone();
    let task_config = config.clone();
    let task = tokio::spawn(async move {
        run_owned_projector(&task_config, &task_readiness, task_cancel).await
    });

    wait_for_ready_height(&readiness, 6).await?;
    let wallet_store = PostgresWalletStore::open(env.wallet_pool(), network, None).await?;
    let oracle = run_from_scratch_oracle(
        network,
        &fixture.facts,
        block_id_of(&fixture.facts[3]),
        (epoch_id, event_sequence, 16),
    )?;
    let probe_keys = collect_probe_keys(&fixture, &oracle, 6);
    assert_pg_matches_oracle_all_families(&wallet_store, &oracle, probe_keys).await?;
    drop(wallet_store);

    cancel.cancel();
    task.await??;
    assert_wallet_fence_released(&env).await?;
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_restart_resumes_following_and_catches_up() -> Result<()> {
    let (env, activations, _, mut writer, _, _) =
        Box::pin(setup_canonical_chain("rt_rstart", 6, 4)).await?;
    let network = activations.network();
    let full_fixture = build_rich_chain_fixture(network, 9)?;

    let config = load_test_projector_config(&env, "runtime-restart-slot")?;
    let readiness_1 = Readiness::default();
    let cancel_1 = CancellationToken::new();
    let task_readiness_1 = readiness_1.clone();
    let task_cancel_1 = cancel_1.clone();
    let task_config_1 = config.clone();
    let task_1 = tokio::spawn(async move {
        run_owned_projector(&task_config_1, &task_readiness_1, task_cancel_1).await
    });

    wait_for_ready_height(&readiness_1, 6).await?;
    cancel_1.cancel();
    task_1.await??;
    assert_wallet_fence_released(&env).await?;

    let mut last_epoch = (ChainEpochId::new(1), 1_u64);
    for idx in 6..9 {
        let settled_tip = block_id_of(&full_fixture.facts[idx - 3]);
        last_epoch = append_canonical_block(
            &mut writer,
            &activations,
            &full_fixture.facts[idx],
            settled_tip,
        )
        .await?;
    }

    let readiness_2 = Readiness::default();
    let cancel_2 = CancellationToken::new();
    let task_readiness_2 = readiness_2.clone();
    let task_cancel_2 = cancel_2.clone();
    let task_config_2 = config.clone();
    let task_2 = tokio::spawn(async move {
        run_owned_projector(&task_config_2, &task_readiness_2, task_cancel_2).await
    });

    wait_for_ready_height(&readiness_2, 9).await?;
    let wallet_store = PostgresWalletStore::open(env.wallet_pool(), network, None).await?;
    assert!(wallet_store.snapshot().control().writer_generation >= 3);
    let oracle = run_from_scratch_oracle(
        network,
        &full_fixture.facts,
        block_id_of(&full_fixture.facts[5]),
        (last_epoch.0, last_epoch.1, 16),
    )?;
    let probe_keys = collect_probe_keys(&full_fixture, &oracle, 9);
    assert_pg_matches_oracle_all_families(&wallet_store, &oracle, probe_keys).await?;
    drop(wallet_store);

    cancel_2.cancel();
    task_2.await??;
    assert_wallet_fence_released(&env).await?;
    writer.release_lease().await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_projector_runtime_drops_readiness_on_fence_loss() -> Result<()> {
    let (env, _, _, writer, _, _) = Box::pin(setup_canonical_chain("rt_floss", 6, 4)).await?;

    let config = load_test_projector_config(&env, "runtime-fence-loss-1")?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let task_readiness = readiness.clone();
    let task_cancel = cancel.clone();
    let task_config = config.clone();
    let task = tokio::spawn(async move {
        run_owned_projector(&task_config, &task_readiness, task_cancel).await
    });

    wait_for_ready_height(&readiness, 6).await?;

    // Force-expire and preempt the wallet writer fence from another owner.
    env.client
        .execute_typed(
            &format!(
                "UPDATE {}.wallet_writer_fence \
                 SET lease_expires_at = clock_timestamp() - interval '1 second' \
                 WHERE id = 1",
                env.wallet_schema
            ),
            &[],
        )
        .await?;
    let preemptor_fence = PostgresWalletStore::claim_writer_fence(
        &env.wallet_pool(),
        "preemptor-owner",
        Duration::from_secs(30),
    )
    .await?;

    let outcome = tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .map_err(|_| eyre!("projector did not exit after fence loss"))??;
    let err = outcome
        .err()
        .ok_or_else(|| eyre!("expected fence loss error from projector"))?;
    assert!(
        matches!(
            err,
            ProjectorError::PostgresFollow(PostgresWalletFollowError::WalletStore {
                source: PostgresStoreError::WriterFenceLost { .. }
            })
        ),
        "unexpected error on fence loss: {err}"
    );
    let report = readiness.report();
    assert!(!report.is_ready);
    assert_eq!(report.cause, ReadinessCause::StorageUnavailable);

    PostgresWalletStore::release_writer_fence(&env.wallet_pool(), &preemptor_fence).await?;
    writer.release_lease().await?;
    env.cleanup().await
}
