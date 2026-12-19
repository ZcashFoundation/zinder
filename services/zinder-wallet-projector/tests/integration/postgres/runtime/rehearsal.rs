//! The wallet schema step of the migration rehearsal, from the projector's
//! side.
//!
//! This module compiles only with `--cfg zinder_migration_rehearsal`. That
//! binary's wallet schema is 2: it adds `rehearsal_settled_block`, a copy of
//! `settled_block_hash` that the projector fills with it. A wallet the
//! released binary built is at schema 1 and has no such table.

use std::time::Duration;

use eyre::{Result, eyre};
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHeight, UnixTimestampMillis};
use zinder_postgres::{
    PostgresPoolConfig, PostgresStoreError, PostgresWalletSnapshot, PostgresWalletStore,
    SchemaUpgrade, probe_ready_wallet_store, render_wallet_schema_ddl, upgrade_wallet_schema,
};
use zinder_runtime::{Readiness, ReadinessCause};
use zinder_store::schema_admission::{ReasonCode, SchemaVersion};
use zinder_wallet_projector::{
    postgres_build::build_postgres_wallet_from_canonical,
    runtime::{ProjectorConfig, ProjectorError, run_owned_projector},
};

use super::{
    PgBuildTestEnv, append_canonical_block, assert_wallet_fence_released, block_id_of,
    build_rich_chain_fixture, load_test_projector_config, setup_canonical_chain,
    wait_for_ready_height,
};
use crate::integration::postgres::{follow::build_fork_replacement_blocks, make_block_facts};

async fn number(env: &PgBuildTestEnv, sql: &str) -> Result<i64> {
    let sql = sql.replace("{wallet}", &env.wallet_schema);
    Ok(env.client.query_one(&sql, &[]).await?.get(0))
}

/// Rows that `rehearsal_settled_block` and `settled_block_hash` do not share,
/// in `left` and `right`, which may be one schema.
async fn differing_rows(env: &PgBuildTestEnv, left: &str, right: &str) -> Result<i64> {
    let sql = format!(
        "SELECT count(*) FROM (
             (TABLE {left}.rehearsal_settled_block EXCEPT TABLE {right}.settled_block_hash)
             UNION ALL
             (TABLE {right}.settled_block_hash EXCEPT TABLE {left}.rehearsal_settled_block)
         ) differing"
    );
    Ok(env.client.query_one(&sql, &[]).await?.get(0))
}

/// Leaves the wallet as the released binary builds it: at schema 1, without
/// the rehearsal's table.
async fn leave_wallet_at_schema_1(env: &PgBuildTestEnv) -> Result<()> {
    env.client
        .batch_execute(&format!(
            "DROP TABLE {wallet}.rehearsal_settled_block;
             UPDATE {wallet}.store_header_v1 SET schema_version = 1, compat_floor = 1;
             UPDATE {wallet}.wallet_control SET schema_version = 1;",
            wallet = env.wallet_schema
        ))
        .await?;
    Ok(())
}

fn is_waiting_for(outcome: &Result<impl Sized, PostgresStoreError>, expected: ReasonCode) -> bool {
    matches!(
        outcome,
        Err(PostgresStoreError::SchemaAdmissionWait { code }) if *code == expected
    )
}

/// Builds a wallet at schema 2 from the canonical store into its own schema
/// and returns the rows it does not share with the stepped wallet.
async fn rows_differing_from_a_fresh_build(env: &PgBuildTestEnv) -> Result<i64> {
    let network = zinder_core::Network::ZcashRegtest;
    let fresh = format!("{}_fresh", env.wallet_schema);
    zinder_testkit::postgres::drop_test_schema(&env.client, &fresh).await?;
    env.client
        .batch_execute(&render_wallet_schema_ddl(
            &fresh,
            &env.canonical_schema,
            network,
        )?)
        .await?;
    let mut options = env.build_options(network, 16, 4)?;
    options.wallet_pool =
        PostgresPoolConfig::new(secrecy::SecretString::from(env.url.clone()), &fresh);
    "fresh-build".clone_into(&mut options.writer_owner_id);
    drop(Box::pin(build_postgres_wallet_from_canonical(options)).await?);

    let stepped = &env.wallet_schema;
    let differing = differing_rows(env, stepped, &fresh).await?
        + differing_rows(env, &fresh, stepped).await?
        + differing_rows(env, &fresh, &fresh).await?;
    zinder_testkit::postgres::drop_test_schema(&env.client, &fresh).await?;
    Ok(differing)
}

type Projector = (
    Readiness,
    CancellationToken,
    tokio::task::JoinHandle<Result<(), ProjectorError>>,
);

fn spawn_projector(config: &ProjectorConfig) -> Projector {
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let task = tokio::spawn({
        let (config, readiness, cancel) = (config.clone(), readiness.clone(), cancel.clone());
        async move { run_owned_projector(&config, &readiness, cancel).await }
    });
    (readiness, cancel, task)
}

/// Requires readers and the running projector to wait for the owner, and
/// neither to exit or write.
async fn assert_waiting_for_the_owner(
    env: &PgBuildTestEnv,
    (readiness, _, projector): &Projector,
) -> Result<()> {
    let network = zinder_core::Network::ZcashRegtest;
    let required = ReasonCode::MigrationRequired;
    assert!(is_waiting_for(
        &PostgresWalletStore::open(env.wallet_pool(), network, None).await,
        required
    ));
    assert!(is_waiting_for(
        &probe_ready_wallet_store(&env.wallet_pool(), network).await,
        required
    ));
    // The snapshot the query and lightwalletd readers pin.
    let pinned = PostgresWalletSnapshot::open(env.wallet_pool(), network).await;
    assert!(
        pinned
            .as_ref()
            .is_err_and(PostgresStoreError::is_awaiting_store)
    );
    assert!(is_waiting_for(&pinned, required));
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert!(!projector.is_finished(), "the projector exited");
    let waiting = readiness.report();
    assert!(!waiting.is_ready);
    assert_eq!(waiting.cause, ReadinessCause::StorageUnavailable);
    assert_eq!(
        number(
            env,
            "SELECT count(*) FROM {wallet}.wallet_control \
             WHERE schema_version = 1 AND source_tip_height = 6"
        )
        .await?,
        1,
        "a waiting projector writes nothing"
    );
    Ok(())
}

/// Requires the stepped wallet's new table to hold every settled block, and
/// to equal a fresh build's.
async fn assert_table_maintained(env: &PgBuildTestEnv, settled_at_step: i64) -> Result<()> {
    let stepped = &env.wallet_schema;
    let settled = number(env, "SELECT count(*) FROM {wallet}.settled_block_hash").await?;
    assert_eq!(settled, 8);
    assert!(settled > settled_at_step, "no block settled after the step");
    assert_eq!(
        number(env, "SELECT count(*) FROM {wallet}.rehearsal_settled_block").await?,
        settled
    );
    assert_eq!(differing_rows(env, stepped, stepped).await?, 0);
    assert_eq!(rows_differing_from_a_fresh_build(env).await?, 0);
    Ok(())
}

/// An upgraded projector and its readers wait for the owner's wallet step.
///
/// They then open the wallet and serve. Blocks, settlement and a reorg after
/// the step leave the new table equal to a fresh schema-2 build.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn the_projector_waits_for_the_wallet_step_and_then_maintains_its_table() -> Result<()> {
    let (env, activations, _, mut writer, _, _) =
        Box::pin(setup_canonical_chain("rt_step", 6, 4)).await?;
    let network = activations.network();
    let chain = build_rich_chain_fixture(network, 9)?;
    let config = load_test_projector_config(&env, "rehearsal-slot")?;

    // A wallet built through height 6, then left as the released binary
    // builds it.
    let (build_readiness, build_cancel, build) = spawn_projector(&config);
    wait_for_ready_height(&build_readiness, 6).await?;
    build_cancel.cancel();
    build.await??;
    assert_wallet_fence_released(&env).await?;
    leave_wallet_at_schema_1(&env).await?;

    let projector = spawn_projector(&config);
    for idx in 6..9 {
        let settled_tip = block_id_of(&chain.facts[idx - 3]);
        append_canonical_block(&mut writer, &activations, &chain.facts[idx], settled_tip).await?;
    }
    assert_waiting_for_the_owner(&env, &projector).await?;
    let (readiness, cancel, projector) = projector;

    // The owner's step, as `zinder migrate apply` runs it.
    let settled_at_step = number(&env, "SELECT count(*) FROM {wallet}.settled_block_hash").await?;
    assert_eq!(
        upgrade_wallet_schema(&env.wallet_pool(), &env.canonical_schema, network).await?,
        SchemaUpgrade::Finished(SchemaVersion::new(2).ok_or_else(|| eyre!("schema 2"))?)
    );
    assert_eq!(
        upgrade_wallet_schema(&env.wallet_pool(), &env.canonical_schema, network).await?,
        SchemaUpgrade::NotNeeded
    );

    // The waiting projector opens the wallet and catches up, through the
    // blocks that settled while it waited.
    wait_for_ready_height(&readiness, 9).await?;
    drop(PostgresWalletStore::open(env.wallet_pool(), network, None).await?);
    drop(PostgresWalletSnapshot::open(env.wallet_pool(), network).await?);
    assert!(probe_ready_wallet_store(&env.wallet_pool(), network).await?);

    // A reorg of the tip, then a block that settles two more.
    let fork = build_fork_replacement_blocks(&activations, block_id_of(&chain.facts[7]), 10, 0x05)?;
    let fork_tip = fork
        .facts
        .last()
        .map(block_id_of)
        .ok_or_else(|| eyre!("empty fork"))?;
    writer
        .commit_live_replacement(
            BlockHeight::new(9),
            fork.build_blocks,
            &activations,
            UnixTimestampMillis::new(1_700_000_010_000),
        )
        .await?;
    wait_for_ready_height(&readiness, 10).await?;
    let next = make_block_facts(11, fork_tip.hash, 0x77, Vec::new());
    let settled_tip = block_id_of(&chain.facts[7]);
    append_canonical_block(&mut writer, &activations, &next, settled_tip).await?;
    wait_for_ready_height(&readiness, 11).await?;
    assert_table_maintained(&env, settled_at_step).await?;

    cancel.cancel();
    projector.await??;
    assert_wallet_fence_released(&env).await?;
    writer.release_lease().await?;
    env.cleanup().await
}
