//! A candidate writer's fence claim, and the mempool writer beside it,
//! against a schema owner that ends the writer terms for blocking work.
//!
//! Each fixture provisions a candidate store as
//! [`super::runtime_admission`] does. The owner is the test's own SQL under
//! the owner contract: one transaction takes the writer fence row, ends the
//! canonical and mempool terms, and then records its step or work.

use std::time::Duration;

use eyre::{Result, eyre};
use tokio::task::JoinHandle;
use tokio_postgres::Transaction;
use zinder_core::{BlockId, UnixTimestampMillis};
use zinder_postgres::{
    PostgresCanonicalWriter, PostgresMempoolDelta, PostgresMempoolWriter, PostgresStoreError,
    PostgresWriterConfig,
};
use zinder_store::CanonicalReorgPolicy;
use zinder_store::schema_admission::ReasonCode;

use super::runtime_admission::{
    END_LEASE_TERM, Expected, OwnerSession, assert_claim_rolled_back, assert_opens_fail_unchanged,
    open_candidate_writer_with, schema_sql,
};
use super::{PostgresTestEnv, make_mempool_entry, wait_for_lock_waiter};

/// An unfinished blocking step from the fixture's schema 1 to 2.
const RECORD_BLOCKING_STEP: &str = "INSERT INTO {schema}.schema_migrations \
     (from_schema, to_schema, compat_floor, step_checksum) \
     VALUES (1, 2, 1, decode(repeat('5a', 32), 'hex'))";

/// Ends only the canonical lease term, which the owner contract forbids
/// on its own.
const END_CANONICAL_TERM_ONLY: &str = "UPDATE {schema}.canonical_writer_fence \
     SET lease_term = lease_term + 1, \
         lease_expires_at = clock_timestamp() - interval '1 millisecond' \
     WHERE id = 1";

const WAIT: Duration = Duration::from_secs(30);

/// A READY store whose owner provisioned the header the binary admits.
async fn candidate_store(slug: &str) -> Result<PostgresTestEnv> {
    let env = PostgresTestEnv::setup(slug).await?;
    env.build_released().await?;
    env.provision_owner(Some(("canonical", "zcash-regtest", 1, 1)))
        .await?;
    Ok(env)
}

fn spawn_open(config: PostgresWriterConfig) -> JoinHandle<Result<PostgresCanonicalWriter>> {
    tokio::spawn(async move {
        open_candidate_writer_with(config, CanonicalReorgPolicy::new(10)?)
            .await
            .map_err(eyre::Report::from)
    })
}

fn is_fence_lost<T>(outcome: &Result<T, PostgresStoreError>) -> bool {
    matches!(outcome, Err(PostgresStoreError::WriterFenceLost { .. }))
}

/// Waits until `count` backends wait for `pid`, directly or behind another
/// waiter, as a second update of one row waits behind the first.
///
/// It reads `pg_locks`, which, unlike `pg_stat_activity`, gives no
/// snapshot that the caller's open transaction would keep.
async fn wait_for_lock_waiters(lock: &Transaction<'_>, pid: i32, count: i64) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: i64 = lock
                .query_one(
                    "WITH RECURSIVE waiting AS ( \
                         SELECT DISTINCT pid FROM pg_locks WHERE NOT granted), \
                     waiter(pid) AS ( \
                         SELECT pid FROM waiting WHERE $1 = ANY(pg_blocking_pids(pid)) \
                         UNION \
                         SELECT waiting.pid FROM waiting, waiter \
                         WHERE waiter.pid = ANY(pg_blocking_pids(waiting.pid))) \
                     SELECT count(*) FROM waiter",
                    &[&pid],
                )
                .await?
                .get(0);
            if waiting >= count {
                return Ok::<(), tokio_postgres::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok(())
}

/// Where a dropped claim waits.
#[derive(Clone, Copy, Debug)]
enum ClaimStall {
    /// The fence write, after the claim observed the fence.
    FenceWrite,
    /// The recheck's inspection, after the fence write.
    Recheck,
}

/// Starts a candidate open, drops it while it waits at `stall`, and then
/// releases what held it.
async fn drop_open_stalled_at(
    env: &PostgresTestEnv,
    stall: ClaimStall,
    config: PostgresWriterConfig,
) -> Result<()> {
    let mut gate = OwnerSession::connect(env).await?;
    let mut blocker = OwnerSession::connect(env).await?;
    let opening = match stall {
        ClaimStall::FenceWrite => {
            // SHARE admits the claim's FOR UPDATE observation and stops its
            // UPDATE of the fence.
            let (txn, pid) = blocker
                .begin("LOCK TABLE {schema}.canonical_writer_fence IN SHARE MODE")
                .await?;
            let opening = spawn_open(config);
            wait_for_lock_waiter(&txn, pid).await?;
            opening.abort();
            let dropped = opening.await;
            txn.rollback().await?;
            dropped
        }
        ClaimStall::Recheck => {
            // The gate holds the claim after its preflight, while the
            // blocker takes the header the recheck reads.
            let (gate_txn, gate_pid) = gate
                .begin("SELECT 1 FROM {schema}.canonical_writer_fence WHERE id = 1 FOR UPDATE")
                .await?;
            let opening = spawn_open(config);
            wait_for_lock_waiter(&gate_txn, gate_pid).await?;
            let (txn, pid) = blocker
                .begin("LOCK TABLE {schema}.store_header IN ACCESS EXCLUSIVE MODE")
                .await?;
            gate_txn.rollback().await?;
            wait_for_lock_waiter(&txn, pid).await?;
            opening.abort();
            let dropped = opening.await;
            txn.rollback().await?;
            dropped
        }
    };
    assert!(
        opening.is_err_and(|join| join.is_cancelled()),
        "{stall:?}: the open finished before it was dropped"
    );
    gate.close();
    blocker.close();
    Ok(())
}

async fn fence_term(env: &PostgresTestEnv) -> Result<i64> {
    env.count_query("SELECT lease_term FROM {schema}.canonical_writer_fence WHERE id = 1")
        .await
}

/// Requires the fence to still show the builder's lease, ended at `term`,
/// so no claim committed since the owner's.
async fn assert_owner_holds_ended_term(env: &PostgresTestEnv, term: i64, case: &str) -> Result<()> {
    assert_eq!(
        env.count_query(&format!(
            "SELECT count(*) FROM {{schema}}.canonical_writer_fence \
             WHERE owner_id = 'builder' AND lease_term = {term} \
               AND lease_expires_at < clock_timestamp()"
        ))
        .await?,
        1,
        "{case}: a claim committed"
    );
    Ok(())
}

/// A candidate claim dropped before it could commit binds no retry.
///
/// The caller drops the open after its claim observed the fence. The owner
/// then ends the lease term, and the same configuration opens: the dropped
/// claim saved no observation that binds the retry to the ended term.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_dropped_candidate_claim_leaves_the_same_configuration_retryable() -> Result<()> {
    for (slug, stall) in [
        ("rt_writer_cancel_write", ClaimStall::FenceWrite),
        ("rt_writer_cancel_recheck", ClaimStall::Recheck),
    ] {
        let env = candidate_store(slug).await?;
        let config = env.candidate_writer_config("candidate");
        let term = fence_term(&env).await?;
        drop_open_stalled_at(&env, stall, config.clone()).await?;

        // The owner's update waits for the dropped claim's backend to roll
        // back.
        let mut owner = OwnerSession::connect(&env).await?;
        let (txn, _) = owner.begin(END_LEASE_TERM).await?;
        txn.commit().await?;
        assert_owner_holds_ended_term(&env, term + 1, &format!("{stall:?}")).await?;

        let writer = open_candidate_writer_with(config, CanonicalReorgPolicy::new(10)?)
            .await
            .map_err(|error| eyre!("{stall:?}: the retry did not open: {error:?}"))?;
        writer.release_lease().await?;
        owner.close();
        env.cleanup().await?;
    }
    Ok(())
}

/// A required table the owner moves after the preflight refuses the claim.
///
/// The owner moves it while it holds the fence. The claim checks the tables
/// in its own transaction after the recheck, so it rolls back whether or
/// not the owner recorded a step, and the same configuration opens once the
/// owner finishes.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_required_table_moved_after_preflight_rolls_back_the_claim() -> Result<()> {
    const MOVE_AWAY: &str = "ALTER TABLE {schema}.live_tail_block RENAME TO live_tail_block_moved";
    const MOVE_BACK: &str = "ALTER TABLE {schema}.live_tail_block_moved RENAME TO live_tail_block";
    let env = candidate_store("rt_writer_inventory").await?;
    let config = env.candidate_writer_config("candidate");
    let mut owner = OwnerSession::connect(&env).await?;
    let term = fence_term(&env).await?;

    // With no step recorded, the recheck still opens the writer, and the
    // table check refuses the claim.
    let (txn, pid) = owner.begin(END_LEASE_TERM).await?;
    let opening = spawn_open(config.clone());
    wait_for_lock_waiter(&txn, pid).await?;
    txn.batch_execute(&schema_sql(&env, MOVE_AWAY)).await?;
    txn.commit().await?;
    match tokio::time::timeout(WAIT, opening).await?? {
        Err(error) => assert!(
            matches!(
                error.downcast_ref::<PostgresStoreError>(),
                Some(PostgresStoreError::AdmissionRefused { reason })
                    if reason.contains("live_tail_block")
            ),
            "{error:?}"
        ),
        Ok(_) => return Err(eyre!("a claim without a required table opened the writer")),
    }
    assert_owner_holds_ended_term(&env, term + 1, "after the moved table").await?;

    // With a step recorded beside the move, the recheck rolls back first.
    let (txn, _) = owner
        .begin(&format!("{END_LEASE_TERM}; {MOVE_BACK}"))
        .await?;
    txn.commit().await?;
    let (txn, pid) = owner.begin(END_LEASE_TERM).await?;
    let opening = spawn_open(config.clone());
    wait_for_lock_waiter(&txn, pid).await?;
    txn.batch_execute(&schema_sql(
        &env,
        &format!("{RECORD_BLOCKING_STEP}; {MOVE_AWAY}"),
    ))
    .await?;
    txn.commit().await?;
    assert_claim_rolled_back(tokio::time::timeout(WAIT, opening).await??.map(drop))?;
    assert_owner_holds_ended_term(&env, term + 3, "after the recorded step").await?;
    assert_opens_fail_unchanged(
        &env,
        Expected::Waits(ReasonCode::MigrationInProgress),
        "during the step",
    )
    .await?;

    // The owner finishes the step under another term; the same instance
    // opens on the newer header.
    let (txn, _) = owner
        .begin(&format!(
            "{END_LEASE_TERM}; {MOVE_BACK}; \
             UPDATE {{schema}}.schema_migrations SET finished_at = now(); \
             UPDATE {{schema}}.store_header SET schema_version = 2"
        ))
        .await?;
    txn.commit().await?;
    let writer = open_candidate_writer_with(config, CanonicalReorgPolicy::new(10)?).await?;
    writer.release_lease().await?;
    owner.close();
    env.cleanup().await
}

/// One delta that adds the transaction `seed`.
fn adding(writer: &PostgresCanonicalWriter, seed: u8) -> Result<PostgresMempoolDelta> {
    Ok(PostgresMempoolDelta {
        added: vec![(
            make_mempool_entry(seed, 64, writer.visible_epoch())?,
            UnixTimestampMillis::new(1_700_000_000_000),
        )],
        invalidated: Vec::new(),
        mined: Vec::new(),
    })
}

async fn live_mempool_rows(env: &PostgresTestEnv) -> Result<i64> {
    env.count_query("SELECT count(*) FROM {schema}.mempool_tx")
        .await
}

async fn mempool_writer_term(env: &PostgresTestEnv) -> Result<i64> {
    env.count_query("SELECT writer_term FROM {schema}.mempool_writer_state WHERE id = 1")
        .await
}

/// Opens a candidate writer and its mempool writer, which certifies a
/// snapshot of the transaction `seed` at the writer's tip.
async fn open_active_mempool(
    env: &PostgresTestEnv,
    seed: u8,
) -> Result<(PostgresCanonicalWriter, PostgresMempoolWriter)> {
    let writer = open_candidate_writer_with(
        env.candidate_writer_config("candidate"),
        CanonicalReorgPolicy::new(10)?,
    )
    .await?;
    let mut mempool = writer.open_mempool_writer().await?;
    let epoch = writer.visible_epoch();
    mempool
        .replace_snapshot(
            &[make_mempool_entry(seed, 64, epoch)?],
            &[],
            UnixTimestampMillis::new(1_700_000_000_000),
            BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
        )
        .await?;
    Ok((writer, mempool))
}

async fn certified_mempool_tips(env: &PostgresTestEnv) -> Result<i64> {
    env.count_query(
        "SELECT count(*) FROM {schema}.mempool_writer_state \
         WHERE id = 1 AND certified_tip_height IS NOT NULL",
    )
    .await
}

/// The owner's transaction stops the active mempool writer.
///
/// Mempool writes fence only on their own term, so ending the canonical
/// term alone leaves the active mempool writer writing and certified. The
/// owner contract therefore ends the mempool term in the same transaction,
/// after which no write, heartbeat, or reacquisition of the earlier writer
/// succeeds, and readers see no certified snapshot.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_owner_ending_the_writer_terms_stops_the_active_mempool_writer() -> Result<()> {
    let env = candidate_store("rt_writer_mempool").await?;
    let mut owner = OwnerSession::connect(&env).await?;
    let (writer, mut mempool) = open_active_mempool(&env, 1).await?;
    let heartbeat = mempool.heartbeat();

    let (txn, _) = owner.begin(END_CANONICAL_TERM_ONLY).await?;
    txn.commit().await?;
    mempool.apply_delta(&adding(&writer, 2)?, 100).await?;
    heartbeat.refresh().await?;
    assert!(
        is_fence_lost(&writer.open_mempool_writer().await.map(drop)),
        "the ended canonical term acquired the mempool lease"
    );
    assert_eq!(live_mempool_rows(&env).await?, 2);
    assert_eq!(certified_mempool_tips(&env).await?, 1);

    let term_before = mempool_writer_term(&env).await?;
    let (txn, _) = owner.begin(END_LEASE_TERM).await?;
    txn.batch_execute(&schema_sql(&env, RECORD_BLOCKING_STEP))
        .await?;
    txn.commit().await?;
    assert!(is_fence_lost(
        &mempool.apply_delta(&adding(&writer, 3)?, 100).await
    ));
    assert!(is_fence_lost(&heartbeat.refresh().await));
    assert!(is_fence_lost(&mempool.refresh_heartbeat().await));
    assert!(is_fence_lost(&writer.open_mempool_writer().await.map(drop)));
    assert_eq!(
        live_mempool_rows(&env).await?,
        2,
        "a fenced write committed"
    );
    assert_eq!(mempool_writer_term(&env).await?, term_before + 1);
    assert_eq!(certified_mempool_tips(&env).await?, 0);
    owner.close();
    env.cleanup().await
}

/// Mempool work that races the owner's transaction fails once it commits.
///
/// A reacquisition waits on the fence row the owner holds, and a write's
/// final fence and a heartbeat wait on the mempool row. None of them
/// changes a row.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn mempool_work_racing_the_owner_fails_after_it_commits() -> Result<()> {
    let env = candidate_store("rt_writer_mempool_race").await?;
    let mut owner = OwnerSession::connect(&env).await?;
    let (writer, mempool) = open_active_mempool(&env, 1).await?;
    let term_before = mempool_writer_term(&env).await?;
    let heartbeat = mempool.heartbeat();
    let delta = adding(&writer, 2)?;

    let (txn, pid) = owner.begin(END_LEASE_TERM).await?;
    let reacquiring = tokio::spawn(async move {
        let outcome = writer.open_mempool_writer().await.map(drop);
        (writer, outcome)
    });
    let writing = tokio::spawn(async move {
        let mut mempool = mempool;
        mempool.apply_delta(&delta, 100).await
    });
    let renewing = tokio::spawn(async move { heartbeat.refresh().await });
    wait_for_lock_waiters(&txn, pid, 3).await?;
    txn.batch_execute(&schema_sql(&env, RECORD_BLOCKING_STEP))
        .await?;
    txn.commit().await?;

    let (writer, reacquired) = tokio::time::timeout(WAIT, reacquiring).await??;
    assert!(is_fence_lost(&reacquired), "{reacquired:?}");
    let written = tokio::time::timeout(WAIT, writing).await??;
    assert!(is_fence_lost(&written), "{written:?}");
    let renewed = tokio::time::timeout(WAIT, renewing).await??;
    assert!(is_fence_lost(&renewed), "{renewed:?}");
    assert_eq!(
        live_mempool_rows(&env).await?,
        1,
        "a fenced write committed"
    );
    assert_eq!(mempool_writer_term(&env).await?, term_before + 1);
    drop(writer);
    owner.close();
    env.cleanup().await
}
