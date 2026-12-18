//! Header admission in a retained snapshot's reads.
//!
//! The tests cover every SQL read path of a retained
//! [`PostgresCanonicalSnapshot`], the owner synchronization it relies on,
//! the inventory in the admitted snapshot, and refusals on a standby behind
//! the reader's opening position.
//!
//! Each fixture builds a READY store with the real builder. An owner transaction that records a blocking step
//! takes the writer fence row and the mempool writer row, ending both
//! writer terms, and then the header table `ACCESS EXCLUSIVE`, in the order
//! the storage architecture requires.

use zinder_postgres::PostgresCanonicalSnapshot;
use zinder_store::schema_admission::ReasonCode;

use super::replica_admission::{
    ProxiedReader, connect, refresh_after_switch, wait_for_pause, wait_for_replay,
};
use super::runtime_admission::END_LEASE_TERM;
use super::*;

const NETWORK: Network = Network::ZcashRegtest;

/// The owner's header table and ledger, with a canonical header at schema
/// 1 and floor 1.
const OWNER_PROVISIONING: &str = "CREATE TABLE {schema}.store_header_v1 (
        id SMALLINT,
        identity TEXT,
        network TEXT,
        schema_version INT4,
        compat_floor INT4
    );
    CREATE TABLE {schema}.schema_migrations_v1 (
        from_schema INT4,
        to_schema INT4,
        compat_floor INT4,
        step_checksum BYTEA,
        step_compatibility TEXT DEFAULT 'blocking',
        completed_units INT8,
        total_units INT8,
        started_at TIMESTAMPTZ DEFAULT now(),
        finished_at TIMESTAMPTZ
    );
    INSERT INTO {schema}.store_header_v1 VALUES (1, 'canonical', 'zcash-regtest', 1, 1);";

/// What an owner runs before it records a blocking step: it ends both
/// writer terms under the fence and mempool writer rows, and then takes
/// the header table, in that order.
fn lock_header() -> String {
    format!("{END_LEASE_TERM}; LOCK TABLE {{schema}}.store_header_v1 IN ACCESS EXCLUSIVE MODE")
}

/// Records an unfinished blocking step from schema 1 to 2.
const RECORD_BLOCKING_STEP: &str = "INSERT INTO {schema}.schema_migrations_v1 \
     (from_schema, to_schema, compat_floor, step_checksum, step_compatibility) \
     VALUES (1, 2, 1, decode(repeat('5a', 32), 'hex'), 'blocking')";

/// Builds a READY store and releases its writer lease.
async fn build_released(slug: &str) -> Result<PostgresTestEnv> {
    let env = PostgresTestEnv::setup(slug).await?;
    let writer = build_test_writer(
        env.writer_config("builder", 2, Duration::from_secs(60)),
        CanonicalReorgPolicy::new(10)?,
    )
    .await?;
    writer.release_lease().await?;
    Ok(env)
}

async fn open_reader(
    config: PostgresReaderConfig,
) -> Result<(PostgresCanonicalReader, PostgresCanonicalSnapshot)> {
    let (reader, snapshot, _) = PostgresCanonicalReader::open(config).await?;
    Ok((reader, snapshot))
}

/// The snapshot's three SQL read paths: a pinned single statement, a
/// transaction body, and an unpinned single statement.
#[derive(Clone, Copy, Debug)]
enum ReadPath {
    Pinned,
    Transaction,
    Statement,
}

const READ_PATHS: [ReadPath; 3] = [ReadPath::Pinned, ReadPath::Transaction, ReadPath::Statement];

impl ReadPath {
    async fn read(self, snapshot: &PostgresCanonicalSnapshot) -> Result<(), PostgresStoreError> {
        match self {
            Self::Pinned => snapshot
                .compact_block_at(BlockHeight::new(2))
                .await
                .map(drop),
            Self::Transaction => snapshot.displaced_block_count().await.map(drop),
            Self::Statement => snapshot.published_standard_fee().await.map(drop),
        }
    }
}

/// Requires every read path of `snapshot` to succeed.
async fn assert_reads_serve(snapshot: &PostgresCanonicalSnapshot, case: &str) -> Result<()> {
    for path in READ_PATHS {
        path.read(snapshot)
            .await
            .map_err(|error| eyre!("{case}: {path:?} read failed: {error:?}"))?;
    }
    Ok(())
}

/// Requires every read path of `snapshot` to wait on an unfinished step.
async fn assert_reads_wait(snapshot: &PostgresCanonicalSnapshot, case: &str) -> Result<()> {
    for path in READ_PATHS {
        let outcome = path.read(snapshot).await;
        eyre::ensure!(
            matches!(
                outcome,
                Err(PostgresStoreError::SchemaAdmissionWait {
                    code: ReasonCode::MigrationInProgress
                })
            ),
            "{case}: {path:?} read must wait on the step: {outcome:?}"
        );
    }
    Ok(())
}

/// An owner's session on the primary.
struct Owner {
    client: tokio_postgres::Client,
    driver: tokio::task::JoinHandle<()>,
    schema: String,
}

impl Owner {
    async fn connect(env: &PostgresTestEnv) -> Result<Self> {
        let (client, driver) = connect(env.write_url.expose_secret()).await?;
        Ok(Self {
            client,
            driver,
            schema: env.schema_name.clone(),
        })
    }

    /// Starts a transaction that runs `sql` first, and returns it with its
    /// backend pid.
    async fn begin(&mut self, sql: &str) -> Result<(Transaction<'_>, i32)> {
        let sql = sql.replace("{schema}", &self.schema);
        let txn = self.client.transaction().await?;
        let pid: i32 = txn.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
        txn.batch_execute(&sql).await?;
        Ok((txn, pid))
    }

    fn close(self) {
        drop(self.client);
        self.driver.abort();
    }
}

/// A retained snapshot serves no versioned row during a blocking step.
///
/// The step is recorded after the snapshot was issued. Every read path
/// waits on it, before and after a refresh waits on it. The snapshot
/// serves again through an online step and after the step finishes.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_retained_snapshot_waits_on_a_blocking_step_recorded_after_it_was_issued() -> Result<()> {
    let env = build_released("rs_admit_retained").await?;
    let (reader, snapshot) = open_reader(env.reader_config(NETWORK, false)).await?;
    assert_reads_serve(&snapshot, "before the step").await?;

    env.execute_sql(&format!("{}; {RECORD_BLOCKING_STEP}", lock_header()))
        .await?;
    assert_reads_wait(&snapshot, "blocking step").await?;
    let refreshed = reader.refresh_snapshot().await.map(drop);
    eyre::ensure!(
        matches!(
            refreshed,
            Err(PostgresStoreError::SchemaAdmissionWait { .. })
        ),
        "the refresh must wait on the step: {refreshed:?}"
    );
    assert_reads_wait(&snapshot, "after a refresh waited").await?;

    // An online step keeps the snapshot's header serving.
    env.execute_sql("UPDATE {schema}.schema_migrations_v1 SET step_compatibility = 'online'")
        .await?;
    assert_reads_serve(&snapshot, "online step").await?;

    // A finished step that still admits the header serves both the
    // retained snapshot and a refresh; nothing was latched.
    env.execute_sql(
        "UPDATE {schema}.schema_migrations_v1 SET step_compatibility = 'blocking', \
             finished_at = now(); \
         UPDATE {schema}.store_header_v1 SET schema_version = 2",
    )
    .await?;
    assert_reads_serve(&snapshot, "finished step").await?;
    let (refreshed, _) = reader.refresh_snapshot().await?;
    assert_reads_serve(&refreshed, "refreshed after the step").await?;
    env.cleanup().await
}

/// Requires every read path of `snapshot` to fail.
async fn assert_reads_refuse(snapshot: &PostgresCanonicalSnapshot, case: &str) -> Result<()> {
    for path in READ_PATHS {
        let outcome = path.read(snapshot).await;
        eyre::ensure!(outcome.is_err(), "{case}: {path:?} read served");
    }
    Ok(())
}

/// A retained snapshot does not trust a ledger that cannot show every step.
///
/// The unchanged header alone would pass the fast check in each case, so
/// the read inspects the store, which refuses it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_retained_snapshot_refuses_a_ledger_it_cannot_trust() -> Result<()> {
    for (slug, change) in [
        (
            "rs_admit_view",
            "ALTER TABLE {schema}.schema_migrations_v1 RENAME TO hidden_migrations; \
             CREATE VIEW {schema}.schema_migrations_v1 AS \
                 SELECT * FROM {schema}.hidden_migrations WHERE false",
        ),
        (
            "rs_admit_invalid_step",
            "INSERT INTO {schema}.schema_migrations_v1 \
                 (from_schema, to_schema, compat_floor, step_checksum, step_compatibility) \
             VALUES (5, 6, 1, decode(repeat('5a', 32), 'hex'), 'online')",
        ),
    ] {
        let env = build_released(slug).await?;
        let (_reader, snapshot) = open_reader(env.reader_config(NETWORK, false)).await?;
        assert_reads_serve(&snapshot, slug).await?;
        env.execute_sql(change).await?;
        assert_reads_refuse(&snapshot, slug).await?;
        env.cleanup().await?;
    }
    Ok(())
}

/// A row-level security policy that hides the owner's blocking step from
/// the reader's role does not let a retained snapshot or a mempool reader
/// keep serving.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_policy_that_hides_a_blocking_step_stops_retained_reads() -> Result<()> {
    let env = build_released("rs_admit_policy").await?;
    let role = format!("{}_reader", env.schema_name);
    env.execute_sql(&format!(
        "CREATE ROLE {role}; GRANT USAGE ON SCHEMA {{schema}} TO {role}; \
         GRANT SELECT ON ALL TABLES IN SCHEMA {{schema}} TO {role}"
    ))
    .await?;
    let checked = check_hidden_step(&env, &role).await;
    env.execute_sql(&format!("DROP OWNED BY {role}; DROP ROLE {role}"))
        .await?;
    checked?;
    env.cleanup().await
}

async fn check_hidden_step(env: &PostgresTestEnv, role: &str) -> Result<()> {
    let mut url = url::Url::parse(env.write_url.expose_secret())?;
    url.query_pairs_mut()
        .append_pair("options", &format!("-crole={role}"));
    let mut config = env.reader_config(NETWORK, false);
    config.pool.database_url = SecretString::from(url.to_string());
    let (_reader, snapshot) = open_reader(config).await?;
    assert_reads_serve(&snapshot, "before the policy").await?;
    env.execute_sql(&format!(
        "{}; {RECORD_BLOCKING_STEP}; \
         ALTER TABLE {{schema}}.schema_migrations_v1 ENABLE ROW LEVEL SECURITY",
        lock_header()
    ))
    .await?;
    assert_reads_refuse(&snapshot, "hidden step").await
}

/// A mempool reader serves only while the header admits its binary.
///
/// The test leaves the mempool writer's lease live, so only the header
/// decision can stop the reads. An online step keeps them serving; a
/// blocking step, a raised floor, and a hidden ledger stop every one.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_mempool_reader_stops_when_the_header_no_longer_admits_it() -> Result<()> {
    let env = PostgresTestEnv::setup("rs_admit_mempool").await?;
    let writer = build_test_writer(
        env.writer_config("builder", 2, Duration::from_secs(60)),
        CanonicalReorgPolicy::new(10)?,
    )
    .await?;
    publish_fixture_mempool(&writer).await?;
    let (reader, _snapshot) = open_reader(env.reader_config(NETWORK, false)).await?;
    let mempool = reader.mempool_reader();
    assert_mempool_serves(&mempool, "before any step").await?;

    for (case, change, undo) in [
        (
            "blocking step",
            RECORD_BLOCKING_STEP,
            "DELETE FROM {schema}.schema_migrations_v1",
        ),
        (
            "raised floor",
            "UPDATE {schema}.store_header_v1 SET schema_version = 2, compat_floor = 2",
            "UPDATE {schema}.store_header_v1 SET schema_version = 1, compat_floor = 1",
        ),
        (
            "ledger policy",
            "ALTER TABLE {schema}.schema_migrations_v1 ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE {schema}.schema_migrations_v1 DISABLE ROW LEVEL SECURITY",
        ),
    ] {
        env.execute_sql(change).await?;
        assert_mempool_unavailable(&mempool, case).await?;
        env.execute_sql(undo).await?;
        assert_mempool_serves(&mempool, case).await?;
    }
    env.execute_sql(&RECORD_BLOCKING_STEP.replace("'blocking'", "'online'"))
        .await?;
    assert_mempool_serves(&mempool, "online step").await?;
    drop(writer);
    env.cleanup().await
}

async fn assert_mempool_serves(
    mempool: &zinder_postgres::PostgresMempoolReader,
    case: &str,
) -> Result<()> {
    let page = mempool
        .snapshot_page(None, NonZeroU32::MIN, 4096)
        .await
        .map_err(|error| eyre!("{case}: the snapshot failed: {error:?}"))?;
    eyre::ensure!(page.entries.len() == 1, "{case}: the entry is missing");
    mempool.uncertified_for().await?;
    mempool.latest_event_sequence().await?;
    mempool.events_after(None, NonZeroU32::MIN).await?;
    Ok(())
}

async fn assert_mempool_unavailable(
    mempool: &zinder_postgres::PostgresMempoolReader,
    case: &str,
) -> Result<()> {
    let txid = zinder_core::TransactionId::from_bytes([1; 32]);
    let limit = NonZeroU32::MIN;
    for (read, outcome) in [
        (
            "snapshot",
            mempool.snapshot_page(None, limit, 4096).await.map(drop),
        ),
        ("loss", mempool.uncertified_for().await.map(drop)),
        ("tail", mempool.latest_event_sequence().await.map(drop)),
        ("events", mempool.events_after(None, limit).await.map(drop)),
        ("lookup", mempool.transaction_lookup(txid).await.map(drop)),
    ] {
        eyre::ensure!(
            matches!(outcome, Err(PostgresStoreError::MempoolUnavailable)),
            "{case}: the mempool {read} read must be unavailable: {outcome:?}"
        );
    }
    Ok(())
}

/// A read that asks for the header lock while the owner records a blocking
/// step under it takes its snapshot only after the owner commits, so it
/// sees the step instead of the state before it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_read_queued_behind_the_owner_sees_the_step_the_owner_commits() -> Result<()> {
    let env = build_released("rs_admit_queued").await?;
    let (reader, snapshot) = open_reader(env.reader_config(NETWORK, false)).await?;
    let reader = Arc::new(reader);
    let mut owner = Owner::connect(&env).await?;
    for path in READ_PATHS {
        let (txn, pid) = owner.begin(&lock_header()).await?;
        let queued = snapshot.clone();
        let read = tokio::spawn(async move { path.read(&queued).await });
        wait_for_lock_waiter(&txn, pid).await?;
        txn.batch_execute(&RECORD_BLOCKING_STEP.replace("{schema}", &env.schema_name))
            .await?;
        txn.commit().await?;
        let outcome = tokio::time::timeout(Duration::from_secs(30), read).await??;
        eyre::ensure!(
            matches!(outcome, Err(PostgresStoreError::SchemaAdmissionWait { .. })),
            "{path:?}: a read queued behind the owner served the state before the step: \
             {outcome:?}"
        );
        env.execute_sql("DELETE FROM {schema}.schema_migrations_v1")
            .await?;
    }

    // A refresh queued the same way waits on the step too.
    let (txn, pid) = owner.begin(&lock_header()).await?;
    let refreshing = Arc::clone(&reader);
    let refresh = tokio::spawn(async move { refreshing.refresh_snapshot().await.map(drop) });
    wait_for_lock_waiter(&txn, pid).await?;
    txn.batch_execute(&RECORD_BLOCKING_STEP.replace("{schema}", &env.schema_name))
        .await?;
    txn.commit().await?;
    let outcome = tokio::time::timeout(Duration::from_secs(30), refresh).await??;
    eyre::ensure!(
        matches!(outcome, Err(PostgresStoreError::SchemaAdmissionWait { .. })),
        "a refresh queued behind the owner admitted the state before the step: {outcome:?}"
    );
    owner.close();
    env.cleanup().await
}

/// An owner waits for an admitted read still in flight.
///
/// The read keeps its header lock until its transaction ends and finishes
/// on the state it admitted; only then can the owner record the step.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_owner_waits_for_an_admitted_read_still_in_flight() -> Result<()> {
    let env = build_released("rs_admit_inflight").await?;
    let (_reader, snapshot) = open_reader(env.reader_config(NETWORK, false)).await?;
    let mut blocker = Owner::connect(&env).await?;
    let mut owner = Owner::connect(&env).await?;

    // Hold the archive table, so the read admits and then waits inside its
    // transaction.
    let (hold, hold_pid) = blocker
        .begin("LOCK TABLE {schema}.displaced_block IN ACCESS EXCLUSIVE MODE")
        .await?;
    let in_flight = snapshot.clone();
    let read = tokio::spawn(async move { ReadPath::Transaction.read(&in_flight).await });
    wait_for_lock_waiter(&hold, hold_pid).await?;

    let (txn, _) = owner.begin("SET LOCAL lock_timeout = '300ms'").await?;
    let taken = txn
        .batch_execute(&lock_header().replace("{schema}", &env.schema_name))
        .await;
    let Err(error) = taken else {
        return Err(eyre!(
            "the owner took the header table while an admitted read was in flight"
        ));
    };
    eyre::ensure!(
        error.code() == Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE),
        "the owner must wait on the reader's lock: {error}"
    );
    drop(txn);

    hold.commit().await?;
    tokio::time::timeout(Duration::from_secs(30), read)
        .await??
        .map_err(|error| eyre!("the in-flight read must finish on its state: {error:?}"))?;

    let (txn, _) = owner.begin("SET LOCAL lock_timeout = '5s'").await?;
    txn.batch_execute(
        &format!("{}; {RECORD_BLOCKING_STEP}", lock_header()).replace("{schema}", &env.schema_name),
    )
    .await?;
    txn.commit().await?;
    assert_reads_wait(&snapshot, "after the in-flight read").await?;
    blocker.close();
    owner.close();
    env.cleanup().await
}

/// A required table the owner renames under the header lock is reported
/// by the inventory in the snapshot that admitted the store, before the
/// open or a refresh reads any control record.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_required_table_missing_from_the_admitted_snapshot_is_refused_by_the_inventory()
-> Result<()> {
    let env = build_released("rs_admit_inventory").await?;
    let (reader, _snapshot) = open_reader(env.reader_config(NETWORK, false)).await?;
    let mut owner = Owner::connect(&env).await?;
    let (txn, pid) = owner.begin(&lock_header()).await?;
    let config = env.reader_config(NETWORK, false);
    let opening = tokio::spawn(async move { open_reader(config).await.map(drop) });
    wait_for_lock_waiter(&txn, pid).await?;
    txn.batch_execute(&format!(
        "ALTER TABLE {0}.canonical_writer_fence RENAME TO canonical_writer_fence_hidden",
        env.schema_name
    ))
    .await?;
    txn.commit().await?;
    let opened = tokio::time::timeout(Duration::from_secs(30), opening).await??;
    let missing = |error: &PostgresStoreError| {
        matches!(
            error,
            PostgresStoreError::AdmissionRefused { reason }
                if reason.contains("canonical_writer_fence is missing")
        )
    };
    eyre::ensure!(
        opened
            .as_ref()
            .err()
            .and_then(|error| error.downcast_ref::<PostgresStoreError>())
            .is_some_and(missing),
        "the open must refuse the missing table before reading it: {opened:?}"
    );
    let refreshed = reader.refresh_snapshot().await.map(drop);
    eyre::ensure!(
        refreshed.as_ref().err().is_some_and(missing),
        "the refresh must refuse the missing table before reading it: {refreshed:?}"
    );
    owner.close();
    env.cleanup().await
}

/// A standby behind the reader's opening position never latches a refusal.
///
/// The reader opens on the primary and is then routed to a standby paused
/// before the owner provisioned the header, which shows a store without
/// its header. Refreshes and retained reads stay retryable until the
/// standby replays through the opening position. A refusal the caught-up
/// standby confirms is latched, and a blocking step it replays holds
/// retained reads.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_standby_behind_the_opening_position_never_latches_a_refusal() -> Result<()> {
    let Some(standby_url) = standby_database_url()? else {
        return Ok(());
    };
    let env = build_released("rs_admit_standby").await?;
    env.execute_sql("DROP TABLE {schema}.store_header_v1, {schema}.schema_migrations_v1")
        .await?;
    let (primary, primary_task) = connect(env.write_url.expose_secret()).await?;
    let (standby, standby_task) = connect(&standby_url).await?;
    eyre::ensure!(
        standby
            .query_one("SELECT pg_is_in_recovery()", &[])
            .await?
            .get::<_, bool>(0),
        "ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL must name a standby"
    );
    wait_for_replay(&primary, &standby).await?;
    standby.execute("SELECT pg_wal_replay_pause()", &[]).await?;
    let outcome = check_standby_lag(&env, &standby_url, &primary, &standby).await;
    let resumed = standby.execute("SELECT pg_wal_replay_resume()", &[]).await;
    primary_task.abort();
    standby_task.abort();
    resumed?;
    outcome?;
    env.cleanup().await
}

async fn check_standby_lag(
    env: &PostgresTestEnv,
    standby_url: &str,
    primary: &tokio_postgres::Client,
    standby: &tokio_postgres::Client,
) -> Result<()> {
    wait_for_pause(standby).await?;
    env.execute_sql(OWNER_PROVISIONING).await?;
    let proxy = ProxiedReader::start(env, standby_url).await?;
    let outcome = async {
        let (reader, snapshot) = open_reader(proxy.config.clone()).await?;
        assert_reads_serve(&snapshot, "primary").await?;

        proxy.backend.send_replace(proxy.standby_addr);
        for _ in 0..3 {
            let refreshed = refresh_after_switch(&reader).await.map(drop);
            eyre::ensure!(
                matches!(refreshed, Err(PostgresStoreError::StoreNotReady { .. })),
                "a standby without the header must stay retryable: {refreshed:?}"
            );
        }
        for path in READ_PATHS {
            let outcome = read_after_switch(path, &snapshot).await;
            eyre::ensure!(
                matches!(outcome, Err(PostgresStoreError::StoreNotReady { .. })),
                "{path:?}: a retained read on the lagging standby must stay retryable: \
                 {outcome:?}"
            );
        }

        standby
            .execute("SELECT pg_wal_replay_resume()", &[])
            .await?;
        wait_for_replay(primary, standby).await?;
        let (refreshed, _) = reader.refresh_snapshot().await?;
        assert_reads_serve(&refreshed, "caught-up standby").await?;
        assert_reads_serve(&snapshot, "opening snapshot on the caught-up standby").await?;

        // A blocking step the standby replays holds the retained snapshot.
        env.execute_sql(&format!("{}; {RECORD_BLOCKING_STEP}", lock_header()))
            .await?;
        wait_for_replay(primary, standby).await?;
        assert_reads_wait(&snapshot, "replayed blocking step").await?;

        // A refusal the caught-up standby confirms is latched.
        env.execute_sql(&format!(
            "{}; DELETE FROM {{schema}}.schema_migrations_v1; \
             UPDATE {{schema}}.store_header_v1 SET network = 'zcash-mainnet'",
            lock_header()
        ))
        .await?;
        wait_for_replay(primary, standby).await?;
        let refused = reader.refresh_snapshot().await.map(drop);
        eyre::ensure!(
            matches!(
                refused,
                Err(PostgresStoreError::SchemaAdmissionRefused { ref reason })
                    if reason.code() == ReasonCode::ChainEpochNetworkMismatch
            ),
            "a caught-up standby must confirm the refusal: {refused:?}"
        );
        let latched = reader.refresh_snapshot().await.map(drop);
        eyre::ensure!(
            matches!(latched, Err(PostgresStoreError::AdmissionRefused { .. })),
            "a confirmed refusal must be latched: {latched:?}"
        );
        Ok(())
    }
    .await;
    proxy.task.abort();
    outcome
}

/// Reads `path` on `snapshot`, retrying the connection errors a proxy
/// switch causes on connections the pool opened before it.
async fn read_after_switch(
    path: ReadPath,
    snapshot: &PostgresCanonicalSnapshot,
) -> Result<(), PostgresStoreError> {
    for _ in 0..5 {
        match path.read(snapshot).await {
            Err(
                PostgresStoreError::Sql { code: None, .. } | PostgresStoreError::Connect { .. },
            ) => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            outcome => return outcome,
        }
    }
    path.read(snapshot).await
}
