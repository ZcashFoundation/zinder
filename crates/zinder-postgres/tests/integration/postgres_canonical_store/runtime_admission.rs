//! Header admission in the real canonical writer and reader opens.
//!
//! Each fixture builds a READY store with the real builder and then replaces
//! its header table and ledger with its own SQL, as a schema owner's steps
//! would change them. Refused and waiting opens must leave every catalog
//! fact and row unchanged, including the writer fence.

use std::time::Duration;

use eyre::{Result, eyre};
use secrecy::ExposeSecret as _;
use tokio_postgres::NoTls;
use zinder_core::Network;
use zinder_postgres::{
    PostgresCanonicalReader, PostgresCanonicalWriter, PostgresStoreError, PostgresWriterConfig,
    probe_ready_store,
};
use zinder_store::schema_admission::ReasonCode;
use zinder_store::{CanonicalReorgPolicy, RawBlobRetention};
use zinder_testkit::sample_regtest_upgrade_activations;

use super::{PostgresTestEnv, build_test_writer, wait_for_lock_waiter};

pub(super) const NETWORK: Network = Network::ZcashRegtest;
const STEP_CHECKSUM_HEX: &str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";

/// Replaces the store's header table and ledger with ones without
/// constraints, so a fixture can also record what a correct owner never
/// writes.
const OWNER_TABLES: &str =
    "DROP TABLE IF EXISTS {schema}.store_header_v1, {schema}.schema_migrations_v1;
    CREATE TABLE {schema}.store_header_v1 (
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
    );";

/// What an open must do on a fixture.
#[derive(Clone, Copy, Debug)]
pub(super) enum Expected {
    Refused(ReasonCode),
    Waits(ReasonCode),
}

impl PostgresTestEnv {
    /// Builds a READY store and releases its writer lease.
    pub(super) async fn build_released(&self) -> Result<()> {
        let writer = build_test_writer(
            self.writer_config("builder", 2, Duration::from_secs(60)),
            CanonicalReorgPolicy::new(10)?,
        )
        .await?;
        writer.release_lease().await?;
        Ok(())
    }

    /// Replaces the owner's tables and, unless `header` is `None`, its header row.
    pub(super) async fn provision_owner(
        &self,
        header: Option<(&str, &str, i32, i32)>,
    ) -> Result<()> {
        self.execute_sql(OWNER_TABLES).await?;
        if let Some((identity, network, schema, floor)) = header {
            self.execute_sql(&format!(
                "INSERT INTO {{schema}}.store_header_v1 \
                 VALUES (1, '{identity}', '{network}', {schema}, {floor})"
            ))
            .await?;
        }
        Ok(())
    }

    pub(super) async fn record_ledger_step(
        &self,
        (from, to, floor): (i32, i32, i32),
        class: &str,
        finished: bool,
    ) -> Result<()> {
        let finished_at = if finished { "now()" } else { "NULL" };
        self.execute_sql(&format!(
            "INSERT INTO {{schema}}.schema_migrations_v1 \
             (from_schema, to_schema, compat_floor, step_checksum, step_compatibility, \
              finished_at) \
             VALUES ({from}, {to}, {floor}, decode('{STEP_CHECKSUM_HEX}', 'hex'), '{class}', \
                     {finished_at})"
        ))
        .await
    }

    pub(super) fn admitted_writer_config(&self, owner: &str) -> PostgresWriterConfig {
        self.writer_config(owner, 2, Duration::from_secs(60))
    }

    async fn try_open_writer(
        &self,
        owner: &str,
        reorg_policy: CanonicalReorgPolicy,
    ) -> Result<PostgresCanonicalWriter, PostgresStoreError> {
        open_writer_with(self.admitted_writer_config(owner), reorg_policy).await
    }

    async fn open_writer(&self, owner: &str) -> Result<PostgresCanonicalWriter> {
        Ok(self
            .try_open_writer(owner, CanonicalReorgPolicy::new(10)?)
            .await?)
    }

    async fn open_reader(&self) -> Result<PostgresCanonicalReader> {
        let (reader, _, _) =
            PostgresCanonicalReader::open(self.reader_config(NETWORK, false)).await?;
        Ok(reader)
    }

    /// The writer fence row as text, so any claim or renewal changes it.
    pub(super) async fn fence_row(&self) -> Result<String> {
        let (client, connection) =
            tokio_postgres::connect(self.write_url.expose_secret(), NoTls).await?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let row: String = client
            .query_one(
                &format!(
                    "SELECT coalesce(string_agg(f.xmin::text || f::text, '|'), '') \
                     FROM {}.canonical_writer_fence f",
                    self.schema_name
                ),
                &[],
            )
            .await?
            .get(0);
        drop(client);
        driver.abort();
        Ok(row)
    }
}

/// Opens a writer with `config`, whose writer instance clones share.
pub(super) async fn open_writer_with(
    config: PostgresWriterConfig,
    reorg_policy: CanonicalReorgPolicy,
) -> Result<PostgresCanonicalWriter, PostgresStoreError> {
    let activations = sample_regtest_upgrade_activations();
    PostgresCanonicalWriter::open_ready(
        config,
        NETWORK,
        RawBlobRetention::None,
        reorg_policy,
        &activations,
    )
    .await
}

/// Checks a writer or reader open's error against `expected`.
fn assert_admission_error(
    outcome: Result<(), PostgresStoreError>,
    expected: Expected,
    case: &str,
) -> Result<()> {
    match (outcome, expected) {
        (Err(PostgresStoreError::SchemaAdmissionRefused { reason }), Expected::Refused(code)) => {
            assert_eq!(reason.code(), code, "{case}: {reason}");
        }
        (Err(PostgresStoreError::SchemaAdmissionWait { code }), Expected::Waits(waited)) => {
            assert_eq!(code, waited, "{case}");
        }
        (outcome, expected) => {
            return Err(eyre!("{case}: expected {expected:?}, got {outcome:?}"));
        }
    }
    Ok(())
}

/// Opens a writer and reader on the fixture, requires both to fail
/// with `expected`, and proves neither changed anything.
pub(super) async fn assert_opens_fail_unchanged(
    env: &PostgresTestEnv,
    expected: Expected,
    case: &str,
) -> Result<()> {
    let before = env.fingerprint().await?;
    let writer = env
        .try_open_writer("admitted", CanonicalReorgPolicy::new(10)?)
        .await
        .map(drop);
    assert_admission_error(writer, expected, &format!("{case} writer"))?;
    let reader = PostgresCanonicalReader::open(env.reader_config(NETWORK, false))
        .await
        .map(drop);
    assert_admission_error(reader, expected, &format!("{case} reader"))?;
    assert_eq!(
        env.fingerprint().await?,
        before,
        "{case}: a refused open changed the store"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_compatible_store_opens_its_writer_and_reader() -> Result<()> {
    let env = PostgresTestEnv::setup("rt_admit_open").await?;
    env.build_released().await?;
    env.provision_owner(Some(("canonical", "zcash-regtest", 1, 1)))
        .await?;

    let writer = env.open_writer("admitted").await?;
    let reader = env.open_reader().await?;
    reader.refresh_snapshot().await?;
    writer.release_lease().await?;

    // A compatible newer store, one finished step past this binary with the
    // floor unchanged, opens both roles and keeps its header.
    env.execute_sql("UPDATE {schema}.store_header_v1 SET schema_version = 2")
        .await?;
    env.record_ledger_step((1, 2, 1), "blocking", true).await?;
    let writer = env.open_writer("admitted").await?;
    reader.refresh_snapshot().await?;
    env.open_reader().await?;
    writer.release_lease().await?;
    assert_eq!(
        env.count_query(
            "SELECT count(*) FROM {schema}.store_header_v1 \
             WHERE schema_version = 2 AND compat_floor = 1"
        )
        .await?,
        1
    );
    env.cleanup().await
}

/// The builder records the header with the tables, and construction, the
/// writer, and the reader all refuse a store that has none.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_built_store_has_its_header_and_one_without_it_is_refused() -> Result<()> {
    let env = PostgresTestEnv::setup("rt_admit_built").await?;
    assert!(!probe_ready_store(&env.read_pool_config(), NETWORK).await?);
    env.build_released().await?;
    assert_eq!(
        env.count_query(
            "SELECT count(*) FROM {schema}.store_header_v1 \
             WHERE identity = 'canonical' AND network = 'zcash-regtest' \
               AND schema_version = 1 AND compat_floor = 1 \
               AND NOT EXISTS (SELECT 1 FROM {schema}.schema_migrations_v1)"
        )
        .await?,
        1
    );
    assert!(probe_ready_store(&env.read_pool_config(), NETWORK).await?);
    env.open_writer("writer").await?.release_lease().await?;
    env.open_reader().await?;

    env.execute_sql("DROP TABLE {schema}.store_header_v1, {schema}.schema_migrations_v1")
        .await?;
    let refused = Expected::Refused(ReasonCode::RebuildRequired);
    assert_opens_fail_unchanged(&env, refused, "no header").await?;
    let before = env.fingerprint().await?;
    let probed = probe_ready_store(&env.read_pool_config(), NETWORK).await;
    assert_admission_error(probed.map(drop), refused, "probe")?;
    let built = build_test_writer(
        env.writer_config("builder", 2, Duration::from_secs(60)),
        CanonicalReorgPolicy::new(10)?,
    )
    .await
    .map(drop);
    let error = built
        .err()
        .ok_or_else(|| eyre!("construction accepted a store without a header"))?
        .downcast::<PostgresStoreError>()?;
    assert_admission_error(Err(error), refused, "construction")?;
    assert_eq!(env.fingerprint().await?, before);

    // The owner's DDL never gives such a store a header either.
    let ddl = zinder_postgres::render_schema_ddl(&env.schema_name, NETWORK);
    assert!(env.execute_sql(&ddl).await.is_err());
    assert_eq!(env.fingerprint().await?, before);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn opens_refuse_or_wait_without_mutation() -> Result<()> {
    type Fixture = (
        &'static str,
        Option<(&'static str, &'static str, i32, i32)>,
        &'static [&'static str],
        Expected,
    );
    let fixtures: [Fixture; 6] = [
        (
            "foreign identity",
            Some(("wallet", "zcash-regtest", 1, 1)),
            &[],
            Expected::Refused(ReasonCode::StoreIdentityMismatch),
        ),
        (
            "foreign network",
            Some(("canonical", "zcash-mainnet", 1, 1)),
            &[],
            Expected::Refused(ReasonCode::ChainEpochNetworkMismatch),
        ),
        (
            "incomplete",
            None,
            &[],
            Expected::Refused(ReasonCode::RebuildRequired),
        ),
        (
            "too new",
            Some(("canonical", "zcash-regtest", 2, 2)),
            &[],
            Expected::Refused(ReasonCode::StoreNewerThanBinary),
        ),
        (
            "unreadable journal",
            Some(("canonical", "zcash-regtest", 1, 1)),
            &["INSERT INTO {schema}.schema_migrations_v1 (from_schema) VALUES (NULL)"],
            Expected::Refused(ReasonCode::MigrationInProgress),
        ),
        (
            "unfinished step",
            Some(("canonical", "zcash-regtest", 1, 1)),
            &["INSERT INTO {schema}.schema_migrations_v1 \
               (from_schema, to_schema, compat_floor, step_checksum) \
               VALUES (1, 2, 1, decode(repeat('5a', 32), 'hex'))"],
            Expected::Waits(ReasonCode::MigrationInProgress),
        ),
    ];
    let env = PostgresTestEnv::setup("rt_admit_refuse").await?;
    env.build_released().await?;
    for (case, header, ledger, expected) in fixtures {
        env.provision_owner(header).await?;
        for statement in ledger {
            env.execute_sql(statement).await?;
        }
        assert_opens_fail_unchanged(&env, expected, case).await?;
        env.execute_sql(
            "DROP TABLE {schema}.store_header_v1; DROP TABLE {schema}.schema_migrations_v1",
        )
        .await?;
    }
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_serving_reader_waits_on_a_blocking_step_and_is_readmitted() -> Result<()> {
    let env = PostgresTestEnv::setup("rt_admit_reader").await?;
    env.build_released().await?;
    env.provision_owner(Some(("canonical", "zcash-regtest", 1, 1)))
        .await?;
    let reader = env.open_reader().await?;

    // A blocking step on the reader's header holds it unready.
    env.record_ledger_step((1, 2, 1), "blocking", false).await?;
    let waiting = reader.refresh_snapshot().await.map(drop);
    assert_admission_error(
        waiting,
        Expected::Waits(ReasonCode::MigrationInProgress),
        "blocking step",
    )?;

    // An online step lets it keep serving the unchanged source, while a
    // new reader still waits.
    env.execute_sql("UPDATE {schema}.schema_migrations_v1 SET step_compatibility = 'online'")
        .await?;
    reader.refresh_snapshot().await?;
    let new_reader = PostgresCanonicalReader::open(env.reader_config(NETWORK, false))
        .await
        .map(drop);
    assert_admission_error(
        new_reader,
        Expected::Waits(ReasonCode::MigrationInProgress),
        "new reader during an online step",
    )?;

    // The finished step still admits the reader.
    env.execute_sql(
        "UPDATE {schema}.schema_migrations_v1 SET finished_at = now(); \
         UPDATE {schema}.store_header_v1 SET schema_version = 2",
    )
    .await?;
    reader.refresh_snapshot().await?;

    // A raised floor refuses it, and the refusal stays.
    env.execute_sql(
        "INSERT INTO {schema}.schema_migrations_v1 \
         (from_schema, to_schema, compat_floor, step_checksum, step_compatibility, finished_at) \
         VALUES (2, 3, 2, decode(repeat('5a', 32), 'hex'), 'blocking', now()); \
         UPDATE {schema}.store_header_v1 SET schema_version = 3, compat_floor = 2",
    )
    .await?;
    let refused = reader.refresh_snapshot().await.map(drop);
    assert_admission_error(
        refused,
        Expected::Refused(ReasonCode::StoreNewerThanBinary),
        "raised floor",
    )?;
    env.execute_sql(
        "DELETE FROM {schema}.schema_migrations_v1 WHERE to_schema = 3; \
         UPDATE {schema}.store_header_v1 SET schema_version = 2, compat_floor = 1",
    )
    .await?;
    assert!(matches!(
        reader.refresh_snapshot().await,
        Err(PostgresStoreError::AdmissionRefused { .. })
    ));
    env.cleanup().await
}

/// The owner records a step while it holds the fence row, after the
/// writer's preflight admitted the store but before its claim commits. The
/// claim waits for the fence row, sees the step, and rolls back.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_step_recorded_under_the_fence_after_preflight_rolls_back_the_claim() -> Result<()> {
    let env = PostgresTestEnv::setup("rt_admit_stale").await?;
    env.build_released().await?;
    env.provision_owner(Some(("canonical", "zcash-regtest", 1, 1)))
        .await?;
    let fence_before = env.fence_row().await?;

    let (mut client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let owner = client.transaction().await?;
    let owner_pid: i32 = owner
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .get(0);
    owner
        .batch_execute(&format!(
            "SELECT 1 FROM {}.canonical_writer_fence WHERE id = 1 FOR UPDATE",
            env.schema_name
        ))
        .await?;
    let config = env.admitted_writer_config("admitted");
    let opening = tokio::spawn(async move {
        open_writer_with(config, CanonicalReorgPolicy::new(10)?)
            .await
            .map(drop)
            .map_err(eyre::Report::from)
    });
    wait_for_lock_waiter(&owner, owner_pid).await?;
    owner
        .batch_execute(&format!(
            "INSERT INTO {0}.schema_migrations_v1 \
             (from_schema, to_schema, compat_floor, step_checksum) \
             VALUES (1, 2, 1, decode(repeat('5a', 32), 'hex'))",
            env.schema_name
        ))
        .await?;
    owner.commit().await?;
    let opened = tokio::time::timeout(Duration::from_secs(30), opening).await??;
    let Err(error) = opened else {
        return Err(eyre!("a stale preflight opened the writer"));
    };
    assert!(
        matches!(
            error.downcast_ref::<PostgresStoreError>(),
            Some(PostgresStoreError::SerializationFailure { .. })
        ),
        "{error}"
    );
    assert_eq!(env.fence_row().await?, fence_before, "the claim committed");
    // The next open assesses the recorded step and waits.
    assert_opens_fail_unchanged(
        &env,
        Expected::Waits(ReasonCode::MigrationInProgress),
        "after the race",
    )
    .await?;
    drop(client);
    driver.abort();
    env.cleanup().await
}

/// What a schema owner's transaction runs first, under the contract: it
/// takes the writer fence row and ends the writer's lease term, then ends
/// the mempool writer's term and withdraws its certification.
///
/// An owner that records a blocking step takes the header table only after
/// both rows.
pub(super) const END_LEASE_TERM: &str = "UPDATE {schema}.canonical_writer_fence \
     SET lease_term = lease_term + 1, \
         lease_expires_at = clock_timestamp() - interval '1 millisecond' \
     WHERE id = 1; \
     UPDATE {schema}.mempool_writer_state \
     SET writer_term = writer_term + 1, \
         heartbeat_expires_at = clock_timestamp() - interval '1 millisecond', \
         certification_lost_at = CASE WHEN certified_tip_height IS NOT NULL \
             THEN clock_timestamp() ELSE certification_lost_at END, \
         certified_tip_height = NULL, certified_tip_hash = NULL \
     WHERE id = 1";

/// A schema owner's session.
pub(super) struct OwnerSession {
    client: tokio_postgres::Client,
    driver: tokio::task::JoinHandle<()>,
    schema: String,
}

impl OwnerSession {
    pub(super) async fn connect(env: &PostgresTestEnv) -> Result<Self> {
        let (client, connection) =
            tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(Self {
            client,
            driver,
            schema: env.schema_name.clone(),
        })
    }

    /// Starts an owner transaction that runs `sql` first and returns it
    /// with its backend pid.
    pub(super) async fn begin(
        &mut self,
        sql: &str,
    ) -> Result<(tokio_postgres::Transaction<'_>, i32)> {
        let sql = sql.replace("{schema}", &self.schema);
        let txn = self.client.transaction().await?;
        let pid: i32 = txn.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
        txn.batch_execute(&sql).await?;
        Ok((txn, pid))
    }

    pub(super) fn close(self) {
        drop(self.client);
        self.driver.abort();
    }
}

/// `sql` with the fixture's schema in place of `{schema}`.
pub(super) fn schema_sql(env: &PostgresTestEnv, sql: &str) -> String {
    sql.replace("{schema}", &env.schema_name)
}

/// Requires a writer open to have rolled back its claim with a
/// retryable serialization failure, never a lost fence.
pub(super) fn assert_claim_rolled_back(opened: Result<()>) -> Result<()> {
    let Err(error) = opened else {
        return Err(eyre!("a stale preflight opened the writer"));
    };
    assert!(
        matches!(
            error.downcast_ref::<PostgresStoreError>(),
            Some(PostgresStoreError::SerializationFailure { .. })
        ),
        "{error:?}"
    );
    Ok(())
}

/// The owner ends the lease term while the writer's preflight runs.
///
/// The contract requires that of every blocking step. A claim that waited
/// for the fence row observes the owner's term: with no step recorded it
/// opens, and with one it rolls back retryably. The same writer instance
/// then opens once the owner finishes the step under another term.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_owner_ending_the_lease_term_during_preflight_leaves_the_claim_retryable() -> Result<()>
{
    let env = PostgresTestEnv::setup("rt_admit_term").await?;
    env.build_released().await?;
    env.provision_owner(Some(("canonical", "zcash-regtest", 1, 1)))
        .await?;
    let mut owner = OwnerSession::connect(&env).await?;

    // The term ends with no step recorded: the claim takes the new term.
    let (txn, pid) = owner.begin(END_LEASE_TERM).await?;
    let config = env.admitted_writer_config("first");
    let opening = tokio::spawn(async move {
        open_writer_with(config, CanonicalReorgPolicy::new(10)?)
            .await
            .map_err(eyre::Report::from)
    });
    wait_for_lock_waiter(&txn, pid).await?;
    txn.commit().await?;
    let writer = tokio::time::timeout(Duration::from_secs(30), opening).await???;
    writer.release_lease().await?;

    // The term ends and a blocking step is recorded: the claim rolls back.
    let config = env.admitted_writer_config("second");
    let (txn, pid) = owner.begin(END_LEASE_TERM).await?;
    let retrying = config.clone();
    let opening = tokio::spawn(async move {
        open_writer_with(config, CanonicalReorgPolicy::new(10)?)
            .await
            .map(drop)
            .map_err(eyre::Report::from)
    });
    wait_for_lock_waiter(&txn, pid).await?;
    txn.batch_execute(&schema_sql(
        &env,
        "INSERT INTO {schema}.schema_migrations_v1 \
         (from_schema, to_schema, compat_floor, step_checksum) \
         VALUES (1, 2, 1, decode(repeat('5a', 32), 'hex'))",
    ))
    .await?;
    txn.commit().await?;
    assert_claim_rolled_back(tokio::time::timeout(Duration::from_secs(30), opening).await??)?;
    assert_eq!(
        env.count_query(
            "SELECT count(*) FROM {schema}.canonical_writer_fence \
             WHERE owner_id = 'first' AND lease_expires_at < clock_timestamp()"
        )
        .await?,
        1,
        "the rolled-back claim changed the fence"
    );

    // The owner finishes the step under another term; the same instance
    // observes the fence again and opens on the newer header.
    let (txn, _) = owner
        .begin(&format!(
            "{END_LEASE_TERM}; \
             UPDATE {{schema}}.schema_migrations_v1 SET finished_at = now(); \
             UPDATE {{schema}}.store_header_v1 SET schema_version = 2"
        ))
        .await?;
    txn.commit().await?;
    let writer = open_writer_with(retrying, CanonicalReorgPolicy::new(10)?).await?;
    writer.release_lease().await?;
    owner.close();
    env.cleanup().await
}

/// The owner hides a recorded step behind a view named like the ledger
/// while the writer waits for the fence row. The recheck uses inspection's
/// relation checks, so it never reads the view as the ledger.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_ledger_replaced_under_the_fence_rolls_back_the_claim() -> Result<()> {
    let env = PostgresTestEnv::setup("rt_admit_swap").await?;
    env.build_released().await?;
    env.provision_owner(Some(("canonical", "zcash-regtest", 1, 1)))
        .await?;
    let mut owner = OwnerSession::connect(&env).await?;
    let (txn, pid) = owner.begin(END_LEASE_TERM).await?;
    let config = env.admitted_writer_config("admitted");
    let opening = tokio::spawn(async move {
        open_writer_with(config, CanonicalReorgPolicy::new(10)?)
            .await
            .map(drop)
            .map_err(eyre::Report::from)
    });
    wait_for_lock_waiter(&txn, pid).await?;
    txn.batch_execute(&schema_sql(
        &env,
        "INSERT INTO {schema}.schema_migrations_v1 \
         (from_schema, to_schema, compat_floor, step_checksum) \
         VALUES (1, 2, 1, decode(repeat('5a', 32), 'hex')); \
         ALTER TABLE {schema}.schema_migrations_v1 RENAME TO schema_migrations_hidden; \
         CREATE VIEW {schema}.schema_migrations_v1 AS \
           SELECT * FROM {schema}.schema_migrations_hidden WHERE false",
    ))
    .await?;
    txn.commit().await?;
    assert_claim_rolled_back(tokio::time::timeout(Duration::from_secs(30), opening).await??)?;
    // The next open sees the view and refuses the unreadable ledger.
    assert_opens_fail_unchanged(
        &env,
        Expected::Refused(ReasonCode::MigrationInProgress),
        "after the swap",
    )
    .await?;
    owner.close();
    env.cleanup().await
}

/// A snapshot that shows an older header than the one a reader serves, as
/// a lagging replica would, is not served and does not replace the held
/// admission.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_serving_reader_never_returns_to_an_older_header() -> Result<()> {
    let env = PostgresTestEnv::setup("rt_admit_lag").await?;
    env.build_released().await?;
    env.provision_owner(Some(("canonical", "zcash-regtest", 1, 1)))
        .await?;
    let reader = env.open_reader().await?;
    env.record_ledger_step((1, 2, 1), "blocking", true).await?;
    env.execute_sql("UPDATE {schema}.store_header_v1 SET schema_version = 2")
        .await?;
    reader.refresh_snapshot().await?;

    env.execute_sql(
        "DELETE FROM {schema}.schema_migrations_v1; \
         UPDATE {schema}.store_header_v1 SET schema_version = 1",
    )
    .await?;
    assert!(
        matches!(
            reader.refresh_snapshot().await,
            Err(PostgresStoreError::StoreNotReady { .. })
        ),
        "an older header was served"
    );

    env.record_ledger_step((1, 2, 1), "blocking", true).await?;
    env.execute_sql("UPDATE {schema}.store_header_v1 SET schema_version = 2")
        .await?;
    reader.refresh_snapshot().await?;
    // An online step on the held header keeps the reader serving, which
    // holds only while the held admission is still schema 2.
    env.record_ledger_step((2, 3, 1), "online", false).await?;
    reader.refresh_snapshot().await?;
    env.cleanup().await
}

/// Two refreshes overlap while the owner finishes a step.
///
/// The first decides in a snapshot taken before the step commits and the
/// second after it. Refreshes are serialized, so the later admission is the
/// one the reader keeps.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn concurrent_refreshes_keep_the_newest_admission() -> Result<()> {
    let env = PostgresTestEnv::setup("rt_admit_concurrent").await?;
    env.build_released().await?;
    env.provision_owner(Some(("canonical", "zcash-regtest", 1, 1)))
        .await?;
    let reader = std::sync::Arc::new(env.open_reader().await?);
    let mut owner = OwnerSession::connect(&env).await?;
    let (txn, pid) = owner
        .begin(&format!(
            "{END_LEASE_TERM}; LOCK TABLE {{schema}}.store_header_v1 IN ACCESS EXCLUSIVE MODE"
        ))
        .await?;
    let refresh = |reader: std::sync::Arc<PostgresCanonicalReader>| {
        tokio::spawn(async move { reader.refresh_snapshot().await.map(drop) })
    };
    let first = refresh(std::sync::Arc::clone(&reader));
    wait_for_lock_waiter(&txn, pid).await?;
    let second = refresh(std::sync::Arc::clone(&reader));
    txn.batch_execute(&schema_sql(
        &env,
        "UPDATE {schema}.store_header_v1 SET schema_version = 2; \
         INSERT INTO {schema}.schema_migrations_v1 \
         (from_schema, to_schema, compat_floor, step_checksum, finished_at) \
         VALUES (1, 2, 1, decode(repeat('5a', 32), 'hex'), now())",
    ))
    .await?;
    txn.commit().await?;
    tokio::time::timeout(Duration::from_secs(30), first).await???;
    tokio::time::timeout(Duration::from_secs(30), second).await???;

    env.record_ledger_step((2, 3, 1), "online", false).await?;
    reader.refresh_snapshot().await?;
    owner.close();
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn begin_construction_on_empty_schema_waits_unchanged() -> Result<()> {
    let env = PostgresTestEnv::setup("rt_admit_empty_build").await?;
    let activations = sample_regtest_upgrade_activations();
    let blocks = super::build_synthetic_chain(activations.network(), 1, 1, false)?;
    let tip = zinder_core::BlockId::new(
        zinder_core::BlockHeight::new(1),
        blocks[0].facts.block_header.block_hash,
    );
    let plan = zinder_store::CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    let before = env.fingerprint().await?;
    let outcome = zinder_postgres::PostgresCanonicalBuilder::begin_construction(
        env.writer_config("builder", 2, Duration::from_secs(60)),
        plan,
        super::CURSOR_AUTH_KEY,
    )
    .await;
    assert!(
        matches!(
            outcome,
            Err(PostgresStoreError::SchemaAdmissionWait {
                code: ReasonCode::StoreUninitialized
            })
        ),
        "expected StoreUninitialized on empty schema, got {}",
        outcome
            .err()
            .map_or_else(|| "Ok".to_owned(), |error| error.to_string())
    );
    assert_eq!(env.fingerprint().await?, before);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn canonical_admission_and_reads_match_inspection_on_ledger_history() -> Result<()> {
    let env = PostgresTestEnv::setup("rt_admit_ledger_parity").await?;
    let writer = super::build_test_writer(
        env.admitted_writer_config("builder"),
        CanonicalReorgPolicy::new(10)?,
    )
    .await?;
    let tip = writer.event_fence().visible_tip();
    let mut mp_writer = writer.open_mempool_writer().await?;
    mp_writer
        .replace_snapshot(&[], &[], zinder_core::UnixTimestampMillis::now(), tip)
        .await?;
    writer.release_lease().await?;
    env.provision_owner(Some(("canonical", "zcash-regtest", 2, 1)))
        .await?;

    // Valid finished history (1 -> 2, floor 1, complete progress) admits every path.
    env.execute_sql(&format!(
        "INSERT INTO {{schema}}.schema_migrations_v1
             (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
              completed_units, total_units, finished_at)
         VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 5, 5, now());"
    ))
    .await?;
    let writer = env.open_writer("valid").await?;
    let mut mp_writer = writer.open_mempool_writer().await?;
    mp_writer
        .replace_snapshot(&[], &[], zinder_core::UnixTimestampMillis::now(), tip)
        .await?;
    let (reader, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(NETWORK, false)).await?;
    let mp_reader = zinder_postgres::PostgresMempoolReader::open(
        zinder_postgres::PostgresMempoolReaderConfig {
            pool: env.read_pool_config(),
            expected_network: NETWORK,
        },
    )
    .await?;
    let _ = snapshot.published_standard_fee().await?;
    let _ = mp_reader
        .snapshot_page(
            None,
            std::num::NonZeroU32::MIN,
            zinder_postgres::DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
        )
        .await?;
    drop(mp_writer);
    drop(writer);
    drop(snapshot);
    drop(reader);
    drop(mp_reader);
    for (case, header, insert_sql) in canonical_malformed_ledger_cases() {
        assert_canonical_ledger_refused(&env, case, header, &insert_sql).await?;
    }
    assert_unfinished_online_cases_fail_mempool(&env).await?;
    env.execute_sql(&format!(
        "UPDATE {{schema}}.store_header_v1 SET schema_version = 2, compat_floor = 1;
         TRUNCATE {{schema}}.schema_migrations_v1;
         INSERT INTO {{schema}}.schema_migrations_v1
             (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
              completed_units, total_units, finished_at)
         VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 5, 5, now());"
    ))
    .await?;
    let mp_reader = zinder_postgres::PostgresMempoolReader::open(
        zinder_postgres::PostgresMempoolReaderConfig {
            pool: env.read_pool_config(),
            expected_network: NETWORK,
        },
    )
    .await?;
    let _ = mp_reader
        .snapshot_page(
            None,
            std::num::NonZeroU32::MIN,
            zinder_postgres::DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
        )
        .await?;
    env.cleanup().await
}

fn canonical_malformed_ledger_cases() -> Vec<(&'static str, (i32, i32), String)> {
    vec![
        (
            "incomplete_progress",
            (2, 1),
            format!(
                "INSERT INTO {{schema}}.schema_migrations_v1
                     (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                      completed_units, total_units, finished_at)
                 VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 2, 5, now());"
            ),
        ),
        (
            "short_checksum",
            (2, 1),
            "INSERT INTO {schema}.schema_migrations_v1
                 (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                  completed_units, total_units, finished_at)
             VALUES (1, 2, 1, decode('deadbeef', 'hex'), 'blocking', 5, 5, now());"
                .to_owned(),
        ),
        (
            "unknown_compatibility",
            (2, 1),
            format!(
                "INSERT INTO {{schema}}.schema_migrations_v1
                     (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                      completed_units, total_units, finished_at)
                 VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'bogus', 5, 5, now());"
            ),
        ),
        (
            "gap_skipping_schema",
            (2, 1),
            format!(
                "INSERT INTO {{schema}}.schema_migrations_v1
                     (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                      completed_units, total_units, finished_at)
                 VALUES (1, 3, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 5, 5, now());"
            ),
        ),
        (
            "online_step_raises_floor",
            (2, 2),
            format!(
                "INSERT INTO {{schema}}.schema_migrations_v1
                     (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                      completed_units, total_units, finished_at)
                 VALUES (1, 2, 2, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'online', 5, 5, now());"
            ),
        ),
    ]
}

async fn assert_canonical_ledger_refused(
    env: &PostgresTestEnv,
    case: &str,
    (schema_v, floor_v): (i32, i32),
    insert_sql: &str,
) -> Result<()> {
    env.execute_sql(&format!(
        "UPDATE {{schema}}.store_header_v1 SET schema_version = 2, compat_floor = 1;
         TRUNCATE {{schema}}.schema_migrations_v1;
         INSERT INTO {{schema}}.schema_migrations_v1
             (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
              completed_units, total_units, finished_at)
         VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 5, 5, now());"
    ))
    .await?;
    let (_reader, snapshot, _) =
        PostgresCanonicalReader::open(env.reader_config(NETWORK, false)).await?;
    let mp_reader = zinder_postgres::PostgresMempoolReader::open(
        zinder_postgres::PostgresMempoolReaderConfig {
            pool: env.read_pool_config(),
            expected_network: NETWORK,
        },
    )
    .await?;
    env.execute_sql(&format!(
        "UPDATE {{schema}}.store_header_v1
             SET schema_version = {schema_v}, compat_floor = {floor_v};
         TRUNCATE {{schema}}.schema_migrations_v1;"
    ))
    .await?;
    env.execute_sql(insert_sql).await?;

    let obs = zinder_postgres::inspect_canonical_store(&env.read_pool_config()).await?;
    let assessment = zinder_store::schema_admission::AdmissionContext::new(
        zinder_postgres::canonical_schema_support(),
        NETWORK,
    )
    .assess(obs);
    assert_eq!(
        assessment.code(),
        Some(ReasonCode::MigrationInProgress),
        "{case}"
    );
    assert_eq!(
        assessment.disposition(zinder_store::schema_admission::AdmissionRole::Reader),
        zinder_store::schema_admission::Disposition::Refuse(
            zinder_store::schema_admission::RefusalReason::MigrationInProgress {
                cause: zinder_store::schema_admission::JournalConflict::Unreadable,
                journal: None,
            }
        ),
        "{case}"
    );
    assert_opens_fail_unchanged(
        env,
        Expected::Refused(ReasonCode::MigrationInProgress),
        case,
    )
    .await?;
    let retained = snapshot.published_standard_fee().await;
    assert!(
        matches!(
            retained,
            Err(PostgresStoreError::SchemaAdmissionRefused { ref reason })
                if reason.code() == ReasonCode::MigrationInProgress
        ),
        "{case}: retained read returned {retained:?}"
    );
    let mempool = mp_reader
        .snapshot_page(
            None,
            std::num::NonZeroU32::MIN,
            zinder_postgres::DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
        )
        .await;
    assert!(
        matches!(mempool, Err(PostgresStoreError::MempoolUnavailable)),
        "{case}: mempool read returned {mempool:?}"
    );
    Ok(())
}

async fn assert_unfinished_online_cases_fail_mempool(env: &PostgresTestEnv) -> Result<()> {
    for (case, insert_sql) in [
        (
            "two_unfinished_online_rows",
            format!(
                "INSERT INTO {{schema}}.schema_migrations_v1
                     (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                      completed_units, total_units, finished_at)
                 VALUES
                     (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 5, 5, now()),
                     (2, 3, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'online', 0, 5, NULL),
                     (3, 4, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'online', 0, 5, NULL);"
            ),
        ),
        (
            "unfinished_online_wrong_source_and_floor",
            format!(
                "INSERT INTO {{schema}}.schema_migrations_v1
                     (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                      completed_units, total_units, finished_at)
                 VALUES
                     (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 5, 5, now()),
                     (3, 4, 2, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'online', 0, 5, NULL);"
            ),
        ),
    ] {
        env.execute_sql(&format!(
            "UPDATE {{schema}}.store_header_v1 SET schema_version = 2, compat_floor = 1;
             TRUNCATE {{schema}}.schema_migrations_v1;
             INSERT INTO {{schema}}.schema_migrations_v1
                 (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                  completed_units, total_units, finished_at)
             VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 5, 5, now());"
        ))
        .await?;
        let mp_reader = zinder_postgres::PostgresMempoolReader::open(
            zinder_postgres::PostgresMempoolReaderConfig {
                pool: env.read_pool_config(),
                expected_network: NETWORK,
            },
        )
        .await?;
        env.execute_sql(
            "UPDATE {schema}.store_header_v1 SET schema_version = 2, compat_floor = 1;
             TRUNCATE {schema}.schema_migrations_v1;",
        )
        .await?;
        env.execute_sql(&insert_sql).await?;
        let mempool = mp_reader
            .snapshot_page(
                None,
                std::num::NonZeroU32::MIN,
                zinder_postgres::DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES,
            )
            .await;
        assert!(
            matches!(mempool, Err(PostgresStoreError::MempoolUnavailable)),
            "{case}: mempool read returned {mempool:?}"
        );
    }
    Ok(())
}
