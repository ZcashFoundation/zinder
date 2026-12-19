//! In-place schema upgrades of a provisioned canonical schema and of a wallet
//! schema.

use secrecy::SecretString;
use zinder_core::Network;
use zinder_store::schema_admission::{ReasonCode, RefusalReason, SchemaVersion};

use super::{
    BATCH_ROWS, SchemaUpgrade, StepRun, StepScope, TableBackfill, UpgradedStore,
    canonical_schema_support, support_with, upgrade_with, wallet_schema_support,
};
use crate::{
    PostgresPoolConfig, PostgresStoreError, canonical_admission::admit_writer,
    connection::PostgresClientPool, schema::provision_schema,
};

const CANONICAL: UpgradedStore = UpgradedStore::Canonical;

const NETWORK: Network = Network::ZcashRegtest;
const HEADERS: i64 = 5;

/// Schema 2 stores each header's parent, and schema 3 each header's time.
fn sample_steps() -> eyre::Result<Vec<TableBackfill>> {
    let step = |from, target, columns, selected| {
        SchemaVersion::new(from)
            .and_then(|from| TableBackfill::new(from, ("block_header", target), columns, selected))
    };
    let steps: Vec<_> = [
        step(
            1,
            "test_parent",
            "height INT8 PRIMARY KEY, parent_hash BYTEA NOT NULL",
            "height, previous_block_hash",
        ),
        step(
            2,
            "test_time",
            "height INT8 PRIMARY KEY, block_time INT8 NOT NULL",
            "height, block_time",
        ),
    ]
    .into_iter()
    .flatten()
    .collect();
    eyre::ensure!(steps.len() == 2, "invalid steps");
    Ok(steps)
}

#[test]
fn the_steps_of_this_binary_form_one_chain() {
    assert_eq!(
        support_with(CANONICAL, &CANONICAL.steps()),
        Some(canonical_schema_support())
    );
    let wallet = UpgradedStore::Wallet;
    assert_eq!(
        support_with(wallet, &wallet.steps()),
        Some(wallet_schema_support())
    );
}

/// Every wallet step raises the floor to its target.
///
/// Pinned reads and writer commits require `wallet_control.schema_version`
/// to equal this binary's schema, which holds for every wallet the header
/// admits only under that rule.
#[test]
fn this_binary_opens_a_wallet_only_at_its_own_schema() {
    let support = wallet_schema_support();
    assert_eq!(support.compat_floor(), support.schema());
    assert_eq!(
        i32::from(support.schema().get()),
        crate::WALLET_SCHEMA_FORMAT_VERSION
    );
}

/// Gives `schema` and every table in it to a new role that is no superuser,
/// so row-level security can apply to the store's owner.
async fn give_to_plain_owner(client: &tokio_postgres::Client, schema: &str) -> eyre::Result<()> {
    client
        .batch_execute(&format!(
            "DROP ROLE IF EXISTS {schema}_owner;
             CREATE ROLE {schema}_owner NOSUPERUSER;
             ALTER SCHEMA {schema} OWNER TO {schema}_owner;
             DO $$ DECLARE owned record; BEGIN
                 FOR owned IN SELECT tablename FROM pg_tables WHERE schemaname = '{schema}' LOOP
                     EXECUTE format('ALTER TABLE {schema}.%I OWNER TO {schema}_owner',
                                    owned.tablename);
                 END LOOP;
             END $$;"
        ))
        .await?;
    Ok(())
}

/// Lets the owner of `{schema}.{table}` see only its first two rows.
fn hide_rows_from_owner_sql(schema: &str, table: &str) -> String {
    format!(
        "CREATE POLICY first_rows ON {schema}.{table} USING (height <= 2);
         ALTER TABLE {schema}.{table} ENABLE ROW LEVEL SECURITY;
         ALTER TABLE {schema}.{table} FORCE ROW LEVEL SECURITY;"
    )
}

/// Whether `outcome` is PostgreSQL's `insufficient_privilege` refusal.
///
/// With `row_security` off, a statement that a row-level security policy
/// would filter fails with it. The roles these tests run as hold every grant
/// the statement needs, so no missing grant reports the same code.
fn is_row_security_refusal<Output>(outcome: &Result<Output, PostgresStoreError>) -> bool {
    matches!(
        outcome,
        Err(PostgresStoreError::Sql { code: Some(code), .. }) if code == "42501"
    )
}

/// The grants `{schema}.{table}` carries for every role but its owner.
const GRANTS_SQL: &str = "SELECT coalesce(string_agg(
         pg_get_userbyid(g.grantee) || ':' || g.privilege_type || ':' || g.is_grantable, ','
         ORDER BY g.grantee, g.privilege_type), '')
     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     CROSS JOIN LATERAL aclexplode(c.relacl) g
     WHERE n.nspname = $1 AND c.relname = $2 AND g.grantee <> c.relowner";

async fn grants(
    client: &tokio_postgres::Client,
    schema: &str,
    table: &str,
) -> eyre::Result<String> {
    Ok(client
        .query_one(GRANTS_SQL, &[&schema, &table])
        .await?
        .get(0))
}

struct UpgradeEnv {
    client: tokio_postgres::Client,
    pool: PostgresClientPool,
    config: PostgresPoolConfig,
    schema: String,
}

impl UpgradeEnv {
    /// Provisions a schema with headers, both writer rows, and one reader role.
    async fn setup(slug: &str) -> eyre::Result<Self> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_upgrade_{slug}_{}", std::process::id());
        let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        tokio::spawn(connection);
        let config = PostgresPoolConfig::new(SecretString::from(url), &schema);
        let pool = PostgresClientPool::new(config.clone())?;
        provision_schema(&pool, NETWORK).await?;
        client
            .batch_execute(&format!(
                "CREATE ROLE {schema}_reader;
                 GRANT SELECT ON {schema}.block_header TO {schema}_reader;
                 INSERT INTO {schema}.block_header
                     SELECT h, decode(lpad(to_hex(h), 64, '0'), 'hex'),
                            decode(lpad(to_hex(h - 1), 64, '0'), 'hex'), h * 75, '\\x00'
                     FROM generate_series(1, {HEADERS}) h;
                 INSERT INTO {schema}.canonical_writer_fence
                     (id, owner_id, lease_term, lease_expires_at)
                     VALUES (1, 'writer', 7, clock_timestamp() + interval '1 hour');
                 INSERT INTO {schema}.mempool_writer_state
                     (id, writer_term, writer_identity, snapshot_epoch, certified_tip_height,
                      certified_tip_hash, latest_sequence, oldest_retained_sequence,
                      heartbeat_expires_at, network, updated_at)
                     VALUES (1, 3, 'writer', 1, 5, '\\x00', 0, 1,
                             clock_timestamp() + interval '1 hour', 'zcash-regtest', now());"
            ))
            .await?;
        Ok(Self {
            client,
            pool,
            config,
            schema,
        })
    }

    async fn number(&self, sql: &str) -> eyre::Result<i64> {
        let sql = sql.replace("{schema}", &self.schema);
        Ok(self.client.query_one(&sql, &[]).await?.get(0))
    }

    async fn cleanup(self) -> eyre::Result<()> {
        zinder_testkit::postgres::drop_test_schema(&self.client, &self.schema).await?;
        self.client
            .batch_execute(&format!(
                "DROP ROLE {schema}_reader; DROP ROLE IF EXISTS {schema}_owner",
                schema = self.schema
            ))
            .await?;
        Ok(())
    }

    /// Checks the rows, grants, and header both steps leave.
    async fn assert_upgraded(&self) -> eyre::Result<()> {
        for (sql, expected) in [
            (
                "SELECT count(*) FROM {schema}.block_header b JOIN {schema}.test_parent p \
                 ON p.height = b.height AND p.parent_hash = b.previous_block_hash",
                HEADERS,
            ),
            (
                "SELECT count(*) FROM {schema}.block_header b JOIN {schema}.test_time t \
                 ON t.height = b.height AND t.block_time = b.block_time",
                HEADERS,
            ),
            (
                "SELECT schema_version::int8 * 10 + compat_floor FROM {schema}.store_header_v1",
                33,
            ),
            (
                "SELECT count(*) FROM {schema}.schema_migrations_v1 \
                 WHERE finished_at IS NOT NULL AND completed_units = 5 AND total_units = 5",
                2,
            ),
            (
                "SELECT count(*) FROM unnest(ARRAY['test_parent', 'test_time']) t \
                 WHERE has_table_privilege('{schema}_reader', '{schema}.' || t, 'SELECT') \
                   AND NOT has_table_privilege('{schema}_reader', '{schema}.' || t, 'INSERT')",
                2,
            ),
        ] {
            assert_eq!(self.number(sql).await?, expected, "{sql}");
        }
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_owner_upgrade_runs_every_step() -> eyre::Result<()> {
    let env = UpgradeEnv::setup("all").await?;
    let steps = sample_steps()?;
    assert_eq!(
        upgrade_with(CANONICAL, &env.config, None, NETWORK, &[]).await?,
        SchemaUpgrade::NotNeeded
    );
    let target = SchemaVersion::new(3).ok_or_else(|| eyre::eyre!("schema zero"))?;
    assert_eq!(
        upgrade_with(CANONICAL, &env.config, None, NETWORK, &steps).await?,
        SchemaUpgrade::Finished(target)
    );
    env.assert_upgraded().await?;
    assert_eq!(
        upgrade_with(CANONICAL, &env.config, None, NETWORK, &steps).await?,
        SchemaUpgrade::NotNeeded
    );
    // The floor now refuses this binary, which knows only schema 1.
    assert!(matches!(
        admit_writer(&env.pool, NETWORK).await,
        Err(PostgresStoreError::SchemaAdmissionRefused {
            reason: RefusalReason::StoreNewerThanBinary { .. }
        })
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_owner_upgrade_fences_both_writers_and_continues() -> eyre::Result<()> {
    let env = UpgradeEnv::setup("resume").await?;
    let steps = sample_steps()?;
    let backfill = steps.first().ok_or_else(|| eyre::eyre!("no first step"))?;
    let run = StepRun {
        pool: &env.pool,
        scope: StepScope {
            store: CANONICAL,
            schema: env.schema.clone(),
        },
        network: NETWORK,
        backfill,
        to: 2,
    };
    run.begin(&steps).await?;
    assert!(run.copy_batch().await?);

    let copied = env
        .number("SELECT count(*) FROM {schema}.test_parent")
        .await?;
    assert_eq!(copied, i64::from(BATCH_ROWS));
    assert_eq!(
        env.number("SELECT completed_units FROM {schema}.schema_migrations_v1")
            .await?,
        copied
    );
    assert_eq!(
        env.number(
            "SELECT count(*) FROM {schema}.canonical_writer_fence f, {schema}.mempool_writer_state m \
             WHERE f.lease_term = 8 AND f.lease_expires_at < clock_timestamp() \
               AND m.writer_term = 4 AND m.heartbeat_expires_at < clock_timestamp() \
               AND m.certified_tip_height IS NULL"
        )
        .await?,
        1
    );
    let refused = admit_writer(&env.pool, NETWORK).await;
    assert!(
        matches!(
            refused,
            Err(PostgresStoreError::SchemaAdmissionRefused { .. }
                | PostgresStoreError::SchemaAdmissionWait {
                    code: ReasonCode::MigrationInProgress
                })
        ),
        "{refused:?}"
    );
    // A step with the same versions but other rows must not continue this one.
    let other = TableBackfill::new(
        SchemaVersion::BASELINE,
        ("block_header", "test_parent"),
        "height INT8 PRIMARY KEY, parent_hash BYTEA NOT NULL",
        "height, block_hash",
    )
    .ok_or_else(|| eyre::eyre!("invalid step"))?;
    assert!(
        upgrade_with(CANONICAL, &env.config, None, NETWORK, &[other])
            .await
            .is_err()
    );
    // A second owner that planned the same step before it was recorded.
    assert!(matches!(
        run.begin(&steps).await,
        Err(PostgresStoreError::SerializationFailure { .. })
    ));
    // A missing row keeps the step unfinished.
    assert!(matches!(
        run.finish().await,
        Err(PostgresStoreError::SerializationFailure { .. })
    ));

    upgrade_with(CANONICAL, &env.config, None, NETWORK, &steps).await?;
    env.assert_upgraded().await?;
    env.cleanup().await
}

/// An owner run initializes an empty canonical schema once, while the writer
/// waits until it exists.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn upgrade_canonical_schema_initializes_an_empty_schema() -> eyre::Result<()> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let schema = format!("zpg_upgrade_init_{}", std::process::id());
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
    tokio::spawn(connection);
    zinder_testkit::postgres::drop_test_schema(&client, &schema).await?;
    let config = PostgresPoolConfig::new(SecretString::from(url), &schema);
    let pool = PostgresClientPool::new(config.clone())?;
    assert!(matches!(
        admit_writer(&pool, NETWORK).await,
        Err(PostgresStoreError::SchemaAdmissionWait {
            code: ReasonCode::StoreUninitialized
        })
    ));
    let expected = if cfg!(zinder_migration_rehearsal) {
        SchemaVersion::new(2).ok_or_else(|| eyre::eyre!("schema 2"))?
    } else {
        SchemaVersion::BASELINE
    };
    assert_eq!(
        crate::upgrade_canonical_schema(&config, NETWORK).await?,
        SchemaUpgrade::Initialized(expected)
    );
    assert_eq!(
        crate::upgrade_canonical_schema(&config, NETWORK).await?,
        SchemaUpgrade::NotNeeded
    );
    assert!(admit_writer(&pool, NETWORK).await.is_ok());
    zinder_testkit::postgres::drop_test_schema(&client, &schema).await?;
    Ok(())
}

/// `FORCE ROW LEVEL SECURITY` applies a policy to the table's owner. A step
/// that read through it would count and copy only the rows the policy shows.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_owner_upgrade_fails_when_a_policy_hides_source_rows() -> eyre::Result<()> {
    let env = UpgradeEnv::setup("rls").await?;
    give_to_plain_owner(&env.client, &env.schema).await?;
    env.client
        .batch_execute(&hide_rows_from_owner_sql(&env.schema, "block_header"))
        .await?;
    let steps = sample_steps()?;

    let hidden = upgrade_with(CANONICAL, &env.config, None, NETWORK, &steps).await;
    assert!(is_row_security_refusal(&hidden), "{hidden:?}");
    for (sql, expected) in [
        ("SELECT count(*) FROM {schema}.schema_migrations_v1", 0),
        (
            "SELECT schema_version::int8 FROM {schema}.store_header_v1",
            1,
        ),
        (
            "SELECT count(*) FROM pg_tables WHERE schemaname = '{schema}' \
             AND tablename = 'test_parent'",
            0,
        ),
    ] {
        assert_eq!(env.number(sql).await?, expected, "{sql}");
    }

    // A policy that appears after the step began fails its copy and its
    // final count the same way.
    let unforce = format!(
        "ALTER TABLE {}.block_header NO FORCE ROW LEVEL SECURITY",
        env.schema
    );
    env.client.batch_execute(&unforce).await?;
    let backfill = steps.first().ok_or_else(|| eyre::eyre!("no first step"))?;
    let run = StepRun {
        pool: &env.pool,
        scope: StepScope {
            store: CANONICAL,
            schema: env.schema.clone(),
        },
        network: NETWORK,
        backfill,
        to: 2,
    };
    run.begin(&steps).await?;
    env.client
        .batch_execute(&unforce.replace("NO FORCE", "FORCE"))
        .await?;
    assert!(is_row_security_refusal(&run.copy_batch().await));
    assert!(is_row_security_refusal(&run.finish().await));
    assert_eq!(
        env.number("SELECT count(*) FROM {schema}.test_parent")
            .await?,
        0
    );

    env.client.batch_execute(&unforce).await?;
    upgrade_with(CANONICAL, &env.config, None, NETWORK, &steps).await?;
    env.assert_upgraded().await?;
    env.cleanup().await
}

/// The owner's default privileges can grant more on a new table than its
/// source table carries. The step's table keeps none of it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_owner_upgrade_gives_a_table_exactly_its_source_grants() -> eyre::Result<()> {
    let env = UpgradeEnv::setup("grants").await?;
    env.client
        .batch_execute(&format!(
            "ALTER DEFAULT PRIVILEGES IN SCHEMA {schema}
                 GRANT ALL ON TABLES TO {schema}_reader, PUBLIC;
             GRANT INSERT ON {schema}.block_header TO {schema}_reader WITH GRANT OPTION;",
            schema = env.schema
        ))
        .await?;
    upgrade_with(CANONICAL, &env.config, None, NETWORK, &sample_steps()?).await?;

    let source = grants(&env.client, &env.schema, "block_header").await?;
    assert_eq!(
        source,
        format!("{0}_reader:INSERT:true,{0}_reader:SELECT:false", env.schema)
    );
    for target in ["test_parent", "test_time"] {
        assert_eq!(
            grants(&env.client, &env.schema, target).await?,
            source,
            "{target}"
        );
    }
    env.cleanup().await
}

/// Drops the ledger's null-pair CHECK constraint so malformed progress rows
/// can be inserted into a disposable test schema to verify admission checks.
async fn drop_ledger_progress_pair_check(
    client: &tokio_postgres::Client,
    schema: &str,
) -> eyre::Result<()> {
    client
        .batch_execute(&format!(
            "DO $$ DECLARE check_name text; BEGIN
                 WITH target_constraints AS MATERIALIZED (
                     SELECT c.oid, c.conname
                     FROM pg_constraint c
                     WHERE c.conrelid = '{schema}.schema_migrations_v1'::regclass
                       AND c.contype = 'c'
                 )
                 SELECT conname INTO check_name
                 FROM target_constraints
                 WHERE pg_get_constraintdef(oid) LIKE '%completed_units%';
                 IF check_name IS NOT NULL THEN
                     EXECUTE format(
                         'ALTER TABLE {schema}.schema_migrations_v1 DROP CONSTRAINT %I',
                         check_name
                     );
                 END IF;
             END $$;"
        ))
        .await?;
    Ok(())
}

const PROGRESS_CASES: [(&str, &str, &str, bool); 8] = [
    ("untracked", "NULL", "NULL", true),
    ("complete", "5", "5", true),
    ("partial", "3", "5", false),
    ("completed_only", "3", "NULL", false),
    ("total_only", "NULL", "5", false),
    ("zero_zero", "0", "0", false),
    ("negative_completed", "-1", "5", false),
    ("completed_above_total", "6", "5", false),
];

/// Raises `store_header_v1` by one schema while keeping `compat_floor` at this
/// binary's schema so a valid `from -> to` finished row matches the header and
/// `header.admits(binary)` holds.
async fn prepare_header_for_finished_step(
    client: &tokio_postgres::Client,
    schema: &str,
    identity: zinder_store::schema_admission::StoreIdentity,
    support: &zinder_store::schema_admission::SchemaSupport,
) -> eyre::Result<(i32, i32, i32, zinder_store::schema_admission::StoreHeader)> {
    drop_ledger_progress_pair_check(client, schema).await?;
    let from_schema = i32::from(support.schema().get());
    let to_schema = from_schema + 1;
    let compat_floor = i32::from(support.compat_floor().get());
    let to_version = SchemaVersion::new(u16::try_from(to_schema)?)
        .ok_or_else(|| eyre::eyre!("invalid target schema version"))?;
    let expected_header = zinder_store::schema_admission::StoreHeader::new(
        identity,
        NETWORK,
        to_version,
        support.compat_floor(),
    )
    .ok_or_else(|| eyre::eyre!("invalid test header"))?;
    client
        .batch_execute(&format!(
            "UPDATE {schema}.store_header_v1
             SET schema_version = {to_schema}, compat_floor = {compat_floor};"
        ))
        .await?;
    Ok((from_schema, to_schema, compat_floor, expected_header))
}

async fn replace_finished_ledger_row(
    client: &tokio_postgres::Client,
    schema: &str,
    (from_schema, to_schema, compat_floor): (i32, i32, i32),
    (completed, total): (&str, &str),
) -> eyre::Result<()> {
    client
        .batch_execute(&format!(
            "DELETE FROM {schema}.schema_migrations_v1;
             INSERT INTO {schema}.schema_migrations_v1
                 (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                  completed_units, total_units, finished_at)
             VALUES ({from_schema}, {to_schema}, {compat_floor},
                     decode(repeat('5a', 32), 'hex'), 'blocking',
                     {completed}, {total}, clock_timestamp());"
        ))
        .await?;
    Ok(())
}

fn expected_progress_observation(
    header: zinder_store::schema_admission::StoreHeader,
    valid: bool,
) -> zinder_store::schema_admission::StoreObservation {
    use zinder_store::schema_admission::{
        JournalState, RebuildState, StoreContents, StoreObservation,
    };

    StoreObservation::new(StoreContents::Header(header))
        .with_journal(if valid {
            JournalState::Absent
        } else {
            JournalState::Unreadable
        })
        .with_rebuild(RebuildState::Absent)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn finished_ledger_row_with_incomplete_progress_fails_every_admission_check()
-> eyre::Result<()> {
    use zinder_store::schema_admission::StoreIdentity;

    use crate::{
        canonical_admission::{RetainedAdmission, store_admits_sql},
        schema_inspection::inspect_canonical_store_with_pool,
    };

    let env = UpgradeEnv::setup("incomplete_progress").await?;
    let support = canonical_schema_support();
    let (from_schema, to_schema, compat_floor, expected_header) = prepare_header_for_finished_step(
        &env.client,
        &env.schema,
        StoreIdentity::Canonical,
        &support,
    )
    .await?;
    let admitted = admit_writer(&env.pool, NETWORK).await?;
    let retained = RetainedAdmission::new(&env.schema, NETWORK, admitted);

    for (label, completed, total, valid) in PROGRESS_CASES {
        replace_finished_ledger_row(
            &env.client,
            &env.schema,
            (from_schema, to_schema, compat_floor),
            (completed, total),
        )
        .await?;

        let unchanged: bool = env
            .client
            .query_one(&format!("SELECT {}", retained.unchanged_sql()), &[])
            .await?
            .get(0);
        assert_eq!(unchanged, valid, "unchanged_sql for {label}");

        let store_admits: bool = env
            .client
            .query_one(
                &format!("SELECT {}", store_admits_sql(&env.schema, NETWORK)),
                &[],
            )
            .await?
            .get(0);
        assert_eq!(store_admits, valid, "store_admits_sql for {label}");

        let observation = inspect_canonical_store_with_pool(&env.pool).await?;
        assert_eq!(
            observation,
            expected_progress_observation(expected_header, valid),
            "inspect observation for {label}"
        );

        let inspected = admit_writer(&env.pool, NETWORK).await;
        if valid {
            assert!(inspected.is_ok(), "admit_writer for {label}: {inspected:?}");
        } else {
            assert!(
                matches!(
                    inspected,
                    Err(PostgresStoreError::SchemaAdmissionRefused { .. }
                        | PostgresStoreError::SchemaAdmissionWait { .. })
                ),
                "admit_writer for {label}: {inspected:?}"
            );
        }
    }
    env.cleanup().await
}

#[path = "schema_upgrade_tests/pinned.rs"]
mod pinned;
#[path = "schema_upgrade_tests/wallet.rs"]
mod wallet;
