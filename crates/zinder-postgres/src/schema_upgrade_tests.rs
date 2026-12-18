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
            .batch_execute(&format!("DROP ROLE {}_reader", self.schema))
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
                "SELECT schema_version::int8 * 10 + compat_floor FROM {schema}.store_header",
                33,
            ),
            (
                "SELECT count(*) FROM {schema}.schema_migrations \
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
        upgrade_with(CANONICAL, &env.config, NETWORK, &[]).await?,
        SchemaUpgrade::NotNeeded
    );
    let target = SchemaVersion::new(3).ok_or_else(|| eyre::eyre!("schema zero"))?;
    assert_eq!(
        upgrade_with(CANONICAL, &env.config, NETWORK, &steps).await?,
        SchemaUpgrade::Finished(target)
    );
    env.assert_upgraded().await?;
    assert_eq!(
        upgrade_with(CANONICAL, &env.config, NETWORK, &steps).await?,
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
        env.number("SELECT completed_units FROM {schema}.schema_migrations")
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
        upgrade_with(CANONICAL, &env.config, NETWORK, &[other])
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

    upgrade_with(CANONICAL, &env.config, NETWORK, &steps).await?;
    env.assert_upgraded().await?;
    env.cleanup().await
}

#[path = "schema_upgrade_tests/wallet.rs"]
mod wallet;
