//! In-place schema upgrades of a wallet schema, with sample steps.

use std::time::Duration;

use secrecy::SecretString;
use zinder_core::{BlockHash, BlockHeight, BlockId};
use zinder_store::schema_admission::{JournalConflict, ReasonCode, RefusalReason, SchemaVersion};

use super::{
    NETWORK, give_to_plain_owner, grants, hide_rows_from_owner_sql, is_row_security_refusal,
};
use crate::{
    PostgresPoolConfig, PostgresStoreError, PostgresWalletStore, PostgresWalletWriterFence,
    connection::PostgresClientPool,
    schema_upgrade::{
        BATCH_ROWS, SchemaUpgrade, StepRun, StepScope, TableBackfill, UpgradedStore, upgrade_with,
    },
};

const WALLET: UpgradedStore = UpgradedStore::Wallet;
const SETTLED: i64 = 5;
const LEASE: Duration = Duration::from_secs(60);

/// Schema 2 copies each settled block's hash, and schema 3 copies it again.
fn sample_steps() -> eyre::Result<Vec<TableBackfill>> {
    let step = |from, target| {
        SchemaVersion::new(from).and_then(|from| {
            TableBackfill::new(
                from,
                ("settled_block_hash", target),
                "height INT8 PRIMARY KEY, block_hash BYTEA NOT NULL",
                "height, block_hash",
            )
        })
    };
    let steps: Vec<_> = [step(1, "test_settled"), step(2, "test_settled_again")]
        .into_iter()
        .flatten()
        .collect();
    eyre::ensure!(steps.len() == 2, "invalid steps");
    Ok(steps)
}

struct WalletEnv {
    client: tokio_postgres::Client,
    pool: PostgresClientPool,
    config: PostgresPoolConfig,
    schema: String,
}

impl WalletEnv {
    /// Creates a wallet schema as its projector does, with one reader role.
    async fn setup(slug: &str) -> eyre::Result<Self> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_wstep_{slug}_{}", std::process::id());
        let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        tokio::spawn(connection);
        let config = PostgresPoolConfig::new(SecretString::from(url), &schema);
        let pool = PostgresClientPool::new(config.clone())?;
        crate::upgrade_wallet_schema(&config, "zpg_wstep_canonical", NETWORK).await?;
        client
            .batch_execute(&format!(
                "DROP ROLE IF EXISTS {schema}_reader;
                 CREATE ROLE {schema}_reader;
                 GRANT SELECT ON {schema}.settled_block_hash TO {schema}_reader;"
            ))
            .await?;
        Ok(Self {
            client,
            pool,
            config,
            schema,
        })
    }

    /// Claims the wallet as its projector and starts a build, which records
    /// the `wallet_control` row.
    async fn start_build(&self) -> eyre::Result<PostgresWalletWriterFence> {
        let fence = self.claim().await?;
        self.write_as(&fence).await?;
        Ok(fence)
    }

    async fn claim(&self) -> Result<PostgresWalletWriterFence, PostgresStoreError> {
        PostgresWalletStore::claim_writer_fence(&self.config, "projector", LEASE).await
    }

    /// One projector write under `fence`: the transaction that starts a build.
    async fn write_as(&self, fence: &PostgresWalletWriterFence) -> Result<(), PostgresStoreError> {
        let tip = BlockId::new(BlockHeight::new(0), BlockHash::from_bytes([7; 32]));
        PostgresWalletStore::begin_cold_build(self.config.clone(), NETWORK, 100, tip, fence.clone())
            .await
            .map(drop)
    }

    /// Creates a login role with the wallet writer's grants, as a projector
    /// that is no superuser connects, and returns its pool configuration.
    async fn projector_role(&self) -> eyre::Result<PostgresPoolConfig> {
        let (schema, admin) = (
            &self.schema,
            std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?,
        );
        self.client
            .batch_execute(&format!(
                "DROP ROLE IF EXISTS {schema}_writer;
                 CREATE ROLE {schema}_writer LOGIN PASSWORD 'projector' NOSUPERUSER;
                 GRANT USAGE ON SCHEMA {schema} TO {schema}_writer;
                 GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
                     ON ALL TABLES IN SCHEMA {schema} TO {schema}_writer;
                 REVOKE INSERT, UPDATE, DELETE, TRUNCATE
                     ON {schema}.store_header_v1, {schema}.schema_migrations_v1 FROM {schema}_writer;"
            ))
            .await?;
        let (protocol, rest) = admin
            .split_once("://")
            .ok_or_else(|| eyre::eyre!("database URL without a scheme"))?;
        let (_, host) = rest
            .rsplit_once('@')
            .ok_or_else(|| eyre::eyre!("database URL without credentials"))?;
        Ok(PostgresPoolConfig::new(
            SecretString::from(format!("{protocol}://{schema}_writer:projector@{host}")),
            schema,
        ))
    }

    async fn settle_blocks(&self) -> eyre::Result<()> {
        self.client
            .batch_execute(&format!(
                "INSERT INTO {}.settled_block_hash
                     SELECT h, decode(lpad(to_hex(h), 64, '0'), 'hex')
                     FROM generate_series(1, {SETTLED}) h",
                self.schema
            ))
            .await?;
        Ok(())
    }

    fn run<'run>(&'run self, backfill: &'run TableBackfill) -> StepRun<'run> {
        StepRun {
            pool: &self.pool,
            scope: StepScope {
                store: WALLET,
                schema: self.schema.clone(),
            },
            network: NETWORK,
            backfill,
            to: 2,
        }
    }

    async fn number(&self, sql: &str) -> eyre::Result<i64> {
        let sql = sql.replace("{schema}", &self.schema);
        Ok(self.client.query_one(&sql, &[]).await?.get(0))
    }

    async fn cleanup(self) -> eyre::Result<()> {
        zinder_testkit::postgres::drop_test_schema(&self.client, &self.schema).await?;
        self.client
            .batch_execute(&format!(
                "DROP ROLE {schema}_reader;
                 DROP ROLE IF EXISTS {schema}_owner;
                 DROP ROLE IF EXISTS {schema}_writer;",
                schema = self.schema
            ))
            .await?;
        Ok(())
    }

    /// Checks the rows, grants, header, and control row both steps leave.
    async fn assert_upgraded(&self) -> eyre::Result<()> {
        for (sql, expected) in [
            (
                "SELECT count(*) FROM {schema}.settled_block_hash s JOIN {schema}.test_settled t \
                 ON t.height = s.height AND t.block_hash = s.block_hash",
                SETTLED,
            ),
            (
                "SELECT count(*) FROM {schema}.settled_block_hash s \
                 JOIN {schema}.test_settled_again t \
                 ON t.height = s.height AND t.block_hash = s.block_hash",
                SETTLED,
            ),
            (
                "SELECT schema_version::int8 * 10 + compat_floor FROM {schema}.store_header_v1",
                33,
            ),
            (
                "SELECT schema_version::int8 FROM {schema}.wallet_control",
                3,
            ),
            (
                "SELECT count(*) FROM {schema}.schema_migrations_v1 \
                 WHERE finished_at IS NOT NULL AND completed_units = 5 AND total_units = 5",
                2,
            ),
            (
                "SELECT count(*) FROM unnest(ARRAY['test_settled', 'test_settled_again']) t \
                 WHERE has_table_privilege('{schema}_reader', '{schema}.' || t, 'SELECT') \
                   AND NOT has_table_privilege('{schema}_reader', '{schema}.' || t, 'INSERT')",
                2,
            ),
        ] {
            assert_eq!(self.number(sql).await?, expected, "{sql}");
        }
        Ok(())
    }

    /// Requires this binary, which knows only schema 1, to refuse the wallet
    /// as its projector and as a reader.
    async fn assert_newer_than_this_binary(&self) {
        let opens = [
            PostgresWalletStore::admit_writer_schema(&self.config, "canonical", NETWORK).await,
            PostgresWalletStore::inspect_control_state(&self.config, NETWORK)
                .await
                .map(drop),
        ];
        for opened in opens {
            assert!(
                matches!(
                    opened,
                    Err(PostgresStoreError::SchemaAdmissionRefused {
                        reason: RefusalReason::StoreNewerThanBinary { .. }
                    })
                ),
                "{opened:?}"
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_wallet_upgrade_runs_every_step() -> eyre::Result<()> {
    let env = WalletEnv::setup("all").await?;
    let fence = env.start_build().await?;
    env.settle_blocks().await?;
    let steps = sample_steps()?;
    assert_eq!(
        upgrade_with(
            WALLET,
            &env.config,
            Some("zpg_wstep_canonical"),
            NETWORK,
            &[]
        )
        .await?,
        SchemaUpgrade::NotNeeded
    );
    let target = SchemaVersion::new(3).ok_or_else(|| eyre::eyre!("schema zero"))?;
    assert_eq!(
        upgrade_with(
            WALLET,
            &env.config,
            Some("zpg_wstep_canonical"),
            NETWORK,
            &steps
        )
        .await?,
        SchemaUpgrade::Finished(target)
    );
    env.assert_upgraded().await?;
    assert_eq!(
        upgrade_with(
            WALLET,
            &env.config,
            Some("zpg_wstep_canonical"),
            NETWORK,
            &steps
        )
        .await?,
        SchemaUpgrade::NotNeeded
    );
    env.assert_newer_than_this_binary().await;
    // The projector of the earlier release cannot take the wallet back, and
    // the lease it held ended.
    assert!(matches!(
        env.claim().await,
        Err(PostgresStoreError::SchemaAdmissionRefused {
            reason: RefusalReason::StoreNewerThanBinary { .. }
        })
    ));
    assert!(matches!(
        env.write_as(&fence).await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn upgrade_wallet_schema_initializes_an_empty_schema() -> eyre::Result<()> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let schema = format!("zpg_wstep_absent_{}", std::process::id());
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
    tokio::spawn(connection);
    zinder_testkit::postgres::drop_test_schema(&client, &schema).await?;
    let config = PostgresPoolConfig::new(SecretString::from(url), &schema);
    let target = crate::wallet_schema_support().schema();
    assert_eq!(
        crate::upgrade_wallet_schema(&config, "zpg_wstep_canonical", NETWORK).await?,
        SchemaUpgrade::Initialized(target)
    );
    assert_eq!(
        crate::upgrade_wallet_schema(&config, "zpg_wstep_canonical", NETWORK).await?,
        SchemaUpgrade::NotNeeded
    );
    PostgresWalletStore::admit_writer(&config, NETWORK).await?;
    zinder_testkit::postgres::drop_test_schema(&client, &schema).await?;
    Ok(())
}

fn assert_sample_step_refuses_claim(
    claimed: &Result<PostgresWalletWriterFence, PostgresStoreError>,
) {
    if cfg!(zinder_migration_rehearsal) {
        assert!(
            matches!(
                claimed,
                Err(PostgresStoreError::SchemaAdmissionRefused {
                    reason: RefusalReason::MigrationInProgress {
                        cause: JournalConflict::StepMismatch,
                        ..
                    }
                })
            ),
            "{claimed:?}"
        );
    } else {
        assert!(
            matches!(
                claimed,
                Err(PostgresStoreError::SchemaAdmissionRefused {
                    reason: RefusalReason::StoreNewerThanBinary { minimum_schema }
                }) if minimum_schema.get() == 2
            ),
            "{claimed:?}"
        );
    }
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_wallet_upgrade_fences_the_projector_and_continues() -> eyre::Result<()> {
    let env = WalletEnv::setup("resume").await?;
    let fence = env.start_build().await?;
    env.settle_blocks().await?;
    let steps = sample_steps()?;
    let backfill = steps.first().ok_or_else(|| eyre::eyre!("no first step"))?;
    let run = env.run(backfill);
    run.begin(&steps).await?;
    assert!(run.copy_batch().await?);

    let copied = env
        .number("SELECT count(*) FROM {schema}.test_settled")
        .await?;
    assert_eq!(copied, i64::from(BATCH_ROWS));
    assert_eq!(
        env.number("SELECT completed_units FROM {schema}.schema_migrations_v1")
            .await?,
        copied
    );
    assert_eq!(
        env.number(
            "SELECT count(*) FROM {schema}.wallet_writer_fence \
             WHERE lease_term = 2 AND lease_expires_at < clock_timestamp()"
        )
        .await?,
        1
    );
    // The projector that held the wallet can no longer write or renew, and
    // no projector can claim it while the step is unfinished.
    assert!(matches!(
        env.write_as(&fence).await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    assert!(matches!(
        PostgresWalletStore::renew_writer_fence(&env.config, &fence, LEASE).await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    assert_sample_step_refuses_claim(&env.claim().await);
    assert_eq!(
        env.number("SELECT lease_term FROM {schema}.wallet_writer_fence")
            .await?,
        2,
        "a refused claim leaves the fence as the owner set it"
    );
    // A step with the same versions but other rows must not continue this one.
    assert_wallet_step_guards(&env, &run, &steps).await?;
    upgrade_with(
        WALLET,
        &env.config,
        Some("zpg_wstep_canonical"),
        NETWORK,
        &steps,
    )
    .await?;
    env.assert_upgraded().await?;
    env.cleanup().await
}

async fn assert_wallet_step_guards(
    env: &WalletEnv,
    run: &StepRun<'_>,
    steps: &[TableBackfill],
) -> eyre::Result<()> {
    let other = TableBackfill::new(
        SchemaVersion::BASELINE,
        ("settled_block_hash", "test_settled"),
        "height INT8 PRIMARY KEY, block_hash BYTEA NOT NULL",
        "height, decode('00', 'hex')",
    )
    .ok_or_else(|| eyre::eyre!("invalid step"))?;
    assert!(
        upgrade_with(
            WALLET,
            &env.config,
            Some("zpg_wstep_canonical"),
            NETWORK,
            &[other],
        )
        .await
        .is_err()
    );
    // A second owner that planned the same step before it was recorded.
    assert!(matches!(
        run.begin(steps).await,
        Err(PostgresStoreError::SerializationFailure { .. })
    ));
    // A missing row keeps the step unfinished, and the control row unchanged.
    assert!(matches!(
        run.finish().await,
        Err(PostgresStoreError::SerializationFailure { .. })
    ));
    assert_eq!(
        env.number("SELECT schema_version::int8 FROM {schema}.wallet_control")
            .await?,
        1
    );
    Ok(())
}

/// The step is interrupted after every row is copied and before its
/// finishing transaction.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_wallet_upgrade_interrupted_before_it_finishes_continues() -> eyre::Result<()> {
    let env = WalletEnv::setup("unfinished").await?;
    env.start_build().await?;
    env.settle_blocks().await?;
    let steps = sample_steps()?;
    let backfill = steps.first().ok_or_else(|| eyre::eyre!("no first step"))?;
    let run = env.run(backfill);
    run.begin(&steps).await?;
    while run.copy_batch().await? {}
    assert_eq!(
        env.number(
            "SELECT count(*) FROM {schema}.schema_migrations_v1 \
             WHERE finished_at IS NULL AND completed_units = total_units"
        )
        .await?,
        1
    );
    assert_eq!(
        env.number("SELECT schema_version::int8 FROM {schema}.store_header_v1")
            .await?,
        1,
        "the header changes only in the finishing transaction"
    );

    upgrade_with(
        WALLET,
        &env.config,
        Some("zpg_wstep_canonical"),
        NETWORK,
        &steps,
    )
    .await?;
    env.assert_upgraded().await?;
    env.cleanup().await
}

/// A wallet no projector has claimed has no fence row. The owner's step
/// waits for a first claim in progress, and then ends its term.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_wallet_upgrade_ends_a_first_claim_in_progress() -> eyre::Result<()> {
    let env = WalletEnv::setup("firstclaim").await?;
    let steps = sample_steps()?;
    let backfill = steps.first().ok_or_else(|| eyre::eyre!("no first step"))?;
    let run = env.run(backfill);

    env.client
        .batch_execute(&format!(
            "BEGIN;
             INSERT INTO {}.wallet_writer_fence (id, owner_id, lease_term, lease_expires_at)
                 VALUES (1, 'projector', 1, clock_timestamp() + interval '1 hour');",
            env.schema
        ))
        .await?;
    {
        let begin = run.begin(&steps);
        tokio::pin!(begin);
        let waited = tokio::time::timeout(Duration::from_millis(500), &mut begin).await;
        assert!(waited.is_err(), "the step must wait for the claim");
        env.client.batch_execute("COMMIT").await?;
        begin.await?;
    }

    let claimed = PostgresWalletWriterFence::new("projector", 1);
    assert!(matches!(
        env.write_as(&claimed).await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    assert_eq!(
        env.number(
            "SELECT count(*) FROM {schema}.wallet_writer_fence \
             WHERE lease_term = 2 AND lease_expires_at < clock_timestamp()"
        )
        .await?,
        1
    );
    env.cleanup().await
}

/// With no claim at all, the owner inserts the fence row itself.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_wallet_upgrade_fences_a_wallet_no_projector_claimed() -> eyre::Result<()> {
    let env = WalletEnv::setup("unclaimed").await?;
    let steps = sample_steps()?;
    let backfill = steps.first().ok_or_else(|| eyre::eyre!("no first step"))?;
    env.run(backfill).begin(&steps).await?;
    assert_eq!(
        env.number(
            "SELECT count(*) FROM {schema}.wallet_writer_fence \
             WHERE lease_term = 1 AND lease_expires_at < clock_timestamp()"
        )
        .await?,
        1
    );
    assert_sample_step_refuses_claim(&env.claim().await);
    upgrade_with(
        WALLET,
        &env.config,
        Some("zpg_wstep_canonical"),
        NETWORK,
        &steps,
    )
    .await?;
    env.assert_newer_than_this_binary().await;
    env.cleanup().await
}

/// A row-level security policy on the ledger can show a role only finished
/// steps.
///
/// The projector's open and its claim must not take the ledger's word for it
/// then: the owner has expired the lease and is copying rows.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_policy_cannot_hide_an_unfinished_step_from_the_projector() -> eyre::Result<()> {
    let env = WalletEnv::setup("rls_ledger").await?;
    let projector = env.projector_role().await?;
    env.client
        .batch_execute(&format!(
            "ALTER TABLE {schema}.schema_migrations_v1 ENABLE ROW LEVEL SECURITY;
             CREATE POLICY finished_steps ON {schema}.schema_migrations_v1
                 FOR SELECT TO {schema}_writer USING (finished_at IS NOT NULL);",
            schema = env.schema
        ))
        .await?;
    // A role no policy filters opens and claims the wallet as before.
    env.start_build().await?;
    env.settle_blocks().await?;
    let steps = sample_steps()?;
    let backfill = steps.first().ok_or_else(|| eyre::eyre!("no first step"))?;
    env.run(backfill).begin(&steps).await?;

    let opens = [
        PostgresWalletStore::admit_writer_schema(&projector, "canonical", NETWORK).await,
        PostgresWalletStore::claim_writer_fence(&projector, "projector", LEASE)
            .await
            .map(drop),
        PostgresWalletStore::inspect_control_state(&projector, NETWORK)
            .await
            .map(drop),
    ];
    for opened in opens {
        assert!(is_row_security_refusal(&opened), "{opened:?}");
    }
    assert_eq!(
        env.number(
            "SELECT count(*) FROM {schema}.wallet_writer_fence \
             WHERE lease_term = 2 AND lease_expires_at < clock_timestamp()"
        )
        .await?,
        1,
        "the refused claim leaves the fence as the owner set it"
    );
    // A role no policy filters reads the step. The full inspection decides
    // for it, and this binary declares no step to the sample's schema.
    let unfiltered = env.claim().await;
    assert!(
        matches!(
            unfiltered,
            Err(PostgresStoreError::SchemaAdmissionRefused {
                reason: RefusalReason::StoreNewerThanBinary { .. }
            } | PostgresStoreError::SchemaAdmissionWait {
                code: ReasonCode::MigrationInProgress
            })
        ),
        "{unfiltered:?}"
    );
    env.cleanup().await
}

/// `FORCE ROW LEVEL SECURITY` applies a policy to the table's owner. A step
/// that read through it would count and copy only the rows the policy shows.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_wallet_upgrade_fails_when_a_policy_hides_source_rows() -> eyre::Result<()> {
    let env = WalletEnv::setup("rls_source").await?;
    env.start_build().await?;
    env.settle_blocks().await?;
    give_to_plain_owner(&env.client, &env.schema).await?;
    env.client
        .batch_execute(&hide_rows_from_owner_sql(&env.schema, "settled_block_hash"))
        .await?;
    let steps = sample_steps()?;

    let hidden = upgrade_with(
        WALLET,
        &env.config,
        Some("zpg_wstep_canonical"),
        NETWORK,
        &steps,
    )
    .await;
    assert!(is_row_security_refusal(&hidden), "{hidden:?}");
    for (sql, expected) in [
        ("SELECT count(*) FROM {schema}.schema_migrations_v1", 0),
        (
            "SELECT schema_version::int8 FROM {schema}.store_header_v1",
            1,
        ),
        (
            "SELECT schema_version::int8 FROM {schema}.wallet_control",
            1,
        ),
    ] {
        assert_eq!(env.number(sql).await?, expected, "{sql}");
    }

    // A policy that appears after the step began fails its copy and its
    // final count the same way.
    let unforce = format!(
        "ALTER TABLE {}.settled_block_hash NO FORCE ROW LEVEL SECURITY",
        env.schema
    );
    env.client.batch_execute(&unforce).await?;
    let backfill = steps.first().ok_or_else(|| eyre::eyre!("no first step"))?;
    let run = env.run(backfill);
    run.begin(&steps).await?;
    env.client
        .batch_execute(&unforce.replace("NO FORCE", "FORCE"))
        .await?;
    assert!(is_row_security_refusal(&run.copy_batch().await));
    assert!(is_row_security_refusal(&run.finish().await));
    assert_eq!(
        env.number("SELECT count(*) FROM {schema}.test_settled")
            .await?,
        0
    );

    env.client.batch_execute(&unforce).await?;
    upgrade_with(
        WALLET,
        &env.config,
        Some("zpg_wstep_canonical"),
        NETWORK,
        &steps,
    )
    .await?;
    env.assert_upgraded().await?;
    env.cleanup().await
}

/// The owner's default privileges can grant more on a new table than its
/// source table carries. The step's table keeps none of it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_wallet_upgrade_gives_a_table_exactly_its_source_grants() -> eyre::Result<()> {
    let env = WalletEnv::setup("grants").await?;
    env.start_build().await?;
    env.settle_blocks().await?;
    env.client
        .batch_execute(&format!(
            "ALTER DEFAULT PRIVILEGES IN SCHEMA {schema}
                 GRANT ALL ON TABLES TO {schema}_reader, PUBLIC;",
            schema = env.schema
        ))
        .await?;
    upgrade_with(
        WALLET,
        &env.config,
        Some("zpg_wstep_canonical"),
        NETWORK,
        &sample_steps()?,
    )
    .await?;

    let source = grants(&env.client, &env.schema, "settled_block_hash").await?;
    assert_eq!(source, format!("{}_reader:SELECT:false", env.schema));
    for target in ["test_settled", "test_settled_again"] {
        assert_eq!(
            grants(&env.client, &env.schema, target).await?,
            source,
            "{target}"
        );
    }
    env.cleanup().await
}

/// The wallet step the migration rehearsal's binary declares, on a wallet
/// the released binary built.
#[cfg(zinder_migration_rehearsal)]
mod rehearsal {
    use super::{
        BATCH_ROWS, LEASE, NETWORK, PostgresStoreError, PostgresWalletStore, ReasonCode, SETTLED,
        SchemaUpgrade, SchemaVersion, WALLET, WalletEnv,
    };
    use crate::upgrade_wallet_schema;

    /// How far the step runs before its owner is interrupted.
    #[derive(Clone, Copy)]
    enum Interrupted {
        AfterOneBatch,
        BeforeFinishing,
    }

    impl WalletEnv {
        /// Leaves the wallet as the released binary builds it: at schema 1,
        /// without the rehearsal's table.
        async fn leave_at_schema_1(&self) -> eyre::Result<()> {
            self.client
                .batch_execute(&format!(
                    "DROP TABLE {schema}.rehearsal_settled_block;
                     UPDATE {schema}.store_header_v1 SET schema_version = 1, compat_floor = 1;
                     UPDATE {schema}.wallet_control SET schema_version = 1;",
                    schema = self.schema
                ))
                .await?;
            Ok(())
        }
    }

    fn assert_waits_for(outcome: &Result<(), PostgresStoreError>, expected: ReasonCode) {
        assert!(
            matches!(
                outcome,
                Err(PostgresStoreError::SchemaAdmissionWait { code }) if *code == expected
            ),
            "{outcome:?}"
        );
    }

    /// Requires this binary's projector and readers to wait with `code`.
    async fn assert_runtimes_wait(env: &WalletEnv, code: ReasonCode) {
        assert_waits_for(&env.claim().await.map(drop), code);
        assert_waits_for(
            &PostgresWalletStore::inspect_control_state(&env.config, NETWORK)
                .await
                .map(drop),
            code,
        );
    }

    async fn assert_numbers(env: &WalletEnv, expected: &[(&str, i64)]) -> eyre::Result<()> {
        for (sql, number) in expected {
            assert_eq!(env.number(sql).await?, *number, "{sql}");
        }
        Ok(())
    }

    const HEADER: &str =
        "SELECT schema_version::int8 * 10 + compat_floor FROM {schema}.store_header_v1";
    const CONTROL: &str = "SELECT schema_version::int8 FROM {schema}.wallet_control";
    const COPIED: &str = "SELECT count(*) FROM {schema}.rehearsal_settled_block";

    async fn the_step_continues_after(slug: &str, interrupted: Interrupted) -> eyre::Result<()> {
        let env = WalletEnv::setup(slug).await?;
        let fence = env.start_build().await?;
        env.settle_blocks().await?;
        env.leave_at_schema_1().await?;
        PostgresWalletStore::release_writer_fence(&env.config, &fence).await?;
        assert_runtimes_wait(&env, ReasonCode::MigrationRequired).await;

        let steps: Vec<_> = WALLET.steps();
        let backfill = steps.first().ok_or_else(|| eyre::eyre!("no wallet step"))?;
        let run = env.run(backfill);
        run.begin(&steps).await?;
        assert!(run.copy_batch().await?);
        let copied = match interrupted {
            Interrupted::AfterOneBatch => i64::from(BATCH_ROWS),
            Interrupted::BeforeFinishing => {
                while run.copy_batch().await? {}
                SETTLED
            }
        };
        let unfinished =
            "SELECT completed_units FROM {schema}.schema_migrations_v1 WHERE finished_at IS NULL";
        assert_numbers(
            &env,
            &[
                (COPIED, copied),
                (unfinished, copied),
                (HEADER, 11),
                (CONTROL, 1),
            ],
        )
        .await?;
        // While the step is unfinished, the projector cannot claim the
        // wallet or write under the term it held, and readers wait.
        assert_runtimes_wait(&env, ReasonCode::MigrationInProgress).await;
        assert!(matches!(
            env.write_as(&fence).await,
            Err(PostgresStoreError::WriterFenceLost { .. })
        ));

        // The owner's next run continues the step and finishes it.
        assert_eq!(
            upgrade_wallet_schema(&env.config, "zpg_wstep_canonical", NETWORK).await?,
            SchemaUpgrade::Finished(SchemaVersion::new(2).ok_or_else(|| eyre::eyre!("schema 2"))?)
        );
        assert_eq!(
            upgrade_wallet_schema(&env.config, "zpg_wstep_canonical", NETWORK).await?,
            SchemaUpgrade::NotNeeded
        );
        let equal_rows = "SELECT count(*) FROM {schema}.settled_block_hash s \
                          JOIN {schema}.rehearsal_settled_block r \
                          ON r.height = s.height AND r.block_hash = s.block_hash";
        let finished = "SELECT count(*) FROM {schema}.schema_migrations_v1 \
                        WHERE finished_at IS NOT NULL AND completed_units = total_units";
        assert_numbers(
            &env,
            &[
                (equal_rows, SETTLED),
                (COPIED, SETTLED),
                (HEADER, 22),
                (CONTROL, 2),
                (finished, 1),
            ],
        )
        .await?;
        // The projector claims the upgraded wallet and reads its control row.
        let claimed = env.claim().await?;
        PostgresWalletStore::inspect_control_state(&env.config, NETWORK).await?;
        PostgresWalletStore::renew_writer_fence(&env.config, &claimed, LEASE).await?;
        env.cleanup().await
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn the_rehearsal_step_interrupted_between_batches_continues() -> eyre::Result<()> {
        the_step_continues_after("rh_batch", Interrupted::AfterOneBatch).await
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn the_rehearsal_step_interrupted_before_it_finishes_continues() -> eyre::Result<()> {
        the_step_continues_after("rh_finish", Interrupted::BeforeFinishing).await
    }
}

async fn assert_wallet_admission_for_case(
    env: &WalletEnv,
    expected_header: zinder_store::schema_admission::StoreHeader,
    label: &str,
    valid: bool,
) -> eyre::Result<()> {
    use zinder_store::schema_admission::AdmissionRole;

    use super::expected_progress_observation;
    use crate::{
        schema_inspection::inspect_canonical_store_in_txn,
        wallet_admission::{admit_wallet_in_txn, recheck_wallet_writer_in_txn},
    };

    let schema = env.schema.clone();
    let observed = env
        .pool
        .with_write_transaction("inspecting wallet ledger", move |txn| {
            Box::pin(async move {
                let observation = inspect_canonical_store_in_txn(&txn, &schema).await?;
                Ok((txn, observation))
            })
        })
        .await?;
    assert_eq!(
        observed,
        expected_progress_observation(expected_header, valid),
        "inspect wallet observation for {label}"
    );

    for role in [AdmissionRole::Writer, AdmissionRole::Reader] {
        let schema = env.schema.clone();
        let outcome = env
            .pool
            .with_write_transaction("checking wallet admission", move |txn| {
                Box::pin(async move {
                    let admitted = admit_wallet_in_txn(&txn, &schema, NETWORK, role).await;
                    Ok((txn, admitted))
                })
            })
            .await?;
        if valid {
            assert!(matches!(outcome, Ok(true)), "{label} {role:?}: {outcome:?}");
        } else {
            assert!(
                matches!(
                    outcome,
                    Err(PostgresStoreError::SchemaAdmissionRefused { .. }
                        | PostgresStoreError::SchemaAdmissionWait { .. })
                ),
                "{label} {role:?}: {outcome:?}"
            );
        }
    }

    let schema = env.schema.clone();
    let recheck = env
        .pool
        .with_write_transaction("rechecking wallet writer admission", move |txn| {
            Box::pin(async move {
                let checked = recheck_wallet_writer_in_txn(&txn, &schema).await;
                Ok((txn, checked))
            })
        })
        .await?;
    if valid {
        assert!(recheck.is_ok(), "{label}: {recheck:?}");
    } else {
        assert!(
            matches!(
                recheck,
                Err(PostgresStoreError::SchemaAdmissionRefused { .. }
                    | PostgresStoreError::SchemaAdmissionWait { .. })
            ),
            "{label}: {recheck:?}"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn finished_wallet_ledger_row_with_incomplete_progress_is_refused() -> eyre::Result<()> {
    use zinder_store::schema_admission::StoreIdentity;

    use super::{PROGRESS_CASES, prepare_header_for_finished_step, replace_finished_ledger_row};
    use crate::schema_upgrade::wallet_schema_support;

    let env = WalletEnv::setup("wallet_incomplete_progress").await?;
    let support = wallet_schema_support();
    let (from_schema, to_schema, compat_floor, expected_header) =
        prepare_header_for_finished_step(&env.client, &env.schema, StoreIdentity::Wallet, &support)
            .await?;

    for (label, completed, total, valid) in PROGRESS_CASES {
        replace_finished_ledger_row(
            &env.client,
            &env.schema,
            (from_schema, to_schema, compat_floor),
            (completed, total),
        )
        .await?;
        assert_wallet_admission_for_case(&env, expected_header, label, valid).await?;
    }
    env.cleanup().await
}
