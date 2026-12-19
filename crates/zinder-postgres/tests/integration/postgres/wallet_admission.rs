use std::time::Duration;

use eyre::{Result, eyre};
use secrecy::SecretString;
use tokio_postgres::{Client, NoTls};
use zinder_core::{BlockHash, BlockHeight, BlockId, Network};
use zinder_postgres::{
    PostgresPoolConfig, PostgresStoreError, PostgresWalletStore, SchemaUpgrade,
    inspect_wallet_store, upgrade_wallet_schema,
};
use zinder_store::schema_admission::{
    AdmissionContext, AdmissionRole, Disposition, JournalConflict, ReasonCode, RefusalReason,
    SchemaVersion,
};

const NETWORK: Network = Network::ZcashRegtest;

struct WalletSchema {
    client: Client,
    pool: PostgresPoolConfig,
    canonical: String,
}

impl WalletSchema {
    /// Names a wallet schema that does not exist yet.
    async fn absent(slug: &str) -> Result<Self> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL").map_err(|_| {
            eyre!("ZINDER_TEST_POSTGRES_DATABASE_URL must be set to run ignored postgres tests")
        })?;
        let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let name = format!("zpg_wadm_{slug}_{}", std::process::id());
        zinder_testkit::postgres::drop_test_schema(&client, &name).await?;
        Ok(Self {
            client,
            canonical: format!("{name}_canonical"),
            pool: PostgresPoolConfig::new(SecretString::from(url), &name),
        })
    }

    async fn created(slug: &str) -> Result<Self> {
        let wallet = Self::absent(slug).await?;
        upgrade_wallet_schema(&wallet.pool, &wallet.canonical, NETWORK).await?;
        Ok(wallet)
    }

    async fn open_for_writer(&self, network: Network) -> Result<(), PostgresStoreError> {
        PostgresWalletStore::admit_writer_schema(&self.pool, &self.canonical, network).await
    }

    async fn start_build(&self, network: Network) -> Result<(), PostgresStoreError> {
        PostgresWalletStore::admit_writer(&self.pool, network).await?;
        let fence = PostgresWalletStore::claim_writer_fence(
            &self.pool,
            "projector",
            Duration::from_secs(60),
        )
        .await?;
        let tip = BlockId::new(BlockHeight::new(0), BlockHash::from_bytes([7; 32]));
        PostgresWalletStore::begin_cold_build(self.pool.clone(), network, 100, tip, fence)
            .await
            .map(drop)
    }

    async fn execute(&self, sql: &str) -> Result<()> {
        let sql = sql.replace("{schema}", &self.pool.schema_name);
        Ok(self.client.batch_execute(&sql).await?)
    }

    /// Every open of the wallet on `network`: the projector's, a reader's,
    /// and a build's.
    async fn refusals(&self, network: Network) -> Result<Vec<String>> {
        let opens = [
            ("projector", self.open_for_writer(network).await),
            (
                "reader",
                PostgresWalletStore::inspect_control_state(&self.pool, network)
                    .await
                    .map(drop),
            ),
            ("build", self.start_build(network).await),
        ];
        opens
            .into_iter()
            .map(|(role, opened)| match opened {
                Err(
                    error @ (PostgresStoreError::AdmissionRefused { .. }
                    | PostgresStoreError::SchemaAdmissionRefused { .. }),
                ) => Ok(error.to_string()),
                other => Err(eyre!("{role} must refuse the wallet, got {other:?}")),
            })
            .collect()
    }

    async fn drop(self) -> Result<()> {
        zinder_testkit::postgres::drop_test_schema(&self.client, &self.pool.schema_name).await?;
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_new_wallet_records_its_header_and_opens_again() -> Result<()> {
    let wallet = WalletSchema::absent("new").await?;
    assert_eq!(
        PostgresWalletStore::inspect_control_state(&wallet.pool, NETWORK).await?,
        None,
        "a reader waits for a wallet that does not exist yet"
    );
    assert!(matches!(
        wallet.open_for_writer(NETWORK).await,
        Err(PostgresStoreError::SchemaAdmissionWait {
            code: ReasonCode::StoreUninitialized
        })
    ));
    let absent: bool = wallet
        .client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
            &[&wallet.pool.schema_name],
        )
        .await?
        .get(0);
    assert!(
        !absent,
        "a waiting projector must not create the wallet schema"
    );
    assert_eq!(
        upgrade_wallet_schema(&wallet.pool, &wallet.canonical, NETWORK).await?,
        SchemaUpgrade::Initialized(SchemaVersion::BASELINE)
    );
    let header = wallet
        .client
        .query_one(
            &format!(
                "SELECT format('%s %s %s %s', identity, network, schema_version, compat_floor)
                 FROM {}.store_header_v1",
                wallet.pool.schema_name
            ),
            &[],
        )
        .await?;
    assert_eq!(header.get::<_, &str>(0), "wallet zcash-regtest 1 1");

    wallet.open_for_writer(NETWORK).await?;
    wallet.start_build(NETWORK).await?;
    assert!(
        PostgresWalletStore::inspect_control_state(&wallet.pool, NETWORK)
            .await?
            .is_some()
    );
    wallet.drop().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn owners_that_start_together_create_one_wallet() -> Result<()> {
    let wallet = WalletSchema::absent("race").await?;
    let (first, second) = tokio::join!(
        upgrade_wallet_schema(&wallet.pool, &wallet.canonical, NETWORK),
        upgrade_wallet_schema(&wallet.pool, &wallet.canonical, NETWORK)
    );
    let mut created = 0;
    for outcome in <[_; 2]>::from((first, second)) {
        match outcome {
            Ok(SchemaUpgrade::Initialized(SchemaVersion::BASELINE)) => created += 1,
            Ok(SchemaUpgrade::NotNeeded)
            | Err(
                PostgresStoreError::SerializationFailure { .. } | PostgresStoreError::Sql { .. },
            ) => {}
            other => return Err(eyre!("unexpected concurrent init outcome: {other:?}")),
        }
    }
    assert!(
        created >= 1,
        "at least one owner run must initialize the schema"
    );
    assert_eq!(
        upgrade_wallet_schema(&wallet.pool, &wallet.canonical, NETWORK).await?,
        SchemaUpgrade::NotNeeded
    );
    wallet.open_for_writer(NETWORK).await?;
    wallet.drop().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_wallet_from_a_newer_release_is_refused() -> Result<()> {
    let wallet = WalletSchema::created("newer").await?;
    wallet
        .execute("UPDATE {schema}.store_header_v1 SET schema_version = 2, compat_floor = 2")
        .await?;
    for refusal in wallet.refusals(NETWORK).await? {
        assert!(
            refusal.contains("STORE_NEWER_THAN_BINARY"),
            "unexpected refusal: {refusal}"
        );
    }
    wallet.drop().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_wallet_without_a_header_or_on_another_network_is_refused() -> Result<()> {
    let wallet = WalletSchema::created("foreign").await?;
    wallet.refusals(Network::ZcashTestnet).await?;

    wallet
        .execute("DROP TABLE {schema}.store_header_v1")
        .await?;
    wallet.refusals(NETWORK).await?;
    let restored: bool = wallet
        .client
        .query_one(
            "SELECT to_regclass($1) IS NOT NULL",
            &[&format!("{}.store_header_v1", wallet.pool.schema_name)],
        )
        .await?
        .get(0);
    assert!(!restored, "a refused wallet never gains a header");
    wallet.drop().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_pre_baseline_wallet_with_unversioned_header_tables_is_refused() -> Result<()> {
    let wallet = WalletSchema::created("pre_baseline").await?;
    wallet
        .execute(
            "DROP TABLE {schema}.store_header_v1, {schema}.schema_migrations_v1;
             CREATE TABLE {schema}.store_header (
                 id SMALLINT, identity TEXT, network TEXT,
                 schema_version INT4, compat_floor INT4
             );
             CREATE TABLE {schema}.schema_migrations (
                 from_schema INT4, to_schema INT4, step_compatibility TEXT,
                 finished_at TIMESTAMPTZ, compat_floor INT4,
                 step_checksum BYTEA, completed_units INT8, total_units INT8
             );
             INSERT INTO {schema}.store_header VALUES (1, 'wallet', 'zcash-regtest', 1, 1);",
        )
        .await?;
    for (role, opened) in [
        ("projector", wallet.open_for_writer(NETWORK).await),
        (
            "reader",
            PostgresWalletStore::inspect_control_state(&wallet.pool, NETWORK)
                .await
                .map(drop),
        ),
        ("build", wallet.start_build(NETWORK).await),
    ] {
        assert!(
            matches!(
                &opened,
                Err(PostgresStoreError::SchemaAdmissionRefused { reason })
                    if reason.code() == zinder_store::schema_admission::ReasonCode::RebuildRequired
            ),
            "{role} must refuse a pre-baseline wallet with REBUILD_REQUIRED, got {opened:?}"
        );
    }
    let v1_created: bool = wallet
        .client
        .query_one(
            "SELECT to_regclass($1) IS NOT NULL",
            &[&format!("{}.store_header_v1", wallet.pool.schema_name)],
        )
        .await?
        .get(0);
    assert!(
        !v1_created,
        "a refused pre-baseline wallet never gains a v1 header"
    );
    wallet.drop().await
}

const STEP_CHECKSUM_HEX: &str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn wallet_admission_and_fence_recheck_match_inspection_on_ledger_history() -> Result<()> {
    let wallet = WalletSchema::created("ledger_parity").await?;
    wallet
        .execute(
            "DROP TABLE {schema}.store_header_v1, {schema}.schema_migrations_v1;
             CREATE TABLE {schema}.store_header_v1 (
                 id SMALLINT, identity TEXT, network TEXT,
                 schema_version INT4, compat_floor INT4
             );
             CREATE TABLE {schema}.schema_migrations_v1 (
                 from_schema INT4, to_schema INT4, compat_floor INT4,
                 step_checksum BYTEA, step_compatibility TEXT,
                 completed_units INT8, total_units INT8,
                 started_at TIMESTAMPTZ DEFAULT now(), finished_at TIMESTAMPTZ
             );
             INSERT INTO {schema}.store_header_v1 VALUES (1, 'wallet', 'zcash-regtest', 2, 1);",
        )
        .await?;

    // Valid finished history (1 -> 2, floor 1, complete progress) admits all paths.
    wallet
        .execute(&format!(
            "INSERT INTO {{schema}}.schema_migrations_v1
                 (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                  completed_units, total_units, finished_at)
             VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 5, 5, now());"
        ))
        .await?;
    assert_eq!(
        serde_json::to_value(
            AdmissionContext::new(zinder_postgres::wallet_schema_support(), NETWORK)
                .assess(inspect_wallet_store(&wallet.pool).await?)
        )?
        .pointer("/journal/state"),
        Some(&serde_json::json!("absent"))
    );
    wallet.open_for_writer(NETWORK).await?;
    let _fence =
        PostgresWalletStore::claim_writer_fence(&wallet.pool, "projector", Duration::from_secs(60))
            .await?;
    for (case, insert_sql) in wallet_malformed_ledger_cases() {
        assert_wallet_ledger_refused(&wallet, case, &insert_sql).await?;
    }
    wallet.drop().await
}

fn wallet_malformed_ledger_cases() -> Vec<(&'static str, String)> {
    vec![
        (
            "incomplete_progress",
            format!(
                "INSERT INTO {{schema}}.schema_migrations_v1
                     (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                      completed_units, total_units, finished_at)
                 VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 2, 5, now());"
            ),
        ),
        (
            "short_checksum",
            "INSERT INTO {schema}.schema_migrations_v1
                 (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                  completed_units, total_units, finished_at)
             VALUES (1, 2, 1, decode('deadbeef', 'hex'), 'blocking', 5, 5, now());"
                .to_owned(),
        ),
        (
            "gap_not_reaching_header",
            format!(
                "INSERT INTO {{schema}}.schema_migrations_v1
                     (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                      completed_units, total_units, finished_at)
                 VALUES (1, 3, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 5, 5, now());"
            ),
        ),
        (
            "incomplete_finished_beside_unfinished",
            format!(
                "INSERT INTO {{schema}}.schema_migrations_v1
                     (from_schema, to_schema, compat_floor, step_checksum, step_compatibility,
                      completed_units, total_units, finished_at)
                 VALUES
                     (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 2, 5, now()),
                     (2, 3, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', 0, 5, NULL);"
            ),
        ),
    ]
}

async fn assert_wallet_ledger_refused(
    wallet: &WalletSchema,
    case: &str,
    insert_sql: &str,
) -> Result<()> {
    wallet
        .execute("TRUNCATE {schema}.schema_migrations_v1")
        .await?;
    wallet.execute(insert_sql).await?;
    let obs = inspect_wallet_store(&wallet.pool).await?;
    let assessment =
        AdmissionContext::new(zinder_postgres::wallet_schema_support(), NETWORK).assess(obs);
    assert_eq!(
        assessment.code(),
        Some(ReasonCode::MigrationInProgress),
        "{case}"
    );
    assert_eq!(
        assessment.disposition(AdmissionRole::Writer),
        Disposition::Refuse(RefusalReason::MigrationInProgress {
            cause: JournalConflict::Unreadable,
            journal: None,
        }),
        "{case}"
    );
    for (role, outcome) in [
        ("writer_schema", wallet.open_for_writer(NETWORK).await),
        (
            "reader",
            PostgresWalletStore::inspect_control_state(&wallet.pool, NETWORK)
                .await
                .map(drop),
        ),
        (
            "fence_recheck",
            PostgresWalletStore::claim_writer_fence(
                &wallet.pool,
                "projector",
                Duration::from_secs(60),
            )
            .await
            .map(drop),
        ),
    ] {
        assert!(
            matches!(
                &outcome,
                Err(PostgresStoreError::SchemaAdmissionRefused { reason })
                    if reason.code() == ReasonCode::MigrationInProgress
            ),
            "{case} / {role}: expected SchemaAdmissionRefused(MigrationInProgress), got {outcome:?}"
        );
    }
    Ok(())
}
