use std::time::Duration;

use eyre::{Result, eyre};
use secrecy::SecretString;
use tokio_postgres::{Client, NoTls};
use zinder_core::{BlockHash, BlockHeight, BlockId, Network};
use zinder_postgres::{PostgresPoolConfig, PostgresStoreError, PostgresWalletStore};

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
        wallet.open_for_writer(NETWORK).await?;
        Ok(wallet)
    }

    async fn open_for_writer(&self, network: Network) -> Result<(), PostgresStoreError> {
        PostgresWalletStore::ensure_schema_initialized(&self.pool, &self.canonical, network).await
    }

    async fn start_build(&self, network: Network) -> Result<(), PostgresStoreError> {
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
    wallet.open_for_writer(NETWORK).await?;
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
async fn projectors_that_start_together_create_one_wallet() -> Result<()> {
    let wallet = WalletSchema::absent("race").await?;
    let (first, second) = tokio::join!(
        wallet.open_for_writer(NETWORK),
        wallet.open_for_writer(NETWORK)
    );
    first?;
    second?;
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
    let build = wallet.start_build(NETWORK).await;
    assert!(
        matches!(
            &build,
            Err(PostgresStoreError::AdmissionRefused { reason })
                if reason.contains("no longer holds a wallet this writer admits")
        ),
        "build must refuse a pre-baseline wallet when rechecking writer admission, got {build:?}"
    );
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
