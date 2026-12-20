//! Pinned v1 PostgreSQL canonical and wallet dump upgrades (including version-skipping chains).

use secrecy::SecretString;
use tokio_postgres::NoTls;
use zinder_store::schema_admission::SchemaVersion;
use zinder_testkit::formats;

use super::{
    super::{SchemaUpgrade, TableBackfill, UpgradedStore, upgrade_with},
    NETWORK,
};

async fn restore_dump(
    client: &tokio_postgres::Client,
    store: &str,
    schema: &str,
    files: [&str; 2],
) -> eyre::Result<()> {
    zinder_testkit::postgres::drop_test_schema(client, schema).await?;
    for file in files {
        formats::verify_fixture_sha256(store, 1, file)?;
        let sql = String::from_utf8(formats::read_fixture(1, file)?)?;
        client
            .batch_execute(&sql.replace("@schema@", schema))
            .await?;
    }
    Ok(())
}

fn canonical_chain() -> eyre::Result<Vec<TableBackfill>> {
    let v1 = SchemaVersion::new(1).ok_or_else(|| eyre::eyre!("invalid schema 1"))?;
    let v2 = SchemaVersion::new(2).ok_or_else(|| eyre::eyre!("invalid schema 2"))?;
    let step_1 = TableBackfill::new(
        v1,
        ("block_header", "pinned_parent"),
        "height INT8 PRIMARY KEY, parent_hash BYTEA NOT NULL",
        "height, previous_block_hash",
    )
    .ok_or_else(|| eyre::eyre!("failed to construct canonical step 1->2"))?;
    let step_2 = TableBackfill::new(
        v2,
        ("block_header", "pinned_time"),
        "height INT8 PRIMARY KEY, block_time INT8 NOT NULL",
        "height, block_time",
    )
    .ok_or_else(|| eyre::eyre!("failed to construct canonical step 2->3"))?;
    Ok(vec![step_1, step_2])
}

fn wallet_chain() -> eyre::Result<Vec<TableBackfill>> {
    let v1 = SchemaVersion::new(1).ok_or_else(|| eyre::eyre!("invalid schema 1"))?;
    let v2 = SchemaVersion::new(2).ok_or_else(|| eyre::eyre!("invalid schema 2"))?;
    let step_1 = TableBackfill::new(
        v1,
        ("settled_block_hash", "pinned_settled_copy"),
        "height INT8 PRIMARY KEY, block_hash BYTEA NOT NULL",
        "height, block_hash",
    )
    .ok_or_else(|| eyre::eyre!("failed to construct wallet step 1->2"))?;
    let step_2 = TableBackfill::new(
        v2,
        ("settled_block_hash", "pinned_settled_copy_again"),
        "height INT8 PRIMARY KEY, block_hash BYTEA NOT NULL",
        "height, block_hash",
    )
    .ok_or_else(|| eyre::eyre!("failed to construct wallet step 2->3"))?;
    Ok(vec![step_1, step_2])
}

async fn assert_upgrade_chain(
    client: &tokio_postgres::Client,
    pool: &crate::PostgresPoolConfig,
    canonical_schema: Option<&str>,
    steps: &[TableBackfill],
    target: SchemaVersion,
) -> eyre::Result<()> {
    let store = if canonical_schema.is_some() {
        UpgradedStore::Wallet
    } else {
        UpgradedStore::Canonical
    };
    assert_eq!(
        upgrade_with(store, pool, canonical_schema, NETWORK, steps).await?,
        SchemaUpgrade::Finished(target)
    );
    assert_eq!(
        upgrade_with(store, pool, canonical_schema, NETWORK, steps).await?,
        SchemaUpgrade::NotNeeded
    );
    let schema = &pool.schema_name;
    let header: i32 = client
        .query_one(
            &format!("SELECT schema_version FROM {schema}.store_header_v1 WHERE id = 1"),
            &[],
        )
        .await?
        .get(0);
    assert_eq!(header, i32::from(target.get()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn pinned_postgres_v1_upgrade_skips_version_chain() -> eyre::Result<()> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    tokio::spawn(connection);
    let pid = std::process::id();
    let canonical_schema = format!("zpg_pin_c_{pid}");
    let wallet_schema = format!("zpg_pin_w_{pid}");
    restore_dump(
        &client,
        "postgres",
        &canonical_schema,
        ["postgres.sql", "postgres-rows.sql"],
    )
    .await?;
    restore_dump(
        &client,
        "postgres-wallet",
        &wallet_schema,
        ["postgres-wallet.sql", "postgres-wallet-rows.sql"],
    )
    .await?;

    let target = SchemaVersion::new(3).ok_or_else(|| eyre::eyre!("invalid schema 3"))?;
    let canonical_cfg =
        crate::PostgresPoolConfig::new(SecretString::from(url.clone()), &canonical_schema);
    let c_steps = canonical_chain()?;
    assert_upgrade_chain(&client, &canonical_cfg, None, &c_steps, target).await?;
    let ledger_count: i64 = client
        .query_one(
            &format!(
                "SELECT count(*) FROM {canonical_schema}.schema_migrations_v1
                 WHERE finished_at IS NOT NULL AND completed_units = total_units"
            ),
            &[],
        )
        .await?
        .get(0);
    assert_eq!(ledger_count, 2);

    let wallet_cfg = crate::PostgresPoolConfig::new(SecretString::from(url), &wallet_schema);
    let w_steps = wallet_chain()?;
    assert_upgrade_chain(
        &client,
        &wallet_cfg,
        Some(&canonical_schema),
        &w_steps,
        target,
    )
    .await?;
    let w_copied: i64 = client
        .query_one(
            &format!("SELECT count(*) FROM {wallet_schema}.pinned_settled_copy_again"),
            &[],
        )
        .await?
        .get(0);
    assert_eq!(w_copied, 2);

    zinder_testkit::postgres::drop_test_schema(&client, &canonical_schema).await?;
    zinder_testkit::postgres::drop_test_schema(&client, &wallet_schema).await?;
    Ok(())
}

#[cfg(zinder_migration_rehearsal)]
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn pinned_postgres_v1_rehearsal_upgrade() -> eyre::Result<()> {
    use crate::{upgrade_canonical_schema, upgrade_wallet_schema};

    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    tokio::spawn(connection);
    let pid = std::process::id();
    let canonical_schema = format!("zpg_pin_rc_{pid}");
    let wallet_schema = format!("zpg_pin_rw_{pid}");
    restore_dump(
        &client,
        "postgres",
        &canonical_schema,
        ["postgres.sql", "postgres-rows.sql"],
    )
    .await?;
    restore_dump(
        &client,
        "postgres-wallet",
        &wallet_schema,
        ["postgres-wallet.sql", "postgres-wallet-rows.sql"],
    )
    .await?;

    let schema_2 = SchemaVersion::new(2).ok_or_else(|| eyre::eyre!("invalid schema 2"))?;
    let canonical_cfg =
        crate::PostgresPoolConfig::new(SecretString::from(url.clone()), &canonical_schema);
    assert_eq!(
        upgrade_canonical_schema(&canonical_cfg, NETWORK).await?,
        SchemaUpgrade::Finished(schema_2)
    );
    assert_eq!(
        upgrade_canonical_schema(&canonical_cfg, NETWORK).await?,
        SchemaUpgrade::NotNeeded
    );

    let wallet_cfg = crate::PostgresPoolConfig::new(SecretString::from(url), &wallet_schema);
    assert_eq!(
        upgrade_wallet_schema(&wallet_cfg, &canonical_schema, NETWORK).await?,
        SchemaUpgrade::Finished(schema_2)
    );
    assert_eq!(
        upgrade_wallet_schema(&wallet_cfg, &canonical_schema, NETWORK).await?,
        SchemaUpgrade::NotNeeded
    );

    let rows: i64 = client
        .query_one(
            &format!("SELECT count(*) FROM {wallet_schema}.rehearsal_settled_block"),
            &[],
        )
        .await?
        .get(0);
    assert_eq!(rows, 2);

    zinder_testkit::postgres::drop_test_schema(&client, &canonical_schema).await?;
    zinder_testkit::postgres::drop_test_schema(&client, &wallet_schema).await?;
    Ok(())
}
