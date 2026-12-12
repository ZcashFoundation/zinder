//! Cleanup for fixtures in disposable PostgreSQL databases.

use std::time::Duration;

use tokio_postgres::{Client, Error, error::SqlState};

/// Drops a fixture schema, retrying deadlocks with background reader transactions.
pub async fn drop_test_schema(client: &Client, schema: &str) -> Result<(), Error> {
    let schema = schema.replace('"', "\"\"");
    let statement = format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE");
    for delay_ms in [25, 50, 100] {
        match client.batch_execute(&statement).await {
            Err(error) if error.code() == Some(&SqlState::T_R_DEADLOCK_DETECTED) => {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            outcome => return outcome,
        }
    }
    client.batch_execute(&statement).await
}

/// Runs a role-admission fixture without changing PUBLIC grants on the shared test database.
pub async fn with_runtime_database<T>(
    check: impl AsyncFnOnce(url::Url) -> eyre::Result<T>,
) -> eyre::Result<T> {
    let mut url = url::Url::parse(&std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?)?;
    let (admin, connection) = tokio_postgres::connect(url.as_str(), tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(connection);
    let database = format!("zpg_runtime_{:016x}", rand::random::<u64>());
    admin
        .batch_execute(&format!("CREATE DATABASE {database}"))
        .await?;
    url.set_path(&database);
    let outcome = async {
        admin
            .batch_execute(&format!("REVOKE TEMP ON DATABASE {database} FROM PUBLIC"))
            .await?;
        check(url).await
    }
    .await;
    admin
        .batch_execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
        .await?;
    driver.abort();
    outcome
}
