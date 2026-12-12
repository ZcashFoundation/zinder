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

/// A disposable database with isolated application logins.
pub struct RuntimeDatabase {
    /// Administrator connection for migration and privilege setup.
    pub admin: Client,
    /// Administrator URL pointing at this database.
    pub url: url::Url,
    roles: Vec<String>,
}

impl RuntimeDatabase {
    /// Allocates a cluster-wide role name to drop after the database is removed.
    pub fn fresh_role_name(&mut self) -> String {
        let role = format!("zpg_role_{:016x}", rand::random::<u64>());
        self.roles.push(role.clone());
        role
    }

    /// Creates a restricted login that inherits only the requested group.
    pub async fn login(&mut self, group: &str) -> eyre::Result<url::Url> {
        let role = self.fresh_role_name();
        let password = format!("{:032x}", rand::random::<u128>());
        eyre::ensure!(
            matches!(group, "zinder_reader" | "zinder_writer"),
            "unknown runtime group"
        );
        self.admin
            .batch_execute(&format!(
                "CREATE ROLE {role} LOGIN PASSWORD '{password}' IN ROLE {group}"
            ))
            .await?;
        let mut url = self.url.clone();
        url.set_username(&role)
            .map_err(|()| eyre::eyre!("invalid test role"))?;
        url.set_password(Some(&password))
            .map_err(|()| eyre::eyre!("invalid test password"))?;
        Ok(url)
    }
}

/// Runs a role-admission fixture without changing PUBLIC grants on the shared test database.
pub async fn with_runtime_database<T>(
    check: impl AsyncFnOnce(&mut RuntimeDatabase) -> eyre::Result<T>,
) -> eyre::Result<T> {
    let mut url = url::Url::parse(&std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?)?;
    let (admin, connection) = tokio_postgres::connect(url.as_str(), tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(connection);
    let database = format!("zpg_runtime_{:016x}", rand::random::<u64>());
    admin
        .batch_execute(&format!("CREATE DATABASE {database}"))
        .await?;
    url.set_path(&database);
    let (client, connection) = tokio_postgres::connect(url.as_str(), tokio_postgres::NoTls).await?;
    let fixture_driver = tokio::spawn(connection);
    let mut fixture = RuntimeDatabase {
        admin: client,
        url,
        roles: Vec::new(),
    };
    let outcome = async {
        admin
            .batch_execute(&format!("REVOKE TEMP ON DATABASE {database} FROM PUBLIC"))
            .await?;
        check(&mut fixture).await
    }
    .await;
    fixture_driver.abort();
    admin
        .batch_execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
        .await?;
    for role in fixture.roles {
        admin
            .batch_execute(&format!("DROP ROLE IF EXISTS {role}"))
            .await?;
    }
    driver.abort();
    outcome
}
