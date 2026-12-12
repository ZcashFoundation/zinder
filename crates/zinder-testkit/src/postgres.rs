//! Connection faults and cleanup for disposable PostgreSQL fixtures.

mod commit_proxy;

pub use commit_proxy::CommitProxy;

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
