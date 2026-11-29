//! `PgBouncer` settings read from its admin console, so a pooled run records
//! the pooling configuration its readers went through.

use serde::Serialize;
use tokio_postgres::{SimpleQueryMessage, SimpleQueryRow};

use crate::error::BenchError;

use super::database::{candidate_error, close_postgres, connect_postgres, postgres_error};

/// `PgBouncer` settings that change how pooled readers reach `PostgreSQL`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PgBouncerSettings {
    /// `SHOW VERSION` output.
    pub version: String,
    /// `pool_mode`; transaction pooling is `transaction`.
    pub pool_mode: String,
    /// `default_pool_size`: server connections per user and database pair.
    pub default_pool_size: u64,
    /// `min_pool_size`.
    pub min_pool_size: u64,
    /// `reserve_pool_size`.
    pub reserve_pool_size: u64,
    /// `max_client_conn`.
    pub max_client_conn: u64,
    /// `max_db_connections`; `0` means unlimited.
    pub max_db_connections: u64,
    /// `max_prepared_statements`; `0` disables prepared-statement tracking.
    pub max_prepared_statements: u64,
    /// `server_reset_query`.
    pub server_reset_query: String,
}

/// Reads the settings through the admin console at `admin_database_url`
/// (database `pgbouncer`, a user listed in `admin_users` or `stats_users`).
pub async fn read_pgbouncer_settings(
    admin_database_url: &str,
) -> Result<PgBouncerSettings, BenchError> {
    let conn = connect_postgres(admin_database_url, "connecting PgBouncer admin console").await?;
    let config = conn
        .client
        .simple_query("SHOW CONFIG")
        .await
        .map_err(|err| postgres_error("reading PgBouncer SHOW CONFIG", &err))?;
    let version = conn
        .client
        .simple_query("SHOW VERSION")
        .await
        .map_err(|err| postgres_error("reading PgBouncer SHOW VERSION", &err))?;
    close_postgres(conn).await?;

    let setting = |key: &str| -> Result<String, BenchError> {
        config
            .iter()
            .filter_map(simple_row)
            .find(|row| row.try_get("key").ok().flatten() == Some(key))
            .and_then(|row| row.try_get("value").ok().flatten().map(str::to_owned))
            .ok_or_else(|| candidate_error(format!("PgBouncer SHOW CONFIG lacks `{key}`")))
    };
    let count = |key: &str| -> Result<u64, BenchError> {
        setting(key)?
            .parse()
            .map_err(|_| candidate_error(format!("PgBouncer `{key}` is not a count")))
    };
    let version = version
        .iter()
        .filter_map(simple_row)
        .find_map(|row| row.try_get(0).ok().flatten().map(str::to_owned))
        .ok_or_else(|| candidate_error("PgBouncer SHOW VERSION returned no row"))?;
    Ok(PgBouncerSettings {
        version,
        pool_mode: setting("pool_mode")?,
        default_pool_size: count("default_pool_size")?,
        min_pool_size: count("min_pool_size")?,
        reserve_pool_size: count("reserve_pool_size")?,
        max_client_conn: count("max_client_conn")?,
        max_db_connections: count("max_db_connections")?,
        max_prepared_statements: count("max_prepared_statements")?,
        server_reset_query: setting("server_reset_query")?,
    })
}

fn simple_row(message: &SimpleQueryMessage) -> Option<&SimpleQueryRow> {
    if let SimpleQueryMessage::Row(row) = message {
        Some(row)
    } else {
        None
    }
}
