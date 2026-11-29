//! `PgBouncer` settings read from its admin console, so a pooled run records
//! the pooling configuration its readers went through.

use std::collections::BTreeMap;
use std::str::FromStr;

use serde::Serialize;
use tokio_postgres::{SimpleQueryMessage, SimpleQueryRow};

use crate::error::BenchError;

use super::database::{
    PostgresConnection, candidate_error, close_postgres, connect_postgres, postgres_error,
};

/// `PgBouncer` settings that change how pooled readers reach `PostgreSQL`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PgBouncerSettings {
    /// `SHOW VERSION` output.
    pub version: String,
    /// Effective `pool_mode` of the readers' pool, after per-user and
    /// per-database overrides; transaction pooling is `transaction`.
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

/// One admin-console row by column name; `NULL` columns are absent.
type AdminRow = BTreeMap<String, String>;

/// Reads the settings through the admin console at `admin_database_url`
/// (database `pgbouncer`, a user listed in `admin_users` or `stats_users`)
/// for the pool that `reader_database_url` connects through.
pub async fn read_pgbouncer_settings(
    admin_database_url: &str,
    reader_database_url: &str,
) -> Result<PgBouncerSettings, BenchError> {
    let (reader_database, reader_user) = reader_pool_identity(reader_database_url)?;
    // PgBouncer creates a pool, and the entry of a database matched only by
    // the `*` wildcard, when the first client connects, so the probe must
    // stay connected until `SHOW POOLS` has listed the readers' pool.
    let probe = connect_postgres(reader_database_url, "connecting through PgBouncer").await?;
    probe
        .client
        .simple_query("SELECT 1")
        .await
        .map_err(|err| postgres_error("querying through PgBouncer", &err))?;
    let admin = connect_postgres(admin_database_url, "connecting PgBouncer admin console").await?;
    let config = admin_rows(&admin, "SHOW CONFIG", "reading PgBouncer SHOW CONFIG").await?;
    let version = admin_rows(&admin, "SHOW VERSION", "reading PgBouncer SHOW VERSION").await?;
    let databases =
        admin_rows(&admin, "SHOW DATABASES", "reading PgBouncer SHOW DATABASES").await?;
    let pools = admin_rows(&admin, "SHOW POOLS", "reading PgBouncer SHOW POOLS").await?;
    close_postgres(admin).await?;
    close_postgres(probe).await?;

    let setting = |key: &str| -> Result<String, BenchError> {
        config
            .iter()
            .find(|row| column(row, "key") == Some(key))
            .and_then(|row| column(row, "value"))
            .map(str::to_owned)
            .ok_or_else(|| candidate_error(format!("PgBouncer SHOW CONFIG lacks `{key}`")))
    };
    let count = |key: &str| -> Result<u64, BenchError> {
        setting(key)?
            .parse()
            .map_err(|_| candidate_error(format!("PgBouncer `{key}` is not a count")))
    };
    let version = version
        .first()
        .and_then(|row| column(row, "version"))
        .map(str::to_owned)
        .ok_or_else(|| candidate_error("PgBouncer SHOW VERSION returned no row"))?;
    Ok(PgBouncerSettings {
        version,
        pool_mode: effective_pool_mode(&databases, &pools, &reader_database, &reader_user)?,
        default_pool_size: count("default_pool_size")?,
        min_pool_size: count("min_pool_size")?,
        reserve_pool_size: count("reserve_pool_size")?,
        max_client_conn: count("max_client_conn")?,
        max_db_connections: count("max_db_connections")?,
        max_prepared_statements: count("max_prepared_statements")?,
        server_reset_query: setting("server_reset_query")?,
    })
}

/// The database and user a reader connection asks `PgBouncer` for. Like
/// libpq, a URL without a database name asks for the user's name.
fn reader_pool_identity(reader_database_url: &str) -> Result<(String, String), BenchError> {
    let config = tokio_postgres::Config::from_str(reader_database_url)
        .map_err(|_| candidate_error("the reader database URL is not a PostgreSQL URL"))?;
    let user = config
        .get_user()
        .ok_or_else(|| candidate_error("the reader database URL names no user"))?;
    let database = config.get_dbname().unwrap_or(user);
    Ok((database.to_owned(), user.to_owned()))
}

/// The `pool_mode` `PgBouncer` applies to a reader of `database` as `user`.
///
/// `SHOW CONFIG` reports only the global default. The `SHOW POOLS` row of
/// the pool resolves a per-user override, then a per-database override,
/// then that default. A database with `force_user` pools every client as
/// that user.
fn effective_pool_mode(
    databases: &[AdminRow],
    pools: &[AdminRow],
    database: &str,
    user: &str,
) -> Result<String, BenchError> {
    let pool_user = databases
        .iter()
        .find(|row| column(row, "name") == Some(database))
        .and_then(|row| column(row, "force_user"))
        .filter(|forced| !forced.is_empty())
        .unwrap_or(user);
    pools
        .iter()
        .find(|row| column(row, "database") == Some(database) && column(row, "user") == Some(pool_user))
        .and_then(|row| column(row, "pool_mode"))
        .map(str::to_owned)
        .ok_or_else(|| {
            candidate_error(format!(
                "PgBouncer SHOW POOLS lists no pool_mode for database `{database}` and user `{pool_user}`"
            ))
        })
}

async fn admin_rows(
    conn: &PostgresConnection,
    command: &str,
    operation: &'static str,
) -> Result<Vec<AdminRow>, BenchError> {
    let messages = conn
        .client
        .simple_query(command)
        .await
        .map_err(|err| postgres_error(operation, &err))?;
    Ok(messages
        .iter()
        .filter_map(simple_row)
        .map(admin_row)
        .collect())
}

fn admin_row(row: &SimpleQueryRow) -> AdminRow {
    row.columns()
        .iter()
        .enumerate()
        .filter_map(|(index, col)| {
            let text = row.try_get(index).ok().flatten()?;
            Some((col.name().to_owned(), text.to_owned()))
        })
        .collect()
}

fn column<'a>(row: &'a AdminRow, name: &str) -> Option<&'a str> {
    row.get(name).map(String::as_str)
}

fn simple_row(message: &SimpleQueryMessage) -> Option<&SimpleQueryRow> {
    if let SimpleQueryMessage::Row(row) = message {
        Some(row)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::{AdminRow, effective_pool_mode, reader_pool_identity};
    use crate::BenchError;

    fn row(columns: &[(&str, &str)]) -> AdminRow {
        columns
            .iter()
            .map(|(name, text)| ((*name).to_owned(), (*text).to_owned()))
            .collect()
    }

    fn database(name: &str, pool_mode: Option<&str>, force_user: Option<&str>) -> AdminRow {
        let mut database = row(&[("name", name), ("pool_size", "32")]);
        database.extend(pool_mode.map(|mode| ("pool_mode".to_owned(), mode.to_owned())));
        database.extend(force_user.map(|forced| ("force_user".to_owned(), forced.to_owned())));
        database
    }

    fn pool(database: &str, user: &str, pool_mode: &str) -> AdminRow {
        row(&[
            ("database", database),
            ("user", user),
            ("pool_mode", pool_mode),
        ])
    }

    /// `PgBouncer` 1.26.0 admin output with per-database and per-user overrides.
    ///
    /// The global `pool_mode` is `transaction`, `[databases]` sets `sessiondb`
    /// to `session`, `[users]` sets `sessionuser` to `session`, and the `*`
    /// wildcard matches `otherdb`.
    fn overridden_admin_output() -> (Vec<AdminRow>, Vec<AdminRow>) {
        let databases = vec![
            database("otherdb", None, None),
            database("pgbouncer", Some("statement"), Some("pgbouncer")),
            database("sessiondb", Some("session"), None),
        ];
        let pools = vec![
            pool("otherdb", "sessionuser", "session"),
            pool("otherdb", "zb", "transaction"),
            pool("pgbouncer", "pgbouncer", "statement"),
            pool("sessiondb", "zb", "session"),
        ];
        (databases, pools)
    }

    #[test]
    fn a_database_override_wins_over_the_global_pool_mode() -> Result<(), BenchError> {
        let (databases, pools) = overridden_admin_output();
        assert_eq!(
            effective_pool_mode(&databases, &pools, "sessiondb", "zb")?,
            "session"
        );
        assert_eq!(
            effective_pool_mode(&databases, &pools, "otherdb", "zb")?,
            "transaction"
        );
        Ok(())
    }

    #[test]
    fn a_user_override_wins_over_the_global_pool_mode() -> Result<(), BenchError> {
        let (databases, pools) = overridden_admin_output();
        assert_eq!(
            effective_pool_mode(&databases, &pools, "otherdb", "sessionuser")?,
            "session"
        );
        Ok(())
    }

    #[test]
    fn a_forced_user_selects_its_own_pool() -> Result<(), BenchError> {
        let databases = vec![database("forceddb", None, Some("owner"))];
        let pools = vec![
            pool("forceddb", "reader", "transaction"),
            pool("forceddb", "owner", "session"),
        ];
        assert_eq!(
            effective_pool_mode(&databases, &pools, "forceddb", "reader")?,
            "session"
        );
        Ok(())
    }

    #[test]
    fn a_missing_reader_pool_is_refused() {
        let (databases, pools) = overridden_admin_output();
        assert!(effective_pool_mode(&databases, &pools, "absentdb", "zb").is_err());
    }

    #[test]
    fn the_reader_url_names_the_pool() -> Result<(), BenchError> {
        assert_eq!(
            reader_pool_identity("postgresql://reader:secret@pooler:6432/attach_copy")?,
            ("attach_copy".to_owned(), "reader".to_owned())
        );
        assert_eq!(
            reader_pool_identity("postgresql://reader:secret@pooler:6432")?,
            ("reader".to_owned(), "reader".to_owned())
        );
        assert!(reader_pool_identity("postgresql://pooler:6432/attach_copy").is_err());
        Ok(())
    }
}
