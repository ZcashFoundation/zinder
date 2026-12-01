//! Credential-safe PostgreSQL connection management, posture checks, WAL LSN
//! diffing, and checked numeric/substring conversions.

use std::time::Duration;

use serde::Serialize;
use tokio::task::JoinHandle;
use tokio_postgres::{Client, NoTls};

use crate::error::BenchError;

use super::schema::POSTGRES_SEGMENTED_CANDIDATE_ID;

const SERVER_SETTINGS_SQL: &str = r"
SELECT
    current_setting('server_version'),
    current_setting('server_version_num')::INTEGER,
    current_setting('max_connections')::INTEGER,
    pg_size_bytes(current_setting('shared_buffers'))::BIGINT,
    pg_size_bytes(current_setting('effective_cache_size'))::BIGINT,
    pg_size_bytes(current_setting('maintenance_work_mem'))::BIGINT,
    pg_size_bytes(current_setting('work_mem'))::BIGINT,
    pg_size_bytes(current_setting('max_wal_size'))::BIGINT,
    pg_size_bytes(current_setting('min_wal_size'))::BIGINT,
    EXTRACT(EPOCH FROM current_setting('checkpoint_timeout')::INTERVAL)::BIGINT,
    current_setting('checkpoint_completion_target')::DOUBLE PRECISION,
    current_setting('wal_compression'),
    current_setting('password_encryption'),
    current_setting('max_worker_processes')::INTEGER,
    current_setting('max_parallel_workers')::INTEGER,
    current_setting('max_parallel_maintenance_workers')::INTEGER,
    current_setting('track_io_timing')::BOOLEAN,
    current_setting('huge_pages'),
    current_setting('fsync')::BOOLEAN,
    current_setting('full_page_writes')::BOOLEAN,
    current_setting('synchronous_commit'),
    current_setting('wal_level'),
    current_setting('data_checksums')::BOOLEAN
";

/// Live `tokio-postgres` client paired with its driven background connection task.
pub struct PostgresConnection {
    /// Connected PostgreSQL query client.
    pub client: Client,
    connection_task: JoinHandle<Result<(), tokio_postgres::Error>>,
}

/// Opaque WAL LSN text snapshot returned by `pg_current_wal_lsn()::TEXT`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalLsn(String);

impl WalLsn {
    /// Returns the textual PostgreSQL WAL LSN representation.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Opens one `PostgreSQL` connection without leaking connection strings on failure.
pub async fn connect_postgres(
    database_url: &str,
    operation: &'static str,
) -> Result<PostgresConnection, BenchError> {
    let (client, connection) = tokio_postgres::connect(database_url, NoTls)
        .await
        .map_err(|err| postgres_error(operation, &err))?;
    let connection_task = tokio::spawn(connection);
    Ok(PostgresConnection {
        client,
        connection_task,
    })
}

/// Gracefully closes a [`PostgresConnection`] and surfaces any connection I/O error.
pub async fn close_postgres(connection: PostgresConnection) -> Result<(), BenchError> {
    let PostgresConnection {
        client,
        connection_task,
    } = connection;
    drop(client);
    connection_task
        .await
        .map_err(|join_err| {
            candidate_error(format!("postgresql connection task aborted: {join_err}"))
        })?
        .map_err(|err| postgres_error("closing connection", &err))
}

/// Fails closed when the configured schema already exists on the server.
pub async fn reject_existing_schema(client: &Client, schema_name: &str) -> Result<(), BenchError> {
    let exists: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
            &[&schema_name],
        )
        .await
        .map_err(|err| postgres_error("checking existing schema", &err))?
        .get(0);
    if exists {
        return Err(candidate_error(format!(
            "schema `{schema_name}` already exists; point the benchmark at a fresh empty database or schema"
        )));
    }
    Ok(())
}

/// Effective server settings that define this measured durability posture.
#[allow(
    clippy::struct_excessive_bools,
    reason = "the evidence mirrors independent PostgreSQL boolean settings without collapsing their meaning"
)]
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PostgresServerSettings {
    /// Server version string.
    pub server_version: String,
    /// Numeric server version.
    pub server_version_number: u32,
    /// Maximum concurrent database connections.
    pub max_connections: u32,
    /// Shared buffer pool size.
    pub shared_buffers_bytes: u64,
    /// Planner estimate of the effective filesystem cache.
    pub effective_cache_size_bytes: u64,
    /// Memory available to maintenance operations.
    pub maintenance_work_mem_bytes: u64,
    /// Memory available to each query work operation.
    pub work_mem_bytes: u64,
    /// Maximum WAL retained between checkpoints.
    pub max_wal_size_bytes: u64,
    /// Minimum WAL retained between checkpoints.
    pub min_wal_size_bytes: u64,
    /// Maximum time between automatic checkpoints.
    pub checkpoint_timeout_seconds: u64,
    /// Target fraction of a checkpoint interval used to flush pages.
    pub checkpoint_completion_target: f64,
    /// Effective WAL compression mode.
    pub wal_compression: String,
    /// Server default used when future role passwords are created or changed.
    ///
    /// The controlled test topology separately proves its host authentication
    /// rule; this setting alone does not identify the current session's method.
    pub password_encryption_default: String,
    /// Maximum worker processes.
    pub max_worker_processes: u32,
    /// Maximum parallel workers.
    pub max_parallel_workers: u32,
    /// Maximum parallel maintenance workers.
    pub max_parallel_maintenance_workers: u32,
    /// Whether server I/O timing is collected.
    pub track_io_timing: bool,
    /// Effective huge-page allocation mode.
    pub huge_pages: String,
    /// Whether server fsync is enabled.
    pub fsync: bool,
    /// Whether full-page writes are enabled.
    pub full_page_writes: bool,
    /// Effective synchronous-commit mode.
    pub synchronous_commit: String,
    /// Effective WAL level.
    pub wal_level: String,
    /// Whether the database cluster uses data checksums.
    pub data_checksums: bool,
}

/// Reads PostgreSQL configuration parameters that govern durability and I/O behavior.
pub async fn read_server_settings(client: &Client) -> Result<PostgresServerSettings, BenchError> {
    let row = client
        .query_one(SERVER_SETTINGS_SQL, &[])
        .await
        .map_err(|err| postgres_error("reading server settings", &err))?;
    Ok(PostgresServerSettings {
        server_version: row.get(0),
        server_version_number: i32_to_u32(row.get(1), "server_version_num")?,
        max_connections: i32_to_u32(row.get(2), "max_connections")?,
        shared_buffers_bytes: i64_to_u64(row.get(3), "shared_buffers")?,
        effective_cache_size_bytes: i64_to_u64(row.get(4), "effective_cache_size")?,
        maintenance_work_mem_bytes: i64_to_u64(row.get(5), "maintenance_work_mem")?,
        work_mem_bytes: i64_to_u64(row.get(6), "work_mem")?,
        max_wal_size_bytes: i64_to_u64(row.get(7), "max_wal_size")?,
        min_wal_size_bytes: i64_to_u64(row.get(8), "min_wal_size")?,
        checkpoint_timeout_seconds: i64_to_u64(row.get(9), "checkpoint_timeout")?,
        checkpoint_completion_target: row.get(10),
        wal_compression: row.get(11),
        password_encryption_default: row.get(12),
        max_worker_processes: i32_to_u32(row.get(13), "max_worker_processes")?,
        max_parallel_workers: i32_to_u32(row.get(14), "max_parallel_workers")?,
        max_parallel_maintenance_workers: i32_to_u32(
            row.get(15),
            "max_parallel_maintenance_workers",
        )?,
        track_io_timing: row.get(16),
        huge_pages: row.get(17),
        fsync: row.get(18),
        full_page_writes: row.get(19),
        synchronous_commit: row.get(20),
        wal_level: row.get(21),
        data_checksums: row.get(22),
    })
}

/// Validates that the server runs in a crash-safe durable posture (`fsync`,
/// `full_page_writes`, `synchronous_commit = on`, `wal_level` in `replica`/`logical`).
pub fn validate_required_posture(settings: &PostgresServerSettings) -> Result<(), BenchError> {
    if !settings.fsync {
        return Err(candidate_error("server setting fsync must be on"));
    }
    if !settings.full_page_writes {
        return Err(candidate_error(
            "server setting full_page_writes must be on",
        ));
    }
    if settings.synchronous_commit != "on" {
        return Err(candidate_error(format!(
            "server setting synchronous_commit must be `on`, found `{}`",
            settings.synchronous_commit
        )));
    }
    if settings.wal_level != "replica" && settings.wal_level != "logical" {
        return Err(candidate_error(format!(
            "server setting wal_level must be `replica` or `logical`, found `{}`",
            settings.wal_level
        )));
    }
    Ok(())
}

/// Runs `CHECKPOINT` so loaded pages reach the data files, as a `RocksDB`
/// build flushes its memtables before READY.
///
/// Returns `false` without failing when the role lacks the privilege, so the
/// report can state that the checkpoint did not run.
pub async fn run_durable_checkpoint(client: &Client) -> Result<bool, BenchError> {
    match client.batch_execute("CHECKPOINT").await {
        Ok(()) => Ok(true),
        Err(err)
            if err.code() == Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE) =>
        {
            Ok(false)
        }
        Err(err) => Err(postgres_error("running durable CHECKPOINT", &err)),
    }
}

/// Freezes every table the build wrote with `VACUUM (FREEZE)`, re-enables
/// autovacuum on them, then runs a second `CHECKPOINT` so the vacuum's WAL
/// leaves crash recovery.
///
/// The build creates its tables with autovacuum off, so insert-triggered
/// autovacuum stays out of the compared build; this vacuum does that work, so
/// it does not run later on the same database CPUs that attach runs measure.
/// Autovacuum comes back only after the vacuum, so it cannot start on a table
/// the vacuum has not reached yet. A frozen build also gives every database
/// copy all-visible pages, so readers set no hint bits.
pub async fn vacuum_built_schema(client: &Client, schema_name: &str) -> Result<(), BenchError> {
    let schema = super::schema::validate_schema_name(schema_name)?;
    let tables: Vec<String> = client
        .query(
            "SELECT format('%I.%I', schemaname, tablename) FROM pg_tables
             WHERE schemaname = $1 ORDER BY tablename",
            &[&schema],
        )
        .await
        .map_err(|err| postgres_error("listing built tables to vacuum", &err))?
        .iter()
        .map(|row| row.get(0))
        .collect();
    if tables.is_empty() {
        return Err(candidate_error(format!(
            "schema `{schema}` has no tables to vacuum"
        )));
    }
    // Insert counts reach the shared statistics only when this backend next
    // flushes them. Flushing them before the VACUUM keeps them from arriving
    // after it and triggering autovacuum again.
    client
        .batch_execute("SELECT pg_stat_force_next_flush()")
        .await
        .map_err(|err| postgres_error("flushing build statistics before VACUUM", &err))?;
    let reset_autovacuum = tables
        .iter()
        .map(|table| {
            format!("ALTER TABLE {table} RESET (autovacuum_enabled, toast.autovacuum_enabled);")
        })
        .collect::<Vec<_>>()
        .join("\n");
    client
        .batch_execute(&format!("VACUUM (FREEZE) {}", tables.join(", ")))
        .await
        .map_err(|err| postgres_error("running post-build VACUUM (FREEZE)", &err))?;
    client
        .batch_execute(&reset_autovacuum)
        .await
        .map_err(|err| postgres_error("re-enabling autovacuum on built tables", &err))?;
    run_durable_checkpoint(client).await.map(|_| ())
}

/// Waits until no `VACUUM` runs in any database of the cluster, so a
/// background vacuum of the build database does not share the measured
/// attach run's database CPUs. Returns how long it waited.
///
/// `timeout` bounds the whole wait, database responses included.
pub async fn wait_for_cluster_vacuums(
    client: &Client,
    timeout: Duration,
) -> Result<Duration, BenchError> {
    wait_until_no_vacuum_runs(timeout, || async move {
        client
            .query(
                "SELECT COALESCE(datname, datid::TEXT) FROM pg_stat_progress_vacuum ORDER BY 1",
                &[],
            )
            .await
            .map(|rows| rows.iter().map(|row| row.get(0)).collect())
            .map_err(|err| postgres_error("reading pg_stat_progress_vacuum", &err))
    })
    .await
}

/// Polls `running_vacuums`, which lists the databases a `VACUUM` runs in,
/// until it lists none or `timeout` passes.
async fn wait_until_no_vacuum_runs<F, Fut>(
    timeout: Duration,
    mut running_vacuums: F,
) -> Result<Duration, BenchError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Vec<String>, BenchError>>,
{
    let started = tokio::time::Instant::now();
    loop {
        let remaining = timeout.saturating_sub(started.elapsed());
        let running = tokio::time::timeout(remaining, running_vacuums())
            .await
            .map_err(|_| {
                candidate_error(format!(
                    "pg_stat_progress_vacuum did not answer within the {} s an attach run waits for the cluster to be idle",
                    timeout.as_secs()
                ))
            })??;
        if running.is_empty() {
            return Ok(started.elapsed());
        }
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err(candidate_error(format!(
                "a VACUUM is still running in database {} after {} s; an attach run waits for the cluster to be idle",
                running.join(", "),
                timeout.as_secs()
            )));
        }
        tokio::time::sleep(VACUUM_POLL_INTERVAL.min(remaining)).await;
    }
}

/// How often an attach run checks for running vacuums.
const VACUUM_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Reads `schema_meta.recorded_at`, set once when the build created the
/// schema, in Unix microseconds. A database copy keeps it, so it links an
/// attach run to the build it continued.
pub async fn read_build_recorded_at_unix_micros(
    client: &Client,
    schema_name: &str,
) -> Result<i64, BenchError> {
    let schema = super::schema::validate_schema_name(schema_name)?;
    client
        .query_one(
            &format!(
                "SELECT (EXTRACT(EPOCH FROM recorded_at) * 1000000)::BIGINT
                 FROM {schema}.schema_meta WHERE singleton"
            ),
            &[],
        )
        .await
        .map(|row| row.get(0))
        .map_err(|err| postgres_error("reading schema_meta.recorded_at", &err))
}

/// Sums every file in the cluster's `pg_wal`, recycled and preallocated
/// segments included.
///
/// Listing `pg_wal` needs superuser or `pg_monitor`; without either the run
/// fails, because the size comparison needs this figure.
pub async fn measure_pg_wal_directory_bytes(client: &Client) -> Result<u64, BenchError> {
    match client
        .query_one(
            "SELECT COALESCE(SUM(size), 0)::BIGINT FROM pg_ls_waldir()",
            &[],
        )
        .await
    {
        Ok(row) => i64_to_u64(row.get(0), "pg_wal_directory_bytes"),
        Err(err)
            if err.code() == Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE) =>
        {
            Err(candidate_error(
                "the PostgreSQL role cannot list pg_wal with pg_ls_waldir(); grant it pg_monitor or connect as a superuser, because the size comparison needs the pg_wal directory bytes",
            ))
        }
        Err(err) => Err(postgres_error("summing pg_wal files", &err)),
    }
}

/// Refuses a role that cannot run `CHECKPOINT`, which needs superuser or
/// `pg_checkpoint`.
pub async fn require_checkpoint_privilege(client: &Client) -> Result<(), BenchError> {
    let may_checkpoint: bool = client
        .query_one(
            "SELECT COALESCE(pg_has_role(to_regrole('pg_checkpoint')::OID, 'USAGE'), FALSE)",
            &[],
        )
        .await
        .map_err(|err| postgres_error("checking the CHECKPOINT privilege", &err))?
        .get(0);
    if !may_checkpoint {
        return Err(candidate_error(
            "the PostgreSQL role cannot run CHECKPOINT; grant it pg_checkpoint or connect as a superuser, because the replayed-on-copies layout checkpoints between the copies",
        ));
    }
    Ok(())
}

/// Measures the WAL crash recovery needs, or `None` when the role may not read
/// the control file.
///
/// It counts the whole segments from the one holding the last checkpoint's
/// redo point through the one holding the current insert position. Unlike the
/// `pg_wal` directory size, it does not count the recycled segments
/// `min_wal_size` and `max_wal_size` keep.
pub async fn measure_recovery_wal_bytes(client: &Client) -> Result<Option<u64>, BenchError> {
    let row = match client
        .query_one(
            "SELECT pg_wal_lsn_diff(redo_lsn, '0/0')::BIGINT,
                    pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::BIGINT,
                    (SELECT setting::BIGINT FROM pg_settings WHERE name = 'wal_segment_size')
             FROM pg_control_checkpoint()",
            &[],
        )
        .await
    {
        Ok(row) => row,
        Err(err)
            if err.code() == Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE) =>
        {
            return Ok(None);
        }
        Err(err) => return Err(postgres_error("reading the checkpoint redo point", &err)),
    };
    let redo = i64_to_u64(row.get(0), "redo_lsn")?;
    let insert = i64_to_u64(row.get(1), "wal_insert_lsn")?;
    let segment_bytes = i64_to_u64(row.get(2), "wal_segment_size")?;
    recovery_wal_segment_bytes(redo, insert, segment_bytes).map(Some)
}

fn recovery_wal_segment_bytes(
    redo_lsn: u64,
    insert_lsn: u64,
    segment_bytes: u64,
) -> Result<u64, BenchError> {
    if segment_bytes == 0 || insert_lsn < redo_lsn {
        return Err(candidate_error(format!(
            "invalid WAL positions: redo {redo_lsn}, insert {insert_lsn}, segment size {segment_bytes}"
        )));
    }
    let segments = insert_lsn / segment_bytes - redo_lsn / segment_bytes + 1;
    segments
        .checked_mul(segment_bytes)
        .ok_or_else(|| candidate_error("recovery WAL bytes overflow u64"))
}

/// Captures the current primary WAL insert LSN as text without touching session state.
pub async fn measure_wal_lsn(client: &Client) -> Result<WalLsn, BenchError> {
    let text: String = client
        .query_one("SELECT pg_current_wal_lsn()::TEXT", &[])
        .await
        .map_err(|err| postgres_error("measuring pg_current_wal_lsn", &err))?
        .get(0);
    Ok(WalLsn(text))
}

/// Computes positive byte delta between two [`WalLsn`] markers via `pg_wal_lsn_diff`.
pub async fn wal_bytes_delta(
    client: &Client,
    start_lsn: &WalLsn,
    end_lsn: &WalLsn,
) -> Result<u64, BenchError> {
    let diff: i64 = client
        .query_one(
            "SELECT pg_wal_lsn_diff($2::TEXT::pg_lsn, $1::TEXT::pg_lsn)::BIGINT",
            &[&start_lsn.0, &end_lsn.0],
        )
        .await
        .map_err(|err| postgres_error("computing pg_wal_lsn_diff", &err))?
        .get(0);
    i64_to_u64(diff, "pg_wal_lsn_diff")
}

/// Builds a sanitized storage error without ever formatting connection strings or passwords.
#[must_use]
pub fn postgres_error(operation: &'static str, error: &tokio_postgres::Error) -> BenchError {
    let sqlstate = error
        .code()
        .map_or("none", tokio_postgres::error::SqlState::code);
    let detail = error.as_db_error().map_or_else(
        || sanitize_secret_free_text(&error.to_string()),
        |db_err| {
            format!(
                "{} ({})",
                sanitize_secret_free_text(db_err.message()),
                db_err.code().code()
            )
        },
    );
    candidate_error(format!(
        "{operation} failed [sqlstate={sqlstate}]: {detail}"
    ))
}

/// Wraps an error string under [`POSTGRES_SEGMENTED_CANDIDATE_ID`].
#[must_use]
pub fn candidate_error(reason: impl Into<String>) -> BenchError {
    BenchError::canonical_replay_storage_candidate(POSTGRES_SEGMENTED_CANDIDATE_ID, reason)
}

/// Converts a 0-based byte range `(offset, len)` into PostgreSQL 1-based `INT4`
/// `substring(bytea FROM integer FOR integer)` arguments.
pub fn substring_bounds(offset: u64, len: usize) -> Result<(i32, i32), BenchError> {
    if len == 0 {
        return Err(candidate_error(
            "byte-range substring length must be positive",
        ));
    }
    let one_based = offset
        .checked_add(1)
        .ok_or_else(|| candidate_error("byte-range substring offset overflow"))?;
    let pg_offset = i32::try_from(one_based)
        .map_err(|_| candidate_error("byte-range offset exceeds PostgreSQL INT4 limit"))?;
    let pg_len = i32::try_from(len)
        .map_err(|_| candidate_error("byte-range length exceeds PostgreSQL INT4 limit"))?;
    Ok((pg_offset, pg_len))
}

/// Converts `u32` into SQL `BIGINT` (`i64`).
#[must_use]
pub fn u32_to_i64(input: u32) -> i64 {
    i64::from(input)
}

/// Converts `u64` into non-negative SQL `BIGINT` (`i64`).
pub fn u64_to_i64(input: u64, field: &'static str) -> Result<i64, BenchError> {
    i64::try_from(input)
        .map_err(|_| candidate_error(format!("{field} ({input}) exceeds SQL BIGINT range")))
}

/// Converts `usize` into non-negative SQL `BIGINT` (`i64`).
pub fn usize_to_i64(input: usize, field: &'static str) -> Result<i64, BenchError> {
    i64::try_from(input)
        .map_err(|_| candidate_error(format!("{field} ({input}) exceeds SQL BIGINT range")))
}

/// Converts `u32` into non-negative SQL `INTEGER` (`i32`).
pub fn u32_to_i32(input: u32, field: &'static str) -> Result<i32, BenchError> {
    i32::try_from(input)
        .map_err(|_| candidate_error(format!("{field} ({input}) exceeds SQL INTEGER range")))
}

/// Converts non-negative SQL `INTEGER` (`i32`) into `u32`.
pub fn i32_to_u32(input: i32, field: &'static str) -> Result<u32, BenchError> {
    u32::try_from(input)
        .map_err(|_| candidate_error(format!("{field} returned negative value ({input})")))
}

/// Converts non-negative SQL `BIGINT` (`i64`) into `u32`.
pub fn i64_to_u32(input: i64, field: &'static str) -> Result<u32, BenchError> {
    u32::try_from(input)
        .map_err(|_| candidate_error(format!("{field} ({input}) is outside u32 range")))
}

/// Converts non-negative SQL `BIGINT` (`i64`) into `u64`.
pub fn i64_to_u64(input: i64, field: &'static str) -> Result<u64, BenchError> {
    u64::try_from(input)
        .map_err(|_| candidate_error(format!("{field} returned negative value ({input})")))
}

/// Converts a SQL `BYTEA` slice into a fixed `[u8; 32]` array.
pub fn slice_to_32_bytes(bytes: &[u8], field: &'static str) -> Result<[u8; 32], BenchError> {
    bytes.try_into().map_err(|_| {
        candidate_error(format!(
            "{field} must be exactly 32 bytes, found {}",
            bytes.len()
        ))
    })
}

fn sanitize_secret_free_text(raw: &str) -> String {
    if raw.contains("://") || raw.contains("password=") {
        "sanitized postgres client diagnostic".to_owned()
    } else {
        raw.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn substring_bounds_converts_zero_based_ranges_and_rejects_empty_or_overflow()
    -> Result<(), BenchError> {
        assert_eq!(substring_bounds(0, 128)?, (1, 128));
        assert_eq!(substring_bounds(4096, 64)?, (4097, 64));
        assert!(substring_bounds(0, 0).is_err());
        assert!(substring_bounds(u64::try_from(i32::MAX).unwrap_or(u64::MAX), 1).is_err());
        Ok(())
    }

    #[test]
    fn recovery_wal_counts_whole_segments_from_redo_through_insert() -> Result<(), BenchError> {
        let segment = 16 * 1024 * 1024;
        assert_eq!(recovery_wal_segment_bytes(100, 200, segment)?, segment);
        assert_eq!(
            recovery_wal_segment_bytes(segment - 1, segment + 1, segment)?,
            2 * segment
        );
        assert_eq!(
            recovery_wal_segment_bytes(3 * segment, 5 * segment + 7, segment)?,
            3 * segment
        );
        assert!(recovery_wal_segment_bytes(200, 100, segment).is_err());
        assert!(recovery_wal_segment_bytes(0, 1, 0).is_err());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn vacuum_wait_bounds_a_query_that_never_answers() {
        let waited = wait_until_no_vacuum_runs(Duration::from_secs(600), || {
            std::future::pending::<Result<Vec<String>, BenchError>>()
        })
        .await;
        assert!(
            waited
                .as_ref()
                .is_err_and(|err| err.to_string().contains("did not answer within the 600 s")),
            "{waited:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn vacuum_wait_refuses_a_vacuum_that_outlasts_the_limit() {
        let started = tokio::time::Instant::now();
        let waited = wait_until_no_vacuum_runs(Duration::from_secs(5), || async {
            Ok(vec!["zinder_bench".to_owned()])
        })
        .await;
        assert!(
            waited
                .as_ref()
                .is_err_and(|err| err.to_string().contains("still running in database")),
            "{waited:?}"
        );
        assert_eq!(started.elapsed(), Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn vacuum_wait_returns_once_no_vacuum_runs() -> Result<(), BenchError> {
        let mut polls = 0_u32;
        let waited = wait_until_no_vacuum_runs(Duration::from_secs(5), || {
            polls += 1;
            let running = if polls < 3 {
                vec!["zinder_bench".to_owned()]
            } else {
                Vec::new()
            };
            async move { Ok(running) }
        })
        .await?;
        assert_eq!(waited, 2 * VACUUM_POLL_INTERVAL);
        Ok(())
    }

    #[test]
    fn secret_sanitizer_strips_connection_strings() {
        let leaked = "could not connect to postgres://alice:supersecret@db:5432/app";
        assert!(!sanitize_secret_free_text(leaked).contains("supersecret"));
        assert!(!sanitize_secret_free_text("password=abc").contains("abc"));
        assert_eq!(
            sanitize_secret_free_text("connection refused"),
            "connection refused"
        );
    }
}
