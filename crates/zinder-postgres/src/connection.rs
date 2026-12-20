//! `PgBouncer` transaction-pooler-safe `PostgreSQL` connection pool (`max_prepared_statements = 0`).

use std::hash::{BuildHasher as _, RandomState};
use std::num::NonZeroU16;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use parking_lot::Mutex;
use secrecy::SecretString;
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, IsolationLevel, NoTls, Row, Transaction};

use crate::tls::{MakeRustlsConnect, PreparedPostgresEndpoint, prepare_postgres_endpoint};
use crate::{PostgresSslMode, PostgresStoreError};

const DEFAULT_PG_PORT: u16 = 5432;
/// Default PostgreSQL client connection pool limit per process.
pub const DEFAULT_MAX_CONNECTIONS: u16 = 32;
/// Default PostgreSQL TCP/TLS dial timeout.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);
const READ_RESPONSE_GRACE: Duration = Duration::from_millis(100);
const MIN_READ_RETRY_DELAY_MS: u64 = 4;
const READ_RETRY_JITTER_MS: u64 = 8;
/// Default PostgreSQL per-transaction `SET LOCAL statement_timeout`.
pub const DEFAULT_STATEMENT_TIMEOUT: Duration = Duration::from_secs(15);

/// One read's budget, measured from when the read began.
///
/// Every step the read takes, a retry included, spends from the same
/// budget, so a step that starts late gets only the time left.
#[derive(Clone, Copy)]
pub(crate) struct ReadDeadline {
    operation: &'static str,
    started: Instant,
    budget: Duration,
}

impl ReadDeadline {
    /// Starts a read whose whole budget is `budget`, from now.
    pub(crate) fn start(operation: &'static str, budget: Duration) -> Self {
        Self {
            operation,
            started: Instant::now(),
            budget,
        }
    }

    /// The time left before the client stops waiting for the transaction's
    /// response: the budget plus a short grace for the server's own timeout
    /// error, less what the read has already spent.
    fn response_window(self) -> Duration {
        self.budget
            .saturating_add(READ_RESPONSE_GRACE)
            .saturating_sub(self.started.elapsed())
    }

    fn remaining(self) -> Result<Duration, PostgresStoreError> {
        self.budget
            .checked_sub(self.started.elapsed())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(PostgresStoreError::ReadDeadlineElapsed {
                operation: self.operation,
            })
    }
}

fn statement_timeout_ms(timeout: Duration) -> u64 {
    u64::try_from(timeout.as_millis())
        .unwrap_or(u64::MAX)
        .max(1)
}

/// Boxed future returned by higher-ranked PostgreSQL transaction closures.
pub(crate) type PgTxnFuture<'a, Output> = std::pin::Pin<
    Box<
        dyn std::future::Future<Output = Result<(Transaction<'a>, Output), PostgresStoreError>>
            + Send
            + 'a,
    >,
>;

/// Gives a transaction closure the higher-ranked signature the transaction
/// runners expect, for a closure built away from the call that runs it.
pub(crate) fn txn_body<Output, Body>(body: Body) -> Body
where
    Body: for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output>,
{
    body
}

/// Boxed future of a [`ReadPrelude`].
pub(crate) type PreludeFuture<'t> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<(), PostgresStoreError>> + Send + 't>,
>;

/// Statements a read transaction runs first, in its own snapshot, before
/// the statement it reads with.
pub(crate) trait ReadPrelude: Sync {
    /// Runs the prelude in `txn`, which has run no statement yet.
    fn run<'t>(&'t self, txn: &'t Transaction<'t>) -> PreludeFuture<'t>;
}

/// Whether this backend is a standby that has not replayed WAL through
/// the position bound to `$1`.
const STANDBY_BEHIND_SQL: &str = "SELECT pg_catalog.pg_is_in_recovery() AND COALESCE(\
     pg_catalog.pg_last_wal_replay_lsn() < $1::text::pg_lsn, TRUE)";

/// Pool and transport configuration for `PostgreSQL`.
#[derive(Clone, Debug)]
pub struct PostgresPoolConfig {
    /// PostgreSQL connection string (`postgres://...`).
    pub database_url: SecretString,
    /// Schema owning `zinder` canonical tables.
    pub schema_name: String,
    /// TLS verification policy.
    pub ssl_mode: PostgresSslMode,
    /// Optional PEM-encoded CA bundle overriding/augmenting system roots.
    pub ca_cert_pem: Option<SecretString>,
    /// Maximum concurrent pooled connections held by this process.
    pub max_connections: NonZeroU16,
    /// TCP + TLS dial timeout per connection attempt.
    pub connect_timeout: Duration,
    /// Timeout waiting for an idle/new pool slot.
    pub acquire_timeout: Duration,
    /// Per-transaction `SET LOCAL statement_timeout` guard.
    pub statement_timeout: Duration,
}

impl PostgresPoolConfig {
    /// Builds default pool settings for `database_url` and `schema_name`.
    #[must_use]
    pub fn new(database_url: SecretString, schema_name: impl Into<String>) -> Self {
        Self {
            database_url,
            schema_name: schema_name.into(),
            ssl_mode: PostgresSslMode::default(),
            ca_cert_pem: None,
            max_connections: NonZeroU16::new(DEFAULT_MAX_CONNECTIONS).unwrap_or(NonZeroU16::MIN),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            acquire_timeout: DEFAULT_ACQUIRE_TIMEOUT,
            statement_timeout: DEFAULT_STATEMENT_TIMEOUT,
        }
    }
}

struct PooledClient {
    client: Client,
    connection_task: JoinHandle<()>,
    discard_on_drop: bool,
}

/// Bounded asynchronous connection pool safe behind `PgBouncer` `pool_mode = transaction`.
///
/// Connections never persist session state (`SET`, temporary tables, advisory locks,
/// named prepared statements, or `LISTEN/NOTIFY`). Queries execute strictly via
/// `query_typed`/`execute_typed` or explicit short transactions (`SET LOCAL`).
#[derive(Clone)]
pub(crate) struct PostgresClientPool {
    inner: Arc<PoolInner>,
}

/// Reusable bounded PostgreSQL connection pool for readiness probes and schema
/// initialization without rebuilding TLS roots or TCP connections per poll.
#[derive(Clone, Debug)]
pub struct PostgresProbePool {
    pool: PostgresClientPool,
}

impl PostgresProbePool {
    /// Validates pool configuration and TLS certificates synchronously without
    /// dialing PostgreSQL.
    pub fn new(config: PostgresPoolConfig) -> Result<Self, PostgresStoreError> {
        PostgresClientPool::new(config).map(|pool| Self { pool })
    }

    /// Validates pool configuration and initializes TLS certificates off async
    /// worker threads without dialing PostgreSQL.
    pub async fn new_async(config: PostgresPoolConfig) -> Result<Self, PostgresStoreError> {
        PostgresClientPool::new_async(config)
            .await
            .map(|pool| Self { pool })
    }

    /// Returns the validated schema name configured on this probe pool.
    #[must_use]
    pub fn schema_name(&self) -> &str {
        self.pool.schema_name()
    }

    pub(crate) const fn inner(&self) -> &PostgresClientPool {
        &self.pool
    }
}

/// Pool settings checked in memory, before the blocking TLS setup.
struct ValidatedPoolConfig {
    config: PostgresPoolConfig,
    schema_name: String,
    prepared: PreparedPostgresEndpoint,
}

impl ValidatedPoolConfig {
    /// Checks the schema name and timeouts, then parses the database URL and
    /// reconciles its `sslmode`. None of this reads files or the network.
    fn new(config: PostgresPoolConfig) -> Result<Self, PostgresStoreError> {
        let schema_name = crate::schema::validate_schema_name(&config.schema_name)?.to_owned();
        if config.connect_timeout.is_zero()
            || config.acquire_timeout.is_zero()
            || config.statement_timeout.is_zero()
        {
            return Err(PostgresStoreError::config(
                "postgres pool timeouts must be greater than zero",
            ));
        }
        let prepared = prepare_postgres_endpoint(&config.database_url, config.ssl_mode)?;
        Ok(Self {
            config,
            schema_name,
            prepared,
        })
    }
}

struct PoolInner {
    schema_name: String,
    prepared: PreparedPostgresEndpoint,
    tls: MakeRustlsConnect,
    connect_timeout: Duration,
    acquire_timeout: Duration,
    statement_timeout: Duration,
    use_unnamed_reads: AtomicBool,
    warned_on_read_budget_fallback: AtomicBool,
    admission_refusal: OnceLock<String>,
    permits: Arc<Semaphore>,
    idle: Mutex<Vec<PooledClient>>,
}

/// Checked-out client handle returning healthy connections to the pool on drop.
pub(crate) struct PooledConnection {
    pool: Arc<PoolInner>,
    _permit: OwnedSemaphorePermit,
    conn: Option<PooledClient>,
}

impl PooledConnection {
    fn client(&self) -> Result<&Client, PostgresStoreError> {
        self.conn
            .as_ref()
            .map(|entry| &entry.client)
            .ok_or_else(|| PostgresStoreError::Connect {
                operation: "using pooled postgres connection",
                detail: "pooled connection already returned".to_owned(),
            })
    }

    fn client_mut(&mut self) -> Result<&mut Client, PostgresStoreError> {
        self.conn
            .as_mut()
            .map(|entry| &mut entry.client)
            .ok_or_else(|| PostgresStoreError::Connect {
                operation: "using pooled postgres connection",
                detail: "pooled connection already returned".to_owned(),
            })
    }

    fn mark_discard_on_drop(&mut self, active: bool) {
        if let Some(entry) = self.conn.as_mut() {
            entry.discard_on_drop = active;
        }
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            if !conn.discard_on_drop
                && !conn.client.is_closed()
                && !conn.connection_task.is_finished()
            {
                self.pool.idle.lock().push(conn);
            } else {
                conn.connection_task.abort();
            }
        }
    }
}

impl std::fmt::Debug for PostgresClientPool {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PostgresClientPool")
            .field("schema_name", &self.inner.schema_name)
            .field("ssl_mode", &self.inner.prepared.effective_ssl_mode)
            .finish_non_exhaustive()
    }
}

pub(crate) fn check_read_cancellation(
    cancel: Option<&AtomicBool>,
) -> Result<(), PostgresStoreError> {
    if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
        return Err(PostgresStoreError::Cancelled);
    }
    Ok(())
}

impl PostgresClientPool {
    /// Validates URL, TLS certificates, and schema settings without blocking on a dial.
    pub(crate) fn new(config: PostgresPoolConfig) -> Result<Self, PostgresStoreError> {
        Self::from_validated(ValidatedPoolConfig::new(config)?)
    }

    /// Builds the TLS connector, which may read system trust roots, and
    /// assembles the pool from settings already validated in memory.
    fn from_validated(validated: ValidatedPoolConfig) -> Result<Self, PostgresStoreError> {
        let ValidatedPoolConfig {
            config,
            schema_name,
            prepared,
        } = validated;
        let tls = MakeRustlsConnect::new(prepared.effective_ssl_mode, config.ca_cert_pem.as_ref())?;
        Ok(Self {
            inner: Arc::new(PoolInner {
                schema_name,
                prepared,
                tls,
                connect_timeout: config.connect_timeout,
                acquire_timeout: config.acquire_timeout,
                statement_timeout: config.statement_timeout,
                use_unnamed_reads: AtomicBool::new(true),
                warned_on_read_budget_fallback: AtomicBool::new(false),
                admission_refusal: OnceLock::new(),
                permits: Arc::new(Semaphore::new(usize::from(config.max_connections.get()))),
                idle: Mutex::new(Vec::new()),
            }),
        })
    }

    pub(crate) fn isolated_write_pool(&self) -> Self {
        Self {
            inner: Arc::new(PoolInner {
                schema_name: self.inner.schema_name.clone(),
                prepared: self.inner.prepared.clone(),
                tls: self.inner.tls.clone(),
                connect_timeout: self.inner.connect_timeout,
                acquire_timeout: self.inner.acquire_timeout,
                statement_timeout: self.inner.statement_timeout,
                use_unnamed_reads: AtomicBool::new(true),
                warned_on_read_budget_fallback: AtomicBool::new(false),
                admission_refusal: OnceLock::new(),
                permits: Arc::new(Semaphore::new(1)),
                idle: Mutex::new(Vec::new()),
            }),
        }
    }

    /// Asynchronous wrapper initializing TLS root certificates off async worker threads.
    pub(crate) async fn new_async(config: PostgresPoolConfig) -> Result<Self, PostgresStoreError> {
        tokio::task::spawn_blocking(move || Self::new(config))
            .await
            .map_err(|error| initialization_failed(&error))?
    }

    /// Like [`Self::new_async`], for a read whose `deadline` has already
    /// started: initialization spends from the read's budget, and when the
    /// budget runs out first the read's deadline elapses. Every setting that
    /// needs no blocking work, the database URL and its `sslmode` included,
    /// is checked first on the calling task, so an invalid configuration is
    /// reported as such even when the budget is spent. Only the TLS setup
    /// waits for the blocking pool.
    pub(crate) async fn new_async_within(
        config: PostgresPoolConfig,
        deadline: ReadDeadline,
    ) -> Result<Self, PostgresStoreError> {
        let validated = ValidatedPoolConfig::new(config)?;
        run_blocking_within(deadline, move || Self::from_validated(validated)).await?
    }

    /// Statement timeout configured on this pool.
    #[must_use]
    pub(crate) fn statement_timeout(&self) -> Duration {
        self.inner.statement_timeout
    }

    /// Validated schema name configured on this pool.
    #[must_use]
    pub(crate) fn schema_name(&self) -> &str {
        &self.inner.schema_name
    }

    /// Acquires a healthy pooled connection or dials a fresh one.
    pub(crate) async fn acquire(&self) -> Result<PooledConnection, PostgresStoreError> {
        let permit = tokio::time::timeout(
            self.inner.acquire_timeout,
            Arc::clone(&self.inner.permits).acquire_owned(),
        )
        .await
        .map_err(|_| PostgresStoreError::Connect {
            operation: "acquiring postgres pool slot",
            detail: format!("timed out after {:?}", self.inner.acquire_timeout),
        })?
        .map_err(|_| PostgresStoreError::Connect {
            operation: "acquiring postgres pool slot",
            detail: "connection semaphore closed".to_owned(),
        })?;

        loop {
            let existing = { self.inner.idle.lock().pop() };
            let Some(existing) = existing else {
                break;
            };
            if !existing.client.is_closed() && !existing.connection_task.is_finished() {
                return Ok(PooledConnection {
                    pool: Arc::clone(&self.inner),
                    _permit: permit,
                    conn: Some(existing),
                });
            }
            existing.connection_task.abort();
        }

        let conn = self.dial_connection().await?;
        Ok(PooledConnection {
            pool: Arc::clone(&self.inner),
            _permit: permit,
            conn: Some(conn),
        })
    }

    async fn acquire_for_read(
        &self,
        deadline: ReadDeadline,
    ) -> Result<PooledConnection, PostgresStoreError> {
        tokio::time::timeout(deadline.remaining()?, self.acquire())
            .await
            .map_err(|_| PostgresStoreError::ReadDeadlineElapsed {
                operation: deadline.operation,
            })?
    }

    async fn dial_connection(&self) -> Result<PooledClient, PostgresStoreError> {
        let hosts = self.inner.prepared.pg_config.get_hosts();
        let ports = self.inner.prepared.pg_config.get_ports();
        let mut last_error: Option<PostgresStoreError> = None;

        for (index, host) in hosts.iter().enumerate() {
            let port = ports.get(index).copied().unwrap_or(DEFAULT_PG_PORT);
            match self.dial_single_host(host, port).await {
                Ok(conn) => return Ok(conn),
                Err(err) => last_error = Some(err),
            }
        }

        Err(last_error.unwrap_or_else(|| {
            PostgresStoreError::config("postgres database_url specifies no host")
        }))
    }

    async fn dial_single_host(
        &self,
        host: &tokio_postgres::config::Host,
        port: u16,
    ) -> Result<PooledClient, PostgresStoreError> {
        match host {
            tokio_postgres::config::Host::Tcp(hostname) => {
                let tcp = tokio::time::timeout(
                    self.inner.connect_timeout,
                    TcpStream::connect((hostname.as_str(), port)),
                )
                .await
                .map_err(|_| PostgresStoreError::Connect {
                    operation: "dialing postgres TCP socket",
                    detail: format!("connect timed out after {:?}", self.inner.connect_timeout),
                })?
                .map_err(|err| PostgresStoreError::Connect {
                    operation: "dialing postgres TCP socket",
                    detail: err.to_string(),
                })?;
                tcp.set_nodelay(true)
                    .map_err(|err| PostgresStoreError::Connect {
                        operation: "setting TCP_NODELAY on postgres socket",
                        detail: err.to_string(),
                    })?;
                connect_pg_over_tcp(
                    &self.inner.prepared.pg_config,
                    self.inner.prepared.effective_ssl_mode,
                    &self.inner.tls,
                    self.inner.connect_timeout,
                    (hostname, tcp),
                )
                .await
            }
            #[cfg(unix)]
            tokio_postgres::config::Host::Unix(_) => {
                let connect_fut = self
                    .inner
                    .prepared
                    .pg_config
                    .connect(self.inner.tls.clone());
                let (client, connection) =
                    tokio::time::timeout(self.inner.connect_timeout, connect_fut)
                        .await
                        .map_err(|_| PostgresStoreError::Connect {
                            operation: "connecting postgres unix socket",
                            detail: format!(
                                "connect timed out after {:?}",
                                self.inner.connect_timeout
                            ),
                        })?
                        .map_err(|err| {
                            PostgresStoreError::sql("connecting postgres unix socket", &err)
                        })?;
                let connection_task = tokio::spawn(async move {
                    if let Err(err) = connection.await {
                        tracing::warn!(
                            target: "zinder::postgres",
                            error = %err,
                            "postgres unix socket connection closed with error"
                        );
                    }
                });
                Ok(PooledClient {
                    client,
                    connection_task,
                    discard_on_drop: false,
                })
            }
        }
    }

    /// Executes a simple-protocol DDL or statement batch without prepared statements.
    #[cfg(test)]
    pub(crate) async fn batch_execute(
        &self,
        operation: &'static str,
        sql: &str,
    ) -> Result<(), PostgresStoreError> {
        let conn = self.acquire().await?;
        conn.client()?
            .batch_execute(sql)
            .await
            .map_err(|err| PostgresStoreError::sql(operation, &err))
    }

    /// Executes one parameterized read query without preparing named statements.
    pub(crate) async fn query_typed(
        &self,
        operation: &'static str,
        statement: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> Result<Vec<Row>, PostgresStoreError> {
        let conn = self.acquire().await?;
        conn.client()?
            .query_typed(statement, params)
            .await
            .map_err(|err| PostgresStoreError::sql(operation, &err))
    }

    /// Executes one parameterized query returning at most one row without prepared statements.
    pub(crate) async fn query_typed_opt(
        &self,
        operation: &'static str,
        statement: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> Result<Option<Row>, PostgresStoreError> {
        let conn = self.acquire().await?;
        conn.client()?
            .query_typed_opt(statement, params)
            .await
            .map_err(|err| PostgresStoreError::sql(operation, &err))
    }

    /// Executes one DML statement without preparing named statements.
    pub(crate) async fn execute_typed(
        &self,
        operation: &'static str,
        statement: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> Result<u64, PostgresStoreError> {
        let mut conn = self.acquire().await?;
        // A caller that drops this future mid-statement must not return a
        // connection that is still running the statement to the idle pool.
        conn.mark_discard_on_drop(true);
        let executed = conn
            .client()?
            .execute_typed(statement, params)
            .await
            .map_err(|err| PostgresStoreError::sql(operation, &err));
        conn.mark_discard_on_drop(false);
        executed
    }

    /// Runs a repeatable read-only transaction and retries it once after a serialization failure.
    pub(crate) async fn with_read_transaction<Output: Send>(
        &self,
        operation: &'static str,
        body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output> + Clone + Send,
    ) -> Result<Output, PostgresStoreError> {
        let deadline = ReadDeadline::start(operation, self.inner.statement_timeout);
        self.with_read_transaction_within(deadline, body).await
    }

    /// Like [`Self::with_read_transaction`], within a `deadline` that started
    /// before this pool was asked, such as when the read initialized the pool.
    pub(crate) async fn with_read_transaction_within<Output: Send>(
        &self,
        deadline: ReadDeadline,
        body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output> + Clone + Send,
    ) -> Result<Output, PostgresStoreError> {
        let operation = deadline.operation;
        self.retry_read_within(deadline, move |deadline| {
            Box::pin(self.with_transaction(operation, Some(deadline), body.clone()))
        })
        .await
    }

    /// Runs `body` inside an explicit read-write transaction with `SET LOCAL statement_timeout`.
    pub(crate) async fn with_write_transaction<Output>(
        &self,
        operation: &'static str,
        body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output>,
    ) -> Result<Output, PostgresStoreError> {
        self.with_transaction(operation, None, body).await
    }

    pub(crate) async fn with_write_transaction_until<Output, Permit>(
        &self,
        operation: &'static str,
        deadline: Instant,
        body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output>,
        (cancelled, authorize_commit): (
            impl std::future::Future<Output = ()>,
            impl std::future::Future<Output = Option<Permit>>,
        ),
    ) -> Result<Option<(Output, Permit)>, PostgresStoreError> {
        tokio::pin!(cancelled);
        let mut conn = tokio::select! {
            biased;
            () = &mut cancelled => return Ok(None),
            conn = self.acquire() => conn?,
        };
        let committed = {
            let prepare = async {
                let txn = self.start_transaction(&mut conn, operation, None).await?;
                let (txn, output) = body(txn).await?;
                Ok::<_, PostgresStoreError>(
                    authorize_commit.await.map(|permit| (txn, output, permit)),
                )
            };
            let prepared = tokio::select! {
                biased;
                () = &mut cancelled => return Ok(None),
                prepared = prepare => prepared?,
            };
            let Some((txn, output, permit)) = prepared else {
                return Ok(None);
            };
            if Instant::now() >= deadline {
                return Ok(None);
            }
            tokio::time::timeout_at(deadline, txn.commit())
                .await
                .map_err(|_| PostgresStoreError::WriteDeadlineElapsed { operation })?
                .map_err(|error| PostgresStoreError::sql(operation, &error))?;
            (output, permit)
        };
        conn.mark_discard_on_drop(false);
        drop(conn);
        Ok(Some(committed))
    }

    /// Like [`Self::with_read_transaction`], and with `replayed_through`,
    /// first proves on the backend that runs the transaction that every
    /// commit up to that WAL position is in the transaction's snapshot.
    ///
    /// The backend samples its replay position in a transaction of its
    /// own, committed before `body`'s transaction starts, so the snapshot
    /// `body` takes later holds every commit the sample covered. A primary
    /// always passes. A standby that has not replayed through the position
    /// returns [`PostgresStoreError::StoreNotReady`] without running `body`.
    pub(crate) async fn with_read_transaction_at<Output: Send>(
        &self,
        operation: &'static str,
        replayed_through: Option<&str>,
        body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output> + Clone + Send,
    ) -> Result<Output, PostgresStoreError> {
        let deadline = ReadDeadline::start(operation, self.inner.statement_timeout);
        self.retry_read_within(deadline, move |deadline| {
            let body = body.clone();
            Box::pin(async move {
                let mut conn = self.acquire_for_read(deadline).await?;
                if let Some(position) = replayed_through
                    && self.standby_behind(&mut conn, deadline, position).await?
                {
                    conn.mark_discard_on_drop(false);
                    return Err(self.standby_not_ready());
                }
                self.run_transaction(conn, operation, Some(deadline), body)
                    .await
            })
        })
        .await
    }

    /// Reads `statement` in a repeatable-read transaction that runs
    /// `prelude` first, with the deadline, retry, and cancellation checks of
    /// [`Self::read_typed_with_cancel`], and `replayed_through` as in
    /// [`Self::with_read_transaction_at`].
    pub(crate) async fn read_typed_after_prelude(
        &self,
        operation: &'static str,
        (prelude, replayed_through): (&dyn ReadPrelude, Option<&str>),
        (statement, params): (&str, &[(&(dyn ToSql + Sync), Type)]),
        cancel: Option<&AtomicBool>,
    ) -> Result<Vec<Row>, PostgresStoreError> {
        self.retry_read(operation, |deadline| async move {
            let mut conn = self.acquire_for_read(deadline).await?;
            check_read_cancellation(cancel)?;
            if let Some(position) = replayed_through
                && self.standby_behind(&mut conn, deadline, position).await?
            {
                conn.mark_discard_on_drop(false);
                return Err(self.standby_not_ready());
            }
            let txn = self
                .start_transaction(&mut conn, operation, Some(deadline))
                .await?;
            let read = async {
                prelude.run(&txn).await?;
                check_read_cancellation(cancel)?;
                txn.query_typed(statement, params)
                    .await
                    .map_err(|err| PostgresStoreError::sql(operation, &err))
            }
            .await;
            let outcome = match read {
                Ok(rows) => txn
                    .commit()
                    .await
                    .map(|()| rows)
                    .map_err(|err| PostgresStoreError::sql(operation, &err)),
                Err(error) => {
                    drop(txn);
                    Err(error)
                }
            };
            // As in `run_transaction`, keep the connection only once the
            // server has finished the commit or the rollback the drop queued.
            if outcome.is_ok() || conn.client()?.batch_execute("").await.is_ok() {
                conn.mark_discard_on_drop(false);
            }
            drop(conn);
            outcome
        })
        .await
    }

    /// Samples whether this connection's backend is a standby behind
    /// `position`, in a read-only transaction it commits before returning.
    async fn standby_behind(
        &self,
        conn: &mut PooledConnection,
        deadline: ReadDeadline,
        position: &str,
    ) -> Result<bool, PostgresStoreError> {
        const OPERATION: &str = "checking postgres standby replay position";
        let txn = self
            .start_transaction(conn, deadline.operation, Some(deadline))
            .await?;
        let behind: bool = txn
            .query_typed_one(STANDBY_BEHIND_SQL, &[(&position, Type::TEXT)])
            .await
            .map_err(|err| PostgresStoreError::sql(OPERATION, &err))?
            .get(0);
        txn.commit()
            .await
            .map_err(|err| PostgresStoreError::sql(OPERATION, &err))?;
        Ok(behind)
    }

    fn standby_not_ready(&self) -> PostgresStoreError {
        PostgresStoreError::StoreNotReady {
            schema: self.schema_name().to_owned(),
        }
    }

    async fn with_transaction<Output>(
        &self,
        operation: &'static str,
        deadline: Option<ReadDeadline>,
        body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output>,
    ) -> Result<Output, PostgresStoreError> {
        let conn = match deadline {
            Some(deadline) => self.acquire_for_read(deadline).await?,
            None => self.acquire().await?,
        };
        self.run_transaction(conn, operation, deadline, body).await
    }

    async fn run_transaction<Output>(
        &self,
        mut conn: PooledConnection,
        operation: &'static str,
        deadline: Option<ReadDeadline>,
        body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output>,
    ) -> Result<Output, PostgresStoreError> {
        let txn = self
            .start_transaction(&mut conn, operation, deadline)
            .await?;

        let tx_outcome = {
            let outcome = body(txn).await;
            match outcome {
                Ok((committed_txn, output)) => {
                    committed_txn
                        .commit()
                        .await
                        .map_err(|err| PostgresStoreError::sql(operation, &err))?;
                    Ok(output)
                }
                Err(err) => Err(err),
            }
        };
        // The transaction's Drop queues ROLLBACK before this probe. Wait for the
        // server to finish processing it before handing the connection to another read.
        if tx_outcome.is_ok()
            || (deadline.is_some() && conn.client()?.batch_execute("").await.is_ok())
        {
            conn.mark_discard_on_drop(false);
        }
        drop(conn);
        tx_outcome
    }
    async fn start_transaction<'a>(
        &self,
        conn: &'a mut PooledConnection,
        operation: &'static str,
        deadline: Option<ReadDeadline>,
    ) -> Result<Transaction<'a>, PostgresStoreError> {
        let isolation = if let Some(deadline) = deadline {
            deadline.remaining()?;
            IsolationLevel::RepeatableRead
        } else {
            IsolationLevel::ReadCommitted
        };
        conn.mark_discard_on_drop(true);
        let txn = conn
            .client_mut()?
            .build_transaction()
            .isolation_level(isolation)
            .read_only(deadline.is_some())
            .start()
            .await
            .map_err(|err| PostgresStoreError::sql(operation, &err))?;

        let timeout = deadline.map_or(Ok(self.inner.statement_timeout), |deadline| {
            deadline.remaining()
        })?;
        let timeout_ms = statement_timeout_ms(timeout);
        txn.batch_execute(&format!("SET LOCAL statement_timeout = '{timeout_ms}ms'"))
            .await
            .map_err(|err| PostgresStoreError::sql(operation, &err))?;
        if let Some(deadline) = deadline {
            deadline.remaining()?;
        }
        Ok(txn)
    }

    pub(crate) fn latch_admission_refusal(&self, error: &PostgresStoreError) {
        let refusal = if let PostgresStoreError::AdmissionRefused { reason } = error {
            reason.clone()
        } else if let PostgresStoreError::SchemaAdmissionRefused { reason } = error {
            reason.to_string()
        } else {
            return;
        };
        let _ = self.inner.admission_refusal.get_or_init(|| refusal);
    }

    pub(crate) fn check_admission(&self) -> Result<(), PostgresStoreError> {
        self.inner.admission_refusal.get().map_or(Ok(()), |reason| {
            Err(PostgresStoreError::admission(reason.clone()))
        })
    }

    async fn retry_read<Output: Send, Attempt>(
        &self,
        operation: &'static str,
        attempt: impl FnMut(ReadDeadline) -> Attempt + Send,
    ) -> Result<Output, PostgresStoreError>
    where
        Attempt: Future<Output = Result<Output, PostgresStoreError>> + Send,
    {
        let deadline = ReadDeadline::start(operation, self.inner.statement_timeout);
        self.retry_read_within(deadline, attempt).await
    }

    async fn retry_read_within<Output: Send, Attempt>(
        &self,
        deadline: ReadDeadline,
        mut attempt: impl FnMut(ReadDeadline) -> Attempt + Send,
    ) -> Result<Output, PostgresStoreError>
    where
        Attempt: Future<Output = Result<Output, PostgresStoreError>> + Send,
    {
        let operation = deadline.operation;
        self.check_admission()?;
        // Give the server time to return its timeout error before dropping the connection.
        let outcome = tokio::time::timeout(deadline.response_window(), async {
            let failure = match attempt(deadline).await {
                Err(failure @ PostgresStoreError::SerializationFailure { .. }) => failure,
                outcome => return outcome,
            };
            let jitter_ms = RandomState::new().hash_one(deadline.started) % READ_RETRY_JITTER_MS;
            let delay = Duration::from_millis(MIN_READ_RETRY_DELAY_MS + jitter_ms);
            if deadline.started.elapsed().saturating_add(delay) >= deadline.budget {
                return Err(failure);
            }
            tracing::debug!(target: "zinder::postgres", error = %failure, "retrying postgres read");
            tokio::time::sleep(delay).await;
            if deadline.remaining().is_err() {
                return Err(failure);
            }
            self.check_admission()?;
            attempt(deadline).await
        })
        .await;
        self.check_admission()?;
        outcome.map_err(|_| PostgresStoreError::ReadDeadlineElapsed { operation })?
    }

    /// Runs a single read under the configured timeout, using the backend's own guard
    /// when it is already active. Either way, an empty result returns no rows.
    pub(crate) async fn read_typed(
        &self,
        operation: &'static str,
        statement: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> Result<Vec<Row>, PostgresStoreError> {
        self.read_typed_with_cancel(operation, (statement, None), params, None)
            .await
    }

    /// Checks cancellation after checkout, before sending a queued statement.
    ///
    /// `lock` is a `LOCK TABLE` on a relation `statement` names. Every read
    /// holds its relations' locks before it takes its snapshot: a
    /// `READ COMMITTED` statement locks what it names first, and a
    /// repeatable-read transaction, whose snapshot would come first, runs
    /// `lock` before `statement`.
    pub(crate) async fn read_typed_with_cancel(
        &self,
        operation: &'static str,
        (statement, lock): (&str, Option<&str>),
        params: &[(&(dyn ToSql + Sync), Type)],
        cancel: Option<&AtomicBool>,
    ) -> Result<Vec<Row>, PostgresStoreError> {
        self.retry_read(operation, |deadline| {
            self.read_typed_once((statement, lock), params, deadline, cancel)
        })
        .await
    }

    async fn read_typed_once(
        &self,
        (statement, lock): (&str, Option<&str>),
        params: &[(&(dyn ToSql + Sync), Type)],
        deadline: ReadDeadline,
        cancel: Option<&AtomicBool>,
    ) -> Result<Vec<Row>, PostgresStoreError> {
        let operation = deadline.operation;
        let mut conn = self.acquire_for_read(deadline).await?;
        check_read_cancellation(cancel)?;
        let fallback_reason = if self.inner.use_unnamed_reads.load(Ordering::Relaxed) {
            let remaining = deadline.remaining()?;
            let remaining_ms =
                u64::try_from(remaining.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX);
            let configured_ms = statement_timeout_ms(self.inner.statement_timeout);
            // A backend timeout that only exceeds this attempt's remaining budget yields NULL.
            let guarded_sql = format!(
                "SELECT payload.*, guard.active
                 FROM (
                    SELECT CASE
                        WHEN pg_catalog.current_setting('transaction_isolation') = 'read committed'
                             AND backend.timeout BETWEEN INTERVAL '1ms' AND INTERVAL '{configured_ms}ms'
                        THEN CASE WHEN backend.timeout <= INTERVAL '{remaining_ms}ms' THEN TRUE END
                        ELSE FALSE
                    END AS active
                    FROM (SELECT pg_catalog.current_setting('statement_timeout')::INTERVAL AS timeout)
                         backend
                 ) guard
                 LEFT JOIN LATERAL (
                    SELECT read_rows.*, TRUE AS zinder_read_row
                    FROM ({statement}) read_rows WHERE guard.active OFFSET 0
                 ) payload ON true"
            );
            conn.mark_discard_on_drop(true);
            let rows = conn.client()?.query_typed(&guarded_sql, params).await;
            conn.mark_discard_on_drop(false);
            let rows = rows.map_err(|err| PostgresStoreError::sql(operation, &err))?;
            match rows
                .first()
                .and_then(|row| row.get::<_, Option<bool>>(row.len() - 1))
            {
                Some(true) => return Ok(without_empty_read_padding(rows)),
                Some(false) => {
                    if self.inner.use_unnamed_reads.swap(false, Ordering::Relaxed) {
                        tracing::warn!(
                            target: "zinder::postgres",
                            "postgres backend statement_timeout is missing or exceeds the configured limit, or default_transaction_isolation is not read committed; using pipelined read transactions"
                        );
                    }
                    "backend_settings"
                }
                None => {
                    if !self
                        .inner
                        .warned_on_read_budget_fallback
                        .swap(true, Ordering::Relaxed)
                    {
                        tracing::warn!(
                            target: "zinder::postgres",
                            "postgres backend statement_timeout exceeds the remaining read budget; using a pipelined read transaction"
                        );
                    }
                    "remaining_budget"
                }
            }
        } else {
            "backend_settings"
        };

        check_read_cancellation(cancel)?;
        let timeout_ms = statement_timeout_ms(deadline.remaining()?);
        metrics::counter!(
            "zinder_postgres_read_transaction_fallbacks_total", "reason" => fallback_reason
        )
        .increment(1);
        Self::read_typed_in_pipeline(conn, operation, (statement, lock), params, timeout_ms).await
    }

    async fn read_typed_in_pipeline(
        mut conn: PooledConnection,
        operation: &'static str,
        (statement, lock): (&str, Option<&str>),
        params: &[(&(dyn ToSql + Sync), Type)],
        timeout_ms: u64,
    ) -> Result<Vec<Row>, PostgresStoreError> {
        conn.mark_discard_on_drop(true);
        let client = conn.client()?;
        let begin_sql = format!(
            "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
             SET LOCAL statement_timeout = '{timeout_ms}ms'; {}",
            lock.unwrap_or_default()
        );
        // First polls enqueue requests in server execution order. Drain COMMIT
        // even on query failure, when it rolls back the failed transaction.
        let (begin, rows, end) = tokio::join!(
            biased;
            client.batch_execute(&begin_sql),
            client.query_typed(statement, params),
            client.batch_execute("COMMIT"),
        );
        end.map_err(|err| PostgresStoreError::sql(operation, &err))?;
        conn.mark_discard_on_drop(false);
        begin.map_err(|err| PostgresStoreError::sql(operation, &err))?;
        rows.map_err(|err| PostgresStoreError::sql(operation, &err))
    }
}

/// Reports a pool initialization task that panicked or was cancelled.
fn initialization_failed(error: &tokio::task::JoinError) -> PostgresStoreError {
    PostgresStoreError::Config {
        reason: format!("postgres pool initialization task failed: {error}"),
    }
}

/// Runs `work` on the blocking pool within `deadline`.
///
/// When the budget runs out, or the caller stops waiting, work still queued
/// behind a busy blocking pool is cancelled; work already running finishes
/// unobserved.
async fn run_blocking_within<Output: Send + 'static>(
    deadline: ReadDeadline,
    work: impl FnOnce() -> Output + Send + 'static,
) -> Result<Output, PostgresStoreError> {
    let remaining = deadline.remaining()?;
    let mut task = CancelOnDrop(tokio::task::spawn_blocking(work));
    tokio::time::timeout(remaining, &mut task.0)
        .await
        .map_err(|_| PostgresStoreError::ReadDeadlineElapsed {
            operation: deadline.operation,
        })?
        .map_err(|error| initialization_failed(&error))
}

/// Aborts its blocking task when dropped, which cancels the task only if it
/// has not started.
struct CancelOnDrop<Output>(JoinHandle<Output>);

impl<Output> Drop for CancelOnDrop<Output> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Drops the single row a guarded read pads an empty result with, which
/// has a NULL `zinder_read_row` marker before the guard column.
fn without_empty_read_padding(rows: Vec<Row>) -> Vec<Row> {
    let padded = rows.first().is_some_and(|row| {
        row.len()
            .checked_sub(2)
            .is_some_and(|marker| row.get::<_, Option<bool>>(marker).is_none())
    });
    if padded { Vec::new() } else { rows }
}

async fn connect_pg_over_tcp(
    pg_config: &tokio_postgres::Config,
    ssl_mode: PostgresSslMode,
    tls: &MakeRustlsConnect,
    connect_timeout: Duration,
    (tls_host, tcp): (&str, TcpStream),
) -> Result<PooledClient, PostgresStoreError> {
    if ssl_mode == PostgresSslMode::Disable {
        let (client, connection) =
            tokio::time::timeout(connect_timeout, pg_config.connect_raw(tcp, NoTls))
                .await
                .map_err(|_| PostgresStoreError::Connect {
                    operation: "authenticating postgres cleartext connection",
                    detail: format!("handshake timed out after {connect_timeout:?}"),
                })?
                .map_err(|err| {
                    PostgresStoreError::sql("authenticating postgres cleartext connection", &err)
                })?;
        let connection_task = spawn_connection_driver(connection);
        return Ok(PooledClient {
            client,
            connection_task,
            discard_on_drop: false,
        });
    }

    let mut tls_maker = tls.clone();
    let tls_connect =
        tokio_postgres::tls::MakeTlsConnect::<tokio::net::TcpStream>::make_tls_connect(
            &mut tls_maker,
            tls_host,
        )
        .map_err(|err| PostgresStoreError::Tls {
            reason: format!("TLS connector setup failed: {err}"),
        })?;
    let (client, connection) =
        tokio::time::timeout(connect_timeout, pg_config.connect_raw(tcp, tls_connect))
            .await
            .map_err(|_| PostgresStoreError::Connect {
                operation: "authenticating postgres TLS connection",
                detail: format!("handshake timed out after {connect_timeout:?}"),
            })?
            .map_err(|err| {
                PostgresStoreError::sql("authenticating postgres TLS connection", &err)
            })?;
    let connection_task = spawn_connection_driver(connection);
    Ok(PooledClient {
        client,
        connection_task,
        discard_on_drop: false,
    })
}

fn spawn_connection_driver<S, T>(connection: tokio_postgres::Connection<S, T>) -> JoinHandle<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        if let Err(err) = connection.await {
            tracing::warn!(
                target: "zinder::postgres",
                error = %err,
                "postgres connection closed with error"
            );
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a caller saw of queued work: its outcome, or the caller's own timeout.
    type CallerOutcome = Result<Result<(), PostgresStoreError>, tokio::time::error::Elapsed>;

    /// Queues work behind the only blocking thread, held busy.
    ///
    /// The work has `budget`, and the caller itself waits at most
    /// `caller_wait`. Returns what the caller saw and whether the queued work
    /// ever ran.
    fn queue_behind_busy_blocking_pool(
        budget: Duration,
        caller_wait: Duration,
    ) -> eyre::Result<(CallerOutcome, bool)> {
        let bound = Duration::from_secs(10);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?;
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (started, blocking) = std::sync::mpsc::channel::<()>();
        drop(runtime.spawn_blocking(move || {
            let _ = started.send(());
            let _ = released.recv_timeout(bound);
        }));
        blocking.recv_timeout(bound)?;
        let ran = Arc::new(AtomicBool::new(false));
        let queued = Arc::clone(&ran);
        let outcome = runtime.block_on(async {
            let deadline = ReadDeadline::start("test queued work", budget);
            tokio::time::timeout(
                caller_wait,
                run_blocking_within(deadline, move || queued.store(true, Ordering::SeqCst)),
            )
            .await
        });
        // Releasing the only blocking thread lets any work still queued run
        // before the runtime finishes shutting down.
        drop(release);
        runtime.shutdown_timeout(bound);
        Ok((outcome, ran.load(Ordering::SeqCst)))
    }

    #[test]
    fn queued_blocking_work_is_cancelled_when_its_budget_runs_out() -> eyre::Result<()> {
        let (outcome, ran) =
            queue_behind_busy_blocking_pool(Duration::from_millis(50), Duration::from_secs(3))?;
        assert!(
            matches!(
                outcome,
                Ok(Err(PostgresStoreError::ReadDeadlineElapsed { .. }))
            ),
            "expected the read deadline, got {outcome:?}",
        );
        assert!(!ran, "queued work ran after its budget ran out");
        Ok(())
    }

    #[test]
    fn queued_blocking_work_is_cancelled_when_the_caller_stops_waiting() -> eyre::Result<()> {
        let (outcome, ran) =
            queue_behind_busy_blocking_pool(Duration::from_secs(5), Duration::from_millis(50))?;
        assert!(
            outcome.is_err(),
            "expected the caller to stop waiting, got {outcome:?}"
        );
        assert!(!ran, "queued work ran after the caller stopped waiting");
        Ok(())
    }

    #[test]
    fn blocking_work_does_not_start_once_the_budget_is_spent() -> eyre::Result<()> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let ran = Arc::new(AtomicBool::new(false));
        let queued = Arc::clone(&ran);
        let outcome = runtime.block_on(async {
            let deadline = ReadDeadline::start("test spent budget", Duration::ZERO);
            run_blocking_within(deadline, move || queued.store(true, Ordering::SeqCst)).await
        });
        runtime.shutdown_timeout(Duration::from_secs(10));
        assert!(
            matches!(outcome, Err(PostgresStoreError::ReadDeadlineElapsed { .. })),
            "expected the read deadline, got {outcome:?}",
        );
        assert!(
            !ran.load(Ordering::SeqCst),
            "work started with no budget left"
        );
        Ok(())
    }

    #[tokio::test]
    async fn read_does_not_retry_after_its_original_budget() -> eyre::Result<()> {
        let mut config = PostgresPoolConfig::new(
            SecretString::from("postgres://postgres@127.0.0.1/postgres"),
            "public",
        );
        config.statement_timeout = Duration::from_millis(1);
        let pool = PostgresClientPool::new(config)?;
        let mut attempts = 0;
        let outcome = pool
            .retry_read("test retry budget", |_| {
                attempts += 1;
                std::future::ready(Err::<(), _>(PostgresStoreError::SerializationFailure {
                    operation: "test retry budget",
                    detail: "recovery conflict".to_owned(),
                }))
            })
            .await;
        assert!(matches!(
            outcome,
            Err(PostgresStoreError::SerializationFailure { .. })
        ));
        assert_eq!(attempts, 1);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn unnamed_read_retries_serialization_failure_once() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let pool =
            PostgresClientPool::new(PostgresPoolConfig::new(SecretString::from(url), "public"))?;
        pool.batch_execute(
            "setting up postgres retry fixture",
            "SET statement_timeout = '2s';
             CREATE TEMP SEQUENCE read_attempts;
             CREATE FUNCTION pg_temp.read_after_conflict(rejected_attempts BIGINT)
             RETURNS BIGINT LANGUAGE plpgsql AS $$
             DECLARE
                 attempt BIGINT := nextval('pg_temp.read_attempts');
             BEGIN
                 IF attempt <= rejected_attempts THEN
                     RAISE EXCEPTION 'canceling statement due to conflict with recovery'
                         USING ERRCODE = '40001', DETAIL = 'snapshot needed to be removed';
                 END IF;
                 RETURN attempt;
             END
             $$",
        )
        .await?;
        let sql = "SELECT pg_temp.read_after_conflict($1)";
        let rows = pool
            .read_typed("test successful retry", sql, &[(&1_i64, Type::INT8)])
            .await?;
        assert_eq!(rows[0].get::<_, i64>(0), 2);

        let error = pool
            .read_typed("test retry limit", sql, &[(&5_i64, Type::INT8)])
            .await
            .err()
            .ok_or_else(|| eyre::eyre!("a second conflict must fail the read"))?;
        assert!(matches!(
            error,
            PostgresStoreError::SerializationFailure { .. }
        ));
        assert!(error.to_string().contains("snapshot needed to be removed"));
        let rows = pool
            .query_typed(
                "checking total attempts",
                "SELECT last_value FROM pg_temp.read_attempts",
                &[],
            )
            .await?;
        assert_eq!(rows[0].get::<_, i64>(0), 4);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn read_uses_backend_timeout_or_transaction_guard() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let mut config = PostgresPoolConfig::new(SecretString::from(url), "public");
        config.statement_timeout = Duration::from_secs(2);
        let pool = PostgresClientPool::new(config)?;
        let sql = "SELECT (EXTRACT(EPOCH FROM current_setting('statement_timeout')::INTERVAL) * 1000)::BIGINT";
        for (setup, expected_ms, columns) in [
            ("SET statement_timeout = '500ms'", 500..=500, 3),
            ("SET statement_timeout = '0'", 1..=1_999, 1),
        ] {
            pool.batch_execute("setting test backend timeout", setup)
                .await?;
            let rows = pool.read_typed("checking read timeout", sql, &[]).await?;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].len(), columns);
            assert!(expected_ms.contains(&rows[0].get::<_, i64>(0)));
            let empty = pool
                .read_typed("checking an empty read", "SELECT 1::INT2 WHERE false", &[])
                .await?;
            assert!(empty.is_empty(), "{setup}: an empty read returns no rows");
        }
        let rows = pool
            .query_typed("checking transaction timeout was local", sql, &[])
            .await?;
        assert_eq!(rows[0].get::<_, i64>(0), 0);
        let backend_pid = |rows: &[Row]| rows[0].get::<_, i32>(0);
        let pid = pool
            .query_typed("checking backend", "SELECT pg_backend_pid()", &[])
            .await?;
        let read_error = pool
            .read_typed("failing a pipelined read", "SELECT 1 / 0", &[])
            .await;
        assert!(
            matches!(read_error, Err(PostgresStoreError::Sql { code: Some(code), .. }) if code == "22012")
        );
        let domain_error = pool
            .with_read_transaction("failing a domain read", |txn| {
                Box::pin(async move {
                    txn.batch_execute("SELECT 1")
                        .await
                        .map_err(|err| PostgresStoreError::sql("test read", &err))?;
                    Err::<(Transaction<'_>, ()), _>(PostgresStoreError::MempoolUnavailable)
                })
            })
            .await;
        assert!(matches!(
            domain_error,
            Err(PostgresStoreError::MempoolUnavailable)
        ));
        let reused = pool
            .query_typed(
                "checking backend reuse",
                "SELECT pg_backend_pid(), current_setting('transaction_read_only')",
                &[],
            )
            .await?;
        assert_eq!(backend_pid(&pid), backend_pid(&reused));
        assert_eq!(reused[0].get::<_, &str>(1), "off");
        let rejected_setup = PostgresClientPool::read_typed_in_pipeline(
            pool.acquire().await?,
            "checking pipeline setup rejection",
            ("SELECT 1", None),
            &[],
            u64::from(u32::MAX),
        )
        .await;
        assert!(
            matches!(rejected_setup, Err(PostgresStoreError::Sql { code: Some(code), .. }) if code == "22023")
        );
        let after_setup_failure = pool
            .query_typed(
                "checking failed setup cleanup",
                "SELECT pg_backend_pid(), current_setting('transaction_read_only')",
                &[],
            )
            .await?;
        assert_eq!(backend_pid(&pid), backend_pid(&after_setup_failure));
        assert_eq!(after_setup_failure[0].get::<_, &str>(1), "off");
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn cancellation_during_checkout_skips_the_statement() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let mut config = PostgresPoolConfig::new(SecretString::from(url), "public");
        config.max_connections = NonZeroU16::MIN;
        let pool = PostgresClientPool::new(config)?;
        let held = pool.acquire().await?;
        let cancel = AtomicBool::new(false);
        // Poll the read against the occupied slot first. If it sends the
        // statement after checkout, PostgreSQL returns division by zero.
        let (outcome, ()) = tokio::join!(
            biased;
            pool.read_typed_with_cancel("cancelled checkout", ("SELECT 1 / 0", None), &[], Some(&cancel)),
            async {
                cancel.store(true, Ordering::Relaxed);
                drop(held);
            },
        );
        assert!(
            matches!(outcome, Err(PostgresStoreError::Cancelled)),
            "{outcome:?}"
        );
        pool.read_typed("reuse after cancellation", "SELECT 1", &[])
            .await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn delayed_checkout_preserves_postgres_statement_timeout() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let mut config = PostgresPoolConfig::new(SecretString::from(url), "public");
        config.max_connections = NonZeroU16::MIN;
        config.statement_timeout = Duration::from_millis(1_500);
        let pool = PostgresClientPool::new(config)?;
        pool.batch_execute(
            "setting test backend timeout",
            "SET statement_timeout = '1400ms'",
        )
        .await?;
        let held = pool.acquire().await?;
        let (outcome, ()) = tokio::join!(
            pool.read_typed("reading after pool contention", "SELECT pg_sleep(5)", &[]),
            async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                drop(held);
            },
        );
        assert!(
            matches!(&outcome, Err(PostgresStoreError::Sql { code: Some(code), .. }) if code == "57014"),
            "PostgreSQL should cancel the statement before the client deadline: {outcome:?}",
        );
        assert!(pool.inner.use_unnamed_reads.load(Ordering::Relaxed));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn sqlstate_40001_is_retryable_on_reads() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let pool =
            PostgresClientPool::new(PostgresPoolConfig::new(SecretString::from(url), "public"))?;
        let error = pool
            .batch_execute(
                "test recovery conflict",
                "DO $$ BEGIN
                    RAISE EXCEPTION 'canceling statement due to conflict with recovery'
                        USING ERRCODE = '40001';
                END $$",
            )
            .await
            .err()
            .ok_or_else(|| eyre::eyre!("expected SQLSTATE 40001"))?;
        assert!(matches!(
            error,
            PostgresStoreError::SerializationFailure {
                operation: "test recovery conflict",
                ..
            }
        ));
        assert!(!error.is_fatal_for_reader());
        assert!(
            error
                .to_string()
                .contains("canceling statement due to conflict with recovery")
        );
        Ok(())
    }

    #[test]
    fn default_max_connections_is_32() {
        assert_eq!(DEFAULT_MAX_CONNECTIONS, 32);
        let cfg = PostgresPoolConfig::new(
            SecretString::from("postgres://localhost/zinder"),
            "zinder_canonical",
        );
        assert_eq!(cfg.max_connections.get(), 32);
    }
}
