//! `PgBouncer` transaction-pooler-safe `PostgreSQL` connection pool (`max_prepared_statements = 0`).

use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use secrecy::SecretString;
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, IsolationLevel, NoTls, Row, Transaction};

use crate::tls::{MakeRustlsConnect, PreparedPostgresEndpoint, prepare_postgres_endpoint};
use crate::{PostgresSslMode, PostgresStoreError};

const DEFAULT_PG_PORT: u16 = 5432;
/// Default PostgreSQL client connection pool limit per process.
pub const DEFAULT_MAX_CONNECTIONS: u16 = 8;
/// Default PostgreSQL TCP/TLS dial timeout.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);
/// Default PostgreSQL per-transaction `SET LOCAL statement_timeout`.
pub const DEFAULT_STATEMENT_TIMEOUT: Duration = Duration::from_secs(30);

/// Boxed future returned by higher-ranked PostgreSQL transaction closures.
pub(crate) type PgTxnFuture<'a, Output> = std::pin::Pin<
    Box<
        dyn std::future::Future<Output = Result<(Transaction<'a>, Output), PostgresStoreError>>
            + Send
            + 'a,
    >,
>;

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
    in_transaction: bool,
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

struct PoolInner {
    schema_name: String,
    prepared: PreparedPostgresEndpoint,
    tls: MakeRustlsConnect,
    connect_timeout: Duration,
    acquire_timeout: Duration,
    statement_timeout: Duration,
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

    fn mark_in_transaction(&mut self, active: bool) {
        if let Some(entry) = self.conn.as_mut() {
            entry.in_transaction = active;
        }
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            if !conn.in_transaction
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

impl PostgresClientPool {
    /// Validates URL, TLS certificates, and schema settings without blocking on a dial.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "takes owned PostgresPoolConfig consistently with public open_* constructors"
    )]
    pub(crate) fn new(config: PostgresPoolConfig) -> Result<Self, PostgresStoreError> {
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
        let tls = MakeRustlsConnect::new(prepared.effective_ssl_mode, config.ca_cert_pem.as_ref())?;
        Ok(Self {
            inner: Arc::new(PoolInner {
                schema_name,
                prepared,
                tls,
                connect_timeout: config.connect_timeout,
                acquire_timeout: config.acquire_timeout,
                statement_timeout: config.statement_timeout,
                permits: Arc::new(Semaphore::new(usize::from(config.max_connections.get()))),
                idle: Mutex::new(Vec::new()),
            }),
        })
    }

    /// Asynchronous wrapper initializing TLS root certificates off async worker threads.
    pub(crate) async fn new_async(config: PostgresPoolConfig) -> Result<Self, PostgresStoreError> {
        tokio::task::spawn_blocking(move || Self::new(config))
            .await
            .map_err(|err| PostgresStoreError::Config {
                reason: format!("postgres pool initialization task failed: {err}"),
            })?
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
                        .map_err(|err| PostgresStoreError::Connect {
                            operation: "connecting postgres unix socket",
                            detail: err.to_string(),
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
                    in_transaction: false,
                })
            }
        }
    }

    /// Executes a simple-protocol DDL or statement batch without prepared statements.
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
        let conn = self.acquire().await?;
        conn.client()?
            .execute_typed(statement, params)
            .await
            .map_err(|err| PostgresStoreError::sql(operation, &err))
    }

    /// Runs `body` inside an explicit `REPEATABLE READ READ ONLY` transaction with `SET LOCAL statement_timeout`.
    pub(crate) async fn with_read_transaction<Output>(
        &self,
        operation: &'static str,
        body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output>,
    ) -> Result<Output, PostgresStoreError> {
        self.with_transaction_isolation(operation, IsolationLevel::RepeatableRead, true, body)
            .await
    }

    /// Runs `body` inside an explicit read-write transaction with `SET LOCAL statement_timeout`.
    pub(crate) async fn with_write_transaction<Output>(
        &self,
        operation: &'static str,
        body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output>,
    ) -> Result<Output, PostgresStoreError> {
        self.with_transaction_isolation(operation, IsolationLevel::ReadCommitted, false, body)
            .await
    }

    async fn with_transaction_isolation<Output>(
        &self,
        operation: &'static str,
        isolation: IsolationLevel,
        read_only: bool,
        body: impl for<'a> FnOnce(Transaction<'a>) -> PgTxnFuture<'a, Output>,
    ) -> Result<Output, PostgresStoreError> {
        let mut conn = self.acquire().await?;
        conn.mark_in_transaction(true);
        let txn = conn
            .client_mut()?
            .build_transaction()
            .isolation_level(isolation)
            .read_only(read_only)
            .start()
            .await
            .map_err(|err| PostgresStoreError::sql(operation, &err))?;

        let timeout_ms = u64::try_from(self.inner.statement_timeout.as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        txn.batch_execute(&format!("SET LOCAL statement_timeout = '{timeout_ms}ms'"))
            .await
            .map_err(|err| PostgresStoreError::sql(operation, &err))?;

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
        if tx_outcome.is_ok() {
            conn.mark_in_transaction(false);
        }
        drop(conn);
        tx_outcome
    }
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
                .map_err(|err| PostgresStoreError::Connect {
                    operation: "authenticating postgres cleartext connection",
                    detail: err.to_string(),
                })?;
        let connection_task = spawn_connection_driver(connection);
        return Ok(PooledClient {
            client,
            connection_task,
            in_transaction: false,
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
            .map_err(|err| PostgresStoreError::Connect {
                operation: "authenticating postgres TLS connection",
                detail: err.to_string(),
            })?;
    let connection_task = spawn_connection_driver(connection);
    Ok(PooledClient {
        client,
        connection_task,
        in_transaction: false,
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
