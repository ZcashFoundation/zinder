//! The standalone inspection's single budget covers pool initialization.
//!
//! Each test runs its own runtime with one blocking thread and occupies it,
//! so the pool's off-thread initialization waits in the blocking queue for
//! as long as the test chooses. No database is needed: the budget runs out
//! before any query is sent.

use std::future::pending;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use secrecy::SecretString;
use tokio::net::TcpListener;
use tokio::runtime::{Builder, Runtime};

use super::inspect_canonical_store;
use crate::PostgresSslMode;
use crate::PostgresStoreError;
use crate::connection::PostgresPoolConfig;

/// How long the test waits for a blocked thread or a runtime to finish.
const CLEANUP_BOUND: Duration = Duration::from_secs(10);

/// How long a test waits for an inspection, well short of [`CLEANUP_BOUND`]
/// so a held blocking thread cannot end the wait first.
const INSPECTION_BOUND: Duration = Duration::from_secs(3);

/// A runtime whose only blocking thread is held until the returned sender
/// is dropped or [`CLEANUP_BOUND`] passes.
fn saturated_runtime() -> eyre::Result<(Runtime, mpsc::Sender<()>)> {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?;
    let (release, released) = mpsc::channel::<()>();
    let (started, blocking) = mpsc::channel::<()>();
    drop(runtime.spawn_blocking(move || {
        let _ = started.send(());
        let _ = released.recv_timeout(CLEANUP_BOUND);
    }));
    blocking.recv_timeout(CLEANUP_BOUND)?;
    Ok((runtime, release))
}

/// Releases the blocking thread, then waits a bounded time for the runtime.
fn shut_down(runtime: Runtime, release: Option<mpsc::Sender<()>>) {
    drop(release);
    runtime.shutdown_timeout(CLEANUP_BOUND);
}

fn pool_config(database_url: String, statement_timeout: Duration) -> PostgresPoolConfig {
    let mut config = PostgresPoolConfig::new(SecretString::from(database_url), "public");
    config.ssl_mode = PostgresSslMode::Disable;
    config.connect_timeout = Duration::from_secs(30);
    config.acquire_timeout = Duration::from_secs(30);
    config.statement_timeout = statement_timeout;
    config
}

#[test]
fn queued_initialization_cannot_outlast_the_inspection_budget() -> eyre::Result<()> {
    let budget = Duration::from_millis(300);
    let config = pool_config(
        "postgres://postgres@127.0.0.1:1/postgres".to_owned(),
        budget,
    );
    let (runtime, release) = saturated_runtime()?;
    let started = Instant::now();
    let outcome = runtime.block_on(async {
        tokio::time::timeout(INSPECTION_BOUND, inspect_canonical_store(&config)).await
    });
    let elapsed = started.elapsed();
    shut_down(runtime, Some(release));

    let Ok(outcome) = outcome else {
        return Err(eyre::eyre!(
            "inspection waited {elapsed:?} on a saturated blocking pool past its {budget:?} budget"
        ));
    };
    assert!(
        matches!(outcome, Err(PostgresStoreError::ReadDeadlineElapsed { .. })),
        "expected the inspection deadline, got {outcome:?}",
    );
    assert!(elapsed >= budget, "returned before its budget: {elapsed:?}");
    assert!(
        elapsed < budget + Duration::from_secs(1),
        "returned long after its budget: {elapsed:?}",
    );
    Ok(())
}

#[test]
fn reading_after_slow_initialization_gets_only_the_remaining_budget() -> eyre::Result<()> {
    let budget = Duration::from_millis(1_500);
    let held_for = Duration::from_millis(1_000);
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let address = listener.local_addr()?;
    let (accepted, accepted_at) = mpsc::channel::<Instant>();
    let config = pool_config(format!("postgres://postgres@{address}/postgres"), budget);
    let (runtime, release) = saturated_runtime()?;
    let started = Instant::now();
    let outcome = runtime.block_on(async {
        // A server that accepts the connection and never answers the
        // startup message, so the read waits until its budget runs out. It
        // is an async task, so shutting the runtime down ends it whether or
        // not the read ever dials.
        let listener = TcpListener::from_std(listener)?;
        tokio::spawn(async move {
            if let Ok((connection, _)) = listener.accept().await {
                let _ = accepted.send(Instant::now());
                pending::<()>().await;
                drop(connection);
            }
        });
        tokio::spawn(async move {
            tokio::time::sleep(held_for).await;
            drop(release);
        });
        Ok::<_, std::io::Error>(
            tokio::time::timeout(INSPECTION_BOUND, inspect_canonical_store(&config)).await,
        )
    });
    let elapsed = started.elapsed();
    shut_down(runtime, None);

    let Ok(outcome) = outcome? else {
        return Err(eyre::eyre!(
            "inspection did not end within {INSPECTION_BOUND:?}"
        ));
    };
    assert!(
        matches!(outcome, Err(PostgresStoreError::ReadDeadlineElapsed { .. })),
        "expected the inspection deadline, got {outcome:?}",
    );
    // The inspection has ended, so any dial it made was already accepted.
    let dialed_after = accepted_at
        .try_recv()
        .map(|at| at.duration_since(started))
        .map_err(|_| eyre::eyre!("the read never dialed the server"))?;
    assert!(
        dialed_after >= held_for,
        "the read dialed before initialization finished: {dialed_after:?}",
    );
    assert!(elapsed >= budget, "returned before its budget: {elapsed:?}");
    // A fresh budget after initialization would end near `held_for + budget`.
    assert!(
        elapsed < budget + Duration::from_millis(500),
        "the read restarted its budget after initialization: {elapsed:?}",
    );
    Ok(())
}

#[test]
fn an_invalid_pool_configuration_outranks_the_deadline() -> eyre::Result<()> {
    let config = pool_config(
        "postgres://postgres@127.0.0.1:1/postgres".to_owned(),
        Duration::ZERO,
    );
    let (runtime, release) = saturated_runtime()?;
    let outcome = runtime.block_on(async {
        tokio::time::timeout(INSPECTION_BOUND, inspect_canonical_store(&config)).await
    });
    shut_down(runtime, Some(release));
    let Ok(outcome) = outcome else {
        return Err(eyre::eyre!(
            "configuration validation waited on the blocking pool"
        ));
    };
    assert!(
        matches!(outcome, Err(PostgresStoreError::Config { .. })),
        "expected a configuration error, got {outcome:?}",
    );
    Ok(())
}

#[test]
fn an_invalid_database_url_outranks_the_deadline_without_leaking_it() -> eyre::Result<()> {
    const PASSWORD: &str = "hunter2-deadline-secret";
    let cases = [
        format!("postgres://zinder:{PASSWORD}@[::1/zinder"),
        format!("postgres://zinder:{PASSWORD}@127.0.0.1:1/zinder?sslmode=bogus"),
        format!("mysql://zinder:{PASSWORD}@127.0.0.1:1/zinder"),
        format!("host=127.0.0.1 password={PASSWORD} sslmode=bogus"),
    ];
    for database_url in cases {
        let config = pool_config(database_url, Duration::from_millis(300));
        let (runtime, release) = saturated_runtime()?;
        let outcome = runtime.block_on(async {
            tokio::time::timeout(INSPECTION_BOUND, inspect_canonical_store(&config)).await
        });
        shut_down(runtime, Some(release));
        let Ok(outcome) = outcome else {
            return Err(eyre::eyre!(
                "database URL validation waited on the blocking pool"
            ));
        };
        let Err(error @ PostgresStoreError::Config { .. }) = outcome else {
            return Err(eyre::eyre!(
                "expected a configuration error for a malformed database URL, got {:?}",
                outcome.map(|_| "an observation")
            ));
        };
        let reported = format!("{error} {error:?}");
        assert!(
            !reported.contains(PASSWORD),
            "the configuration error leaked the database password",
        );
    }
    Ok(())
}
