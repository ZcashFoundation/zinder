//! Inspection on a physical hot standby while WAL replay applies a ledger
//! rewrite the primary committed.
//!
//! A standby applies DDL by replaying the primary's `ACCESS EXCLUSIVE` lock
//! and then its changes, with no statement of its own to resolve names. A
//! read that resolved the ledger's name after replay swapped its storage
//! would see the rewritten rows as written after its snapshot, an empty
//! ledger, and open a fenced store. These cases commit the rewrite on the
//! primary at an exact checkpoint of an inspection running on the standby.
//!
//! The run needs `ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL`, the same
//! database on a disposable physical standby of the primary in
//! `ZINDER_TEST_POSTGRES_DATABASE_URL`, streaming from it with
//! `max_standby_streaming_delay` between [`SHORTEST_CONFLICT_DELAY_MS`] and
//! [`LONGEST_CONFLICT_DELAY_MS`]; one second is recommended. Without the
//! variable the test does nothing, like the other standby tests in this
//! crate, and an empty value fails it. CI starts the standby and runs these
//! tests with `scripts/run-postgres-standby-replay.sh`, which fails without
//! the variable.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use super::*;

const STANDBY_URL: &str = "ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL";

/// Truncates the ledger and writes its unfinished step again into new
/// storage.
///
/// A snapshot taken before the rewrite commits sees none of the new
/// storage's rows, so reading the new storage under the old snapshot would
/// show an empty ledger.
const LEDGER_REWRITE: &str = "BEGIN;
    TRUNCATE @schema@.schema_migrations_v1;
    INSERT INTO @schema@.schema_migrations_v1 (from_schema, to_schema, compat_floor, step_checksum)
        VALUES (1, 2, 1, decode('@checksum@', 'hex'));
    COMMIT;";

/// How many rounds a case may run before one must have exercised it.
///
/// While a case holds inspection open on the standby, replaying other work
/// of the primary can conflict with it, such as pruning catalog rows its
/// snapshot can still see or cleaning a page it keeps pinned. The standby
/// then cancels inspection, a retryable failure, before the rewrite reaches
/// it, and the round proves nothing about the rewrite.
const ROUNDS: usize = 5;

/// The shortest replay conflict delay the standby may wait before it
/// cancels inspection, in milliseconds.
///
/// The case under the lock polls for replay waiting on inspection's lock.
/// A shorter delay, zero included, can cancel inspection before a poll sees
/// the wait, so the case could not tell the lock's fence from another
/// cancellation.
const SHORTEST_CONFLICT_DELAY_MS: i64 = 200;

/// The longest replay conflict delay the standby may wait before it cancels
/// inspection, in milliseconds.
const LONGEST_CONFLICT_DELAY_MS: i64 = 10_000;

/// How long any wait for the standby lasts beyond its conflict delay.
const REPLAY_WAIT: Duration = Duration::from_secs(10);

/// A ledger rewrite the standby replays while inspection holds its
/// snapshot on the standby is never read as an empty ledger.
///
/// Replayed before inspection locks the ledger, the rewrite changes the
/// ledger's storage, so the attempt fails and the retry reads the unfinished
/// step again. Replayed while inspection holds the ledger's lock, the
/// rewrite's lock waits for inspection until the standby cancels it. The
/// first attempt never reads the ledger, so inspection either fails with an
/// error a caller retries or reads the rewritten ledger on its retry.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL and ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL"]
async fn a_ledger_rewrite_replayed_on_a_standby_is_never_read_as_empty() -> eyre::Result<()> {
    let standby_url = match std::env::var(STANDBY_URL) {
        Ok(url) => url,
        Err(std::env::VarError::NotPresent) => return Ok(()),
        Err(error @ std::env::VarError::NotUnicode(_)) => return Err(error.into()),
    };
    eyre::ensure!(
        !standby_url.trim().is_empty(),
        "{STANDBY_URL} is set but empty"
    );
    let admin = database_url()?;
    let schema = format!("zpg_inspect_standby_{}", std::process::id());
    let outcome = async {
        let pair = Pair::connect(&admin, &standby_url).await?;
        pair.replayed(&schema, Moment::BeforeTheLock).await?;
        pair.replayed(&schema, Moment::UnderTheLock).await
    }
    .await;
    reset(&admin, &schema).await?;
    outcome
}

/// A primary and its streaming hot standby.
struct Pair {
    primary: tokio_postgres::Client,
    standby: tokio_postgres::Client,
    standby_url: String,
    /// The standby's `max_standby_streaming_delay`.
    conflict_delay: Duration,
}

impl Pair {
    /// Connects to both servers and checks that the standby is in recovery,
    /// streams from a primary, serves the same database, and cancels a
    /// conflicting query after a delay between
    /// [`SHORTEST_CONFLICT_DELAY_MS`] and [`LONGEST_CONFLICT_DELAY_MS`].
    async fn connect(primary_url: &str, standby_url: &str) -> eyre::Result<Self> {
        let primary = connect(primary_url).await?;
        let standby = connect(standby_url).await?;
        let primary_row = primary
            .query_one("SELECT pg_is_in_recovery(), current_database()::text", &[])
            .await?;
        let standby_row = standby
            .query_one(
                "SELECT pg_is_in_recovery(), current_database()::text, \
                        (SELECT status FROM pg_stat_wal_receiver), \
                        (SELECT setting::int8 FROM pg_settings \
                         WHERE name = 'max_standby_streaming_delay')",
                &[],
            )
            .await?;
        eyre::ensure!(
            !primary_row.try_get::<_, bool>(0)?,
            "the primary is in recovery"
        );
        eyre::ensure!(
            standby_row.try_get::<_, bool>(0)?,
            "{STANDBY_URL} is not a standby in recovery"
        );
        eyre::ensure!(
            primary_row.try_get::<_, String>(1)? == standby_row.try_get::<_, String>(1)?,
            "the standby serves another database"
        );
        eyre::ensure!(
            standby_row.try_get::<_, Option<String>>(2)?.as_deref() == Some("streaming"),
            "the standby is not streaming from a primary"
        );
        let delay_ms: i64 = standby_row.try_get(3)?;
        eyre::ensure!(
            (SHORTEST_CONFLICT_DELAY_MS..=LONGEST_CONFLICT_DELAY_MS).contains(&delay_ms),
            "the standby's max_standby_streaming_delay is {delay_ms} ms; set it between \
             {SHORTEST_CONFLICT_DELAY_MS} and {LONGEST_CONFLICT_DELAY_MS} ms, 1s recommended, \
             so replay waits for inspection's lock long enough to observe and then cancels it"
        );
        Ok(Self {
            primary,
            standby,
            standby_url: standby_url.to_owned(),
            conflict_delay: Duration::from_millis(delay_ms.cast_unsigned()),
        })
    }

    /// Provisions the fenced store on the primary and waits until the
    /// standby replays it.
    async fn provision(&self, schema: &str) -> eyre::Result<()> {
        reset(&database_url()?, schema).await?;
        self.primary
            .batch_execute(&render(&format!("{OWNER_TABLES} {FENCED_STORE}"), schema))
            .await?;
        let provisioned = flush_lsn(&self.primary).await?;
        wait_for_replay(&self.standby, &provisioned, REPLAY_WAIT).await
    }

    /// Commits the ledger rewrite on the primary and returns the WAL position
    /// that holds its commit.
    async fn rewrite_ledger(&self, schema: &str) -> eyre::Result<String> {
        self.primary
            .batch_execute(&render(LEDGER_REWRITE, schema))
            .await?;
        flush_lsn(&self.primary).await
    }

    /// Runs rounds of `moment` until one exercises it.
    async fn replayed(&self, schema: &str, moment: Moment) -> eyre::Result<()> {
        for round in 1..=ROUNDS {
            if self.round(schema, moment, round).await? {
                return Ok(());
            }
        }
        Err(eyre::eyre!(
            "{}: the standby cancelled inspection for another conflict in each of \
             {ROUNDS} rounds",
            moment.name()
        ))
    }

    /// Runs one round of `moment` and returns whether it exercised it, or
    /// `false` when the standby cancelled inspection for a conflict that
    /// came before the rewrite.
    async fn round(&self, schema: &str, moment: Moment, round: usize) -> eyre::Result<bool> {
        self.provision(schema).await?;
        let conflicts_before = Conflicts::read(&self.standby).await?;
        let (action, fence) = self.rewrite_action(schema, moment)?;
        let hooked = self.inspect(schema, moment.checkpoint(), action).await?;
        let fence = fence
            .lock()
            .take()
            .ok_or_else(|| eyre::eyre!("the {} checkpoint never ran", moment.checkpoint()))??;
        let case = format!("{}, round {round}", moment.name());
        self.record(&case, &fence, &hooked.observation).await?;
        let cancelled_earlier = |now: &Conflicts| {
            now.lock > conflicts_before.lock || now.other > conflicts_before.other
        };
        match (moment, hooked.observation) {
            // The retry read the rewritten ledger.
            (Moment::BeforeTheLock, Ok(observation)) => {
                assert_eq!(observation, fenced()?, "{case}: {fence:?}");
                assert_eq!(hooked.attempts, 2, "{case}: {fence:?}");
                Ok(true)
            }
            (Moment::BeforeTheLock, Err(error)) if is_retryable(&error) => {
                wait_for_cancellation(&self.standby, cancelled_earlier).await?;
                Ok(false)
            }
            // Replay waited for inspection's lock until the standby cancelled
            // inspection. The hook waits for replay to pass the rewrite
            // before the first attempt reads the ledger, so that attempt
            // never reads it: inspection failed, or a statement received the
            // cancellation's SQLSTATE 40001 and the retry read the rewritten
            // ledger.
            (Moment::UnderTheLock, observation) if fence.waited_for_lock => {
                match observation {
                    Ok(observation) => {
                        assert_eq!(observation, fenced()?, "{case}: {fence:?}");
                        assert_eq!(hooked.attempts, 2, "{case}: {fence:?}");
                    }
                    Err(error) => assert!(is_retryable(&error), "{case}: {error:?} {fence:?}"),
                }
                wait_for_cancellation(&self.standby, |now| now.lock > conflicts_before.lock)
                    .await?;
                // A fresh inspection reads the rewritten ledger, which keeps
                // the unfinished step.
                let fresh =
                    inspect_on(&self.standby_url, schema, "none", Arc::new(no_action)).await?;
                assert_eq!(fresh.observation?, fenced()?, "{case}: fresh inspection");
                assert_eq!(fresh.attempts, 1, "{case}: fresh inspection");
                Ok(true)
            }
            // Replay passed the rewrite without waiting, which only an earlier
            // cancellation that released inspection's lock explains.
            (Moment::UnderTheLock, Err(error)) if is_retryable(&error) => {
                wait_for_cancellation(&self.standby, |now| now.other > conflicts_before.other)
                    .await?;
                Ok(false)
            }
            (_, observation) => Err(eyre::eyre!(
                "{case}: replay passed the rewrite without a fence: {observation:?} {fence:?}"
            )),
        }
    }

    /// The hook action that commits the rewrite at `moment`, waits until
    /// the standby replays it, and records the [`Fence`] it saw.
    fn rewrite_action(
        &self,
        schema: &str,
        moment: Moment,
    ) -> eyre::Result<(Action, RecordedFence)> {
        let fence: RecordedFence = Arc::default();
        let action: Action = {
            let (fence, schema) = (Arc::clone(&fence), schema.to_owned());
            let standby_url = self.standby_url.clone();
            let primary_url = database_url()?;
            let bound = self.conflict_delay.saturating_add(REPLAY_WAIT);
            Arc::new(move || {
                let (fence, schema) = (Arc::clone(&fence), schema.clone());
                let (standby_url, primary_url) = (standby_url.clone(), primary_url.clone());
                Box::pin(async move {
                    let replayed = async {
                        let pair = Self::connect(&primary_url, &standby_url).await?;
                        let before = replay_lsn(&pair.standby).await?;
                        let target = pair.rewrite_ledger(&schema).await?;
                        let waited_for_lock = match moment {
                            Moment::BeforeTheLock => false,
                            Moment::UnderTheLock => {
                                wait_for_lock_conflict(&pair.standby, &schema, &target, bound)
                                    .await?
                            }
                        };
                        wait_for_replay(&pair.standby, &target, bound).await?;
                        let after = replay_lsn(&pair.standby).await?;
                        Ok(Fence {
                            before,
                            target,
                            after,
                            waited_for_lock,
                        })
                    };
                    *fence.lock() = Some(replayed.await);
                })
            })
        };
        Ok((action, fence))
    }

    /// Inspects `schema` on the standby, running `action` the first time
    /// inspection reaches `trigger`.
    async fn inspect(
        &self,
        schema: &str,
        trigger: &'static str,
        action: Action,
    ) -> eyre::Result<Hooked> {
        inspect_on(&self.standby_url, schema, trigger, action).await
    }

    /// Leaves what a case saw in the standby's server log, for a run's
    /// diagnosis: the WAL positions around the rewrite and the outcome, with
    /// its SQLSTATE when inspection failed.
    async fn record(
        &self,
        case: &str,
        fence: &Fence,
        observation: &Result<StoreObservation, PostgresStoreError>,
    ) -> eyre::Result<()> {
        let outcome = match observation {
            Ok(observation) if observation == &fenced()? => "fenced observation".to_owned(),
            Ok(_) => "unexpected observation".to_owned(),
            Err(PostgresStoreError::SerializationFailure { .. }) => {
                "serialization failure (SQLSTATE 40001)".to_owned()
            }
            Err(PostgresStoreError::Sql { code, .. }) => {
                format!("sql error (SQLSTATE {})", code.as_deref().unwrap_or("none"))
            }
            Err(error) if error.is_connection_failure() => "connection failure".to_owned(),
            Err(_) => "other error".to_owned(),
        };
        let message = format!(
            "zinder inspection standby replay: {case}: replay {} before, rewrite at {}, \
             replay {} after, waited for the ledger lock: {}: {outcome}",
            fence.before, fence.target, fence.after, fence.waited_for_lock
        );
        self.standby
            .batch_execute(&format!(
                "DO $log$ BEGIN RAISE LOG '%', $msg${message}$msg$; END $log$"
            ))
            .await?;
        Ok(())
    }
}

/// When the rewrite commits on the primary, relative to inspection's
/// ledger lock on the standby.
#[derive(Clone, Copy)]
enum Moment {
    /// After the attempt's snapshot, and replayed before the lock.
    BeforeTheLock,
    /// While inspection holds the lock, before it reads the ledger.
    UnderTheLock,
}

impl Moment {
    const fn checkpoint(self) -> &'static str {
        match self {
            Self::BeforeTheLock => "snapshot",
            Self::UnderTheLock => "schema_migrations_v1",
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::BeforeTheLock => "replayed before the lock",
            Self::UnderTheLock => "replayed under the lock",
        }
    }
}

/// The WAL positions around one rewrite.
///
/// They are the standby's replay position before the rewrite, the primary's
/// WAL position after its commit, and the standby's replay position once
/// the case let replay pass it, with whether replay waited for inspection's
/// lock with the rewrite still ahead of it.
#[derive(Debug)]
struct Fence {
    before: String,
    target: String,
    after: String,
    waited_for_lock: bool,
}

/// The fence a hook action recorded, once it ran.
type RecordedFence = Arc<Mutex<Option<eyre::Result<Fence>>>>;

type Action = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

fn no_action() -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async {})
}

/// Inspects `schema` at `url`, running `action` the first time inspection
/// reaches `trigger`, and counts the attempts inspection began.
async fn inspect_on(
    url: &str,
    schema: &str,
    trigger: &'static str,
    action: Action,
) -> eyre::Result<Hooked> {
    let reached: Arc<Mutex<HashMap<&'static str, usize>>> = Arc::default();
    let hook: CheckpointHook = {
        let reached = Arc::clone(&reached);
        Arc::new(move |label| {
            let occurrence = {
                let mut reached = reached.lock();
                let count = reached.entry(label).or_default();
                *count += 1;
                let occurrence = *count;
                drop(reached);
                occurrence
            };
            if label == trigger && occurrence == 1 {
                action()
            } else {
                no_action()
            }
        })
    };
    let mut config = pool_config(url, schema);
    // The budget covers the conflict delay the hook waits through.
    config.statement_timeout = Duration::from_secs(30);
    let observation = tokio::time::timeout(Duration::from_secs(60), inspect_hooked(config, hook))
        .await
        .map_err(|_| eyre::eyre!("inspection on the standby did not finish"))??;
    let attempts = reached.lock().get("attempt").copied().unwrap_or_default();
    Ok(Hooked {
        observation,
        ran: Vec::new(),
        attempts,
    })
}

async fn connect(url: &str) -> eyre::Result<tokio_postgres::Client> {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

async fn flush_lsn(primary: &tokio_postgres::Client) -> eyre::Result<String> {
    Ok(primary
        .query_one("SELECT pg_current_wal_flush_lsn()::text", &[])
        .await?
        .try_get(0)?)
}

async fn replay_lsn(standby: &tokio_postgres::Client) -> eyre::Result<String> {
    Ok(standby
        .query_one("SELECT pg_last_wal_replay_lsn()::text", &[])
        .await?
        .try_get(0)?)
}

async fn replayed(standby: &tokio_postgres::Client, lsn: &str) -> eyre::Result<bool> {
    Ok(standby
        .query_one(
            "SELECT pg_last_wal_replay_lsn() >= $1::text::pg_lsn",
            &[&lsn],
        )
        .await?
        .try_get(0)?)
}

async fn wait_for_replay(
    standby: &tokio_postgres::Client,
    lsn: &str,
    bound: Duration,
) -> eyre::Result<()> {
    tokio::time::timeout(bound, async {
        while !replayed(standby, lsn).await? {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<(), eyre::Report>(())
    })
    .await
    .map_err(|_| eyre::eyre!("the standby did not replay {lsn}"))?
}

/// Waits for the fence inspection's own ledger lock holds on replay.
///
/// Returns `true` once the standby's startup process waits for the
/// ledger's `ACCESS EXCLUSIVE` lock with replay still short of `lsn`, and
/// `false` when replay passes `lsn` without that wait.
async fn wait_for_lock_conflict(
    standby: &tokio_postgres::Client,
    schema: &str,
    lsn: &str,
    bound: Duration,
) -> eyre::Result<bool> {
    let ledger = format!("{schema}.schema_migrations_v1");
    tokio::time::timeout(bound, async {
        loop {
            let row = standby
                .query_one(
                    "SELECT pg_last_wal_replay_lsn() < $1::text::pg_lsn, \
                            EXISTS (SELECT 1 FROM pg_locks l \
                                    JOIN pg_stat_activity a ON a.pid = l.pid \
                                    WHERE a.backend_type = 'startup' AND NOT l.granted \
                                      AND l.locktype = 'relation' \
                                      AND l.mode = 'AccessExclusiveLock' \
                                      AND l.relation = to_regclass($2))",
                    &[&lsn, &ledger],
                )
                .await?;
            let behind: bool = row.try_get(0)?;
            let waiting: bool = row.try_get(1)?;
            if !behind {
                return Ok(false);
            }
            if waiting {
                return Ok(true);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| eyre::eyre!("replay never waited for inspection's ledger lock"))?
}

/// A failure a caller retries with a fresh inspection.
fn is_retryable(error: &PostgresStoreError) -> bool {
    matches!(error, PostgresStoreError::SerializationFailure { .. })
        || error.is_connection_failure()
}

/// The standby's counts of queries it cancelled in the current database.
///
/// `lock` counts those replay cancelled for a lock they held, and `other`
/// every other recovery conflict: rows their snapshot could still see, a
/// buffer they kept pinned, a dropped tablespace, or a buffer pin deadlock.
struct Conflicts {
    lock: i64,
    other: i64,
}

impl Conflicts {
    async fn read(standby: &tokio_postgres::Client) -> eyre::Result<Self> {
        let row = standby
            .query_one(
                "SELECT confl_lock, \
                        confl_snapshot + confl_bufferpin + confl_tablespace + confl_deadlock \
                 FROM pg_stat_database_conflicts WHERE datname = current_database()",
                &[],
            )
            .await?;
        Ok(Self {
            lock: row.try_get(0)?,
            other: row.try_get(1)?,
        })
    }
}

/// Waits until the standby's conflict counts show a cancellation `counted`
/// accepts. A cancelled backend reports its statistics as it exits.
async fn wait_for_cancellation(
    standby: &tokio_postgres::Client,
    counted: impl Fn(&Conflicts) -> bool + Sync,
) -> eyre::Result<()> {
    tokio::time::timeout(REPLAY_WAIT, async {
        while !counted(&Conflicts::read(standby).await?) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok::<(), eyre::Report>(())
    })
    .await
    .map_err(|_| eyre::eyre!("the standby never counted a cancellation of inspection"))?
}
