//! Changes another connection commits at an exact point inside one
//! inspection attempt.
//!
//! A [`CHECKPOINT`] hook runs the change to completion between two
//! inspection statements, so each case is deterministic. Every case checks
//! that the observation is the one a single snapshot gives, never rows of one
//! table or column read in place of another's.

use std::collections::HashMap;
use std::num::NonZeroU16;
use std::sync::Arc;

use parking_lot::Mutex;
use secrecy::SecretString;
use tokio_postgres::NoTls;
use zinder_core::Network;
use zinder_store::schema_admission::{
    JournalState, MigrationJournal, RebuildState, SchemaVersion, StoreContents, StoreHeader,
    StoreIdentity, StoreObservation,
};

use super::{CHECKPOINT, CheckpointHook, inspect_canonical_store_with_pool};
use crate::PostgresStoreError;
use crate::connection::{PostgresClientPool, PostgresPoolConfig};

const CHECKSUM_HEX: &str = "0707070707070707070707070707070707070707070707070707070707070707";

/// The owner's header table and ledger in `@schema@`.
const OWNER_TABLES: &str = "CREATE SCHEMA @schema@;
    CREATE TABLE @schema@.store_header (
        id SMALLINT, identity TEXT, network TEXT, schema_version INT4, compat_floor INT4
    );
    CREATE TABLE @schema@.schema_migrations (
        from_schema INT4, to_schema INT4, compat_floor INT4, step_checksum BYTEA,
        step_compatibility TEXT DEFAULT 'blocking',
        completed_units INT8, total_units INT8, finished_at TIMESTAMPTZ
    );";

/// A canonical Regtest store at schema 1 whose ledger holds the unfinished
/// step from 1 to 2, which fences every open.
const FENCED_STORE: &str = "INSERT INTO @schema@.store_header
        VALUES (1, 'canonical', '@regtest@', 1, 1);
    INSERT INTO @schema@.schema_migrations (from_schema, to_schema, compat_floor, step_checksum)
        VALUES (1, 2, 1, decode('@checksum@', 'hex'));";

/// Moves the store aside as `@schema@_held` and gives its name to
/// `@schema@_decoy`, which existed before the snapshot.
const SWAP_IN_DECOY: &str = "ALTER SCHEMA @schema@ RENAME TO @schema@_held;
    ALTER SCHEMA @schema@_decoy RENAME TO @schema@;";

/// Puts the schema a change moved aside as `@schema@_held` back under its
/// name.
const RESTORE_SCHEMA: &str =
    "DROP SCHEMA @schema@ CASCADE; ALTER SCHEMA @schema@_held RENAME TO @schema@;";

pub(super) fn database_url() -> eyre::Result<String> {
    Ok(std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?)
}

pub(super) fn regtest() -> &'static str {
    zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest)
}

/// Fills a fixture's placeholders. A role a case creates has its schema's
/// name, so `@role@` names it.
fn render(sql: &str, schema: &str) -> String {
    sql.replace("@owner@", OWNER_TABLES)
        .replace("@role@", schema)
        .replace("@schema@", schema)
        .replace("@regtest@", regtest())
        .replace("@checksum@", CHECKSUM_HEX)
}

pub(super) async fn execute(url: &str, sql: &str) -> eyre::Result<()> {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await?;
    let driver = tokio::spawn(connection);
    let executed = client.batch_execute(sql).await;
    drop(client);
    driver.await??;
    Ok(executed?)
}

fn canonical(schema: u16, floor: u16) -> eyre::Result<StoreHeader> {
    StoreHeader::new(
        StoreIdentity::Canonical,
        Network::ZcashRegtest,
        SchemaVersion::new(schema).ok_or_else(|| eyre::eyre!("schema 0"))?,
        SchemaVersion::new(floor).ok_or_else(|| eyre::eyre!("floor 0"))?,
    )
    .ok_or_else(|| eyre::eyre!("invalid header"))
}

fn header_with(header: StoreHeader, journal: JournalState) -> StoreObservation {
    StoreObservation::new(StoreContents::Header(header))
        .with_journal(journal)
        .with_rebuild(RebuildState::Absent)
}

fn fenced() -> eyre::Result<StoreObservation> {
    let version = |number| SchemaVersion::new(number).ok_or_else(|| eyre::eyre!("schema 0"));
    let step = MigrationJournal::new(version(1)?, version(2)?, version(1)?, [7; 32])
        .ok_or_else(|| eyre::eyre!("invalid step"))?;
    Ok(header_with(canonical(1, 1)?, JournalState::Recorded(step)))
}

/// One change the hook commits at the `occurrence`-th time inspection
/// reaches `checkpoint`, counting retries.
pub(super) struct Change {
    pub(super) checkpoint: &'static str,
    pub(super) occurrence: usize,
    pub(super) sql: &'static str,
}

/// What one hooked inspection returned, the changes that ran, and how many
/// attempts it made.
struct Hooked {
    observation: Result<StoreObservation, PostgresStoreError>,
    ran: Vec<String>,
    attempts: usize,
}

/// Inspects `schema` as the role in `url`, committing each change as the
/// superuser at its checkpoint, and reports the observation and the changes
/// that ran.
async fn inspect_with(
    url: &str,
    schema: &str,
    changes: &'static [Change],
) -> eyre::Result<(Result<StoreObservation, PostgresStoreError>, Vec<String>)> {
    let hooked = inspect_counting(pool_config(url, schema), schema, changes).await?;
    Ok((hooked.observation, hooked.ran))
}

/// Inspects with `config`, committing each change on the primary in
/// `ZINDER_TEST_POSTGRES_DATABASE_URL` at its checkpoint, and counts the
/// attempts inspection began.
async fn inspect_counting(
    config: PostgresPoolConfig,
    schema: &str,
    changes: &'static [Change],
) -> eyre::Result<Hooked> {
    let pool = PostgresClientPool::new(config)?;
    inspect_counting_on(&pool, schema, changes).await
}

/// Inspects through `pool`, as [`inspect_counting`] does, and leaves the
/// pool's connection open for the caller.
async fn inspect_counting_on(
    pool: &PostgresClientPool,
    schema: &str,
    changes: &'static [Change],
) -> eyre::Result<Hooked> {
    let rendered = schema.to_owned();
    let (hook, ran, reached) = counting_change_hook(changes, move |sql| render(sql, &rendered))?;
    let observation = CHECKPOINT
        .scope(hook, inspect_canonical_store_with_pool(pool))
        .await;
    let ran = ran.lock().clone();
    let attempts = reached.lock().get("attempt").copied().unwrap_or_default();
    Ok(Hooked {
        observation,
        ran,
        attempts,
    })
}

/// How many times inspection reached each checkpoint, counting retries.
type Reached = Arc<Mutex<HashMap<&'static str, usize>>>;

/// The changes that ran, as `checkpoint#occurrence`.
type Ran = Arc<Mutex<Vec<String>>>;

/// A hook that commits each change, as `render` gives its SQL, as the
/// superuser at the `occurrence`-th time inspection reaches its checkpoint,
/// counting retries, and the record of the changes that ran.
pub(super) fn change_hook(
    changes: &'static [Change],
    render: impl Fn(&str) -> String + Send + Sync + 'static,
) -> eyre::Result<(CheckpointHook, Ran)> {
    let (hook, ran, _) = counting_change_hook(changes, render)?;
    Ok((hook, ran))
}

/// [`change_hook`], with how many times inspection reached each checkpoint.
fn counting_change_hook(
    changes: &'static [Change],
    render: impl Fn(&str) -> String + Send + Sync + 'static,
) -> eyre::Result<(CheckpointHook, Ran, Reached)> {
    let admin = database_url()?;
    let reached: Reached = Arc::default();
    let ran: Ran = Arc::default();
    let hook: CheckpointHook = {
        let (reached, ran) = (Arc::clone(&reached), Arc::clone(&ran));
        Arc::new(move |label| {
            let occurrence = {
                let mut reached = reached.lock();
                let count = reached.entry(label).or_default();
                *count += 1;
                let occurrence = *count;
                drop(reached);
                occurrence
            };
            let due = changes
                .iter()
                .find(|change| change.checkpoint == label && change.occurrence == occurrence);
            let sql = due.map(|change| render(change.sql));
            let (admin, ran) = (admin.clone(), Arc::clone(&ran));
            Box::pin(async move {
                if let Some(sql) = sql {
                    let outcome = execute(&admin, &sql).await;
                    ran.lock().push(match outcome {
                        Ok(()) => format!("{label}#{occurrence}"),
                        Err(error) => format!("{label}#{occurrence} failed: {error:#}"),
                    });
                }
            })
        })
    };
    Ok((hook, ran, reached))
}

fn pool_config(url: &str, schema: &str) -> PostgresPoolConfig {
    let mut config = PostgresPoolConfig::new(SecretString::from(url.to_owned()), schema);
    config.max_connections = NonZeroU16::MIN;
    config
}

/// Inspects with `hook` at every checkpoint.
async fn inspect_hooked(
    config: PostgresPoolConfig,
    hook: CheckpointHook,
) -> eyre::Result<Result<StoreObservation, PostgresStoreError>> {
    let pool = PostgresClientPool::new(config)?;
    Ok(CHECKPOINT
        .scope(hook, inspect_canonical_store_with_pool(&pool))
        .await)
}

/// The changes every case expects to have run, in order.
pub(super) fn labels(changes: &[Change]) -> Vec<String> {
    changes
        .iter()
        .map(|change| format!("{}#{}", change.checkpoint, change.occurrence))
        .collect()
}

async fn reset(admin: &str, schema: &str) -> eyre::Result<()> {
    execute(
        admin,
        &render(
            "DROP SCHEMA IF EXISTS @schema@ CASCADE; DROP SCHEMA IF EXISTS @schema@_held CASCADE;
             DROP SCHEMA IF EXISTS @schema@_decoy CASCADE;",
            schema,
        ),
    )
    .await
}

/// Each column swap is metadata only: the table keeps its OID and storage,
/// and the rows a pre-swap snapshot sees hold other values under the swapped
/// names.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_column_swapped_after_the_snapshot_is_never_read_in_its_place() -> eyre::Result<()> {
    static HEADER_SWAP: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 1,
        sql: "ALTER TABLE @schema@.store_header RENAME identity TO identity_old;
              ALTER TABLE @schema@.store_header RENAME identity_spare TO identity;
              UPDATE @schema@.store_header SET identity = 'canonical';",
    }];
    static LEDGER_SWAP: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 1,
        sql: "ALTER TABLE @schema@.schema_migrations RENAME finished_at TO finished_old;
              ALTER TABLE @schema@.schema_migrations RENAME finished_spare TO finished_at;
              UPDATE @schema@.schema_migrations SET finished_at = NULL;",
    }];
    static TYPE_SWAP: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 1,
        sql: "CREATE DOMAIN @schema@.label AS TEXT;
              ALTER TABLE @schema@.store_header ALTER COLUMN identity TYPE @schema@.label;",
    }];
    let cases: [(&str, &str, &'static [Change], StoreObservation); 3] = [
        (
            // The snapshot's rows hold an unknown identity in the spare
            // column; the swap names it `identity` and the update, which the
            // snapshot cannot see, makes it canonical.
            "header column swap",
            "ALTER TABLE @schema@.store_header ADD COLUMN identity_spare TEXT;
             INSERT INTO @schema@.store_header
                 VALUES (1, 'canonical', '@regtest@', 1, 1, 'unknown');",
            &HEADER_SWAP,
            header_with(canonical(1, 1)?, JournalState::Absent),
        ),
        (
            // The snapshot's unfinished step has a finish time in the spare
            // column, which would end the history past the header's schema.
            "ledger column swap",
            "ALTER TABLE @schema@.schema_migrations ADD COLUMN finished_spare TIMESTAMPTZ;
             INSERT INTO @schema@.store_header VALUES (1, 'canonical', '@regtest@', 1, 1);
             INSERT INTO @schema@.schema_migrations
                 (from_schema, to_schema, compat_floor, step_checksum, finished_spare)
                 VALUES (1, 2, 1, decode('@checksum@', 'hex'), now());",
            &LEDGER_SWAP,
            fenced()?,
        ),
        (
            // A domain without constraints needs no rewrite, so the table
            // keeps its storage while `identity` stops being `text`.
            "header column type change",
            "INSERT INTO @schema@.store_header VALUES (1, 'canonical', '@regtest@', 1, 1);",
            &TYPE_SWAP,
            StoreObservation::new(StoreContents::Unrecognized),
        ),
    ];
    let admin = database_url()?;
    let schema = format!("zpg_inspect_columns_{}", std::process::id());
    for (case, fixture, changes, expected) in cases {
        reset(&admin, &schema).await?;
        execute(
            &admin,
            &render(&format!("{OWNER_TABLES} {fixture}"), &schema),
        )
        .await?;
        let outcome = inspect_with(&admin, &schema, changes).await;
        reset(&admin, &schema).await?;
        let (observation, ran) = outcome?;
        assert_eq!(observation?, expected, "{case}");
        assert_eq!(ran, labels(changes), "{case}");
    }
    Ok(())
}

/// An index created after the snapshot fails the attempt, and the retry
/// reads the same unfinished step.
///
/// `CREATE INDEX` takes a `SHARE` lock, which does not conflict with the
/// `ACCESS SHARE` lock inspection takes, and keeps the table's storage and
/// columns. Planning a read of the table locks the new index, which the
/// snapshot's catalogs do not list, so the lock proof fails and the retry
/// takes a snapshot that lists it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_index_created_after_the_snapshot_is_read_again() -> eyre::Result<()> {
    static HEADER_INDEX: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 1,
        sql: "CREATE INDEX store_header_late ON @schema@.store_header (id);",
    }];
    static LEDGER_INDEX: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 1,
        sql: "CREATE INDEX schema_migrations_late ON @schema@.schema_migrations (to_schema);",
    }];
    let cases: [(&str, &'static [Change]); 2] = [
        ("header index", &HEADER_INDEX),
        ("ledger index", &LEDGER_INDEX),
    ];
    let admin = database_url()?;
    let schema = format!("zpg_inspect_index_{}", std::process::id());
    for (case, changes) in cases {
        reset(&admin, &schema).await?;
        execute(
            &admin,
            &render(&format!("{OWNER_TABLES} {FENCED_STORE}"), &schema),
        )
        .await?;
        let outcome = inspect_counting(pool_config(&admin, &schema), &schema, changes).await;
        reset(&admin, &schema).await?;
        let hooked = outcome?;
        assert_eq!(hooked.ran, labels(changes), "{case}");
        assert_eq!(hooked.attempts, 2, "{case}");
        assert_eq!(hooked.observation?, fenced()?, "{case}");
    }
    Ok(())
}

/// A schema renamed between a table's checks and its read is never read.
///
/// The read names its table by schema, and `ALTER SCHEMA ... RENAME` takes no
/// lock on the tables inspection holds, so the name can lead elsewhere
/// between the checks and the read, and back again before the next attempt.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_schema_replaced_before_a_read_is_never_read_in_its_place() -> eyre::Result<()> {
    static EMPTY_HEADER: [Change; 2] = [
        Change {
            checkpoint: "store_header",
            occurrence: 1,
            sql: "ALTER SCHEMA @schema@ RENAME TO @schema@_held;
                  CREATE SCHEMA @schema@;
                  CREATE TABLE @schema@.store_header (
                      id SMALLINT, identity TEXT, network TEXT,
                      schema_version INT4, compat_floor INT4
                  );",
        },
        Change {
            checkpoint: "attempt",
            occurrence: 2,
            sql: RESTORE_SCHEMA,
        },
    ];
    static EMPTY_LEDGER: [Change; 2] = [
        Change {
            checkpoint: "schema_migrations",
            occurrence: 1,
            sql: "ALTER SCHEMA @schema@ RENAME TO @schema@_held; @owner@
                  INSERT INTO @schema@.store_header
                      VALUES (1, 'canonical', '@regtest@', 1, 1);",
        },
        Change {
            checkpoint: "attempt",
            occurrence: 2,
            sql: RESTORE_SCHEMA,
        },
    ];
    static NEWER_STORE: [Change; 1] = [Change {
        checkpoint: "schema_migrations",
        occurrence: 1,
        sql: "ALTER SCHEMA @schema@ RENAME TO @schema@_held; @owner@
              INSERT INTO @schema@.store_header VALUES (1, 'canonical', '@regtest@', 2, 1);",
    }];
    let cases: [(&str, &'static [Change], StoreObservation); 3] = [
        // An empty header table read in place of the header would report a
        // missing header; the original schema is back before the retry.
        ("empty header", &EMPTY_HEADER, fenced()?),
        // An empty ledger read in place of the unfinished step would open
        // the fenced store.
        ("empty ledger", &EMPTY_LEDGER, fenced()?),
        // The retry reads the replacement alone, never its ledger beside the
        // first attempt's header.
        (
            "newer store",
            &NEWER_STORE,
            header_with(canonical(2, 1)?, JournalState::Absent),
        ),
    ];
    let admin = database_url()?;
    let schema = format!("zpg_inspect_replace_{}", std::process::id());
    for (case, changes, expected) in cases {
        reset(&admin, &schema).await?;
        execute(
            &admin,
            &render(&format!("{OWNER_TABLES} {FENCED_STORE}"), &schema),
        )
        .await?;
        let outcome = inspect_with(&admin, &schema, changes).await;
        reset(&admin, &schema).await?;
        let (observation, ran) = outcome?;
        assert_eq!(observation?, expected, "{case}");
        assert_eq!(ran, labels(changes), "{case}");
    }
    Ok(())
}

/// A schema the snapshot lists but the current catalog no longer has under
/// its name is a change, never a denied grant or a missing table.
///
/// A role granted only what inspection reads finds no grant to check on a
/// dropped schema. A superuser's `has_schema_privilege` holds even then, so
/// it reaches the header lock, which finds no schema under the name; a
/// renamed schema keeps its OID and its grant and fails the same way.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_schema_gone_after_the_snapshot_is_read_again_as_empty() -> eyre::Result<()> {
    static DROPPED: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 1,
        sql: "DROP SCHEMA @schema@ CASCADE;",
    }];
    static RENAMED: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 1,
        sql: "ALTER SCHEMA @schema@ RENAME TO @schema@_held;",
    }];
    let admin = database_url()?;
    let schema = format!("zpg_inspect_gone_{}", std::process::id());
    let role = format!("zpg_inspect_gone_{}", std::process::id());
    let granted = create_role(&admin, &role).await?;
    let cases: [(&str, &'static [Change]); 2] = [("dropped", &DROPPED), ("renamed", &RENAMED)];
    let mut outcome = Ok(());
    'cases: for (case, changes) in cases {
        for (inspector, url) in [("superuser", &admin), ("granted role", &granted)] {
            let run = async {
                reset(&admin, &schema).await?;
                execute(
                    &admin,
                    &render(
                        &format!(
                            "{OWNER_TABLES} {FENCED_STORE}
                             GRANT USAGE ON SCHEMA @schema@ TO {role};
                             GRANT SELECT ON ALL TABLES IN SCHEMA @schema@ TO {role};"
                        ),
                        &schema,
                    ),
                )
                .await?;
                let (observation, ran) = inspect_with(url, &schema, changes).await?;
                assert_eq!(
                    observation?,
                    StoreObservation::new(StoreContents::Empty),
                    "{case} as {inspector}"
                );
                assert_eq!(ran, labels(changes), "{case} as {inspector}");
                Ok::<_, eyre::Report>(())
            };
            outcome = run.await;
            if outcome.is_err() {
                break 'cases;
            }
        }
    }
    reset(&admin, &schema).await?;
    execute(&admin, &format!("DROP ROLE IF EXISTS {role}")).await?;
    outcome
}

/// Creates a login role without any grant, and returns its URL.
pub(super) async fn create_role(admin: &str, role: &str) -> eyre::Result<String> {
    let (url_scheme, rest) = admin
        .split_once("://")
        .ok_or_else(|| eyre::eyre!("database URL without a scheme"))?;
    let (_, host) = rest
        .rsplit_once('@')
        .ok_or_else(|| eyre::eyre!("database URL without credentials"))?;
    execute(
        admin,
        &format!(
            "DROP ROLE IF EXISTS {role}; CREATE ROLE {role} LOGIN PASSWORD 'inspect' NOSUPERUSER;"
        ),
    )
    .await?;
    Ok(format!("{url_scheme}://{role}:inspect@{host}"))
}

/// The server's `server_version_num`.
pub(super) async fn server_version(url: &str) -> eyre::Result<i32> {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await?;
    let driver = tokio::spawn(connection);
    let row = client
        .query_one("SELECT current_setting('server_version_num')::int4", &[])
        .await;
    drop(client);
    driver.await??;
    Ok(row?.try_get(0)?)
}

/// A column named `b`, the alias inspection gives each table it reads,
/// changes no observation.
///
/// PostgreSQL resolves a bare `b` to such a column before the table alias,
/// so a lock check or empty check that named the table's row as `b` would
/// see the column's type and read every attempt as a change. The fenced
/// store passes both tables' lock checks, and the empty tables pass the
/// header's empty check.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_column_named_like_the_read_alias_changes_no_observation() -> eyre::Result<()> {
    const ALIAS_COLUMNS: &str = "ALTER TABLE @schema@.store_header ADD COLUMN b TEXT;
        ALTER TABLE @schema@.schema_migrations ADD COLUMN b TEXT;";
    let admin = database_url()?;
    let schema = format!("zpg_inspect_alias_{}", std::process::id());
    let mut failures = Vec::new();
    for (case, rows) in [("fenced store", FENCED_STORE), ("empty tables", "")] {
        reset(&admin, &schema).await?;
        let outcome = async {
            execute(&admin, &render(&format!("{OWNER_TABLES} {rows}"), &schema)).await?;
            let (without, _) = inspect_with(&admin, &schema, &[]).await?;
            execute(&admin, &render(ALIAS_COLUMNS, &schema)).await?;
            let (with, _) = inspect_with(&admin, &schema, &[]).await?;
            Ok::<_, eyre::Report>((without?, with))
        }
        .await;
        reset(&admin, &schema).await?;
        let (without, with) = outcome?;
        if !matches!(&with, Ok(with) if *with == without) {
            failures.push(format!("{case}: inspected {with:?}, expected {without:?}"));
        }
        if case == "fenced store" {
            assert_eq!(without, fenced()?, "{case}");
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
    Ok(())
}

/// A required column that PostgreSQL 18 computes on read is never read.
///
/// `SET EXPRESSION AS` on a virtual column keeps the table's storage and its
/// columns' names, numbers, and types, so no lock check can see it, and a
/// read after it evaluates the new expression over the snapshot's rows.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_virtual_column_whose_expression_changes_is_never_read() -> eyre::Result<()> {
    static HEADER_EXPRESSION: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 1,
        sql: "ALTER TABLE @schema@.store_header ALTER COLUMN identity SET EXPRESSION AS ('canonical');",
    }];
    static LEDGER_EXPRESSION: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 1,
        sql: "ALTER TABLE @schema@.schema_migrations
                  ALTER COLUMN finished_at SET EXPRESSION AS (to_timestamp(0));",
    }];
    let admin = database_url()?;
    if server_version(&admin).await? < 180_000 {
        // Earlier releases have no virtual generated columns.
        return Ok(());
    }
    let cases: [(&str, &str, &'static [Change], StoreObservation); 2] = [
        (
            // The snapshot's header is unknown; the new expression would
            // make the same row canonical.
            "header identity",
            "ALTER TABLE @schema@.store_header DROP COLUMN identity,
                 ADD COLUMN identity TEXT GENERATED ALWAYS AS ('unknown') VIRTUAL;
             INSERT INTO @schema@.store_header (id, network, schema_version, compat_floor)
                 VALUES (1, '@regtest@', 2, 1);",
            &HEADER_EXPRESSION,
            StoreObservation::new(StoreContents::Unrecognized),
        ),
        (
            // The snapshot's step to the header's schema is unfinished; the
            // new expression would finish it and open the store.
            "ledger finish time",
            "ALTER TABLE @schema@.schema_migrations DROP COLUMN finished_at,
                 ADD COLUMN finished_at TIMESTAMPTZ
                     GENERATED ALWAYS AS (NULL::timestamptz) VIRTUAL;
             INSERT INTO @schema@.store_header VALUES (1, 'canonical', '@regtest@', 2, 1);
             INSERT INTO @schema@.schema_migrations
                 (from_schema, to_schema, compat_floor, step_checksum)
                 VALUES (1, 2, 1, decode('@checksum@', 'hex'));",
            &LEDGER_EXPRESSION,
            header_with(canonical(2, 1)?, JournalState::Unreadable),
        ),
    ];
    let schema = format!("zpg_inspect_virtual_{}", std::process::id());
    for (case, fixture, changes, expected) in cases {
        reset(&admin, &schema).await?;
        execute(
            &admin,
            &render(&format!("{OWNER_TABLES} {fixture}"), &schema),
        )
        .await?;
        let outcome = inspect_with(&admin, &schema, changes).await;
        reset(&admin, &schema).await?;
        let (observation, ran) = outcome?;
        assert_eq!(observation?, expected, "{case}");
        assert_eq!(ran, labels(changes), "{case}");
    }
    Ok(())
}

/// A decoy that takes the store's name before one of its reads, and how
/// PostgreSQL treats a read of it.
struct FailingRead {
    case: &'static str,
    /// Creates the decoy in `@schema@_decoy`.
    decoy: &'static str,
    changes: &'static [Change],
    /// A read of the decoy's converted column and its `tableoid`, as
    /// inspection names them.
    probe: &'static str,
    /// The SQLSTATE that parsing or planning `probe` fails with, if any.
    planning: Option<&'static str>,
}

/// Swaps the header decoy in before the header read, then restores the
/// store for the retry.
static HEADER_DECOY_RESTORED: [Change; 2] = [
    Change {
        checkpoint: "store_header",
        occurrence: 1,
        sql: SWAP_IN_DECOY,
    },
    Change {
        checkpoint: "attempt",
        occurrence: 2,
        sql: RESTORE_SCHEMA,
    },
];

/// Swaps the ledger decoy in before the ledger read, then restores the
/// store for the retry.
static LEDGER_DECOY_RESTORED: [Change; 2] = [
    Change {
        checkpoint: "schema_migrations",
        occurrence: 1,
        sql: SWAP_IN_DECOY,
    },
    Change {
        checkpoint: "attempt",
        occurrence: 2,
        sql: RESTORE_SCHEMA,
    },
];

const HEADER_PROBE: &str =
    "SELECT schema_version::int4, b.tableoid FROM ONLY @schema@_decoy.store_header AS b";

const LEDGER_PROBE: &str =
    "SELECT from_schema::int4, b.tableoid FROM ONLY @schema@_decoy.schema_migrations AS b";

fn failing_reads() -> [FailingRead; 5] {
    [
        // Text that would fail to convert to `int4` (`22P02`), which is
        // never scanned.
        FailingRead {
            case: "nonnumeric header",
            decoy: "CREATE TABLE @schema@_decoy.store_header (
                 id SMALLINT, identity TEXT, network TEXT,
                 schema_version TEXT, compat_floor INT4
             );
             INSERT INTO @schema@_decoy.store_header
                 VALUES (1, 'canonical', '@regtest@', 'two', 1);",
            changes: &HEADER_DECOY_RESTORED,
            probe: HEADER_PROBE,
            planning: None,
        },
        // `42846` while parsing: no cast from the decoy's type to `int4`.
        FailingRead {
            case: "incompatible header",
            decoy: "CREATE TABLE @schema@_decoy.store_header (
                 id SMALLINT, identity TEXT, network TEXT,
                 schema_version UUID, compat_floor INT4
             );",
            changes: &HEADER_DECOY_RESTORED,
            probe: HEADER_PROBE,
            planning: Some("42846"),
        },
        // `22P02` while planning: the planner folds the read's built-in
        // `int4` conversion of the view's text constant. A view has no
        // system columns, so its own `tableoid` column lets the read's
        // `b.tableoid` resolve and the read reach planning.
        FailingRead {
            case: "planned header view",
            decoy: "CREATE VIEW @schema@_decoy.store_header AS
                 SELECT 1::int2 AS id, 'canonical'::text AS identity,
                        '@regtest@'::text AS network, 'two'::text AS schema_version,
                        1::int4 AS compat_floor, 0::oid AS tableoid;",
            changes: &HEADER_DECOY_RESTORED,
            probe: HEADER_PROBE,
            planning: Some("22P02"),
        },
        FailingRead {
            case: "nonnumeric ledger",
            decoy: "CREATE TABLE @schema@_decoy.schema_migrations (
                 from_schema TEXT, to_schema INT4, compat_floor INT4, step_checksum BYTEA,
                 step_compatibility TEXT DEFAULT 'blocking',
                 completed_units INT8, total_units INT8, finished_at TIMESTAMPTZ
             );
             INSERT INTO @schema@_decoy.schema_migrations
                 (from_schema, to_schema, compat_floor, step_checksum, finished_at)
                 VALUES ('one', 2, 1, decode('@checksum@', 'hex'), now());",
            changes: &LEDGER_DECOY_RESTORED,
            probe: LEDGER_PROBE,
            planning: None,
        },
        FailingRead {
            case: "planned ledger view",
            decoy: "CREATE VIEW @schema@_decoy.schema_migrations AS
                 SELECT 'one'::text AS from_schema, 2::int4 AS to_schema,
                        1::int4 AS compat_floor, decode('@checksum@', 'hex') AS step_checksum,
                        'blocking'::text AS step_compatibility, NULL::int8 AS completed_units,
                        NULL::int8 AS total_units, now() AS finished_at, 0::oid AS tableoid;",
            changes: &LEDGER_DECOY_RESTORED,
            probe: LEDGER_PROBE,
            planning: Some("22P02"),
        },
    ]
}

/// A replacement whose values the read cannot convert fails the attempt as a
/// change, never as the replacement's error.
///
/// Each decoy schema exists, with its rows, before the snapshot, so the read
/// finds it once the decoy takes the store's name. A decoy column with no
/// cast to the read's type fails the read while it is parsed (`42846`), and
/// a decoy view whose text constant does not convert fails it while it is
/// planned (`22P02`), both before the read's lock proof can run. Each view
/// carries a `tableoid` column, as a table carries the system column, so the
/// read resolves every name it selects and reaches planning. Inspection
/// reports a change for those only because the catalog then confirms that
/// the snapshot's table no longer has the store's schema and name; a swap
/// back, or a check that fails itself, would leave the decoy's error. A
/// decoy table whose text would not convert fails no plan: the proof stops
/// its scan, or the proof after the read reports the change. Each case
/// first plans a read of its decoy, without running it, to show which of
/// those paths it takes; the planned read selects the decoy's converted
/// column and `tableoid` as inspection does.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_replacement_that_fails_its_read_is_read_again() -> eyre::Result<()> {
    let admin = database_url()?;
    let schema = format!("zpg_inspect_failing_{}", std::process::id());
    for read in failing_reads() {
        let case = read.case;
        reset(&admin, &schema).await?;
        execute(
            &admin,
            &render(
                &format!(
                    "{OWNER_TABLES} {FENCED_STORE} CREATE SCHEMA @schema@_decoy; {}",
                    read.decoy
                ),
                &schema,
            ),
        )
        .await?;
        let outcome = async {
            let planned = planning_error(&admin, &render(read.probe, &schema)).await?;
            Ok::<_, eyre::Report>((planned, inspect_with(&admin, &schema, read.changes).await?))
        }
        .await;
        reset(&admin, &schema).await?;
        let (planned, (observation, ran)) = outcome?;
        assert_eq!(planned.as_deref(), read.planning, "{case}");
        let observation = observation.map_err(|error| eyre::eyre!("{case}: {error:?}"))?;
        assert_eq!(observation, fenced()?, "{case}");
        assert_eq!(ran, labels(read.changes), "{case}");
    }
    Ok(())
}

/// The SQLSTATE that parsing or planning `statement` fails with, without
/// running it, or `None` when it plans.
async fn planning_error(admin: &str, statement: &str) -> eyre::Result<Option<String>> {
    let (client, connection) = tokio_postgres::connect(admin, NoTls).await?;
    let driver = tokio::spawn(connection);
    let planned = client.batch_execute(&format!("EXPLAIN {statement}")).await;
    drop(client);
    driver.await??;
    match planned {
        Ok(()) => Ok(None),
        Err(error) => error
            .code()
            .map(|code| Some(code.code().to_owned()))
            .ok_or_else(|| eyre::eyre!("planning failed without a SQLSTATE: {error}")),
    }
}

/// A replacement that takes the store's name between a table's checks and
/// its read is never scanned, so none of its rows reaches the read's
/// expressions.
///
/// Each decoy table holds a row the read cannot convert, and both exist
/// before the snapshot. The planners of the supported PostgreSQL versions
/// run the read's lock proof as a one-time filter before its scan begins,
/// which this test checks, so the decoy's scan never starts and the attempt
/// reports a change. The retry reads the store, which is back under
/// its name, and the decoy keeps its own name so that its statistics
/// survive. The inspecting connection then publishes its statistics, and
/// neither decoy table may show a scan.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_replacement_named_before_a_read_is_never_scanned() -> eyre::Result<()> {
    const SWAP_BACK: &str = "ALTER SCHEMA @schema@ RENAME TO @schema@_decoy;
        ALTER SCHEMA @schema@_held RENAME TO @schema@;";
    static HEADER_DECOY: [Change; 2] = [
        Change {
            checkpoint: "store_header",
            occurrence: 1,
            sql: SWAP_IN_DECOY,
        },
        Change {
            checkpoint: "attempt",
            occurrence: 2,
            sql: SWAP_BACK,
        },
    ];
    static LEDGER_DECOY: [Change; 2] = [
        Change {
            checkpoint: "schema_migrations",
            occurrence: 1,
            sql: SWAP_IN_DECOY,
        },
        Change {
            checkpoint: "attempt",
            occurrence: 2,
            sql: SWAP_BACK,
        },
    ];
    const DECOY: &str = "CREATE SCHEMA @schema@_decoy;
        CREATE TABLE @schema@_decoy.store_header (
            id SMALLINT, identity TEXT, network TEXT, schema_version TEXT, compat_floor INT4
        );
        INSERT INTO @schema@_decoy.store_header VALUES (1, 'canonical', '@regtest@', 'two', 1);
        CREATE TABLE @schema@_decoy.schema_migrations (
            from_schema TEXT, to_schema INT4, compat_floor INT4, step_checksum BYTEA,
            step_compatibility TEXT DEFAULT 'blocking',
            completed_units INT8, total_units INT8, finished_at TIMESTAMPTZ
        );
        INSERT INTO @schema@_decoy.schema_migrations
            (from_schema, to_schema, compat_floor, step_checksum, finished_at)
            VALUES ('one', 2, 1, decode('@checksum@', 'hex'), now());";
    let cases: [(&str, &'static [Change]); 2] =
        [("header", &HEADER_DECOY), ("ledger", &LEDGER_DECOY)];
    let admin = database_url()?;
    let schema = format!("zpg_inspect_unscanned_{}", std::process::id());
    for (case, changes) in cases {
        reset(&admin, &schema).await?;
        execute(
            &admin,
            &render(&format!("{OWNER_TABLES} {FENCED_STORE} {DECOY}"), &schema),
        )
        .await?;
        let outcome = async {
            let pool = PostgresClientPool::new(pool_config(&admin, &schema))?;
            let hooked = inspect_counting_on(&pool, &schema, changes).await?;
            // The next report flushes this backend's statistics whatever
            // its interval, and the pool's one connection is the one that
            // inspected.
            pool.batch_execute("publishing statistics", "SELECT pg_stat_force_next_flush()")
                .await?;
            Ok::<_, eyre::Report>((hooked, decoy_scans(&admin, &schema).await?))
        }
        .await;
        reset(&admin, &schema).await?;
        let (hooked, scans) = outcome?;
        assert_eq!(hooked.ran, labels(changes), "{case}");
        assert_eq!(hooked.attempts, 2, "{case}");
        assert_eq!(hooked.observation?, fenced()?, "{case}");
        assert_eq!(scans, vec![0, 0], "{case}");
    }
    Ok(())
}

/// The sequential and index scans each table in `@schema@_decoy` has had,
/// in name order.
async fn decoy_scans(admin: &str, schema: &str) -> eyre::Result<Vec<i64>> {
    let (client, connection) = tokio_postgres::connect(admin, NoTls).await?;
    let driver = tokio::spawn(connection);
    let rows = client
        .query(
            "SELECT seq_scan + coalesce(idx_scan, 0) FROM pg_stat_user_tables \
             WHERE schemaname = $1 ORDER BY relname",
            &[&format!("{schema}_decoy")],
        )
        .await;
    drop(client);
    driver.await??;
    rows?
        .iter()
        .map(|row| Ok(row.try_get(0)?))
        .collect::<eyre::Result<_>>()
}

/// A read the snapshot's own table fails keeps its error.
///
/// Inspection reads a replacement's failure as a change only after the
/// current catalog confirms that the snapshot's table no longer has its
/// schema and name. A grant revoked after the lock fails the locked table
/// itself, and a replacement the role cannot read is a change like any
/// other.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_denied_read_is_an_error_unless_the_name_led_elsewhere() -> eyre::Result<()> {
    static REVOKED: [Change; 1] = [Change {
        checkpoint: "store_header",
        occurrence: 1,
        sql: "REVOKE SELECT ON @schema@.store_header FROM @role@;",
    }];
    static UNGRANTED_REPLACEMENT: [Change; 2] = [
        Change {
            checkpoint: "store_header",
            occurrence: 1,
            sql: "ALTER SCHEMA @schema@ RENAME TO @schema@_held; @owner@",
        },
        Change {
            checkpoint: "attempt",
            occurrence: 2,
            sql: RESTORE_SCHEMA,
        },
    ];
    let admin = database_url()?;
    let schema = format!("zpg_inspect_denied_{}", std::process::id());
    let granted = create_role(&admin, &schema).await?;
    let run = async {
        let mut outcomes = Vec::new();
        for changes in [&REVOKED[..], &UNGRANTED_REPLACEMENT[..]] {
            reset(&admin, &schema).await?;
            execute(
                &admin,
                &render(
                    &format!(
                        "{OWNER_TABLES} {FENCED_STORE}
                         GRANT USAGE ON SCHEMA @schema@ TO @role@;
                         GRANT SELECT ON ALL TABLES IN SCHEMA @schema@ TO @role@;"
                    ),
                    &schema,
                ),
            )
            .await?;
            let (observation, ran) = inspect_with(&granted, &schema, changes).await?;
            assert_eq!(ran, labels(changes));
            outcomes.push(observation);
        }
        Ok::<_, eyre::Report>(outcomes)
    }
    .await;
    reset(&admin, &schema).await?;
    execute(&admin, &format!("DROP ROLE IF EXISTS {schema}")).await?;
    let mut outcomes = run?.into_iter();
    let revoked = outcomes.next();
    assert!(
        matches!(
            &revoked,
            Some(Err(PostgresStoreError::Sql { code: Some(code), .. })) if code == "42501"
        ),
        "{revoked:?}"
    );
    assert_eq!(outcomes.next().transpose()?, Some(fenced()?));
    Ok(())
}

/// A lock wait past the statement timeout, and a deadlock, are returned as
/// they are, never read as a change.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_timeout_or_deadlock_is_returned_not_read_as_a_change() -> eyre::Result<()> {
    let admin = database_url()?;
    let schema = format!("zpg_inspect_waits_{}", std::process::id());
    reset(&admin, &schema).await?;
    execute(
        &admin,
        &render(&format!("{OWNER_TABLES} {FENCED_STORE}"), &schema),
    )
    .await?;
    let run = async {
        let timed_out = {
            // Another transaction holds the header for longer than the
            // inspection's whole budget.
            let (holder, connection) = tokio_postgres::connect(&admin, NoTls).await?;
            let driver = tokio::spawn(connection);
            holder
                .batch_execute(&render(
                    "BEGIN; LOCK @schema@.store_header IN ACCESS EXCLUSIVE MODE;",
                    &schema,
                ))
                .await?;
            let mut config = pool_config(&admin, &schema);
            config.statement_timeout = std::time::Duration::from_millis(300);
            let observation = inspect_hooked(config, Arc::new(|_| Box::pin(async {}))).await?;
            drop(holder);
            driver.await??;
            observation
        };
        let deadlocked =
            inspect_hooked(pool_config(&admin, &schema), deadlock_hook(&admin, &schema)).await?;
        Ok::<_, eyre::Report>((timed_out, deadlocked))
    }
    .await;
    reset(&admin, &schema).await?;
    let (timed_out, deadlocked) = run?;
    assert!(
        matches!(
            &timed_out,
            Err(PostgresStoreError::Sql { code: Some(code), .. }) if code == "57014"
        ) || matches!(
            &timed_out,
            Err(PostgresStoreError::ReadDeadlineElapsed { .. })
        ),
        "{timed_out:?}"
    );
    assert!(
        matches!(
            &deadlocked,
            Err(PostgresStoreError::Sql { code: Some(code), .. }) if code == "40P01"
        ),
        "{deadlocked:?}"
    );
    Ok(())
}

/// Closes a deadlock with inspection's ledger lock.
///
/// Once inspection holds the header, another transaction locks the ledger
/// and then waits for the header. The other transaction waits far longer
/// before it checks, so inspection is the one PostgreSQL cancels. The wait
/// counts only that transaction's `ACCESS EXCLUSIVE` request on the header,
/// so another test's lock wait cannot end it early.
fn deadlock_hook(admin: &str, schema: &str) -> CheckpointHook {
    let (admin, schema) = (admin.to_owned(), schema.to_owned());
    Arc::new(move |label| {
        let (admin, schema) = (admin.clone(), schema.clone());
        Box::pin(async move {
            if label != "store_header" {
                return;
            }
            let waiting = async {
                let (holder, connection) = tokio_postgres::connect(&admin, NoTls).await?;
                tokio::spawn(connection);
                holder
                    .batch_execute(&render(
                        "SET deadlock_timeout = '60s'; BEGIN;
                         LOCK @schema@.schema_migrations IN ACCESS EXCLUSIVE MODE;",
                        &schema,
                    ))
                    .await?;
                let holder_pid: i32 = holder
                    .query_one("SELECT pg_backend_pid()", &[])
                    .await?
                    .try_get(0)?;
                let header = render(
                    "LOCK @schema@.store_header IN ACCESS EXCLUSIVE MODE",
                    &schema,
                );
                // Ends with the holder's connection once inspection is gone.
                tokio::spawn(async move { holder.batch_execute(&header).await });
                let (observer, connection) = tokio_postgres::connect(&admin, NoTls).await?;
                tokio::spawn(connection);
                for _ in 0..500 {
                    let row = observer
                        .query_one(
                            "SELECT count(*) FROM pg_locks \
                             WHERE NOT granted AND locktype = 'relation' \
                             AND mode = 'AccessExclusiveLock' AND pid = $1 \
                             AND relation = to_regclass($2)",
                            &[&holder_pid, &format!("{schema}.store_header")],
                        )
                        .await?;
                    if row.try_get::<_, i64>(0)? > 0 {
                        return Ok(());
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                Err(eyre::eyre!("the holder never waited for the header"))
            };
            let _: eyre::Result<()> = waiting.await;
        })
    })
}

mod standby_replay;
