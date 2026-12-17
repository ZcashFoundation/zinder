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
        completed_units INT8, total_units INT8, finished_at TIMESTAMPTZ
    );";

/// A canonical Regtest store at schema 1 whose ledger holds the unfinished
/// step from 1 to 2, which fences every open.
const FENCED_STORE: &str = "INSERT INTO @schema@.store_header
        VALUES (1, 'canonical', '@regtest@', 1, 1);
    INSERT INTO @schema@.schema_migrations (from_schema, to_schema, compat_floor, step_checksum)
        VALUES (1, 2, 1, decode('@checksum@', 'hex'));";

/// Puts the schema a change moved aside as `@schema@_held` back under its
/// name.
const RESTORE_SCHEMA: &str =
    "DROP SCHEMA @schema@ CASCADE; ALTER SCHEMA @schema@_held RENAME TO @schema@;";

fn database_url() -> eyre::Result<String> {
    Ok(std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?)
}

fn regtest() -> &'static str {
    zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest)
}

fn render(sql: &str, schema: &str) -> String {
    sql.replace("@owner@", OWNER_TABLES)
        .replace("@schema@", schema)
        .replace("@regtest@", regtest())
        .replace("@checksum@", CHECKSUM_HEX)
}

async fn execute(url: &str, sql: &str) -> eyre::Result<()> {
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
struct Change {
    checkpoint: &'static str,
    occurrence: usize,
    sql: &'static str,
}

/// Inspects `schema` as the role in `url`, committing each change as the
/// superuser at its checkpoint, and reports the observation and the changes
/// that ran.
async fn inspect_with(
    url: &str,
    schema: &str,
    changes: &'static [Change],
) -> eyre::Result<(Result<StoreObservation, PostgresStoreError>, Vec<String>)> {
    let admin = database_url()?;
    let reached: Arc<Mutex<HashMap<&'static str, usize>>> = Arc::default();
    let ran: Arc<Mutex<Vec<String>>> = Arc::default();
    let hook: CheckpointHook = {
        let (reached, ran, schema) = (Arc::clone(&reached), Arc::clone(&ran), schema.to_owned());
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
            let (admin, ran, schema) = (admin.clone(), Arc::clone(&ran), schema.clone());
            Box::pin(async move {
                if let Some(change) = due {
                    let outcome = execute(&admin, &render(change.sql, &schema)).await;
                    ran.lock().push(match outcome {
                        Ok(()) => format!("{label}#{occurrence}"),
                        Err(error) => format!("{label}#{occurrence} failed: {error}"),
                    });
                }
            })
        })
    };
    let mut config = PostgresPoolConfig::new(SecretString::from(url.to_owned()), schema);
    config.max_connections = NonZeroU16::MIN;
    let pool = PostgresClientPool::new(config)?;
    let observation = CHECKPOINT
        .scope(hook, inspect_canonical_store_with_pool(&pool))
        .await;
    let ran = ran.lock().clone();
    Ok((observation, ran))
}

/// The changes every case expects to have run, in order.
fn labels(changes: &[Change]) -> Vec<String> {
    changes
        .iter()
        .map(|change| format!("{}#{}", change.checkpoint, change.occurrence))
        .collect()
}

async fn reset(admin: &str, schema: &str) -> eyre::Result<()> {
    execute(
        admin,
        &render(
            "DROP SCHEMA IF EXISTS @schema@ CASCADE; DROP SCHEMA IF EXISTS @schema@_held CASCADE;",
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
        // An empty header table read in place of the header, with the
        // original schema back before the retry.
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
    let (url_scheme, rest) = admin
        .split_once("://")
        .ok_or_else(|| eyre::eyre!("database URL without a scheme"))?;
    let (_, host) = rest
        .rsplit_once('@')
        .ok_or_else(|| eyre::eyre!("database URL without credentials"))?;
    let granted = format!("{url_scheme}://{role}:inspect@{host}");
    execute(
        &admin,
        &format!(
            "DROP ROLE IF EXISTS {role}; CREATE ROLE {role} LOGIN PASSWORD 'inspect' NOSUPERUSER;"
        ),
    )
    .await?;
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
