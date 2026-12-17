//! Changes another connection commits at an exact point inside one wallet
//! inspection attempt.
//!
//! The checkpoint hook of the canonical tests runs each change to
//! completion between two inspection statements. A wallet holds a header
//! and a readiness table in each generation, so a generation schema renamed
//! onto the other generation's name leads a read to a table the transaction
//! already holds and its lock check accepts. Every case checks that the
//! inspection is the one a single snapshot gives: the store as it was when
//! every change is undone before the retry, or as it is after the change.
//! The read order is the pointer, the active header and readiness, then the
//! staged header and readiness; `lock` and `lock_probe` are reached once per
//! read, `snapshot` once per census, root first, and `empty_read` and
//! `empty_checked` around the confirmation of each read that returns no row.
//! One test runs that confirmation's own statement on a dedicated table
//! instead, and counts the buffers its execution touches.

use std::num::NonZeroU16;

use secrecy::SecretString;
use tokio_postgres::NoTls;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{FromSql, Type};

use super::super::concurrent_change_tests::{
    Change, change_hook, create_role, database_url, execute, labels, regtest, server_version,
};
use zinder_store::schema_admission::{
    GenerationObservation, RebuildState, ReplacementRequest, SchemaVersion, SourceStanding,
    StoreContents, StoreHeader, StoreIdentity, StoreObservation,
};

use super::super::{BOUND_ROW, CHECKPOINT, empty_check_statement};
use super::{WalletStoreInspection, inspect_wallet_store_with_pool};
use crate::PostgresStoreError;
use crate::connection::{PostgresClientPool, PostgresPoolConfig};

/// A root whose pointer names `@active@` and `@staged@`, with no request,
/// each with an empty header and readiness table. The pointer and the
/// readiness tables carry a spare column.
const STORE: &str = "CREATE SCHEMA @root@;
    CREATE TABLE @root@.generation_pointer (
        id SMALLINT, active_schema TEXT, staged_schema TEXT, spare_schema TEXT,
        request_identity TEXT, request_network TEXT, request_schema_version INT4,
        request_compat_floor INT4, request_reason TEXT, request_reason_detail TEXT
    );
    INSERT INTO @root@.generation_pointer VALUES (1, '@active@', '@staged@', NULL);
    CREATE SCHEMA @active@;
    CREATE TABLE @active@.store_header (
        id SMALLINT, identity TEXT, network TEXT, schema_version INT4, compat_floor INT4
    );
    CREATE TABLE @active@.wallet_control (id SMALLINT, build_state SMALLINT, build_spare SMALLINT);
    CREATE SCHEMA @staged@;
    CREATE TABLE @staged@.store_header (
        id SMALLINT, identity TEXT, network TEXT, schema_version INT4, compat_floor INT4
    );
    CREATE TABLE @staged@.wallet_control (id SMALLINT, build_state SMALLINT, build_spare SMALLINT);";

/// A READY active generation at schema 1 and a building stage at schema 2.
const SERVING_AND_BUILDING: &str = "
    INSERT INTO @active@.store_header VALUES (1, 'wallet', '@regtest@', 1, 1);
    INSERT INTO @active@.wallet_control VALUES (1, 2, NULL);
    INSERT INTO @staged@.store_header VALUES (1, 'wallet', '@regtest@', 2, 1);
    INSERT INTO @staged@.wallet_control VALUES (1, 1, NULL);";

/// A canonical header in the active slot beside a building wallet stage.
///
/// Neither a foreign header's readiness nor anything after the stage's
/// header is read when that header reads as foreign, so a read through the
/// swapped name is the attempt's last.
const FOREIGN_BESIDE_BUILDING: &str = "
    INSERT INTO @active@.store_header VALUES (1, 'canonical', '@regtest@', 1, 1);
    INSERT INTO @staged@.store_header VALUES (1, 'wallet', '@regtest@', 2, 1);
    INSERT INTO @staged@.wallet_control VALUES (1, 1, NULL);";

/// An active generation the writer has not started, with no readiness row,
/// beside a READY stage, which the snapshot reports as found.
const UNSTARTED_AND_READY: &str = "
    INSERT INTO @active@.store_header VALUES (1, 'wallet', '@regtest@', 1, 1);
    INSERT INTO @staged@.store_header VALUES (1, 'wallet', '@regtest@', 2, 1);
    INSERT INTO @staged@.wallet_control VALUES (1, 2, NULL);";

/// An active generation with an empty header table beside a building stage.
const HEADERLESS_AND_BUILDING: &str = "
    INSERT INTO @staged@.store_header VALUES (1, 'wallet', '@regtest@', 2, 1);
    INSERT INTO @staged@.wallet_control VALUES (1, 1, NULL);";

/// Swaps the two generation schemas' names. Running it again swaps them
/// back. `ALTER SCHEMA ... RENAME` takes no lock on the tables inspection
/// holds.
const SWAP_GENERATIONS: &str = "ALTER SCHEMA @active@ RENAME TO @root@_swap;
    ALTER SCHEMA @staged@ RENAME TO @active@;
    ALTER SCHEMA @root@_swap RENAME TO @staged@;";

/// Fails unless the inspecting connection holds `ACCESS SHARE` on the
/// staged readiness table.
const STAGED_READINESS_LOCKED: &str = "DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_locks
                   WHERE locktype = 'relation'
                     AND relation = '@staged@.wallet_control'::regclass
                     AND mode = 'AccessShareLock' AND granted
                     AND pid <> pg_backend_pid()) THEN
        RAISE EXCEPTION 'the staged readiness table is not locked';
    END IF;
    END $$;";

/// Swaps the generations back, if they are swapped, and checks the lock.
///
/// The stage's schema 2 header under the active name shows the swap. The
/// change then swaps the names back and fails unless the inspecting
/// connection holds `ACCESS SHARE` on the staged readiness table. Otherwise
/// it does nothing.
const SWAPPED_BACK_ONLY_UNDER_LOCK: &str = "DO $$ BEGIN
    IF (SELECT schema_version FROM @active@.store_header) = 2 THEN
        ALTER SCHEMA @active@ RENAME TO @root@_swap;
        ALTER SCHEMA @staged@ RENAME TO @active@;
        ALTER SCHEMA @root@_swap RENAME TO @staged@;
        IF NOT EXISTS (SELECT 1 FROM pg_locks
                       WHERE locktype = 'relation'
                         AND relation = '@staged@.wallet_control'::regclass
                         AND mode = 'AccessShareLock' AND granted
                         AND pid <> pg_backend_pid()) THEN
            RAISE EXCEPTION 'the staged readiness table is read unlocked';
        END IF;
    END IF;
    END $$;";

/// A column stored out of line in TOAST, which inspection never reads,
/// beside the stage's READY row.
const STAGED_BUILD_LOG: &str = "
    ALTER TABLE @staged@.wallet_control ADD COLUMN build_log TEXT;
    ALTER TABLE @staged@.wallet_control ALTER COLUMN build_log SET STORAGE EXTERNAL;
    UPDATE @staged@.wallet_control SET build_log = repeat('x', 1000000);";

/// A PostgreSQL 18 virtual column beside the stage's READY row, which
/// divides by zero whenever a statement computes it.
const STAGED_TRAP: &str = "ALTER TABLE @staged@.wallet_control
    ADD COLUMN trap INT4 GENERATED ALWAYS AS (1 / (id - id)) VIRTUAL;";

/// Swaps the generations back, after checking that the stage's build log
/// is stored out of line.
const SWAP_BACK_OUT_OF_LINE: &str = "ALTER SCHEMA @active@ RENAME TO @root@_swap;
    ALTER SCHEMA @staged@ RENAME TO @active@;
    ALTER SCHEMA @root@_swap RENAME TO @staged@;
    DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_class c
                   WHERE c.oid = '@staged@.wallet_control'::regclass
                     AND pg_relation_size(c.reltoastrelid) > 0) THEN
        RAISE EXCEPTION 'the build log is not stored out of line';
    END IF;
    END $$;";

/// Moves the stage aside as `@root@_held` and gives its name to
/// `@root@_decoy`, which existed before the snapshot.
const SWAP_IN_DECOY_STAGE: &str = "ALTER SCHEMA @staged@ RENAME TO @root@_held;
    ALTER SCHEMA @root@_decoy RENAME TO @staged@;";

/// Moves the active generation aside as `@root@_held` and gives its name to
/// `@root@_decoy`.
const SWAP_IN_DECOY_ACTIVE: &str = "ALTER SCHEMA @active@ RENAME TO @root@_held;
    ALTER SCHEMA @root@_decoy RENAME TO @active@;";

/// Puts the stage a change moved aside back under its name.
const RESTORE_STAGE: &str =
    "DROP SCHEMA @staged@ CASCADE; ALTER SCHEMA @root@_held RENAME TO @staged@;";

/// Puts the active generation a change moved aside back under its name.
const RESTORE_ACTIVE: &str =
    "DROP SCHEMA @active@ CASCADE; ALTER SCHEMA @root@_held RENAME TO @active@;";

/// Fills a fixture's placeholders. A role a case creates has the root's
/// name, so `@role@` names it.
fn render(sql: &str, root: &str) -> String {
    sql.replace("@role@", root)
        .replace("@active@", &format!("{root}_a"))
        .replace("@staged@", &format!("{root}_s"))
        .replace("@root@", root)
        .replace("@regtest@", regtest())
}

/// Which store a case's inspection must report.
#[derive(Clone, Copy, Debug)]
enum Expected {
    /// The store before the changes: every change is undone before the
    /// retry reads it again.
    Before,
    /// The store after the changes.
    After,
}

async fn inspect(
    url: &str,
    root: &str,
    changes: &'static [Change],
) -> eyre::Result<(
    Result<WalletStoreInspection, PostgresStoreError>,
    Vec<String>,
)> {
    let rendered = root.to_owned();
    let (hook, ran) = change_hook(changes, move |sql| render(sql, &rendered))?;
    let mut config = PostgresPoolConfig::new(SecretString::from(url.to_owned()), root);
    config.max_connections = NonZeroU16::MIN;
    let pool = PostgresClientPool::new(config)?;
    let inspection = CHECKPOINT
        .scope(hook, inspect_wallet_store_with_pool(&pool))
        .await;
    let ran = ran.lock().clone();
    Ok((inspection, ran))
}

async fn reset(admin: &str, root: &str) -> eyre::Result<()> {
    execute(
        admin,
        &render(
            "DROP SCHEMA IF EXISTS @root@ CASCADE; DROP SCHEMA IF EXISTS @root@_held CASCADE;
             DROP SCHEMA IF EXISTS @root@_swap CASCADE; DROP SCHEMA IF EXISTS @root@_decoy CASCADE;
             DROP SCHEMA IF EXISTS @active@ CASCADE; DROP SCHEMA IF EXISTS @staged@ CASCADE;",
            root,
        ),
    )
    .await
}

/// Runs each case and checks its inspection against the expected store.
///
/// Each case's store is inspected unchanged, again with the case's changes,
/// and once more after them. Every change must have run. Every case runs,
/// and the failures are reported together.
async fn run_cases(
    slug: &str,
    cases: &[(&str, &str, &'static [Change], Expected)],
) -> eyre::Result<()> {
    let admin = database_url()?;
    let root = format!("zpg_wallet_{slug}_{}", std::process::id());
    let mut failures = Vec::new();
    for (case, rows, changes, expected) in cases {
        reset(&admin, &root).await?;
        let outcome = async {
            execute(&admin, &render(&format!("{STORE} {rows}"), &root)).await?;
            let (before, _) = inspect(&admin, &root, &[]).await?;
            let (inspected, ran) = inspect(&admin, &root, changes).await?;
            let (after, _) = inspect(&admin, &root, &[]).await?;
            Ok::<_, eyre::Report>((before?, inspected?, ran, after?))
        }
        .await;
        reset(&admin, &root).await?;
        let (before, inspected, ran, after) = outcome?;
        let expected = match expected {
            Expected::Before => before,
            Expected::After => after,
        };
        if inspected != expected {
            failures.push(format!(
                "{case}: inspected {inspected:?}, expected {expected:?}"
            ));
        }
        if ran != labels(changes) {
            failures.push(format!("{case}: ran {ran:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
    Ok(())
}

/// A generation renamed onto an already read one is never read in its place.
///
/// A generation schema renamed onto the other generation's name between a
/// table's checks and its read leads the read to a table the transaction
/// already holds. Its rows carry the other table's OID, and no row is
/// confirmed against the expected table's own row type, so the attempt is
/// retried and never reports one generation's header or readiness as the
/// other's.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_generation_swapped_onto_an_already_read_one_is_never_read_in_its_place()
-> eyre::Result<()> {
    static STAGED_HEADER: [Change; 2] = [
        Change {
            checkpoint: "store_header",
            occurrence: 2,
            sql: SWAP_GENERATIONS,
        },
        Change {
            checkpoint: "attempt",
            occurrence: 2,
            sql: SWAP_GENERATIONS,
        },
    ];
    static STAGED_READINESS: [Change; 2] = [
        Change {
            checkpoint: "wallet_control",
            occurrence: 2,
            sql: SWAP_GENERATIONS,
        },
        Change {
            checkpoint: "attempt",
            occurrence: 2,
            sql: SWAP_GENERATIONS,
        },
    ];
    // The active readiness read is the first empty read; the stage's
    // read through the swapped name is the second.
    static SWAPPED_BACK_BEFORE_THE_EMPTY_CHECK: [Change; 2] = [
        Change {
            checkpoint: "wallet_control",
            occurrence: 2,
            sql: SWAP_GENERATIONS,
        },
        Change {
            checkpoint: "empty_read",
            occurrence: 2,
            sql: SWAP_GENERATIONS,
        },
    ];
    run_cases(
        "swap",
        &[
            (
                // The stage's header read would find the active canonical
                // header in place of its own wallet header.
                "staged header onto the active header",
                FOREIGN_BESIDE_BUILDING,
                &STAGED_HEADER,
                Expected::Before,
            ),
            (
                // The stage's readiness read would find the active
                // generation's READY row.
                "staged readiness onto the active readiness",
                SERVING_AND_BUILDING,
                &STAGED_READINESS,
                Expected::Before,
            ),
            (
                // The active generation's empty readiness table would make
                // the READY stage unfinished.
                "READY stage onto an empty readiness table",
                UNSTARTED_AND_READY,
                &STAGED_READINESS,
                Expected::Before,
            ),
            (
                // The names lead back before the empty read is confirmed, so
                // the confirmation finds the stage's READY row.
                "READY stage swapped back before the empty check",
                UNSTARTED_AND_READY,
                &SWAPPED_BACK_BEFORE_THE_EMPTY_CHECK,
                Expected::Before,
            ),
            (
                // The active generation's empty header table would make the
                // stage unrecognized.
                "staged header onto an empty header table",
                HEADERLESS_AND_BUILDING,
                &STAGED_HEADER,
                Expected::Before,
            ),
        ],
    )
    .await
}

/// Swaps before the staged readiness lock, and back before the retry.
static BEFORE_THE_LOCK: [Change; 2] = [
    Change {
        checkpoint: "lock",
        occurrence: 5,
        sql: SWAP_GENERATIONS,
    },
    Change {
        checkpoint: "attempt",
        occurrence: 2,
        sql: SWAP_GENERATIONS,
    },
];
/// Swaps between the staged readiness lock and its check, and back before
/// the retry.
static BETWEEN_THE_LOCK_AND_ITS_CHECK: [Change; 2] = [
    Change {
        checkpoint: "lock_probe",
        occurrence: 5,
        sql: SWAP_GENERATIONS,
    },
    Change {
        checkpoint: "attempt",
        occurrence: 2,
        sql: SWAP_GENERATIONS,
    },
];
/// Swaps before the staged readiness lock and back before its read.
///
/// The staged read would come in the first attempt only if the check
/// passed; the retry's second readiness read is the active one, under names
/// already swapped back.
static SWAPPED_BACK_BEFORE_THE_READ: [Change; 3] = [
    Change {
        checkpoint: "lock",
        occurrence: 5,
        sql: SWAP_GENERATIONS,
    },
    Change {
        checkpoint: "attempt",
        occurrence: 2,
        sql: SWAP_GENERATIONS,
    },
    Change {
        checkpoint: "wallet_control",
        occurrence: 2,
        sql: SWAPPED_BACK_ONLY_UNDER_LOCK,
    },
];
/// Swaps before the staged readiness lock and back before its check, then
/// requires the read to find the table locked.
static SWAPPED_BACK_BEFORE_THE_CHECK: [Change; 3] = [
    Change {
        checkpoint: "lock",
        occurrence: 5,
        sql: SWAP_GENERATIONS,
    },
    Change {
        checkpoint: "lock_probe",
        occurrence: 5,
        sql: SWAP_GENERATIONS,
    },
    Change {
        checkpoint: "wallet_control",
        occurrence: 2,
        sql: STAGED_READINESS_LOCKED,
    },
];

/// A generation swapped around a table's lock never leaves that table
/// unlocked or read in its place.
///
/// The fifth `LOCK` is the staged readiness table's. A swap before it locks
/// the active readiness table, which the transaction already holds, in its
/// place; a swap after it leads the check's probe to that table. Either
/// fails the check and the attempt is retried, so the staged table, which
/// the `LOCK` statement skipped, is never read when the names lead back to
/// it before the read. Swapped back before the check, the name leads the
/// probe to the staged table, which the probe locks, so the read proceeds
/// under the lock it needs.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_generation_swapped_around_a_lock_is_never_read_unlocked() -> eyre::Result<()> {
    run_cases(
        "lock",
        &[
            (
                "swap before the lock",
                SERVING_AND_BUILDING,
                &BEFORE_THE_LOCK,
                Expected::Before,
            ),
            (
                "swap before the lock onto an empty readiness table",
                UNSTARTED_AND_READY,
                &BEFORE_THE_LOCK,
                Expected::Before,
            ),
            (
                "swap before the lock and back before the read",
                SERVING_AND_BUILDING,
                &SWAPPED_BACK_BEFORE_THE_READ,
                Expected::Before,
            ),
            (
                "swap between the lock and its check",
                SERVING_AND_BUILDING,
                &BETWEEN_THE_LOCK_AND_ITS_CHECK,
                Expected::Before,
            ),
            (
                "swap between the lock and its check onto an empty readiness table",
                UNSTARTED_AND_READY,
                &BETWEEN_THE_LOCK_AND_ITS_CHECK,
                Expected::Before,
            ),
            (
                "swap before the lock and back before its check",
                SERVING_AND_BUILDING,
                &SWAPPED_BACK_BEFORE_THE_CHECK,
                Expected::Before,
            ),
        ],
    )
    .await
}

/// Confirming an empty read never fails on the row it finds.
///
/// The stage's readiness read through the swapped name finds the active
/// generation's empty table, and the names lead back before the empty read
/// is confirmed. The confirmation then finds the stage's READY row, beside
/// an unrelated column stored out of line and, on PostgreSQL 18, a virtual
/// column that divides by zero when computed. Forming that row would fail
/// the attempt with the stage's own error; the confirmation reads only its
/// `tableoid`, so the attempt is retried and the retry reads the stage's
/// readiness. [`the_empty_check_reads_and_computes_no_column_of_the_row_it_finds`]
/// measures what the confirmation reads.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn confirming_an_empty_read_never_forms_the_row_it_finds() -> eyre::Result<()> {
    static SWAPPED_BACK_BEFORE_THE_EMPTY_CHECK: [Change; 2] = [
        Change {
            checkpoint: "wallet_control",
            occurrence: 2,
            sql: SWAP_GENERATIONS,
        },
        Change {
            checkpoint: "empty_read",
            occurrence: 2,
            sql: SWAP_BACK_OUT_OF_LINE,
        },
    ];
    let trap = if server_version(&database_url()?).await? >= 180_000 {
        STAGED_TRAP
    } else {
        // Earlier releases have no virtual generated columns.
        ""
    };
    run_cases(
        "formed",
        &[(
            "READY stage with an out-of-line build log",
            format!("{UNSTARTED_AND_READY} {STAGED_BUILD_LOG} {trap}").as_str(),
            &SWAPPED_BACK_BEFORE_THE_EMPTY_CHECK,
            Expected::Before,
        )],
    )
    .await
}

/// A column named `b`, the alias inspection gives each table it reads,
/// changes no inspection.
///
/// PostgreSQL resolves a bare `b` to such a column before the table alias.
/// The serving store passes every table's lock check, and the headerless and
/// unstarted active generations pass the empty checks of their header and
/// readiness tables.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_column_named_like_the_read_alias_changes_no_inspection() -> eyre::Result<()> {
    const ALIAS_COLUMNS: &str = "ALTER TABLE @root@.generation_pointer ADD COLUMN b TEXT;
        ALTER TABLE @active@.store_header ADD COLUMN b TEXT;
        ALTER TABLE @active@.wallet_control ADD COLUMN b TEXT;
        ALTER TABLE @staged@.store_header ADD COLUMN b TEXT;
        ALTER TABLE @staged@.wallet_control ADD COLUMN b TEXT;";
    let admin = database_url()?;
    let root = format!("zpg_wallet_alias_{}", std::process::id());
    let mut failures = Vec::new();
    for (case, rows) in [
        ("serving and building", SERVING_AND_BUILDING),
        ("headerless active", HEADERLESS_AND_BUILDING),
        ("unstarted active", UNSTARTED_AND_READY),
    ] {
        reset(&admin, &root).await?;
        let outcome = async {
            execute(&admin, &render(&format!("{STORE} {rows}"), &root)).await?;
            let (without, _) = inspect(&admin, &root, &[]).await?;
            execute(&admin, &render(ALIAS_COLUMNS, &root)).await?;
            let (with, _) = inspect(&admin, &root, &[]).await?;
            Ok::<_, eyre::Report>((without?, with))
        }
        .await;
        reset(&admin, &root).await?;
        let (without, with) = outcome?;
        if !matches!(&with, Ok(with) if *with == without) {
            failures.push(format!("{case}: inspected {with:?}, expected {without:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
    Ok(())
}

/// A generation replaced by one whose values the read cannot convert is read
/// again.
///
/// The replacement takes the stage's name between its checks and its read.
/// A replacement column with no cast to the read's type fails the read while
/// it is parsed (`42846`), before any binding check runs; the current catalog
/// then shows that the stage's table no longer has its name, so the failure
/// is a change, never the observation's error. A replacement whose text
/// would not convert fails no plan: the read's guard stops its scan before
/// any cast runs, and the checks after the read report the change.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_replacement_generation_that_fails_its_read_is_read_again() -> eyre::Result<()> {
    static STAGED_HEADER: [Change; 2] = [
        Change {
            checkpoint: "store_header",
            occurrence: 2,
            sql: SWAP_IN_DECOY_STAGE,
        },
        Change {
            checkpoint: "attempt",
            occurrence: 2,
            sql: RESTORE_STAGE,
        },
    ];
    static STAGED_READINESS: [Change; 2] = [
        Change {
            checkpoint: "wallet_control",
            occurrence: 2,
            sql: SWAP_IN_DECOY_STAGE,
        },
        Change {
            checkpoint: "attempt",
            occurrence: 2,
            sql: RESTORE_STAGE,
        },
    ];
    let decoy =
        |tables: &str| format!("{SERVING_AND_BUILDING} CREATE SCHEMA @root@_decoy; {tables}");
    run_cases(
        "casts",
        &[
            (
                // Text that would fail to convert to `int4`, which the
                // guard keeps from being scanned.
                "nonnumeric staged header",
                &decoy(
                    "CREATE TABLE @root@_decoy.store_header (
                         id SMALLINT, identity TEXT, network TEXT,
                         schema_version TEXT, compat_floor INT4
                     );
                     INSERT INTO @root@_decoy.store_header
                         VALUES (1, 'wallet', '@regtest@', 'two', 1);",
                ),
                &STAGED_HEADER,
                Expected::Before,
            ),
            (
                // Text that would fail to convert to `int2`, which the
                // guard keeps from being scanned.
                "nonnumeric staged readiness",
                &decoy(
                    "CREATE TABLE @root@_decoy.wallet_control (id SMALLINT, build_state TEXT);
                     INSERT INTO @root@_decoy.wallet_control VALUES (1, 'ready');",
                ),
                &STAGED_READINESS,
                Expected::Before,
            ),
            (
                // `42846` while parsing: no cast from the decoy's type to
                // `int2`.
                "incompatible staged readiness",
                &decoy("CREATE TABLE @root@_decoy.wallet_control (id SMALLINT, build_state UUID);"),
                &STAGED_READINESS,
                Expected::Before,
            ),
        ],
    )
    .await
}

/// An empty read confirmed through a replacement the role cannot read is
/// read again.
///
/// The active generation's readiness table is empty, and before its
/// confirmation the active name leads to a table the inspecting role has no
/// grant on. The confirmation fails with `42501`, which runs inside its own
/// savepoint, and the current catalog shows that the active readiness table
/// no longer has its name, so the failure is a change, never a denial.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_empty_check_denied_by_a_replacement_is_read_again() -> eyre::Result<()> {
    static UNGRANTED_ACTIVE: [Change; 2] = [
        Change {
            checkpoint: "empty_read",
            occurrence: 1,
            sql: SWAP_IN_DECOY_ACTIVE,
        },
        Change {
            checkpoint: "attempt",
            occurrence: 2,
            sql: RESTORE_ACTIVE,
        },
    ];
    let admin = database_url()?;
    let root = format!("zpg_wallet_denied_{}", std::process::id());
    let granted = create_role(&admin, &root).await?;
    let run = async {
        reset(&admin, &root).await?;
        execute(
            &admin,
            &render(
                &format!(
                    "{STORE} {UNSTARTED_AND_READY}
                     CREATE SCHEMA @root@_decoy;
                     CREATE TABLE @root@_decoy.wallet_control (id SMALLINT, build_state SMALLINT);
                     GRANT USAGE ON SCHEMA @root@, @active@, @staged@, @root@_decoy TO @role@;
                     GRANT SELECT ON ALL TABLES IN SCHEMA @root@, @active@, @staged@ TO @role@;"
                ),
                &root,
            ),
        )
        .await?;
        let (before, _) = inspect(&granted, &root, &[]).await?;
        let (inspected, ran) = inspect(&granted, &root, &UNGRANTED_ACTIVE).await?;
        Ok::<_, eyre::Report>((before?, inspected, ran))
    }
    .await;
    reset(&admin, &root).await?;
    execute(&admin, &format!("DROP ROLE IF EXISTS {root}")).await?;
    let (before, inspected, ran) = run?;
    assert_eq!(inspected?, before);
    assert_eq!(ran, labels(&UNGRANTED_ACTIVE));
    Ok(())
}

/// Reads a `json` value as its text.
struct JsonText(String);

impl<'a> FromSql<'a> for JsonText {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(std::str::from_utf8(raw)?.to_owned()))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSON
    }
}

/// The shared buffers that running `statement` with `bound` as `$1`
/// touched, hit or read, as `EXPLAIN (ANALYZE, BUFFERS)` counts them for
/// its execution alone.
async fn execution_buffers(
    client: &tokio_postgres::Client,
    statement: &str,
    bound: &[u32],
) -> eyre::Result<u64> {
    let row = client
        .query_one(
            &format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {statement}"),
            &[&bound],
        )
        .await?;
    let JsonText(text) = row.try_get(0)?;
    let explained: serde_json::Value = serde_json::from_str(&text)?;
    let plan = &explained[0]["Plan"];
    ["Shared Hit Blocks", "Shared Read Blocks"]
        .iter()
        .map(|counter| {
            plan[counter]
                .as_u64()
                .ok_or_else(|| eyre::eyre!("no {counter} in {text}"))
        })
        .sum()
}

/// The empty check reads only the `tableoid` of a row it finds.
///
/// The check runs where a read returned no row but the name may now lead to
/// a table that has one. On a dedicated table whose one row keeps a large
/// column out of line, the production statement touches a small fraction of
/// that column's TOAST pages, while the same statement with a whole-row
/// reference in place of its typed null touches at least every one of them.
/// Both counts come from the statements' own execution, never from the
/// shared cache. On PostgreSQL 18 a virtual column that divides by zero
/// leaves the production statement's answer unchanged and fails the
/// whole-row one.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn the_empty_check_reads_and_computes_no_column_of_the_row_it_finds() -> eyre::Result<()> {
    let admin = database_url()?;
    let schema = format!("zpg_wallet_explain_{}", std::process::id());
    let qualified = format!("\"{schema}\".wallet_control");
    let production = empty_check_statement(&qualified);
    // The production statement with the regression this test guards
    // against: a whole-row reference in place of the typed null.
    let whole_row = production.replacen(BOUND_ROW, "b", 1);
    let virtual_columns = server_version(&admin).await? >= 180_000;
    let (client, connection) = tokio_postgres::connect(&admin, NoTls).await?;
    let driver = tokio::spawn(connection);
    let run = async {
        client
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS {schema} CASCADE;
                 CREATE SCHEMA {schema};
                 CREATE TABLE {qualified} (id SMALLINT, build_state SMALLINT, build_log TEXT);
                 ALTER TABLE {qualified} ALTER COLUMN build_log SET STORAGE EXTERNAL;
                 INSERT INTO {qualified} VALUES (1, 2, repeat('x', 4000000));"
            ))
            .await?;
        let sizes = client
            .query_one(
                "SELECT c.oid, pg_relation_size(c.reltoastrelid) \
                        / current_setting('block_size')::int8 \
                 FROM pg_class c WHERE c.oid = $1::text::regclass",
                &[&qualified],
            )
            .await?;
        let (table, toast_pages): (u32, i64) = (sizes.try_get(0)?, sizes.try_get(1)?);
        let toast_pages = u64::try_from(toast_pages)?;
        assert!(toast_pages >= 400, "{toast_pages} TOAST pages");
        let bound: &[u32] = &[table];
        let checked = client.query_one(&production, &[&bound]).await?;
        assert_eq!(checked.try_get::<_, Option<u32>>(1)?, Some(table));
        let measured = (
            execution_buffers(&client, &production, bound).await?,
            execution_buffers(&client, &whole_row, bound).await?,
        );
        let computed = if virtual_columns {
            client
                .batch_execute(&format!(
                    "ALTER TABLE {qualified}
                         ADD COLUMN trap INT4 GENERATED ALWAYS AS (1 / (id - id)) VIRTUAL;"
                ))
                .await?;
            let checked = client.query_one(&production, &[&bound]).await?;
            let failed = client.query_one(&whole_row, &[&bound]).await.err();
            Some((checked.try_get::<_, Option<u32>>(1)?, failed))
        } else {
            None
        };
        Ok::<_, eyre::Report>((table, toast_pages, measured, computed))
    }
    .await;
    let dropped = client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .await;
    drop(client);
    driver.await??;
    let (table, toast_pages, (production_buffers, whole_row_buffers), computed) = run?;
    dropped?;
    assert!(
        production_buffers * 4 < toast_pages && whole_row_buffers >= toast_pages,
        "production {production_buffers}, whole row {whole_row_buffers}, \
         {toast_pages} TOAST pages"
    );
    if let Some((checked, failed)) = computed {
        assert_eq!(checked, Some(table));
        assert_eq!(
            failed.as_ref().and_then(tokio_postgres::Error::code),
            Some(&SqlState::DIVISION_BY_ZERO),
            "{failed:?}"
        );
    }
    Ok(())
}

/// The empty check reports the table's own row type beside a column named
/// `b`, the alias it gives the table, whether or not it finds a row.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn the_empty_check_names_the_row_type_beside_a_column_named_like_its_alias()
-> eyre::Result<()> {
    let admin = database_url()?;
    let schema = format!("zpg_wallet_alias_check_{}", std::process::id());
    let qualified = format!("\"{schema}\".wallet_control");
    let statement = empty_check_statement(&qualified);
    let (client, connection) = tokio_postgres::connect(&admin, NoTls).await?;
    let driver = tokio::spawn(connection);
    let run = async {
        client
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS {schema} CASCADE;
                 CREATE SCHEMA {schema};
                 CREATE TABLE {qualified} (id SMALLINT, build_state SMALLINT, b TEXT);"
            ))
            .await?;
        let catalog = client
            .query_one(
                "SELECT c.oid, c.reltype FROM pg_class c WHERE c.oid = $1::text::regclass",
                &[&qualified],
            )
            .await?;
        let (table, row_type): (u32, u32) = (catalog.try_get(0)?, catalog.try_get(1)?);
        let bound: &[u32] = &[table];
        let mut checked = Vec::new();
        for fill in ["", "INSERT INTO @table@ VALUES (1, 2, 'b');"] {
            client
                .batch_execute(&fill.replace("@table@", &qualified))
                .await?;
            let probe = client.query_one(&statement, &[&bound]).await?;
            checked.push((
                probe.try_get::<_, u32>(0)?,
                probe.try_get::<_, Option<u32>>(1)?,
            ));
        }
        Ok::<_, eyre::Report>((table, row_type, checked))
    }
    .await;
    let dropped = client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .await;
    drop(client);
    driver.await??;
    let (table, row_type, checked) = run?;
    dropped?;
    assert_eq!(checked, [(row_type, None), (row_type, Some(table))]);
    Ok(())
}

/// A pointer replaced by an empty one and restored before the retry, and
/// generations the owner retires after the snapshot, never yield a mixed
/// inspection.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_replaced_pointer_or_a_retired_generation_is_read_again() -> eyre::Result<()> {
    static EMPTY_POINTER: [Change; 2] = [
        Change {
            checkpoint: "generation_pointer",
            occurrence: 1,
            sql: "ALTER SCHEMA @root@ RENAME TO @root@_held;
                  CREATE SCHEMA @root@;
                  CREATE TABLE @root@.generation_pointer (
                      id SMALLINT, active_schema TEXT, staged_schema TEXT, spare_schema TEXT,
                      request_identity TEXT, request_network TEXT, request_schema_version INT4,
                      request_compat_floor INT4, request_reason TEXT, request_reason_detail TEXT
                  );",
        },
        Change {
            checkpoint: "attempt",
            occurrence: 2,
            sql: "DROP SCHEMA @root@ CASCADE; ALTER SCHEMA @root@_held RENAME TO @root@;",
        },
    ];
    // The pointer is locked, but an update needs no lock that conflicts
    // with inspection's; the stage is dropped before its census asks for
    // its grant.
    static RETIRED_STAGE: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 3,
        sql: "UPDATE @root@.generation_pointer SET staged_schema = NULL;
              DROP SCHEMA @staged@ CASCADE;",
    }];
    // Promotion retires the previous active generation before its census.
    static RETIRED_ACTIVE: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 2,
        sql: "UPDATE @root@.generation_pointer
                  SET active_schema = '@staged@', staged_schema = NULL;
              UPDATE @staged@.wallet_control SET build_state = 2;
              DROP SCHEMA @active@ CASCADE;",
    }];
    run_cases(
        "retire",
        &[
            (
                "empty pointer",
                SERVING_AND_BUILDING,
                &EMPTY_POINTER,
                Expected::Before,
            ),
            (
                "retired stage",
                SERVING_AND_BUILDING,
                &RETIRED_STAGE,
                Expected::After,
            ),
            (
                "retired active generation",
                SERVING_AND_BUILDING,
                &RETIRED_ACTIVE,
                Expected::After,
            ),
        ],
    )
    .await
}

/// A pointer or readiness column swapped after the snapshot is never read.
///
/// Each swap is metadata only, and the update after it, which the snapshot
/// cannot see, makes the swapped read differ from the store after the
/// change.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_wallet_column_swapped_after_the_snapshot_is_never_read_in_its_place() -> eyre::Result<()>
{
    static POINTER_SWAP: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 1,
        sql: "ALTER TABLE @root@.generation_pointer RENAME staged_schema TO staged_old;
              ALTER TABLE @root@.generation_pointer RENAME spare_schema TO staged_schema;
              UPDATE @root@.generation_pointer SET staged_schema = NULL;",
    }];
    static READINESS_SWAP: [Change; 1] = [Change {
        checkpoint: "snapshot",
        occurrence: 1,
        sql: "ALTER TABLE @staged@.wallet_control RENAME build_state TO build_old;
              ALTER TABLE @staged@.wallet_control RENAME build_spare TO build_state;
              UPDATE @staged@.wallet_control SET build_state = 1;",
    }];
    run_cases(
        "columns",
        &[
            (
                // The snapshot's spare pointer column names the active
                // generation as the stage, a damaged pointer; after the swap
                // and update no stage is named.
                "pointer column swap",
                "UPDATE @root@.generation_pointer SET spare_schema = '@active@'; \
                 INSERT INTO @active@.store_header VALUES (1, 'wallet', '@regtest@', 1, 1); \
                 INSERT INTO @active@.wallet_control VALUES (1, 2, NULL);",
                &POINTER_SWAP,
                Expected::After,
            ),
            (
                // The snapshot's spare readiness column holds a value no
                // writer records; after the swap and update the stage is
                // building.
                "readiness column swap",
                "INSERT INTO @active@.store_header VALUES (1, 'wallet', '@regtest@', 1, 1); \
                 INSERT INTO @active@.wallet_control VALUES (1, 2, NULL); \
                 INSERT INTO @staged@.store_header VALUES (1, 'wallet', '@regtest@', 2, 1); \
                 INSERT INTO @staged@.wallet_control VALUES (1, 2, 3);",
                &READINESS_SWAP,
                Expected::After,
            ),
        ],
    )
    .await
}

/// Records the schema-2 writer's request for a fresh stage at floor 2 in
/// place of the building stage of [`SERVING_AND_BUILDING`].
const STAGE_REQUESTED: &str = "UPDATE @root@.generation_pointer SET
    request_identity = 'wallet', request_network = '@regtest@',
    request_schema_version = 2, request_compat_floor = 2,
    request_reason = 'staged_source', request_reason_detail = 'cursor_expired';";

/// The owner's staging: the pointer moves onto a fresh stage under the
/// decoy's name and clears the request in the same update.
const OWNER_STAGES: &str = "UPDATE @root@.generation_pointer SET staged_schema = '@root@_decoy',
    request_identity = NULL, request_network = NULL, request_schema_version = NULL,
    request_compat_floor = NULL, request_reason = NULL, request_reason_detail = NULL;";

/// A fresh stage the owner provisions before it moves the pointer.
const FRESH_STAGE: &str = "CREATE SCHEMA @root@_decoy;
    CREATE TABLE @root@_decoy.store_header (
        id SMALLINT, identity TEXT, network TEXT, schema_version INT4, compat_floor INT4
    );
    CREATE TABLE @root@_decoy.wallet_control (id SMALLINT, build_state SMALLINT);
    INSERT INTO @root@_decoy.store_header VALUES (1, 'wallet', '@regtest@', 2, 2);";

/// A Regtest wallet header.
fn wallet_header(schema: u16, floor: u16) -> eyre::Result<StoreHeader> {
    SchemaVersion::new(schema)
        .zip(SchemaVersion::new(floor))
        .and_then(|(schema, floor)| {
            StoreHeader::new(
                StoreIdentity::Wallet,
                zinder_core::Network::ZcashRegtest,
                schema,
                floor,
            )
        })
        .ok_or_else(|| eyre::eyre!("an invalid header"))
}

/// [`SERVING_AND_BUILDING`] as the snapshot observes it, with `request`.
fn serving_and_building(request: Option<ReplacementRequest>) -> eyre::Result<StoreObservation> {
    let observation = StoreObservation::new(StoreContents::Header(wallet_header(1, 1)?))
        .with_staged_generation(
            GenerationObservation::new(StoreContents::Header(wallet_header(2, 1)?))
                .with_rebuild(RebuildState::Unfinished),
        );
    Ok(request.map_or(observation, |request| {
        observation.with_replacement_request(request)
    }))
}

/// One snapshot case: the store's rows, the changes, and the observation
/// the inspection must report.
type SnapshotCase<'a> = (&'a str, &'a str, &'static [Change], &'a StoreObservation);

/// Runs each case and checks the inspection's observation, and that the
/// store differs from it afterwards, so the snapshot hid a real change.
async fn run_snapshot_cases(slug: &str, cases: &[SnapshotCase<'_>]) -> eyre::Result<()> {
    let admin = database_url()?;
    let root = format!("zpg_wallet_{slug}_{}", std::process::id());
    let mut failures = Vec::new();
    for (case, rows, changes, expected) in cases {
        reset(&admin, &root).await?;
        let outcome = async {
            execute(&admin, &render(&format!("{STORE} {rows}"), &root)).await?;
            let (inspected, ran) = inspect(&admin, &root, changes).await?;
            let (after, _) = inspect(&admin, &root, &[]).await?;
            Ok::<_, eyre::Report>((inspected?, ran, after?))
        }
        .await;
        reset(&admin, &root).await?;
        let (inspected, ran, after) = outcome?;
        if inspected.observation() != **expected {
            failures.push(format!("{case}: inspected {inspected:?}"));
        }
        if after.observation() == **expected {
            failures.push(format!("{case}: the change left {after:?}"));
        }
        if ran != labels(changes) {
            failures.push(format!("{case}: ran {ran:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
    Ok(())
}

static RECORDED_BEFORE_THE_READ: [Change; 1] = [Change {
    checkpoint: "generation_pointer",
    occurrence: 1,
    sql: STAGE_REQUESTED,
}];

static RECORDED_AFTER_THE_READ: [Change; 1] = [Change {
    checkpoint: "store_header",
    occurrence: 1,
    sql: STAGE_REQUESTED,
}];

static STAGED_BEFORE_THE_READ: [Change; 1] = [Change {
    checkpoint: "generation_pointer",
    occurrence: 1,
    sql: OWNER_STAGES,
}];

static STAGED_AFTER_THE_READ: [Change; 1] = [Change {
    checkpoint: "wallet_control",
    occurrence: 2,
    sql: OWNER_STAGES,
}];

/// A request recorded or cleared after the snapshot never mixes with the
/// pair the snapshot's pointer row names.
///
/// The request and both generation names come from the one pointer row the
/// snapshot holds. The writer records a request, and the owner stages a
/// fresh generation and clears the request in one update, after the
/// snapshot but before the pointer is read, and after it is read. Each
/// update takes no lock that conflicts with inspection's, so it commits
/// during the attempt, and inspection reports the store as it was.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_request_recorded_or_cleared_after_the_snapshot_never_mixes_with_its_pair()
-> eyre::Result<()> {
    let target = wallet_header(2, 2)?;
    let request = ReplacementRequest::for_staged_source(target, SourceStanding::CursorExpired)
        .ok_or_else(|| eyre::eyre!("an expired cursor requires a fresh generation"))?;
    let unrequested = serving_and_building(None)?;
    let requested = serving_and_building(Some(request))?;
    let recorded = format!("{SERVING_AND_BUILDING} {FRESH_STAGE}");
    let pending = format!("{recorded} {STAGE_REQUESTED}");
    run_snapshot_cases(
        "request",
        &[
            (
                "recorded before the read",
                &recorded,
                &RECORDED_BEFORE_THE_READ,
                &unrequested,
            ),
            (
                "recorded after the read",
                &recorded,
                &RECORDED_AFTER_THE_READ,
                &unrequested,
            ),
            (
                "staged before the read",
                &pending,
                &STAGED_BEFORE_THE_READ,
                &requested,
            ),
            (
                "staged after the read",
                &pending,
                &STAGED_AFTER_THE_READ,
                &requested,
            ),
        ],
    )
    .await
}
