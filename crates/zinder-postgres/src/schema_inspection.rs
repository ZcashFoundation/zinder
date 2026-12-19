//! Read-only schema admission inspection for a PostgreSQL canonical store.
//!
//! Inspection reports what a configured schema holds as a
//! [`StoreObservation`] for the shared [`zinder_store::schema_admission`]
//! decision. It reads only the system catalogs, the owner's single-row
//! header table, and the owner's migration ledger, all in one repeatable-read,
//! read-only transaction, so every fact comes from one snapshot. It never
//! takes the writer lease, runs DDL, initializes, or repairs anything, and it
//! never decodes the writer's control records or any layout-specific row.
//! Every query is bounded: the header read returns at most two rows of
//! length-capped text, and the ledger read returns at most one more row than
//! a consistent ledger can hold, with each checksum fetched only when it is
//! exactly 32 bytes.
//!
//! A role that inspects needs `USAGE` on an existing schema and `SELECT` on
//! the header table, and on the ledger table when the header is canonical:
//! only a canonical header's ledger is ever locked or read. The catalogs are
//! readable by every role.
//! The transaction pins its own `search_path` to `pg_catalog, pg_temp`, so no
//! table, function, or operator the role or session can create shadows a
//! catalog lookup, and turns `row_security` off for itself only, so a
//! row-level security policy that would hide a header or ledger row fails
//! the read instead of changing the observation. It also turns
//! `quote_all_identifiers` off, so type names compare unquoted. All three
//! settings end with the transaction.
//!
//! DDL is not MVCC-safe: a statement resolves schema, table, and column
//! names against the current catalog and reads the storage there now, so a
//! snapshot taken before a `TRUNCATE`, a rewriting or renaming
//! `ALTER TABLE`, or a renamed schema commits could read an empty table, a
//! replacement table, or another column under the snapshot's name. The table
//! names are only known from the snapshot's catalogs, so inspection records
//! each metadata table's OID, storage, and column numbers and types in the
//! snapshot. Immediately before reading a table it takes an `ACCESS SHARE`
//! lock on it. That lock conflicts only with `ACCESS EXCLUSIVE`, which every
//! operation that changes the table's storage or columns takes: `TRUNCATE`,
//! a table rewrite, a rename or retype of the table or a column, a dropped
//! column or table, and a changed generation expression. Inspection then
//! confirms against the current catalog that the name leads to that OID
//! with that storage and those columns. Renaming a schema takes no lock on
//! the tables in it, so a schema renamed after that check can still lead the
//! name to another table. After every read that completes, inspection
//! therefore proves which table the read's own name lookup found: the
//! transaction must hold relation locks only on the tables it has confirmed
//! and on catalogs. That proof is its own statement, so it holds whatever
//! plan the read got, and it fails the attempt even when the read returned
//! no row. The read also carries the proof inside itself, as a subquery in
//! its `WHERE` clause that refers to nothing the read scans, so that no row
//! of another table is read. PostgreSQL does not promise where it runs such
//! a subquery; on PostgreSQL 17 and 18 the planner runs it in these
//! single-table reads as a one-time filter above the scan, before the scan
//! begins, so another table's scan never starts and none of the read's
//! casts or functions runs over its rows. Inspection's result does not
//! depend on that placement. A read that fails with an error the relation
//! it read could cause, such as a missing cast, a value planning cannot
//! convert, or a denied grant, is a change only when the current catalog
//! confirms that the snapshot's table no longer has its schema and name. A
//! name swapped back first, or a check that fails itself, leaves the read's
//! own error. A change fails the attempt with a retryable serialization
//! failure, never an empty ledger or a mixed observation, and so does a
//! schema the snapshot lists that was dropped or renamed since, never a
//! denied grant.
//! A read column must be stored: a PostgreSQL 18 virtual generated column is
//! computed on every read from an expression that can change without
//! changing anything a lock check sees, so a metadata table that reads one
//! is not recognized.
//!
//! Neither proof can run before PostgreSQL parses and plans the read, which
//! both work on whatever relation the name leads to at that moment, and SQL
//! has no way to read a table by its OID. Parsing resolves the casts and
//! functions the read names against that relation's column types without
//! running them. Planning expands a view's definition and simplifies any of
//! its expressions, or a partial index's predicate, whose arguments are all
//! constants, which can call a function its owner declared immutable and
//! can fail a built-in conversion of a view's constant. Only the owner of
//! the store's schema, or a superuser, can rename it and lead the name
//! elsewhere, so inspection trusts them: the proofs reject what such a swap
//! leads the read to, but cannot undo what parsing and planning ran.
//!
//! Each lock is taken on its own, header first, and held until the
//! transaction ends. A transaction that holds `ACCESS EXCLUSIVE` on a table
//! inspection locks later while it waits for one inspection already holds
//! can deadlock with it. PostgreSQL cancels one of them with `40P01`
//! (`deadlock_detected`), which inspection returns, never retries.

use tokio_postgres::error::SqlState;
use tokio_postgres::types::{FromSql, ToSql, Type};
use tokio_postgres::{Row, Transaction};
use zinder_store::schema_admission::{
    HeaderDefect, JournalState, MigrationJournal, RebuildState, SchemaVersion, StepCompatibility,
    StepProgress, StoreContents, StoreHeader, StoreIdentity, StoreObservation,
};

use crate::PostgresStoreError;
use crate::connection::{PostgresClientPool, PostgresPoolConfig, PostgresProbePool, ReadDeadline};
use crate::schema::validate_schema_name;

const OPERATION: &str = "inspecting postgres canonical schema admission";

/// Pins every session setting that can change what inspection observes.
///
/// `quote_all_identifiers` makes `format_type` quote the type names that
/// the frozen columns are compared with.
const PIN_INSPECTION_SETTINGS: &str = "SET LOCAL search_path = pg_catalog, pg_temp; \
     SET LOCAL row_security = off; \
     SET LOCAL quote_all_identifiers = off";

/// The owner-provisioned single-row table holding a 1.x store's frozen
/// header, separate from the writer's control records.
///
/// This name and [`LEDGER_TABLE`] identify a 1.x store: their `v1` is the
/// version of each table's frozen shape, which every 1.x release reads. A
/// schema with neither relation holds no 1.x store, so one written before
/// the 1.x baseline is unrecognized.
pub(crate) const HEADER_TABLE: &str = "store_header_v1";

/// The owner's ledger of schema steps; a row with no `finished_at` is the
/// unfinished step that fences every normal open.
pub(crate) const LEDGER_TABLE: &str = "schema_migrations_v1";

/// Columns the frozen header table must have, by name and catalog type.
/// Further columns are a newer release's compatible additions and are kept.
const HEADER_COLUMNS: &[(&str, &str)] = &[
    ("identity", "text"),
    ("network", "text"),
    ("schema_version", "integer"),
    ("compat_floor", "integer"),
];

/// Columns of the migration ledger that inspection reads.
const LEDGER_COLUMNS: &[(&str, &str)] = &[
    ("from_schema", "integer"),
    ("to_schema", "integer"),
    ("compat_floor", "integer"),
    ("step_checksum", "bytea"),
    ("step_compatibility", "text"),
    ("completed_units", "bigint"),
    ("total_units", "bigint"),
    ("finished_at", "timestamp with time zone"),
];

/// The savepoint around one table's lock, checks, and read.
const READ_SAVEPOINT: &str = "zinder_inspection_read";

/// PostgreSQL's `FirstNormalObjectId`: every catalog, catalog index and
/// TOAST table, and system view has a lower OID, and every user relation a
/// higher one, even after OID wraparound.
const FIRST_NORMAL_OBJECT_ID: u32 = 16_384;

/// The longest header text inspection reads. Every known identity and network
/// name is shorter, so a longer value still decodes as unknown.
const HEADER_TEXT_LIMIT: i32 = 64;

/// The longest step class inspection reads. Every known class is shorter,
/// so a longer value still decodes as unknown.
const STEP_CLASS_TEXT_LIMIT: i32 = 16;

/// Inspects the canonical schema `pool_config` names without changing it.
///
/// Every fact comes from one read-only snapshot. The canonical store is never
/// rebuilt, so the rebuild state is always absent.
///
/// # Errors
///
/// Returns a [`PostgresStoreError`] when the schema name is invalid or the
/// database cannot be read, including a role that lacks `USAGE` on an
/// existing schema, `SELECT` on the header table, or `SELECT` on the ledger
/// table beside a canonical header, or that row-level security on a table it
/// reads applies to. A metadata table dropped, replaced, rewritten, or with
/// a column renamed or retyped after the snapshot, or whose schema was
/// dropped or renamed, is a change. A read that fails with a data or access
/// error is a change only when the current catalog then confirms that the
/// snapshot's table no longer has its schema and name; a name swapped back
/// first, or a check that fails itself, returns the read's error. A change is
/// retried once with a fresh snapshot when the read budget allows; a second
/// change returns [`PostgresStoreError::SerializationFailure`]. That retry
/// stays within the original read budget: when its backoff would not fit, or
/// the budget has run out after it, the first failure is returned instead.
///
/// Inspection retries none of these three outcomes:
///
/// - [`PostgresStoreError::ReadDeadlineElapsed`] is the client deadline. The
///   whole inspection, pool initialization and retry included, has one budget
///   equal to the statement timeout, measured from the call. The error is
///   returned when the budget runs out while initializing the pool, acquiring
///   a connection, or setting up the transaction, or when the whole operation
///   exceeds the budget plus a short grace for the transaction's response.
///   An initialization still queued behind a busy blocking pool is cancelled.
///   The statements inside the snapshot are not checked against the deadline
///   one by one.
/// - [`PostgresStoreError::Sql`] with SQLSTATE `57014` (`query_canceled`) is
///   a query cancellation, such as the server's statement timeout or an
///   explicit cancel request.
/// - [`PostgresStoreError::Sql`] with SQLSTATE `40P01` (`deadlock_detected`)
///   is a deadlock with another transaction's locks.
///
/// None is reported as an observation. Only `ReadDeadlineElapsed` is a
/// [connection failure](PostgresStoreError::is_connection_failure); the
/// caller decides whether to retry any of them with a fresh call.
pub async fn inspect_canonical_store(
    pool_config: &PostgresPoolConfig,
) -> Result<StoreObservation, PostgresStoreError> {
    // Pool initialization spends from the inspection's own budget.
    let deadline = ReadDeadline::start(OPERATION, pool_config.statement_timeout);
    let pool = PostgresClientPool::new_async_within(pool_config.clone(), deadline).await?;
    inspect_canonical_store_within(&pool, deadline).await
}

/// Inspects the wallet schema `pool_config` names without changing it.
///
/// A wallet keeps the same header and ledger tables as the canonical store,
/// in its own schema, so this is [`inspect_canonical_store`] on that schema.
/// Assess the observation with [`crate::wallet_schema_support`].
///
/// # Errors
///
/// As [`inspect_canonical_store`].
pub async fn inspect_wallet_store(
    pool_config: &PostgresPoolConfig,
) -> Result<StoreObservation, PostgresStoreError> {
    inspect_canonical_store(pool_config).await
}

impl PostgresProbePool {
    /// Inspects this pool's canonical schema without changing it, reusing
    /// pooled connections. See [`inspect_canonical_store`].
    ///
    /// # Errors
    ///
    /// Returns a [`PostgresStoreError`] when the database cannot be read.
    pub async fn inspect_canonical_store(&self) -> Result<StoreObservation, PostgresStoreError> {
        inspect_canonical_store_with_pool(self.inner()).await
    }
}

pub(crate) async fn inspect_canonical_store_with_pool(
    pool: &PostgresClientPool,
) -> Result<StoreObservation, PostgresStoreError> {
    let deadline = ReadDeadline::start(OPERATION, pool.statement_timeout());
    inspect_canonical_store_within(pool, deadline).await
}

async fn inspect_canonical_store_within(
    pool: &PostgresClientPool,
    deadline: ReadDeadline,
) -> Result<StoreObservation, PostgresStoreError> {
    let schema = validate_schema_name(pool.schema_name())?.to_owned();
    pool.with_read_transaction_within(deadline, move |txn| {
        Box::pin(async move {
            // Transaction-local, and before the first query: catalog names
            // resolve only in `pg_catalog`, and a policy that would filter a
            // header or ledger row raises `insufficient_privilege` rather
            // than hiding an unfinished step or a second header.
            txn.batch_execute(PIN_INSPECTION_SETTINGS)
                .await
                .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
            let observation = observe(&txn, &Scope::alone(&schema)).await?;
            Ok((txn, observation))
        })
    })
    .await
}

/// Inspects the canonical schema `schema` inside `txn`, a transaction the
/// caller already holds, so the observation shares the caller's snapshot
/// and the locks the caller holds afterwards.
///
/// The settings the standalone inspection pins apply to the inspection's
/// own statements only: the caller's values are restored, still
/// transaction-local, before this returns, so the caller's later statements
/// resolve and filter as they did before. A failed
/// inspection leaves the transaction aborted. Relations the transaction
/// already locked, such as a writer fence row the caller claimed, pass the
/// relation-binding proofs as the caller's own; any other relation a name
/// leads to fails them as in [`inspect_canonical_store`].
///
/// In a repeatable-read transaction every fact comes from the caller's
/// snapshot, which inspection must take with its first statement for the
/// caller's later reads to share it. In a read-committed transaction each
/// statement reads the latest committed state, so facts can come from
/// different moments; the caller must only accept an observation that
/// matches what it already admitted, and retry on any other.
///
/// # Errors
///
/// As [`inspect_canonical_store`], without its retry: a change after the
/// snapshot returns [`PostgresStoreError::SerializationFailure`] and leaves
/// any retry to the caller's transaction.
pub(crate) async fn inspect_canonical_store_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<StoreObservation, PostgresStoreError> {
    let schema = validate_schema_name(schema)?;
    let saved = txn
        .query_typed_one(
            "SELECT pg_catalog.current_setting('search_path'), \
                    pg_catalog.current_setting('row_security'), \
                    pg_catalog.current_setting('quote_all_identifiers')",
            &[],
        )
        .await
        .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
    let search_path: String = catalog_field(&saved, 0)?;
    let row_security: String = catalog_field(&saved, 1)?;
    let quote_all_identifiers: String = catalog_field(&saved, 2)?;
    txn.batch_execute(PIN_INSPECTION_SETTINGS)
        .await
        .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
    let held = txn
        .query_typed_one(
            &format!(
                "SELECT coalesce(array_agg(DISTINCT l.relation), '{{}}')::oid[] FROM pg_locks l \
                 WHERE l.pid = pg_backend_pid() AND l.locktype = 'relation' \
                   AND l.relation >= '{FIRST_NORMAL_OBJECT_ID}'::oid"
            ),
            &[],
        )
        .await
        .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
    let held_before: Vec<u32> = catalog_field(&held, 0)?;
    let observation = observe(
        txn,
        &Scope {
            schema,
            held_before: &held_before,
        },
    )
    .await?;
    txn.query_typed_one(
        "SELECT pg_catalog.set_config('search_path', $1, true), \
                pg_catalog.set_config('row_security', $2, true), \
                pg_catalog.set_config('quote_all_identifiers', $3, true)",
        &[
            (&search_path, Type::TEXT),
            (&row_security, Type::TEXT),
            (&quote_all_identifiers, Type::TEXT),
        ],
    )
    .await
    .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
    Ok(observation)
}

/// The schema one inspection reads, and the relations its transaction
/// already held locks on when inspection began.
struct Scope<'a> {
    schema: &'a str,
    /// Relations locked before inspection's first name lookup. A
    /// standalone inspection's own transaction holds none.
    held_before: &'a [u32],
}

impl<'a> Scope<'a> {
    /// A standalone inspection of `schema` in its own transaction.
    const fn alone(schema: &'a str) -> Self {
        Self {
            schema,
            held_before: &[],
        }
    }
}

async fn observe(
    txn: &Transaction<'_>,
    scope: &Scope<'_>,
) -> Result<StoreObservation, PostgresStoreError> {
    checkpoint("attempt").await;
    let census = Census::read(txn, scope.schema).await?;
    if !census.namespace_exists || !census.holds_objects {
        return Ok(StoreObservation::new(StoreContents::Empty));
    }
    // A 1.x metadata name alone proves no 1.x store: only a table with the
    // owner's frozen shape does, and anything else is unrecognized.
    let (Some(header_table), ledger_table) = (census.header, census.ledger) else {
        // Without a header relation, a ledger with the owner's frozen shape
        // is a record only a 1.x store writes, so the header it requires is
        // missing.
        if let Some(ledger) = census.ledger.filter(|table| table.is_readable_table())
            && SnapshotTable::find(txn, scope, LEDGER_TABLE, ledger, LEDGER_COLUMNS)
                .await?
                .is_some()
        {
            return Ok(missing_header(census.ledger));
        }
        return Ok(StoreObservation::new(StoreContents::Unrecognized));
    };
    // A header relation without the frozen shape proves no 1.x store.
    let header_table = if header_table.is_readable_table() {
        SnapshotTable::find(txn, scope, HEADER_TABLE, header_table, HEADER_COLUMNS).await?
    } else {
        None
    };
    let Some(header_table) = header_table else {
        return Ok(StoreObservation::new(StoreContents::Unrecognized));
    };
    let contents = read_header(txn, &header_table).await?;
    let StoreContents::Header(header) = contents else {
        if names_no_trusted_lineage(&contents) {
            return Ok(unread_ledger_behind(contents, ledger_table));
        }
        return Ok(StoreObservation::new(contents));
    };
    let keeps_ledger = matches!(
        header.identity(),
        StoreIdentity::Canonical | StoreIdentity::Wallet
    );
    let journal = if keeps_ledger {
        read_store_ledger(txn, scope, &header_table, ledger_table, header).await?
    } else {
        // Only the canonical store and the wallet keep a ledger. The
        // decision refuses any other identity before it looks at a journal;
        // a ledger beside such a header is still reported, never hidden, and
        // is never read.
        ledger_journal(ledger_table.is_some())
    };
    Ok(StoreObservation::new(StoreContents::Header(header))
        .with_journal(journal)
        .with_rebuild(RebuildState::Absent))
}

/// A store whose 1.x metadata proves it requires a header it lacks.
const MISSING_HEADER: StoreContents = StoreContents::InvalidHeader {
    defect: HeaderDefect::MissingHeader,
};

/// Reports a missing header beside the ledger relation the snapshot found.
fn missing_header(ledger: Option<Relation>) -> StoreObservation {
    unread_ledger_behind(MISSING_HEADER, ledger)
}

/// Whether `contents` is a header that names no lineage the decision can
/// trust: a missing header, a broken frame, or a defective row.
const fn names_no_trusted_lineage(contents: &StoreContents) -> bool {
    matches!(
        contents,
        StoreContents::InvalidHeader { .. } | StoreContents::DefectiveHeader(_)
    )
}

/// Reports a missing or defective header beside the ledger relation the
/// snapshot found.
///
/// Such a header names no lineage the decision can trust, so the ledger is
/// never locked or read behind it and needs no grant. A ledger relation of
/// any kind that exists is still evidence, so it is reported as unreadable,
/// never hidden as absent, and a schema without one has no journal. The
/// decision refuses a defective header's foreign identity or network
/// before it looks at the journal.
fn unread_ledger_behind(contents: StoreContents, ledger: Option<Relation>) -> StoreObservation {
    StoreObservation::new(contents)
        .with_journal(ledger_journal(ledger.is_some()))
        .with_rebuild(RebuildState::Absent)
}

/// The journal of a ledger relation that is reported but never read:
/// unreadable when the relation exists, and absent otherwise.
const fn ledger_journal(present: bool) -> JournalState {
    if present {
        JournalState::Unreadable
    } else {
        JournalState::Absent
    }
}

/// Reads the ledger of a store whose header is a canonical store's or a
/// wallet's, locking it only now, immediately before the read, and after the
/// header, which stays locked.
///
/// Such a header without a readable ledger cannot show that no step is
/// unfinished. Reporting the journal as unreadable keeps the identity and
/// network checks ahead of it.
async fn read_store_ledger(
    txn: &Transaction<'_>,
    scope: &Scope<'_>,
    header_table: &SnapshotTable,
    ledger: Option<Relation>,
    header: StoreHeader,
) -> Result<JournalState, PostgresStoreError> {
    let ledger = match ledger.filter(|ledger| ledger.is_readable_table()) {
        Some(ledger) => {
            SnapshotTable::find(txn, scope, LEDGER_TABLE, ledger, LEDGER_COLUMNS).await?
        }
        None => None,
    };
    let Some(ledger) = ledger else {
        return Ok(JournalState::Unreadable);
    };
    read_ledger(txn, &ledger, header_table, header).await
}

/// A metadata table inspection reads, as the snapshot's catalogs record it.
struct SnapshotTable {
    /// The schema the snapshot found the table in.
    schema: String,
    name: &'static str,
    /// The schema-qualified name every statement uses for the table.
    qualified: String,
    relation: Relation,
    /// The columns inspection reads, by name and catalog type.
    columns: &'static [(&'static str, &'static str)],
    /// Each of those columns' `attnum`, in the same order.
    attnums: Vec<i16>,
    /// Each of those columns' type OID, in the same order.
    type_oids: Vec<u32>,
    /// The relations the caller's transaction locked before inspection.
    held_before: Vec<u32>,
}

impl SnapshotTable {
    /// The snapshot's record of `relation`, or `None` when it lacks one of
    /// `columns` or computes one on read. Added columns are ignored.
    ///
    /// PostgreSQL 18 computes a virtual generated column from its expression
    /// whenever a statement reads it, and `ALTER COLUMN ... SET EXPRESSION`
    /// changes that expression without changing the table's storage or the
    /// column's name, number, or type, so no lock check could see the
    /// change. A read column must hold its values in the table's storage.
    async fn find(
        txn: &Transaction<'_>,
        scope: &Scope<'_>,
        name: &'static str,
        relation: Relation,
        columns: &'static [(&'static str, &'static str)],
    ) -> Result<Option<Self>, PostgresStoreError> {
        let rows = txn
            .query_typed(
                "SELECT a.attname::text, format_type(a.atttypid, NULL), a.attnum, a.atttypid, \
                        a.attgenerated = 'v' \
                 FROM pg_attribute a \
                 WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped",
                &[(&relation.oid, Type::OID)],
            )
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        let mut found = Vec::with_capacity(rows.len());
        for row in &rows {
            found.push((
                catalog_field::<String>(row, 0)?,
                catalog_field::<String>(row, 1)?,
                catalog_field::<i16>(row, 2)?,
                catalog_field::<u32>(row, 3)?,
                catalog_field::<bool>(row, 4)?,
            ));
        }
        let schema = scope.schema;
        let mut table = Self {
            schema: schema.to_owned(),
            name,
            qualified: format!("\"{schema}\".{name}"),
            relation,
            columns,
            attnums: Vec::with_capacity(columns.len()),
            type_oids: Vec::with_capacity(columns.len()),
            held_before: scope.held_before.to_vec(),
        };
        for (column, kind) in columns {
            let Some((_, _, attnum, type_oid, _)) =
                found
                    .iter()
                    .find(|(found_name, found_kind, _, _, computed)| {
                        found_name == column && found_kind == kind && !computed
                    })
            else {
                return Ok(None);
            };
            table.attnums.push(*attnum);
            table.type_oids.push(*type_oid);
        }
        Ok(Some(table))
    }

    /// Locks the table and reads at most `row_limit` rows of `select_list`,
    /// which reads only [`Self::columns`] and takes no parameters.
    ///
    /// `bound` holds every metadata table this transaction has read, this
    /// one included. The read names the table as [`Self::qualified`], and a
    /// schema renamed after [`Self::lock_unchanged`] can lead that name to
    /// another table, and no lock inspection holds prevents that. The read
    /// therefore proves which table its name led to. A statement locks every
    /// relation its names resolve to while it is parsed, planned, or
    /// replanned, and before it runs, and keeps those locks until the
    /// transaction ends. The proof holds when the transaction has locks
    /// only on `bound` and on catalogs.
    ///
    /// After the read, the proof runs on its own, over the same locks, and
    /// that is the check inspection relies on: it runs whatever plan the
    /// read got, and a name that led to any other relation, even one with
    /// no rows, left that relation locked.
    ///
    /// The read's `WHERE` clause also carries the proof, as a subquery that
    /// refers to nothing the read scans, so that the other relation's rows
    /// are not read at all. PostgreSQL does not promise where it evaluates
    /// such a subquery. On PostgreSQL 17 and 18 the planner places it in
    /// this single-table read as an `InitPlan` that a one-time filter above
    /// the scan evaluates before the scan begins, so when the proof fails
    /// the scan never starts and none of the read's casts or functions runs
    /// over the other relation's rows. A read the filter stopped returns no
    /// row, which the proof after the read tells from an empty table.
    ///
    /// A statement that fails never reaches the proof after it, and a name
    /// that led elsewhere can fail it with that relation's error while the
    /// statement is parsed or planned, before the filter runs: a missing
    /// cast, a denied grant, or a built-in conversion of a view's constant
    /// that planning folds.
    /// The lock, its checks, and the read run inside a savepoint, so
    /// [`Self::failed_statement`] can still ask whether the table kept its
    /// name.
    ///
    /// Relations the caller's transaction locked before inspection began,
    /// [`Scope::held_before`], also pass both proofs: their locks predate
    /// every name lookup inspection makes.
    async fn read(
        &self,
        txn: &Transaction<'_>,
        bound: &[u32],
        select_list: &str,
        row_limit: i64,
    ) -> Result<Vec<Row>, PostgresStoreError> {
        let bound: Vec<u32> = bound.iter().chain(&self.held_before).copied().collect();
        let bound = bound.as_slice();
        let statement = format!(
            "SELECT {select_list} FROM ONLY {} WHERE (SELECT {}) LIMIT $2",
            self.qualified,
            locks_only_on("$1"),
        );
        txn.batch_execute(&format!("SAVEPOINT {READ_SAVEPOINT}"))
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        let params: [(&(dyn ToSql + Sync), Type); 2] =
            [(&bound, Type::OID_ARRAY), (&row_limit, Type::INT8)];
        let rows = match self.lock_and_read(txn, bound, &statement, &params).await {
            Ok(rows) => rows,
            Err(failure) => return Err(self.failed_statement(txn, failure).await),
        };
        // Releasing a savepoint keeps every lock taken since in the
        // transaction, so the proof below sees them.
        txn.batch_execute(&format!("RELEASE SAVEPOINT {READ_SAVEPOINT}"))
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        let confirmed = txn
            .query_typed_one(
                &format!("SELECT {}", locks_only_on("$1")),
                &[(&bound, Type::OID_ARRAY)],
            )
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        if catalog_field::<bool>(&confirmed, 0)? {
            Ok(rows)
        } else {
            Err(changed_after_snapshot(&self.qualified))
        }
    }

    async fn lock_and_read(
        &self,
        txn: &Transaction<'_>,
        bound: &[u32],
        statement: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> Result<Vec<Row>, PostgresStoreError> {
        self.lock_unchanged(txn, bound).await?;
        checkpoint(self.name).await;
        txn.query_typed(statement, params)
            .await
            .map_err(|error| self.lookup_error(&error))
    }

    /// Classifies a statement of [`Self::read`] that failed.
    ///
    /// Only a data exception (SQLSTATE class `22`) or an access rule
    /// violation (class `42`) can come from the relation a name led to,
    /// while the read is parsed or planned and before its proof runs: a
    /// missing cast, a denied grant, or a value PostgreSQL computes from
    /// that relation's definition while planning. For those, the savepoint
    /// is rolled back and the current
    /// catalog is asked whether the snapshot's table still has its schema
    /// and name. When it does, the name led to this table and the error is
    /// its own; when it does not, or the table is gone, the attempt read a
    /// change. Every other failure, such as a deadlock, a statement timeout,
    /// a cancellation, or a lost connection, is returned as it is without
    /// another statement.
    ///
    /// The question asks the catalog about the snapshot's OID, so it needs
    /// no grant, resolves no name, and takes no lock. Rolling back releases
    /// any lock the failed statement took, which is why the answer cannot
    /// come from the lock proof. A name changed and changed back between the
    /// failure and the question, or a question that fails itself, leaves the
    /// error as it is.
    async fn failed_statement(
        &self,
        txn: &Transaction<'_>,
        failure: PostgresStoreError,
    ) -> PostgresStoreError {
        let PostgresStoreError::Sql {
            code: Some(code), ..
        } = &failure
        else {
            return failure;
        };
        if !(code.starts_with("22") || code.starts_with("42")) {
            return failure;
        }
        match self.keeps_its_name(txn).await {
            Ok(true) | Err(_) => failure,
            Ok(false) => changed_after_snapshot(&self.qualified),
        }
    }

    /// Whether the snapshot's table still has its schema and name in the
    /// current catalog, after rolling back the failed statement.
    async fn keeps_its_name(&self, txn: &Transaction<'_>) -> Result<bool, PostgresStoreError> {
        txn.batch_execute(&format!("ROLLBACK TO SAVEPOINT {READ_SAVEPOINT}"))
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        let current = txn
            .query_typed_one(
                "SELECT (pg_identify_object_as_address('pg_class'::regclass, $1, 0)).object_names \
                        = ARRAY[$2, $3]::text[]",
                &[
                    (&self.relation.oid, Type::OID),
                    (&self.schema, Type::TEXT),
                    (&self.name, Type::TEXT),
                ],
            )
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        Ok(catalog_field::<Option<bool>>(&current, 0)? == Some(true))
    }

    /// Locks the table and proves that its name still leads to the
    /// snapshot's table, with the snapshot's storage and columns.
    ///
    /// The snapshot's catalogs give the table's identity, storage, and
    /// columns as the snapshot sees them, but a statement resolves names
    /// against the current catalog. `ACCESS SHARE` conflicts only with
    /// `ACCESS EXCLUSIVE`. It waits for a transaction that holds that lock,
    /// such as a `TRUNCATE`, a table rewrite, a table or column rename or
    /// retype, or a drop, and blocks new ones until the transaction ends, so
    /// once it is held the table's storage and the read columns cannot
    /// change. Operations that take a weaker lock or none, such as
    /// `CREATE INDEX` or a grant, still proceed. The check then compares the
    /// current catalog with the snapshot:
    ///
    /// - The name resolves to the snapshot's OID, and that relation keeps
    ///   the snapshot's storage. A table renamed away and replaced keeps its
    ///   OID and storage but no longer owns the name; a truncated or
    ///   rewritten one keeps its name and OID but not its storage.
    /// - Each column the snapshot found keeps its name at its `attnum`, and
    ///   the name resolves to the snapshot's type. A column renamed or
    ///   retyped without a rewrite keeps the table's storage, and the read
    ///   would otherwise take another column's values under the name.
    /// - The transaction holds locks only on the tables in `bound` and on
    ///   catalogs, so the lock itself, which resolved the name too, locked
    ///   this table and no other.
    ///
    /// Each lock is taken on its own, in read order, and held until the
    /// transaction ends. The lock needs only the `SELECT` grant the read
    /// needs anyway, and is allowed in a read-only transaction.
    async fn lock_unchanged(
        &self,
        txn: &Transaction<'_>,
        bound: &[u32],
    ) -> Result<(), PostgresStoreError> {
        txn.batch_execute(&format!(
            "LOCK TABLE ONLY {} IN ACCESS SHARE MODE",
            self.qualified
        ))
        .await
        .map_err(|error| self.lookup_error(&error))?;
        let probes = self
            .columns
            .iter()
            .enumerate()
            .map(|(index, (name, _))| format!("b.{name} AS c{index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let probed_types = (0..self.columns.len())
            .map(|index| format!("pg_typeof(o.c{index})::oid"))
            .collect::<Vec<_>>()
            .join(", ");
        // `pg_identify_object_as_address` reads the current catalog, and
        // `pg_typeof` gives the type the name resolves to now; the probe
        // subquery reads no row.
        let current = txn
            .query_typed_one(
                &format!(
                    "SELECT to_regclass($1)::oid, pg_relation_filenode($2), ARRAY[{probed_types}], \
                            ARRAY(SELECT (pg_identify_object_as_address( \
                                           'pg_class'::regclass, $2, u.attnum)).object_names[3] \
                                  FROM unnest($3::int2[]) WITH ORDINALITY AS u (attnum, ord) \
                                  ORDER BY u.ord), \
                            {} \
                     FROM (VALUES (1)) AS one (unit) \
                     LEFT JOIN (SELECT {probes} FROM ONLY {} AS b LIMIT 0) AS o ON true",
                    locks_only_on("$4"),
                    self.qualified,
                ),
                &[
                    (&self.qualified, Type::TEXT),
                    (&self.relation.oid, Type::OID),
                    (&self.attnums, Type::INT2_ARRAY),
                    (&bound, Type::OID_ARRAY),
                ],
            )
            .await
            .map_err(|error| self.lookup_error(&error))?;
        let resolves = catalog_field::<Option<u32>>(&current, 0)? == Some(self.relation.oid);
        let unchanged = catalog_field::<Option<u32>>(&current, 1)? == Some(self.relation.filenode);
        let types_match = catalog_field::<Vec<u32>>(&current, 2)? == self.type_oids;
        let names_match = catalog_field::<Vec<Option<String>>>(&current, 3)?
            .iter()
            .map(Option::as_deref)
            .eq(self.columns.iter().map(|(name, _)| Some(*name)));
        let bound_only = catalog_field::<bool>(&current, 4)?;
        if resolves && unchanged && types_match && names_match && bound_only {
            Ok(())
        } else {
            Err(changed_after_snapshot(&self.qualified))
        }
    }

    /// Maps an error resolving the table's name or columns.
    ///
    /// The snapshot found the table, with its columns, in an existing schema,
    /// so a schema, table, column, or function over a column's type missing
    /// now means the name leads somewhere else since the snapshot.
    fn lookup_error(&self, error: &tokio_postgres::Error) -> PostgresStoreError {
        const MOVED: [SqlState; 5] = [
            SqlState::INVALID_SCHEMA_NAME,
            SqlState::UNDEFINED_TABLE,
            SqlState::WRONG_OBJECT_TYPE,
            SqlState::UNDEFINED_COLUMN,
            SqlState::UNDEFINED_FUNCTION,
        ];
        if error.code().is_some_and(|code| MOVED.contains(code)) {
            changed_after_snapshot(&self.qualified)
        } else {
            PostgresStoreError::sql(OPERATION, error)
        }
    }
}

/// Whether this transaction holds relation locks only on catalogs and on
/// the tables whose OIDs `param` holds, with their indexes, TOAST tables,
/// and TOAST indexes.
///
/// Locks are held until the transaction ends, and a statement locks every
/// relation its names resolve to before it reads any, so a statement that
/// read any other relation leaves its lock behind. A relation's index,
/// created after the snapshot, is not in the snapshot's catalogs and fails
/// the check like any other relation. Catalogs, their indexes and TOAST
/// tables, and the system views have OIDs below `FirstNormalObjectId`, and
/// no user relation does.
fn locks_only_on(param: &str) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM pg_locks l \
                     WHERE l.pid = pg_backend_pid() AND l.locktype = 'relation' \
                       AND l.relation >= '{FIRST_NORMAL_OBJECT_ID}'::oid \
                       AND NOT EXISTS (SELECT 1 FROM pg_class c \
                         WHERE c.oid = ANY ({param}::oid[]) \
                           AND (l.relation IN (c.oid, c.reltoastrelid) \
                                OR EXISTS (SELECT 1 FROM pg_index i \
                                  WHERE i.indexrelid = l.relation \
                                    AND i.indrelid IN (c.oid, c.reltoastrelid)))))"
    )
}

#[cfg(test)]
type CheckpointHook = std::sync::Arc<
    dyn Fn(&'static str) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync,
>;

#[cfg(test)]
tokio::task_local! {
    /// Runs at each checkpoint of an inspection in this task, so a test can
    /// commit a change at an exact point between two inspection statements.
    static CHECKPOINT: CheckpointHook;
}

/// A point between two statements of an inspection attempt, where a test
/// may commit a change.
///
/// `attempt` comes before the attempt's snapshot, `snapshot` right after it
/// is taken, and a metadata table's name just before that table is read.
#[cfg(test)]
async fn checkpoint(label: &'static str) {
    if let Ok(hook) = CHECKPOINT.try_with(std::sync::Arc::clone) {
        hook(label).await;
    }
}

/// Outside tests, a checkpoint does nothing.
#[cfg(not(test))]
#[allow(
    clippy::unused_async,
    reason = "the test build awaits a hook at the same call sites"
)]
async fn checkpoint(_label: &'static str) {}

/// A metadata table or its schema changed between the snapshot and the
/// current catalog. Retrying takes a snapshot that sees the change.
fn changed_after_snapshot(object: &str) -> PostgresStoreError {
    PostgresStoreError::SerializationFailure {
        operation: OPERATION,
        detail: format!("{object} changed after the inspection snapshot"),
    }
}

/// Whether the schema `ns` holds any object at all; one that holds none is a
/// fresh destination.
///
/// Every catalog with a namespace column is checked directly, such as
/// `pg_collation` and `pg_statistic_ext`, whose objects need no relation in
/// the schema. Any other object that records a dependency on the namespace
/// counts too, so a kind a later PostgreSQL adds is not taken for emptiness.
/// Default privileges and schema publications record such a dependency
/// without putting an object in the schema, so they leave it empty. Implicit
/// array types and row types are skipped because their base type or
/// relation is checked. Each test stops at its first match, and the
/// dependency test reads `pg_depend` through its reference index.
const NAMESPACE_OBJECTS: &str = "(EXISTS (SELECT 1 FROM pg_class c JOIN ns ON ns.oid = c.relnamespace) \
     OR EXISTS (SELECT 1 FROM pg_proc p JOIN ns ON ns.oid = p.pronamespace) \
     OR EXISTS (SELECT 1 FROM pg_type t JOIN ns ON ns.oid = t.typnamespace \
                WHERE t.typrelid = 0 \
                  AND NOT EXISTS (SELECT 1 FROM pg_type e \
                    WHERE e.oid = t.typelem AND e.typarray = t.oid)) \
     OR EXISTS (SELECT 1 FROM pg_collation o JOIN ns ON ns.oid = o.collnamespace) \
     OR EXISTS (SELECT 1 FROM pg_conversion o JOIN ns ON ns.oid = o.connamespace) \
     OR EXISTS (SELECT 1 FROM pg_operator o JOIN ns ON ns.oid = o.oprnamespace) \
     OR EXISTS (SELECT 1 FROM pg_opclass o JOIN ns ON ns.oid = o.opcnamespace) \
     OR EXISTS (SELECT 1 FROM pg_opfamily o JOIN ns ON ns.oid = o.opfnamespace) \
     OR EXISTS (SELECT 1 FROM pg_extension o JOIN ns ON ns.oid = o.extnamespace) \
     OR EXISTS (SELECT 1 FROM pg_statistic_ext o JOIN ns ON ns.oid = o.stxnamespace) \
     OR EXISTS (SELECT 1 FROM pg_ts_config o JOIN ns ON ns.oid = o.cfgnamespace) \
     OR EXISTS (SELECT 1 FROM pg_ts_dict o JOIN ns ON ns.oid = o.dictnamespace) \
     OR EXISTS (SELECT 1 FROM pg_ts_parser o JOIN ns ON ns.oid = o.prsnamespace) \
     OR EXISTS (SELECT 1 FROM pg_ts_template o JOIN ns ON ns.oid = o.tmplnamespace) \
     OR EXISTS (SELECT 1 FROM pg_constraint o JOIN ns ON ns.oid = o.connamespace) \
     OR EXISTS (SELECT 1 FROM pg_depend d JOIN ns ON ns.oid = d.refobjid \
                WHERE d.refclassid = 'pg_namespace'::regclass \
                  AND d.classid NOT IN ('pg_default_acl'::regclass, \
                                        'pg_publication_namespace'::regclass)))";

/// A relation under one of the metadata names, as the snapshot's catalogs
/// record it.
#[derive(Clone, Copy)]
struct Relation {
    /// `pg_class.relkind`.
    kind: i8,
    oid: u32,
    /// `pg_class.relfilenode`, which `TRUNCATE` and every table rewrite
    /// replace.
    filenode: u32,
    /// Whether another table inherits from it or is a partition of it.
    has_children: bool,
    /// Whether `pg_class.relpersistence` is `p`: a permanent, WAL-logged
    /// relation. PostgreSQL empties an `UNLOGGED` table after a crash.
    permanent: bool,
}

impl Relation {
    /// Whether inspection can read the relation's rows as one snapshot that
    /// survives a crash: a permanent ordinary table with no children, so its
    /// own storage holds every row and shows any rewrite. The owner
    /// provisions the header and ledger this way; any other shape is an
    /// unrecognized layout.
    ///
    /// An `UNLOGGED` table is emptied after a crash while a logged one keeps
    /// its rows, so an unlogged ledger could lose an unfinished step beside
    /// a header that remains, and an unlogged header could lose the store's
    /// identity. Switching a table between logged and unlogged rewrites it,
    /// so the lock check sees that change after the snapshot.
    fn is_readable_table(self) -> bool {
        self.kind == b'r'.cast_signed() && !self.has_children && self.permanent
    }
}

/// The facts about a schema namespace that classification needs, read from
/// the catalogs in two bounded queries of one snapshot.
struct Census {
    namespace_exists: bool,
    holds_objects: bool,
    header: Option<Relation>,
    ledger: Option<Relation>,
}

impl Census {
    /// Reads the census of `schema` and requires `USAGE` on it when it exists.
    ///
    /// The catalogs list a schema's objects to any role, but only a role that
    /// can use the schema may classify it; otherwise a missing grant would
    /// become an empty or unrecognized observation. An
    /// existing schema without `USAGE` is therefore an
    /// `insufficient_privilege` error. A missing schema has no grant to
    /// check.
    ///
    /// The snapshot lists the namespace, but `has_schema_privilege` reads the
    /// current catalog, where a schema dropped since the snapshot has no
    /// grant at all and the check is null for any role but a superuser. That
    /// schema changed after the snapshot, a retryable serialization failure,
    /// never a denial.
    async fn read(txn: &Transaction<'_>, schema: &str) -> Result<Self, PostgresStoreError> {
        let names = [HEADER_TABLE, LEDGER_TABLE];
        // At most one row per name: a namespace holds one relation per name.
        let relations = txn
            .query_typed(
                "SELECT c.relname::text, c.relkind, c.oid, c.relfilenode, \
                        EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhparent = c.oid), \
                        c.relpersistence = 'p' \
                 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = ANY ($2)",
                &[(&schema, Type::TEXT), (&names.as_slice(), Type::TEXT_ARRAY)],
            )
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        checkpoint("snapshot").await;
        let row = txn
            .query_typed_one(
                &format!(
                    "WITH ns AS (SELECT oid FROM pg_namespace WHERE nspname = $1) \
                 SELECT EXISTS (SELECT 1 FROM ns), \
                        (SELECT has_schema_privilege(ns.oid, 'USAGE') FROM ns), \
                        {NAMESPACE_OBJECTS}"
                ),
                &[(&schema, Type::TEXT)],
            )
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        let namespace_exists: bool = catalog_field(&row, 0)?;
        match (namespace_exists, catalog_field::<Option<bool>>(&row, 1)?) {
            (false, _) | (true, Some(true)) => {}
            (true, Some(false)) => {
                return Err(PostgresStoreError::Sql {
                    operation: OPERATION,
                    code: Some(SqlState::INSUFFICIENT_PRIVILEGE.code().to_owned()),
                    detail: format!("permission denied for schema {schema}"),
                });
            }
            (true, None) => return Err(changed_after_snapshot(&format!("schema \"{schema}\""))),
        }
        let mut census = Self {
            namespace_exists,
            holds_objects: catalog_field(&row, 2)?,
            header: None,
            ledger: None,
        };
        for found in &relations {
            let relation = Relation {
                kind: catalog_field(found, 1)?,
                oid: catalog_field(found, 2)?,
                filenode: catalog_field(found, 3)?,
                has_children: catalog_field(found, 4)?,
                permanent: catalog_field(found, 5)?,
            };
            let slot = match catalog_field::<&str>(found, 0)? {
                HEADER_TABLE => &mut census.header,
                LEDGER_TABLE => &mut census.ledger,
                _ => continue,
            };
            *slot = Some(relation);
        }
        Ok(census)
    }
}

/// Reads a catalog or metadata column, whose type the statement fixes, as
/// an error rather than a panic if it ever differs or cannot be decoded.
///
/// The error is not retried, and it names the column and the decoding
/// failure, never the value.
fn catalog_field<'row, T: FromSql<'row>>(
    row: &'row Row,
    index: usize,
) -> Result<T, PostgresStoreError> {
    row.try_get(index)
        .map_err(|error| PostgresStoreError::sql(OPERATION, &error))
}

/// Reads the header table.
///
/// Every value is a built-in type, whatever the column it comes from, so a
/// name that leads to another table's columns cannot make the client look
/// up a custom type, which would prepare a named statement on the
/// connection. Such a read fails its lock check before any value is used.
async fn read_header(
    txn: &Transaction<'_>,
    table: &SnapshotTable,
) -> Result<StoreContents, PostgresStoreError> {
    let rows = table
        .read(
            txn,
            &[table.relation.oid],
            &format!(
                "left(identity, {HEADER_TEXT_LIMIT}), left(network, {HEADER_TEXT_LIMIT}), \
                 schema_version::int4, compat_floor::int4"
            ),
            2,
        )
        .await?;
    // Every row the bounded read returned is decoded before the count is
    // judged. A value the client cannot decode is a read error, not an
    // unrecognized header: reporting it as unrecognized would hide a foreign
    // identity or network that reads on its own and recommend a rebuild.
    let fields = rows
        .iter()
        .map(header_fields)
        .collect::<Result<Vec<_>, _>>()?;
    // The header is one row. The owner creates the frozen table only to
    // hold it, so an empty one is a 1.x store missing its required header.
    // More than one row cannot name a single store, and is not missing one.
    let (identity, network, schema_version, compat_floor) =
        match <[HeaderFields; 1]>::try_from(fields) {
            Ok([fields]) => fields,
            Err(fields) if fields.is_empty() => return Ok(MISSING_HEADER),
            Err(_) => return Ok(StoreContents::Unrecognized),
        };
    // A null reads as an empty name or as schema 0, so it is a defect, and
    // a defective row keeps the identity and network it names on their own:
    // the decision refuses a foreign one as foreign before the defect.
    Ok(StoreContents::from_postgres_header_row(
        identity.as_deref().unwrap_or_default(),
        network.as_deref().unwrap_or_default(),
        schema_version.unwrap_or_default(),
        compat_floor.unwrap_or_default(),
    ))
}

type HeaderFields = (Option<String>, Option<String>, Option<i32>, Option<i32>);

/// Decodes the header row. A null is `None`, which the caller reads as a
/// defect; only a value the client cannot decode is an error.
fn header_fields(row: &Row) -> Result<HeaderFields, PostgresStoreError> {
    Ok((
        catalog_field(row, 0)?,
        catalog_field(row, 1)?,
        catalog_field(row, 2)?,
        catalog_field(row, 3)?,
    ))
}

/// One decoded ledger row.
#[derive(Clone, Copy)]
struct LedgerStep {
    step: MigrationJournal,
    finished: bool,
}

/// Reads the whole ledger and checks it against the header.
///
/// Each finished step raises the schema, so a consistent ledger for schema S
/// holds at most `S - 1` finished steps and one unfinished step. Reading one
/// more row than that is enough to prove a ledger inconsistent. The read is
/// unordered, so `LIMIT` stops the scan early: the count check needs no
/// particular rows, and [`ledger_state`] sorts the history itself. Every
/// value is a built-in type, as in [`read_header`], and the step class is
/// read up to [`STEP_CLASS_TEXT_LIMIT`] characters.
async fn read_ledger(
    txn: &Transaction<'_>,
    table: &SnapshotTable,
    header_table: &SnapshotTable,
    header: StoreHeader,
) -> Result<JournalState, PostgresStoreError> {
    let row_limit = i64::from(header.schema().get()) + 1;
    let rows = table
        .read(
            txn,
            &[header_table.relation.oid, table.relation.oid],
            &format!(
                "from_schema::int4, to_schema::int4, compat_floor::int4, \
                 CASE WHEN octet_length(step_checksum) = 32 THEN step_checksum::bytea END, \
                 completed_units::int8, total_units::int8, \
                 left(step_compatibility, {STEP_CLASS_TEXT_LIMIT}), finished_at IS NOT NULL"
            ),
            row_limit,
        )
        .await?;
    // Every row the bounded read returned is decoded before any is judged,
    // so a malformed row, or a malformed field beside one, cannot hide a
    // value the client failed to decode, which is a read error.
    let mut steps = Vec::with_capacity(rows.len());
    for row in &rows {
        steps.push(ledger_step(row)?);
    }
    if !i64::try_from(steps.len()).is_ok_and(|count| count < row_limit) {
        return Ok(JournalState::Unreadable);
    }
    let Some(steps) = steps.into_iter().collect::<Option<Vec<_>>>() else {
        return Ok(JournalState::Unreadable);
    };
    Ok(ledger_state(header, &steps))
}

/// Decodes one ledger row, or `None` when a field holds a null or a value
/// no step can have.
///
/// Every field is fetched before any is checked. A value the client cannot
/// decode is an error naming its column, never an unreadable journal:
/// reporting it as unreadable would recommend journal recovery instead of
/// checking the connection's encoding.
fn ledger_step(row: &Row) -> Result<Option<LedgerStep>, PostgresStoreError> {
    let from_schema = catalog_field(row, 0)?;
    let to_schema = catalog_field(row, 1)?;
    let compat_floor = catalog_field(row, 2)?;
    let step_checksum = catalog_field(row, 3)?;
    let progress = (catalog_field(row, 4)?, catalog_field(row, 5)?);
    let compatibility = catalog_field::<Option<&str>>(row, 6)?;
    let finished = catalog_field(row, 7)?;
    let step = decode_journal(
        from_schema,
        to_schema,
        compat_floor,
        step_checksum,
        progress,
    );
    Ok(step
        .zip(decode_step_compatibility(compatibility))
        .map(|(step, compatibility)| LedgerStep {
            step: step.with_compatibility(compatibility),
            finished,
        }))
}

/// Decodes a ledger row's `step_compatibility`, which the step's runner
/// copies from its declaration.
///
/// The baseline ledger records the class of every step, so the column
/// never stands for an engine that records none: a null, an empty value,
/// or any value but `blocking` or `online` is undecodable, never read as
/// blocking, and makes the journal unreadable. Reading an online step as
/// blocking would hide a mismatch from the release that declared it.
fn decode_step_compatibility(recorded: Option<&str>) -> Option<StepCompatibility> {
    match recorded? {
        "blocking" => Some(StepCompatibility::Blocking),
        "online" => Some(StepCompatibility::Online),
        _ => None,
    }
}

/// The journal a decoded ledger yields for `header`.
///
/// The finished steps must form one contiguous chain of adjacent steps, each
/// raising the schema by exactly one, with non-decreasing floors and
/// complete progress, ending at the header's schema and floor. A finished
/// online step kept the floor it ran on: its predecessor's floor, or for the
/// first finished step a floor no higher than its source schema, the
/// highest floor a store at that schema can have. A store the
/// owner provisioned directly at its schema has no finished steps, at any
/// schema. Any contradiction, or more than one unfinished step, makes the
/// journal unreadable. A single well-formed unfinished step is reported as
/// recorded, whether or not it continues the header: the shared decision
/// judges a recorded step against the header and this binary's steps.
fn ledger_state(header: StoreHeader, steps: &[LedgerStep]) -> JournalState {
    let mut finished = Vec::new();
    let mut unfinished = Vec::new();
    for entry in steps {
        if entry.finished {
            finished.push(entry.step);
        } else {
            unfinished.push(entry.step);
        }
    }
    finished.sort_by_key(|step| (step.from(), step.to()));
    if !finished_history_matches(header, &finished) {
        return JournalState::Unreadable;
    }
    match unfinished.as_slice() {
        [] => JournalState::Absent,
        [step] => JournalState::Recorded(*step),
        // Two unfinished steps contradict each other.
        _ => JournalState::Unreadable,
    }
}

/// Returns whether a finished ledger row's decoded progress is consistent:
/// untracked (`None`) or complete (`completed_units == total_units`).
pub(crate) fn finished_progress_is_consistent(progress: Option<StepProgress>) -> bool {
    progress.is_none_or(|progress| progress.completed_units() == progress.total_units())
}

fn finished_history_matches(header: StoreHeader, finished: &[MigrationJournal]) -> bool {
    let Some(last) = finished.last() else {
        return true;
    };
    let chained = finished.windows(2).all(|pair| match pair {
        [earlier, later] => {
            let adjacent = earlier.to() == later.from();
            let floor_holds = if later.compatibility() == StepCompatibility::Online {
                earlier.compat_floor() == later.compat_floor()
            } else {
                earlier.compat_floor() <= later.compat_floor()
            };
            adjacent && floor_holds
        }
        _ => false,
    });
    let first_floor_holds = finished.first().is_none_or(|first| {
        first.compatibility() != StepCompatibility::Online || first.compat_floor() <= first.from()
    });
    let complete = finished.iter().all(|step| {
        let adjacent = step.from().get().checked_add(1) == Some(step.to().get());
        adjacent && finished_progress_is_consistent(step.progress())
    });
    let reaches_header =
        (last.to(), last.compat_floor()) == (header.schema(), header.compat_floor());
    chained && first_floor_holds && complete && reaches_header
}

/// SQL boolean asserting that finished ledger rows match
/// [`finished_history_matches`].
///
/// Checks the rows of `{schema}.schema_migrations_v1` against a store header
/// at `(header_schema_expr, header_floor_expr)` using the same invariants as
/// [`read_ledger`].
fn finished_history_consistent_sql(
    schema: &str,
    header_schema_expr: &str,
    header_floor_expr: &str,
) -> String {
    format!(
        "(NOT EXISTS ( \
              SELECT 1 FROM ONLY \"{schema}\".{LEDGER_TABLE} \
              WHERE finished_at IS NOT NULL) \
          OR (SELECT COALESCE(pg_catalog.bool_and(COALESCE( \
                  step.from_schema IS NOT NULL \
                  AND step.from_schema BETWEEN 1 AND 65534 \
                  AND step.to_schema IS NOT NULL \
                  AND step.to_schema = step.from_schema + 1 \
                  AND step.compat_floor IS NOT NULL \
                  AND step.compat_floor BETWEEN 1 AND step.to_schema \
                  AND step.step_checksum IS NOT NULL \
                  AND pg_catalog.octet_length(step.step_checksum) = 32 \
                  AND step.step_compatibility IN ('blocking', 'online') \
                  AND ((step.completed_units IS NULL AND step.total_units IS NULL) \
                       OR (step.completed_units IS NOT NULL \
                           AND step.total_units IS NOT NULL \
                           AND step.completed_units > 0 \
                           AND step.completed_units = step.total_units)) \
                  AND (step.rn > 1 \
                       OR step.step_compatibility <> 'online' \
                       OR step.compat_floor <= step.from_schema) \
                  AND (step.rn = 1 \
                       OR (step.prev_to = step.from_schema \
                           AND CASE WHEN step.step_compatibility = 'online' \
                               THEN step.prev_floor = step.compat_floor \
                               ELSE step.prev_floor <= step.compat_floor END)) \
                  AND (step.rn < step.total_rows \
                       OR (step.to_schema = {header_schema_expr} \
                           AND step.compat_floor = {header_floor_expr})), \
                  FALSE)), FALSE) \
              FROM ( \
                  SELECT from_schema, to_schema, compat_floor, step_checksum, \
                         step_compatibility, completed_units, total_units, \
                         pg_catalog.row_number() OVER w AS rn, \
                         pg_catalog.count(*) OVER () AS total_rows, \
                         pg_catalog.lag(to_schema) OVER w AS prev_to, \
                         pg_catalog.lag(compat_floor) OVER w AS prev_floor \
                  FROM ONLY \"{schema}\".{LEDGER_TABLE} \
                  WHERE finished_at IS NOT NULL \
                  WINDOW w AS (ORDER BY from_schema ASC NULLS LAST, to_schema ASC NULLS LAST) \
              ) step))"
    )
}

/// SQL boolean matching [`JournalState::Absent`] for a plain ledger.
///
/// Holds when `{schema}.schema_migrations_v1` has no unfinished row and its
/// finished history leads to `(header_schema_expr, header_floor_expr)`.
pub(crate) fn ledger_is_absent_sql(
    schema: &str,
    header_schema_expr: &str,
    header_floor_expr: &str,
) -> String {
    format!(
        "(NOT EXISTS ( \
              SELECT 1 FROM ONLY \"{schema}\".{LEDGER_TABLE} \
              WHERE finished_at IS NULL) \
          AND {})",
        finished_history_consistent_sql(schema, header_schema_expr, header_floor_expr),
    )
}

/// SQL boolean matching a ledger that keeps a serving reader open.
///
/// Requires a consistent finished history leading to
/// `(header_schema_expr, header_floor_expr)`, plus either no unfinished row or
/// exactly one well-formed unfinished `online` step from that header.
pub(crate) fn ledger_admits_serving_reader_sql(
    schema: &str,
    header_schema_expr: &str,
    header_floor_expr: &str,
) -> String {
    format!(
        "({} \
          AND (NOT EXISTS ( \
                   SELECT 1 FROM ONLY \"{schema}\".{LEDGER_TABLE} \
                   WHERE finished_at IS NULL) \
               OR (SELECT pg_catalog.count(*) = 1 \
                      AND COALESCE(pg_catalog.bool_and(COALESCE( \
                              step.from_schema = {header_schema_expr} \
                              AND step.to_schema = step.from_schema + 1 \
                              AND step.to_schema <= 65535 \
                              AND step.compat_floor = {header_floor_expr} \
                              AND step.step_checksum IS NOT NULL \
                              AND pg_catalog.octet_length(step.step_checksum) = 32 \
                              AND step.step_compatibility = 'online' \
                              AND ((step.completed_units IS NULL AND step.total_units IS NULL) \
                                   OR (step.completed_units IS NOT NULL \
                                       AND step.total_units IS NOT NULL \
                                       AND step.completed_units >= 0 \
                                       AND step.total_units > 0 \
                                       AND step.completed_units <= step.total_units)), \
                              FALSE)), FALSE) \
                   FROM ONLY \"{schema}\".{LEDGER_TABLE} step \
                   WHERE step.finished_at IS NULL)))",
        finished_history_consistent_sql(schema, header_schema_expr, header_floor_expr),
    )
}

fn decode_journal(
    from_schema: Option<i32>,
    to_schema: Option<i32>,
    compat_floor: Option<i32>,
    step_checksum: Option<Vec<u8>>,
    (completed_units, total_units): (Option<i64>, Option<i64>),
) -> Option<MigrationJournal> {
    let schema = |recorded: Option<i32>| {
        recorded
            .and_then(|recorded| u16::try_from(recorded).ok())
            .and_then(SchemaVersion::new)
    };
    let checksum: [u8; 32] = step_checksum?.try_into().ok()?;
    let journal = MigrationJournal::new(
        schema(from_schema)?,
        schema(to_schema)?,
        schema(compat_floor)?,
        checksum,
    )?;
    match (completed_units, total_units) {
        (None, None) => Some(journal),
        (Some(completed), Some(total)) => {
            let progress =
                StepProgress::new(u64::try_from(completed).ok()?, u64::try_from(total).ok()?)?;
            Some(journal.with_progress(progress))
        }
        (Some(_), None) | (None, Some(_)) => None,
    }
}

#[cfg(test)]
mod concurrent_change_tests;

#[cfg(test)]
mod deadline_tests;

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use secrecy::SecretString;
    use zinder_core::Network;
    use zinder_store::schema_admission::{
        JournalState, MigrationJournal, RebuildState, SchemaVersion, StepCompatibility,
        StepProgress, StoreContents, StoreHeader, StoreIdentity, StoreObservation,
    };

    use super::{
        LedgerStep, OPERATION, catalog_field, decode_journal, decode_step_compatibility,
        inspect_canonical_store_in_txn, inspect_canonical_store_with_pool, ledger_state,
    };
    use crate::PostgresStoreError;
    use crate::connection::{PostgresClientPool, PostgresPoolConfig, ReadDeadline};

    const CHECKSUM: [u8; 32] = [7; 32];

    fn version(number: u16) -> Option<SchemaVersion> {
        SchemaVersion::new(number)
    }

    fn header(schema: u16, floor: u16) -> Option<StoreHeader> {
        StoreHeader::new(
            StoreIdentity::Canonical,
            Network::ZcashRegtest,
            version(schema)?,
            version(floor)?,
        )
    }

    fn step(from: u16, to: u16, floor: u16, finished: bool) -> Option<LedgerStep> {
        Some(LedgerStep {
            step: MigrationJournal::new(version(from)?, version(to)?, version(floor)?, CHECKSUM)?,
            finished,
        })
    }

    fn online(from: u16, to: u16, floor: u16, finished: bool) -> Option<LedgerStep> {
        step(from, to, floor, finished).map(|mut entry| {
            entry.step = entry.step.with_compatibility(StepCompatibility::Online);
            entry
        })
    }

    fn state(header: Option<StoreHeader>, steps: &[Option<LedgerStep>]) -> Option<JournalState> {
        let steps: Option<Vec<LedgerStep>> = steps.iter().copied().collect();
        Some(ledger_state(header?, &steps?))
    }

    #[test]
    fn a_journal_with_invalid_fields_is_unreadable() {
        let checksum = Some(vec![7; 32]);
        let progress = (None, None);
        assert!(decode_journal(Some(1), Some(2), Some(1), checksum.clone(), progress).is_some());
        assert!(decode_journal(Some(2), Some(2), Some(1), checksum.clone(), progress).is_none());
        assert!(decode_journal(Some(0), Some(2), Some(1), checksum.clone(), progress).is_none());
        assert!(decode_journal(Some(1), Some(2), Some(3), checksum.clone(), progress).is_none());
        assert!(decode_journal(None, Some(2), Some(1), checksum.clone(), progress).is_none());
        assert!(decode_journal(Some(1), Some(2), Some(1), Some(vec![7; 31]), progress).is_none());
        assert!(decode_journal(Some(1), Some(2), Some(1), None, progress).is_none());
        assert!(
            decode_journal(Some(1), Some(70_000), Some(1), checksum.clone(), progress).is_none()
        );
        let with_progress = |completed, total| {
            decode_journal(
                Some(1),
                Some(2),
                Some(1),
                checksum.clone(),
                (completed, total),
            )
        };
        assert!(with_progress(Some(3), Some(4)).is_some());
        assert!(with_progress(Some(5), Some(4)).is_none());
        assert!(with_progress(Some(-1), Some(4)).is_none());
        assert!(with_progress(Some(1), None).is_none());
        assert!(with_progress(None, Some(4)).is_none());
        // Untracked progress, including a step with no work units, is null.
        assert!(with_progress(None, None).is_some());
        // A known total is above zero; both ends of the range are valid.
        assert!(with_progress(Some(0), Some(0)).is_none());
        assert!(with_progress(Some(0), Some(1)).is_some());
        assert!(with_progress(Some(1), Some(1)).is_some());
    }

    #[test]
    fn only_a_known_step_class_decodes() {
        assert_eq!(
            decode_step_compatibility(Some("blocking")),
            Some(StepCompatibility::Blocking)
        );
        assert_eq!(
            decode_step_compatibility(Some("online")),
            Some(StepCompatibility::Online)
        );
        // A null is not an engine that records no class: the baseline
        // ledger records every step's class.
        for invalid in [
            None,
            Some(""),
            Some("Online"),
            Some("online "),
            Some("contract"),
        ] {
            assert_eq!(decode_step_compatibility(invalid), None, "{invalid:?}");
        }
    }

    #[test]
    fn a_finished_online_step_kept_the_floor_it_ran_on() {
        // Online after blocking at the same floor, and a first online step
        // whose floor is at most its source schema.
        assert_eq!(
            state(header(3, 1), &[step(1, 2, 1, true), online(2, 3, 1, true)]),
            Some(JournalState::Absent)
        );
        assert_eq!(
            state(header(3, 2), &[online(2, 3, 2, true)]),
            Some(JournalState::Absent)
        );
        // An online step that raised its predecessor's floor, or a first
        // online step whose floor is above its source schema.
        assert_eq!(
            state(header(3, 2), &[step(1, 2, 1, true), online(2, 3, 2, true)]),
            Some(JournalState::Unreadable)
        );
        assert_eq!(
            state(header(3, 3), &[online(2, 3, 3, true)]),
            Some(JournalState::Unreadable)
        );
        // A blocking step may raise the floor, and an unfinished online step
        // is reported as recorded with its class for the decision to judge.
        assert_eq!(
            state(header(3, 2), &[step(1, 2, 1, true), step(2, 3, 2, true)]),
            Some(JournalState::Absent)
        );
        let pending = online(1, 2, 2, false);
        assert_eq!(
            state(header(1, 1), &[pending]),
            pending.map(|entry| JournalState::Recorded(entry.step))
        );
    }

    #[test]
    fn a_consistent_history_ending_at_the_header_is_accepted() {
        // A fresh store at any schema has no history.
        assert_eq!(state(header(1, 1), &[]), Some(JournalState::Absent));
        assert_eq!(state(header(5, 3), &[]), Some(JournalState::Absent));
        assert_eq!(
            state(
                header(4, 2),
                &[
                    step(2, 3, 1, true),
                    step(1, 2, 1, true),
                    step(3, 4, 2, true)
                ]
            ),
            Some(JournalState::Absent)
        );
        // A store provisioned at 2 and upgraded since.
        assert_eq!(
            state(header(4, 2), &[step(3, 4, 2, true), step(2, 3, 2, true)]),
            Some(JournalState::Absent)
        );
        let pending = step(4, 5, 2, false);
        assert_eq!(
            state(header(4, 2), &[step(3, 4, 2, true), pending]),
            pending.map(|entry| JournalState::Recorded(entry.step))
        );
    }

    #[test]
    fn a_history_that_contradicts_itself_or_the_header_is_unreadable() {
        let unreadable = Some(JournalState::Unreadable);
        let cases: [(Option<StoreHeader>, Vec<Option<LedgerStep>>); 11] = [
            // Gapped.
            (header(4, 1), vec![step(1, 2, 1, true), step(3, 4, 1, true)]),
            // Overlapping.
            (header(4, 1), vec![step(1, 3, 1, true), step(2, 4, 1, true)]),
            // A step that skips a schema, alone or after adjacent steps.
            (header(3, 1), vec![step(1, 3, 1, true)]),
            (header(4, 1), vec![step(1, 2, 1, true), step(2, 4, 1, true)]),
            // Duplicate.
            (header(2, 1), vec![step(1, 2, 1, true), step(1, 2, 1, true)]),
            // Decreasing floor.
            (header(3, 1), vec![step(1, 2, 2, true), step(2, 3, 1, true)]),
            // History beyond the header's schema.
            (header(2, 1), vec![step(1, 2, 1, true), step(2, 3, 1, true)]),
            // History short of the header's schema.
            (header(3, 1), vec![step(1, 2, 1, true)]),
            // History ending at another floor.
            (header(2, 2), vec![step(1, 2, 1, true)]),
            // Two unfinished steps.
            (
                header(1, 1),
                vec![step(1, 2, 1, false), step(1, 3, 1, false)],
            ),
            // An unfinished step beside a broken history.
            (
                header(3, 1),
                vec![step(1, 2, 1, true), step(3, 4, 1, false)],
            ),
        ];
        for (index, (header, steps)) in cases.into_iter().enumerate() {
            assert_eq!(state(header, &steps), unreadable, "case {index}");
        }
    }

    #[test]
    fn a_finished_step_with_incomplete_progress_is_unreadable() {
        let incomplete = step(1, 2, 1, true).and_then(|mut entry| {
            entry.step = entry.step.with_progress(StepProgress::new(3, 8)?);
            Some(entry)
        });
        assert_eq!(
            state(header(2, 1), &[incomplete]),
            Some(JournalState::Unreadable)
        );
        let complete = step(1, 2, 1, true).and_then(|mut entry| {
            entry.step = entry.step.with_progress(StepProgress::new(8, 8)?);
            Some(entry)
        });
        assert_eq!(state(header(2, 1), &[complete]), Some(JournalState::Absent));
    }

    #[test]
    fn sql_and_rust_ledger_consistency_predicates_agree_on_progress() {
        let absent_sql =
            super::ledger_is_absent_sql("store", "store.schema_version", "store.compat_floor");
        let serving_sql = super::ledger_admits_serving_reader_sql(
            "store",
            "store.schema_version",
            "store.compat_floor",
        );
        for sql in [&absent_sql, &serving_sql] {
            assert!(sql.contains("step.completed_units > 0"), "{sql}");
            assert!(
                sql.contains("step.completed_units = step.total_units"),
                "{sql}"
            );
            assert!(
                sql.contains("step.to_schema = step.from_schema + 1"),
                "{sql}"
            );
            assert!(sql.contains("pg_catalog.lag(to_schema)"), "{sql}");
            assert!(
                sql.contains("pg_catalog.octet_length(step.step_checksum) = 32"),
                "{sql}"
            );
            assert!(
                sql.contains("step.step_compatibility IN ('blocking', 'online')"),
                "{sql}"
            );
        }
        assert!(
            serving_sql.contains("step.step_compatibility = 'online'"),
            "{serving_sql}"
        );
        assert!(
            serving_sql.contains("step.total_units > 0"),
            "{serving_sql}"
        );

        let untracked = decode_journal(
            Some(1),
            Some(2),
            Some(1),
            Some(CHECKSUM.to_vec()),
            (None, None),
        );
        assert!(
            untracked
                .is_some_and(|journal| super::finished_progress_is_consistent(journal.progress()))
        );
        let partial = decode_journal(
            Some(1),
            Some(2),
            Some(1),
            Some(CHECKSUM.to_vec()),
            (Some(3), Some(8)),
        );
        assert!(
            partial
                .is_some_and(|journal| !super::finished_progress_is_consistent(journal.progress()))
        );
        let equal = decode_journal(
            Some(1),
            Some(2),
            Some(1),
            Some(CHECKSUM.to_vec()),
            (Some(8), Some(8)),
        );
        assert!(
            equal.is_some_and(|journal| super::finished_progress_is_consistent(journal.progress()))
        );
    }

    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn a_session_shadow_cannot_forge_and_no_setting_outlives_inspection() -> eyre::Result<()>
    {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_inspect_session_{}", std::process::id());
        let mut config = PostgresPoolConfig::new(SecretString::from(url), &schema);
        config.max_connections = NonZeroU16::MIN;
        let pool = PostgresClientPool::new(config)?;
        // A temporary table shadows an unqualified catalog name for its
        // session, ahead of `pg_catalog`, and would hide the schema.
        pool.batch_execute(
            "setting up a shadowed session",
            &format!(
                "DROP SCHEMA IF EXISTS {schema} CASCADE;
                 CREATE SCHEMA {schema};
                 CREATE TABLE {schema}.accounts (id INT8);
                 SET search_path = public;
                 SET row_security = on;
                 CREATE TEMP TABLE pg_namespace (oid OID, nspname NAME);"
            ),
        )
        .await?;
        let observation = inspect_canonical_store_with_pool(&pool).await;
        // The same backend keeps its own settings and shadow afterwards.
        let session = pool
            .query_typed(
                "reading session settings",
                "SELECT current_setting('search_path'), current_setting('row_security'), \
                        (SELECT count(*) FROM pg_namespace)",
                &[],
            )
            .await;
        pool.batch_execute(
            "dropping the shadowed schema",
            &format!("DROP SCHEMA {schema} CASCADE; DROP TABLE pg_temp.pg_namespace"),
        )
        .await?;
        assert_eq!(
            observation?,
            StoreObservation::new(StoreContents::Unrecognized)
        );
        let session = session?;
        let [row] = session.as_slice() else {
            return Err(eyre::eyre!("expected one settings row"));
        };
        assert_eq!(row.try_get::<_, &str>(0)?, "public");
        assert_eq!(row.try_get::<_, &str>(1)?, "on");
        assert_eq!(row.try_get::<_, i64>(2)?, 0);
        Ok(())
    }

    /// An inspection inside the caller's transaction pins its settings for
    /// its own statements and puts the caller's back before it returns.
    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn inspecting_in_a_callers_transaction_restores_its_settings() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_inspect_caller_{}", std::process::id());
        let mut config = PostgresPoolConfig::new(SecretString::from(url), &schema);
        config.max_connections = NonZeroU16::MIN;
        let pool = PostgresClientPool::new(config)?;
        pool.batch_execute(
            "setting the caller's session",
            "SET search_path = public; SET row_security = on; SET quote_all_identifiers = on",
        )
        .await?;
        let deadline = ReadDeadline::start(OPERATION, pool.statement_timeout());
        let (observation, settings) = pool
            .with_read_transaction_within(deadline, move |txn| {
                Box::pin(async move {
                    let observation = inspect_canonical_store_in_txn(&txn, &schema).await?;
                    let row = txn
                        .query_typed_one(
                            "SELECT current_setting('search_path'), \
                                    current_setting('row_security'), \
                                    current_setting('quote_all_identifiers')",
                            &[],
                        )
                        .await
                        .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
                    let settings: [String; 3] = [
                        catalog_field(&row, 0)?,
                        catalog_field(&row, 1)?,
                        catalog_field(&row, 2)?,
                    ];
                    Ok((txn, (observation, settings)))
                })
            })
            .await?;
        assert_eq!(observation, StoreObservation::new(StoreContents::Empty));
        assert_eq!(settings, ["public", "on", "on"]);
        Ok(())
    }

    /// `quote_all_identifiers` makes `format_type` quote a type's name, so a
    /// role or database default of `on` must not turn a valid store into an
    /// unrecognized one, which would recommend a rebuild.
    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn quoted_identifiers_do_not_hide_a_valid_store() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_inspect_quoted_{}", std::process::id());
        let mut config = PostgresPoolConfig::new(SecretString::from(url), &schema);
        config.max_connections = NonZeroU16::MIN;
        let pool = PostgresClientPool::new(config)?;
        let network = zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest);
        pool.batch_execute(
            "creating a store in a session that quotes identifiers",
            &format!(
                "DROP SCHEMA IF EXISTS {schema} CASCADE;
                 CREATE SCHEMA {schema};
                 CREATE TABLE {schema}.store_header_v1 (
                     id SMALLINT, identity TEXT, network TEXT,
                     schema_version INT4, compat_floor INT4
                 );
                 CREATE TABLE {schema}.schema_migrations_v1 (
                     from_schema INT4, to_schema INT4, step_compatibility TEXT,
                     finished_at TIMESTAMPTZ, compat_floor INT4,
                     step_checksum BYTEA, completed_units INT8, total_units INT8
                 );
                 INSERT INTO {schema}.store_header_v1 VALUES (1, 'canonical', '{network}', 1, 1);
                 SET quote_all_identifiers = on;"
            ),
        )
        .await?;
        let observation = inspect_canonical_store_with_pool(&pool).await;
        let session = pool
            .query_typed(
                "reading the session setting",
                "SELECT current_setting('quote_all_identifiers')",
                &[],
            )
            .await;
        pool.batch_execute(
            "dropping the quoted schema",
            &format!("DROP SCHEMA {schema} CASCADE"),
        )
        .await?;
        let store_header = header(1, 1).ok_or_else(|| eyre::eyre!("invalid header"))?;
        assert_eq!(
            observation?,
            StoreObservation::new(StoreContents::Header(store_header))
                .with_journal(JournalState::Absent)
                .with_rebuild(RebuildState::Absent)
        );
        let session = session?;
        let [row] = session.as_slice() else {
            return Err(eyre::eyre!("expected one settings row"));
        };
        assert_eq!(row.try_get::<_, &str>(0)?, "on");
        Ok(())
    }

    /// Header text the client cannot decode is a read error, never an
    /// observation.
    ///
    /// Even beside a foreign identity or network that reads on its own,
    /// reporting the row as unrecognized would recommend a rebuild instead
    /// of checking the store path. A second header row must not hide it
    /// either, while the same two rows the client decodes are still
    /// unrecognized.
    ///
    /// A UTF-8 session writes a valid `é`. The pool's only connection then
    /// switches to `LATIN1`, so the server sends `é` as one byte the client
    /// cannot decode as UTF-8. A `client_encoding` in the URL's `options`
    /// does not reach the session, because the client sends its own UTF-8
    /// setting at startup and that one wins.
    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn header_text_the_client_cannot_decode_is_a_read_error_beside_a_readable_foreign_field()
    -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_inspect_decode_{}", std::process::id());
        let mut config = PostgresPoolConfig::new(SecretString::from(url), &schema);
        config.max_connections = NonZeroU16::MIN;
        let pool = PostgresClientPool::new(config)?;
        // A foreign network beside an undecodable identity, a foreign
        // identity beside an undecodable network, and a readable header row
        // before a second one with an undecodable identity. Each entry is
        // the column that fails and the rows' `(identity, network)` values.
        let canonical = "'canonical', 'zcash-regtest'";
        let cases = [
            (0, "('cafémarker', 'zcash-mainnet')".to_owned()),
            (1, "('wallet', 'cafémarker')".to_owned()),
            (0, format!("({canonical}), ('cafémarker', 'zcash-regtest')")),
        ];
        let mut outcomes = Vec::new();
        for (column, rows) in cases {
            let outcome = inspect_header_in_latin1(&pool, &schema, &rows, 1).await;
            outcomes.push((column, outcome));
        }
        // The same duplicate without its multibyte character decodes, and
        // two rows still name no single store.
        let duplicate = inspect_header_in_latin1(
            &pool,
            &schema,
            &format!("({canonical}), ('cafemarker', 'zcash-regtest')"),
            0,
        )
        .await;
        pool.batch_execute(
            "dropping the header schema",
            &format!("DROP SCHEMA {schema} CASCADE"),
        )
        .await?;
        assert_eq!(
            duplicate??,
            StoreObservation::new(StoreContents::Unrecognized)
        );
        for (column, outcome) in outcomes {
            let error = match outcome? {
                Err(error @ PostgresStoreError::Sql { code: None, .. }) => error,
                other => return Err(eyre::eyre!("column {column}: {other:?}")),
            };
            assert!(!error.is_connection_failure(), "column {column}");
            for shown in [error.to_string(), format!("{error:?}")] {
                assert!(shown.contains(&format!("column {column}")), "{shown}");
                assert!(
                    !shown.contains("marker") && !shown.contains("caf"),
                    "{shown}"
                );
            }
        }
        Ok(())
    }

    /// Inspects a header table holding `rows`, each `(identity, network)`
    /// at schema 1, floor 1, in `LATIN1`. The rows hold `multibyte` two-byte
    /// characters.
    async fn inspect_header_in_latin1(
        pool: &PostgresClientPool,
        schema: &str,
        rows: &str,
        multibyte: i32,
    ) -> eyre::Result<Result<StoreObservation, PostgresStoreError>> {
        let tables = format!(
            "CREATE TABLE {schema}.store_header_v1 (
                 id SMALLINT, identity TEXT, network TEXT,
                 schema_version INT4 DEFAULT 1, compat_floor INT4 DEFAULT 1
             );
             INSERT INTO {schema}.store_header_v1 (identity, network) VALUES {rows};"
        );
        let check = format!(
            "SELECT coalesce(sum(octet_length(identity) - length(identity) \
                                 + octet_length(network) - length(network)), 0)::int4 \
             FROM {schema}.store_header_v1"
        );
        inspect_in_latin1(pool, schema, &tables, (&check, multibyte)).await
    }

    /// Ledger text the client cannot decode is a read error, never an
    /// unreadable journal.
    ///
    /// Reporting it as unreadable would recommend journal recovery instead
    /// of checking the connection. A malformed field in the same row, or a
    /// malformed row read before it, must not hide it, while the same
    /// malformed text the client decodes still makes the journal
    /// unreadable. The session switches encoding as in
    /// [`header_text_the_client_cannot_decode_is_a_read_error_beside_a_readable_foreign_field`].
    #[tokio::test]
    #[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
    async fn ledger_text_the_client_cannot_decode_is_a_read_error_beside_malformed_fields()
    -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_inspect_ledger_decode_{}", std::process::id());
        let mut config = PostgresPoolConfig::new(SecretString::from(url), &schema);
        config.max_connections = NonZeroU16::MIN;
        let pool = PostgresClientPool::new(config)?;
        // A canonical store at schema 2, floor 1, whose ledger holds the
        // finished step from 1 to 2 and then the unfinished step from 2 to
        // 3. Each row is `(from, to, class, finished)`.
        let finished = "1, 2, 'blocking', now()";
        let cases = [
            ("otherwise valid", [finished, "2, 3, 'cafémarker', NULL"]),
            (
                "malformed sibling",
                [finished, "NULL, 3, 'cafémarker', NULL"],
            ),
            (
                "malformed earlier row",
                ["1, 2, 'unknown', now()", "2, 3, 'cafémarker', NULL"],
            ),
        ];
        let mut outcomes = Vec::new();
        for (case, rows) in cases {
            let outcome = inspect_ledger_in_latin1(&pool, &schema, rows, 1).await;
            outcomes.push((case, outcome));
        }
        // The same text without its multibyte character decodes, and the
        // journal is unreadable; a known class makes the step recorded.
        let malformed =
            inspect_ledger_in_latin1(&pool, &schema, [finished, "2, 3, 'cafemarker', NULL"], 0)
                .await;
        let recorded =
            inspect_ledger_in_latin1(&pool, &schema, [finished, "2, 3, 'blocking', NULL"], 0).await;
        pool.batch_execute(
            "dropping the ledger schema",
            &format!("DROP SCHEMA {schema} CASCADE"),
        )
        .await?;
        for (case, outcome) in outcomes {
            let error = match outcome? {
                Err(error @ PostgresStoreError::Sql { code: None, .. }) => error,
                other => return Err(eyre::eyre!("{case}: {other:?}")),
            };
            assert!(!error.is_connection_failure(), "{case}");
            for shown in [error.to_string(), format!("{error:?}")] {
                assert!(shown.contains("column 6"), "{case}: {shown}");
                assert!(
                    !shown.contains("marker") && !shown.contains("caf"),
                    "{case}: {shown}"
                );
            }
        }
        let store_header = header(2, 1).ok_or_else(|| eyre::eyre!("invalid header"))?;
        let observed = |journal| {
            StoreObservation::new(StoreContents::Header(store_header))
                .with_journal(journal)
                .with_rebuild(RebuildState::Absent)
        };
        assert_eq!(malformed??, observed(JournalState::Unreadable));
        let step = MigrationJournal::new(
            version(2).ok_or_else(|| eyre::eyre!("schema 0"))?,
            version(3).ok_or_else(|| eyre::eyre!("schema 0"))?,
            version(1).ok_or_else(|| eyre::eyre!("schema 0"))?,
            CHECKSUM,
        )
        .ok_or_else(|| eyre::eyre!("invalid step"))?;
        assert_eq!(recorded??, observed(JournalState::Recorded(step)));
        Ok(())
    }

    /// Inspects a canonical Regtest store at schema 2, floor 1, in `LATIN1`.
    ///
    /// Its ledger holds `rows`, each `(from, to, class, finished)` with
    /// floor 1 and a valid checksum. The rows' classes hold `multibyte`
    /// two-byte characters.
    async fn inspect_ledger_in_latin1(
        pool: &PostgresClientPool,
        schema: &str,
        [first, second]: [&str; 2],
        multibyte: i32,
    ) -> eyre::Result<Result<StoreObservation, PostgresStoreError>> {
        let network = zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest);
        let tables = format!(
            "CREATE TABLE {schema}.store_header_v1 (
                 id SMALLINT, identity TEXT, network TEXT,
                 schema_version INT4, compat_floor INT4
             );
             CREATE TABLE {schema}.schema_migrations_v1 (
                 from_schema INT4, to_schema INT4, step_compatibility TEXT,
                 finished_at TIMESTAMPTZ, compat_floor INT4 DEFAULT 1,
                 step_checksum BYTEA DEFAULT decode(repeat('07', 32), 'hex'),
                 completed_units INT8, total_units INT8
             );
             INSERT INTO {schema}.store_header_v1 VALUES (1, 'canonical', '{network}', 2, 1);
             INSERT INTO {schema}.schema_migrations_v1
                 (from_schema, to_schema, step_compatibility, finished_at)
                 VALUES ({first}), ({second});"
        );
        let check = format!(
            "SELECT coalesce(sum(octet_length(step_compatibility) \
                                 - length(step_compatibility)), 0)::int4 \
             FROM {schema}.schema_migrations_v1"
        );
        inspect_in_latin1(pool, schema, &tables, (&check, multibyte)).await
    }

    /// Creates `tables` in a fresh `schema` in UTF-8, then inspects them
    /// in `LATIN1` on the same connection.
    ///
    /// Before inspecting, it checks that the `multibyte` query counts the
    /// expected number of two-byte characters.
    ///
    /// The server converts a whole simple query from the encoding in effect
    /// when it arrives, so the switch back to UTF-8 is its own statement.
    async fn inspect_in_latin1(
        pool: &PostgresClientPool,
        schema: &str,
        tables: &str,
        (multibyte, expected): (&str, i32),
    ) -> eyre::Result<Result<StoreObservation, PostgresStoreError>> {
        pool.batch_execute("writing in UTF-8", "SET client_encoding TO UTF8")
            .await?;
        pool.batch_execute(
            "writing UTF-8 rows",
            &format!(
                "DROP SCHEMA IF EXISTS {schema} CASCADE;
                 CREATE SCHEMA {schema};
                 {tables}"
            ),
        )
        .await?;
        pool.batch_execute("reading in LATIN1", "SET client_encoding TO LATIN1")
            .await?;
        let encoding = pool
            .query_typed(
                "checking the session encoding",
                "SELECT current_setting('client_encoding')",
                &[],
            )
            .await?;
        let counted = pool
            .query_typed("counting two-byte characters", multibyte, &[])
            .await?;
        let ([encoding], [counted]) = (encoding.as_slice(), counted.as_slice()) else {
            return Err(eyre::eyre!("expected one row from each session check"));
        };
        assert_eq!(encoding.try_get::<_, &str>(0)?, "LATIN1");
        assert_eq!(counted.try_get::<_, i32>(0)?, expected);
        Ok(inspect_canonical_store_with_pool(pool).await)
    }
}
