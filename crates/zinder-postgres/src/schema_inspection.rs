//! Read-only schema admission inspection for PostgreSQL stores.
//!
//! This module inspects the canonical store; [`inspect_wallet_store`]
//! inspects a derived wallet store with the same census, transaction
//! settings, and table binding. Inspection reports what a configured schema
//! holds as a [`StoreObservation`] for the shared
//! [`zinder_store::schema_admission`] decision. It reads only the system
//! catalogs, the owner's single-row header table, and the owner's migration
//! ledger, all in one repeatable-read, read-only transaction, so every fact
//! comes from one snapshot. It never takes the writer lease, runs DDL,
//! initializes, or repairs anything, and it never decodes the writer's
//! control records or any layout-specific row. Every query is bounded: the
//! header read returns at most two rows of length-capped text, the ledger
//! read returns at most one more row than a consistent ledger can hold, with
//! each checksum fetched only when it is exactly 32 bytes, and the check
//! after a read that returns no row reads at most one row.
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
//! depend on that placement.
//!
//! The lock proof cannot tell the expected table from another confirmed
//! table the transaction already holds, such as another generation's header
//! after two generation schema names are swapped. Each row the read returns
//! therefore carries its `tableoid`, which must be the expected table's OID.
//! A read that returns no row is followed by a check whose result type is
//! the row type of the relation its name now leads to, which must be the
//! expected table's, with no row in it, and then by the lock proof again,
//! as its own statement. Together they bind every read to the one expected
//! table, even when the name has led to another and back since. A read that
//! fails with an error the relation it read could cause, such as a missing
//! cast, a value planning cannot convert, or a denied grant, is a change
//! only when the current catalog confirms that the snapshot's table no
//! longer has its schema and name. A name swapped back first, or a check
//! that fails itself, leaves the read's own error. A change fails the
//! attempt with a retryable serialization failure, never an empty ledger or
//! a mixed observation, and so does a schema the snapshot lists that was
//! dropped or renamed since, never a denied grant.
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
use tokio_postgres::types::{FromSql, Type};
use tokio_postgres::{Row, Transaction};
use zinder_store::schema_admission::{
    HeaderDefect, JournalState, MigrationJournal, RebuildState, SchemaSupport, SchemaVersion,
    StepCompatibility, StepProgress, StoreContents, StoreEngine, StoreHeader, StoreIdentity,
    StoreObservation,
};

use crate::PostgresStoreError;
use crate::connection::{PostgresClientPool, PostgresPoolConfig, PostgresProbePool, ReadDeadline};
use crate::schema::validate_schema_name;

mod wallet;

pub use wallet::{
    GenerationSlot, ObservedGeneration, WalletStoreInspection, inspect_wallet_store,
    wallet_schema_support,
};

const OPERATION: &str = "inspecting postgres schema admission";

/// Pins every session setting that can change what inspection observes.
///
/// `quote_all_identifiers` makes `format_type` quote the type names that
/// the frozen columns are compared with.
const PIN_INSPECTION_SETTINGS: &str = "SET LOCAL search_path = pg_catalog, pg_temp; \
     SET LOCAL row_security = off; \
     SET LOCAL quote_all_identifiers = off";

/// The owner-provisioned single-row table holding a 1.x store's frozen
/// header, separate from the writer's control records.
const HEADER_TABLE: &str = "store_header";

/// The owner's ledger of schema steps; a row with no `finished_at` is the
/// unfinished step that fences every normal open.
const LEDGER_TABLE: &str = "schema_migrations";

/// The owner's single-row active-generation pointer of a 1.x derived store,
/// which names the generation schema readers serve and any staged one.
const GENERATION_POINTER_TABLE: &str = "generation_pointer";

/// The 0.x canonical control table. Its presence without any 1.x metadata
/// marks a store written before the 1.0 baseline, whatever schema it
/// recorded.
const PRE_BASELINE_TABLE: &str = "store_metadata";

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

/// Columns every 0.x canonical `store_metadata` table has had, from the first
/// release, including stores that recorded schema 1.
const PRE_BASELINE_COLUMNS: &[(&str, &str)] = &[
    ("canonical_identity", "text"),
    ("schema_version", "integer"),
    ("network", "text"),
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

/// The schema support of this binary's PostgreSQL canonical store: the 1.x
/// baseline, with no upgrade steps.
#[must_use]
pub fn canonical_schema_support() -> SchemaSupport {
    SchemaSupport::baseline(StoreEngine::Postgres, StoreIdentity::Canonical)
}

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

async fn inspect_canonical_store_with_pool(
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
            begin_inspection(&txn).await?;
            let observation = observe(&txn, &schema).await?;
            Ok((txn, observation))
        })
    })
    .await
}

/// Pins the inspection transaction's settings before its first query.
///
/// Catalog names resolve only in `pg_catalog`, so no table, function, or
/// operator the role or session created stands in for one, and a row-level
/// security policy that would filter a pointer, header, ledger, or
/// readiness row raises `insufficient_privilege` rather than hiding an
/// unfinished step or a second row. Every setting ends with the transaction,
/// which suits transaction-mode poolers.
async fn begin_inspection(txn: &Transaction<'_>) -> Result<(), PostgresStoreError> {
    txn.batch_execute(PIN_INSPECTION_SETTINGS)
        .await
        .map_err(|error| PostgresStoreError::sql(OPERATION, &error))
}

async fn observe(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<StoreObservation, PostgresStoreError> {
    checkpoint("attempt").await;
    let census = Census::read(txn, schema, PRE_BASELINE_TABLE).await?;
    if census.is_fresh() {
        return Ok(StoreObservation::new(StoreContents::Empty));
    }
    // A relation of any kind under a 1.x metadata name rules out the 0.x
    // layout. The name alone proves no 1.x store: only a table with the
    // owner's frozen shape does, and any other relation is unrecognized. A
    // canonical schema never holds a derived store's generation pointer, so
    // a header or ledger beside one cannot say which store it describes and
    // is never read.
    let (Some(header_table), ledger_table, None) = (census.header, census.ledger, census.pointer)
    else {
        let contents = if census.pointer.is_some() {
            StoreContents::Unrecognized
        } else if let Some(ledger) = census.ledger {
            // Without a header relation, a ledger with the owner's frozen
            // shape is a record only a 1.x store writes, so the header it
            // requires is missing. Any other relation under the ledger's
            // name proves no 1.x store.
            if ledger.is_readable_table()
                && SnapshotTable::find(txn, schema, LEDGER_TABLE, ledger, LEDGER_COLUMNS)
                    .await?
                    .is_some()
            {
                return Ok(missing_header(census.ledger));
            }
            StoreContents::Unrecognized
        } else if let Some(pre_baseline) = census.control.filter(|table| table.is_table())
            && SnapshotTable::find(
                txn,
                schema,
                PRE_BASELINE_TABLE,
                pre_baseline,
                PRE_BASELINE_COLUMNS,
            )
            .await?
            .is_some()
        {
            StoreContents::PreBaseline
        } else {
            StoreContents::Unrecognized
        };
        return Ok(StoreObservation::new(contents));
    };
    // A header relation without the frozen shape proves no 1.x store.
    let header_table = if header_table.is_readable_table() {
        SnapshotTable::find(txn, schema, HEADER_TABLE, header_table, HEADER_COLUMNS).await?
    } else {
        None
    };
    let Some(header_table) = header_table else {
        return Ok(StoreObservation::new(StoreContents::Unrecognized));
    };
    let contents = read_header(txn, &header_table, &[header_table.relation.oid]).await?;
    let StoreContents::Header(header) = contents else {
        if names_no_trusted_lineage(&contents) {
            return Ok(unread_ledger_behind(contents, ledger_table));
        }
        return Ok(StoreObservation::new(contents));
    };
    let journal = if header.identity() == StoreIdentity::Canonical {
        read_canonical_ledger(txn, schema, &header_table, ledger_table, header).await?
    } else {
        // Only the canonical store keeps a ledger. The decision refuses the
        // identity before it looks at any journal; a ledger beside a derived
        // header is still reported, never hidden, and is never read.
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

/// Reads the ledger of a store whose header is canonical, locking it only
/// now, immediately before the read, and after the header, which stays
/// locked.
///
/// A canonical header without a readable ledger cannot show that no step is
/// unfinished. Reporting the journal as unreadable keeps the identity and
/// network checks ahead of it.
async fn read_canonical_ledger(
    txn: &Transaction<'_>,
    schema: &str,
    header_table: &SnapshotTable,
    ledger: Option<Relation>,
    header: StoreHeader,
) -> Result<JournalState, PostgresStoreError> {
    let ledger = match ledger.filter(|ledger| ledger.is_readable_table()) {
        Some(ledger) => {
            SnapshotTable::find(txn, schema, LEDGER_TABLE, ledger, LEDGER_COLUMNS).await?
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
        schema: &str,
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
        let mut table = Self {
            schema: schema.to_owned(),
            name,
            qualified: format!("\"{schema}\".{name}"),
            relation,
            columns,
            attnums: Vec::with_capacity(columns.len()),
            type_oids: Vec::with_capacity(columns.len()),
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
    /// proving that the rows, or their absence, are this table's.
    /// `select_list` reads only [`Self::columns`], yields only built-in
    /// types, and takes no parameters.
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
    /// That proof cannot tell this table from another table in `bound`,
    /// which the transaction already holds. A wallet holds a `store_header`
    /// and a `wallet_control` in each generation, and swapping the two
    /// generation schemas' names, which takes no table lock, leads this
    /// table's name to the other generation's. The read therefore binds its
    /// result to this table's OID:
    ///
    /// - Every row carries its `tableoid` after the selected columns, and
    ///   each must be this table's OID. The statement scans one relation, so
    ///   a single matching row proves which one.
    /// - No row proves nothing, so [`Self::confirm_empty`] then shows, in one
    ///   statement, that the name leads to this table and that it holds no
    ///   row in the transaction's snapshot, and the lock proof runs again on
    ///   its own after it. The snapshot fixes the table's rows and
    ///   [`Self::lock_unchanged`] its storage, so that is what the read saw
    ///   whatever its name led to.
    ///
    /// A statement that fails never reaches the proofs after it, and a name
    /// that led elsewhere can fail it with that relation's error while the
    /// statement is parsed or planned, before any filter runs: a missing
    /// cast, a denied grant, or a built-in conversion of a view's constant
    /// that planning folds. The lock, its checks, and the read run inside
    /// one savepoint, and the empty check in another, so
    /// [`Self::failed_statement`] can still ask whether the table kept its
    /// name. Releasing a savepoint keeps every lock taken inside it, so the
    /// lock proof after each statement still sees them.
    ///
    /// The callers index the selected columns from 0; the `tableoid` column
    /// comes last so their indexes do not move.
    async fn read(
        &self,
        txn: &Transaction<'_>,
        bound: &[u32],
        select_list: &str,
        row_limit: i64,
    ) -> Result<Vec<Row>, PostgresStoreError> {
        let rows = self
            .within_savepoint(txn, self.lock_and_read(txn, bound, select_list, row_limit))
            .await?;
        self.confirm_bound_only(txn, bound).await?;
        if rows.is_empty() {
            checkpoint("empty_read").await;
            self.within_savepoint(txn, self.confirm_empty(txn, bound))
                .await?;
            self.confirm_bound_only(txn, bound).await?;
            return Ok(rows);
        }
        for row in &rows {
            let table_oid = row
                .len()
                .checked_sub(1)
                .map(|index| catalog_field::<u32>(row, index))
                .transpose()?;
            if table_oid != Some(self.relation.oid) {
                return Err(changed_after_snapshot(&self.qualified));
            }
        }
        Ok(rows)
    }

    /// Proves, in a statement of its own, that the transaction holds
    /// relation locks only on `bound` and on catalogs.
    ///
    /// It runs after each statement of [`Self::read`] that resolves this
    /// table's name, so the proof does not depend on where the planner
    /// placed the guard inside that statement.
    async fn confirm_bound_only(
        &self,
        txn: &Transaction<'_>,
        bound: &[u32],
    ) -> Result<(), PostgresStoreError> {
        let confirmed = txn
            .query_typed_one(
                &format!("SELECT {}", locks_only_on("$1")),
                &[(&bound, Type::OID_ARRAY)],
            )
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        if catalog_field::<bool>(&confirmed, 0)? {
            Ok(())
        } else {
            Err(changed_after_snapshot(&self.qualified))
        }
    }

    /// Runs `work`, statements of [`Self::read`] that resolve this table's
    /// name, inside [`READ_SAVEPOINT`], and classifies a failure with
    /// [`Self::failed_statement`].
    async fn within_savepoint<T>(
        &self,
        txn: &Transaction<'_>,
        work: impl Future<Output = Result<T, PostgresStoreError>>,
    ) -> Result<T, PostgresStoreError> {
        txn.batch_execute(&format!("SAVEPOINT {READ_SAVEPOINT}"))
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        let outcome = match work.await {
            Ok(outcome) => outcome,
            Err(failure) => return Err(self.failed_statement(txn, failure).await),
        };
        txn.batch_execute(&format!("RELEASE SAVEPOINT {READ_SAVEPOINT}"))
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        Ok(outcome)
    }

    /// Proves that this table holds no row in the transaction's snapshot,
    /// through a name that leads to it now.
    ///
    /// The subquery's [`BOUND_ROW`] column has the row type of the relation
    /// its name resolves to, and each table has its own row type. The
    /// subquery carries the same guard as [`Self::read`], which on
    /// PostgreSQL 17 and 18 the planner runs before the scan begins, so it
    /// scans no row of a relation outside `bound`; the result does not
    /// depend on that placement. It reads at most one row and only its
    /// `tableoid`, so a row it finds, which means the table is not empty, is
    /// never formed or detoasted, and no virtual generated column is
    /// computed. The same statement checks the transaction's locks again
    /// after the subquery has resolved its name, and [`Self::read`] checks
    /// them once more in a statement of its own.
    async fn confirm_empty(
        &self,
        txn: &Transaction<'_>,
        bound: &[u32],
    ) -> Result<(), PostgresStoreError> {
        let probe = txn
            .query_typed_one(
                &empty_check_statement(&self.qualified),
                &[(&bound, Type::OID_ARRAY)],
            )
            .await
            .map_err(|error| self.lookup_error(&error))?;
        checkpoint("empty_checked").await;
        let this_table = catalog_field::<u32>(&probe, 0)? == self.relation.row_type;
        let empty = catalog_field::<Option<u32>>(&probe, 1)?.is_none();
        let bound_only = catalog_field::<bool>(&probe, 2)?;
        if this_table && empty && bound_only {
            Ok(())
        } else {
            Err(changed_after_snapshot(&self.qualified))
        }
    }

    async fn lock_and_read(
        &self,
        txn: &Transaction<'_>,
        bound: &[u32],
        select_list: &str,
        row_limit: i64,
    ) -> Result<Vec<Row>, PostgresStoreError> {
        self.lock_unchanged(txn, bound).await?;
        checkpoint(self.name).await;
        txn.query_typed(
            &format!(
                "SELECT {select_list}, b.tableoid FROM ONLY {} AS b WHERE (SELECT {}) LIMIT $2",
                self.qualified,
                locks_only_on("$1"),
            ),
            &[(&bound, Type::OID_ARRAY), (&row_limit, Type::INT8)],
        )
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
    /// - The check's probe subquery, bound when the statement is parsed, has
    ///   this table's row type. `to_regclass` resolves the name again when
    ///   the statement runs, so only the row type shows that the probe's
    ///   column types and lock are this table's.
    /// - Each column the snapshot found keeps its name at its `attnum`, and
    ///   the name resolves to the snapshot's type. A column renamed or
    ///   retyped without a rewrite keeps the table's storage, and the read
    ///   would otherwise take another column's values under the name.
    /// - The transaction holds an `ACCESS SHARE` lock on this table, and
    ///   locks only on the tables in `bound` and on catalogs. A name that
    ///   led the `LOCK` statement to another table in `bound`, which the
    ///   transaction already holds, did not lock this one; the probe locks
    ///   it when its name leads here.
    ///
    /// Each lock is taken on its own, in read order, and held until the
    /// transaction ends. The lock needs only the `SELECT` grant the read
    /// needs anyway, and is allowed in a read-only transaction.
    async fn lock_unchanged(
        &self,
        txn: &Transaction<'_>,
        bound: &[u32],
    ) -> Result<(), PostgresStoreError> {
        checkpoint("lock").await;
        txn.batch_execute(&format!(
            "LOCK TABLE ONLY {} IN ACCESS SHARE MODE",
            self.qualified
        ))
        .await
        .map_err(|error| self.lookup_error(&error))?;
        checkpoint("lock_probe").await;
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
                            pg_typeof(o.w)::oid, \
                            EXISTS (SELECT 1 FROM pg_locks l \
                                    WHERE l.pid = pg_backend_pid() AND l.locktype = 'relation' \
                                      AND l.relation = $2 AND l.mode = 'AccessShareLock' \
                                      AND l.granted), \
                            {} \
                     FROM (VALUES (1)) AS one (unit) \
                     LEFT JOIN (SELECT {BOUND_ROW} AS w, {probes} FROM ONLY {} AS b LIMIT 0) AS o \
                       ON true",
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
        let this_table = catalog_field::<u32>(&current, 4)? == self.relation.row_type;
        let locked = catalog_field::<bool>(&current, 5)?;
        let bound_only = catalog_field::<bool>(&current, 6)?;
        if resolves && this_table && unchanged && types_match && names_match && locked && bound_only
        {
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

/// A null of the row type of the relation a probe's name leads to, which
/// `pg_typeof` reports even on the null row an outer join adds.
///
/// A whole-row reference `b.*` forms the row, detoasting every column and,
/// on PostgreSQL 18, computing every virtual generated column, including
/// ones inspection never reads. The planner folds the never-taken branch to
/// a typed null, so the probe names the relation without reading or
/// computing a column. A bare `b` would name a column called `b` before the
/// alias, so the reference is starred. Like `b.*`, it needs `SELECT` on every
/// column, which the table-level `SELECT` grant inspection documents gives.
const BOUND_ROW: &str = "CASE WHEN false THEN b.* END";

/// The statement [`SnapshotTable::confirm_empty`] runs through `qualified`,
/// with the OIDs of the tables the transaction may hold as `$1`.
///
/// It returns the row type the name leads to, the `tableoid` of at most one
/// row, and whether the transaction holds locks only on those tables and on
/// catalogs. The subquery carries the same guard as [`SnapshotTable::read`],
/// which PostgreSQL 17 and 18 run before the scan begins, but nothing relies
/// on that placement: the returned row type and lock check decide.
fn empty_check_statement(qualified: &str) -> String {
    format!(
        "SELECT pg_typeof(o.w)::oid, o.t, {guard} \
         FROM (VALUES (1)) AS one (unit) \
         LEFT JOIN (SELECT {BOUND_ROW} AS w, b.tableoid AS t \
                    FROM ONLY {qualified} AS b WHERE (SELECT {guard}) LIMIT 1) AS o \
           ON true",
        guard = locks_only_on("$1"),
    )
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
/// is taken, `lock` and `lock_probe` before and after each table's `LOCK`
/// statement, a metadata table's name just before that table is read, and
/// `empty_read` and `empty_checked` before and after the statement that
/// confirms an empty read.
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
    /// `pg_class.reltype`, the table's own row type, which no other
    /// relation shares.
    row_type: u32,
    /// Whether another table inherits from it or is a partition of it.
    has_children: bool,
    /// Whether `pg_class.relpersistence` is `p`: a permanent, WAL-logged
    /// relation. PostgreSQL empties an `UNLOGGED` table after a crash.
    permanent: bool,
}

impl Relation {
    /// Whether the relation is an ordinary or partitioned table. Views,
    /// sequences, indexes, and composite types are not.
    fn is_table(self) -> bool {
        self.kind == b'r'.cast_signed() || self.kind == b'p'.cast_signed()
    }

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
    pointer: Option<Relation>,
    /// The writer control table the caller names: the 0.x `store_metadata`
    /// of a canonical schema, or a wallet's `wallet_control`.
    control: Option<Relation>,
}

impl Census {
    /// Reads the census of `schema`, a canonical, root, or generation schema,
    /// and requires `USAGE` on it when it exists. `control_table` names the
    /// writer control table the caller classifies.
    ///
    /// The catalogs list a schema's objects to any role, but only a role that
    /// can use the schema may classify it; otherwise a missing grant would
    /// become an empty, pre-baseline, or unrecognized observation. An
    /// existing schema without `USAGE` is therefore an
    /// `insufficient_privilege` error. A missing schema has no grant to
    /// check.
    ///
    /// The snapshot lists the namespace, but `has_schema_privilege` reads the
    /// current catalog, where a schema dropped since the snapshot has no
    /// grant at all and the check is null for any role but a superuser. That
    /// schema changed after the snapshot, a retryable serialization failure,
    /// never a denial.
    async fn read(
        txn: &Transaction<'_>,
        schema: &str,
        control_table: &str,
    ) -> Result<Self, PostgresStoreError> {
        let names = [
            HEADER_TABLE,
            LEDGER_TABLE,
            GENERATION_POINTER_TABLE,
            control_table,
        ];
        // At most one row per name: a namespace holds one relation per name.
        let relations = txn
            .query_typed(
                "SELECT c.relname::text, c.relkind, c.oid, c.relfilenode, c.reltype, \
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
            pointer: None,
            control: None,
        };
        for found in &relations {
            let relation = Relation {
                kind: catalog_field(found, 1)?,
                oid: catalog_field(found, 2)?,
                filenode: catalog_field(found, 3)?,
                row_type: catalog_field(found, 4)?,
                has_children: catalog_field(found, 5)?,
                permanent: catalog_field(found, 6)?,
            };
            let name = catalog_field::<&str>(found, 0)?;
            let slot = match name {
                HEADER_TABLE => &mut census.header,
                LEDGER_TABLE => &mut census.ledger,
                GENERATION_POINTER_TABLE => &mut census.pointer,
                _ if name == control_table => &mut census.control,
                _ => continue,
            };
            *slot = Some(relation);
        }
        Ok(census)
    }

    /// Whether the location is a fresh destination: no schema, or one that
    /// holds no object at all.
    const fn is_fresh(&self) -> bool {
        !self.namespace_exists || !self.holds_objects
    }

    /// Whether the schema holds a relation of any kind under a 1.x metadata
    /// name: a header, a ledger, or a derived store's generation pointer.
    const fn has_v1_metadata(&self) -> bool {
        self.header.is_some() || self.ledger.is_some() || self.pointer.is_some()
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
/// connection. Such a read fails its binding checks before any value is
/// used. `bound` holds every metadata table the transaction has read, this
/// one included.
async fn read_header(
    txn: &Transaction<'_>,
    table: &SnapshotTable,
    bound: &[u32],
) -> Result<StoreContents, PostgresStoreError> {
    let rows = table
        .read(
            txn,
            bound,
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
        let progressed = step
            .progress()
            .is_none_or(|progress| progress.completed_units() == progress.total_units());
        adjacent && progressed
    });
    let reaches_header =
        (last.to(), last.compat_floor()) == (header.schema(), header.compat_floor());
    chained && first_floor_holds && complete && reaches_header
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
        LedgerStep, decode_journal, decode_step_compatibility, inspect_canonical_store_with_pool,
        ledger_state,
    };
    use crate::PostgresStoreError;
    use crate::connection::{PostgresClientPool, PostgresPoolConfig};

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
                 CREATE TABLE {schema}.store_header (
                     id SMALLINT, identity TEXT, network TEXT,
                     schema_version INT4, compat_floor INT4
                 );
                 CREATE TABLE {schema}.schema_migrations (
                     from_schema INT4, to_schema INT4, step_compatibility TEXT,
                     finished_at TIMESTAMPTZ, compat_floor INT4,
                     step_checksum BYTEA, completed_units INT8, total_units INT8
                 );
                 INSERT INTO {schema}.store_header VALUES (1, 'canonical', '{network}', 1, 1);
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
            "CREATE TABLE {schema}.store_header (
                 id SMALLINT, identity TEXT, network TEXT,
                 schema_version INT4 DEFAULT 1, compat_floor INT4 DEFAULT 1
             );
             INSERT INTO {schema}.store_header (identity, network) VALUES {rows};"
        );
        let check = format!(
            "SELECT coalesce(sum(octet_length(identity) - length(identity) \
                                 + octet_length(network) - length(network)), 0)::int4 \
             FROM {schema}.store_header"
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
            "CREATE TABLE {schema}.store_header (
                 id SMALLINT, identity TEXT, network TEXT,
                 schema_version INT4, compat_floor INT4
             );
             CREATE TABLE {schema}.schema_migrations (
                 from_schema INT4, to_schema INT4, step_compatibility TEXT,
                 finished_at TIMESTAMPTZ, compat_floor INT4 DEFAULT 1,
                 step_checksum BYTEA DEFAULT decode(repeat('07', 32), 'hex'),
                 completed_units INT8, total_units INT8
             );
             INSERT INTO {schema}.store_header VALUES (1, 'canonical', '{network}', 2, 1);
             INSERT INTO {schema}.schema_migrations
                 (from_schema, to_schema, step_compatibility, finished_at)
                 VALUES ({first}), ({second});"
        );
        let check = format!(
            "SELECT coalesce(sum(octet_length(step_compatibility) \
                                 - length(step_compatibility)), 0)::int4 \
             FROM {schema}.schema_migrations"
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
