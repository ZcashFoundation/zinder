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
//! the read instead of changing the observation. Both settings end with the
//! transaction.
//!
//! `TRUNCATE`, table-rewriting `ALTER TABLE`, and a table renamed away and
//! replaced under its name are not MVCC-safe: the read resolves the name and
//! storage as they are now, so a snapshot taken before the change commits
//! reads an empty table. The table names are only known from the snapshot's
//! catalogs, so inspection records each metadata table's OID and storage in
//! the snapshot, and immediately before reading a table takes an
//! `ACCESS SHARE` lock on it and confirms that its name still resolves to
//! that OID with that storage. A table that changed fails the attempt with a
//! retryable serialization failure, never an empty ledger.

use tokio_postgres::error::SqlState;
use tokio_postgres::types::{FromSql, Type};
use tokio_postgres::{Row, Transaction};
use zinder_store::schema_admission::{
    JournalState, MigrationJournal, RebuildState, SchemaSupport, SchemaVersion, StepProgress,
    StoreContents, StoreEngine, StoreHeader, StoreIdentity, StoreObservation,
};

use crate::PostgresStoreError;
use crate::connection::{PostgresClientPool, PostgresPoolConfig, PostgresProbePool};
use crate::schema::validate_schema_name;

const OPERATION: &str = "inspecting postgres canonical schema admission";

/// The owner-provisioned single-row table holding a 1.x store's frozen
/// header, separate from the writer's control records.
const HEADER_TABLE: &str = "store_header";

/// The owner's ledger of schema steps; a row with no `finished_at` is the
/// unfinished step that fences every normal open.
const LEDGER_TABLE: &str = "schema_migrations";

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

/// The longest header text inspection reads. Every known identity and network
/// name is shorter, so a longer value still decodes as unknown.
const HEADER_TEXT_LIMIT: i32 = 64;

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
/// reads applies to. A metadata table dropped, replaced, or rewritten after
/// the snapshot is retried once with a fresh snapshot when the read budget
/// allows; a second change returns
/// [`PostgresStoreError::SerializationFailure`]. These are never reported as
/// an observation; the caller retries or stops.
pub async fn inspect_canonical_store(
    pool_config: &PostgresPoolConfig,
) -> Result<StoreObservation, PostgresStoreError> {
    let pool = PostgresClientPool::new_async(pool_config.clone()).await?;
    inspect_canonical_store_with_pool(&pool).await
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
    let schema = validate_schema_name(pool.schema_name())?.to_owned();
    pool.with_read_transaction(OPERATION, move |txn| {
        Box::pin(async move {
            // Transaction-local, and before the first query: catalog names
            // resolve only in `pg_catalog`, and a policy that would filter a
            // header or ledger row raises `insufficient_privilege` rather
            // than hiding an unfinished step or a second header.
            txn.batch_execute(
                "SET LOCAL search_path = pg_catalog, pg_temp; SET LOCAL row_security = off",
            )
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
            let observation = observe(&txn, &schema).await?;
            Ok((txn, observation))
        })
    })
    .await
}

async fn observe(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<StoreObservation, PostgresStoreError> {
    let census = Census::read(txn, schema).await?;
    if !census.namespace_exists {
        return Ok(StoreObservation::new(StoreContents::Empty));
    }
    // The catalogs list a schema's objects to any role, but only a role that
    // can use the schema may classify it; otherwise a missing grant would
    // become an empty, pre-baseline, or unrecognized observation.
    if !census.usage_granted {
        return Err(PostgresStoreError::Sql {
            operation: OPERATION,
            code: Some(SqlState::INSUFFICIENT_PRIVILEGE.code().to_owned()),
            detail: format!("permission denied for schema {schema}"),
        });
    }
    if !census.holds_objects {
        return Ok(StoreObservation::new(StoreContents::Empty));
    }
    // A relation of any kind under a 1.x metadata name marks a v1 store, so
    // the store is never also taken for an earlier layout.
    let (Some(header_table), ledger_table) = (census.header, census.ledger) else {
        let contents = if census.ledger.is_some() {
            // A v1 store without its header table is incomplete.
            StoreContents::Unrecognized
        } else if census.pre_baseline.is_some_and(Relation::is_table)
            && has_columns(txn, schema, PRE_BASELINE_TABLE, PRE_BASELINE_COLUMNS).await?
        {
            StoreContents::PreBaseline
        } else {
            StoreContents::Unrecognized
        };
        return Ok(StoreObservation::new(contents));
    };
    // A v1 store without a readable header table is incomplete.
    if !header_table.is_readable_table()
        || !has_columns(txn, schema, HEADER_TABLE, HEADER_COLUMNS).await?
    {
        return Ok(StoreObservation::new(StoreContents::Unrecognized));
    }
    lock_unchanged(txn, schema, HEADER_TABLE, header_table).await?;
    let contents = read_header(txn, schema).await?;
    let StoreContents::Header(header) = contents else {
        return Ok(StoreObservation::new(contents));
    };
    let journal = if header.identity() == StoreIdentity::Canonical {
        read_canonical_ledger(txn, schema, ledger_table, header).await?
    } else if ledger_table.is_some() {
        // Only the canonical store keeps a ledger. The decision refuses the
        // identity before it looks at any journal; a ledger beside a derived
        // header is still reported, never hidden, and is never read.
        JournalState::Unreadable
    } else {
        JournalState::Absent
    };
    Ok(StoreObservation::new(StoreContents::Header(header))
        .with_journal(journal)
        .with_rebuild(RebuildState::Absent))
}

/// Reads the ledger of a store whose header is canonical, locking it only
/// now, immediately before the read.
///
/// A canonical header without a readable ledger cannot show that no step is
/// unfinished. Reporting the journal as unreadable keeps the identity and
/// network checks ahead of it.
async fn read_canonical_ledger(
    txn: &Transaction<'_>,
    schema: &str,
    ledger: Option<Relation>,
    header: StoreHeader,
) -> Result<JournalState, PostgresStoreError> {
    let Some(ledger) = ledger.filter(|ledger| ledger.is_readable_table()) else {
        return Ok(JournalState::Unreadable);
    };
    if !has_columns(txn, schema, LEDGER_TABLE, LEDGER_COLUMNS).await? {
        return Ok(JournalState::Unreadable);
    }
    lock_unchanged(txn, schema, LEDGER_TABLE, ledger).await?;
    read_ledger(txn, schema, header).await
}

/// Locks one metadata table inspection is about to read and proves that the
/// table its name resolves to now is the one the snapshot found, with the
/// same storage.
///
/// The snapshot's catalogs give the table's identity and storage as the
/// snapshot sees them. `ACCESS SHARE` waits for any `TRUNCATE`, rewriting
/// `ALTER TABLE`, rename, or drop holding the table to finish and then blocks
/// new ones until the transaction ends. `to_regclass` and
/// `pg_relation_filenode` read the current catalog rather than the snapshot,
/// so the name must still resolve to the snapshot's OID, and that relation
/// must still have the snapshot's storage. A table renamed away and replaced
/// keeps its OID and storage but no longer owns the name the read uses; a
/// truncated or rewritten one keeps its name and OID but not its storage.
/// Either way the read would see rows other than the snapshot's. The lock
/// needs only the `SELECT` grant the read needs anyway, and is allowed in a
/// read-only transaction.
async fn lock_unchanged(
    txn: &Transaction<'_>,
    schema: &str,
    name: &str,
    relation: Relation,
) -> Result<(), PostgresStoreError> {
    let qualified = format!("\"{schema}\".{name}");
    txn.batch_execute(&format!("LOCK TABLE ONLY {qualified} IN ACCESS SHARE MODE"))
        .await
        .map_err(|error| {
            if error.code() == Some(&SqlState::UNDEFINED_TABLE) {
                changed_after_snapshot(&qualified)
            } else {
                PostgresStoreError::sql(OPERATION, &error)
            }
        })?;
    let current = txn
        .query_typed_one(
            "SELECT to_regclass($1)::oid, pg_relation_filenode($2)",
            &[(&qualified, Type::TEXT), (&relation.oid, Type::OID)],
        )
        .await
        .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
    let resolves = catalog_field::<Option<u32>>(&current, 0)? == Some(relation.oid);
    let unchanged = catalog_field::<Option<u32>>(&current, 1)? == Some(relation.filenode);
    if resolves && unchanged {
        Ok(())
    } else {
        Err(changed_after_snapshot(&qualified))
    }
}

/// A metadata table changed between the snapshot and its lock. Retrying
/// takes a snapshot that sees the change.
fn changed_after_snapshot(table: &str) -> PostgresStoreError {
    PostgresStoreError::SerializationFailure {
        operation: OPERATION,
        detail: format!("{table} changed after the inspection snapshot"),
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
}

impl Relation {
    /// Whether the relation is an ordinary or partitioned table. Views,
    /// sequences, indexes, and composite types are not.
    fn is_table(self) -> bool {
        self.kind == b'r'.cast_signed() || self.kind == b'p'.cast_signed()
    }

    /// Whether inspection can read the relation's rows as one snapshot: an
    /// ordinary table with no children, so its own storage holds every row
    /// and shows any rewrite. The owner provisions the header and ledger
    /// this way; any other shape is an unrecognized layout.
    fn is_readable_table(self) -> bool {
        self.kind == b'r'.cast_signed() && !self.has_children
    }
}

/// The facts about a schema namespace that classification needs, read from
/// the catalogs in two bounded queries of one snapshot.
struct Census {
    namespace_exists: bool,
    usage_granted: bool,
    holds_objects: bool,
    header: Option<Relation>,
    ledger: Option<Relation>,
    pre_baseline: Option<Relation>,
}

impl Census {
    async fn read(txn: &Transaction<'_>, schema: &str) -> Result<Self, PostgresStoreError> {
        let row = txn
            .query_typed_one(
                &format!(
                    "WITH ns AS (SELECT oid FROM pg_namespace WHERE nspname = $1) \
                 SELECT EXISTS (SELECT 1 FROM ns), \
                        coalesce((SELECT has_schema_privilege(ns.oid, 'USAGE') FROM ns), false), \
                        {NAMESPACE_OBJECTS}"
                ),
                &[(&schema, Type::TEXT)],
            )
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        let names = [HEADER_TABLE, LEDGER_TABLE, PRE_BASELINE_TABLE];
        // At most one row per name: a namespace holds one relation per name.
        let relations = txn
            .query_typed(
                "SELECT c.relname::text, c.relkind, c.oid, c.relfilenode, \
                        EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhparent = c.oid) \
                 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = ANY ($2)",
                &[(&schema, Type::TEXT), (&names.as_slice(), Type::TEXT_ARRAY)],
            )
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        let mut census = Self {
            namespace_exists: catalog_field(&row, 0)?,
            usage_granted: catalog_field(&row, 1)?,
            holds_objects: catalog_field(&row, 2)?,
            header: None,
            ledger: None,
            pre_baseline: None,
        };
        for found in &relations {
            let relation = Relation {
                kind: catalog_field(found, 1)?,
                oid: catalog_field(found, 2)?,
                filenode: catalog_field(found, 3)?,
                has_children: catalog_field(found, 4)?,
            };
            let slot = match catalog_field::<&str>(found, 0)? {
                HEADER_TABLE => &mut census.header,
                LEDGER_TABLE => &mut census.ledger,
                PRE_BASELINE_TABLE => &mut census.pre_baseline,
                _ => continue,
            };
            *slot = Some(relation);
        }
        Ok(census)
    }
}

/// Reads a catalog column, whose type PostgreSQL fixes, as an error rather
/// than a panic if it ever differs.
fn catalog_field<'row, T: FromSql<'row>>(
    row: &'row Row,
    index: usize,
) -> Result<T, PostgresStoreError> {
    row.try_get(index)
        .map_err(|error| PostgresStoreError::sql(OPERATION, &error))
}

/// Whether `table` has every `(name, type)` column, ignoring added columns.
async fn has_columns(
    txn: &Transaction<'_>,
    schema: &str,
    table: &str,
    required: &[(&str, &str)],
) -> Result<bool, PostgresStoreError> {
    let rows = txn
        .query_typed(
            "SELECT a.attname::text, format_type(a.atttypid, NULL) \
             FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped",
            &[(&schema, Type::TEXT), (&table, Type::TEXT)],
        )
        .await
        .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
    let mut found = Vec::with_capacity(rows.len());
    for row in &rows {
        found.push((
            catalog_field::<String>(row, 0)?,
            catalog_field::<String>(row, 1)?,
        ));
    }
    Ok(required.iter().all(|(name, kind)| {
        found
            .iter()
            .any(|(found_name, found_kind)| found_name == name && found_kind == kind)
    }))
}

async fn read_header(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<StoreContents, PostgresStoreError> {
    let rows = txn
        .query_typed(
            &format!(
                "SELECT left(identity, $1), left(network, $1), schema_version, compat_floor \
                 FROM ONLY \"{schema}\".{HEADER_TABLE} LIMIT 2"
            ),
            &[(&HEADER_TEXT_LIMIT, Type::INT4)],
        )
        .await
        .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
    // The header is one row. None means provisioning never finished, and
    // more than one cannot name a single store.
    let [row] = rows.as_slice() else {
        return Ok(StoreContents::Unrecognized);
    };
    let Some((identity, network, schema_version, compat_floor)) = header_fields(row) else {
        return Ok(StoreContents::Unrecognized);
    };
    Ok(
        match StoreHeader::from_postgres_row(
            identity.as_deref().unwrap_or_default(),
            network.as_deref().unwrap_or_default(),
            schema_version.unwrap_or_default(),
            compat_floor.unwrap_or_default(),
        ) {
            Ok(header) => StoreContents::Header(header),
            Err(defect) => StoreContents::InvalidHeader { defect },
        },
    )
}

type HeaderFields = (Option<String>, Option<String>, Option<i32>, Option<i32>);

fn header_fields(row: &Row) -> Option<HeaderFields> {
    Some((
        row.try_get(0).ok()?,
        row.try_get(1).ok()?,
        row.try_get(2).ok()?,
        row.try_get(3).ok()?,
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
/// particular rows, and [`ledger_state`] sorts the history itself.
async fn read_ledger(
    txn: &Transaction<'_>,
    schema: &str,
    header: StoreHeader,
) -> Result<JournalState, PostgresStoreError> {
    let row_limit = i64::from(header.schema().get()) + 1;
    let rows = txn
        .query_typed(
            &format!(
                "SELECT from_schema, to_schema, compat_floor, \
                        CASE WHEN octet_length(step_checksum) = 32 THEN step_checksum END, \
                        completed_units, total_units, finished_at IS NOT NULL \
                 FROM ONLY \"{schema}\".{LEDGER_TABLE} LIMIT $1"
            ),
            &[(&row_limit, Type::INT8)],
        )
        .await
        .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
    if !i64::try_from(rows.len()).is_ok_and(|count| count < row_limit) {
        return Ok(JournalState::Unreadable);
    }
    let mut steps = Vec::with_capacity(rows.len());
    for row in &rows {
        let Some(step) = ledger_step(row) else {
            return Ok(JournalState::Unreadable);
        };
        steps.push(step);
    }
    Ok(ledger_state(header, &steps))
}

fn ledger_step(row: &Row) -> Option<LedgerStep> {
    let step = decode_journal(
        row.try_get(0).ok()?,
        row.try_get(1).ok()?,
        row.try_get(2).ok()?,
        row.try_get(3).ok()?,
        (row.try_get(4).ok()?, row.try_get(5).ok()?),
    )?;
    Some(LedgerStep {
        step,
        finished: row.try_get(6).ok()?,
    })
}

/// The journal a decoded ledger yields for `header`.
///
/// The finished steps must form one contiguous chain of adjacent steps, each
/// raising the schema by exactly one, with non-decreasing floors and
/// complete progress, ending at the header's schema and floor. A store the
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
            let floor_holds = earlier.compat_floor() <= later.compat_floor();
            adjacent && floor_holds
        }
        _ => false,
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
    chained && complete && reaches_header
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
mod tests {
    use std::num::NonZeroU16;

    use secrecy::SecretString;
    use zinder_core::Network;
    use zinder_store::schema_admission::{
        JournalState, MigrationJournal, SchemaVersion, StepProgress, StoreContents, StoreHeader,
        StoreIdentity, StoreObservation,
    };

    use super::{LedgerStep, decode_journal, inspect_canonical_store_with_pool, ledger_state};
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
}
