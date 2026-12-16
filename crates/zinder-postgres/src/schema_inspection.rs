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
//! the header and ledger tables; the catalogs are readable by every role.
//! The transaction turns `row_security` off for itself only, so a
//! row-level security policy that would hide a header or ledger row fails
//! the read instead of changing the observation.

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
/// existing schema or `SELECT` on the header or ledger table, or that
/// row-level security on either table applies to. These are never reported
/// as an observation; the caller retries or stops.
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
            // Transaction-local: a policy that would filter a header or
            // ledger row raises `insufficient_privilege` rather than hiding
            // an unfinished step or a second header.
            txn.batch_execute("SET LOCAL row_security = off")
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
    if census.header.is_none() && census.ledger.is_none() {
        let pre_baseline = census.pre_baseline.is_some_and(RelationKind::is_table)
            && has_columns(txn, schema, PRE_BASELINE_TABLE, PRE_BASELINE_COLUMNS).await?;
        let contents = if pre_baseline {
            StoreContents::PreBaseline
        } else {
            StoreContents::Unrecognized
        };
        return Ok(StoreObservation::new(contents));
    }
    // A v1 store without a readable header table is incomplete.
    if !census.header.is_some_and(RelationKind::is_table)
        || !has_columns(txn, schema, HEADER_TABLE, HEADER_COLUMNS).await?
    {
        return Ok(StoreObservation::new(StoreContents::Unrecognized));
    }
    let contents = read_header(txn, schema).await?;
    let StoreContents::Header(header) = contents else {
        return Ok(StoreObservation::new(contents));
    };
    let journal = if header.identity() != StoreIdentity::Canonical {
        // Only the canonical store keeps a ledger. The decision refuses the
        // identity before it looks at any journal; a ledger beside a derived
        // header is still reported, never hidden.
        if census.ledger.is_some() {
            JournalState::Unreadable
        } else {
            JournalState::Absent
        }
    } else if census.ledger.is_some_and(RelationKind::is_table)
        && has_columns(txn, schema, LEDGER_TABLE, LEDGER_COLUMNS).await?
    {
        read_ledger(txn, schema, header).await?
    } else {
        // A canonical header without its ledger cannot show that no step is
        // unfinished. Reporting the journal as unreadable keeps the identity
        // and network checks ahead of it.
        JournalState::Unreadable
    };
    Ok(StoreObservation::new(StoreContents::Header(header))
        .with_journal(journal)
        .with_rebuild(RebuildState::Absent))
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

/// A relation's catalog kind (`pg_class.relkind`).
#[derive(Clone, Copy)]
struct RelationKind(i8);

impl RelationKind {
    /// Whether the relation is an ordinary or partitioned table. Views,
    /// sequences, indexes, and composite types are not.
    fn is_table(self) -> bool {
        self.0 == b'r'.cast_signed() || self.0 == b'p'.cast_signed()
    }
}

/// The facts about a schema namespace that classification needs, read from
/// the catalogs in one bounded query.
struct Census {
    namespace_exists: bool,
    usage_granted: bool,
    holds_objects: bool,
    header: Option<RelationKind>,
    ledger: Option<RelationKind>,
    pre_baseline: Option<RelationKind>,
}

impl Census {
    async fn read(txn: &Transaction<'_>, schema: &str) -> Result<Self, PostgresStoreError> {
        let row = txn
            .query_typed_one(
                &format!(
                    "WITH ns AS (SELECT oid FROM pg_namespace WHERE nspname = $1) \
                 SELECT EXISTS (SELECT 1 FROM ns), \
                        coalesce((SELECT has_schema_privilege(ns.oid, 'USAGE') FROM ns), false), \
                        {NAMESPACE_OBJECTS}, \
                        (SELECT c.relkind FROM pg_class c JOIN ns ON ns.oid = c.relnamespace \
                          WHERE c.relname = $2), \
                        (SELECT c.relkind FROM pg_class c JOIN ns ON ns.oid = c.relnamespace \
                          WHERE c.relname = $3), \
                        (SELECT c.relkind FROM pg_class c JOIN ns ON ns.oid = c.relnamespace \
                          WHERE c.relname = $4)"
                ),
                &[
                    (&schema, Type::TEXT),
                    (&HEADER_TABLE, Type::TEXT),
                    (&LEDGER_TABLE, Type::TEXT),
                    (&PRE_BASELINE_TABLE, Type::TEXT),
                ],
            )
            .await
            .map_err(|error| PostgresStoreError::sql(OPERATION, &error))?;
        let kind = |index| -> Result<Option<RelationKind>, PostgresStoreError> {
            Ok(catalog_field::<Option<i8>>(&row, index)?.map(RelationKind))
        };
        Ok(Self {
            namespace_exists: catalog_field(&row, 0)?,
            usage_granted: catalog_field(&row, 1)?,
            holds_objects: catalog_field(&row, 2)?,
            header: kind(3)?,
            ledger: kind(4)?,
            pre_baseline: kind(5)?,
        })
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
                 FROM \"{schema}\".{HEADER_TABLE} LIMIT 2"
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
                 FROM \"{schema}\".{LEDGER_TABLE} LIMIT $1"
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
/// complete progress, ending at the header's schema and floor. A store the owner provisioned directly at its schema has no
/// finished steps, at any schema. Any contradiction, or more than one
/// unfinished step, makes the journal unreadable. A single well-formed
/// unfinished step is reported as recorded even when it does not continue
/// the header: the history ends at the header, so the shared decision's
/// header check also catches a step that overlaps or skips the history.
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
    use zinder_core::Network;
    use zinder_store::schema_admission::{
        JournalState, MigrationJournal, SchemaVersion, StepProgress, StoreHeader, StoreIdentity,
    };

    use super::{LedgerStep, decode_journal, ledger_state};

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
}
