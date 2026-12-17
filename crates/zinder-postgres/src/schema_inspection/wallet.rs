//! Read-only schema admission inspection for a PostgreSQL wallet store.
//!
//! A 1.x wallet store is a root schema, the one the pool names, that holds
//! only the owner's single-row active-generation pointer. The pointer names
//! the generation schema readers serve and, during a rebuild, a staged
//! generation schema. Each generation keeps its own header table and the
//! wallet writer's `wallet_control` readiness record. Inspection follows the
//! pointer to both generations and reports them as one [`StoreObservation`]
//! pair for the shared [`zinder_store::schema_admission`] decision. Every
//! role (writer, reader, readiness probe, schema owner, and `zinder migrate`)
//! assesses the same pair, and the decision alone says what each one does.
//!
//! The pointer row also holds any [`ReplacementRequest`] the derived writer
//! recorded against that pair, in six typed columns that are all null when
//! there is none. Inspection reports the request beside the pair the same
//! row names, even a valid target the decision refuses as foreign or as not
//! fitting the pair, and a staged-source request beside no staged
//! generation, which it refuses as `staged_source_without_stage`. Columns
//! that are partly null or name no request a writer records damage the
//! pointer, so the root is unrecognized and no role takes them for no
//! request. A `replay_stopped` staged-source request
//! for a wallet target is such a request: only a materialized-view
//! generation holds a replay-stop marker. A value the client cannot decode
//! is a read error, as for the header, never a damaged pointer.
//!
//! Everything comes from one repeatable-read, read-only transaction, so the
//! pointer and both generations it names come from one snapshot even while a
//! writer switches generations. The transaction pins its `search_path` and
//! turns `row_security` off for itself only, every existing root or
//! generation schema needs `USAGE`, and each pointer, header, and readiness
//! table is locked and checked for a rewrite right before it is read, as in
//! canonical inspection. Each read is bound to its expected table's OID, so
//! a generation schema renamed onto another generation's name, even one
//! whose tables this transaction already holds, is never read in its place.
//! As in canonical inspection, a read that fails because its name led to a
//! replacement is a retryable change, and every column inspection reads must
//! be stored rather than a PostgreSQL 18 virtual generated column.
//! A generation schema the owner drops after the
//! snapshot, when it retires a stage or the previous active generation, is a
//! retryable change and the retry reads the new pointer. The locks follow the
//! read order and are held until the transaction ends, so a conflicting
//! order can deadlock; that `40P01` error is returned, never retried.
//! Inspection never takes the writer lease, runs DDL,
//! initializes, or repairs anything, and it never decodes the wallet's
//! canonical binding or any layout-specific row: from `wallet_control` it
//! reads only `id` and `build_state`, and only beside a valid wallet header.
//! Behind a missing or defective header it reads, locks, and needs a grant
//! on nothing else in that generation.

use tokio_postgres::{Row, Transaction};
use zinder_store::schema_admission::{
    GenerationObservation, HeaderDefect, JournalState, RebuildState, RebuildTrigger,
    ReplacementRequest, SchemaSupport, SourceStanding, StoreContents, StoreEngine, StoreHeader,
    StoreIdentity, StoreObservation,
};

use super::{
    Census, GENERATION_POINTER_TABLE, HEADER_COLUMNS, HEADER_TABLE, HEADER_TEXT_LIMIT,
    LEDGER_COLUMNS, LEDGER_TABLE, OPERATION, Relation, SnapshotTable, begin_inspection,
    catalog_field, checkpoint, ledger_journal, missing_header, names_no_trusted_lineage,
    read_header, unread_ledger_behind,
};
use crate::PostgresStoreError;
use crate::connection::{PostgresClientPool, PostgresPoolConfig, PostgresProbePool, ReadDeadline};
use crate::wallet_schema::{BUILD_STATE_BUILDING, BUILD_STATE_READY, validate_postgres_identifier};

/// The wallet writer's control table. In a 1.x generation its `build_state`
/// is the readiness record; in a 0.x wallet schema it marks the earlier
/// layout.
const CONTROL_TABLE: &str = "wallet_control";

/// Columns of the generation pointer that inspection reads.
///
/// `staged_schema` is null when no rebuild is staged. The `request_*`
/// columns hold the derived writer's [`ReplacementRequest`]: the target
/// header's fields, as in `store_header`, and the reason's serialized tag
/// and detail. All six are null when no request is recorded.
const POINTER_COLUMNS: &[(&str, &str)] = &[
    ("active_schema", "text"),
    ("staged_schema", "text"),
    ("request_identity", "text"),
    ("request_network", "text"),
    ("request_schema_version", "integer"),
    ("request_compat_floor", "integer"),
    ("request_reason", "text"),
    ("request_reason_detail", "text"),
];

/// Every trigger a writer can request a replacement for.
const REQUEST_TRIGGERS: [RebuildTrigger; 4] = [
    RebuildTrigger::ReplayContractChanged,
    RebuildTrigger::SourceCursorExpired,
    RebuildTrigger::SourceHistoryReplaced,
    RebuildTrigger::FenceDiverged,
];

/// Every staged standing of the shared model, in its order.
///
/// Only those that require a fresh generation yield a request
/// ([`ReplacementRequest::for_staged_source`]), and only for a target whose
/// store can report the standing ([`records_standing`]).
const REQUEST_STANDINGS: [SourceStanding; 16] = [
    SourceStanding::Unknown,
    SourceStanding::Current,
    SourceStanding::BehindActive,
    SourceStanding::BehindSource,
    SourceStanding::CursorExpired,
    SourceStanding::CursorExhausted,
    SourceStanding::FenceDiverged,
    SourceStanding::FenceReorganized,
    SourceStanding::TransitionUnfinished,
    SourceStanding::ConsumerHistoryBehind,
    SourceStanding::ConsumerHistoryUnproven,
    SourceStanding::ReplayStopped,
    SourceStanding::ReplayContractDiffers,
    SourceStanding::LineageDiffers,
    SourceStanding::CursorEventDiffers,
    SourceStanding::CursorUnrecorded,
];

/// Columns of the readiness record that inspection reads.
const READINESS_COLUMNS: &[(&str, &str)] = &[("id", "smallint"), ("build_state", "smallint")];

/// Columns every 0.x wallet `wallet_control` table has had, from the first
/// release that provisioned a PostgreSQL wallet schema.
const PRE_BASELINE_COLUMNS: &[(&str, &str)] = &[
    ("store_identity", "text"),
    ("schema_version", "integer"),
    ("network_id", "integer"),
];

/// The schema support of this binary's PostgreSQL wallet store: the 1.x
/// baseline. A derived store has no upgrade steps; its writer rebuilds it.
#[must_use]
pub fn wallet_schema_support() -> SchemaSupport {
    SchemaSupport::baseline(StoreEngine::Postgres, StoreIdentity::Wallet)
}

/// Which pointer column named a generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GenerationSlot {
    /// The generation readers serve.
    Active,
    /// The generation a rebuild is filling.
    Staged,
}

/// A generation schema the pointer named, and what inspection found there.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObservedGeneration {
    schema_name: String,
    slot: GenerationSlot,
    observation: GenerationObservation,
}

impl ObservedGeneration {
    /// The generation's schema name.
    #[must_use]
    pub fn schema_name(&self) -> &str {
        &self.schema_name
    }

    /// Whether the pointer names it as the active or the staged generation.
    #[must_use]
    pub const fn slot(&self) -> GenerationSlot {
        self.slot
    }

    /// What inspection found in this generation: its contents, journal, and
    /// rebuild state.
    #[must_use]
    pub const fn observation(&self) -> GenerationObservation {
        self.observation
    }
}

/// What read-only inspection found at a PostgreSQL wallet store, from one
/// snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalletStoreInspection {
    observation: StoreObservation,
    active: Option<ObservedGeneration>,
    staged: Option<ObservedGeneration>,
}

impl WalletStoreInspection {
    const fn without_generation(observation: &StoreObservation) -> Self {
        Self {
            observation: *observation,
            active: None,
            staged: None,
        }
    }

    /// The observation every role assesses with
    /// [`zinder_store::schema_admission::AdmissionContext::assess`]: the
    /// active generation, paired with the staged generation
    /// ([`StoreObservation::with_staged_generation`]) whenever the pointer
    /// names one, or the root schema's own contents when it holds no
    /// readable generation pointer. A [`ReplacementRequest`] the pointer
    /// row records is added with
    /// [`StoreObservation::with_replacement_request`].
    ///
    /// A staged generation is reported as found, even when it is missing,
    /// damaged, READY, or foreign, so the decision validates both
    /// generations and chooses each role's disposition.
    #[must_use]
    pub const fn observation(&self) -> StoreObservation {
        self.observation
    }

    /// The active generation readers serve, observed in the same snapshot,
    /// or `None` when the root schema holds no readable generation pointer.
    /// It is reported even when it is missing or damaged, so the report
    /// names its schema.
    #[must_use]
    pub const fn active_generation(&self) -> Option<&ObservedGeneration> {
        self.active.as_ref()
    }

    /// The staged generation the pointer names, observed in the same
    /// snapshot, even when it is missing or damaged.
    #[must_use]
    pub const fn staged_generation(&self) -> Option<&ObservedGeneration> {
        self.staged.as_ref()
    }
}

/// Inspects the wallet store whose root schema `pool_config` names, without
/// changing it.
///
/// # Errors
///
/// Returns a [`PostgresStoreError`] when the root schema name is invalid or
/// reserved, or the database cannot be read. That includes a role that lacks
/// `USAGE` on the root or on an existing active or staged generation schema,
/// or `SELECT` on the pointer, on a generation's header, or on the
/// `wallet_control` table beside a valid wallet header, a row-level security
/// policy on any of them that
/// applies to the role, and a retryable serialization failure when one of
/// them, or a root or generation schema, was dropped, replaced, or rewritten
/// after the snapshot. A deadlock with another transaction's locks returns
/// SQLSTATE `40P01` and is not retried. These are never reported as an
/// observation; the caller retries or stops.
///
/// The whole inspection, pool initialization included, has one budget equal
/// to the statement timeout, measured from the call, as in
/// [`inspect_canonical_store`](super::inspect_canonical_store). When it runs
/// out first, inspection returns [`PostgresStoreError::ReadDeadlineElapsed`],
/// and an initialization still queued behind a busy blocking pool is
/// cancelled. The root name and the pool's other settings are checked before
/// any blocking work, so an invalid configuration is reported as such even
/// when the budget is spent.
pub async fn inspect_wallet_store(
    pool_config: &PostgresPoolConfig,
) -> Result<WalletStoreInspection, PostgresStoreError> {
    validate_postgres_identifier(&pool_config.schema_name, "wallet schema name")?;
    // Pool initialization spends from the inspection's own budget.
    let deadline = ReadDeadline::start(OPERATION, pool_config.statement_timeout);
    let pool = PostgresClientPool::new_async_within(pool_config.clone(), deadline).await?;
    inspect_wallet_store_within(&pool, deadline).await
}

impl PostgresProbePool {
    /// Inspects this pool's wallet store without changing it, reusing pooled
    /// connections. See [`inspect_wallet_store`].
    ///
    /// # Errors
    ///
    /// Returns a [`PostgresStoreError`] when the database cannot be read.
    pub async fn inspect_wallet_store(&self) -> Result<WalletStoreInspection, PostgresStoreError> {
        inspect_wallet_store_with_pool(self.inner()).await
    }
}

async fn inspect_wallet_store_with_pool(
    pool: &PostgresClientPool,
) -> Result<WalletStoreInspection, PostgresStoreError> {
    let deadline = ReadDeadline::start(OPERATION, pool.statement_timeout());
    inspect_wallet_store_within(pool, deadline).await
}

async fn inspect_wallet_store_within(
    pool: &PostgresClientPool,
    deadline: ReadDeadline,
) -> Result<WalletStoreInspection, PostgresStoreError> {
    let root = validate_postgres_identifier(pool.schema_name(), "wallet schema name")?.to_owned();
    pool.with_read_transaction_within(deadline, move |txn| {
        Box::pin(async move {
            begin_inspection(&txn).await?;
            let inspection = observe(&txn, &root).await?;
            Ok((txn, inspection))
        })
    })
    .await
}

/// The OIDs of every metadata table the transaction has read, in read order.
///
/// Each read's lock check requires the transaction to hold relation locks
/// only on these tables and on catalogs, and binds the read itself to the
/// one table it expects.
type BoundTables = Vec<u32>;

async fn observe(
    txn: &Transaction<'_>,
    root: &str,
) -> Result<WalletStoreInspection, PostgresStoreError> {
    checkpoint("attempt").await;
    let census = Census::read(txn, root, CONTROL_TABLE).await?;
    if census.is_fresh() {
        return Ok(WalletStoreInspection::without_generation(
            &StoreObservation::new(StoreContents::Empty),
        ));
    }
    let mut bound = BoundTables::new();
    let Some(pointer_table) = census.pointer else {
        let observation = observe_without_pointer(txn, root, &census, &mut bound).await?;
        return Ok(WalletStoreInspection::without_generation(&observation));
    };
    // The root holds the pointer and never a header of its own: a root that
    // has both cannot say which header is the store's.
    let pointer_table = if census.header.is_none() && pointer_table.is_readable_table() {
        SnapshotTable::find(
            txn,
            root,
            GENERATION_POINTER_TABLE,
            pointer_table,
            POINTER_COLUMNS,
        )
        .await?
    } else {
        None
    };
    let pointer = match pointer_table {
        Some(table) => read_pointer(txn, root, &table, &mut bound).await?,
        None => None,
    };
    let Some(pointer) = pointer else {
        return Ok(WalletStoreInspection::without_generation(
            &StoreObservation::new(StoreContents::Unrecognized),
        ));
    };
    let root_ledger = census.ledger.is_some();
    let active = observe_generation(
        txn,
        pointer.active,
        GenerationSlot::Active,
        root_ledger,
        &mut bound,
    )
    .await?;
    let mut observation = StoreObservation::from(active.observation);
    let staged = match pointer.staged {
        Some(staged) => {
            let staged =
                observe_generation(txn, staged, GenerationSlot::Staged, root_ledger, &mut bound)
                    .await?;
            observation = observation.with_staged_generation(staged.observation);
            Some(staged)
        }
        None => None,
    };
    // The request comes from the same pointer row as the pair, so it is
    // bound to exactly the pair this snapshot observed. The decision, not
    // inspection, checks that its target fits that pair.
    if let Some(request) = pointer.request {
        observation = observation.with_replacement_request(request);
    }
    Ok(WalletStoreInspection {
        observation,
        active: Some(active),
        staged,
    })
}

/// Classifies a non-empty root with no generation pointer.
async fn observe_without_pointer(
    txn: &Transaction<'_>,
    root: &str,
    census: &Census,
    bound: &mut BoundTables,
) -> Result<StoreObservation, PostgresStoreError> {
    if !census.has_v1_metadata() {
        let pre_baseline = match census.control.filter(|control| control.is_table()) {
            Some(control) => {
                SnapshotTable::find(txn, root, CONTROL_TABLE, control, PRE_BASELINE_COLUMNS)
                    .await?
                    .is_some()
            }
            None => false,
        };
        let contents = if pre_baseline {
            StoreContents::PreBaseline
        } else {
            StoreContents::Unrecognized
        };
        return Ok(StoreObservation::new(contents));
    }
    let Some(header) = census.header else {
        // As in canonical inspection, a ledger with the owner's frozen shape
        // and no header relation is a 1.x store missing its required header,
        // such as a canonical schema configured as the wallet schema. The
        // ledger is never locked or read behind it.
        if let Some(ledger) = census.ledger.filter(|ledger| ledger.is_readable_table())
            && SnapshotTable::find(txn, root, LEDGER_TABLE, ledger, LEDGER_COLUMNS)
                .await?
                .is_some()
        {
            return Ok(missing_header(census.ledger));
        }
        return Ok(StoreObservation::new(StoreContents::Unrecognized));
    };
    let header_table = if header.is_readable_table() {
        SnapshotTable::find(txn, root, HEADER_TABLE, header, HEADER_COLUMNS).await?
    } else {
        None
    };
    let Some(header_table) = header_table else {
        return Ok(StoreObservation::new(StoreContents::Unrecognized));
    };
    // A header in the root belongs to another store, such as a canonical
    // schema configured as the wallet schema, and is reported so the
    // decision names the identity it found. A wallet header without its
    // pointer is an incomplete store.
    bound.push(header_table.relation.oid);
    let contents = read_header(txn, &header_table, bound).await?;
    // A missing or defective header is reported exactly as canonical
    // inspection reports it, beside the ledger relation the snapshot found,
    // which is never read behind it.
    if names_no_trusted_lineage(&contents) {
        return Ok(unread_ledger_behind(contents, census.ledger));
    }
    let StoreContents::Header(header) = contents else {
        return Ok(StoreObservation::new(contents));
    };
    if header.identity() == StoreIdentity::Wallet {
        return Ok(StoreObservation::new(StoreContents::Unrecognized));
    }
    // A foreign header is reported beside the ledger relation, unread.
    Ok(StoreObservation::new(contents).with_journal(ledger_journal(census.ledger.is_some())))
}

/// Classifies a generation schema the pointer named.
async fn observe_generation(
    txn: &Transaction<'_>,
    schema_name: String,
    slot: GenerationSlot,
    root_ledger: bool,
    bound: &mut BoundTables,
) -> Result<ObservedGeneration, PostgresStoreError> {
    let observation = observe_generation_schema(txn, &schema_name, root_ledger, bound).await?;
    Ok(ObservedGeneration {
        schema_name,
        slot,
        observation,
    })
}

/// What a generation schema holds. A generation is never empty: one that is
/// gone or holds no header relation is a missing header beside 1.x
/// metadata.
async fn observe_generation_schema(
    txn: &Transaction<'_>,
    schema: &str,
    root_ledger: bool,
    bound: &mut BoundTables,
) -> Result<GenerationObservation, PostgresStoreError> {
    // A missing generation has no census and no grant to check; an existing
    // one without `USAGE` is an error, never a missing header.
    let census = Census::read(txn, schema, CONTROL_TABLE).await?;
    // Only the root holds the generation pointer. A generation that holds
    // one, of any relation kind, cannot say which store its header
    // describes, as in the root and canonical checks.
    if census.pointer.is_some() {
        return Ok(GenerationObservation::new(StoreContents::Unrecognized));
    }
    // A derived store is rebuilt rather than migrated, so a ledger in the
    // root or the generation is reported, never hidden; the decision refuses
    // it after the identity and network checks.
    let journal = ledger_journal(root_ledger || census.ledger.is_some());
    let Some(header_table) = census.header else {
        return Ok(unread_behind_header(
            StoreContents::InvalidHeader {
                defect: HeaderDefect::MissingHeader,
            },
            journal,
            census.control,
        ));
    };
    let header_table = if header_table.is_readable_table() {
        SnapshotTable::find(txn, schema, HEADER_TABLE, header_table, HEADER_COLUMNS).await?
    } else {
        None
    };
    let Some(header_table) = header_table else {
        return Ok(GenerationObservation::new(StoreContents::Unrecognized));
    };
    bound.push(header_table.relation.oid);
    // The shared header read reports a correctly shaped header table with
    // no row as a missing header, more than one row as unrecognized, and an
    // intact row with a defective field as a defective header that keeps
    // the identity and network it names, so the decision refuses a foreign
    // one as foreign in either slot.
    let contents = read_header(txn, &header_table, bound).await?;
    let StoreContents::Header(header) = contents else {
        if names_no_trusted_lineage(&contents) {
            return Ok(unread_behind_header(contents, journal, census.control));
        }
        return Ok(GenerationObservation::new(contents));
    };
    // Another store's readiness is not a wallet readiness record, and is
    // never read. The decision refuses the identity before it looks at
    // readiness.
    let rebuild = if header.identity() == StoreIdentity::Wallet {
        read_readiness(txn, schema, census.control, bound).await?
    } else {
        RebuildState::Absent
    };
    Ok(GenerationObservation::new(contents)
        .with_journal(journal)
        .with_rebuild(rebuild))
}

/// A generation whose header is missing or defective, reported with the
/// metadata the snapshot's catalogs show beside it.
///
/// A missing or defective header names no lineage the decision can trust,
/// so inspection neither locks nor reads the readiness record behind it and
/// needs no grant on it, as canonical inspection never reads a ledger
/// behind a missing header. A relation that exists under the ledger or
/// readiness name is still evidence, so it is reported as unreadable rather
/// than hidden as absent; the decision refuses the header before it looks
/// at either.
fn unread_behind_header(
    contents: StoreContents,
    journal: JournalState,
    control: Option<Relation>,
) -> GenerationObservation {
    let rebuild = if control.is_some() {
        RebuildState::Unreadable
    } else {
        RebuildState::Absent
    };
    GenerationObservation::new(contents)
        .with_journal(journal)
        .with_rebuild(rebuild)
}

/// The decoded pointer row: the active generation, any staged one, and any
/// replacement request recorded against that pair.
struct GenerationPointer {
    active: String,
    staged: Option<String>,
    request: Option<ReplacementRequest>,
}

impl GenerationPointer {
    /// Decodes a pointer row. Each name must be a valid, non-reserved schema
    /// identifier other than the root, and the staged generation must differ
    /// from the active one. The request columns must be all null or name a
    /// request this binary can represent. Otherwise the pointer is damaged.
    ///
    /// A representable request is kept whatever the pair, including a
    /// staged-source request beside no staged generation: the decision, not
    /// inspection, refuses that orphan as `staged_source_without_stage`, so
    /// its writer and owner name the request to clear while the readers of
    /// a READY active generation keep serving.
    fn decode(root: &str, fields: PointerFields) -> Option<Self> {
        let valid = |name: &str| {
            validate_postgres_identifier(name, "generation schema name").is_ok() && name != root
        };
        let active = fields.active.filter(|name| valid(name))?;
        let staged = match fields.staged {
            None => None,
            Some(name) if valid(&name) && name != active => Some(name),
            Some(_) => return None,
        };
        let request = fields.request.decode().ok()?;
        Some(Self {
            active,
            staged,
            request,
        })
    }
}

/// A pointer row as read: each text bounded to [`HEADER_TEXT_LIMIT`]
/// characters, every value a nullable built-in type.
struct PointerFields {
    active: Option<String>,
    staged: Option<String>,
    request: RequestFields,
}

/// The request columns of a pointer row, as read.
struct RequestFields {
    identity: Option<String>,
    network: Option<String>,
    schema_version: Option<i32>,
    compat_floor: Option<i32>,
    reason: Option<String>,
    reason_detail: Option<String>,
}

/// Request columns that neither are all null nor name a request this binary
/// can represent.
struct MalformedRequest;

impl RequestFields {
    /// The recorded request, `None` when every column is null, or
    /// [`MalformedRequest`] for a partial row, a target that is not a valid
    /// header, or a reason no writer records.
    ///
    /// A valid target of another identity or network, or one that does not
    /// fit the observed pair, is still a request: the decision refuses it
    /// with the matching defect. The reason must equal the serialized form
    /// of a request this binary can build for the target, so a standing
    /// that never requires a fresh generation, one the target's store never
    /// reports ([`records_standing`]), an unknown name, or a value cut at
    /// [`HEADER_TEXT_LIMIT`] matches nothing.
    fn decode(self) -> Result<Option<ReplacementRequest>, MalformedRequest> {
        let fields = (
            self.identity,
            self.network,
            self.schema_version,
            self.compat_floor,
            self.reason,
            self.reason_detail,
        );
        let (identity, network, schema, floor, reason, detail) = match fields {
            (None, None, None, None, None, None) => return Ok(None),
            (
                Some(identity),
                Some(network),
                Some(schema),
                Some(floor),
                Some(reason),
                Some(detail),
            ) => (identity, network, schema, floor, reason, detail),
            _ => return Err(MalformedRequest),
        };
        let target = StoreHeader::from_postgres_row(&identity, &network, schema, floor)
            .map_err(|_| MalformedRequest)?;
        let mut encoded = serde_json::Map::new();
        encoded.insert(reason, serde_json::Value::String(detail));
        let encoded = serde_json::Value::Object(encoded);
        requests_for(target)
            .find(|request| {
                serde_json::to_value(request.reason()).is_ok_and(|reason| reason == encoded)
            })
            .map(Some)
            .ok_or(MalformedRequest)
    }
}

/// Every request a writer can record for `target`.
fn requests_for(target: StoreHeader) -> impl Iterator<Item = ReplacementRequest> {
    REQUEST_TRIGGERS
        .into_iter()
        .map(move |trigger| ReplacementRequest::for_trigger(target, trigger))
        .chain(
            REQUEST_STANDINGS
                .into_iter()
                .filter(move |standing| records_standing(target.identity(), *standing))
                .filter_map(move |standing| {
                    ReplacementRequest::for_staged_source(target, standing)
                }),
        )
}

/// Whether a stage of a store with `identity` can report `standing`, so a
/// writer can record a staged-source request for it.
///
/// Only a materialized-view generation holds a replay-stop marker, so a
/// wallet stage never reports [`SourceStanding::ReplayStopped`]. A wallet
/// target with that reason is malformed rather than a request the decision
/// would act on. Another identity's target with it is a valid foreign
/// request, which the decision refuses by name.
const fn records_standing(identity: StoreIdentity, standing: SourceStanding) -> bool {
    !matches!(
        (identity, standing),
        (StoreIdentity::Wallet, SourceStanding::ReplayStopped)
    )
}

/// Reads the single pointer row, or `None` when the pointer is damaged.
async fn read_pointer(
    txn: &Transaction<'_>,
    root: &str,
    table: &SnapshotTable,
    bound: &mut BoundTables,
) -> Result<Option<GenerationPointer>, PostgresStoreError> {
    bound.push(table.relation.oid);
    let rows = table
        .read(
            txn,
            bound,
            &format!(
                "left(active_schema, {HEADER_TEXT_LIMIT}), left(staged_schema, {HEADER_TEXT_LIMIT}), \
                 left(request_identity, {HEADER_TEXT_LIMIT}), \
                 left(request_network, {HEADER_TEXT_LIMIT}), \
                 request_schema_version::int4, request_compat_floor::int4, \
                 left(request_reason, {HEADER_TEXT_LIMIT}), \
                 left(request_reason_detail, {HEADER_TEXT_LIMIT})"
            ),
            2,
        )
        .await?;
    // The owner writes exactly one row when it provisions the store.
    let [row] = rows.as_slice() else {
        return Ok(None);
    };
    // A value the client cannot decode is a read error, not a damaged
    // pointer: reporting it as unrecognized would recommend a rebuild of a
    // store that may read on its own, as for the header.
    Ok(GenerationPointer::decode(root, pointer_fields(row)?))
}

/// Decodes the pointer row. A null is `None`, which [`GenerationPointer`]
/// judges; only a value the client cannot decode is an error, which names
/// the column and the decoding failure, never the value.
fn pointer_fields(row: &Row) -> Result<PointerFields, PostgresStoreError> {
    Ok(PointerFields {
        active: catalog_field(row, 0)?,
        staged: catalog_field(row, 1)?,
        request: RequestFields {
            identity: catalog_field(row, 2)?,
            network: catalog_field(row, 3)?,
            schema_version: catalog_field(row, 4)?,
            compat_floor: catalog_field(row, 5)?,
            reason: catalog_field(row, 6)?,
            reason_detail: catalog_field(row, 7)?,
        },
    })
}

/// Projects the rebuild state from the generation's readiness record.
///
/// Every value is a built-in type, as in the header read.
async fn read_readiness(
    txn: &Transaction<'_>,
    schema: &str,
    control: Option<Relation>,
    bound: &mut BoundTables,
) -> Result<RebuildState, PostgresStoreError> {
    // The owner provisions the control table with the header in one
    // transaction, so a generation without a readable one is damaged, not
    // unfinished.
    let control_table = match control.filter(|control| control.is_readable_table()) {
        Some(control) => {
            SnapshotTable::find(txn, schema, CONTROL_TABLE, control, READINESS_COLUMNS).await?
        }
        None => None,
    };
    let Some(control_table) = control_table else {
        return Ok(RebuildState::Unreadable);
    };
    bound.push(control_table.relation.oid);
    let rows = control_table
        .read(txn, bound, "id::int2, build_state::int2", 2)
        .await?;
    let mut records = Vec::with_capacity(rows.len());
    for row in &rows {
        let Some(record) = readiness_fields(row) else {
            return Ok(RebuildState::Unreadable);
        };
        records.push(record);
    }
    Ok(readiness_state(&records))
}

type ReadinessFields = (Option<i16>, Option<i16>);

fn readiness_fields(row: &Row) -> Option<ReadinessFields> {
    Some((row.try_get(0).ok()?, row.try_get(1).ok()?))
}

/// The rebuild state a generation's control rows yield, in either slot.
///
/// The owner provisions a generation with no control row, so none is
/// unfinished, as is a single building row. A single READY row is absent.
/// Any other row set is unreadable. A READY staged generation is reported
/// as found; the shared decision refuses it, because promotion marks a
/// generation READY in the transaction that makes it active.
fn readiness_state(records: &[ReadinessFields]) -> RebuildState {
    match records {
        [] | [(Some(1), Some(BUILD_STATE_BUILDING))] => RebuildState::Unfinished,
        [(Some(1), Some(BUILD_STATE_READY))] => RebuildState::Absent,
        _ => RebuildState::Unreadable,
    }
}

#[cfg(test)]
mod concurrent_change_tests;

#[cfg(test)]
mod decoding_tests;

#[cfg(test)]
mod tests {
    use zinder_core::Network;
    use zinder_store::schema_admission::{
        RebuildState, RebuildTrigger, ReplacementRequest, SchemaVersion, SourceStanding,
        StoreHeader, StoreIdentity,
    };

    use super::{
        BUILD_STATE_BUILDING, BUILD_STATE_READY, GenerationPointer, HEADER_TEXT_LIMIT,
        PointerFields, REQUEST_STANDINGS, REQUEST_TRIGGERS, RequestFields, readiness_state,
        records_standing, requests_for,
    };

    const NO_REQUEST: RequestFields = RequestFields {
        identity: None,
        network: None,
        schema_version: None,
        compat_floor: None,
        reason: None,
        reason_detail: None,
    };

    fn regtest() -> String {
        zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest).to_owned()
    }

    /// Request columns naming a wallet target at schema 2, floor 1.
    fn request_fields(reason: &str, detail: &str) -> RequestFields {
        RequestFields {
            identity: Some("wallet".to_owned()),
            network: Some(regtest()),
            schema_version: Some(2),
            compat_floor: Some(1),
            reason: Some(reason.to_owned()),
            reason_detail: Some(detail.to_owned()),
        }
    }

    fn target(identity: StoreIdentity, network: Network) -> Option<StoreHeader> {
        StoreHeader::new(
            identity,
            network,
            SchemaVersion::new(2)?,
            SchemaVersion::new(1)?,
        )
    }

    fn pointer(
        active: Option<&str>,
        staged: Option<&str>,
        request: RequestFields,
    ) -> Option<GenerationPointer> {
        GenerationPointer::decode(
            "wallet",
            PointerFields {
                active: active.map(str::to_owned),
                staged: staged.map(str::to_owned),
                request,
            },
        )
    }

    fn decode(active: Option<&str>, staged: Option<&str>) -> Option<GenerationPointer> {
        pointer(active, staged, NO_REQUEST)
    }

    /// The request a pointer with `request` names beside a stage, or
    /// `Err` when the pointer is damaged.
    fn decoded_request(request: RequestFields) -> Result<Option<ReplacementRequest>, ()> {
        pointer(Some("wallet_g1"), Some("wallet_g2"), request)
            .map(|pointer| pointer.request)
            .ok_or(())
    }

    /// Request columns naming `identity` on `network` at schema 2, floor 1.
    fn target_fields(
        identity: StoreIdentity,
        network: Network,
        reason: &str,
        detail: &str,
    ) -> RequestFields {
        RequestFields {
            identity: Some(identity.as_str().to_owned()),
            network: Some(zinder_core::wire::encode_zinder_native_chain_name(network).to_owned()),
            ..request_fields(reason, detail)
        }
    }

    #[test]
    fn every_request_a_writer_records_round_trips_through_its_serialized_reason()
    -> Result<(), String> {
        let requestable = REQUEST_STANDINGS
            .into_iter()
            .filter(|standing| standing.requires_fresh_generation())
            .count();
        // A wallet stage never reports `replay_stopped`; a view stage does.
        for (identity, unrecordable) in [
            (StoreIdentity::Wallet, 1),
            (StoreIdentity::MaterializedViews, 0),
        ] {
            let target = target(identity, Network::ZcashRegtest).ok_or("a valid target")?;
            let requests: Vec<ReplacementRequest> = requests_for(target).collect();
            assert_eq!(
                requests.len(),
                REQUEST_TRIGGERS.len() + requestable - unrecordable,
                "{identity:?}"
            );
            for request in requests {
                let Ok(serde_json::Value::Object(encoded)) = serde_json::to_value(request.reason())
                else {
                    return Err(format!("{request:?} serializes as an object"));
                };
                let entries: Vec<_> = encoded.iter().collect();
                let [(reason, serde_json::Value::String(detail))] = entries.as_slice() else {
                    return Err(format!("{request:?} serializes as one tag and detail"));
                };
                assert_eq!(
                    decoded_request(target_fields(
                        identity,
                        Network::ZcashRegtest,
                        reason,
                        detail
                    )),
                    Ok(Some(request)),
                    "{identity:?} {reason} {detail}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn only_a_wallet_target_never_records_a_replay_stopped_standing() {
        for standing in REQUEST_STANDINGS {
            assert_eq!(
                records_standing(StoreIdentity::Wallet, standing),
                standing != SourceStanding::ReplayStopped,
                "{standing:?}"
            );
            for identity in [StoreIdentity::Canonical, StoreIdentity::MaterializedViews] {
                assert!(
                    records_standing(identity, standing),
                    "{identity:?} {standing:?}"
                );
            }
        }
    }

    #[test]
    fn a_replay_stopped_staged_source_request_decodes_only_for_a_foreign_identity()
    -> Result<(), String> {
        for (identity, network) in [
            (StoreIdentity::MaterializedViews, Network::ZcashRegtest),
            (StoreIdentity::MaterializedViews, Network::ZcashTestnet),
            (StoreIdentity::Canonical, Network::ZcashRegtest),
        ] {
            let target = target(identity, network).ok_or("a valid target")?;
            let request =
                ReplacementRequest::for_staged_source(target, SourceStanding::ReplayStopped)
                    .ok_or("a replay_stopped stage requires a fresh generation")?;
            assert_eq!(
                decoded_request(target_fields(
                    identity,
                    network,
                    "staged_source",
                    "replay_stopped"
                )),
                Ok(Some(request)),
                "{identity:?} {network:?}"
            );
        }
        // A wallet stage never holds a replay-stop marker, on any network.
        for network in [Network::ZcashRegtest, Network::ZcashTestnet] {
            assert_eq!(
                decoded_request(target_fields(
                    StoreIdentity::Wallet,
                    network,
                    "staged_source",
                    "replay_stopped"
                )),
                Err(()),
                "{network:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn a_valid_foreign_target_is_reported_for_the_decision_to_refuse() -> Result<(), String> {
        assert_eq!(decoded_request(NO_REQUEST), Ok(None));
        for (identity, network) in [
            (StoreIdentity::Canonical, Network::ZcashRegtest),
            (StoreIdentity::MaterializedViews, Network::ZcashRegtest),
            (StoreIdentity::Wallet, Network::ZcashTestnet),
        ] {
            let fields = RequestFields {
                identity: Some(identity.as_str().to_owned()),
                network: Some(
                    zinder_core::wire::encode_zinder_native_chain_name(network).to_owned(),
                ),
                ..request_fields("rebuild_trigger", "source_cursor_expired")
            };
            let target = target(identity, network).ok_or("a valid target")?;
            assert_eq!(
                decoded_request(fields),
                Ok(Some(ReplacementRequest::for_trigger(
                    target,
                    RebuildTrigger::SourceCursorExpired
                ))),
                "{identity:?} {network:?}"
            );
        }
        Ok(())
    }

    /// [`request_fields`] for a trigger, changed by `change`.
    fn trigger_with(change: impl FnOnce(&mut RequestFields)) -> RequestFields {
        let mut fields = request_fields("rebuild_trigger", "fence_diverged");
        change(&mut fields);
        fields
    }

    /// Request columns that are neither all null nor complete.
    fn partial_requests() -> Vec<(&'static str, RequestFields)> {
        vec![
            (
                "identity only",
                RequestFields {
                    identity: Some("wallet".to_owned()),
                    ..NO_REQUEST
                },
            ),
            ("no identity", trigger_with(|fields| fields.identity = None)),
            ("no network", trigger_with(|fields| fields.network = None)),
            (
                "no schema",
                trigger_with(|fields| fields.schema_version = None),
            ),
            (
                "no floor",
                trigger_with(|fields| fields.compat_floor = None),
            ),
            ("no reason", trigger_with(|fields| fields.reason = None)),
            (
                "no detail",
                trigger_with(|fields| fields.reason_detail = None),
            ),
            (
                "reason only",
                trigger_with(|fields| {
                    *fields = RequestFields {
                        reason: fields.reason.take(),
                        reason_detail: fields.reason_detail.take(),
                        ..NO_REQUEST
                    };
                }),
            ),
        ]
    }

    /// Complete request columns that name no request a writer records.
    fn unrepresentable_requests() -> Vec<(&'static str, RequestFields)> {
        let text = |text: &str| Some(text.to_owned());
        let cut = "cursor_expired".repeat(10);
        let cut = cut.get(..usize::try_from(HEADER_TEXT_LIMIT).unwrap_or(64));
        let mut cases = vec![
            (
                "unknown identity",
                trigger_with(|fields| fields.identity = text("wallets")),
            ),
            (
                "empty identity",
                trigger_with(|fields| fields.identity = text("")),
            ),
            (
                "unknown network",
                trigger_with(|fields| fields.network = text("zcash-regtest ")),
            ),
            (
                "schema zero",
                trigger_with(|fields| fields.schema_version = Some(0)),
            ),
            (
                "schema past u16",
                trigger_with(|fields| fields.schema_version = Some(65_537)),
            ),
            (
                "floor above schema",
                trigger_with(|fields| fields.compat_floor = Some(3)),
            ),
            (
                "negative floor",
                trigger_with(|fields| fields.compat_floor = Some(-1)),
            ),
            (
                "unknown reason",
                request_fields("rebuild", "fence_diverged"),
            ),
            (
                "unknown trigger",
                request_fields("rebuild_trigger", "cursor_expired"),
            ),
            (
                "trigger as a standing",
                request_fields("staged_source", "source_cursor_expired"),
            ),
            (
                "camel case",
                request_fields("rebuild_trigger", "FenceDiverged"),
            ),
            (
                "padded detail",
                request_fields("rebuild_trigger", "fence_diverged "),
            ),
            (
                "cut detail",
                request_fields("staged_source", cut.unwrap_or_default()),
            ),
            (
                "serialized reason",
                request_fields("rebuild_trigger", r#"{"rebuild_trigger":"fence_diverged"}"#),
            ),
        ];
        // A standing that does not rule the stage out never yields a request.
        for standing in REQUEST_STANDINGS {
            if let Ok(serde_json::Value::String(detail)) = serde_json::to_value(standing)
                && !standing.requires_fresh_generation()
            {
                cases.push((
                    "unrequestable standing",
                    request_fields("staged_source", &detail),
                ));
            }
        }
        cases
    }

    /// Complete request columns naming a standing the target's store never
    /// reports: a wallet stage holds no replay-stop marker, on any network.
    fn unreported_standings() -> Vec<(&'static str, RequestFields)> {
        [Network::ZcashRegtest, Network::ZcashTestnet]
            .into_iter()
            .map(|network| {
                (
                    "wallet replay stopped",
                    target_fields(
                        StoreIdentity::Wallet,
                        network,
                        "staged_source",
                        "replay_stopped",
                    ),
                )
            })
            .collect()
    }

    /// Malformed request columns damage the pointer with or without a
    /// stage: keeping a stageless staged-source request never admits one
    /// that is partial, unknown, unrequestable, or unreported.
    #[test]
    fn a_partial_unknown_or_unrequestable_request_damages_the_pointer() {
        for staged in [Some("wallet_g2"), None] {
            let mut cases = partial_requests();
            cases.extend(unrepresentable_requests());
            cases.extend(unreported_standings());
            assert_eq!(cases.len(), 8 + 14 + 8 + 2);
            for (case, fields) in cases {
                assert!(
                    pointer(Some("wallet_g1"), staged, fields).is_none(),
                    "{case} {staged:?}"
                );
            }
        }
    }

    /// A consumer-history standing holds the stage back for its writer to
    /// catch up or validate again, so no writer records it as a request,
    /// for any identity, and its serialized reason never decodes as one.
    #[test]
    fn a_consumer_history_standing_never_yields_or_decodes_as_a_request() -> Result<(), String> {
        let consumer_history = [
            SourceStanding::ConsumerHistoryBehind,
            SourceStanding::ConsumerHistoryUnproven,
        ];
        // The shared model declares them between the unfinished transition
        // and the stopped replay.
        assert!(REQUEST_STANDINGS.windows(4).any(|window| {
            window
                == [
                    SourceStanding::TransitionUnfinished,
                    consumer_history[0],
                    consumer_history[1],
                    SourceStanding::ReplayStopped,
                ]
        }));
        for identity in [
            StoreIdentity::Wallet,
            StoreIdentity::MaterializedViews,
            StoreIdentity::Canonical,
        ] {
            let target = target(identity, Network::ZcashRegtest).ok_or("a valid target")?;
            for standing in consumer_history {
                assert!(!standing.requires_fresh_generation(), "{standing:?}");
                assert_eq!(
                    ReplacementRequest::for_staged_source(target, standing),
                    None,
                    "{identity:?} {standing:?}"
                );
                let serde_json::Value::String(detail) =
                    serde_json::to_value(standing).map_err(|error| error.to_string())?
                else {
                    return Err(format!("{standing:?} serializes as a string"));
                };
                assert!(
                    requests_for(target).all(|request| {
                        serde_json::to_value(request.reason()).is_ok_and(|reason| {
                            reason
                                .get("staged_source")
                                .and_then(serde_json::Value::as_str)
                                != Some(detail.as_str())
                        })
                    }),
                    "{identity:?} {standing:?}"
                );
                assert_eq!(
                    decoded_request(target_fields(
                        identity,
                        Network::ZcashRegtest,
                        "staged_source",
                        &detail
                    )),
                    Err(()),
                    "{identity:?} {detail}"
                );
            }
        }
        Ok(())
    }

    /// Every representable request is kept, with or without a stage.
    ///
    /// A staged-source request beside no stage is an orphan the decision
    /// refuses as
    /// `staged_source_without_stage`, so inspection reports it instead of
    /// damaging the pointer, for a wallet or a foreign target.
    #[test]
    fn a_staged_source_or_trigger_request_is_kept_with_or_without_a_stage() -> Result<(), String> {
        let wallet =
            target(StoreIdentity::Wallet, Network::ZcashRegtest).ok_or("a valid target")?;
        let views = target(StoreIdentity::MaterializedViews, Network::ZcashRegtest)
            .ok_or("a valid target")?;
        let expired = ReplacementRequest::for_staged_source(wallet, SourceStanding::CursorExpired)
            .ok_or("an expired cursor requires a fresh generation")?;
        let stopped = ReplacementRequest::for_staged_source(views, SourceStanding::ReplayStopped)
            .ok_or("a stopped replay requires a fresh generation")?;
        let fenced = ReplacementRequest::for_trigger(wallet, RebuildTrigger::FenceDiverged);
        for staged in [None, Some("wallet_g2")] {
            let cases = [
                (request_fields("staged_source", "cursor_expired"), expired),
                (
                    target_fields(
                        StoreIdentity::MaterializedViews,
                        Network::ZcashRegtest,
                        "staged_source",
                        "replay_stopped",
                    ),
                    stopped,
                ),
                (request_fields("rebuild_trigger", "fence_diverged"), fenced),
            ];
            for (fields, request) in cases {
                let decoded = pointer(Some("wallet_g1"), staged, fields)
                    .ok_or_else(|| format!("{request:?} {staged:?} damaged the pointer"))?;
                assert_eq!(decoded.staged.as_deref(), staged);
                assert_eq!(decoded.request, Some(request), "{staged:?}");
            }
        }
        Ok(())
    }
    #[test]
    fn a_pointer_names_distinct_valid_generations_other_than_the_root() {
        let decode = |active, staged| decode(active, staged).is_some();
        assert!(decode(Some("wallet_g1"), None));
        assert!(decode(Some("wallet_g1"), Some("wallet_g2")));
        assert!(!decode(None, None));
        assert!(!decode(None, Some("wallet_g2")));
        assert!(!decode(Some("wallet"), None));
        assert!(!decode(Some("wallet_g1"), Some("wallet")));
        assert!(!decode(Some("wallet_g1"), Some("wallet_g1")));
        assert!(!decode(Some("Wallet_G1"), None));
        assert!(!decode(Some("pg_temp"), None));
        assert!(!decode(Some("information_schema"), None));
        assert!(!decode(Some(""), None));
        assert!(!decode(Some("wallet_g1"), Some("bad name")));
        assert!(!decode(Some(&"w".repeat(64)), None));
    }

    #[test]
    fn readiness_distinguishes_unfinished_from_damaged() {
        let building = (Some(1), Some(BUILD_STATE_BUILDING));
        let ready = (Some(1), Some(BUILD_STATE_READY));
        assert_eq!(readiness_state(&[]), RebuildState::Unfinished);
        assert_eq!(readiness_state(&[building]), RebuildState::Unfinished);
        assert_eq!(readiness_state(&[ready]), RebuildState::Absent);
        for damaged in [
            vec![(Some(1), Some(3))],
            vec![(Some(1), Some(0))],
            vec![(Some(1), None)],
            vec![(Some(2), Some(BUILD_STATE_READY))],
            vec![(None, Some(BUILD_STATE_BUILDING))],
            vec![building, ready],
            vec![ready, ready],
        ] {
            assert_eq!(
                readiness_state(&damaged),
                RebuildState::Unreadable,
                "{damaged:?}"
            );
        }
    }
}
