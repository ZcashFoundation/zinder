//! PostgreSQL wallet projection schema definition, invariants, and least-privilege setup.
//!
//! This module defines the physical PostgreSQL schema for wallet projections
//! alongside the canonical schema in [`crate::schema`].
//!
//! # Lease Table and `WALLET_REQUIRED_TABLES` Decision
//!
//! [`WALLET_REQUIRED_TABLES`] includes `wallet_writer_fence` (the wallet writer
//! lease table). Both the projector write transitions and the live-window
//! displaced-block prune path read and lock `wallet_writer_fence` to verify
//! `owner_id`, `lease_term`, and `lease_expires_at` before mutating or deleting
//! rows (matching `canonical_writer_fence` in [`crate::schema`]). Any schema
//! admission check must verify `wallet_writer_fence` exists via `to_regclass`,
//! while [`require_empty_wallet_store`] excludes `wallet_writer_fence` because
//! a lease claim commits independently before initial construction.
//!
//! No separate reader-lease table is included: the least-privilege `reader`
//! role is strictly `SELECT`-only across stateless transaction-pooled
//! connections (`READ ONLY`). Displaced `live_block` rows remain readable for
//! concurrent pinned snapshots via `displaced = TRUE` and `displaced_at` grace
//! retention rather than reader-written lease rows.
//!
//! # Logical Evidence Row Counts and `projection_digest`
//!
//! The seven count columns on `wallet_control` store **logical** projection row
//! counts matching `zinder_wallet_projection::WalletProjectionFamilyRowCounts`,
//! not raw physical PostgreSQL table row counts. Across `settled_*` and active
//! `live_*` rows (joined with `live_block.displaced = FALSE`), each logical
//! count is computed as:
//!
//! - `transparent_unspent_output_count`: settled unspent outputs not spent in
//!   active live blocks plus active live created outputs not spent in active
//!   live blocks (`settled_unspent_output` + active `live_created_output` minus
//!   active `live_spent_output`).
//! - `transparent_unspent_output_by_address_count`: equal to
//!   `transparent_unspent_output_count` (in PostgreSQL, backed by the address
//!   indexes on `settled_unspent_output` and `live_created_output` rather than
//!   a separate duplicated table).
//! - `transparent_spent_output_count`: `COALESCE(SUM(entry_count), 0)` across
//!   `settled_tx_spends` (logical packed spend entries, not physical bucket
//!   rows) plus active `live_spent_output` row count.
//! - `transparent_address_transaction_count`: `COALESCE(SUM(entry_count), 0)`
//!   across `settled_address_tx_chunk` (logical packed entries, not physical
//!   chunk rows) plus active `live_address_transaction` row count.
//! - `transparent_address_balance_count`: count of `lock_hash` keys whose net
//!   balance across `settled_address_balance` and active
//!   `live_address_balance_delta` is strictly positive (`> 0`).
//! - `reorg_undo_count`: count of active `live_block` rows (`displaced = FALSE`),
//!   equal to `source_tip_height - settled_tip_height`.
//! - `block_hash_by_height_count`: `settled_block_hash` row count plus active
//!   `live_block` row count (`displaced = FALSE`), equal to
//!   `source_sequence_block_count`.
//!
//! `WalletProjectionReadyEvidence::projection_digest` is omitted from
//! `wallet_control` and derived on read via
//! `WalletProjectionAccumulator::display_digest()`, preventing unverified
//! split-brain divergence between a stored digest and `projection_accumulator`.

use tokio_postgres::{Transaction, types::Type};
use zinder_core::Network;
use zinder_store::schema_admission::{AdmissionRole, ReasonCode, StoreIdentity};
use zinder_wallet_projection::{
    REQUIRED_CANONICAL_CONTRACT_IDENTITY, REQUIRED_CANONICAL_FACTS_DIGEST_VERSION,
    REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION, REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION,
    WALLET_PROJECTION_ACCUMULATOR_LEN, WALLET_PROJECTION_ACCUMULATOR_VERSION,
    WALLET_PROJECTION_SCHEMA_VERSION, WALLET_PROJECTION_STORE_IDENTITY,
    WALLET_PROJECTION_VALUE_ENCODING_VERSION,
};
use zinder_wallet_projection::{UTXO_SET_COMMITMENT_LEN, UtxoSetCommitmentScheme};

use crate::PostgresStoreError;
use crate::canonical_admission::require_empty_in_txn;
use crate::connection::PostgresClientPool;
use crate::schema::{
    render_ledger_ddl, render_store_header_ddl, schema_has_non_fence_rows, validate_schema_name,
};
use crate::schema_inspection::{HEADER_TABLE, LEDGER_TABLE};
use crate::schema_upgrade::wallet_schema_support;
use crate::wallet_admission::admit_wallet_in_txn;

/// The PostgreSQL wallet schema this binary builds and reads, recorded in
/// `wallet_control` and required by every pinned read and writer commit.
///
/// It equals the schema in `store_header_v1`. A build records it, and a schema
/// step's finishing transaction updates `wallet_control` with the header. A
/// read pinned before a step finished, or before its schema was dropped and
/// rebuilt at another version, therefore fails instead of decoding rows of
/// another schema.
pub const WALLET_SCHEMA_FORMAT_VERSION: i32 = if cfg!(zinder_migration_rehearsal) {
    2
} else {
    1
};

/// [`WALLET_SCHEMA_FORMAT_VERSION`] as `u16`. A release without a wallet step
/// records [`WALLET_PROJECTION_SCHEMA_VERSION`].
pub const WALLET_SCHEMA_FORMAT_VERSION_U16: u16 = if cfg!(zinder_migration_rehearsal) {
    2
} else {
    WALLET_PROJECTION_SCHEMA_VERSION
};

/// The table the migration rehearsal's sample wallet step adds. It holds each
/// settled block's hash by height, as `settled_block_hash` does.
#[cfg(zinder_migration_rehearsal)]
pub(crate) const WALLET_REHEARSAL_TABLE: &str = "rehearsal_settled_block";

/// Number of settled address-history entries packed into one full
/// `settled_address_tx_chunk` row (`K = 128`).
pub const WALLET_ADDRESS_TX_CHUNK_ENTRIES: usize = 128;

/// Byte width of one packed address-history entry in
/// `settled_address_tx_chunk`: `[height: u32 BE][tx_index: u32 BE][txid: 32]`.
pub const WALLET_PACKED_ENTRY_BYTES: usize = 40;

/// Number of output indices grouped into one `settled_tx_spends` bucket
/// (`output_bucket = output_index / 32`).
pub const WALLET_SPEND_BUCKET_OUTPUTS: u32 = 32;

/// Byte width of one packed spend entry in `settled_tx_spends`:
/// `[output_index: u32 BE][spending_txid: 32][spending_height: u32 BE][spending_tx_index: u32 BE][input_index: u32 BE][input_kind: u8]`.
pub const WALLET_PACKED_SPEND_ENTRY_BYTES: usize = 49;

/// Maximum inclusive value for consensus-bounded `INT4` height and index columns.
pub const WALLET_INT4_MAX_BOUND: u32 = i32::MAX as u32;

pub(crate) const WALLET_STORE_IDENTITY_STR: &str = "wallet";
pub(crate) const WALLET_VALUE_ENCODING_VERSION: u16 = WALLET_PROJECTION_VALUE_ENCODING_VERSION;
pub(crate) const WALLET_ACCUMULATOR_VERSION: u16 = WALLET_PROJECTION_ACCUMULATOR_VERSION;
pub(crate) const WALLET_ACCUMULATOR_LEN: usize = WALLET_PROJECTION_ACCUMULATOR_LEN;
pub(crate) const WALLET_UTXO_COMMITMENT_SCHEME_ID: u32 =
    UtxoSetCommitmentScheme::LtHash16ChaCha12Locks.id();
pub(crate) const WALLET_EVENT_CURSOR_VERSION: u8 = 1;
pub(crate) const WALLET_EVENT_CURSOR_LEN: usize = 9;
pub(crate) const BUILD_STATE_BUILDING: i16 = 1;
pub(crate) const BUILD_STATE_READY: i16 = 2;
const SCRIPT_KIND_RAW: u8 = 0;
const SCRIPT_KIND_P2PKH: u8 = 1;
const SCRIPT_KIND_P2SH: u8 = 2;
const LOCK_KIND_POST_QUANTUM: u8 = 3;
const ENCODED_LOCK_SCRIPT_HASH_LEN: usize = 21;
const ENCODED_LOCK_POST_QUANTUM_LEN: usize = 35;
pub(crate) const INPUT_KIND_SCRIPT: i16 = 0;
pub(crate) const INPUT_KIND_POST_QUANTUM: i16 = 1;

const fn const_bytes_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left[index] != right[index] {
            return false;
        }
        index += 1;
    }
    true
}

const _: () = {
    assert!(WALLET_SCHEMA_FORMAT_VERSION == WALLET_SCHEMA_FORMAT_VERSION_U16 as i32);
    assert!(WALLET_PROJECTION_SCHEMA_VERSION == 1);
    assert!(WALLET_VALUE_ENCODING_VERSION == 1);
    assert!(const_bytes_eq(
        WALLET_STORE_IDENTITY_STR.as_bytes(),
        WALLET_PROJECTION_STORE_IDENTITY,
    ));
    assert!(const_bytes_eq(
        REQUIRED_CANONICAL_CONTRACT_IDENTITY.as_bytes(),
        b"canonical",
    ));
    assert!(REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION == 1);
    assert!(REQUIRED_CANONICAL_FACTS_DIGEST_VERSION == 1);
    assert!(REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION == 1);
    assert!(WALLET_ACCUMULATOR_VERSION == 1);
    assert!(WALLET_ACCUMULATOR_LEN == 2048);
    assert!(UTXO_SET_COMMITMENT_LEN == 2048);
    assert!(WALLET_UTXO_COMMITMENT_SCHEME_ID == 1);
};

/// Data and control tables of a PostgreSQL wallet projection schema, which its
/// writer mutates. The owner's `store_header_v1` and `schema_migrations_v1` are
/// separate.
///
/// Includes `wallet_writer_fence` because both projection commits and
/// displaced-block pruning lock and validate the writer lease row before
/// mutating live-window tables.
pub const WALLET_REQUIRED_TABLES: &[&str] = &[
    "wallet_control",
    "wallet_writer_fence",
    "settled_unspent_output",
    "settled_tx_spends",
    "settled_address_tx_chunk",
    "settled_address_balance",
    "settled_block_hash",
    "live_block",
    "live_created_output",
    "live_spent_output",
    "live_address_transaction",
    "live_address_balance_delta",
    #[cfg(zinder_migration_rehearsal)]
    WALLET_REHEARSAL_TABLE,
];

/// Suffixes of required secondary and partial indexes in a wallet projection schema.
///
/// Each rendered index name is schema-scoped inside `{wallet_schema}` and
/// prefixed only with `idx_` (no schema name embedded), keeping every identifier
/// strictly within PostgreSQL's 63-byte `NAMEDATALEN - 1` limit for any valid
/// schema name.
pub const WALLET_REQUIRED_INDEX_SUFFIXES: &[&str] = &[
    "settled_unspent_output_address",
    "live_block_active_height",
    "live_block_displaced_at",
    "live_created_output_address",
    "live_created_output_outpoint",
    "live_spent_output_outpoint",
    "live_address_transaction_address",
    "live_address_balance_delta_address",
];

const _: () = {
    let mut index = 0;
    while index < WALLET_REQUIRED_INDEX_SUFFIXES.len() {
        assert!("idx_".len() + WALLET_REQUIRED_INDEX_SUFFIXES[index].len() <= 63);
        index += 1;
    }
};

/// Canonical tables that the least-privilege `wallet_writer` role reads.
pub const WALLET_WRITER_CANONICAL_READ_TABLES: &[&str] = &[
    "store_header_v1",
    "schema_migrations_v1",
    "store_metadata",
    "canonical_writer_fence",
    "canonical_writer_park",
    "canonical_writer_reorg_halt",
    "writer_freshness",
    "tree_state_verification",
    "chain_epoch",
    "settled_segment_catalog",
    "block_header",
    "live_tail_block",
    "chain_event",
    "block_spent_output",
    "block_spent_output_script",
];

/// Canonical tables that the least-privilege `reader` role may read alongside
/// wallet tables for admission and epoch verification.
pub const WALLET_READER_CANONICAL_READ_TABLES: &[&str] = &[
    "store_header_v1",
    "schema_migrations_v1",
    "store_metadata",
    "canonical_writer_fence",
    "canonical_writer_park",
    "canonical_writer_reorg_halt",
    "writer_freshness",
    "tree_state_verification",
    "chain_epoch",
    "block_header",
];

/// Least-privilege PostgreSQL roles governing a wallet projection deployment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum WalletSchemaRole {
    /// Owns the wallet schema, tables, and indexes (`CREATE`, `ALTER`, `DROP`, `GRANT`).
    SchemaOwner,
    /// Projector role: reads canonical state and mutates wallet tables without DDL authority.
    WalletWriter,
    /// Stateless query-serving role: `SELECT`-only across wallet and admission metadata.
    Reader,
}

/// Static privilege specification for one [`WalletSchemaRole`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletRolePrivilegeSpec {
    /// Role category.
    pub role: WalletSchemaRole,
    /// Privileges granted on the wallet schema namespace.
    pub wallet_schema_privileges: &'static str,
    /// Privileges granted on all tables in [`WALLET_REQUIRED_TABLES`]. Every
    /// runtime role only reads the owner's `store_header_v1` and
    /// `schema_migrations_v1`.
    pub wallet_table_privileges: &'static str,
    /// Privileges granted on the canonical schema namespace.
    pub canonical_schema_privileges: &'static str,
    /// Canonical tables granted `SELECT` access for this role.
    pub canonical_read_tables: &'static [&'static str],
}

/// Complete least-privilege role inventory for the PostgreSQL wallet schema.
pub const WALLET_ROLE_INVENTORY: &[WalletRolePrivilegeSpec] = &[
    WalletRolePrivilegeSpec {
        role: WalletSchemaRole::SchemaOwner,
        wallet_schema_privileges: "OWNER / ALL",
        wallet_table_privileges: "OWNER / ALL",
        canonical_schema_privileges: "NONE",
        canonical_read_tables: &[],
    },
    WalletRolePrivilegeSpec {
        role: WalletSchemaRole::WalletWriter,
        wallet_schema_privileges: "USAGE",
        wallet_table_privileges: "SELECT, INSERT, UPDATE, DELETE, TRUNCATE",
        canonical_schema_privileges: "USAGE",
        canonical_read_tables: WALLET_WRITER_CANONICAL_READ_TABLES,
    },
    WalletRolePrivilegeSpec {
        role: WalletSchemaRole::Reader,
        wallet_schema_privileges: "USAGE",
        wallet_table_privileges: "SELECT",
        canonical_schema_privileges: "USAGE",
        canonical_read_tables: WALLET_READER_CANONICAL_READ_TABLES,
    },
];

/// Validated PostgreSQL role identifiers for [`render_wallet_role_grants_ddl`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletSchemaRoles<'a> {
    /// Role that owns `{wallet_schema}` and its relations.
    pub schema_owner: &'a str,
    /// Role used by the wallet projector (`zinder-wallet-projector`).
    pub wallet_writer: &'a str,
    /// Role used by stateless wallet readers (`zinder-query`).
    pub reader: &'a str,
}

impl<'a> WalletSchemaRoles<'a> {
    /// Validates and constructs distinct role names for least-privilege wallet grants.
    pub fn new(
        schema_owner: &'a str,
        wallet_writer: &'a str,
        reader: &'a str,
    ) -> Result<Self, PostgresStoreError> {
        let owner = validate_postgres_identifier(schema_owner, "schema_owner role")?;
        let writer = validate_postgres_identifier(wallet_writer, "wallet_writer role")?;
        let reader_role = validate_postgres_identifier(reader, "reader role")?;
        if owner == writer || owner == reader_role || writer == reader_role {
            return Err(PostgresStoreError::config(
                "wallet schema roles (schema_owner, wallet_writer, reader) must be distinct",
            ));
        }
        Ok(Self {
            schema_owner: owner,
            wallet_writer: writer,
            reader: reader_role,
        })
    }
}

/// Validates a PostgreSQL schema or role identifier (`^[a-z_][a-z0-9_]{0,62}$`)
/// and rejects reserved system namespaces (`pg_*` and `information_schema`).
pub fn validate_postgres_identifier<'a>(
    raw: &'a str,
    label: &'static str,
) -> Result<&'a str, PostgresStoreError> {
    let checked = validate_schema_name(raw)?;
    if checked.starts_with("pg_") || checked == "information_schema" {
        return Err(PostgresStoreError::config(format!(
            "invalid {label} '{checked}' (targets a reserved PostgreSQL namespace)"
        )));
    }
    Ok(checked)
}

/// Returns the rendered index names required in `wallet_schema`.
pub fn wallet_required_index_names(wallet_schema: &str) -> Result<Vec<String>, PostgresStoreError> {
    let _ = validate_postgres_identifier(wallet_schema, "wallet schema name")?;
    Ok(WALLET_REQUIRED_INDEX_SUFFIXES
        .iter()
        .map(|suffix| format!("idx_{suffix}"))
        .collect())
}

/// Verifies that no non-fence wallet projection table holds rows before
/// initial construction writes `wallet_control` row 1.
///
/// Matches the canonical `require_empty_store` check: `wallet_writer_fence` is
/// exempt because a lease claim commits independently before initial
/// construction.
/// Refuses a wallet schema that holds rows other than the writer fence.
///
/// This is the admission check the wallet writer runs before its first
/// construction, so the integration suite calls it through the public crate
/// surface.
pub async fn require_empty_wallet_store(
    txn: &Transaction<'_>,
    wallet_schema: &str,
) -> Result<(), PostgresStoreError> {
    let wallet = validate_postgres_identifier(wallet_schema, "wallet schema name")?;
    if schema_has_non_fence_rows(
        txn,
        wallet,
        WALLET_REQUIRED_TABLES,
        "wallet_writer_fence",
        "checking for existing wallet projection rows",
    )
    .await?
    {
        return Err(PostgresStoreError::admission(format!(
            "wallet schema '{wallet}' contains wallet projection rows without wallet_control row 1"
        )));
    }
    Ok(())
}

/// Renders the PostgreSQL DDL that creates the wallet projection schema
/// `wallet_schema` on `network`, paired with canonical schema
/// `canonical_schema`, with its store header.
///
/// The tables are created only in a schema that has none of them, so running
/// the DDL again fails and never gives an earlier wallet a new header.
///
/// Validates both schema names so neither schema identifier is ever hard-coded
/// or interpolated unvalidated. Does not emit role `GRANT` statements; use
/// [`render_wallet_role_grants_ddl`] when provisioning least-privilege roles.
pub fn render_wallet_schema_ddl(
    wallet_schema: &str,
    canonical_schema: &str,
    network: Network,
) -> Result<String, PostgresStoreError> {
    let wallet = validate_postgres_identifier(wallet_schema, "wallet schema name")?;
    let canonical = validate_postgres_identifier(canonical_schema, "canonical schema name")?;
    Ok(format!(
        "CREATE SCHEMA IF NOT EXISTS {wallet};\n\
         COMMENT ON SCHEMA {wallet} IS 'Zinder wallet projection schema v{WALLET_SCHEMA_FORMAT_VERSION} bound to canonical schema {canonical}';\n\
         {}",
        render_wallet_tables_ddl(wallet, network),
    ))
}

fn render_wallet_tables_ddl(wallet: &str, network: Network) -> String {
    format!(
        "{}\n\
         {}\n\
         {}\n\
         {}\n\
         {}\n\
         {}",
        render_store_header_ddl(
            wallet,
            StoreIdentity::Wallet,
            &wallet_schema_support(),
            network,
        ),
        render_ledger_ddl(wallet),
        render_owner_written_tables_ddl(wallet),
        render_control_and_fence_ddl(wallet),
        render_settled_tables_ddl(wallet),
        render_live_window_ddl(wallet),
    )
}

/// Leaves every role but the owner with at most `SELECT` on the header and
/// the ledger.
///
/// [`render_wallet_role_grants_ddl`] gives the wallet writer `INSERT`,
/// `UPDATE`, `DELETE`, and `TRUNCATE` on every table the owner creates later
/// in the schema, and an operator's own default privileges can grant more,
/// such as PostgreSQL 17's `MAINTAIN`. An owner that creates the wallet's
/// tables again after such grants would otherwise hand the writer both
/// tables. Each privilege is revoked by the name the catalog lists it under,
/// so none a newer server adds is left.
fn render_owner_written_tables_ddl(wallet: &str) -> String {
    format!(
        "DO $zinder$
DECLARE granted record;
BEGIN
    FOR granted IN
        SELECT DISTINCT c.relname, g.grantee, g.privilege_type
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) g
        WHERE n.nspname = '{wallet}'
          AND c.relname IN ('{HEADER_TABLE}', '{LEDGER_TABLE}')
          AND g.grantee <> c.relowner
          AND g.privilege_type <> 'SELECT'
    LOOP
        EXECUTE pg_catalog.format(
            'REVOKE %s ON %I.%I FROM %s',
            granted.privilege_type, '{wallet}', granted.relname,
            CASE granted.grantee WHEN 0 THEN 'PUBLIC'
                ELSE pg_catalog.quote_ident(pg_catalog.pg_get_userbyid(granted.grantee)) END);
    END LOOP;
END
$zinder$;"
    )
}

/// Admits the wallet schema for its writer without running DDL.
///
/// An absent or empty schema waits with
/// [`PostgresStoreError::SchemaAdmissionWait`] carrying
/// [`ReasonCode::StoreUninitialized`] until the schema owner initializes it
/// via `zinder migrate apply`.
pub(crate) async fn admit_wallet_writer_schema(
    pool: &PostgresClientPool,
    canonical_schema: &str,
    network: Network,
) -> Result<(), PostgresStoreError> {
    let wallet = validate_postgres_identifier(pool.schema_name(), "wallet schema name")?;
    let canonical = validate_postgres_identifier(canonical_schema, "canonical schema name")?;
    if wallet == canonical {
        return Err(PostgresStoreError::config(format!(
            "wallet schema '{wallet}' must not match canonical schema '{canonical}'"
        )));
    }
    if !admit_wallet_writer(pool, network).await? {
        return Err(PostgresStoreError::SchemaAdmissionWait {
            code: ReasonCode::StoreUninitialized,
        });
    }
    verify_required_wallet_tables_present(pool, wallet).await
}

pub(crate) async fn admit_wallet_writer(
    pool: &PostgresClientPool,
    network: Network,
) -> Result<bool, PostgresStoreError> {
    let wallet = pool.schema_name().to_owned();
    pool.with_read_transaction("admitting postgres wallet schema", move |txn| {
        Box::pin(async move {
            let admitted =
                admit_wallet_in_txn(&txn, &wallet, network, AdmissionRole::Writer).await?;
            Ok((txn, admitted))
        })
    })
    .await
}

pub(crate) async fn create_wallet_schema(
    pool: &PostgresClientPool,
    (wallet, canonical): (&str, &str),
    network: Network,
) -> Result<(), PostgresStoreError> {
    const OPERATION: &str = "initializing postgres wallet schema";
    let schema_exists: bool = pool
        .query_typed_opt(
            "checking postgres wallet schema namespace existence",
            "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
            &[(&wallet, Type::TEXT)],
        )
        .await?
        .is_some_and(|row| row.get(0));
    // CREATE SCHEMA IF NOT EXISTS needs CREATE on the database even when the
    // schema exists, which a role that owns only the schema lacks.
    let ddl = if schema_exists {
        render_wallet_tables_ddl(wallet, network)
    } else {
        render_wallet_schema_ddl(wallet, canonical, network)?
    };
    let wallet = wallet.to_owned();
    pool.with_write_transaction(OPERATION, move |txn| {
        Box::pin(async move {
            require_empty_in_txn(&txn, &wallet).await?;
            txn.batch_execute(&ddl)
                .await
                .map_err(|err| PostgresStoreError::sql(OPERATION, &err))?;
            Ok((txn, ()))
        })
    })
    .await
}

async fn verify_required_wallet_tables_present(
    pool: &PostgresClientPool,
    wallet: &str,
) -> Result<(), PostgresStoreError> {
    for table in WALLET_REQUIRED_TABLES {
        let qualified = format!("{wallet}.{table}");
        let exists: Option<String> = pool
            .query_typed_opt(
                "verifying required postgres wallet table",
                "SELECT to_regclass($1)::text",
                &[(&qualified, Type::TEXT)],
            )
            .await?
            .and_then(|row| row.get(0));
        if exists.is_none() {
            return Err(PostgresStoreError::admission(format!(
                "postgres wallet schema '{wallet}' is missing required table '{table}'"
            )));
        }
    }
    Ok(())
}

/// Renders least-privilege `GRANT`, ownership, and `ALTER DEFAULT PRIVILEGES`
/// statements for `roles` over validated `wallet_schema` and `canonical_schema`.
///
/// `ALTER DEFAULT PRIVILEGES FOR ROLE {schema_owner} IN SCHEMA {wallet_schema}`
/// ensures any future tables created by `schema_owner` in `wallet_schema` inherit
/// the same DML grants for `wallet_writer` and `SELECT`-only grants for `reader`
/// without granting DDL authority.
pub fn render_wallet_role_grants_ddl(
    wallet_schema: &str,
    canonical_schema: &str,
    roles: &WalletSchemaRoles<'_>,
) -> Result<String, PostgresStoreError> {
    let wallet = validate_postgres_identifier(wallet_schema, "wallet schema name")?;
    let canonical = validate_postgres_identifier(canonical_schema, "canonical schema name")?;
    let owner = validate_postgres_identifier(roles.schema_owner, "schema_owner role")?;
    let writer = validate_postgres_identifier(roles.wallet_writer, "wallet_writer role")?;
    let reader = validate_postgres_identifier(roles.reader, "reader role")?;
    let wallet_tables = join_qualified_tables(wallet, WALLET_REQUIRED_TABLES);
    let reader_wallet_tables = join_qualified_tables(
        wallet,
        &WALLET_REQUIRED_TABLES
            .iter()
            .copied()
            .filter(|table| *table != "wallet_writer_fence")
            .collect::<Vec<_>>(),
    );
    let writer_canonical = join_qualified_tables(canonical, WALLET_WRITER_CANONICAL_READ_TABLES);
    let reader_canonical = join_qualified_tables(canonical, WALLET_READER_CANONICAL_READ_TABLES);
    // Ownership of the schema does not transfer the tables already created
    // by a provisioning administrator, so the owner takes each of them too.
    let wallet_ownership = WALLET_REQUIRED_TABLES
        .iter()
        .map(|table| format!("ALTER TABLE {wallet}.{table} OWNER TO {owner};"))
        .collect::<Vec<_>>()
        .join("\n         ");

    Ok(format!(
        "REVOKE ALL ON SCHEMA {wallet} FROM PUBLIC;\n\
         ALTER SCHEMA {wallet} OWNER TO {owner};\n\
         {wallet_ownership}\n\
         ALTER TABLE {wallet}.{HEADER_TABLE} OWNER TO {owner};\n\
         ALTER TABLE {wallet}.{LEDGER_TABLE} OWNER TO {owner};\n\
         GRANT ALL PRIVILEGES ON SCHEMA {wallet} TO {owner};\n\
         GRANT USAGE ON SCHEMA {wallet} TO {writer}, {reader};\n\
         GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON {wallet_tables} TO {writer};\n\
         GRANT SELECT ON {reader_wallet_tables} TO {reader};\n\
         GRANT SELECT ON {wallet}.{HEADER_TABLE}, {wallet}.{LEDGER_TABLE} TO {writer}, {reader};\n\
         ALTER DEFAULT PRIVILEGES FOR ROLE {owner} IN SCHEMA {wallet} \
             GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO {writer};\n\
         GRANT USAGE ON SCHEMA {canonical} TO {writer}, {reader};\n\
         GRANT SELECT ON {writer_canonical} TO {writer};\n\
         GRANT SELECT ON {reader_canonical} TO {reader};\n"
    ))
}

/// Renders the SQL statement that marks displaced live blocks on an abandoned
/// fork (`displaced = TRUE`, `displaced_at = clock_timestamp()`).
///
/// Must execute before [`admit_live_block_sql`] re-admits blocks at overlapping
/// heights in the same transaction so the partial unique index
/// `idx_live_block_active_height` stays satisfied.
pub fn displace_live_blocks_sql(wallet_schema: &str) -> Result<String, PostgresStoreError> {
    let wallet = validate_postgres_identifier(wallet_schema, "wallet schema name")?;
    Ok(format!(
        "UPDATE {wallet}.live_block \
         SET displaced = TRUE, displaced_at = clock_timestamp() \
         WHERE block_hash = ANY($1::bytea[]) AND displaced = FALSE;"
    ))
}

/// Renders the SQL statement that admits a live block or re-admits a previously
/// displaced block (`A -> B -> A` reorg) while preserving its existing delta rows.
///
/// Returns `inserted_fresh = TRUE` (`xmax = 0`) when the block was inserted for
/// the first time and its per-block delta rows must be written, and
/// `inserted_fresh = FALSE` when an existing `displaced = TRUE` row with
/// matching `height` and `parent_hash` was restored to `displaced = FALSE`.
///
/// When `block_hash` already exists and is either already active
/// (`displaced = FALSE`) or has a mismatched `height` or `parent_hash`, the
/// `ON CONFLICT (block_hash) DO UPDATE ... WHERE` predicate evaluates to false,
/// so PostgreSQL updates no row and returns **zero rows** (`query_opt` returns
/// `None`). Callers must use `query_opt` and treat zero rows as a storage-integrity
/// error or an explicit idempotent no-op after verifying the existing row, never
/// assuming a row is always returned. Admitting a different `block_hash` at an
/// already-active `height` fails with a unique-index violation on
/// `idx_live_block_active_height`.
pub fn admit_live_block_sql(wallet_schema: &str) -> Result<String, PostgresStoreError> {
    let wallet = validate_postgres_identifier(wallet_schema, "wallet schema name")?;
    Ok(format!(
        "INSERT INTO {wallet}.live_block (block_hash, height, parent_hash, displaced, displaced_at) \
         VALUES ($1, $2, $3, FALSE, NULL) \
         ON CONFLICT (block_hash) DO UPDATE \
             SET displaced = FALSE, displaced_at = NULL \
         WHERE {wallet}.live_block.height = EXCLUDED.height \
           AND {wallet}.live_block.parent_hash = EXCLUDED.parent_hash \
           AND {wallet}.live_block.displaced = TRUE \
         RETURNING (xmax = 0) AS inserted_fresh;"
    ))
}

/// Renders the SQL query that reads settled unspent and bucketed spent status
/// for a batch of outpoints using `LEFT JOIN` against `settled_block_hash` and
/// `settled_tx_spends`.
///
/// Callers in Rust MUST fail with a storage-integrity error whenever an unspent
/// output row is present with a `NULL` `block_hash`, and MUST resolve settled
/// spend block hashes separately via `settled_block_hash` rather than mapping a
/// missing `settled_block_hash` row to `NotFound`.
pub fn settled_outpoint_spend_status_sql(
    wallet_schema: &str,
) -> Result<String, PostgresStoreError> {
    let wallet = validate_postgres_identifier(wallet_schema, "wallet schema name")?;
    let bucket_size = WALLET_SPEND_BUCKET_OUTPUTS;
    Ok(format!(
        "SELECT req.creating_txid, req.output_index, \
                u.creating_height, u.creating_tx_index, u.value_zat, u.encoded_lock, ubh.block_hash, \
                sts.entry_count, sts.spends \
         FROM unnest($1::bytea[], $2::int4[]) AS req(creating_txid, output_index) \
         LEFT JOIN {wallet}.settled_unspent_output AS u \
             ON u.creating_txid = req.creating_txid AND u.output_index = req.output_index \
         LEFT JOIN {wallet}.settled_block_hash AS ubh \
             ON ubh.height = u.creating_height \
         LEFT JOIN {wallet}.settled_tx_spends AS sts \
             ON sts.creating_txid = req.creating_txid AND sts.output_bucket = req.output_index / {bucket_size};"
    ))
}

/// Renders the SQL query that computes the logical
/// `transparent_spent_output_count` across packed `settled_tx_spends` buckets
/// and active `live_spent_output` rows.
pub fn logical_transparent_spent_output_count_sql(
    wallet_schema: &str,
) -> Result<String, PostgresStoreError> {
    let wallet = validate_postgres_identifier(wallet_schema, "wallet schema name")?;
    Ok(format!(
        "SELECT ( \
             COALESCE((SELECT SUM(entry_count)::INT8 FROM {wallet}.settled_tx_spends), 0)::INT8 \
             + ( \
                 SELECT COUNT(*)::INT8 \
                 FROM {wallet}.live_spent_output AS lso \
                 JOIN {wallet}.live_block AS lb ON lb.block_hash = lso.block_hash \
                 WHERE lb.displaced = FALSE \
             ) \
         )::INT8 AS transparent_spent_output_count;"
    ))
}

/// Renders the SQL query that reads settled unspent outputs for an address from
/// `start_height` using `LEFT JOIN` against `settled_block_hash`.
///
/// Callers in Rust MUST treat a `NULL` `block_hash` as storage corruption,
/// never as an absent output.
pub fn settled_unspent_outputs_by_address_sql(
    wallet_schema: &str,
) -> Result<String, PostgresStoreError> {
    let wallet = validate_postgres_identifier(wallet_schema, "wallet schema name")?;
    Ok(format!(
        "SELECT u.creating_txid, u.output_index, u.creating_height, u.creating_tx_index, \
                u.value_zat, u.encoded_lock, sbh.block_hash \
         FROM {wallet}.settled_unspent_output AS u \
         LEFT JOIN {wallet}.settled_block_hash AS sbh \
             ON sbh.height = u.creating_height \
         WHERE u.lock_hash = $1 \
           AND u.creating_height >= $2 \
           AND ($3::int4 IS NULL OR (u.creating_height, u.creating_txid, u.output_index) > ($3, $4, $5)) \
         ORDER BY u.creating_height ASC, u.creating_txid ASC, u.output_index ASC \
         LIMIT $6;"
    ))
}

/// Renders the SQL statement that prunes expired displaced live blocks at or
/// below `wallet_control.settled_tip_height` while verifying the writer lease
/// in `wallet_writer_fence`.
pub fn prune_displaced_live_blocks_sql(wallet_schema: &str) -> Result<String, PostgresStoreError> {
    let wallet = validate_postgres_identifier(wallet_schema, "wallet schema name")?;
    Ok(format!(
        "DELETE FROM {wallet}.live_block AS lb \
         USING {wallet}.wallet_writer_fence AS fence, {wallet}.wallet_control AS ctrl \
         WHERE fence.id = 1 \
           AND fence.owner_id = $1 \
           AND fence.lease_term = $2 \
           AND fence.lease_expires_at >= clock_timestamp() \
           AND ctrl.id = 1 \
           AND lb.displaced = TRUE \
           AND lb.displaced_at < $3 \
           AND lb.height <= ctrl.settled_tip_height \
         RETURNING lb.block_hash;"
    ))
}

fn join_qualified_tables(schema: &str, tables: &[&str]) -> String {
    tables
        .iter()
        .map(|table| format!("{schema}.{table}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn render_control_and_fence_ddl(wallet: &str) -> String {
    let net_mainnet = Network::ZcashMainnet.id();
    let net_testnet = Network::ZcashTestnet.id();
    let net_regtest = Network::ZcashRegtest.id();
    let cursor_seq_expr = cursor_sequence_be_expr("source_event_cursor");
    let ready_null_check = render_control_ready_null_check(&cursor_seq_expr);

    format!(
        "CREATE TABLE {wallet}.wallet_control (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    store_identity TEXT NOT NULL CHECK (store_identity = '{WALLET_STORE_IDENTITY_STR}'),
    schema_version INT4 NOT NULL CHECK (schema_version >= 1),
    value_encoding_version INT4 NOT NULL CHECK (value_encoding_version = {WALLET_VALUE_ENCODING_VERSION}),
    network_id INT4 NOT NULL CHECK (network_id IN ({net_mainnet}, {net_testnet}, {net_regtest})),
    canonical_contract_identity TEXT NOT NULL CHECK (canonical_contract_identity = '{REQUIRED_CANONICAL_CONTRACT_IDENTITY}' AND octet_length(canonical_contract_identity) BETWEEN 1 AND 65535),
    required_canonical_replay_format_version INT8 NOT NULL CHECK (required_canonical_replay_format_version = {REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION}),
    required_canonical_facts_digest_version INT4 NOT NULL CHECK (required_canonical_facts_digest_version = {REQUIRED_CANONICAL_FACTS_DIGEST_VERSION}),
    required_canonical_sequence_digest_version INT4 NOT NULL CHECK (required_canonical_sequence_digest_version = {REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION}),
    supported_reorg_depth INT8 NOT NULL CHECK (supported_reorg_depth BETWEEN 0 AND 4294967295),
    writer_generation INT8 NOT NULL CHECK (writer_generation >= 0),
    build_state SMALLINT NOT NULL CHECK (build_state IN ({BUILD_STATE_BUILDING}, {BUILD_STATE_READY})),
    settled_tip_height INT8 NOT NULL CHECK (settled_tip_height BETWEEN 0 AND 4294967295),
    settled_tip_hash BYTEA NOT NULL CHECK (octet_length(settled_tip_hash) = 32),
    source_chain_epoch_id INT8 NULL CHECK (source_chain_epoch_id >= 0),
    source_tip_height INT8 NULL CHECK (source_tip_height BETWEEN 0 AND 4294967295),
    source_tip_hash BYTEA NULL CHECK (octet_length(source_tip_hash) = 32),
    source_event_sequence INT8 NULL CHECK (source_event_sequence >= 1),
    source_event_cursor BYTEA NULL CHECK (octet_length(source_event_cursor) = {WALLET_EVENT_CURSOR_LEN}),
    source_sequence_digest_version INT4 NULL CHECK (source_sequence_digest_version = {REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION}),
    source_sequence_block_count INT8 NULL CHECK (source_sequence_block_count >= 1),
    source_sequence_digest BYTEA NULL CHECK (octet_length(source_sequence_digest) = 32),
    accumulator_version INT4 NULL CHECK (accumulator_version = {WALLET_ACCUMULATOR_VERSION}),
    projection_accumulator BYTEA NULL CHECK (octet_length(projection_accumulator) = {WALLET_ACCUMULATOR_LEN}),
    transparent_unspent_output_count INT8 NULL CHECK (transparent_unspent_output_count >= 0),
    transparent_unspent_output_by_address_count INT8 NULL CHECK (transparent_unspent_output_by_address_count >= 0),
    transparent_spent_output_count INT8 NULL CHECK (transparent_spent_output_count >= 0),
    transparent_address_transaction_count INT8 NULL CHECK (transparent_address_transaction_count >= 0),
    transparent_address_balance_count INT8 NULL CHECK (transparent_address_balance_count >= 0),
    reorg_undo_count INT8 NULL CHECK (reorg_undo_count >= 0),
    block_hash_by_height_count INT8 NULL CHECK (block_hash_by_height_count >= 0),
    utxo_count INT8 NULL CHECK (utxo_count >= 0),
    total_value_zat INT8 NULL CHECK (total_value_zat >= 0),
    utxo_commitment_scheme_id INT4 NULL CHECK (utxo_commitment_scheme_id = {WALLET_UTXO_COMMITMENT_SCHEME_ID}),
    utxo_commitment BYTEA NULL CHECK (octet_length(utxo_commitment) = {UTXO_SET_COMMITMENT_LEN}),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    {ready_null_check}
);

CREATE TABLE {wallet}.wallet_writer_fence (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    owner_id TEXT NOT NULL CHECK (octet_length(owner_id) > 0),
    instance_id UUID NOT NULL DEFAULT pg_catalog.gen_random_uuid(),
    lease_term INT8 NOT NULL CHECK (lease_term >= 1),
    lease_expires_at TIMESTAMPTZ NOT NULL,
    fenced_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);"
    )
}

fn cursor_sequence_be_expr(col: &str) -> String {
    format!(
        "((get_byte({col}, 1)::INT8 << 56) \
         | (get_byte({col}, 2)::INT8 << 48) \
         | (get_byte({col}, 3)::INT8 << 40) \
         | (get_byte({col}, 4)::INT8 << 32) \
         | (get_byte({col}, 5)::INT8 << 24) \
         | (get_byte({col}, 6)::INT8 << 16) \
         | (get_byte({col}, 7)::INT8 << 8) \
         | get_byte({col}, 8)::INT8)"
    )
}

fn render_control_ready_null_check(cursor_seq_expr: &str) -> String {
    format!(
        "CHECK (
        (build_state = {BUILD_STATE_BUILDING}
            AND source_chain_epoch_id IS NULL
            AND source_tip_height IS NULL
            AND source_tip_hash IS NULL
            AND source_event_sequence IS NULL
            AND source_event_cursor IS NULL
            AND source_sequence_digest_version IS NULL
            AND source_sequence_block_count IS NULL
            AND source_sequence_digest IS NULL
            AND accumulator_version IS NULL
            AND projection_accumulator IS NULL
            AND transparent_unspent_output_count IS NULL
            AND transparent_unspent_output_by_address_count IS NULL
            AND transparent_spent_output_count IS NULL
            AND transparent_address_transaction_count IS NULL
            AND transparent_address_balance_count IS NULL
            AND reorg_undo_count IS NULL
            AND block_hash_by_height_count IS NULL
            AND utxo_count IS NULL
            AND total_value_zat IS NULL
            AND utxo_commitment_scheme_id IS NULL
            AND utxo_commitment IS NULL)
        OR (build_state = {BUILD_STATE_READY}
            AND source_chain_epoch_id IS NOT NULL
            AND source_tip_height IS NOT NULL
            AND source_tip_hash IS NOT NULL
            AND source_event_sequence IS NOT NULL
            AND source_event_cursor IS NOT NULL
            AND source_sequence_digest_version IS NOT NULL
            AND source_sequence_block_count IS NOT NULL
            AND source_sequence_digest IS NOT NULL
            AND accumulator_version IS NOT NULL
            AND projection_accumulator IS NOT NULL
            AND transparent_unspent_output_count IS NOT NULL
            AND transparent_unspent_output_by_address_count IS NOT NULL
            AND transparent_spent_output_count IS NOT NULL
            AND transparent_address_transaction_count IS NOT NULL
            AND transparent_address_balance_count IS NOT NULL
            AND reorg_undo_count IS NOT NULL
            AND block_hash_by_height_count IS NOT NULL
            AND utxo_count IS NOT NULL
            AND total_value_zat IS NOT NULL
            AND utxo_commitment_scheme_id IS NOT NULL
            AND utxo_commitment IS NOT NULL
            AND settled_tip_height <= source_tip_height
            AND (settled_tip_height < source_tip_height OR settled_tip_hash = source_tip_hash)
            AND (source_tip_height - settled_tip_height) <= supported_reorg_depth
            AND reorg_undo_count = (source_tip_height - settled_tip_height)
            AND block_hash_by_height_count = source_sequence_block_count
            AND transparent_unspent_output_count = transparent_unspent_output_by_address_count
            AND transparent_unspent_output_count = utxo_count)
    ),
    CHECK (
        CASE
            WHEN build_state = {BUILD_STATE_READY} AND octet_length(source_event_cursor) = {WALLET_EVENT_CURSOR_LEN} THEN
                get_byte(source_event_cursor, 0) = {WALLET_EVENT_CURSOR_VERSION}
                AND {cursor_seq_expr} = source_event_sequence
            WHEN build_state = {BUILD_STATE_BUILDING} THEN
                source_event_cursor IS NULL
            ELSE FALSE
        END
    )"
    )
}

fn encoded_lock_check_sql(col: &str) -> String {
    format!(
        "CHECK (
            CASE
                WHEN octet_length({col}) = 0 THEN FALSE
                WHEN get_byte({col}, 0) = {SCRIPT_KIND_RAW} THEN octet_length({col}) >= 2
                WHEN get_byte({col}, 0) IN ({SCRIPT_KIND_P2PKH}, {SCRIPT_KIND_P2SH}) THEN octet_length({col}) = {ENCODED_LOCK_SCRIPT_HASH_LEN}
                WHEN get_byte({col}, 0) = {LOCK_KIND_POST_QUANTUM} THEN octet_length({col}) = {ENCODED_LOCK_POST_QUANTUM_LEN}
                ELSE FALSE
            END
        )"
    )
}

fn render_settled_tables_ddl(wallet: &str) -> String {
    let lock_check = encoded_lock_check_sql("encoded_lock");
    let chunk_entries = WALLET_ADDRESS_TX_CHUNK_ENTRIES;
    let entry_bytes = WALLET_PACKED_ENTRY_BYTES;
    let spend_bucket_outputs = WALLET_SPEND_BUCKET_OUTPUTS;
    let spend_entry_bytes = WALLET_PACKED_SPEND_ENTRY_BYTES;
    let int4_max = WALLET_INT4_MAX_BOUND;

    format!(
        "CREATE TABLE {wallet}.settled_unspent_output (
    creating_txid BYTEA NOT NULL CHECK (octet_length(creating_txid) = 32),
    output_index INT4 NOT NULL CHECK (output_index BETWEEN 0 AND {int4_max}),
    lock_hash BYTEA NOT NULL CHECK (octet_length(lock_hash) = 32),
    encoded_lock BYTEA NOT NULL {lock_check},
    creating_height INT4 NOT NULL CHECK (creating_height BETWEEN 0 AND {int4_max}),
    creating_tx_index INT4 NOT NULL CHECK (creating_tx_index BETWEEN 0 AND {int4_max}),
    value_zat INT8 NOT NULL CHECK (value_zat >= 0),
    PRIMARY KEY (creating_txid, output_index)
);

CREATE INDEX idx_settled_unspent_output_address
    ON {wallet}.settled_unspent_output (lock_hash, creating_height, creating_txid, output_index);

CREATE TABLE {wallet}.settled_tx_spends (
    creating_txid BYTEA NOT NULL CHECK (octet_length(creating_txid) = 32),
    output_bucket INT4 NOT NULL CHECK (output_bucket >= 0),
    entry_count SMALLINT NOT NULL CHECK (entry_count BETWEEN 1 AND {spend_bucket_outputs}),
    spends BYTEA NOT NULL CHECK (octet_length(spends) = {spend_entry_bytes} * entry_count),
    PRIMARY KEY (creating_txid, output_bucket) WITH (fillfactor = 85)
) WITH (fillfactor = 85);

CREATE TABLE {wallet}.settled_address_tx_chunk (
    lock_hash BYTEA NOT NULL CHECK (octet_length(lock_hash) = 32),
    first_height INT4 NOT NULL CHECK (first_height BETWEEN 0 AND {int4_max}),
    first_tx_index INT4 NOT NULL CHECK (first_tx_index BETWEEN 0 AND {int4_max}),
    last_height INT4 NOT NULL CHECK (last_height BETWEEN 0 AND {int4_max}),
    last_tx_index INT4 NOT NULL CHECK (last_tx_index BETWEEN 0 AND {int4_max}),
    entry_count SMALLINT NOT NULL CHECK (entry_count BETWEEN 1 AND {chunk_entries}),
    entries BYTEA NOT NULL,
    PRIMARY KEY (lock_hash, first_height, first_tx_index),
    CHECK (octet_length(entries) = {entry_bytes} * entry_count),
    CHECK (last_height > first_height OR (last_height = first_height AND last_tx_index >= first_tx_index)),
    CHECK (entry_count > 1 OR (last_height = first_height AND last_tx_index = first_tx_index))
) WITH (fillfactor = 85);

ALTER TABLE {wallet}.settled_address_tx_chunk ALTER COLUMN entries SET STORAGE EXTERNAL;

CREATE TABLE {wallet}.settled_address_balance (
    lock_hash BYTEA PRIMARY KEY CHECK (octet_length(lock_hash) = 32),
    balance_zat INT8 NOT NULL CHECK (balance_zat > 0)
) WITH (fillfactor = 85);

CREATE TABLE {wallet}.settled_block_hash (
    height INT4 PRIMARY KEY CHECK (height BETWEEN 0 AND {int4_max}),
    block_hash BYTEA NOT NULL UNIQUE CHECK (octet_length(block_hash) = 32)
);{rehearsal}",
        rehearsal = render_rehearsal_table_ddl(wallet),
    )
}

/// The table the rehearsal's sample step adds, which a wallet built at the
/// rehearsal's schema has from the start.
#[cfg(zinder_migration_rehearsal)]
fn render_rehearsal_table_ddl(wallet: &str) -> String {
    format!(
        "\n\nCREATE TABLE {wallet}.{WALLET_REHEARSAL_TABLE} (
    height INT8 PRIMARY KEY, block_hash BYTEA NOT NULL
);"
    )
}

#[cfg(not(zinder_migration_rehearsal))]
const fn render_rehearsal_table_ddl(_wallet: &str) -> &'static str {
    ""
}

fn render_live_window_ddl(wallet: &str) -> String {
    format!(
        "{}\n{}",
        render_live_block_and_output_deltas_ddl(wallet),
        render_live_address_deltas_ddl(wallet),
    )
}

fn render_live_block_and_output_deltas_ddl(wallet: &str) -> String {
    let lock_check = encoded_lock_check_sql("encoded_lock");
    let int4_max = WALLET_INT4_MAX_BOUND;
    format!(
        "CREATE TABLE {wallet}.live_block (
    block_hash BYTEA PRIMARY KEY CHECK (octet_length(block_hash) = 32),
    height INT4 NOT NULL CHECK (height BETWEEN 0 AND {int4_max}),
    parent_hash BYTEA NOT NULL CHECK (octet_length(parent_hash) = 32),
    displaced BOOLEAN NOT NULL DEFAULT FALSE,
    displaced_at TIMESTAMPTZ NULL,
    source_sequence_digest_before BYTEA NULL CHECK (octet_length(source_sequence_digest_before) = 42),
    source_sequence_digest_after BYTEA NULL CHECK (octet_length(source_sequence_digest_after) = 42),
    same_block_created_outpoints BYTEA NULL CHECK (octet_length(same_block_created_outpoints) % 36 = 0),
    CHECK (block_hash <> parent_hash),
    CHECK ((displaced = FALSE AND displaced_at IS NULL) OR (displaced = TRUE AND displaced_at IS NOT NULL)),
    CHECK (
        (source_sequence_digest_before IS NULL AND source_sequence_digest_after IS NULL)
        OR (source_sequence_digest_before IS NOT NULL AND source_sequence_digest_after IS NOT NULL)
    )
);

CREATE UNIQUE INDEX idx_live_block_active_height
    ON {wallet}.live_block (height) WHERE displaced = FALSE;

CREATE INDEX idx_live_block_displaced_at
    ON {wallet}.live_block (displaced_at) WHERE displaced = TRUE;

CREATE TABLE {wallet}.live_created_output (
    block_hash BYTEA NOT NULL REFERENCES {wallet}.live_block (block_hash) ON DELETE CASCADE CHECK (octet_length(block_hash) = 32),
    creating_txid BYTEA NOT NULL CHECK (octet_length(creating_txid) = 32),
    output_index INT4 NOT NULL CHECK (output_index BETWEEN 0 AND {int4_max}),
    lock_hash BYTEA NOT NULL CHECK (octet_length(lock_hash) = 32),
    encoded_lock BYTEA NOT NULL {lock_check},
    creating_height INT4 NOT NULL CHECK (creating_height BETWEEN 0 AND {int4_max}),
    creating_tx_index INT4 NOT NULL CHECK (creating_tx_index BETWEEN 0 AND {int4_max}),
    value_zat INT8 NOT NULL CHECK (value_zat >= 0),
    PRIMARY KEY (block_hash, creating_txid, output_index)
);

CREATE INDEX idx_live_created_output_address
    ON {wallet}.live_created_output (block_hash, lock_hash, creating_height, creating_txid, output_index);

CREATE INDEX idx_live_created_output_outpoint
    ON {wallet}.live_created_output (creating_txid, output_index) INCLUDE (block_hash);

CREATE TABLE {wallet}.live_spent_output (
    block_hash BYTEA NOT NULL REFERENCES {wallet}.live_block (block_hash) ON DELETE CASCADE CHECK (octet_length(block_hash) = 32),
    creating_txid BYTEA NOT NULL CHECK (octet_length(creating_txid) = 32),
    output_index INT4 NOT NULL CHECK (output_index BETWEEN 0 AND {int4_max}),
    spending_txid BYTEA NOT NULL CHECK (octet_length(spending_txid) = 32),
    spending_height INT4 NOT NULL CHECK (spending_height BETWEEN 0 AND {int4_max}),
    spending_tx_index INT4 NOT NULL CHECK (spending_tx_index BETWEEN 0 AND {int4_max}),
    input_index INT4 NOT NULL CHECK (input_index BETWEEN 0 AND {int4_max}),
    input_kind SMALLINT NOT NULL CHECK (input_kind IN ({INPUT_KIND_SCRIPT}, {INPUT_KIND_POST_QUANTUM})),
    PRIMARY KEY (block_hash, creating_txid, output_index)
);

CREATE INDEX idx_live_spent_output_outpoint
    ON {wallet}.live_spent_output (creating_txid, output_index) INCLUDE (block_hash);"
    )
}

fn render_live_address_deltas_ddl(wallet: &str) -> String {
    let int4_max = WALLET_INT4_MAX_BOUND;
    format!(
        "CREATE TABLE {wallet}.live_address_transaction (
    block_hash BYTEA NOT NULL REFERENCES {wallet}.live_block (block_hash) ON DELETE CASCADE CHECK (octet_length(block_hash) = 32),
    lock_hash BYTEA NOT NULL CHECK (octet_length(lock_hash) = 32),
    block_height INT4 NOT NULL CHECK (block_height BETWEEN 0 AND {int4_max}),
    tx_index_in_block INT4 NOT NULL CHECK (tx_index_in_block BETWEEN 0 AND {int4_max}),
    transaction_id BYTEA NOT NULL CHECK (octet_length(transaction_id) = 32),
    PRIMARY KEY (block_hash, lock_hash, block_height, tx_index_in_block)
);

CREATE INDEX idx_live_address_transaction_address
    ON {wallet}.live_address_transaction (lock_hash, block_height, tx_index_in_block) INCLUDE (block_hash, transaction_id);

CREATE TABLE {wallet}.live_address_balance_delta (
    block_hash BYTEA NOT NULL REFERENCES {wallet}.live_block (block_hash) ON DELETE CASCADE CHECK (octet_length(block_hash) = 32),
    lock_hash BYTEA NOT NULL CHECK (octet_length(lock_hash) = 32),
    balance_delta INT8 NOT NULL,
    PRIMARY KEY (block_hash, lock_hash)
);

CREATE INDEX idx_live_address_balance_delta_address
    ON {wallet}.live_address_balance_delta (lock_hash) INCLUDE (block_hash, balance_delta);"
    )
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use zinder_wallet_projection::{
        WalletProjectionBuildPlan, WalletProjectionBuildState, WalletProjectionEventCursor,
        WalletProjectionFamilyRowCounts, WalletProjectionReadyEvidence,
        WalletProjectionSourcePosition, WalletStoreControlRecord, WalletUtxoSetSummary,
    };

    use super::*;

    #[derive(Clone, Debug)]
    struct ControlRowModel {
        id: i16,
        store_identity: String,
        schema_version: i32,
        value_encoding_version: i32,
        network_id: i32,
        canonical_contract_identity: String,
        required_canonical_replay_format_version: i64,
        required_canonical_facts_digest_version: i32,
        required_canonical_sequence_digest_version: i32,
        supported_reorg_depth: i64,
        writer_generation: i64,
        build_state: i16,
        settled_tip_height: i64,
        settled_tip_hash: Vec<u8>,
        ready: Option<ReadyRowFields>,
    }

    #[derive(Clone, Debug)]
    struct ReadyRowFields {
        source_chain_epoch_id: i64,
        source_tip_height: i64,
        source_tip_hash: Vec<u8>,
        source_event_sequence: i64,
        source_event_cursor: Vec<u8>,
        source_sequence_digest_version: i32,
        source_sequence_block_count: i64,
        source_sequence_digest: Vec<u8>,
        accumulator_version: i32,
        projection_accumulator: Vec<u8>,
        transparent_unspent_output_count: i64,
        transparent_unspent_output_by_address_count: i64,
        transparent_spent_output_count: i64,
        transparent_address_transaction_count: i64,
        transparent_address_balance_count: i64,
        reorg_undo_count: i64,
        block_hash_by_height_count: i64,
        utxo_count: i64,
        total_value_zat: i64,
        utxo_commitment_scheme_id: i32,
        utxo_commitment: Vec<u8>,
    }

    fn check_control_row_model(row: &ControlRowModel) -> Result<(), &'static str> {
        check_control_header(row)?;
        match (row.build_state, &row.ready) {
            (BUILD_STATE_BUILDING, None) => Ok(()),
            (BUILD_STATE_READY, Some(ready)) => check_control_ready_fields(row, ready),
            _ => Err("build_state / ready-column nullability mismatch"),
        }
    }

    fn check_control_header(row: &ControlRowModel) -> Result<(), &'static str> {
        if row.id != 1 {
            return Err("id != 1");
        }
        if row.store_identity != WALLET_STORE_IDENTITY_STR {
            return Err("store_identity mismatch");
        }
        if row.schema_version < 1 {
            return Err("schema_version below the baseline");
        }
        if row.value_encoding_version != i32::from(WALLET_VALUE_ENCODING_VERSION) {
            return Err("value_encoding_version mismatch");
        }
        let Ok(net_u32) = u32::try_from(row.network_id) else {
            return Err("network_id out of range");
        };
        if Network::from_id(net_u32).is_none() {
            return Err("unknown network_id");
        }
        if row.canonical_contract_identity != REQUIRED_CANONICAL_CONTRACT_IDENTITY {
            return Err("canonical_contract_identity mismatch");
        }
        if row.required_canonical_replay_format_version
            != i64::from(REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION)
        {
            return Err("required_canonical_replay_format_version mismatch");
        }
        if row.required_canonical_facts_digest_version
            != i32::from(REQUIRED_CANONICAL_FACTS_DIGEST_VERSION)
        {
            return Err("required_canonical_facts_digest_version mismatch");
        }
        if row.required_canonical_sequence_digest_version
            != i32::from(REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION)
        {
            return Err("required_canonical_sequence_digest_version mismatch");
        }
        if !(0..=i64::from(u32::MAX)).contains(&row.supported_reorg_depth)
            || row.writer_generation < 0
            || !(0..=i64::from(u32::MAX)).contains(&row.settled_tip_height)
            || row.settled_tip_hash.len() != 32
        {
            return Err("header bounds violation");
        }
        Ok(())
    }

    fn check_control_ready_fields(
        row: &ControlRowModel,
        ready: &ReadyRowFields,
    ) -> Result<(), &'static str> {
        if ready.source_chain_epoch_id < 0
            || !(0..=i64::from(u32::MAX)).contains(&ready.source_tip_height)
            || ready.source_tip_hash.len() != 32
            || ready.source_event_sequence < 1
            || ready.source_event_cursor.len() != WALLET_EVENT_CURSOR_LEN
            || ready.source_event_cursor[0] != WALLET_EVENT_CURSOR_VERSION
        {
            return Err("ready source position bounds violation");
        }
        let cursor_seq_bytes: [u8; 8] = ready.source_event_cursor[1..9]
            .try_into()
            .map_err(|_| "cursor length")?;
        if i64::from_be_bytes(cursor_seq_bytes) != ready.source_event_sequence {
            return Err("source_event_cursor sequence mismatch");
        }
        if ready.source_sequence_digest_version
            != i32::from(REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION)
            || ready.source_sequence_block_count < 1
            || ready.source_sequence_digest.len() != 32
            || ready.accumulator_version != i32::from(WALLET_ACCUMULATOR_VERSION)
            || ready.projection_accumulator.len() != WALLET_ACCUMULATOR_LEN
            || ready.utxo_commitment_scheme_id
                != i32::try_from(WALLET_UTXO_COMMITMENT_SCHEME_ID).unwrap_or(-1)
            || ready.utxo_commitment.len() != UTXO_SET_COMMITMENT_LEN
        {
            return Err("ready digest or accumulator mismatch");
        }
        if ready.transparent_unspent_output_count < 0
            || ready.transparent_unspent_output_by_address_count < 0
            || ready.transparent_spent_output_count < 0
            || ready.transparent_address_transaction_count < 0
            || ready.transparent_address_balance_count < 0
            || ready.reorg_undo_count < 0
            || ready.block_hash_by_height_count < 0
            || ready.utxo_count < 0
            || ready.total_value_zat < 0
        {
            return Err("negative row counts or UTXO totals");
        }
        if row.settled_tip_height > ready.source_tip_height
            || (row.settled_tip_height == ready.source_tip_height
                && row.settled_tip_hash != ready.source_tip_hash)
        {
            return Err("settled_tip outside source range");
        }
        let undo_span = ready.source_tip_height - row.settled_tip_height;
        if undo_span > row.supported_reorg_depth || ready.reorg_undo_count != undo_span {
            return Err("reorg_undo_count mismatch");
        }
        if ready.block_hash_by_height_count != ready.source_sequence_block_count
            || ready.transparent_unspent_output_count
                != ready.transparent_unspent_output_by_address_count
            || ready.transparent_unspent_output_count != ready.utxo_count
        {
            return Err("row count cross-check mismatch");
        }
        Ok(())
    }

    fn control_row_from_record(
        record: &WalletStoreControlRecord,
    ) -> Result<ControlRowModel, PostgresStoreError> {
        let (settled_tip, ready) = match &record.build_state {
            WalletProjectionBuildState::Building(plan) => (plan.settled_tip, None),
            WalletProjectionBuildState::Ready(evidence) => (
                evidence.settled_tip,
                Some(ready_fields_from_evidence(evidence)?),
            ),
            _ => {
                return Err(PostgresStoreError::config(
                    "unsupported WalletProjectionBuildState variant",
                ));
            }
        };
        Ok(ControlRowModel {
            id: 1,
            store_identity: WALLET_STORE_IDENTITY_STR.to_owned(),
            schema_version: WALLET_SCHEMA_FORMAT_VERSION,
            value_encoding_version: i32::from(WALLET_VALUE_ENCODING_VERSION),
            network_id: i32::try_from(record.network.id())
                .map_err(|_| PostgresStoreError::config("network id overflow"))?,
            canonical_contract_identity: REQUIRED_CANONICAL_CONTRACT_IDENTITY.to_owned(),
            required_canonical_replay_format_version: i64::from(
                REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION,
            ),
            required_canonical_facts_digest_version: i32::from(
                REQUIRED_CANONICAL_FACTS_DIGEST_VERSION,
            ),
            required_canonical_sequence_digest_version: i32::from(
                REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION,
            ),
            supported_reorg_depth: i64::from(record.supported_reorg_depth),
            writer_generation: i64::try_from(record.writer_generation)
                .map_err(|_| PostgresStoreError::config("writer_generation overflow"))?,
            build_state: if ready.is_some() {
                BUILD_STATE_READY
            } else {
                BUILD_STATE_BUILDING
            },
            settled_tip_height: i64::from(settled_tip.height.value()),
            settled_tip_hash: settled_tip.hash.as_bytes().to_vec(),
            ready,
        })
    }

    fn ready_fields_from_evidence(
        evidence: &WalletProjectionReadyEvidence,
    ) -> Result<ReadyRowFields, PostgresStoreError> {
        let to_i64 = |num: u64| {
            i64::try_from(num).map_err(|_| PostgresStoreError::config("u64 exceeds INT8"))
        };
        Ok(ReadyRowFields {
            source_chain_epoch_id: to_i64(evidence.source_position.chain_epoch_id.value())?,
            source_tip_height: i64::from(evidence.source_position.tip.height.value()),
            source_tip_hash: evidence.source_position.tip.hash.as_bytes().to_vec(),
            source_event_sequence: to_i64(evidence.source_position.event_sequence)?,
            source_event_cursor: evidence.source_position.event_cursor.as_bytes().to_vec(),
            source_sequence_digest_version: i32::from(
                evidence.source_sequence_digest.version().value(),
            ),
            source_sequence_block_count: to_i64(evidence.source_sequence_digest.block_count())?,
            source_sequence_digest: evidence.source_sequence_digest.as_bytes().to_vec(),
            accumulator_version: i32::from(WALLET_ACCUMULATOR_VERSION),
            projection_accumulator: evidence.projection_accumulator.as_bytes().to_vec(),
            transparent_unspent_output_count: to_i64(
                evidence.row_counts.transparent_unspent_output_count,
            )?,
            transparent_unspent_output_by_address_count: to_i64(
                evidence
                    .row_counts
                    .transparent_unspent_output_by_address_count,
            )?,
            transparent_spent_output_count: to_i64(
                evidence.row_counts.transparent_spent_output_count,
            )?,
            transparent_address_transaction_count: to_i64(
                evidence.row_counts.transparent_address_transaction_count,
            )?,
            transparent_address_balance_count: to_i64(
                evidence.row_counts.transparent_address_balance_count,
            )?,
            reorg_undo_count: to_i64(evidence.row_counts.reorg_undo_count)?,
            block_hash_by_height_count: to_i64(evidence.row_counts.block_hash_by_height_count)?,
            utxo_count: to_i64(evidence.utxo_summary.utxo_count)?,
            total_value_zat: to_i64(evidence.utxo_summary.total_value_zat)?,
            utxo_commitment_scheme_id: i32::try_from(
                evidence.utxo_summary.commitment.scheme().id(),
            )
            .map_err(|_| PostgresStoreError::config("scheme id overflow"))?,
            utxo_commitment: evidence.utxo_summary.commitment.accumulator().to_vec(),
        })
    }

    fn sample_ready_record() -> WalletStoreControlRecord {
        let accumulator = zinder_wallet_projection::WalletProjectionAccumulator::empty();
        let digest = accumulator.display_digest();
        let seq_digest =
            zinder_canonical_facts::CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                zinder_canonical_facts::CanonicalBlockFactsSequenceDigestVersion::V1,
                10,
                [0x55; 32],
            );
        WalletStoreControlRecord {
            network: Network::ZcashRegtest,
            supported_reorg_depth: 100,
            writer_generation: 7,
            build_state: WalletProjectionBuildState::Ready(WalletProjectionReadyEvidence {
                source_position: WalletProjectionSourcePosition::new(
                    zinder_core::ChainEpochId::new(12),
                    zinder_core::BlockId::new(
                        zinder_core::BlockHeight::new(20),
                        zinder_core::BlockHash::from_bytes([0x20; 32]),
                    ),
                    42,
                ),
                source_sequence_digest: seq_digest,
                settled_tip: zinder_core::BlockId::new(
                    zinder_core::BlockHeight::new(15),
                    zinder_core::BlockHash::from_bytes([0x15; 32]),
                ),
                projection_digest: digest,
                projection_accumulator: accumulator,
                row_counts: WalletProjectionFamilyRowCounts {
                    transparent_unspent_output_count: 3,
                    transparent_unspent_output_by_address_count: 3,
                    transparent_spent_output_count: 2,
                    transparent_address_transaction_count: 5,
                    transparent_address_balance_count: 2,
                    reorg_undo_count: 5,
                    block_hash_by_height_count: 10,
                },
                utxo_summary: WalletUtxoSetSummary {
                    utxo_count: 3,
                    total_value_zat: 15_000,
                    commitment: zinder_wallet_projection::TransparentUtxoSetCommitment::empty(),
                },
            }),
        }
    }

    fn check_encoded_lock(encoded: &[u8]) -> bool {
        let Some(&kind) = encoded.first() else {
            return false;
        };
        match kind {
            SCRIPT_KIND_RAW => encoded.len() >= 2,
            SCRIPT_KIND_P2PKH | SCRIPT_KIND_P2SH => encoded.len() == ENCODED_LOCK_SCRIPT_HASH_LEN,
            LOCK_KIND_POST_QUANTUM => encoded.len() == ENCODED_LOCK_POST_QUANTUM_LEN,
            _ => false,
        }
    }

    #[derive(Clone, Debug)]
    struct LiveBlockRow {
        height: u32,
        parent_hash: [u8; 32],
        displaced: bool,
        displaced_at_tick: Option<u64>,
    }

    #[derive(Default)]
    struct LiveWindowModel {
        blocks: BTreeMap<[u8; 32], LiveBlockRow>,
        created_outputs: BTreeMap<[u8; 32], Vec<([u8; 32], u32)>>,
    }

    impl LiveWindowModel {
        fn active_heights(&self) -> BTreeMap<u32, [u8; 32]> {
            let mut active = BTreeMap::new();
            for (hash, row) in &self.blocks {
                if !row.displaced {
                    active.insert(row.height, *hash);
                }
            }
            active
        }

        fn displace(&mut self, hashes: &[[u8; 32]], tick: u64) -> Result<(), &'static str> {
            for hash in hashes {
                let row = self.blocks.get_mut(hash).ok_or("missing block")?;
                if !row.displaced {
                    row.displaced = true;
                    row.displaced_at_tick = Some(tick);
                }
            }
            Ok(())
        }

        fn admit(
            &mut self,
            block_hash: [u8; 32],
            height: u32,
            parent_hash: [u8; 32],
            deltas: Vec<([u8; 32], u32)>,
        ) -> Result<bool, &'static str> {
            if block_hash == parent_hash {
                return Err("self-parent");
            }
            if self.active_heights().contains_key(&height) {
                return Err("active height conflict (idx_live_block_active_height)");
            }
            if let Some(existing) = self.blocks.get_mut(&block_hash) {
                if existing.height != height
                    || existing.parent_hash != parent_hash
                    || !existing.displaced
                {
                    return Err("conflict precondition failed");
                }
                existing.displaced = false;
                existing.displaced_at_tick = None;
                return Ok(false);
            }
            self.blocks.insert(
                block_hash,
                LiveBlockRow {
                    height,
                    parent_hash,
                    displaced: false,
                    displaced_at_tick: None,
                },
            );
            self.created_outputs.insert(block_hash, deltas);
            Ok(true)
        }
    }

    #[test]
    fn rendered_ddl_names_every_required_table_and_index() -> Result<(), PostgresStoreError> {
        let wallet_schema = "z_wallet_proj";
        let canonical_schema = "z_chain_truth";
        let ddl = render_wallet_schema_ddl(wallet_schema, canonical_schema, Network::ZcashRegtest)?;

        assert!(ddl.contains(&format!("CREATE SCHEMA IF NOT EXISTS {wallet_schema};")));
        for table in WALLET_REQUIRED_TABLES {
            assert!(
                ddl.contains(&format!("CREATE TABLE {wallet_schema}.{table}")),
                "missing table {table} in DDL"
            );
        }
        for index_name in wallet_required_index_names(wallet_schema)? {
            assert!(
                ddl.contains(&index_name),
                "missing index {index_name} in DDL"
            );
        }
        assert!(
            ddl.contains("(creating_txid, output_index) INCLUDE (block_hash)"),
            "missing covering outpoint index on live_created_output / live_spent_output"
        );
        assert_eq!(
            ddl.matches("(creating_txid, output_index) INCLUDE (block_hash)")
                .count(),
            2
        );
        assert!(ddl.contains("SET STORAGE EXTERNAL"));
        assert!(ddl.contains("WHERE displaced = FALSE"));
        assert!(ddl.contains("WHERE displaced = TRUE"));
        Ok(())
    }

    #[test]
    fn max_length_schema_names_keep_all_index_names_within_postgres_limit()
    -> Result<(), PostgresStoreError> {
        let max_wallet = "w".repeat(63);
        let max_canonical = "c".repeat(63);
        let ddl = render_wallet_schema_ddl(&max_wallet, &max_canonical, Network::ZcashRegtest)?;
        let index_names = wallet_required_index_names(&max_wallet)?;
        assert_eq!(index_names.len(), WALLET_REQUIRED_INDEX_SUFFIXES.len());
        for index_name in &index_names {
            assert!(
                index_name.len() <= 63,
                "index name {index_name} exceeds PostgreSQL 63-byte limit"
            );
            assert!(!index_name.contains(&max_wallet));
            assert!(ddl.contains(&format!("INDEX {index_name}")));
        }
        assert!(!ddl.contains(&format!("idx_{max_wallet}_")));
        Ok(())
    }

    #[test]
    fn no_schema_name_is_hardcoded_and_identifiers_are_validated() -> Result<(), PostgresStoreError>
    {
        let wallet_schema = "alpha_proj_store";
        let canonical_schema = "beta_chain_truth";
        let roles = WalletSchemaRoles::new("role_owner", "role_writer", "role_reader")?;

        let ddl = render_wallet_schema_ddl(wallet_schema, canonical_schema, Network::ZcashRegtest)?;
        let grants = render_wallet_role_grants_ddl(wallet_schema, canonical_schema, &roles)?;
        let displace_sql = displace_live_blocks_sql(wallet_schema)?;
        let admit_sql = admit_live_block_sql(wallet_schema)?;
        let spend_sql = settled_outpoint_spend_status_sql(wallet_schema)?;
        let addr_sql = settled_unspent_outputs_by_address_sql(wallet_schema)?;
        let prune_sql = prune_displaced_live_blocks_sql(wallet_schema)?;

        for rendered in [
            &ddl,
            &grants,
            &displace_sql,
            &admit_sql,
            &spend_sql,
            &addr_sql,
            &prune_sql,
        ] {
            assert!(
                !rendered.contains("canonical."),
                "hard-coded 'canonical.' found in SQL: {rendered}"
            );
            assert!(
                !rendered.contains("wallet."),
                "hard-coded 'wallet.' found in SQL: {rendered}"
            );
        }
        assert!(grants.contains(&format!("ON SCHEMA {wallet_schema} TO")));
        assert!(grants.contains(&format!("ON SCHEMA {canonical_schema} TO")));

        for invalid in [
            "",
            "UpperCase",
            "1bad",
            "bad-dash",
            "bad;sql",
            "pg_catalog_copy",
            "information_schema",
        ] {
            assert!(
                render_wallet_schema_ddl(invalid, canonical_schema, Network::ZcashRegtest).is_err()
            );
            assert!(
                render_wallet_schema_ddl(wallet_schema, invalid, Network::ZcashRegtest).is_err()
            );
            assert!(WalletSchemaRoles::new(invalid, "role_writer", "role_reader").is_err());
            assert!(displace_live_blocks_sql(invalid).is_err());
            assert!(admit_live_block_sql(invalid).is_err());
            assert!(settled_outpoint_spend_status_sql(invalid).is_err());
            assert!(settled_unspent_outputs_by_address_sql(invalid).is_err());
            assert!(prune_displaced_live_blocks_sql(invalid).is_err());
        }
        assert!(WalletSchemaRoles::new("same_role", "same_role", "role_reader").is_err());
        Ok(())
    }

    #[test]
    fn role_grants_enforce_least_privilege_and_inventory_completeness()
    -> Result<(), PostgresStoreError> {
        let roles = WalletSchemaRoles::new("w_owner", "w_writer", "w_reader")?;
        let grants = render_wallet_role_grants_ddl("proj_s", "canon_s", &roles)?;

        assert_eq!(WALLET_ROLE_INVENTORY.len(), 3);
        let role_kinds: BTreeSet<u8> = WALLET_ROLE_INVENTORY
            .iter()
            .map(|spec| match spec.role {
                WalletSchemaRole::SchemaOwner => 0,
                WalletSchemaRole::WalletWriter => 1,
                WalletSchemaRole::Reader => 2,
            })
            .collect();
        assert_eq!(role_kinds.len(), 3);

        assert!(grants.contains("ALTER SCHEMA proj_s OWNER TO w_owner;"));
        assert!(grants.contains("ALTER TABLE proj_s.wallet_control OWNER TO w_owner;"));
        assert!(grants.contains("GRANT ALL PRIVILEGES ON SCHEMA proj_s TO w_owner;"));
        assert!(grants.contains("GRANT USAGE ON SCHEMA proj_s TO w_writer, w_reader;"));
        assert!(grants.contains("GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON"));
        assert!(grants.contains("TO w_writer;"));
        assert!(grants.contains("GRANT SELECT ON"));
        assert!(grants.contains("TO w_reader;"));
        assert!(
            grants.contains(
                "ALTER DEFAULT PRIVILEGES FOR ROLE w_owner IN SCHEMA proj_s GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO w_writer;"
            )
        );
        assert!(!grants.contains("GRANT SELECT ON TABLES TO w_reader;"));
        let reader_tables = join_qualified_tables(
            "proj_s",
            &WALLET_REQUIRED_TABLES
                .iter()
                .copied()
                .filter(|table| *table != "wallet_writer_fence")
                .collect::<Vec<_>>(),
        );
        assert!(grants.contains(&format!("GRANT SELECT ON {reader_tables} TO w_reader;")));
        assert!(!grants.contains("CREATE ON SCHEMA proj_s TO w_writer"));
        assert!(!grants.contains("CREATE ON SCHEMA proj_s TO w_reader"));
        assert!(
            !grants
                .contains("INSERT, UPDATE, DELETE, TRUNCATE ON proj_s.wallet_control TO w_reader")
        );
        for table in WALLET_REQUIRED_TABLES {
            assert!(grants.contains(&format!("proj_s.{table}")));
        }
        Ok(())
    }

    #[test]
    fn control_ddl_contains_head_check_constraints() -> Result<(), PostgresStoreError> {
        let ddl = render_wallet_schema_ddl("w_s", "c_s", Network::ZcashRegtest)?;
        for required_fragment in [
            "schema_version >= 1",
            "value_encoding_version = 1",
            "store_identity = 'wallet'",
            "canonical_contract_identity = 'canonical'",
            "required_canonical_replay_format_version = 1",
            "required_canonical_facts_digest_version = 1",
            "required_canonical_sequence_digest_version = 1",
            "utxo_commitment_scheme_id = 1",
            "settled_tip_height <= source_tip_height",
            "reorg_undo_count = (source_tip_height - settled_tip_height)",
            "block_hash_by_height_count = source_sequence_block_count",
            "transparent_unspent_output_count = transparent_unspent_output_by_address_count",
            "transparent_unspent_output_count = utxo_count",
        ] {
            assert!(
                ddl.contains(required_fragment),
                "missing control CHECK fragment: {required_fragment}"
            );
        }
        assert!(!ddl.contains("required_canonical_store_schema"));
        Ok(())
    }

    #[test]
    fn control_check_invariants_reject_inconsistent_rows() -> Result<(), PostgresStoreError> {
        let building = WalletStoreControlRecord {
            network: Network::ZcashMainnet,
            supported_reorg_depth: 100,
            writer_generation: 1,
            build_state: WalletProjectionBuildState::Building(WalletProjectionBuildPlan::new(
                zinder_core::BlockId::new(
                    zinder_core::BlockHeight::new(10),
                    zinder_core::BlockHash::from_bytes([0x10; 32]),
                ),
            )),
        };
        assert!(check_control_row_model(&control_row_from_record(&building)?).is_ok());

        let valid_ready = control_row_from_record(&sample_ready_record())?;
        assert!(check_control_row_model(&valid_ready).is_ok());

        let mutations: [fn(&mut ControlRowModel); 11] = [
            |row| row.schema_version = 0,
            |row| row.canonical_contract_identity = "other".to_owned(),
            |row| row.build_state = BUILD_STATE_BUILDING,
            |row| row.ready = None,
            |row| row.settled_tip_height = 21,
            |row| {
                row.settled_tip_height = 20;
                if let Some(ready) = row.ready.as_mut() {
                    ready.reorg_undo_count = 0;
                }
            },
            |row| {
                if let Some(ready) = row.ready.as_mut() {
                    ready.reorg_undo_count = 4;
                }
            },
            |row| {
                if let Some(ready) = row.ready.as_mut() {
                    ready.block_hash_by_height_count = 9;
                }
            },
            |row| {
                if let Some(ready) = row.ready.as_mut() {
                    ready.transparent_unspent_output_by_address_count = 2;
                }
            },
            |row| {
                if let Some(ready) = row.ready.as_mut() {
                    ready.utxo_count = 2;
                }
            },
            |row| {
                if let Some(ready) = row.ready.as_mut() {
                    ready.source_event_cursor = WalletProjectionEventCursor::for_sequence(99)
                        .as_bytes()
                        .to_vec();
                }
            },
        ];

        for mutate in mutations {
            let mut mutated = valid_ready.clone();
            mutate(&mut mutated);
            assert!(check_control_row_model(&mutated).is_err());
        }
        Ok(())
    }

    #[test]
    fn encoded_lock_checks_enforce_per_kind_lengths() -> Result<(), PostgresStoreError> {
        let ddl = render_wallet_schema_ddl("w_s", "c_s", Network::ZcashRegtest)?;
        assert!(ddl.contains("octet_length(encoded_lock) = 0 THEN FALSE"));
        assert!(ddl.contains("get_byte(encoded_lock, 0) = 0 THEN octet_length(encoded_lock) >= 2"));
        assert!(
            ddl.contains(
                "get_byte(encoded_lock, 0) IN (1, 2) THEN octet_length(encoded_lock) = 21"
            )
        );
        assert!(ddl.contains("get_byte(encoded_lock, 0) = 3 THEN octet_length(encoded_lock) = 35"));
        assert!(!ddl.contains("octet_length(encoded_lock) >= 21"));

        assert!(!check_encoded_lock(&[]));
        assert!(!check_encoded_lock(&[0]));
        assert!(check_encoded_lock(&[0, 0]));
        assert!(check_encoded_lock(&[0, 0x51]));
        assert!(check_encoded_lock(&[0; 10]));
        assert!(check_encoded_lock(&[1; 21]));
        assert!(!check_encoded_lock(&[1; 20]));
        assert!(!check_encoded_lock(&[1; 22]));
        assert!(check_encoded_lock(&[2; 21]));
        assert!(!check_encoded_lock(&[2; 20]));
        assert!(check_encoded_lock(&[3; 35]));
        assert!(!check_encoded_lock(&[3; 34]));
        assert!(!check_encoded_lock(&[3; 36]));
        assert!(!check_encoded_lock(&[4; 35]));
        Ok(())
    }

    #[test]
    fn displaced_block_can_be_readmitted_on_a_b_a_reorg() -> Result<(), PostgresStoreError> {
        let displace_sql = displace_live_blocks_sql("w_s")?;
        let admit_sql = admit_live_block_sql("w_s")?;
        assert!(displace_sql.contains("SET displaced = TRUE, displaced_at = clock_timestamp()"));
        assert!(admit_sql.contains("ON CONFLICT (block_hash) DO UPDATE"));
        assert!(admit_sql.contains("SET displaced = FALSE, displaced_at = NULL"));
        assert!(admit_sql.contains("w_s.live_block.displaced = TRUE"));
        assert!(admit_sql.contains("RETURNING (xmax = 0) AS inserted_fresh"));

        let settled_hash = [0x09; 32];
        let primary_hash = [0xa1; 32];
        let competing_hash = [0xb1; 32];
        let primary_outpoint = ([0x11; 32], 0);
        let competing_outpoint = ([0x22; 32], 1);

        let mut window = LiveWindowModel::default();
        assert_eq!(
            window.admit(primary_hash, 10, settled_hash, vec![primary_outpoint]),
            Ok(true)
        );
        // Active height uniqueness blocks B1 while A1 is not displaced.
        assert!(
            window
                .admit(competing_hash, 10, settled_hash, vec![competing_outpoint])
                .is_err()
        );
        // A -> B: displace A1, admit B1.
        assert_eq!(window.displace(&[primary_hash], 100), Ok(()));
        assert_eq!(
            window.admit(competing_hash, 10, settled_hash, vec![competing_outpoint]),
            Ok(true)
        );
        assert_eq!(
            window.created_outputs.get(&primary_hash),
            Some(&vec![primary_outpoint])
        );

        // B -> A: displace B1, re-admit A1 without re-inserting deltas.
        assert_eq!(window.displace(&[competing_hash], 200), Ok(()));
        assert_eq!(
            window.admit(primary_hash, 10, settled_hash, Vec::new()),
            Ok(false)
        );
        let active = window.active_heights();
        assert_eq!(active.get(&10), Some(&primary_hash));
        assert_eq!(
            window.created_outputs.get(&primary_hash),
            Some(&vec![primary_outpoint])
        );
        assert!(
            window
                .blocks
                .get(&primary_hash)
                .is_some_and(|row| !row.displaced && row.displaced_at_tick.is_none())
        );
        assert!(
            window
                .blocks
                .get(&competing_hash)
                .is_some_and(|row| row.displaced && row.displaced_at_tick == Some(200))
        );
        Ok(())
    }

    #[test]
    fn reader_queries_use_left_join_on_settled_block_hash_and_prune_uses_fence()
    -> Result<(), PostgresStoreError> {
        let spend_sql = settled_outpoint_spend_status_sql("w_s")?;
        let count_sql = logical_transparent_spent_output_count_sql("w_s")?;
        let addr_sql = settled_unspent_outputs_by_address_sql("w_s")?;
        let prune_sql = prune_displaced_live_blocks_sql("w_s")?;

        assert!(spend_sql.contains("LEFT JOIN w_s.settled_block_hash AS ubh"));
        assert!(spend_sql.contains("LEFT JOIN w_s.settled_tx_spends AS sts"));
        assert!(!spend_sql.contains("settled_spent_output"));
        assert!(!spend_sql.contains("INNER JOIN"));

        assert!(count_sql.contains("SUM(entry_count)::INT8 FROM w_s.settled_tx_spends"));
        assert!(count_sql.contains("FROM w_s.live_spent_output AS lso"));

        assert!(addr_sql.contains("LEFT JOIN w_s.settled_block_hash AS sbh"));
        assert!(!addr_sql.contains("INNER JOIN"));

        assert!(prune_sql.contains("USING w_s.wallet_writer_fence AS fence"));
        assert!(prune_sql.contains("w_s.wallet_control AS ctrl"));
        assert!(prune_sql.contains("fence.lease_expires_at >= clock_timestamp()"));
        assert!(prune_sql.contains("lb.height <= ctrl.settled_tip_height"));
        assert!(WALLET_REQUIRED_TABLES.contains(&"wallet_writer_fence"));
        assert!(WALLET_REQUIRED_TABLES.contains(&"settled_tx_spends"));
        assert!(!WALLET_REQUIRED_TABLES.contains(&"settled_spent_output"));
        Ok(())
    }

    #[test]
    fn arm_b_ddl_packs_settled_tx_spends_narrows_int4_and_sets_fillfactor()
    -> Result<(), PostgresStoreError> {
        let ddl = render_wallet_schema_ddl("w_s", "c_s", Network::ZcashRegtest)?;
        assert!(ddl.contains("CREATE TABLE w_s.settled_tx_spends"));
        assert!(!ddl.contains("CREATE TABLE w_s.settled_spent_output"));
        assert!(ddl.contains("output_bucket INT4 NOT NULL CHECK (output_bucket >= 0)"));
        assert!(ddl.contains("entry_count SMALLINT NOT NULL CHECK (entry_count BETWEEN 1 AND 32)"));
        assert!(
            ddl.contains("spends BYTEA NOT NULL CHECK (octet_length(spends) = 49 * entry_count)")
        );
        assert!(ddl.contains("PRIMARY KEY (creating_txid, output_bucket) WITH (fillfactor = 85)"));
        assert_eq!(ddl.matches(") WITH (fillfactor = 85);").count(), 3);

        for narrowed in [
            "output_index INT4 NOT NULL CHECK (output_index BETWEEN 0 AND 2147483647)",
            "creating_height INT4 NOT NULL CHECK (creating_height BETWEEN 0 AND 2147483647)",
            "creating_tx_index INT4 NOT NULL CHECK (creating_tx_index BETWEEN 0 AND 2147483647)",
            "spending_height INT4 NOT NULL CHECK (spending_height BETWEEN 0 AND 2147483647)",
            "spending_tx_index INT4 NOT NULL CHECK (spending_tx_index BETWEEN 0 AND 2147483647)",
            "input_index INT4 NOT NULL CHECK (input_index BETWEEN 0 AND 2147483647)",
            "first_height INT4 NOT NULL CHECK (first_height BETWEEN 0 AND 2147483647)",
            "first_tx_index INT4 NOT NULL CHECK (first_tx_index BETWEEN 0 AND 2147483647)",
            "last_height INT4 NOT NULL CHECK (last_height BETWEEN 0 AND 2147483647)",
            "last_tx_index INT4 NOT NULL CHECK (last_tx_index BETWEEN 0 AND 2147483647)",
            "height INT4 PRIMARY KEY CHECK (height BETWEEN 0 AND 2147483647)",
            "height INT4 NOT NULL CHECK (height BETWEEN 0 AND 2147483647)",
            "block_height INT4 NOT NULL CHECK (block_height BETWEEN 0 AND 2147483647)",
            "tx_index_in_block INT4 NOT NULL CHECK (tx_index_in_block BETWEEN 0 AND 2147483647)",
        ] {
            assert!(
                ddl.contains(narrowed),
                "missing INT4 narrowed column definition: {narrowed}"
            );
        }

        for kept_int8 in [
            "value_zat INT8 NOT NULL CHECK (value_zat >= 0)",
            "balance_zat INT8 NOT NULL CHECK (balance_zat > 0)",
            "balance_delta INT8 NOT NULL",
            "source_chain_epoch_id INT8 NULL CHECK (source_chain_epoch_id >= 0)",
            "source_event_sequence INT8 NULL CHECK (source_event_sequence >= 1)",
        ] {
            assert!(
                ddl.contains(kept_int8),
                "missing INT8 column definition: {kept_int8}"
            );
        }
        Ok(())
    }
}
