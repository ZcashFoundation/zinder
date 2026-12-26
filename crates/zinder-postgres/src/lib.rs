//! PostgreSQL + object-storage canonical data plane backend.
//!
//! Implements canonical and mempool storage (`zinder-ingest` writer and stateless
//! `--readers-only` serving) backed by PostgreSQL for metadata, headers, live tail,
//! checkpoints, transactions, displaced archive, and live mempool coordination, with
//! immutable `.zseg` settled segments stored in [`zinder_segment_store::SegmentBlobStore`]
//! (`S3`/`R2`, `HttpRange`, or `Fs`).

mod canonical_admission;
mod connection;
mod encoding;
mod error;
mod mempool;
mod range_continuity;
mod reader;
mod reader_archive;
mod reader_segments;
mod reorg_halt;
mod schema;
mod schema_inspection;
mod schema_upgrade;
mod segment_sealer;
mod spent_outputs;
mod tls;
mod tree_state_verification;
mod wallet_admission;
mod wallet_schema;
mod wallet_store;
mod writer;
mod writer_freshness;
mod writer_mempool;
mod writer_sql;

pub use connection::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_MAX_CONNECTIONS, DEFAULT_STATEMENT_TIMEOUT,
    PostgresPoolConfig, PostgresProbePool,
};
pub use error::{PostgresSnapshotInvalidation, PostgresStoreError, redact_postgres_url};
pub use mempool::{
    DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES, PostgresMempoolEventPage, PostgresMempoolReader,
    PostgresMempoolReaderConfig, PostgresMempoolSnapshotPage, PostgresMempoolTransactionLookup,
};
pub use reader::{
    DEFAULT_PIN_VALIDATION_COALESCE_WINDOW, LocatedMinedTransaction, PinCheckPolicy,
    PostgresCanonicalReader, PostgresCanonicalSnapshot, PostgresReaderConfig,
    PostgresWriterFenceStatus, PostgresWriterUpgradePark, PreparedTreeState,
    PreparedTreeStateReplay, probe_ready_store, probe_ready_store_summary,
};
pub use reader_segments::DEFAULT_SETTLED_RANGE_CACHE_BYTES;
pub use reorg_halt::PostgresWriterReorgHalt;
pub use schema::{
    CANONICAL_SCHEMA_FORMAT_VERSION, CANONICAL_SCHEMA_FORMAT_VERSION_U16,
    CANONICAL_SCHEMA_REPLAY_CONTRACT, render_schema_ddl, validate_schema_name,
};
pub use schema_inspection::{inspect_canonical_store, inspect_wallet_store};
pub use schema_upgrade::{
    SchemaUpgrade, canonical_schema_support, upgrade_canonical_schema, upgrade_wallet_schema,
    wallet_schema_support,
};

/// Checks the canonical inventory and split catalog layout inside a
/// transaction the caller holds, or on a pool, after admission and before the
/// first versioned read or write.
pub(crate) use schema::{
    verify_canonical_layout_in_txn, verify_canonical_layout_with_pool,
    verify_required_tables_present_in_txn,
};

// ADR-0028 decision 6 requires reviewing both versions when shared records
// change. An engine-specific table can advance just one version.
const _: () = {
    assert!(zinder_store::CANONICAL_STORE_SCHEMA_VERSION == 1);
    assert!(CANONICAL_SCHEMA_FORMAT_VERSION == 1);
};
pub use segment_sealer::DEFAULT_MAX_SETTLED_SEGMENT_BYTES;
pub use spent_outputs::{PostgresSpentOutputSource, PostgresSpentOutputWriter};
pub use tls::PostgresSslMode;
pub use tree_state_verification::{PostgresTreeStateVerificationRecord, PostgresTreeStateVerifier};
pub use wallet_schema::{
    WALLET_ADDRESS_TX_CHUNK_ENTRIES, WALLET_INT4_MAX_BOUND, WALLET_PACKED_ENTRY_BYTES,
    WALLET_PACKED_SPEND_ENTRY_BYTES, WALLET_READER_CANONICAL_READ_TABLES,
    WALLET_REQUIRED_INDEX_SUFFIXES, WALLET_REQUIRED_TABLES, WALLET_ROLE_INVENTORY,
    WALLET_SCHEMA_FORMAT_VERSION, WALLET_SCHEMA_FORMAT_VERSION_U16, WALLET_SPEND_BUCKET_OUTPUTS,
    WALLET_WRITER_CANONICAL_READ_TABLES, WalletRolePrivilegeSpec, WalletSchemaRole,
    WalletSchemaRoles, admit_live_block_sql, displace_live_blocks_sql,
    logical_transparent_spent_output_count_sql, prune_displaced_live_blocks_sql,
    render_wallet_role_grants_ddl, render_wallet_schema_ddl, require_empty_wallet_store,
    settled_outpoint_spend_status_sql, settled_unspent_outputs_by_address_sql,
    validate_postgres_identifier, wallet_required_index_names,
};
pub use wallet_store::{
    PostgresWalletAsyncReadTxn, PostgresWalletBuildSession, PostgresWalletReadTxn,
    PostgresWalletSnapshot, PostgresWalletStore, PostgresWalletWriterFence,
    probe_ready_wallet_store,
};
pub use writer::{
    LiveAppendCommit, PostgresCanonicalBuilder, PostgresCanonicalWriter, PostgresFeeCommitFence,
    PostgresStandardFeePublisher, PostgresWriterConfig,
};
pub use writer_freshness::{
    PostgresWriterAttestation, PostgresWriterFreshnessPublisher, PostgresWriterTipRegression,
};
pub use writer_mempool::{
    PostgresMempoolDelta, PostgresMempoolHeartbeat, PostgresMempoolRemoval, PostgresMempoolWriter,
};
