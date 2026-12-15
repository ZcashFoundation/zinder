//! PostgreSQL + object-storage canonical data plane backend.
//!
//! Implements canonical and mempool storage (`zinder-ingest` writer and stateless
//! `--readers-only` serving) backed by PostgreSQL for metadata, headers, live tail,
//! checkpoints, transactions, displaced archive, and live mempool coordination, with
//! immutable `.zseg` settled segments stored in [`zinder_segment_store::SegmentBlobStore`]
//! (`S3`/`R2`, `HttpRange`, or `Fs`).

mod connection;
mod encoding;
mod error;
mod mempool;
mod range_continuity;
mod reader;
mod reader_archive;
mod reader_segments;
mod schema;
mod segment_sealer;
mod spent_outputs;
mod tls;
mod tree_state_verification;
mod wallet_schema;
mod wallet_store;
mod writer;
mod writer_freshness;
mod writer_mempool;
mod writer_sql;

pub use connection::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_MAX_CONNECTIONS, DEFAULT_STATEMENT_TIMEOUT, PostgresPoolConfig,
};
pub use error::{PostgresSnapshotInvalidation, PostgresStoreError, redact_postgres_url};
pub use mempool::{
    DEFAULT_MEMPOOL_SNAPSHOT_MAX_BYTES, PostgresMempoolEventPage, PostgresMempoolReader,
    PostgresMempoolReaderConfig, PostgresMempoolSnapshotPage, PostgresMempoolTransactionLookup,
};
pub use reader::{
    LocatedMinedTransaction, PostgresCanonicalReader, PostgresCanonicalSnapshot,
    PostgresReaderConfig, PostgresWriterFenceStatus, PostgresWriterUpgradePark, PreparedTreeState,
    PreparedTreeStateReplay, probe_ready_store, probe_ready_store_summary,
};
pub use schema::{
    CANONICAL_SCHEMA_FORMAT_VERSION, CANONICAL_SCHEMA_FORMAT_VERSION_U16,
    CANONICAL_SCHEMA_REPLAY_CONTRACT, render_schema_ddl, validate_schema_name,
};

// ADR-0028 Decision 6: keep the PostgreSQL canonical schema version in lockstep
// with the RocksDB canonical store schema version across shared domain changes.
// PostgreSQL schema 9 adds sequence digest columns to `chain_epoch` without a
// RocksDB schema bump (+2 offset over RocksDB schema 7); schema 11 adds
// full-tip `visible_sequence_digest_*` columns to `store_metadata` and
// `chain_epoch` (+3 offset).
const _: () = assert!(
    CANONICAL_SCHEMA_FORMAT_VERSION == (zinder_store::CANONICAL_STORE_SCHEMA_VERSION as i32) + 3
);
pub use segment_sealer::DEFAULT_MAX_SETTLED_SEGMENT_BYTES;
pub use spent_outputs::{PostgresSpentOutputSource, PostgresSpentOutputWriter};
pub use tls::PostgresSslMode;
pub use tree_state_verification::{PostgresTreeStateVerificationRecord, PostgresTreeStateVerifier};
pub use wallet_schema::{
    WALLET_ADDRESS_TX_CHUNK_ENTRIES, WALLET_PACKED_ENTRY_BYTES,
    WALLET_READER_CANONICAL_READ_TABLES, WALLET_REQUIRED_INDEX_SUFFIXES, WALLET_REQUIRED_TABLES,
    WALLET_ROLE_INVENTORY, WALLET_SCHEMA_FORMAT_VERSION, WALLET_SCHEMA_FORMAT_VERSION_U16,
    WALLET_WRITER_CANONICAL_READ_TABLES, WalletRolePrivilegeSpec, WalletSchemaRole,
    WalletSchemaRoles, admit_live_block_sql, displace_live_blocks_sql,
    prune_displaced_live_blocks_sql, render_wallet_role_grants_ddl, render_wallet_schema_ddl,
    require_empty_wallet_store, settled_outpoint_spend_status_sql,
    settled_unspent_outputs_by_address_sql, validate_postgres_identifier,
    wallet_required_index_names,
};
pub use wallet_store::{
    PostgresWalletBuildSession, PostgresWalletReadTxn, PostgresWalletSnapshot, PostgresWalletStore,
    PostgresWalletWriterFence,
};
pub use writer::{
    LiveAppendCommit, PostgresCanonicalBuilder, PostgresCanonicalWriter, PostgresFeeCommitFence,
    PostgresStandardFeePublisher, PostgresWriterConfig,
};
pub use writer_freshness::PostgresWriterFreshnessPublisher;
pub use writer_mempool::{
    PostgresMempoolDelta, PostgresMempoolHeartbeat, PostgresMempoolRemoval, PostgresMempoolWriter,
};
