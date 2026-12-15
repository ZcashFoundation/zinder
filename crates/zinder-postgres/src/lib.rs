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
mod reorg_halt;
mod schema;
mod segment_sealer;
mod spent_outputs;
mod tls;
mod tree_state_verification;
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
pub use reorg_halt::PostgresWriterReorgHalt;
pub use schema::{CANONICAL_SCHEMA_FORMAT_VERSION, render_schema_ddl, validate_schema_name};

// ADR-0028 decision 6 requires reviewing both versions when shared records
// change. An engine-specific table can advance just one version.
const _: () = {
    assert!(zinder_store::CANONICAL_STORE_SCHEMA_VERSION == 8);
    assert!(CANONICAL_SCHEMA_FORMAT_VERSION == 11);
};
pub use segment_sealer::DEFAULT_MAX_SETTLED_SEGMENT_BYTES;
pub use spent_outputs::{PostgresSpentOutputSource, PostgresSpentOutputWriter};
pub use tls::PostgresSslMode;
pub use tree_state_verification::{PostgresTreeStateVerificationRecord, PostgresTreeStateVerifier};
pub use writer::{
    LiveAppendCommit, PostgresCanonicalBuilder, PostgresCanonicalWriter, PostgresFeeCommitFence,
    PostgresStandardFeePublisher, PostgresWriterConfig,
};
pub use writer_freshness::PostgresWriterFreshnessPublisher;
pub use writer_mempool::{
    PostgresMempoolDelta, PostgresMempoolHeartbeat, PostgresMempoolRemoval, PostgresMempoolWriter,
};
