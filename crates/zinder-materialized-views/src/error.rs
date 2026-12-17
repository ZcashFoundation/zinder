//! Boundary error types for the materialized-view runtime.

use std::path::PathBuf;

use thiserror::Error;
use zinder_store::{MempoolDecodeError, rocksdb_schema_probe::RocksDbSchemaProbeError};

use crate::consumer::MaterializedViewConsumerError;

/// Boundary error returned by the materialized-view runtime.
///
/// `MaterializedViewError` is the top-level error consumers see. It folds storage,
/// decode, and consumer failures behind named variants so the binary's
/// operator-facing error path stays narrow.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum MaterializedViewError {
    /// `RocksDB`-shaped storage failure.
    #[error("materialized-view store failure: {0}")]
    Store(#[from] MaterializedViewStoreError),
    /// Wire envelope failed to decode into the typed event shape the
    /// subscriber dispatches to consumers.
    #[error("materialized-view event decode failure: {0}")]
    Decode(#[from] MempoolDecodeError),
    /// Consumer `apply_*` hook returned a domain error.
    #[error("materialized-view consumer apply failure: {0}")]
    Consumer(#[source] MaterializedViewConsumerError),
    /// Cursor delivered by upstream did not match the persisted cursor.
    #[error(
        "materialized-view cursor mismatch: persisted cursor disagrees with upstream stream resume"
    )]
    CursorMismatch,
    /// Chain-event dispatch was asked to process a variant no chain consumer
    /// understands.
    #[error("materialized-view chain-event dispatch received an unsupported chain event variant")]
    UnsupportedChainEvent,
}

impl MaterializedViewError {
    /// Returns whether retrying the same write can never succeed.
    ///
    /// A view that refuses its input, such as a revert whose undo entry is
    /// missing or a row it cannot decode, refuses it again on every retry. A
    /// failure anywhere in the error's source chain that `RocksDB` or the
    /// canonical secondary raised can heal on retry and is not deterministic.
    #[must_use]
    pub fn refuses_deterministically(&self) -> bool {
        match self {
            Self::Store(error) => !error.may_heal_on_retry(),
            Self::Consumer(error) => !source_chain_may_heal(error.as_ref()),
            Self::Decode(_) | Self::CursorMismatch | Self::UnsupportedChainEvent => true,
        }
    }
}

fn source_chain_may_heal(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if error.is::<rust_rocksdb::Error>()
            || error
                .downcast_ref::<MaterializedViewStoreError>()
                .is_some_and(MaterializedViewStoreError::may_heal_on_retry)
        {
            return true;
        }
        current = error.source();
    }
    false
}

/// `RocksDB`-shaped failure surfaced from `MaterializedViewStore`.
///
/// Variants are independent from `zinder_store::StoreError` because the
/// materialized-view plane has its own column-family namespace and its own schema
/// version. The two stores share no keys.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum MaterializedViewStoreError {
    /// Store options would reopen an unbounded `RocksDB` resource path.
    #[error("invalid materialized-view store options: {reason}")]
    InvalidOptions {
        /// Validation failure reason.
        reason: &'static str,
    },
    /// A declared consumer column family is not unique across consumers or
    /// reuses a name reserved by the store (a store table or the `RocksDB`
    /// default family).
    #[error(
        "materialized-view store consumer column family `{name}` is declared by more than one consumer or reuses a reserved name"
    )]
    ConsumerColumnFamilyConflict {
        /// Column family name that collided.
        name: &'static str,
    },
    /// A consumer declared a height undo index it does not own.
    #[error(
        "materialized-view consumer `{consumer}` declares height undo index `{name}` outside its column families"
    )]
    UndeclaredHeightUndoIndex {
        /// Consumer whose schema declared the index.
        consumer: &'static str,
        /// Column family named as the undo index.
        name: &'static str,
    },
    /// `RocksDB` could not open the database at the configured path.
    #[error("materialized-view store could not open RocksDB at {path:?}: {source}")]
    Open {
        /// Path the operator configured.
        path: PathBuf,
        /// Underlying `RocksDB` error.
        #[source]
        source: rust_rocksdb::Error,
    },
    /// `RocksDB` returned an error during a put, get, or batch write.
    #[error(
        "materialized-view store {operation} failed for column family {column_family:?}: {source}"
    )]
    Operation {
        /// Logical operation that failed (e.g. `put`, `get`, `delete`).
        operation: &'static str,
        /// Column family the operation targeted.
        column_family: MaterializedViewStoreColumnFamily,
        /// Underlying `RocksDB` error.
        #[source]
        source: rust_rocksdb::Error,
    },
    /// Stored bytes did not decode as the expected payload shape.
    #[error(
        "materialized-view store payload decode failed for column family {column_family:?}: {reason}"
    )]
    Decode {
        /// Column family whose payload failed to decode.
        column_family: MaterializedViewStoreColumnFamily,
        /// Operator-facing reason describing the decode failure.
        reason: String,
    },
    /// A writer staged materialized-view coverage whose bounds violate the
    /// `complete_from_height <= complete_through_height <= tip_height`
    /// ordering the on-disk record requires. The store refuses to persist it so
    /// no reader can later decode an undecodable record.
    #[error(
        "materialized-view store consumer `{consumer}` coverage bounds are invalid: complete_from_height={complete_from_height}, complete_through_height={complete_through_height}, tip_height={tip_height}"
    )]
    InvalidMaterializedViewCoverage {
        /// Consumer whose coverage bounds were rejected.
        consumer: &'static str,
        /// Staged first verified height.
        complete_from_height: u32,
        /// Staged last verified height.
        complete_through_height: u32,
        /// Staged materialized-view tip height.
        tip_height: u32,
    },
    /// Persisted store-format version is incompatible with the running binary.
    #[error(
        "materialized-view store format version mismatch: persisted={persisted}, running={running}"
    )]
    SchemaMismatch {
        /// Store-format version persisted on disk.
        persisted: u16,
        /// Store-format version the running binary expects.
        running: u16,
    },
    /// The store's durable consumer identities differ from this release's
    /// bundled Explorer view manifest.
    #[error(
        "materialized-view store consumer identities differ from this release's Explorer view manifest; configure a fresh empty materialized-view path and rebuild it from a certified recovery source because in-place manifest changes are unsupported"
    )]
    ExplorerViewManifestRequiresFreshStore,
    /// A consumer-owned write targeted an identity omitted by the opened
    /// workload.
    #[error("materialized-view store consumer `{consumer}` is not selected by the opened workload")]
    ConsumerNotSelected {
        /// Stable consumer identity rejected by the store.
        consumer: &'static str,
    },
    /// A declared consumer's persisted schema contract cannot be read safely
    /// by the running binary. Every opener rejects any incompatible version or
    /// column-family identity before it can decode consumer rows.
    /// `persisted` is `None` when an existing manifest has no entry for the
    /// declared consumer.
    #[error(
        "materialized-view store consumer `{consumer}` schema version mismatch: persisted={persisted:?}, running={running}"
    )]
    ConsumerSchemaMismatch {
        /// Consumer whose recorded version diverged.
        consumer: &'static str,
        /// Schema version recorded in the manifest, or `None` when absent.
        persisted: Option<u16>,
        /// Schema version the running binary declares.
        running: u16,
    },
    /// The manifest contains a consumer the running binary did not declare.
    ///
    /// Consumer removal is destructive and therefore cannot be inferred from
    /// absence in an older or differently configured binary. The existing path
    /// fails closed; a fresh store and certified rebuild are required.
    #[error(
        "materialized-view store manifest contains undeclared consumer `{consumer}` at schema version {persisted_schema_version}"
    )]
    ConsumerNotDeclared {
        /// Consumer name persisted in the manifest.
        consumer: String,
        /// Latest writer schema version recorded for that consumer.
        persisted_schema_version: u16,
    },
    /// The on-disk column-family set does not exactly match the persisted
    /// consumer identity expected by the running binary.
    #[error(
        "materialized-view store column-family identity mismatch: persisted={persisted:?}, expected={expected:?}"
    )]
    ColumnFamilyIdentityMismatch {
        /// Column-family names recorded by `RocksDB`.
        persisted: Vec<String>,
        /// Column-family names required by the running declaration.
        expected: Vec<String>,
    },
    /// Per-consumer manifest encoding or decoding failed.
    #[error(
        "materialized-view store consumer manifest operation failed during {operation}: {reason}"
    )]
    ConsumerManifest {
        /// Manifest operation that failed.
        operation: &'static str,
        /// Operator-facing reason describing the failure.
        reason: String,
    },
    /// Column-family handle was unexpectedly absent after open.
    ///
    /// `RocksDB` returns `None` from `cf_handle` if the named column family
    /// was not registered when the database opened. The materialized-view store always
    /// registers every variant of [`MaterializedViewStoreColumnFamily`] at open time,
    /// so this variant indicates an internal invariant violation and never
    /// fires during normal operation.
    #[error("materialized-view store column family {column_family:?} missing after open")]
    ColumnFamilyMissing {
        /// Column family that could not be resolved.
        column_family: MaterializedViewStoreColumnFamily,
    },
    /// Consumer-owned column family handle was unexpectedly absent.
    ///
    /// Returned by [`crate::store::MaterializedViewStore::consumer_column_family`] when
    /// the requested name was not registered through
    /// [`crate::store::MaterializedViewStoreOptions::consumers`] before the store
    /// opened.
    #[error("materialized-view store consumer column family {name} missing after open")]
    ConsumerColumnFamilyMissing {
        /// Column family name the consumer asked for.
        name: &'static str,
    },
    /// A consumer-specific cursor could not be decoded or did not match its
    /// read request.
    #[error("materialized-view consumer {consumer} cursor is invalid: {reason}")]
    ConsumerCursorInvalid {
        /// Stable consumer identity that owns the cursor.
        consumer: &'static str,
        /// Specific validation failure.
        reason: &'static str,
    },
    /// Operation on a consumer-owned column family failed.
    #[error(
        "materialized-view store {operation} failed for consumer column family {name}: {source}"
    )]
    ConsumerOperation {
        /// Logical operation that failed (e.g. `get`, `range_iterate`).
        operation: &'static str,
        /// Consumer-owned column family the operation targeted.
        name: &'static str,
        /// Underlying `RocksDB` error.
        #[source]
        source: rust_rocksdb::Error,
    },
    /// A consumer-owned row could not be interpreted by a bounded scan.
    #[error(
        "materialized-view store payload decode failed for consumer column family {name}: {reason}"
    )]
    ConsumerPayloadDecode {
        /// Consumer-owned column family being scanned.
        name: &'static str,
        /// Operator-facing reason describing the invalid row.
        reason: String,
    },
    /// A checkpoint was requested from a secondary reader.
    #[error(
        "materialized-view store checkpoint requires a primary store; opened secondary at {path:?}"
    )]
    CheckpointRequiresPrimary {
        /// Materialized-view store path opened by the secondary reader.
        path: PathBuf,
    },
    /// `RocksDB` could not create a checkpoint at the requested path.
    #[error("materialized-view store checkpoint at {path:?} failed: {source}")]
    Checkpoint {
        /// Checkpoint destination path.
        path: PathBuf,
        /// Underlying `RocksDB` error.
        #[source]
        source: rust_rocksdb::Error,
    },
    /// A secondary catch-up has held the store past the settle bound, so the
    /// read was refused instead of waiting behind it.
    #[error(
        "a materialized-view secondary catch-up is stalled; the views are withdrawn until it returns"
    )]
    CatchUpStalled,
    /// A schema admission does not describe this view container.
    #[error("materialized-view schema admission refused: {reason}")]
    SchemaAdmission {
        /// Why the admission does not apply.
        reason: String,
    },
    /// The read-only schema probe could not read the store.
    #[error("materialized-view schema probe failed: {source}")]
    SchemaProbe {
        /// Whether a bounded retry can clear the failure, as
        /// [`RocksDbSchemaProbeError::is_transient_read_failure`] classified
        /// it when the error was built.
        transient: bool,
        /// The probe failure.
        #[source]
        source: RocksDbSchemaProbeError,
    },
    /// Canonical secondary storage operation failed.
    #[error("canonical secondary store failed during {operation}: {source}")]
    CanonicalSecondary {
        /// Logical operation that failed.
        operation: &'static str,
        /// Underlying canonical store error.
        #[source]
        source: zinder_store::CanonicalStoreError,
    },
}

impl MaterializedViewStoreError {
    /// Returns whether the failure can heal on retry: storage I/O, an open, or
    /// a canonical secondary read, rather than a refusal of the data itself.
    /// A schema probe failure heals only when it is transient.
    #[must_use]
    pub const fn may_heal_on_retry(&self) -> bool {
        match self {
            Self::SchemaProbe { transient, .. } => *transient,
            Self::Open { .. }
            | Self::Operation { .. }
            | Self::ConsumerOperation { .. }
            | Self::Checkpoint { .. }
            | Self::CanonicalSecondary { .. }
            | Self::CatchUpStalled => true,
            Self::InvalidOptions { .. }
            | Self::ConsumerColumnFamilyConflict { .. }
            | Self::UndeclaredHeightUndoIndex { .. }
            | Self::Decode { .. }
            | Self::InvalidMaterializedViewCoverage { .. }
            | Self::SchemaMismatch { .. }
            | Self::ExplorerViewManifestRequiresFreshStore
            | Self::ConsumerNotSelected { .. }
            | Self::ConsumerSchemaMismatch { .. }
            | Self::ConsumerNotDeclared { .. }
            | Self::ColumnFamilyIdentityMismatch { .. }
            | Self::ConsumerManifest { .. }
            | Self::ColumnFamilyMissing { .. }
            | Self::ConsumerColumnFamilyMissing { .. }
            | Self::ConsumerCursorInvalid { .. }
            | Self::ConsumerPayloadDecode { .. }
            | Self::CheckpointRequiresPrimary { .. }
            | Self::SchemaAdmission { .. } => false,
        }
    }
}

/// Column-family identifier surfaced in `MaterializedViewStoreError` variants.
///
/// Mirrors the same string value used as the `RocksDB` column-family name so
/// operator-facing logs and error messages refer to the on-disk family by its
/// canonical name.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum MaterializedViewStoreColumnFamily {
    /// `chain_event_cursor` column family: per-chain-consumer cursor persistence.
    ChainEventCursor,
    /// `mempool_event_cursor` column family: per-mempool-consumer cursor persistence.
    MempoolEventCursor,
    /// `consumer_metadata` column family: schema versions and per-consumer
    /// counters.
    ConsumerMetadata,
}

impl MaterializedViewStoreColumnFamily {
    /// Returns the canonical `RocksDB` column-family name for the variant.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::ChainEventCursor => "chain_event_cursor",
            Self::MempoolEventCursor => "mempool_event_cursor",
            Self::ConsumerMetadata => "consumer_metadata",
        }
    }
}

impl From<RocksDbSchemaProbeError> for MaterializedViewStoreError {
    fn from(source: RocksDbSchemaProbeError) -> Self {
        Self::SchemaProbe {
            transient: source.is_transient_read_failure(),
            source,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{MaterializedViewError, MaterializedViewStoreError};

    #[test]
    fn a_view_refusal_is_deterministic_and_a_storage_failure_is_not()
    -> Result<(), Box<dyn std::error::Error>> {
        let refusal = MaterializedViewError::Consumer(Box::new(
            MaterializedViewStoreError::ConsumerPayloadDecode {
                name: "rows",
                reason: "truncated row".to_owned(),
            },
        ));
        assert!(refusal.refuses_deterministically());

        let directory = tempfile::tempdir()?;
        let not_a_directory = directory.path().join("file");
        std::fs::write(&not_a_directory, b"")?;
        let Err(source) = rust_rocksdb::DB::open_default(&not_a_directory) else {
            return Err("opening a file as a database must fail".into());
        };
        let storage = MaterializedViewError::Consumer(Box::new(
            MaterializedViewStoreError::ConsumerOperation {
                operation: "get",
                name: "rows",
                source,
            },
        ));
        assert!(!storage.refuses_deterministically());
        Ok(())
    }
}
