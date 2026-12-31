//! Fail-closed errors for the concrete wallet `RocksDB` lifecycle.

use std::{io, path::PathBuf};

use thiserror::Error;
use zinder_canonical_facts::CanonicalBlockFactsSequenceLengthOverflow;
use zinder_core::Network;
use zinder_rocksdb_bulk_load::BulkLoadError;
use zinder_store::{
    CanonicalStoreError, header_admission::HeaderAdmissionError, schema_admission::ReasonCode,
};
use zinder_wallet_projection::UtxoSetCommitmentSchemeMismatch;
use zinder_wallet_projection::{WalletCanonicalSourceIdentity, WalletProjectionContractError};

/// Failure to create, publish, admit, or query a wallet store.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RocksDbWalletError {
    /// The authenticated canonical replay refused a row or its terminal fence.
    #[error("wallet projection canonical replay failed")]
    CanonicalReplay {
        /// Canonical storage failure preserved for diagnosis.
        #[source]
        source: CanonicalStoreError,
    },
    /// Complete-history construction observed no height-one block.
    #[error("complete-history wallet construction requires canonical block height 1")]
    EmptyCanonicalHistory,
    /// The canonical fact sequence exceeded the version-1 count domain.
    #[error(transparent)]
    SourceSequenceLength(#[from] CanonicalBlockFactsSequenceLengthOverflow),
    /// Retained reorg undo state would exceed its explicit accounted-memory limit.
    #[error(
        "wallet reorg undo requires at least {required_bytes} accounted bytes, limit is {limit_bytes}"
    )]
    AccountedReorgUndoMemoryLimit {
        /// Caller-supplied hard limit.
        limit_bytes: u64,
        /// Minimum accounted bytes needed by the refused operation.
        required_bytes: u64,
    },
    /// External sorting or ordered SST construction failed.
    #[error(transparent)]
    BulkLoad(#[from] BulkLoadError),
    /// A build counter exceeded the version-1 report domain.
    #[error("wallet projection build counter exceeds u64::MAX")]
    BuildCounterOverflow,
    /// The completed derivation did not match the canonical READY fence.
    #[error("wallet projection canonical source fence mismatch: {reason}")]
    CanonicalSourceFenceMismatch {
        /// Stable mismatch reason.
        reason: &'static str,
    },
    /// A fresh build target already exists, so construction refused to adopt it.
    #[error("wallet RocksDB build target is not fresh: {path}")]
    PathNotFresh {
        /// Rejected build path.
        path: PathBuf,
    },
    /// The wallet path is itself a mount point, so a build could neither keep
    /// its staging on the mounted volume nor rename a new wallet onto it.
    #[error(
        "wallet path {path} is a mount point; mount its parent directory instead and set wallet.path to a subdirectory of that mount"
    )]
    WalletPathIsMountPoint {
        /// Refused wallet path, left unchanged.
        path: PathBuf,
    },
    /// The mount table could not be read, so whether the wallet path is a
    /// mount point is unknown. The path is refused and left unchanged.
    #[error(
        "cannot read mount table {table} to check whether wallet path {path} is a mount point: {source}"
    )]
    MountTableUnavailable {
        /// Refused wallet path, left unchanged.
        path: PathBuf,
        /// Unreadable mount table, such as `/proc/self/mountinfo`.
        table: PathBuf,
        /// Filesystem failure.
        #[source]
        source: io::Error,
    },
    /// An owner checkpoint was pointed at a path that already exists.
    #[error("wallet owner checkpoint requires an absent target path: {path}")]
    CheckpointTargetExists {
        /// Existing path preserved without mutation.
        path: PathBuf,
    },
    /// The concrete `RocksDB` checkpoint operation failed.
    #[error("wallet owner checkpoint at {path} failed: {source}")]
    CheckpointFailed {
        /// Requested checkpoint target.
        path: PathBuf,
        /// Underlying `RocksDB` checkpoint failure.
        #[source]
        source: rust_rocksdb::Error,
    },
    /// A deterministic sibling projection-load staging path already exists.
    #[error(
        "wallet projection staging path already exists and requires full build cleanup: {path}"
    )]
    ProjectionStagingPathNotFresh {
        /// Existing staging path preserved without repair or adoption.
        path: PathBuf,
    },
    /// The wallet store path could not be created or resolved.
    #[error("wallet RocksDB path is unavailable at {path}: {source}")]
    PathUnavailable {
        /// Unavailable path.
        path: PathBuf,
        /// Filesystem failure.
        #[source]
        source: io::Error,
    },
    /// The bounded resource budget violated a locked storage invariant.
    #[error("invalid wallet RocksDB resource budget: {reason}")]
    InvalidResourceBudget {
        /// Rejected budget invariant.
        reason: &'static str,
    },
    /// Logical row, SST byte, or file accounting exceeded `u64::MAX`.
    #[error("wallet RocksDB projection load accounting exceeds u64::MAX")]
    WalletProjectionLoadAccountingOverflow,
    /// Equal address-history keys carried conflicting transaction identities.
    #[error("canonical facts produce conflicting values for one address-transaction key")]
    AddressTransactionConflict,
    /// A concrete `RocksDB` operation failed.
    #[error("wallet RocksDB {operation} failed: {source}")]
    RocksDbOperation {
        /// Stable operation label.
        operation: &'static str,
        /// Driver error.
        #[source]
        source: rust_rocksdb::Error,
    },
    /// An in-process primary read handle was invalidated by a concurrent epoch
    /// write before its snapshot could be acquired.
    #[error("wallet primary reader invalidated: {reason}")]
    ReaderInvalidated {
        /// Reason the reader must re-capture the published epoch.
        reason: String,
    },
    /// A bounded `RocksDB` read snapshot exceeded its maximum allowed lifetime.
    #[error("wallet read snapshot exceeded max lifetime ({elapsed:?} >= {max_lifetime:?})")]
    SnapshotExpired {
        /// Configured snapshot lifetime ceiling.
        max_lifetime: std::time::Duration,
        /// Elapsed duration held by the snapshot.
        elapsed: std::time::Duration,
    },
    /// The database does not contain exactly the wallet families.
    #[error(
        "wallet RocksDB column families are not the wallet store's families; expected {expected:?}, observed {observed:?}"
    )]
    ColumnFamilyContractMismatch {
        /// Exact required family names.
        expected: Vec<String>,
        /// Observed family names.
        observed: Vec<String>,
    },
    /// The default column family did not contain exactly one control record.
    #[error("wallet RocksDB default column family must contain only store_control")]
    StoreControlCardinalityMismatch,
    /// The singleton wallet control record is absent.
    #[error("wallet RocksDB store_control record is missing")]
    StoreControlMissing,
    /// The wallet's header file did not admit this open or build.
    #[error("wallet {0}")]
    SchemaAdmission(#[from] HeaderAdmissionError),
    /// An open found no finished wallet: its build is still running or was
    /// interrupted, or nothing is stored there yet.
    #[error("wallet RocksDB store is not READY: {path}")]
    StoreNotReady {
        /// Rejected store path.
        path: PathBuf,
    },
    /// The wallet is finished, and a schema step has to run or finish before
    /// anything opens it.
    ///
    /// The projector runs the step with
    /// [`RocksDbWalletStore::upgrade_schema`](crate::RocksDbWalletStore::upgrade_schema).
    /// Every other open waits and tries again. This is never an unfinished
    /// build: the wallet keeps its rows and is not rebuilt.
    #[error("wallet RocksDB store awaits a schema step ({code}): {path}")]
    SchemaStepPending {
        /// The wallet that awaits the step.
        path: PathBuf,
        /// `MIGRATION_REQUIRED` before the step starts, and
        /// `MIGRATION_IN_PROGRESS` once its journal is recorded.
        code: ReasonCode,
    },
    /// A schema step did not start or stopped, and the wallet is unchanged
    /// or still records the step's journal.
    #[error("wallet schema step refused for {path}: {reason}")]
    SchemaStepRefused {
        /// The wallet the step would have changed.
        path: PathBuf,
        /// What does not match.
        reason: String,
    },
    /// A synchronous wallet publication may have reached disk without confirmation.
    ///
    /// The write itself failed or its control readback did not confirm it, so
    /// the durable state may already be the new one. Reopen the store and
    /// inspect its control record before retrying.
    #[error(
        "wallet {operation} may have been written but was not confirmed; reopen the wallet store and inspect its control record before retrying"
    )]
    PublicationUnconfirmed {
        /// Publication whose outcome is unknown.
        operation: &'static str,
        /// Write or readback failure that left the outcome unknown.
        #[source]
        source: Box<Self>,
    },
    /// The admitted store belongs to a different network.
    #[error("wallet RocksDB network mismatch; expected {expected:?}, observed {observed:?}")]
    NetworkMismatch {
        /// Operator-selected network.
        expected: Network,
        /// Network committed by the control record.
        observed: Network,
    },
    /// The READY projection does not represent the caller's authenticated canonical source.
    #[error(
        "wallet RocksDB canonical source mismatch; expected {expected:?}, observed {observed:?}"
    )]
    CanonicalSourceMismatch {
        /// Canonical identity required by the serving process.
        expected: Box<WalletCanonicalSourceIdentity>,
        /// Canonical identity committed by the READY wallet control record.
        observed: Box<WalletCanonicalSourceIdentity>,
    },
    /// Another running process is building or discarding this wallet path.
    #[error("wallet projection build at {path} is in progress in another running process")]
    WalletBuildInProgress {
        /// Wallet path whose build lock another process holds.
        path: PathBuf,
    },
    /// The build options ask for more accumulator hashing threads than a build
    /// may use.
    #[error(
        "accumulator_hashing_workers is {workers}; a wallet build uses at most {maximum} hashing threads"
    )]
    AccumulatorHashingWorkersOutOfRange {
        /// Requested `accumulator_hashing_workers`.
        workers: u32,
        /// [`crate::MAX_ACCUMULATOR_HASHING_WORKERS`].
        maximum: u32,
    },
    /// The build's accumulator hashing threads could not be started.
    #[error("could not start {workers} wallet accumulator hashing threads: {reason}")]
    AccumulatorHashingWorkersUnavailable {
        /// Configured `accumulator_hashing_workers`.
        workers: u32,
        /// Thread-pool construction failure.
        reason: String,
    },
    /// Partial UTXO set commitments of different schemes could not be combined.
    #[error(transparent)]
    UtxoSetCommitmentScheme(#[from] UtxoSetCommitmentSchemeMismatch),
    /// Cold validation could not start one of its scan threads.
    #[error("could not start a wallet cold-validation thread: {reason}")]
    ColdValidationThreadUnavailable {
        /// Thread-start failure reported by the operating system.
        reason: String,
    },
    /// Parallel canonical replay could not start one of its scan threads.
    #[error("could not start a wallet canonical-scan thread: {reason}")]
    CanonicalScanThreadUnavailable {
        /// Thread-start failure reported by the operating system.
        reason: String,
    },
    /// A canonical-scan worker thread stopped before finishing its chunks.
    #[error("a wallet canonical-scan worker thread stopped before finishing its chunks")]
    CanonicalScanWorkerStopped,
    /// Secondary projection derivation could not start its worker thread.
    #[error("could not start a wallet secondary-derivation thread: {reason}")]
    SecondaryDerivationThreadUnavailable {
        /// Thread-start failure reported by the operating system.
        reason: String,
    },
    /// A secondary-derivation worker thread stopped before finishing.
    #[error("a wallet secondary-derivation worker thread stopped before finishing")]
    SecondaryDerivationWorkerStopped,
    /// An accumulator hashing thread stopped before returning its batch.
    #[error("a wallet accumulator hashing thread stopped before finishing its rows")]
    AccumulatorHashingWorkerStopped,
    /// A caller stopped a projection build before READY promotion.
    #[error("wallet projection build was cancelled")]
    ProjectionBuildCancelled,
    /// A caller stopped an incremental wallet transition before its atomic write.
    #[error("wallet projection transition was cancelled before its atomic write")]
    ProjectionTransitionCancelled,
    /// A transition budget exceeds the hard maximum safe in-process plan size.
    #[error(
        "wallet projection transition logical-byte limit {requested_bytes} exceeds the maximum {maximum_bytes}"
    )]
    InvalidTransitionLogicalByteLimit {
        /// Caller-requested logical-byte ceiling.
        requested_bytes: u64,
        /// Hard implementation maximum.
        maximum_bytes: u64,
    },
    /// A planned transition would exceed its logical-byte ceiling, and the
    /// wallet is unchanged.
    ///
    /// The planner stops at the first change that exceeds the ceiling, so the
    /// complete transition needs a ceiling of at least `required_bytes` and
    /// possibly more.
    #[error(
        "wallet projection transition requires at least {required_bytes} accounted logical bytes, limit is {limit_bytes}; the wallet is unchanged"
    )]
    TransitionLogicalByteLimit {
        /// Caller-supplied hard ceiling.
        limit_bytes: u64,
        /// Accounted logical bytes when the plan stopped, a lower bound on
        /// the ceiling the complete transition needs.
        required_bytes: u64,
    },
    /// Checked logical-byte accounting exceeded the `u64` domain.
    #[error("wallet projection transition logical-byte accounting exceeds u64::MAX")]
    TransitionLogicalByteAccountingOverflow,
    /// The current wallet undo suffix cannot safely represent a valid canonical rewind.
    #[error(
        "wallet projection rebuild is required before following this canonical transition: {reason}"
    )]
    WalletProjectionRebuildRequired {
        /// Stable rebuild trigger suitable for operator and projector policy.
        reason: &'static str,
    },
    /// A canonical event, fence, replay range, or durable wallet row was inconsistent.
    #[error("wallet projection transition was rejected: {reason}")]
    ProjectionTransitionRejected {
        /// Stable rejection reason.
        reason: &'static str,
    },
    /// The wallet primary's monotonic transition generation is exhausted.
    #[error("wallet projection transition generation exceeds u64::MAX")]
    ProjectionTransitionGenerationOverflow,
    /// A page continuation belongs to an address other than the requested address.
    #[error("wallet RocksDB {index} continuation belongs to a different address")]
    ContinuationAddressMismatch {
        /// Stable index name whose continuation was rejected.
        index: &'static str,
    },
    /// A required data family could not be resolved after exact admission.
    #[error("wallet RocksDB required column family is unavailable: {name}")]
    ColumnFamilyUnavailable {
        /// Required family name.
        name: &'static str,
    },
    /// The store changed between admission and its bounded serving open.
    #[error("wallet RocksDB admission failed: {reason}")]
    AdmissionChanged {
        /// Failed admission invariant.
        reason: &'static str,
    },
    /// Durable wallet bytes violate the clean version-1 contract.
    #[error(transparent)]
    Contract(#[from] WalletProjectionContractError),
}

impl RocksDbWalletError {
    /// Reports whether this failure is only a table file that the handle
    /// still names and the projector has since deleted.
    ///
    /// On a [`crate::RocksDbWalletSecondary`] this is the projector's
    /// compaction overtaking the secondary's frozen view, not damage:
    /// catching the secondary up or reopening it clears it. Corruption and
    /// every other failure return `false`. See
    /// [`zinder_store::is_missing_table_file_error`].
    #[must_use]
    pub fn is_missing_table_file(&self) -> bool {
        matches!(
            self,
            Self::RocksDbOperation { source, .. }
                if zinder_store::is_missing_table_file_error(source)
        )
    }

    /// Reports whether this open found a finished wallet that awaits a schema
    /// step. The projector runs the step, so the caller stays unready and
    /// opens again. It never rebuilds the wallet.
    #[must_use]
    pub const fn awaits_schema_step(&self) -> bool {
        matches!(self, Self::SchemaStepPending { .. })
    }

    pub(crate) fn rocksdb(operation: &'static str, source: rust_rocksdb::Error) -> Self {
        Self::RocksDbOperation { operation, source }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_family_mismatch_names_the_expected_and_observed_families() {
        let error = RocksDbWalletError::ColumnFamilyContractMismatch {
            expected: vec!["default".to_owned(), "reorg_undo".to_owned()],
            observed: vec!["default".to_owned()],
        };
        assert_eq!(
            error.to_string(),
            "wallet RocksDB column families are not the wallet store's families; \
             expected [\"default\", \"reorg_undo\"], observed [\"default\"]"
        );
    }
}
