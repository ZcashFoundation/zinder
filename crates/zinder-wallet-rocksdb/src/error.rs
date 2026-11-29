//! Fail-closed errors for the concrete wallet `RocksDB` lifecycle.

use std::{io, path::PathBuf};

use thiserror::Error;
use zinder_core::{
    CanonicalBlockFactsSequenceLengthOverflow, Network, UnixTimestampMillis,
    UtxoSetCommitmentSchemeMismatch,
};
use zinder_rocksdb_bulk_load::BulkLoadError;
use zinder_store::CanonicalStoreError;
use zinder_wallet_projection::{
    WalletCanonicalSourceIdentity, WalletProjectionBuildOwner, WalletProjectionContractError,
};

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
    /// A query open encountered an unpublished BUILDING store.
    #[error("wallet RocksDB store is not READY: {path}")]
    StoreNotReady {
        /// Rejected store path.
        path: PathBuf,
    },
    /// A READY, following, query, or recovery open encountered a store that
    /// covers only a settled prefix and records no canonical epoch or event.
    #[error(
        "wallet RocksDB store {path} is FENCED at settled height {fence_height}: it records no canonical epoch or chain event, so it cannot be served, followed, or backed up; advance it to READY with RocksDbWalletFencedStore::advance_to_ready, or build a READY wallet in a fresh path"
    )]
    StoreFenced {
        /// Rejected store path.
        path: PathBuf,
        /// Last canonical height the store projects.
        fence_height: u32,
    },
    /// The canonical view has not settled through a wallet's recorded fence yet.
    ///
    /// The wallet is unchanged. A lagging canonical secondary can catch up and
    /// pass; a canonical store that was rebuilt to a shorter history cannot.
    #[error(
        "canonical store has settled only through height {canonical_settled_height}, below the wallet's settled fence at height {fence_height}; wait for the canonical store to settle through the fence"
    )]
    SettledFenceNotYetSettled {
        /// Height of the wallet's recorded fence.
        fence_height: u32,
        /// Settled tip height of the canonical view that was checked.
        canonical_settled_height: u32,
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
    /// A FENCED handle saw an unconfirmed publication and no longer matches disk.
    #[error(
        "this FENCED wallet handle saw an unconfirmed publication and may lag the durable store; drop it and reopen the wallet store"
    )]
    FencedHandleStale,
    /// The READY write landed, but the writer's retention of its event may
    /// have lapsed across the write.
    ///
    /// The store is READY on disk. Following resumes from its event when the
    /// writer still retains it; otherwise the projector stops with
    /// `WalletRebuildRequired`, and the operator rebuilds the wallet.
    #[error(
        "the wallet store is now READY, but the canonical writer's retention of its event is not proven across the READY write: {reason}; the writer may have pruned history the wallet follows from, so reopen the store for following, and rebuild it if following reports an expired event cursor"
    )]
    ReadyHandoffRetentionLapsed {
        /// Why continuity across the write is not proven.
        reason: &'static str,
        /// Renewal failure observed after the READY write, if one occurred.
        #[source]
        source: Option<Box<Self>>,
    },
    /// The current canonical writer did not admit a READY handoff.
    #[error("the current canonical writer does not admit the READY handoff: {reason}")]
    ReadyHandoffNotAdmitted {
        /// Exact admission failure.
        reason: &'static str,
    },
    /// The current canonical writer refused to retain or renew the handoff's event.
    #[error("the current canonical writer refused to retain or renew the READY handoff's event")]
    ReadyHandoffRetention {
        /// Canonical retention failure.
        #[source]
        source: CanonicalStoreError,
    },
    /// A fenced advance named a target above the canonical settled tip.
    #[error(
        "fenced wallet advance target height {target_height} lies above the canonical settled tip at height {canonical_settled_height}; no step was written"
    )]
    AdvanceTargetNotSettled {
        /// Requested settled fence height.
        target_height: u32,
        /// Settled tip height of the canonical view that was checked.
        canonical_settled_height: u32,
    },
    /// The canonical unsettled suffix exceeds the caller's per-transition block limit.
    #[error(
        "the READY handoff must apply {unsettled_blocks} unsettled blocks in one transition, more than max_transition_blocks ({max_transition_blocks}); raise the limit, and the wallet stays FENCED meanwhile"
    )]
    ReadyHandoffExceedsTransitionBlocks {
        /// Blocks between the canonical settled and visible tips.
        unsettled_blocks: u32,
        /// The caller's per-transition block limit.
        max_transition_blocks: u32,
    },
    /// The canonical unsettled suffix exceeds the undo depth a READY handoff
    /// would record.
    #[error(
        "the READY handoff needs undo rows for {unsettled_blocks} unsettled blocks, more than the undo depth it would record ({supported_reorg_depth}), the deeper of the writer's reorg window and the wallet's depth; raise the wallet's depth with RocksDbWalletFencedStore::raise_supported_reorg_depth, and the wallet stays FENCED meanwhile"
    )]
    ReadyHandoffExceedsUndoDepth {
        /// Blocks between the canonical settled and visible tips.
        unsettled_blocks: u32,
        /// The deeper of the writer's reorg window and the wallet's recorded
        /// undo depth.
        supported_reorg_depth: u32,
    },
    /// The canonical store does not attest a wallet's recorded settled fence.
    #[error(
        "the canonical store does not attest the wallet's settled fence at height {fence_height}: its settled prefix through that height differs from the one the wallet recorded; use the canonical store the wallet was built from, or build a new wallet in a fresh path"
    )]
    SettledFenceMismatch {
        /// Height of the wallet's recorded fence.
        fence_height: u32,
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
    /// A different owner holds an unexpired durable projection-build lease.
    #[error("wallet projection build lease is held by owner {holder} until {expires_at:?}")]
    WalletProjectionBuildLeaseHeld {
        /// Owner identity persisted by the live lease.
        holder: WalletProjectionBuildOwner,
        /// The first instant at which a different owner may take over.
        expires_at: UnixTimestampMillis,
    },
    /// The supplied lease is no longer live at the caller's explicit clock.
    #[error("wallet projection build lease expired at {expires_at:?}")]
    WalletProjectionBuildLeaseExpired {
        /// Durable expiry bound that was reached.
        expires_at: UnixTimestampMillis,
    },
    /// The build's own lease expired while a build phase was running.
    ///
    /// The phase made no progress for a full lease duration, or a single step
    /// that reports no progress outlasted the lease.
    #[error("wallet projection build lease expired at {expires_at:?} during {phase}")]
    WalletProjectionBuildLeaseExpiredDuringPhase {
        /// Build phase that was running when the lease expired.
        phase: &'static str,
        /// Durable expiry bound that was reached.
        expires_at: UnixTimestampMillis,
    },
    /// The caller supplied a non-future expiry for an acquire or renewal.
    #[error("wallet projection build lease expiry must be after the supplied clock")]
    WalletProjectionBuildLeaseExpiryNotFuture,
    /// A lease renewal did not extend the existing durable expiry.
    #[error("wallet projection build lease renewal must extend the durable expiry")]
    WalletProjectionBuildLeaseRenewalNotExtended,
    /// The supplied capability is owned by a different process identity.
    #[error("wallet projection build lease owner does not match the durable owner")]
    WalletProjectionBuildLeaseOwnerMismatch {
        /// Owner identity persisted by the active lease.
        expected: WalletProjectionBuildOwner,
        /// Owner identity supplied by the caller.
        observed: WalletProjectionBuildOwner,
    },
    /// The supplied capability belongs to an obsolete ownership generation.
    #[error("wallet projection build lease generation does not match the durable generation")]
    WalletProjectionBuildLeaseGenerationMismatch {
        /// Monotonic generation persisted by the active lease.
        expected: u64,
        /// Generation supplied by the caller.
        observed: u64,
    },
    /// A requested or promoted source differs from the durable lease anchor.
    #[error("wallet projection build lease canonical anchor mismatch: {reason}")]
    WalletProjectionBuildLeaseCanonicalAnchorMismatch {
        /// Stable source-anchor mismatch reason.
        reason: &'static str,
    },
    /// A control record has no active build lease to authorize the mutation.
    #[error("wallet projection build lease is absent")]
    WalletProjectionBuildLeaseMissing,
    /// The monotonic lease-generation domain is exhausted.
    #[error("wallet projection build lease generation exceeds u64::MAX")]
    WalletProjectionBuildLeaseGenerationOverflow,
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
    /// A supervised build phase could not start its worker thread.
    #[error("could not start a wallet build phase thread: {reason}")]
    BuildPhaseThreadUnavailable {
        /// Thread-start failure reported by the operating system.
        reason: String,
    },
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
    /// A failed pre-promotion build could not clear its own exact durable lease.
    #[error(
        "wallet projection build failed ({build_error}) and exact lease cleanup failed ({cleanup_error})"
    )]
    BuildLeaseCleanup {
        /// The original build failure that triggered cleanup.
        build_error: Box<Self>,
        /// The failure while releasing only the acquired lease capability.
        cleanup_error: Box<Self>,
    },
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
