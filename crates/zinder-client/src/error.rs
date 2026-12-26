//! Public client error vocabulary.

use thiserror::Error;
#[cfg(feature = "remote")]
use tonic::Code;
#[cfg(feature = "remote")]
use tonic_types::StatusExt;
use zinder_core::{BlockHeight, BlockId, Network};
#[cfg(feature = "remote")]
use zinder_proto::wire::{
    decode_compact_range_settled_tip, decode_reorg_window_exceeded_metadata,
    upgrade_not_decodable_refusal,
};

use crate::{CoverageError, ErrorReason, MIN_SUPPORTED_CONTRACT_REVISION};

/// Completes a sentence whose subject is a server older than this client
/// supports.
pub(crate) fn contract_revision_refusal(revision: u32) -> String {
    format!(
        "speaks native contract revision {revision}, but zinder-client {} requires revision \
         {MIN_SUPPORTED_CONTRACT_REVISION} or later; upgrade the server, or use the zinder-client \
         release that matches it",
        env!("CARGO_PKG_VERSION")
    )
}

/// Renders [`IndexerError::IncompatibleServer`] with every unmet requirement.
fn incompatible_server_message(
    missing_capabilities: &[crate::Capability],
    unsupported_contract_revision: Option<u32>,
) -> String {
    let mut unmet = Vec::new();
    if !missing_capabilities.is_empty() {
        let names = missing_capabilities
            .iter()
            .map(crate::Capability::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        unmet.push(format!("does not advertise {names}"));
    }
    if let Some(revision) = unsupported_contract_revision {
        unmet.push(contract_revision_refusal(revision));
    }
    format!("incompatible server: it {}", unmet.join(" and "))
}

/// Renders [`IndexerError::ReorgWindowExceeded`] from whichever details the
/// server reported; servers that predate a field omit it.
fn reorg_window_exceeded_message(
    replacement_depth_blocks: Option<u64>,
    reorg_window_blocks: Option<u64>,
    covered_depth_blocks: Option<u64>,
) -> String {
    let replacement = replacement_depth_blocks.map_or_else(
        || "a replacement".to_owned(),
        |depth| format!("a replacement of {depth} blocks"),
    );
    let window = reorg_window_blocks.map_or_else(
        || "its reorg window".to_owned(),
        |window| format!("its {window}-block reorg window"),
    );
    // The covered depth only adds information while a raised window is still
    // growing toward its configured size.
    let bound = match covered_depth_blocks {
        Some(covered) if Some(covered) != reorg_window_blocks => {
            format!("the {covered} replaceable blocks of {window}")
        }
        Some(_) | None => window,
    };
    format!("indexer halted: {replacement} exceeds {bound}")
}

/// Domain Zinder services set on every `google.rpc.ErrorInfo`.
///
/// Matches the error vocabulary reference; duplicated here so the client does
/// not need to depend on a service crate.
#[cfg(feature = "remote")]
pub(crate) const ZINDER_ERROR_DOMAIN: &str = "zinder.dev";

/// Suggested retry policy attached to every [`IndexerError`].
///
/// Clients consult this to decide whether to retry, surface to the operator,
/// or fail the caller. The policy is derived from the gRPC code and the
/// typed remote error reason, so it is stable across Zinder releases.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetryPolicy {
    /// Acquire a fresh chain epoch and restart the whole epoch-bound operation.
    /// Retrying the same pinned request fails again, or, while the server
    /// still retains that epoch, can serve a branch a reorg replaced.
    RefreshChainEpoch,
    /// Restart the chain-event stream from the earliest retained event and
    /// rebuild derived state from that replay boundary.
    RestartFromEarliestRetained,
    /// Discard the expired cursor and any partial mempool snapshot. Read a new
    /// snapshot from its first page, then subscribe from its events resume cursor.
    RefreshMempoolSnapshot,
    /// Retry with exponential backoff. The remote service or upstream node
    /// is transiently unavailable; the request shape is correct.
    RetryWithBackoff,
    /// An operator must intervene before the request can succeed. Examples:
    /// reorg window exceeded, schema mismatch, broadcast disabled, and a
    /// server whose canonical writer holds below a network upgrade it cannot
    /// decode. Every refusal a server sends with `grpc-retry-pushback-ms: -1`
    /// maps here. Clients must not retry without manual reconfiguration.
    OperatorActionRequired,
    /// The request itself is malformed or out of bounds. Clients fix the
    /// request and re-issue; retrying the same input will fail again.
    ClientError,
    /// Discard the state derived from the follow stream, rebuild it from a
    /// fresh snapshot, and follow again from the snapshot's position.
    Resnapshot,
    /// The client's own rules or checkpoint must change before the request can
    /// succeed. Update the client, or correct its activation schedule or
    /// checkpoint. Retrying or changing servers does not help.
    /// Nothing a server sends can produce this policy without proof from the
    /// checkpoint the client already trusts.
    ClientActionRequired,
}

/// Recovery position for an expired chain-event cursor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChainEventCursorRecovery {
    /// Discard the expired cursor and subscribe from the earliest retained event.
    EarliestRetained,
}

/// Error returned by [`crate::ChainIndex`] implementations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum IndexerError {
    /// No visible chain epoch has been committed yet.
    #[error("no visible chain epoch has been committed")]
    NoVisibleChainEpoch,

    /// The server no longer serves the requested chain epoch.
    #[error("requested chain epoch pin is unavailable")]
    ChainEpochPinUnavailable,

    /// A compact-block or nullifier range ended before its last requested
    /// height because its header epoch can no longer answer it: a block
    /// above the epoch's settled tip changed, or the epoch left retention.
    ///
    /// `settled_tip` is the header epoch's settlement cutoff, not the last
    /// block the range sent; it can lie above or below every sent block.
    /// Every later epoch keeps it and every block below it, while a reorg can
    /// have replaced any sent block above it. To finish the range on one
    /// branch, keep the sent blocks at or below `settled_tip.height`, discard
    /// the sent blocks above it and anything derived from them, take a new
    /// snapshot, and read every requested height you did not keep from it.
    #[error(
        "compact range epoch unavailable; keep sent blocks at or below settled height {} and read every other requested height from a new snapshot",
        settled_tip.height.value()
    )]
    CompactRangeEpochUnavailable {
        /// Settled tip of the range's header epoch.
        settled_tip: BlockId,
    },

    /// A compact-block or nullifier range stopped after its header because
    /// of a server or transport failure, such as a dropped connection.
    ///
    /// `settled_tip` is the range's settlement cutoff, as for
    /// [`Self::CompactRangeEpochUnavailable`]. An unpinned range exposes its
    /// header epoch only here. When [`Self::compact_range_settled_tip`]
    /// returns it, keep the sent blocks at or below `settled_tip.height`,
    /// discard the sent blocks above it, and read every requested height you
    /// did not keep from a new snapshot. A cutoff from a newer epoch is not a
    /// substitute: its settled tip can include heights a reorg replaced after
    /// this range sent them.
    ///
    /// When `cause` breaks the stream contract, such as a nested
    /// [`Self::MalformedResponse`], the stream may already have sent blocks
    /// that are wrong even below the cutoff, so
    /// [`Self::compact_range_settled_tip`] returns `None`. Handle a nested
    /// contract error exactly as a bare one: discard the partial range or
    /// verify it independently. `settled_tip` stays for diagnostics.
    ///
    /// [`Self::retry_policy`] is [`RetryPolicy::RefreshChainEpoch`] when
    /// `cause` can be retried, because retrying the same pinned request can
    /// serve a branch a reorg replaced while that epoch is still retained.
    /// Back off first when `cause.retry_policy()` is
    /// [`RetryPolicy::RetryWithBackoff`]. A terminal cause keeps its policy,
    /// such as [`RetryPolicy::ClientError`] for a broken stream contract.
    /// [`Self::reason`] follows `cause`.
    #[error(
        "compact range interrupted after its header, settled height {}: {cause}",
        settled_tip.height.value()
    )]
    CompactRangeInterrupted {
        /// Settled tip of the range's header epoch.
        settled_tip: BlockId,
        /// The failure that ended the range.
        #[source]
        cause: Box<Self>,
    },

    /// A follow stream has no trusted point that reaches the caller's
    /// state, for example after a reorg deeper than the server's
    /// displaced-block archive. The stream fails at open or ends with this
    /// error, and no step was applied for it.
    ///
    /// Discard the state derived from the stream, rebuild it from a fresh
    /// snapshot, and follow again from the snapshot's position.
    #[error("follow stream needs a fresh snapshot: {reason}")]
    ResnapshotRequired {
        /// Why the server found no trusted point.
        reason: String,
    },

    /// A chain-event cursor was issued by a different store than the one
    /// serving the request, for example after the operator rebuilt the store
    /// or bootstrapped it from a snapshot. Resuming from the earliest retained
    /// event would skip or replay changes, so the server refuses the cursor.
    ///
    /// Discard the state derived from the event stream, rebuild it from a new
    /// `RemoteChainIndex::chain_events_resume_point`, and follow from its
    /// resume cursor.
    #[error("chain event cursor belongs to a replaced store: {reason}")]
    StoreReplaced {
        /// Why the server refused the cursor.
        reason: String,
    },

    /// A chain-event cursor points before the retained event window.
    #[error("chain event cursor expired; restart from the earliest retained event")]
    ChainEventCursorExpired {
        /// Safe non-operator recovery action.
        recovery: ChainEventCursorRecovery,
    },

    /// The indexer's canonical writer stopped following its node because a
    /// replacement crossed the configured reorg window.
    ///
    /// The node can only present such a reorg after a failure such as a
    /// replaced or resynced node, so the indexer cannot recover on its own.
    /// Reads would come from a chain that no longer advances: treat the
    /// indexer as halted, stop creating spends against it, and alert an
    /// operator. Unary calls and open chain-event and mempool-event streams
    /// end with this error until the operator reconciles the indexer.
    #[error(
        "{}",
        reorg_window_exceeded_message(
            *.replacement_depth_blocks,
            *.reorg_window_blocks,
            *.covered_depth_blocks
        )
    )]
    ReorgWindowExceeded {
        /// Blocks the refused replacement would have replaced, when the
        /// server reports it.
        replacement_depth_blocks: Option<u64>,
        /// The indexer's reorg window in blocks, when the server reports it.
        reorg_window_blocks: Option<u64>,
        /// Replaceable depth the window covered when the replacement was
        /// refused, when the server reports it. It is below
        /// `reorg_window_blocks` while a raised window is still growing.
        covered_depth_blocks: Option<u64>,
    },

    /// The indexer's retained canonical history starts after a checkpoint,
    /// so it cannot prove that a transaction or transparent outpoint is
    /// absent.
    ///
    /// Waiting does not clear it: the transaction, or the transaction that
    /// created the outpoint, may be mined at a height below
    /// `first_available_height`, which this indexer never stored. Query an
    /// indexer that retains complete history before judging it.
    #[error(
        "indexer history starts at height {}; absence cannot be proven",
        first_available_height.value()
    )]
    CanonicalHistoryUnavailable {
        /// First height the indexer retains.
        first_available_height: BlockHeight,
    },

    /// The server answered a transaction lookup with `NOT_FOUND` without typed
    /// transaction-absence or history-floor metadata, so the answer may be a
    /// storage, mempool, or history failure rather than a proven absence.
    ///
    /// Treat the transaction's status as unknown and inspect the indexer or
    /// upstream store before assuming the transaction is absent.
    #[error("transaction absence is unverified: {message}")]
    TransactionAbsenceUnverified {
        /// Human-readable gRPC status message.
        message: String,
    },

    /// Requested data is not indexed in the visible chain.
    #[error("{resource} was not found")]
    NotFound {
        /// Resource kind.
        resource: &'static str,
    },

    /// Requested artifact key is valid but absent from the named family.
    ///
    /// This is the canonical per-artifact unavailability signal; future
    /// per-artifact "not present" cases use this variant rather than adding
    /// a new top-level variant. `family` is the on-wire family label the
    /// server emits in `google.rpc.ResourceInfo.resource_type`; its values are
    /// the [`zinder_core::artifact_family`] constants.
    #[error("artifact unavailable in family {family}: key {key}")]
    ArtifactUnavailable {
        /// On-wire family label (see [`zinder_core::artifact_family`]).
        family: String,
        /// Diagnostic representation of the missing key.
        key: String,
    },

    /// The decoded scan or its witnesses exceeded the per-read byte budget.
    ///
    /// Request a shorter range under the same anchor and chain epoch.
    #[error("authenticated scan exceeds the byte limit, request a shorter range")]
    AuthenticatedScanTooLarge,

    /// Request failed local validation or remote argument validation.
    #[error("invalid request: {reason}")]
    InvalidRequest {
        /// Stable diagnostic reason.
        reason: String,
    },

    /// The server lacks what this client requires: capabilities it does not
    /// advertise, a native contract revision older than
    /// `MIN_SUPPORTED_CONTRACT_REVISION`, or both.
    ///
    /// A remote handle that preflights its requirements, through
    /// `RemoteChainIndex::connect_and_preflight`, reports this for every
    /// channel it opens, so a server that loses a capability fails the next
    /// call on a new channel too.
    #[error("{}", incompatible_server_message(missing_capabilities, *unsupported_contract_revision))]
    IncompatibleServer {
        /// Every required capability the server does not advertise.
        missing_capabilities: Vec<crate::Capability>,
        /// The server's contract revision, when it is older than this client
        /// supports.
        unsupported_contract_revision: Option<u32>,
    },

    /// Requested operation is unavailable until the deployment is reconfigured.
    #[error("operation failed precondition: {reason}")]
    FailedPrecondition {
        /// Stable diagnostic reason.
        reason: String,
    },

    /// Stored or transmitted data could not be decoded.
    #[error("data loss: {reason}")]
    DataLoss {
        /// Stable diagnostic reason.
        reason: String,
    },

    /// Storage could not serve the request.
    #[error("storage is unavailable: {reason}")]
    StorageUnavailable {
        /// Stable diagnostic reason.
        reason: String,
    },

    /// Remote service could not serve the request.
    #[error("remote service is unavailable: {reason}")]
    ServiceUnavailable {
        /// Stable diagnostic reason.
        reason: String,
    },

    /// A remote read or stream opening got no response before its deadline:
    /// the client's per-call deadline, or a deadline the server or a proxy
    /// enforced without a Zinder reason.
    ///
    /// Retry with backoff. An endpoint that keeps timing out is overloaded or
    /// stalled.
    #[error("remote call deadline exceeded: {reason}")]
    DeadlineExceeded {
        /// Stable diagnostic reason.
        reason: String,
    },

    /// A response was missing a required field or carried invalid bytes.
    #[error("malformed response field {field}: {reason}")]
    MalformedResponse {
        /// Field path.
        field: &'static str,
        /// Stable diagnostic reason.
        reason: String,
    },

    /// The server's proof uses a format this release does not read, so the
    /// client cannot check it.
    ///
    /// The format is the server's unauthenticated claim, and any server can
    /// cause this error. Do not show it as an update prompt: only
    /// `UpgradeScheduleMismatch` proves that the client must change.
    #[error(
        "cannot verify the server's proof: {reason}. The server may have sent invalid data, or \
         a newer client release may be needed"
    )]
    UnsupportedProofFormat {
        /// The part of the proof this release does not read.
        reason: String,
    },

    /// The trusted anchor follows a network upgrade that the client's
    /// activation schedule lacks or places at another height.
    ///
    /// The anchor's own header proves this, so another server cannot help.
    /// Update the client. If it is current, check the schedule and the anchor.
    #[cfg(feature = "history-proofs")]
    #[error(transparent)]
    UpgradeScheduleMismatch {
        /// [`UnscheduledUpgrade`](crate::HistoryVerificationError::UnscheduledUpgrade)
        /// when the client lacks the upgrade, or
        /// [`ScheduleMismatch`](crate::HistoryVerificationError::ScheduleMismatch)
        /// when it expects another upgrade or height.
        source: crate::HistoryVerificationError,
    },

    /// Proof evidence failed verification against the caller's trusted anchor.
    ///
    /// Do not use the evidence. The server may have sent invalid data, or the
    /// client's activation schedule may differ from the chain in a way the
    /// proof cannot show.
    #[cfg(feature = "history-proofs")]
    #[error("history proof verification failed: {source}")]
    HistoryVerificationFailed {
        /// The check that rejected the evidence.
        #[source]
        source: crate::HistoryVerificationError,
    },

    /// A tree state did not match the block and roots proven for it.
    #[cfg(feature = "history-proofs")]
    #[error("tree state verification failed: {reason}")]
    TreeStateVerificationFailed {
        /// Which field or commitment failed to match.
        reason: String,
    },

    /// Remote service returned data for a different network.
    #[error("network mismatch: expected {expected:?}, actual {actual}")]
    NetworkMismatch {
        /// Expected network.
        expected: Network,
        /// Remote network name.
        actual: String,
    },

    /// The snapshot's data coverage does not cover the requested data.
    ///
    /// [`crate::DataCoverage::require`] returns the cause.
    #[error("requested data is not covered: {source}")]
    DataNotCovered {
        /// Class or bound the coverage fails.
        #[from]
        source: CoverageError,
    },

    /// A blocking local read task failed unexpectedly.
    #[error("blocking task failed: {reason}")]
    BlockingTaskFailed {
        /// Stable diagnostic reason.
        reason: String,
    },

    /// A remote service returned a typed reason without a richer local recovery variant.
    #[error("remote service returned {reason:?}: {message}")]
    RemoteFailure {
        /// Exact known or additive reason returned by the server.
        reason: ErrorReason,
        /// Human-readable gRPC status message.
        message: String,
        /// Retry policy derived conservatively from the canonical gRPC code.
        retry_policy: RetryPolicy,
    },
}

impl IndexerError {
    #[cfg(feature = "remote")]
    fn chain_epoch_pin_unavailable(details: &tonic_types::ErrorDetails) -> Self {
        let settled_tip = details.error_info().map_or(Ok(None), |error_info| {
            decode_compact_range_settled_tip(&error_info.metadata)
        });
        match settled_tip {
            Ok(None) => Self::ChainEpochPinUnavailable,
            Ok(Some(settled_tip)) => Self::CompactRangeEpochUnavailable { settled_tip },
            Err(error) => Self::malformed("error_info.metadata.settled_tip", error.to_string()),
        }
    }

    #[cfg(feature = "remote")]
    #[allow(
        clippy::needless_pass_by_value,
        reason = "tonic::Status is consumed through map_err adapters at gRPC boundaries"
    )]
    pub(crate) fn from_status(status: tonic::Status) -> Self {
        let message = status.message().to_owned();
        let details = status.get_error_details();
        let Some(zinder_reason) = details.error_info().and_then(|error_info| {
            if error_info.domain == ZINDER_ERROR_DOMAIN {
                Some(ErrorReason::from_wire_name(&error_info.reason))
            } else {
                None
            }
        }) else {
            let reason = format!("missing zinder.dev ErrorInfo: {message}");
            return if refuses_retries(&status) {
                Self::FailedPrecondition { reason }
            } else if status.code() == Code::DeadlineExceeded {
                Self::DeadlineExceeded { reason: message }
            } else {
                Self::ServiceUnavailable { reason }
            };
        };

        if status.code() == Code::NotFound
            && matches!(&zinder_reason, ErrorReason::BlockNotInBestChain)
        {
            return Self::NotFound { resource: "block" };
        }

        if status.code() == Code::NotFound
            && matches!(&zinder_reason, ErrorReason::ArtifactUnavailable)
            && let Some(resource_info) = details.resource_info()
        {
            return Self::ArtifactUnavailable {
                family: resource_info.resource_type.clone(),
                key: resource_info.resource_name.clone(),
            };
        }

        if status.code() == Code::FailedPrecondition
            && matches!(&zinder_reason, ErrorReason::ChainEventCursorExpired)
        {
            return Self::ChainEventCursorExpired {
                recovery: ChainEventCursorRecovery::EarliestRetained,
            };
        }

        if matches!(&zinder_reason, ErrorReason::ChainEpochPinUnavailable) {
            return Self::chain_epoch_pin_unavailable(&details);
        }

        if matches!(&zinder_reason, ErrorReason::ResnapshotRequired) {
            return Self::ResnapshotRequired { reason: message };
        }

        if matches!(&zinder_reason, ErrorReason::StoreReplaced) {
            return Self::StoreReplaced { reason: message };
        }

        if matches!(&zinder_reason, ErrorReason::ReorgWindowExceeded) {
            let halt = details.error_info().map_or_default(|error_info| {
                decode_reorg_window_exceeded_metadata(&error_info.metadata)
            });
            return Self::ReorgWindowExceeded {
                replacement_depth_blocks: halt.replacement_depth_blocks,
                reorg_window_blocks: halt.reorg_window_blocks,
                covered_depth_blocks: halt.covered_depth_blocks,
            };
        }

        if matches!(&zinder_reason, ErrorReason::CanonicalHistoryUnavailable) {
            return match zinder_proto::wire::canonical_history_first_available_height(&status) {
                Ok(Some(first_available_height)) => Self::CanonicalHistoryUnavailable {
                    first_available_height,
                },
                Ok(None) | Err(_) => Self::malformed(
                    "error_info.metadata.first_available_height",
                    "CANONICAL_HISTORY_UNAVAILABLE omitted a valid history floor",
                ),
            };
        }

        let retry_policy = if refuses_retries(&status) {
            RetryPolicy::OperatorActionRequired
        } else {
            retry_policy_for_remote(&zinder_reason, status.code())
        };
        Self::RemoteFailure {
            retry_policy,
            reason: zinder_reason,
            message,
        }
    }

    /// Returns the typed [`ErrorReason`] attached to the failure, when known.
    ///
    /// Returns `Some` when this variant preserves one exact wire reason.
    /// Returns `None` for client-side failures and for deliberately coarser
    /// domain variants such as [`IndexerError::NotFound`], which do not retain
    /// the originating wire reason.
    #[must_use]
    #[cfg(feature = "remote")]
    pub fn reason(&self) -> Option<ErrorReason> {
        // Rich recovery variants have a one-to-one wire reason. Generic remote
        // failures retain the exact parsed reason; coarser domain variants do
        // not infer or reconstruct a reason from their local shape.
        match self {
            Self::ChainEpochPinUnavailable | Self::CompactRangeEpochUnavailable { .. } => {
                Some(ErrorReason::ChainEpochPinUnavailable)
            }
            Self::CompactRangeInterrupted { cause, .. } => cause.reason(),
            Self::ResnapshotRequired { .. } => Some(ErrorReason::ResnapshotRequired),
            Self::StoreReplaced { .. } => Some(ErrorReason::StoreReplaced),
            Self::ChainEventCursorExpired { .. } => Some(ErrorReason::ChainEventCursorExpired),
            Self::ReorgWindowExceeded { .. } => Some(ErrorReason::ReorgWindowExceeded),
            Self::ArtifactUnavailable { .. } => Some(ErrorReason::ArtifactUnavailable),
            Self::CanonicalHistoryUnavailable { .. } => {
                Some(ErrorReason::CanonicalHistoryUnavailable)
            }
            Self::RemoteFailure { reason, .. } => Some(reason.clone()),
            #[cfg(feature = "history-proofs")]
            Self::UpgradeScheduleMismatch { .. }
            | Self::HistoryVerificationFailed { .. }
            | Self::TreeStateVerificationFailed { .. } => None,
            Self::NoVisibleChainEpoch
            | Self::NotFound { .. }
            | Self::TransactionAbsenceUnverified { .. }
            | Self::AuthenticatedScanTooLarge
            | Self::InvalidRequest { .. }
            | Self::IncompatibleServer { .. }
            | Self::FailedPrecondition { .. }
            | Self::DataLoss { .. }
            | Self::StorageUnavailable { .. }
            | Self::ServiceUnavailable { .. }
            | Self::DeadlineExceeded { .. }
            | Self::BlockingTaskFailed { .. }
            | Self::DataNotCovered { .. }
            | Self::MalformedResponse { .. }
            | Self::UnsupportedProofFormat { .. }
            | Self::NetworkMismatch { .. } => None,
        }
    }

    /// Suggested retry policy for this error.
    ///
    /// Returns a stable [`RetryPolicy`] derived from the variant tag.
    /// Consumers map this to local retry, alerting, and operator-action
    /// decisions without parsing message strings.
    #[must_use]
    pub fn retry_policy(&self) -> RetryPolicy {
        match self {
            Self::ChainEpochPinUnavailable | Self::CompactRangeEpochUnavailable { .. } => {
                RetryPolicy::RefreshChainEpoch
            }
            Self::CompactRangeInterrupted { cause, .. } => match cause.retry_policy() {
                RetryPolicy::RetryWithBackoff | RetryPolicy::RefreshChainEpoch => {
                    RetryPolicy::RefreshChainEpoch
                }
                policy @ (RetryPolicy::RestartFromEarliestRetained
                | RetryPolicy::RefreshMempoolSnapshot
                | RetryPolicy::OperatorActionRequired
                | RetryPolicy::ClientError
                | RetryPolicy::ClientActionRequired
                | RetryPolicy::Resnapshot) => policy,
            },
            Self::ChainEventCursorExpired { .. } => RetryPolicy::RestartFromEarliestRetained,
            Self::NoVisibleChainEpoch
            | Self::NotFound { .. }
            | Self::ArtifactUnavailable { .. }
            | Self::ServiceUnavailable { .. }
            | Self::DeadlineExceeded { .. }
            | Self::StorageUnavailable { .. }
            | Self::BlockingTaskFailed { .. } => RetryPolicy::RetryWithBackoff,
            Self::RemoteFailure { retry_policy, .. } => *retry_policy,
            Self::DataNotCovered { source } => match source {
                CoverageError::AboveVisibleTip { .. } => RetryPolicy::RefreshChainEpoch,
                CoverageError::Unknown
                | CoverageError::ClassNotServed { .. }
                | CoverageError::BelowFirstHeight { .. } => RetryPolicy::OperatorActionRequired,
            },
            #[cfg(feature = "history-proofs")]
            Self::UpgradeScheduleMismatch { .. } => RetryPolicy::ClientActionRequired,
            #[cfg(feature = "history-proofs")]
            Self::HistoryVerificationFailed { .. } | Self::TreeStateVerificationFailed { .. } => {
                RetryPolicy::OperatorActionRequired
            }
            Self::ReorgWindowExceeded { .. }
            | Self::CanonicalHistoryUnavailable { .. }
            | Self::TransactionAbsenceUnverified { .. }
            | Self::IncompatibleServer { .. }
            | Self::FailedPrecondition { .. }
            | Self::DataLoss { .. }
            | Self::UnsupportedProofFormat { .. }
            | Self::NetworkMismatch { .. } => RetryPolicy::OperatorActionRequired,
            Self::ResnapshotRequired { .. } | Self::StoreReplaced { .. } => RetryPolicy::Resnapshot,
            Self::AuthenticatedScanTooLarge
            | Self::InvalidRequest { .. }
            | Self::MalformedResponse { .. } => RetryPolicy::ClientError,
        }
    }

    /// Lowers the settlement cutoff this compact-range error reports to
    /// `ceiling` when `ceiling` is lower.
    ///
    /// Readers with different `reorg_window_blocks` report different settled
    /// tips for one visible tip, so a range read across them keeps the lowest
    /// settled tip any of them reported. A reported cutoff at `ceiling`'s
    /// height that names another block is malformed, because both are
    /// ancestors of the range's pinned visible tip.
    #[must_use]
    pub(crate) fn with_lowest_compact_range_settled_tip(self, ceiling: BlockId) -> Self {
        let Some(reported) = self.compact_range_settled_tip() else {
            return self;
        };
        if reported.height == ceiling.height && reported != ceiling {
            return Self::MalformedResponse {
                field: "error_info.metadata.settled_tip",
                reason: format!(
                    "the reported settled tip at height {} is not the range's settled tip",
                    reported.height.value()
                ),
            };
        }
        if reported.height < ceiling.height {
            return self;
        }
        if let Self::CompactRangeInterrupted { cause, .. } = self {
            return Self::CompactRangeInterrupted {
                settled_tip: ceiling,
                cause,
            };
        }
        if matches!(self, Self::CompactRangeEpochUnavailable { .. }) {
            return Self::CompactRangeEpochUnavailable {
                settled_tip: ceiling,
            };
        }
        self
    }

    /// Returns the settlement cutoff below which the blocks a compact-block
    /// or nullifier range sent can be kept, when that holds.
    ///
    /// Keep the blocks the range sent at or below the returned height and
    /// read every other requested height from a new snapshot. `None` means
    /// the range ended before its header, so it sent no blocks, or the
    /// server broke the stream contract: a bare
    /// [`Self::MalformedResponse`] or [`Self::NetworkMismatch`], or one
    /// nested as the `cause` of [`Self::CompactRangeInterrupted`]. The
    /// cutoff establishes settlement for the range's opening chain; it does
    /// not vouch for blocks a response that broke the contract sent, even
    /// below the cutoff. Then discard the partial range or verify it
    /// independently. The nested variant still carries `settled_tip` for
    /// diagnostics.
    #[must_use]
    pub fn compact_range_settled_tip(&self) -> Option<BlockId> {
        match self {
            Self::CompactRangeInterrupted { cause, .. } if cause.breaks_stream_contract() => None,
            Self::CompactRangeEpochUnavailable { settled_tip }
            | Self::CompactRangeInterrupted { settled_tip, .. } => Some(*settled_tip),
            Self::NoVisibleChainEpoch
            | Self::ChainEpochPinUnavailable
            | Self::ResnapshotRequired { .. }
            | Self::StoreReplaced { .. }
            | Self::ChainEventCursorExpired { .. }
            | Self::ReorgWindowExceeded { .. }
            | Self::CanonicalHistoryUnavailable { .. }
            | Self::TransactionAbsenceUnverified { .. }
            | Self::NotFound { .. }
            | Self::ArtifactUnavailable { .. }
            | Self::AuthenticatedScanTooLarge
            | Self::InvalidRequest { .. }
            | Self::IncompatibleServer { .. }
            | Self::FailedPrecondition { .. }
            | Self::DataLoss { .. }
            | Self::StorageUnavailable { .. }
            | Self::ServiceUnavailable { .. }
            | Self::DeadlineExceeded { .. }
            | Self::BlockingTaskFailed { .. }
            | Self::DataNotCovered { .. }
            | Self::MalformedResponse { .. }
            | Self::UnsupportedProofFormat { .. }
            | Self::NetworkMismatch { .. }
            | Self::RemoteFailure { .. } => None,
            #[cfg(feature = "history-proofs")]
            Self::UpgradeScheduleMismatch { .. }
            | Self::HistoryVerificationFailed { .. }
            | Self::TreeStateVerificationFailed { .. } => None,
        }
    }

    /// Reports whether this error means a server broke a stream's contract,
    /// so the blocks that stream sent are not trusted.
    pub(crate) const fn breaks_stream_contract(&self) -> bool {
        matches!(
            self,
            Self::MalformedResponse { .. } | Self::NetworkMismatch { .. }
        )
    }

    #[cfg(any(feature = "remote", feature = "history-proofs"))]
    pub(crate) fn malformed(field: &'static str, reason: impl Into<String>) -> Self {
        Self::MalformedResponse {
            field,
            reason: reason.into(),
        }
    }

    #[cfg(any(feature = "remote", feature = "history-proofs"))]
    pub(crate) fn invalid_request(reason: impl Into<String>) -> Self {
        Self::InvalidRequest {
            reason: reason.into(),
        }
    }
}

/// `grpc-retry-pushback-ms` value with which a server stops automatic
/// retries of a call.
#[cfg(feature = "remote")]
const DO_NOT_RETRY_PUSHBACK_MS: &str = "-1";

/// Returns whether retrying `status` fails until the server's deployment
/// changes.
///
/// The server marks such a refusal with `grpc-retry-pushback-ms: -1`. An
/// `upgrade_not_decodable` refusal counts too, because a proxy can drop the
/// pushback header but not the readiness cause.
#[cfg(feature = "remote")]
fn refuses_retries(status: &tonic::Status) -> bool {
    status
        .metadata()
        .get("grpc-retry-pushback-ms")
        .is_some_and(|pushback| pushback == DO_NOT_RETRY_PUSHBACK_MS)
        || upgrade_not_decodable_refusal(status).is_some()
}

#[cfg(feature = "remote")]
const fn retry_policy_for_status(code: Code) -> RetryPolicy {
    match code {
        Code::InvalidArgument | Code::OutOfRange => RetryPolicy::ClientError,
        Code::FailedPrecondition
        | Code::PermissionDenied
        | Code::Unauthenticated
        | Code::Unimplemented => RetryPolicy::OperatorActionRequired,
        Code::Ok
        | Code::Cancelled
        | Code::Unknown
        | Code::DeadlineExceeded
        | Code::NotFound
        | Code::AlreadyExists
        | Code::ResourceExhausted
        | Code::Aborted
        | Code::Internal
        | Code::Unavailable
        | Code::DataLoss => RetryPolicy::RetryWithBackoff,
    }
}

#[cfg(feature = "remote")]
const fn retry_policy_for_remote(reason: &ErrorReason, code: Code) -> RetryPolicy {
    match reason {
        ErrorReason::ChainEpochPinUnavailable => RetryPolicy::RefreshChainEpoch,
        ErrorReason::ChainEventCursorExpired => RetryPolicy::RestartFromEarliestRetained,
        ErrorReason::InvalidBlockRange
        | ErrorReason::HistoryAnchorUnavailable
        | ErrorReason::InvalidHistoryProofRequest
        | ErrorReason::HistoryProofTooLarge
        | ErrorReason::BlockRangeTooLarge
        | ErrorReason::SubtreeRootRangeTooLarge
        | ErrorReason::ChainEventCursorInvalid
        | ErrorReason::AddressOutputCursorInvalid
        | ErrorReason::TransparentHistoryCursorInvalid
        | ErrorReason::InvalidAddress
        | ErrorReason::UnsupportedShieldedProtocol
        | ErrorReason::InvalidChainStoreOptions
        | ErrorReason::ArtifactPayloadTooLarge
        | ErrorReason::InvalidChainEpochArtifacts
        | ErrorReason::TransparentBalanceAddressCountExceeded
        | ErrorReason::TransparentOutpointCountOutOfRange
        | ErrorReason::SnapshotPageCursorInvalid
        | ErrorReason::FollowCheckpointInvalid
        | ErrorReason::BroadcastTransactionTooLarge => RetryPolicy::ClientError,
        ErrorReason::ResnapshotRequired | ErrorReason::StoreReplaced => RetryPolicy::Resnapshot,
        ErrorReason::MempoolEventCursorExpired | ErrorReason::SnapshotPageCursorExpired => {
            RetryPolicy::RefreshMempoolSnapshot
        }
        ErrorReason::SchemaMismatch
        | ErrorReason::SchemaTooNew
        | ErrorReason::ReorgWindowExceeded
        | ErrorReason::ChainEpochConflict
        | ErrorReason::ChainEpochNetworkMismatch
        | ErrorReason::CompactBlockPayloadMalformed
        | ErrorReason::ArtifactCorrupt
        | ErrorReason::EntropyUnavailable
        | ErrorReason::ExplorerInternal
        | ErrorReason::MaterializedViewUnavailable
        | ErrorReason::EndpointCapabilityUnavailable
        | ErrorReason::NodeCapabilityMissing
        | ErrorReason::ExplorerPreconditionUnsatisfied
        | ErrorReason::ExplorerMethodDisabled
        | ErrorReason::DependencyNotConfigured
        | ErrorReason::CanonicalHistoryUnavailable
        | ErrorReason::Unspecified => RetryPolicy::OperatorActionRequired,
        ErrorReason::ArtifactUnavailable
        | ErrorReason::ChainEpochMissing
        | ErrorReason::BlockNotInBestChain
        | ErrorReason::UnsupportedChainEvent
        | ErrorReason::UnsupportedBlockSelector
        | ErrorReason::UnsupportedTransactionStatus
        | ErrorReason::BlockingTaskFailed
        | ErrorReason::NodeUnavailable
        | ErrorReason::NodeRateLimited
        | ErrorReason::ServedTipMismatch
        | ErrorReason::ServedViewChanged
        | ErrorReason::StorageUnavailable
        | ErrorReason::UnsupportedWalletEncoding
        | ErrorReason::NoVisibleChainEpoch
        | ErrorReason::UpstreamUnreachable
        | ErrorReason::ServiceNotReady
        | ErrorReason::TransactionNotFound
        | ErrorReason::HistoryProofLimitReached
        | ErrorReason::TreeStateReplayLimitReached
        | ErrorReason::CompactBlockStreamLimitReached
        | ErrorReason::BlockRangeAdmissionRefused
        | ErrorReason::ForwardedReadLimitReached
        | ErrorReason::BroadcastBudgetExhausted
        | ErrorReason::TransactionBodyUnavailable => RetryPolicy::RetryWithBackoff,
        ErrorReason::Unknown(_) => retry_policy_for_status(code),
    }
}

#[cfg(all(test, feature = "remote"))]
mod tests {
    use tonic_types::ErrorDetails;

    use super::*;

    #[test]
    fn stale_chain_epoch_pin_round_trips_as_typed_retryable_error() {
        let status = tonic::Status::with_error_details(
            Code::FailedPrecondition,
            "requested chain epoch is not retained",
            ErrorDetails::with_error_info(
                ErrorReason::ChainEpochPinUnavailable.as_str(),
                ZINDER_ERROR_DOMAIN,
                [],
            ),
        );

        let error = IndexerError::from_status(status);

        assert!(matches!(error, IndexerError::ChainEpochPinUnavailable));
        assert_eq!(error.reason(), Some(ErrorReason::ChainEpochPinUnavailable));
        assert_eq!(error.retry_policy(), RetryPolicy::RefreshChainEpoch);
    }

    #[test]
    fn reorg_window_halt_renders_only_the_details_the_server_reported() {
        let halt = |replacement_depth_blocks, reorg_window_blocks, covered_depth_blocks| {
            IndexerError::ReorgWindowExceeded {
                replacement_depth_blocks,
                reorg_window_blocks,
                covered_depth_blocks,
            }
            .to_string()
        };
        assert_eq!(
            halt(Some(1_001), Some(1_000), Some(1_000)),
            "indexer halted: a replacement of 1001 blocks exceeds its 1000-block reorg window"
        );
        assert_eq!(
            halt(Some(400), Some(1_000), Some(300)),
            "indexer halted: a replacement of 400 blocks exceeds the 300 replaceable blocks of its 1000-block reorg window"
        );
        assert_eq!(
            halt(Some(1_001), Some(1_000), None),
            "indexer halted: a replacement of 1001 blocks exceeds its 1000-block reorg window"
        );
        assert_eq!(
            halt(None, None, None),
            "indexer halted: a replacement exceeds its reorg window"
        );
        for rendered in [halt(None, Some(1_000), None), halt(Some(5), None, Some(3))] {
            assert!(
                !rendered.contains("None") && !rendered.contains("Some("),
                "{rendered}"
            );
        }
    }

    #[test]
    fn reorg_window_halt_decodes_as_a_typed_operator_action() {
        let halted = tonic::Status::with_error_details(
            Code::FailedPrecondition,
            "the canonical writer is parked",
            ErrorDetails::with_error_info(
                ErrorReason::ReorgWindowExceeded.as_str(),
                ZINDER_ERROR_DOMAIN,
                [
                    (
                        "readiness_cause".to_owned(),
                        "reorg_window_exceeded".to_owned(),
                    ),
                    ("replacement_depth_blocks".to_owned(), "1001".to_owned()),
                    ("reorg_window_blocks".to_owned(), "1000".to_owned()),
                    ("covered_depth_blocks".to_owned(), "1000".to_owned()),
                ],
            ),
        );
        let error = IndexerError::from_status(halted);
        assert!(matches!(
            error,
            IndexerError::ReorgWindowExceeded {
                replacement_depth_blocks: Some(1_001),
                reorg_window_blocks: Some(1_000),
                covered_depth_blocks: Some(1_000),
            }
        ));
        assert_eq!(error.reason(), Some(ErrorReason::ReorgWindowExceeded));
        assert_eq!(error.retry_policy(), RetryPolicy::OperatorActionRequired);

        let without_detail = tonic::Status::with_error_details(
            Code::FailedPrecondition,
            "reorg window exceeded",
            ErrorDetails::with_error_info(
                ErrorReason::ReorgWindowExceeded.as_str(),
                ZINDER_ERROR_DOMAIN,
                [],
            ),
        );
        assert!(matches!(
            IndexerError::from_status(without_detail),
            IndexerError::ReorgWindowExceeded {
                replacement_depth_blocks: None,
                reorg_window_blocks: None,
                covered_depth_blocks: None,
            }
        ));
    }

    #[test]
    fn non_best_chain_block_maps_only_not_found_status_to_block_absence() {
        let not_found =
            zinder_query::status_from_query_error(&zinder_query::QueryError::BlockNotInBestChain);
        let unavailable = tonic::Status::with_error_details(
            Code::Unavailable,
            "block lookup is unavailable",
            ErrorDetails::with_error_info(
                ErrorReason::BlockNotInBestChain.as_str(),
                ZINDER_ERROR_DOMAIN,
                [],
            ),
        );

        let block_not_found = IndexerError::from_status(not_found);
        assert_eq!(block_not_found.reason(), None);
        assert!(matches!(
            block_not_found,
            IndexerError::NotFound { resource: "block" }
        ));
        assert!(matches!(
            IndexerError::from_status(unavailable),
            IndexerError::RemoteFailure {
                reason: ErrorReason::BlockNotInBestChain,
                ..
            }
        ));
    }

    #[test]
    fn expired_chain_event_cursor_round_trips_with_replay_recovery() {
        let status = zinder_query::status_from_query_error(
            &zinder_query::QueryError::ChainEventCursorExpired {
                event_sequence: 4,
                oldest_retained_sequence: 9,
            },
        );

        let error = IndexerError::from_status(status);

        assert!(matches!(
            error,
            IndexerError::ChainEventCursorExpired {
                recovery: ChainEventCursorRecovery::EarliestRetained,
            }
        ));
        assert_eq!(error.reason(), Some(ErrorReason::ChainEventCursorExpired));
        assert_eq!(
            error.retry_policy(),
            RetryPolicy::RestartFromEarliestRetained
        );
    }

    #[test]
    fn replaced_store_cursor_round_trips_as_a_resnapshot() {
        let status = zinder_query::status_from_query_error(
            &zinder_query::QueryError::ChainEventStoreReplaced {
                reason: "cursor was issued by another store lineage",
            },
        );
        assert_eq!(status.code(), Code::FailedPrecondition);

        let error = IndexerError::from_status(status);

        assert!(matches!(
            &error,
            IndexerError::StoreReplaced { reason } if reason.contains("another store lineage")
        ));
        assert_eq!(error.reason(), Some(ErrorReason::StoreReplaced));
        assert_eq!(error.retry_policy(), RetryPolicy::Resnapshot);
    }

    #[test]
    fn generic_known_remote_reason_is_preserved() {
        let status = tonic::Status::with_error_details(
            Code::InvalidArgument,
            "invalid transparent address",
            ErrorDetails::with_error_info(
                ErrorReason::InvalidAddress.as_str(),
                ZINDER_ERROR_DOMAIN,
                [],
            ),
        );

        let error = IndexerError::from_status(status);

        assert_eq!(error.reason(), Some(ErrorReason::InvalidAddress));
        assert_eq!(error.retry_policy(), RetryPolicy::ClientError);
        assert!(matches!(error, IndexerError::RemoteFailure { .. }));
    }

    #[test]
    fn subtree_root_range_limit_is_a_client_error() {
        let status = zinder_query::status_from_query_error(
            &zinder_query::QueryError::SubtreeRootRangeTooLarge {
                requested: zinder_core::MAX_SUBTREE_ROOTS_PER_REQUEST.saturating_add(1),
                maximum: zinder_core::MAX_SUBTREE_ROOTS_PER_REQUEST,
            },
        );

        let error = IndexerError::from_status(status);

        assert_eq!(error.reason(), Some(ErrorReason::SubtreeRootRangeTooLarge));
        assert_eq!(error.retry_policy(), RetryPolicy::ClientError);
        assert!(matches!(error, IndexerError::RemoteFailure { .. }));
    }

    #[test]
    fn unknown_remote_reason_is_preserved_with_status_retry_policy() {
        let status = tonic::Status::with_error_details(
            Code::Unavailable,
            "new server failure",
            ErrorDetails::with_error_info("FUTURE_SERVER_REASON", ZINDER_ERROR_DOMAIN, []),
        );

        let error = IndexerError::from_status(status);

        assert_eq!(
            error.reason(),
            Some(ErrorReason::Unknown("FUTURE_SERVER_REASON".to_owned()))
        );
        assert_eq!(error.retry_policy(), RetryPolicy::RetryWithBackoff);
        assert!(matches!(error, IndexerError::RemoteFailure { .. }));
    }

    /// A refusal the server marks as not retryable stops retries, whether
    /// the pushback header or the readiness cause carries the mark.
    #[test]
    fn a_refusal_the_server_will_not_answer_on_retry_requires_an_operator() {
        let not_ready = |metadata: std::collections::HashMap<String, String>| {
            tonic::Status::with_error_details(
                Code::Unavailable,
                "service is not ready",
                ErrorDetails::with_error_info(
                    ErrorReason::ServiceNotReady.as_str(),
                    ZINDER_ERROR_DOMAIN,
                    metadata,
                ),
            )
        };
        let held = not_ready(
            [
                ("readiness_cause", "upgrade_not_decodable"),
                ("undecodable_height", "3146400"),
                ("consensus_branch_id", "fffffff0"),
            ]
            .map(|(key, entry)| (key.to_owned(), entry.to_owned()))
            .into(),
        );
        let mut schema_mismatch =
            not_ready([("readiness_cause".to_owned(), "schema_mismatch".to_owned())].into());
        schema_mismatch.metadata_mut().insert(
            "grpc-retry-pushback-ms",
            tonic::metadata::MetadataValue::from_static("-1"),
        );
        let mut syncing = not_ready([("readiness_cause".to_owned(), "syncing".to_owned())].into());
        syncing.metadata_mut().insert(
            "grpc-retry-pushback-ms",
            tonic::metadata::MetadataValue::from_static("750"),
        );

        for (status, expected) in [
            (held, RetryPolicy::OperatorActionRequired),
            (schema_mismatch, RetryPolicy::OperatorActionRequired),
            (syncing, RetryPolicy::RetryWithBackoff),
        ] {
            let error = IndexerError::from_status(status);
            assert_eq!(error.reason(), Some(ErrorReason::ServiceNotReady));
            assert_eq!(error.retry_policy(), expected, "{error:?}");
        }
    }

    /// A status without Zinder error details, such as one a proxy sends,
    /// keeps the pushback mark's meaning.
    #[test]
    fn a_bare_unavailable_status_marked_not_retryable_requires_an_operator() {
        let with_pushback = |pushback: &'static str| {
            let mut status = tonic::Status::unavailable("upstream refused the call");
            status.metadata_mut().insert(
                "grpc-retry-pushback-ms",
                tonic::metadata::MetadataValue::from_static(pushback),
            );
            status
        };

        for (status, expected) in [
            (with_pushback("-1"), RetryPolicy::OperatorActionRequired),
            (with_pushback("750"), RetryPolicy::RetryWithBackoff),
            (
                tonic::Status::unavailable("upstream refused the call"),
                RetryPolicy::RetryWithBackoff,
            ),
        ] {
            let error = IndexerError::from_status(status);
            assert_eq!(error.reason(), None);
            assert_eq!(error.retry_policy(), expected, "{error:?}");
        }
    }

    #[test]
    fn node_rate_limited_refusal_is_retried_with_backoff() {
        let status = tonic::Status::with_error_details(
            Code::Unavailable,
            "node rate-limited the call",
            ErrorDetails::with_error_info(
                ErrorReason::NodeRateLimited.as_str(),
                ZINDER_ERROR_DOMAIN,
                [],
            ),
        );

        let error = IndexerError::from_status(status);

        assert_eq!(error.reason(), Some(ErrorReason::NodeRateLimited));
        assert_eq!(error.retry_policy(), RetryPolicy::RetryWithBackoff);
    }

    #[test]
    fn served_tip_mismatch_refusal_is_retried_with_backoff() {
        let status = tonic::Status::with_error_details(
            Code::Unavailable,
            "node answered at another tip than the served tip; retry shortly",
            ErrorDetails::with_error_info(
                ErrorReason::ServedTipMismatch.as_str(),
                ZINDER_ERROR_DOMAIN,
                [],
            ),
        );

        let error = IndexerError::from_status(status);

        assert_eq!(error.reason(), Some(ErrorReason::ServedTipMismatch));
        assert_eq!(error.retry_policy(), RetryPolicy::RetryWithBackoff);
    }

    #[test]
    fn served_view_changed_refusal_is_retried_after_its_pushback() {
        let mut status = tonic::Status::with_error_details(
            Code::Unavailable,
            "the served chain view changed while the node was verified; the transaction was not sent",
            ErrorDetails::with_error_info(
                ErrorReason::ServedViewChanged.as_str(),
                ZINDER_ERROR_DOMAIN,
                [],
            ),
        );
        status.metadata_mut().insert(
            "grpc-retry-pushback-ms",
            tonic::metadata::MetadataValue::from(250),
        );

        let error = IndexerError::from_status(status);

        assert_eq!(error.reason(), Some(ErrorReason::ServedViewChanged));
        assert_eq!(error.retry_policy(), RetryPolicy::RetryWithBackoff);
    }

    #[test]
    fn transaction_body_unavailable_is_retried_with_backoff() {
        let status = tonic::Status::with_error_details(
            Code::Unavailable,
            "the validator did not return the body of a located transaction",
            ErrorDetails::with_error_info(
                ErrorReason::TransactionBodyUnavailable.as_str(),
                ZINDER_ERROR_DOMAIN,
                [],
            ),
        );

        let error = IndexerError::from_status(status);

        assert_eq!(
            error.reason(),
            Some(ErrorReason::TransactionBodyUnavailable)
        );
        assert_eq!(error.retry_policy(), RetryPolicy::RetryWithBackoff);
    }

    #[test]
    fn forwarded_read_limit_refusal_is_retried_with_backoff() {
        let status = tonic::Status::with_error_details(
            Code::ResourceExhausted,
            "forwarded transaction reads are at their limit",
            ErrorDetails::with_error_info(
                ErrorReason::ForwardedReadLimitReached.as_str(),
                ZINDER_ERROR_DOMAIN,
                [],
            ),
        );

        let error = IndexerError::from_status(status);

        assert_eq!(error.reason(), Some(ErrorReason::ForwardedReadLimitReached));
        assert_eq!(error.retry_policy(), RetryPolicy::RetryWithBackoff);
    }

    #[test]
    fn compact_block_stream_limit_refusal_is_retried_with_backoff() {
        let status = tonic::Status::with_error_details(
            Code::ResourceExhausted,
            "stream limit reached",
            ErrorDetails::with_error_info(
                ErrorReason::CompactBlockStreamLimitReached.as_str(),
                ZINDER_ERROR_DOMAIN,
                [],
            ),
        );

        let error = IndexerError::from_status(status);

        assert_eq!(
            error.reason(),
            Some(ErrorReason::CompactBlockStreamLimitReached)
        );
        assert_eq!(error.retry_policy(), RetryPolicy::RetryWithBackoff);
    }

    #[test]
    fn data_loss_and_internal_reasons_are_not_retried() {
        for (code, reason) in [
            (Code::DataLoss, ErrorReason::ArtifactCorrupt),
            (Code::Internal, ErrorReason::EntropyUnavailable),
        ] {
            let status = tonic::Status::with_error_details(
                code,
                "operator intervention required",
                ErrorDetails::with_error_info(reason.as_str(), ZINDER_ERROR_DOMAIN, []),
            );

            let error = IndexerError::from_status(status);

            assert_eq!(error.reason(), Some(reason));
            assert_eq!(error.retry_policy(), RetryPolicy::OperatorActionRequired);
        }
    }
}
