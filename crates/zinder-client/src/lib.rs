//! Typed Rust client surface for Zinder chain-index consumers.
//!
//! `zinder-client` is the public Rust API that wallet daemons and application
//! code import. It keeps `RocksDB`, `tonic`, and generated protobuf types behind
//! typed domain methods so downstream consumers do not need to couple to
//! Zinder service internals.
//!
//! This crate is the external consumer SDK; Zinder's own services do not use
//! it for service-to-service calls, which go through each service's own
//! authenticated channel setup instead.

mod capability;
mod chain_index;
mod data_coverage;
mod error;
mod error_reason;
mod follow;
#[cfg(feature = "history-proofs")]
mod history;
#[cfg(feature = "remote")]
mod proxy;
#[cfg(feature = "remote")]
mod remote;
#[cfg(feature = "remote")]
mod retry;
mod server_info;
#[cfg(feature = "remote")]
mod tip_confirmation;
#[cfg(feature = "remote")]
mod tls;

pub use capability::{Capability, CapabilityDescriptor};
pub use chain_index::{
    ChainEpochCommitted, ChainEvent, ChainEventCursor, ChainEventEnvelope, ChainEventStream,
    ChainEventStreamFamily, ChainIndex, ChainRangeReverted, ChainSnapshot, CompactRangeQuery,
    EventStreamStart, IndexStream, MempoolEvent, MempoolEventCursor, MempoolEventEnvelope,
    MempoolEventStream, MempoolSnapshotCursor, MempoolSnapshotRequest, MempoolSnapshotView,
    NetworkUpgradeSchedule, OwnedChainSnapshot, TransparentAddressTransactionChunk,
    TransparentAddressTxIdsQuery, TransparentAddressTxIdsStream,
    TransparentAddressUnspentOutputsQuery, TransparentAddressUnspentOutputsStream,
    TransparentHistoryCursor, TransparentOutpointSpendStatuses, TransparentUnspentOutputChunk,
};
pub use data_coverage::{CoverageError, DataCoverage, DataCoveragePolicy, MethodOmission};
pub use error::{ChainEventCursorRecovery, IndexerError, RetryPolicy};
pub use error_reason::ErrorReason;
pub use follow::{FollowCheckpoint, FollowFamily, FollowStart, FollowStep, FollowStream};
#[cfg(feature = "history-proofs")]
pub use history::{AuthenticatedScan, HistoryAnchor, VerifiedTreeState};
#[cfg(feature = "remote")]
pub use remote::{
    ChainEventsResumePoint, ExplorerIndex, ExplorerPages, ExplorerResponse, ExplorerServerInfo,
    ExplorerSnapshot, RemoteChainIndex, RemoteClientOptions, RemoteOpenOptions, StoreLineageId,
    explorer_messages,
};
pub use server_info::{MIN_SUPPORTED_CONTRACT_REVISION, NodeServerInfo, ServerInfo};
#[cfg(feature = "remote")]
pub use tip_confirmation::{CurrentTip, TipConfirmation, WithholdReason};
pub use zinder_core::history::HistoryProof;
#[cfg(feature = "history-proofs")]
pub use zinder_core::history::MAX_AUTHENTICATED_SCAN_BLOCKS;
#[cfg(feature = "history-proofs")]
pub use zinder_core::history::{HistoryVerificationError, VerifiedHistoryBlock};
pub use zinder_core::{
    ArtifactSchemaVersion, BlockBlobArtifact, BlockHash, BlockHeader, BlockHeight,
    BlockHeightRange, BlockId, BlockSelector, BroadcastAccepted, BroadcastDuplicate,
    BroadcastInvalidEncoding, BroadcastQueued, BroadcastRejected, BroadcastRejectionReason,
    BroadcastUnknown, ChainCoverage, ChainEpoch, ChainEpochId, ChainFreshness, ChainFreshnessState,
    ChainValuePool, ChainValuePools, ChainValuePoolsAtTip, CompactBlock, CompactBlockNullifiers,
    CompactPool, CompactTransactionNullifiers, ConsensusBranchId, DataClass,
    DecodedMempoolTransaction, HistoryRetention, MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST,
    MAX_SUBTREE_ROOTS_PER_REQUEST, MAX_TRANSPARENT_ADDRESSES_PER_BATCH, MempoolEntry,
    MempoolEvictionReason, MinedTransaction, MinedTransactionChainContext, Network,
    NetworkUpgradeActivation, NetworkUpgradeActivations, RawTransactionBytes, ShieldedProtocol,
    StandardFee, SubtreeRootArtifact, SubtreeRootIndex, SubtreeRootRange,
    TransactionBroadcastOutcome, TransactionId, TransparentAddressBalance,
    TransparentAddressTxIndexArtifact, TransparentInputKind, TransparentLock, TransparentLockHash,
    TransparentMempoolOutput, TransparentMempoolSpend, TransparentOutPoint,
    TransparentOutpointSpendStatus, TransparentUnspentOutput, TreeStateArtifact, TxStatus,
    UpstreamHeights, VisibleTipPin,
};
/// The server-side wallet recipe, compiled as a doctest so its worked skeleton
/// cannot drift from the real `connect` and stream API.
#[cfg(feature = "remote")]
#[allow(
    clippy::doc_markdown,
    reason = "Reader-facing recipe prose names product and crate identifiers without backticks by design."
)]
#[doc = include_str!("../README.md")]
mod server_side_wallet_recipe {}

pub use zinder_core::wire::TransparentAddressError;
pub use zinder_proto::{BOUNDED_RANGE_MAX_BLOCKS, MAX_HISTORY_PROOF_LEAVES};
