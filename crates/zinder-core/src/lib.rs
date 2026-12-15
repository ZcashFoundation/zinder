//! Core Zinder domain values shared across storage and service boundaries.
//!
//! This crate intentionally owns chain vocabulary such as [`ChainEpoch`],
//! [`BlockHeaderArtifact`], and [`CompactBlock`] without depending on a
//! storage engine, node client, or wallet protocol crate.

#[cfg(not(any(target_pointer_width = "32", target_pointer_width = "64")))]
compile_error!("Zinder supports only 32-bit and 64-bit pointer-width targets.");

pub mod artifact_family;
mod block_artifact;
mod block_header;
mod block_id;
mod canonical_block_facts;
mod canonical_block_replay;
mod canonical_history;
mod chain_epoch;
mod chain_freshness;
mod chain_value_pools;
#[cfg(feature = "commitment-tree-codec")]
mod commitment_tree_codec;
#[cfg(feature = "commitment-tree-frontier")]
mod commitment_tree_frontier;
mod compact_scan;
mod data_coverage;
mod displaced_block;
pub mod explorer_reasons;
pub mod explorer_search;
pub mod history;
mod lthash16;
mod mempool;
mod network_upgrade_activations;
mod spent_output;
mod subtree_root;
mod transaction;
mod transaction_fee;
mod transaction_public_facts;
mod transparent_address_balance;
mod transparent_address_tx_index;
mod transparent_output;
mod tree_state;
mod utxo_set_commitment;
mod wallet_scan;
pub mod wire;

pub use lthash16::{LTHASH16_EXPANSION_LEN, expand_lthash16_element};
pub use utxo_set_commitment::{
    TransparentUtxoSetCommitment, UTXO_SET_COMMITMENT_DIGEST_LEN, UTXO_SET_COMMITMENT_LEN,
    UtxoSetCommitmentScheme, UtxoSetCommitmentSchemeMismatch,
};

pub use block_artifact::{
    BlockBlobArtifact, BlockHeaderArtifact, BlockTransactionIndexArtifact, CompactBlock,
    CompactBlockError, CompactBlockParts, CompactChainMetadata, CompactTransaction,
};
pub use block_header::BlockHeader;
pub use block_id::{BlockId, BlockSelector};
pub use canonical_block_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigest, CanonicalBlockFactsDigestVersion,
    CanonicalBlockFactsReferenceEncoding, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
    CanonicalBlockFactsSequenceLengthOverflow, CanonicalTransactionFacts, SerializedBytesDigest,
    UnsupportedCanonicalBlockFactsDigestVersion,
    UnsupportedCanonicalBlockFactsSequenceDigestVersion,
};
pub use canonical_block_replay::{
    CANONICAL_CONTRACT_IDENTITY, CanonicalBlockReplayDecodeError, CanonicalBlockReplayEncodeError,
    CanonicalBlockReplayEnvelope, CanonicalBlockReplayFormatVersion, CanonicalReplayContract,
    UnsupportedCanonicalBlockReplayFormatVersion, ValidatedCanonicalBlockReplay,
    decode_canonical_block_replay, encode_canonical_block_replay,
};
pub use canonical_history::{CanonicalHistoryBounds, CanonicalHistoryBoundsError};
pub use chain_epoch::{
    ArtifactSchemaVersion, BlockHash, BlockHeight, BlockHeightRange, BlockHeightRangeIter,
    ChainEpoch, ChainEpochId, ChainEpochPin, ChainTipMetadata, Network, UnixTimestampMillis,
};
pub use chain_freshness::{
    ChainFreshness, ChainFreshnessState, DEFAULT_CHAIN_FRESHNESS_MAX_AGE, UpstreamHeights,
};
pub use chain_value_pools::{
    BlockValuePoolBalances, ChainValuePool, ChainValuePools, ChainValuePoolsAtTip, ValuePoolBalance,
};
#[cfg(feature = "commitment-tree-codec")]
pub use commitment_tree_codec::{
    BatchAppendBlocksOutcome, BatchAppendedBlock, BatchPoolAppendDurations,
    BlockCommitmentBatchInput, CommitmentTreeAccumulator, CommitmentTreeAccumulatorError,
    CommitmentTreeCheckpoint, CommitmentTreeFrontiers, CommitmentTreeFrontiersError,
    CommitmentTreeSnapshot,
};
#[cfg(feature = "commitment-tree-frontier")]
pub use commitment_tree_frontier::{
    CommitmentTreeFrontier, CommitmentTreeFrontierValidationError,
    MAX_COMMITMENT_TREE_FRONTIER_FINAL_STATE_BYTES,
};
pub use compact_scan::{CompactBlockNullifiers, CompactPool, CompactTransactionNullifiers};
pub use data_coverage::{ChainCoverage, ChainCoverageError, DataClass, HistoryRetention};
pub use displaced_block::{
    DisplacedBlock, DisplacedBlockArchiveCoverage, DisplacedRootArchiveCoverage,
    DisplacedRootCandidate,
};
pub use mempool::{
    DecodedMempoolTransaction, MempoolEntry, MempoolEntryBuildError, MempoolEntryParts,
    MempoolEvictionReason, MempoolObservation, MempoolTransactionData, TransparentMempoolOutput,
    TransparentMempoolSpend,
};
pub use network_upgrade_activations::{
    ConsensusBranchId, NetworkUpgradeActivation, NetworkUpgradeActivations,
    NetworkUpgradeActivationsError, NetworkUpgradeActivationsFingerprint,
    NetworkUpgradeActivationsFingerprintVersion,
    UnsupportedNetworkUpgradeActivationsFingerprintVersion,
};
pub use spent_output::{
    BlockSpentOutputValues, BlockSpentOutputs, BlockSpentOutputsWithinBudget, HashedSpentOutput,
    ResolvedBlockFacts, ResolvedTransactionFacts, SpentOutput, SpentOutputAlignmentError,
    SpentOutputWithinBudget, block_spent_outpoints,
};
pub use subtree_root::{
    CompletedSubtreeRoot, MAX_SUBTREE_ROOTS_PER_REQUEST, SUBTREE_LEAF_COUNT, ShieldedProtocol,
    SubtreeRootArtifact, SubtreeRootHash, SubtreeRootIndex, SubtreeRootRange, SubtreeRootRangeIter,
};
pub use transaction::{
    AuthDigest, BroadcastAccepted, BroadcastDuplicate, BroadcastInvalidEncoding, BroadcastQueued,
    BroadcastRejected, BroadcastRejectionReason, BroadcastUnknown, LockboxDeposit,
    MAX_RAW_TRANSACTION_BYTES, MinedTransaction, MinedTransactionChainContext, RawTransactionBytes,
    StandardFee, TransactionBlobArtifact, TransactionBroadcastOutcome, TransactionFactsArtifact,
    TransactionId, TransactionIntrinsicValueBalances, TransactionIntrinsicValueBalancesArtifact,
    TransactionLocation, TxStatus,
};
pub use transaction_fee::{
    ActionCountingError, CanonicalFeeFacts, PendingTransactionFee, TransactionFeeBasis,
    TransactionFeeError, TransactionValuePool, ZIP317_GRACE_ACTIONS,
    ZIP317_MARGINAL_FEE_BEFORE_REDUCTION_ZAT, ZIP317_MARGINAL_FEE_FROM_REDUCTION_ZAT,
    transaction_fee_zat, zip317_conventional_fee_zat, zip317_fee_for_logical_actions_zat,
    zip317_marginal_fee_zat,
};
pub use transaction_public_facts::{
    ActionCountingRule, LockTime, PrivacyShape, TransactionComponentCounts, TransactionPublicFacts,
    TransactionVersion, UnsupportedSection, Wtxid, ZIP317_REVISION_3_UPGRADE_NAME,
    classify_privacy_shape,
};
pub use transparent_address_balance::{
    MAX_TRANSPARENT_ADDRESSES_PER_BATCH, TransparentAddressBalance,
};
pub use transparent_address_tx_index::TransparentAddressTxIndexArtifact;
pub use transparent_output::{
    MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST, PostQuantumOutput, PostQuantumTransparentFacts,
    TransparentInputFact, TransparentInputKind, TransparentInputKindMismatch, TransparentLock,
    TransparentLockHash, TransparentOutPoint, TransparentOutpointSpendStatus,
    TransparentOutputFact, TransparentSpendEntry, TransparentSpendFact, TransparentUnspentOutput,
};
pub use tree_state::{BlockFinalNoteCommitmentRoots, FinalNoteCommitmentRoot, TreeStateArtifact};
pub use wallet_scan::{
    CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction, CompactTransactionData,
    CompactTransparentInput, CompactTransparentOutput,
};
