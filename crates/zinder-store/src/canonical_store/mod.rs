//! Canonical storage contract.
//!
//! This module owns the exact `RocksDB` layout for the production canonical
//! canonical data plane. It deliberately exposes no generic database adapter
//! and no compatibility decoder for earlier Zinder stores.

mod activation_schedule;
mod admission_timing;
mod block_load;
mod block_replay;
mod builder;
mod construction_manifest;
mod control;
mod displaced_archive;
pub mod edge_snapshot;
mod encoded_compact_range;
mod event_lifecycle;
#[cfg(test)]
mod event_lifecycle_tests;
mod light_client_proof_rows;
#[cfg(test)]
mod light_client_proof_tests;
mod live_commit;
mod live_replacement;
#[cfg(test)]
mod live_replacement_tests;
pub(crate) mod live_tail;
mod live_tail_cache;
#[cfg(test)]
mod live_tail_cache_seal_tests;
mod mempool_lifecycle;
#[cfg(test)]
mod mempool_lifecycle_tests;
#[cfg(test)]
mod note_commitment_trees_tests;
mod publication;
mod reader;
mod replay_tail;
mod rocksdb;
mod schema_probe;
// The probe observes a `RocksDB` directory only where Unix file identity
// exists, so its behavior suite runs there, and the refusal elsewhere.
#[cfg(all(test, unix))]
mod schema_init_tests;
mod schema_open;
#[cfg(all(test, unix))]
mod schema_open_tests;
#[cfg(all(test, not(unix)))]
#[expect(
    clippy::disallowed_methods,
    reason = "probe behavior tests call the raw probe and inventory on throwaway stores they create"
)]
mod schema_probe_non_unix_tests;
#[cfg(all(test, unix))]
#[expect(
    clippy::disallowed_methods,
    reason = "probe behavior tests call the raw probe and inventory on throwaway stores they create"
)]
mod schema_probe_tests;
mod secondary;
#[cfg(test)]
mod secondary_tests;
mod served_tree_state;
mod settled_prefix;
pub(crate) mod settled_segments;
#[cfg(test)]
mod spent_output_record_tests;
mod spent_outputs;
#[cfg(test)]
mod stored_checkpoint_check_tests;
mod stored_set;
#[cfg(test)]
mod stored_set_tests;
#[cfg(test)]
mod stored_tree_state_roots_tests;
mod subtree_load;
#[cfg(test)]
mod transaction_read_tests;
mod tree_state_densification;
#[cfg(test)]
mod tree_state_densification_tests;
mod tree_state_replay;
#[cfg(test)]
mod tree_state_replay_tests;
mod tree_state_verification;
#[cfg(test)]
mod tree_state_verification_tests;
mod wallet_events;

use std::{io, num::NonZeroU32, path::PathBuf};

use sha2::{Digest as _, Sha256};
use thiserror::Error;
use zinder_core::{
    ArtifactSchemaVersion, BlockHeight, BlockId, CANONICAL_CONTRACT_IDENTITY,
    CanonicalBlockFactsDigestVersion, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestVersion, CanonicalBlockReplayFormatVersion,
    CanonicalReplayContract, ChainEpochId, CommitmentTreeCheckpoint, CommitmentTreeFrontiers,
    MAX_COMMITMENT_TREE_FRONTIER_FINAL_STATE_BYTES, NetworkUpgradeActivations,
    NetworkUpgradeActivationsFingerprint, NetworkUpgradeActivationsFingerprintVersion,
    ShieldedProtocol,
};

use crate::RawBlobRetention;
use crate::rocksdb_schema_probe::{is_transient_path_failure, is_transient_rocksdb_status};

#[cfg(test)]
use zinder_testkit::process_crash::crash_point;

#[cfg(not(test))]
const fn crash_point(_name: &str) {}

pub use activation_schedule::{CanonicalActivationSchedule, InadmissibleActivationSchedule};
pub use stored_set::{CanonicalStoreRequirements, CanonicalStoredData, CanonicalStoredSet};

pub use block_load::ConstructionTreeStateCheckpointPolicy;
pub use block_load::{CanonicalBlockLoadEvidence, CanonicalBuildBlock};
pub use block_replay::{
    CanonicalReplayRangeScan, CanonicalReplayScan, CanonicalReplaySliceScan,
    CanonicalReplaySliceSource, MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS,
    ObservedCanonicalReplaySequence,
};
pub use builder::RocksDbCanonicalBuilder;
pub use construction_manifest::{
    CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION, CanonicalConstructionManifestBinding,
};
pub use displaced_archive::{
    ArchivedDisplacedBlockSummary, DisplacedBlockCursor, DisplacedBlockSummaryPage,
    DisplacedFinalRootPage, DisplacedRootCursor,
};
pub use encoded_compact_range::{
    EncodedCompactBlockLink, EncodedCompactBlockOutput, EncodedCompactBlockPayload,
    EncodedCompactBlockRange, EncodedCompactBlockRangeRequest,
};
pub use event_lifecycle::{
    CanonicalEventCursor, CanonicalEventHeadSubscription, CanonicalEventHistoryRequest,
    CanonicalEventKind, CanonicalEventRetentionReport, CanonicalEventRetentionStepBudget,
    CanonicalEventRetentionStepOutcome, CanonicalEventRetentionStepStop, CanonicalRetainedEvent,
    DEFAULT_CANONICAL_EVENT_RETENTION_MAX_DELETED_EVENTS,
    DEFAULT_CANONICAL_EVENT_RETENTION_MAX_INSPECTED_EVENTS, ProjectionBuildAnchor,
    ProjectionBuildLease, ProjectionBuildLeaseId,
};
pub use live_commit::{CanonicalAppendAnchor, CanonicalEventFence, CanonicalLiveAppend};
pub use live_replacement::{CanonicalLiveReplacement, CanonicalReplacementBlock};
pub use mempool_lifecycle::{
    CanonicalMempoolEventStreamStart, CanonicalMempoolSnapshotStart, MempoolEventHeadSubscription,
    MempoolEventReadCounts,
};
pub use publication::{
    CanonicalBaselinePublication, PreparedCanonicalBaselinePublication,
    ValidatedRocksDbCanonicalBuild,
};
pub use reader::{HeightOrder, LocatedTransactionBlob};
pub use rocksdb::RocksDbCanonicalStore;
pub use rocksdb::{
    CanonicalOwnerCheckpointAdmission, CanonicalOwnerCheckpointEvidence, CanonicalReadyStoreSummary,
};
pub use schema_probe::CanonicalSchemaInventory;
pub use secondary::{CanonicalSecondaryCatchupOutcome, RocksDbCanonicalSecondary};
pub use served_tree_state::ServedTreeState;
pub use settled_segments::DEFAULT_SETTLED_SEGMENT_BLOCKS;
pub use spent_outputs::{
    DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS, DEFAULT_SPENT_OUTPUT_RUN_MAX_BYTES,
    EncodedSpentOutputRecord, MAX_SPENT_OUTPUT_RUN_BLOCKS, SPENT_OUTPUT_READ_BATCH_BLOCKS,
    SpentOutputBlockVisitor, SpentOutputCommit, SpentOutputRecordRow, SpentOutputResolutionCounts,
    SpentOutputResolver, SpentOutputRun, SpentOutputSource, next_spent_output_run_range,
    spent_output_run_start,
};
pub use subtree_load::{
    CanonicalBuildSubtreeRoot, CanonicalSubtreeRootLoadCoverage, CanonicalSubtreeRootLoadEvidence,
};
pub use tree_state_densification::{
    DensifiedTreeStateStride, MAX_TREE_STATE_STRIDE_SCAN_READS, TreeStateCheckpointSelection,
    TreeStateStride, TreeStateStrideCommit, TreeStateStrideScan,
};
pub use tree_state_replay::{TreeStateLookup, TreeStateReplay, TreeStateReplayOutcome};
pub use tree_state_verification::{
    CanonicalCheckpointBlock, CanonicalStoreDamage, CanonicalStoreDamageSite,
    RocksDbTreeStateVerifier, StoredCheckpointFrontier, StoredTreeStateCheckpoint,
    TreeStateCheckpointMismatch, TreeStateCheckpointMismatchKind,
    TreeStateCheckpointRowVerification, TreeStateCheckpointVerification,
    TreeStateVerificationError, verify_stored_tree_state_checkpoint,
};

/// Exact persisted identity of the clean canonical store.
pub const CANONICAL_STORE_IDENTITY: &str = "canonical";
/// Exact physical schema accepted by this canonical store implementation.
///
/// The schema binds the initial activation schedule, effective reorg window,
/// and construction manifest in the control record, persisting settled history
/// in external segment files (`settled_segment_index`) and unsealed tail blocks
/// in `live_tail_block` and `live_tail_raw_block`. Schema 4 adopts replay
/// format version 3 and block facts digest version 3 to persist and authenticate
/// version 7 ZIP 233 NSM removal amounts (`zip233_amount_zat`), which schema 3
/// readers cannot decode. Schema 5 adds the `block_spent_outputs` family,
/// which records the outputs each block's inputs spend. Schema 6 requires
/// fee facts in the live tail and settled supplements,
/// replay format 4, and block facts digest version 4. Schema 7 bumps
/// replay format version to 5, block facts digest version to 5, supplement
/// Tag 2 to v2, and live tail records to v2 for disjoint legacy/PQ transparent
/// input byte counts (`ZIP 317 Revision 3`). Schema 8 bumps supplement Tag 1 to
/// v2 (adding `ROW_FLAG_HAS_PQ_TRANSPARENT = 0x08`) and live tail records to v3
/// (adding `LIVE_TAIL_FLAG_HAS_PQ_TRANSPARENT = 1 << 3`) for compact
/// post-quantum transparent inputs and outputs. Schema 9 adds the `light_client_proof`
/// family and records proof retention in the control record and construction
/// manifest.
pub const CANONICAL_STORE_SCHEMA_VERSION: u16 = 9;

// Independent compile-time pin binding `RocksDB`'s physical schema version
// to the canonical replay contract versions it can hold.
const _: () = {
    assert!(CANONICAL_STORE_SCHEMA_VERSION == 9);
    assert!(CanonicalBlockReplayFormatVersion::CURRENT.value() == 5);
    assert!(CanonicalBlockFactsDigestVersion::CURRENT.value() == 5);
    assert!(CanonicalBlockFactsSequenceDigestVersion::CURRENT.value() == 1);
};
/// Durable artifact schema version written by this binary.
///
/// The current artifact contract includes structured compact blocks and shared
/// structured scan data for mined and mempool transactions, in addition to
/// complete semantic replay envelopes and projection facts.
/// Hash-shaped protobuf fields use RPC byte order as defined by
/// [ADR-0002](../../../docs/adrs/0002-serialization-and-byte-order.md).
pub const CURRENT_ARTIFACT_SCHEMA_VERSION: ArtifactSchemaVersion = ArtifactSchemaVersion::new(1);
/// Global block-height cadence for typed commitment-tree checkpoints.
///
/// A checkpoint at least every 100 blocks keeps wallet rewind anchors within the
/// standard scan-recovery window regardless of canonical loader batch boundaries.
pub const TREE_STATE_CHECKPOINT_STRIDE: u32 = 100;

/// Default canonical reorg window in blocks.
///
/// Zebra and Zakura finalize a block only once their best non-finalized chain
/// grows past 1000 blocks (`MAX_BLOCK_REORG_HEIGHT`), so this window covers
/// every reorg either node can present.
pub const DEFAULT_REORG_WINDOW_BLOCKS: u32 = 1_000;

const REQUIRED_CANONICAL_NETWORK_UPGRADES: [&str; 5] =
    ["Overwinter", "Sapling", "Blossom", "Heartwood", "Canopy"];

/// Maximum canonical replacement depth for one canonical store.
///
/// The construction policy is immutable store identity. The canonical writer
/// may later admit a larger window in place; it never lowers one. Ordering
/// compares window depths.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct CanonicalReorgPolicy {
    reorg_window_blocks: NonZeroU32,
}

impl CanonicalReorgPolicy {
    /// Validates an exact nonzero canonical replacement depth.
    pub const fn new(reorg_window_blocks: u32) -> Result<Self, CanonicalStoreBuildPlanError> {
        let Some(reorg_window_blocks) = NonZeroU32::new(reorg_window_blocks) else {
            return Err(CanonicalStoreBuildPlanError::ZeroReorgWindowBlocks);
        };
        Ok(Self {
            reorg_window_blocks,
        })
    }

    /// Returns the maximum supported replacement depth in blocks.
    #[must_use]
    pub const fn reorg_window_blocks(self) -> u32 {
        self.reorg_window_blocks.get()
    }
}

/// Fixed source-chain range for one fresh canonical construction.
///
/// The predecessor anchors the first retained block even for complete history,
/// where it is the network's height-zero block. The fixed tip prevents an
/// exhausted or failed source stream from publishing a contiguous prefix as a
/// complete build.
///
/// The builder applies the tree-state checkpoint policy to this range and
/// records the selection in the construction manifest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CanonicalStoreBuildPlan {
    light_client_proofs: bool,
    network: zinder_core::Network,
    network_upgrade_activations_fingerprint: NetworkUpgradeActivationsFingerprint,
    raw_blob_retention: RawBlobRetention,
    reorg_policy: CanonicalReorgPolicy,
    history_bounds: zinder_core::CanonicalHistoryBounds,
    history_predecessor: CommitmentTreeCheckpoint,
    build_tip: BlockId,
}

impl CanonicalStoreBuildPlan {
    /// Builds a plan retaining every non-genesis block through `build_tip`.
    pub fn complete(
        network_upgrade_activations: &NetworkUpgradeActivations,
        genesis_block_time_seconds: u32,
        build_tip: BlockId,
        raw_blob_retention: RawBlobRetention,
        reorg_policy: CanonicalReorgPolicy,
    ) -> Result<Self, CanonicalStoreBuildPlanError> {
        validate_required_network_upgrades(network_upgrade_activations)?;
        let network = network_upgrade_activations.network();
        Self {
            light_client_proofs: false,
            network,
            network_upgrade_activations_fingerprint: network_upgrade_activations
                .fingerprint(NetworkUpgradeActivationsFingerprintVersion::V1),
            raw_blob_retention,
            reorg_policy,
            history_bounds: zinder_core::CanonicalHistoryBounds::complete(),
            history_predecessor: CommitmentTreeCheckpoint::new(
                BlockId::new(BlockHeight::new(0), network.genesis_hash()),
                genesis_block_time_seconds,
                CommitmentTreeFrontiers::default(),
            ),
            build_tip,
        }
        .validate()
    }

    /// Builds a plan retaining blocks immediately after `checkpoint` through `build_tip`.
    pub fn checkpointed(
        network_upgrade_activations: &NetworkUpgradeActivations,
        checkpoint: CommitmentTreeCheckpoint,
        build_tip: BlockId,
        raw_blob_retention: RawBlobRetention,
        reorg_policy: CanonicalReorgPolicy,
    ) -> Result<Self, CanonicalStoreBuildPlanError> {
        validate_required_network_upgrades(network_upgrade_activations)?;
        if checkpoint.block_id.height.value() == 0 {
            return Err(CanonicalStoreBuildPlanError::CheckpointAtGenesis);
        }
        let history_bounds = zinder_core::CanonicalHistoryBounds::checkpointed(checkpoint.block_id)
            .map_err(|_| CanonicalStoreBuildPlanError::CheckpointHasNoSuccessor)?;
        validate_checkpoint_frontier_presence(
            network_upgrade_activations,
            checkpoint.block_id,
            &checkpoint.frontiers,
        )?;
        Self {
            light_client_proofs: false,
            network: network_upgrade_activations.network(),
            network_upgrade_activations_fingerprint: network_upgrade_activations
                .fingerprint(NetworkUpgradeActivationsFingerprintVersion::V1),
            raw_blob_retention,
            reorg_policy,
            history_bounds,
            history_predecessor: checkpoint,
            build_tip,
        }
        .validate()
    }

    /// Selects whether to retain consensus headers and ZIP 221 history proofs.
    ///
    /// # Errors
    ///
    /// A note-tree checkpoint cannot seed the history trees of earlier upgrades.
    pub fn with_light_client_proofs(
        mut self,
        enabled: bool,
    ) -> Result<Self, CanonicalStoreBuildPlanError> {
        self.light_client_proofs = enabled;
        self.validate()
    }

    /// Returns the proof retention contract selected at construction.
    #[must_use]
    pub const fn light_client_proofs(&self) -> bool {
        self.light_client_proofs
    }

    pub(super) fn validate(self) -> Result<Self, CanonicalStoreBuildPlanError> {
        if self.light_client_proofs && self.history_bounds.preceding_checkpoint().is_some() {
            return Err(CanonicalStoreBuildPlanError::ProofsRequireCompleteHistory);
        }
        match self.history_bounds.preceding_checkpoint() {
            None if self.history_predecessor.block_id
                != BlockId::new(BlockHeight::new(0), self.network.genesis_hash()) =>
            {
                return Err(CanonicalStoreBuildPlanError::InvalidHistoryPredecessor);
            }
            Some(checkpoint) if self.history_predecessor.block_id != checkpoint => {
                return Err(CanonicalStoreBuildPlanError::InvalidHistoryPredecessor);
            }
            Some(checkpoint) if checkpoint.height.value() == 0 => {
                return Err(CanonicalStoreBuildPlanError::CheckpointAtGenesis);
            }
            None | Some(_) => {}
        }
        if self.history_bounds.preceding_checkpoint().is_none()
            && self.history_predecessor.frontiers != CommitmentTreeFrontiers::default()
        {
            return Err(CanonicalStoreBuildPlanError::CompleteHistoryHasFrontiers);
        }
        for protocol in [
            ShieldedProtocol::Sapling,
            ShieldedProtocol::Orchard,
            ShieldedProtocol::Ironwood,
        ] {
            if let Some(frontier) = self.history_predecessor.frontiers.get(protocol)
                && frontier.final_state_bytes().len()
                    > MAX_COMMITMENT_TREE_FRONTIER_FINAL_STATE_BYTES
            {
                return Err(CanonicalStoreBuildPlanError::PredecessorFrontierTooLarge {
                    protocol,
                    encoded_bytes: frontier.final_state_bytes().len(),
                });
            }
        }
        let first_available_height = self.first_retained_height();
        if self.build_tip.height.value() < first_available_height.value() {
            return Err(CanonicalStoreBuildPlanError::BuildTipPrecedesHistory {
                build_tip: self.build_tip.height.value(),
                first_available_height: first_available_height.value(),
            });
        }
        Ok(self)
    }

    /// Returns the immutable network for this build.
    #[must_use]
    pub const fn network(&self) -> zinder_core::Network {
        self.network
    }

    /// Returns the immutable node activation-table identity for this build.
    #[must_use]
    pub const fn network_upgrade_activations_fingerprint(
        &self,
    ) -> NetworkUpgradeActivationsFingerprint {
        self.network_upgrade_activations_fingerprint
    }

    /// Returns the immutable raw-blob retention contract.
    #[must_use]
    pub const fn raw_blob_retention(&self) -> RawBlobRetention {
        self.raw_blob_retention
    }

    /// Returns the immutable canonical replacement policy.
    #[must_use]
    pub const fn reorg_policy(&self) -> CanonicalReorgPolicy {
        self.reorg_policy
    }

    /// Returns the durable boundary of intentionally retained history.
    #[must_use]
    pub const fn history_bounds(&self) -> zinder_core::CanonicalHistoryBounds {
        self.history_bounds
    }

    /// Returns the typed checkpoint immediately preceding retained history.
    #[must_use]
    pub const fn history_predecessor(&self) -> &CommitmentTreeCheckpoint {
        &self.history_predecessor
    }

    /// Returns a 32-byte digest covering the full admitted predecessor
    /// checkpoint (block identity, timestamp, and every shielded seed frontier).
    #[must_use]
    pub fn history_predecessor_digest(&self) -> [u8; 32] {
        let checkpoint = &self.history_predecessor;
        let mut digest = Sha256::new();
        digest.update(b"zinder.canonical.history-predecessor.v1");
        digest.update(checkpoint.block_id.height.value().to_le_bytes());
        digest.update(checkpoint.block_id.hash.as_bytes());
        digest.update(checkpoint.block_time_seconds.to_le_bytes());
        for (tag, protocol) in [
            (1_u8, ShieldedProtocol::Sapling),
            (2_u8, ShieldedProtocol::Orchard),
            (3_u8, ShieldedProtocol::Ironwood),
        ] {
            digest.update([tag]);
            if let Some(frontier) = checkpoint.frontiers.get(protocol) {
                digest.update([1]);
                digest.update(frontier.tree_size().to_le_bytes());
                digest.update(frontier.final_root().as_bytes());
                digest.update(
                    u64::try_from(frontier.final_state_bytes().len())
                        .unwrap_or(u64::MAX)
                        .to_le_bytes(),
                );
                digest.update(frontier.final_state_bytes());
            } else {
                digest.update([0]);
            }
        }
        digest.finalize().into()
    }

    /// Returns the exact source tip this build must reach.
    #[must_use]
    pub const fn build_tip(&self) -> BlockId {
        self.build_tip
    }
}

/// Invalid source-chain range for canonical construction.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum CanonicalStoreBuildPlanError {
    /// History proofs need the complete chain of upgrades from Heartwood.
    #[error("light-client proofs require complete history, remove the starting checkpoint")]
    ProofsRequireCompleteHistory,
    /// Canonical replacement must retain at least one displaced block.
    #[error("canonical build reorg window must be greater than zero")]
    ZeroReorgWindowBlocks,
    /// READY control has no admitted schedule binding.
    #[error("READY control requires an activation schedule binding")]
    MissingActivationScheduleBinding,
    /// A persisted reorg-policy revision must raise the construction window.
    #[error(
        "reorg policy revision {revised_window_blocks} does not raise the construction window {construction_window_blocks}"
    )]
    ReorgPolicyRevisionNotRaised {
        /// Immutable construction window.
        construction_window_blocks: u32,
        /// Rejected revised window.
        revised_window_blocks: u32,
    },
    /// The node activation table cannot interpret the universal v3-v4 history baseline.
    #[error("canonical build activation table is missing required network upgrade {name}")]
    MissingRequiredNetworkUpgrade {
        /// Exact node-advertised upgrade name required by v1.
        name: &'static str,
    },
    /// The checkpoint cannot have retained history after it.
    #[error("canonical build checkpoint has no successor height")]
    CheckpointHasNoSuccessor,
    /// Height zero has complete-history semantics and cannot be a checkpoint.
    #[error("canonical build checkpoint cannot be the height-zero genesis block")]
    CheckpointAtGenesis,
    /// The predecessor does not match the selected complete or checkpointed history.
    #[error("canonical build history predecessor does not match its history bounds")]
    InvalidHistoryPredecessor,
    /// A complete build must start before every shielded-pool frontier.
    #[error("complete history predecessor commitment-tree frontiers must all be absent")]
    CompleteHistoryHasFrontiers,
    /// One predecessor frontier exceeds the exact canonical store-control bound.
    #[error(
        "canonical build {protocol:?} predecessor frontier is {encoded_bytes} bytes; maximum is 1090"
    )]
    PredecessorFrontierTooLarge {
        /// Shielded pool whose frontier exceeded the bound.
        protocol: ShieldedProtocol,
        /// Observed canonical `finalState` byte length.
        encoded_bytes: usize,
    },
    /// Checkpoint frontier presence disagrees with the source activation table.
    #[error(
        "canonical build {protocol:?} predecessor frontier presence at height {checkpoint_height} does not match the network upgrade activations"
    )]
    PredecessorFrontierActivationMismatch {
        /// Shielded pool whose presence was inconsistent.
        protocol: ShieldedProtocol,
        /// Checkpoint height used for activation admission.
        checkpoint_height: u32,
    },
    /// The target tip is below the first retained height.
    #[error(
        "canonical build tip {build_tip} precedes first available height {first_available_height}"
    )]
    BuildTipPrecedesHistory {
        /// Invalid target height.
        build_tip: u32,
        /// First retained height required by the history bounds.
        first_available_height: u32,
    },
}

fn validate_required_network_upgrades(
    network_upgrade_activations: &NetworkUpgradeActivations,
) -> Result<(), CanonicalStoreBuildPlanError> {
    for name in REQUIRED_CANONICAL_NETWORK_UPGRADES {
        if network_upgrade_activations
            .activation_height_by_name(name)
            .is_none()
        {
            return Err(CanonicalStoreBuildPlanError::MissingRequiredNetworkUpgrade { name });
        }
    }
    Ok(())
}

fn validate_checkpoint_frontier_presence(
    network_upgrade_activations: &NetworkUpgradeActivations,
    checkpoint: BlockId,
    frontiers: &CommitmentTreeFrontiers,
) -> Result<(), CanonicalStoreBuildPlanError> {
    frontier_presence_mismatch(network_upgrade_activations, checkpoint.height, frontiers).map_or(
        Ok(()),
        |mismatch| {
            Err(
                CanonicalStoreBuildPlanError::PredecessorFrontierActivationMismatch {
                    protocol: mismatch.protocol,
                    checkpoint_height: checkpoint.height.value(),
                },
            )
        },
    )
}

/// A pool whose frontier presence in a checkpoint disagrees with its
/// activation at the checkpoint's height.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct FrontierPresenceMismatch {
    /// The pool that disagrees.
    pub(super) protocol: ShieldedProtocol,
    /// Whether the checkpoint carries a frontier for it.
    pub(super) frontier_present: bool,
}

impl FrontierPresenceMismatch {
    /// Describes the mismatch for an error or log reason.
    pub(super) fn describe(self) -> String {
        if self.frontier_present {
            format!(
                "carries a frontier for the {:?} pool before it activates",
                self.protocol
            )
        } else {
            format!(
                "has no frontier for the {:?} pool although it is active",
                self.protocol
            )
        }
    }
}

/// Returns the first pool whose frontier presence disagrees with its
/// activation at `height`.
///
/// An active pool carries a frontier even while its tree is empty, and an
/// inactive pool carries none. Tree sizes cannot show the difference, because
/// an omitted pool and an empty one both have size zero.
pub(super) fn frontier_presence_mismatch(
    network_upgrade_activations: &NetworkUpgradeActivations,
    height: BlockHeight,
    frontiers: &CommitmentTreeFrontiers,
) -> Option<FrontierPresenceMismatch> {
    pool_presence_mismatch(network_upgrade_activations, height, |protocol| {
        frontiers.get(protocol).is_some()
    })
}

/// Returns the first pool whose presence reported by `is_present` disagrees
/// with its activation at `height`.
pub(super) fn pool_presence_mismatch(
    network_upgrade_activations: &NetworkUpgradeActivations,
    height: BlockHeight,
    is_present: impl Fn(ShieldedProtocol) -> bool,
) -> Option<FrontierPresenceMismatch> {
    [
        ShieldedProtocol::Sapling,
        ShieldedProtocol::Orchard,
        ShieldedProtocol::Ironwood,
    ]
    .into_iter()
    .find_map(|protocol| {
        let is_active = network_upgrade_activations
            .activation_height_by_name(protocol.activation_upgrade_name())
            .is_some_and(|activation_height| activation_height <= height);
        let frontier_present = is_present(protocol);
        (frontier_present != is_active).then_some(FrontierPresenceMismatch {
            protocol,
            frontier_present,
        })
    })
}

/// Failure while streaming source facts into a fresh canonical build.
#[derive(Debug, Error)]
pub enum CanonicalStoreBuildError<SourceError> {
    /// Upstream fetch or canonical preparation failed before ingestion.
    #[error("canonical source stream failed")]
    Source {
        /// Concrete upstream failure preserved for diagnosis.
        #[source]
        source: SourceError,
    },
    /// Canonical storage construction failed.
    #[error(transparent)]
    Store(#[from] CanonicalStoreError),
}

/// Durable construction state of a canonical store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(
    clippy::large_enum_variant,
    reason = "READY carries fixed-size admission evidence by value so store-control decoding remains allocation-free and the evidence can be copied atomically with its fence"
)]
pub enum CanonicalStoreBuildState {
    /// Data families are inactive and may still be under construction.
    Building,
    /// Every required family was validated and the baseline epoch is visible.
    Ready(CanonicalStoreReadyEvidence),
}

/// Authenticated canonical replay prefix through the durable settled tip.
///
/// This checkpoint is the only resumable prefix admitted by the version-1
/// store. Its count starts at the first retained block, and its logical byte
/// total counts replay-envelope values only.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CanonicalSequenceCheckpoint {
    through: BlockId,
    retained_block_count: u64,
    sequence_digest: CanonicalBlockFactsSequenceDigest,
    logical_replay_bytes: u64,
}

impl CanonicalSequenceCheckpoint {
    pub(super) const fn from_admitted_parts(
        through: BlockId,
        retained_block_count: u64,
        sequence_digest: CanonicalBlockFactsSequenceDigest,
        logical_replay_bytes: u64,
    ) -> Self {
        Self {
            through,
            retained_block_count,
            sequence_digest,
            logical_replay_bytes,
        }
    }

    /// Returns the last retained block authenticated by this prefix.
    #[must_use]
    pub const fn through(self) -> BlockId {
        self.through
    }

    /// Returns the retained block count from the first stored block through `through`.
    #[must_use]
    pub const fn retained_block_count(self) -> u64 {
        self.retained_block_count
    }

    /// Returns the typed ordered digest through `through`.
    #[must_use]
    pub const fn sequence_digest(self) -> CanonicalBlockFactsSequenceDigest {
        self.sequence_digest
    }

    /// Returns cumulative replay-envelope value bytes through `through`.
    #[must_use]
    pub const fn logical_replay_bytes(self) -> u64 {
        self.logical_replay_bytes
    }
}

/// Validation evidence that makes a constructed canonical store visible.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CanonicalStoreReadyEvidence {
    /// Storage schema version admitted from canonical control.
    pub schema_version: u16,
    /// First retained canonical block.
    pub first_retained_block: BlockId,
    /// Current visible canonical tip.
    pub visible_tip: BlockId,
    /// Current visible epoch identifier.
    pub visible_epoch: ChainEpochId,
    /// Latest durable chain-event sequence that produced `visible_epoch`.
    pub visible_event_sequence: u64,
    /// Number of contiguous blocks authenticated at `visible_tip`.
    pub visible_block_count: u64,
    /// Canonical block-fact digest contract.
    pub block_digest_version: CanonicalBlockFactsDigestVersion,
    /// Canonical replay-envelope contract.
    pub replay_format_version: CanonicalBlockReplayFormatVersion,
    /// Ordered sequence-digest contract.
    pub sequence_digest_version: CanonicalBlockFactsSequenceDigestVersion,
    /// Ordered digest of the complete visible fact sequence.
    pub visible_sequence_digest: [u8; 32],
    /// Total semantic replay-envelope bytes through `visible_tip`.
    pub visible_logical_replay_bytes: u64,
    /// Resumable authenticated replay prefix through the settled tip.
    pub sequence_checkpoint: CanonicalSequenceCheckpoint,
    /// Exact version of the immutable construction manifest that certified the
    /// original fresh build before its first READY transition.
    pub construction_manifest_version: u16,
    /// SHA-256 of the immutable construction manifest written before the first
    /// READY transition. This value is retained unchanged through following.
    pub construction_manifest_sha256: [u8; 32],
}

impl CanonicalStoreReadyEvidence {
    /// Returns the engine-neutral canonical replay contract attested by this
    /// store's READY evidence.
    #[must_use]
    pub const fn replay_contract(&self) -> CanonicalReplayContract {
        CanonicalReplayContract::new(
            CANONICAL_CONTRACT_IDENTITY,
            self.replay_format_version.value(),
            self.block_digest_version.value(),
            self.sequence_digest_version.value(),
        )
    }
}

/// Failure to create or admit a clean canonical store.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CanonicalStoreError {
    /// The caller cancelled a commitment-tree reconstruction.
    #[error("tree-state replay cancelled")]
    ReplayCancelled,

    /// The canonical writer has not recorded the outputs a block spends yet.
    #[error(
        "the outputs the canonical block at height {} spends are not recorded yet",
        .height.value()
    )]
    SpentOutputsNotRecorded {
        /// Height of the first requested block without a record.
        height: BlockHeight,
    },

    /// A block spends an output created below this store's retained
    /// history, so the store cannot resolve its inputs.
    #[error(
        "the block at height {} spends {outpoint:?}, which was created below the retained history",
        .height.value()
    )]
    SpentOutputBelowRetainedFloor {
        /// Height of the spending block.
        height: BlockHeight,
        /// Outpoint the store cannot resolve.
        outpoint: zinder_core::TransparentOutPoint,
    },

    /// A spent output cannot be resolved from retained canonical history.
    #[error("spent output {outpoint:?} cannot be resolved: {reason}")]
    SpentOutputUnresolved {
        /// Outpoint that did not resolve.
        outpoint: zinder_core::TransparentOutPoint,
        /// Why it did not resolve.
        reason: &'static str,
    },

    /// A recorded spent-output row failed to decode or does not fit its block.
    #[error("spent-output record at height {} is invalid: {reason}", .height.value())]
    SpentOutputRecordInvalid {
        /// Height of the row.
        height: BlockHeight,
        /// Decoding or alignment failure.
        reason: String,
    },

    /// The primary refused a run of spent-output rows.
    #[error("spent-output commit refused: {reason}")]
    SpentOutputCommitRefused {
        /// Why the run does not extend the recorded heights on this chain.
        reason: String,
    },

    /// An admitted canonical artifact failed integrity or wire verification on read.
    #[error("corrupt {family:?} artifact: {reason}")]
    ArtifactCorrupt {
        /// Corrupt artifact family.
        family: crate::ArtifactFamily,
        /// Exact integrity or wire failure reason.
        reason: String,
    },

    /// The supplied `RocksDB` resource budget violates a hard bound.
    #[error("invalid canonical store resource budget: {reason}")]
    InvalidResourceBudget {
        /// Stable validation reason.
        reason: &'static str,
    },

    /// A builder was pointed at a path that already exists, or a candidate
    /// build's directory gained an entry before its engine was created.
    #[error("canonical store builder requires a fresh path: {path:?}")]
    PathNotFresh {
        /// Existing path refused by the builder.
        path: PathBuf,
    },

    /// An owner checkpoint was pointed at a path that already exists.
    #[error("canonical owner checkpoint requires an absent target path: {path:?}")]
    CheckpointTargetExists {
        /// Existing path preserved without mutation.
        path: PathBuf,
    },

    /// The concrete `RocksDB` checkpoint operation failed.
    #[error("canonical owner checkpoint at {path:?} failed")]
    CheckpointFailed {
        /// Requested checkpoint target.
        path: PathBuf,
        /// Underlying `RocksDB` checkpoint failure.
        #[source]
        source: rust_rocksdb::Error,
    },

    /// A prior process left the deterministic canonical block staging directory.
    #[error(
        "canonical block staging path already exists and requires full build cleanup: {path:?}"
    )]
    BlockLoadStagingExists {
        /// Existing staging path preserved without repair or deletion.
        path: PathBuf,
    },

    /// A filesystem operation failed.
    #[error("canonical store path {path:?} is unavailable: {source}")]
    PathUnavailable {
        /// Path being accessed.
        path: PathBuf,
        /// Underlying filesystem failure.
        #[source]
        source: io::Error,
    },

    /// Secure cursor-authentication material could not be generated.
    #[error("canonical store cursor authentication key generation failed")]
    EntropyUnavailable {
        /// Operating-system entropy failure.
        #[source]
        source: getrandom::Error,
    },

    /// The live manifest of a `RocksDB` store changed while a read-only open
    /// read it, so the open may have joined one manifest state with logs
    /// listed after another and is not an observation.
    #[error("canonical store {path:?} changed its manifest during a read-only open")]
    ChangedDuringOpen {
        /// Store directory whose `CURRENT` or live manifest changed.
        path: PathBuf,
    },

    /// Schema admission of the store's frozen header, migration journal,
    /// network, and compatibility floor did not open it for this open's role.
    ///
    /// It is reported before any column family is listed or `store_control`
    /// decoded. [`Self::awaits_schema_admission`] tells a reader that another
    /// actor's pending work will admit it, so it stays unready and opens
    /// again. Every other disposition stops this open: a refusal names its
    /// remedy, and pending work this open does not perform, such as
    /// initializing an empty location, needs another actor or another
    /// release. Only the internal 1.x candidate admission returns it.
    #[error(
        "canonical store schema admission did not open {path:?}: {}",
        describe_disposition(disposition)
    )]
    SchemaNotAdmitted {
        /// The store whose header was assessed.
        path: PathBuf,
        /// What the shared decision told this open's role to do.
        disposition: Box<crate::schema_admission::Disposition>,
    },

    /// An existing path does not exactly match the clean canonical contract.
    #[error("canonical store admission refused for {path:?}: {reason}")]
    AdmissionRefused {
        /// Existing path that was inspected without data-family creation.
        path: PathBuf,
        /// Exact incompatibility observed during admission.
        reason: String,
    },

    /// A reader required a reorg window other than the one the store records.
    ///
    /// Only the canonical writer changes the recorded window, and it only
    /// raises it. A reader that started before the writer reopened with a
    /// larger window sees the old value until that reopen finishes.
    #[error(
        "canonical store admission refused for {path:?}: persisted reorg window {persisted_window_blocks} does not equal requested reorg window {requested_window_blocks}; configure the store's window, or restart the canonical writer with the larger window so it raises the store"
    )]
    ReorgWindowMismatch {
        /// Existing path that was inspected without data-family creation.
        path: PathBuf,
        /// Reorg window, in blocks, that the store records.
        persisted_window_blocks: u32,
        /// Reorg window, in blocks, that the reader required.
        requested_window_blocks: u32,
    },

    /// The node's activation table differs from the admitted schedule at or
    /// below the visible tip, so the writer refuses to open the store.
    ///
    /// The stored blocks were parsed under the admitted activations. A node on
    /// a chain that shares this network's genesis but activates upgrades
    /// differently, such as a test fork copied from public Testnet, is refused
    /// here and needs its own store.
    #[error(
        "canonical store admission refused for {path:?}: node activation table differs from admitted schedule revision {admitted_revision} at or below canonical tip {tip}; a chain that activates upgrades differently needs its own store",
        tip = .canonical_tip_height.value()
    )]
    NetworkUpgradeScheduleConflict {
        /// Existing path that was inspected and left unchanged.
        path: PathBuf,
        /// Schedule revision the store admitted.
        admitted_revision: u64,
        /// Visible tip height through which the tables must agree.
        canonical_tip_height: BlockHeight,
    },

    /// The admitted store lacks data or history required by a reader.
    #[error(
        "canonical store at {path:?} lacks required {kind:?} coverage (required from {required_from:?}, available from {available_from:?})"
    )]
    MissingStoredData {
        /// Canonical primary path.
        path: PathBuf,
        /// Required block data.
        kind: CanonicalStoredData,
        /// Earliest height requested, if specified.
        required_from: Option<BlockHeight>,
        /// Earliest retained height, or `None` if the data is absent.
        available_from: Option<BlockHeight>,
    },

    /// The admitted store omits completed subtree roots below its retained history.
    #[error("canonical store at {path:?} lacks the required complete subtree-root prefix")]
    IncompleteSubtreeRootPrefix {
        /// Canonical primary path.
        path: PathBuf,
    },

    /// A serving store open encountered an unpublished BUILDING store.
    #[error("canonical store is not READY: {path:?}")]
    StoreNotReady {
        /// Exact store path that remains unpublished.
        path: PathBuf,
    },

    /// A `RocksDB` operation failed after identity admission.
    #[error("canonical store RocksDB {operation} failed")]
    RocksDbOperation {
        /// Concrete operation that failed.
        operation: &'static str,
        /// Underlying `RocksDB` failure.
        #[source]
        source: rust_rocksdb::Error,
    },

    /// Canonical block replay input is empty, discontinuous, or inconsistent.
    #[error("canonical block replay sequence is invalid: {reason}")]
    BlockReplaySequenceInvalid {
        /// Exact sequence invariant that failed.
        reason: String,
    },

    /// The replay height has neither a settled segment nor a live-tail row.
    #[error("canonical block replay at height {} is absent", .height.value())]
    MissingLiveTailReplay {
        /// Height whose live-tail replay row was absent.
        height: BlockHeight,
    },

    /// A settled-prefix checkpoint was requested outside the settled range.
    #[error(
        "canonical settled prefix through height {} is unavailable: the store settles heights {} through {}",
        .height.value(),
        .first_retained_height.value(),
        .settled_tip_height.value()
    )]
    SettledPrefixUnavailable {
        /// Requested settled height.
        height: BlockHeight,
        /// First retained block height of the store.
        first_retained_height: BlockHeight,
        /// Settled tip height of the store's admitted READY fence.
        settled_tip_height: BlockHeight,
    },

    /// A persisted canonical block replay row is malformed or mis-keyed.
    #[error("canonical block replay at height {height} is invalid: {reason}")]
    BlockReplayInvalid {
        /// Height used to address the replay row.
        height: u32,
        /// Exact replay invariant that failed.
        reason: String,
    },

    /// A persisted replay key is not the exact version-1 ascending height key.
    #[error("canonical block replay key is invalid: {reason}")]
    BlockReplayKeyInvalid {
        /// Exact key-decoding failure.
        reason: String,
    },

    /// Canonical block-family input is empty, discontinuous, or inconsistent.
    #[error("canonical block sequence is invalid: {reason}")]
    BlockLoadSequenceInvalid {
        /// Exact sequence invariant that failed.
        reason: String,
    },

    /// Canonical block-family rows already exist in an unpublished store.
    #[error(
        "canonical block families are already populated in a BUILDING store; full build cleanup is required"
    )]
    BlockLoadAlreadyLoaded,

    /// Persisted replay rows differ from the prepared canonical block sequence.
    #[error("canonical block replay readback does not match the prepared version-1 block sequence")]
    BlockLoadReadbackMismatch,

    /// Densifying the tree-state checkpoints of one settled stride did not
    /// reproduce the stored history, so nothing was written for it.
    #[error(
        "tree-state stride {}..={} cannot be densified: {reason}",
        .seed_height.value(),
        .end_height.value()
    )]
    TreeStateStrideMismatch {
        /// Height of the stored checkpoint the stride replays from.
        seed_height: BlockHeight,
        /// Height of the stored cadence checkpoint that ends the stride.
        end_height: BlockHeight,
        /// Exact check that failed.
        reason: String,
    },

    /// Subtree roots were requested before the canonical block families were complete.
    #[error("canonical subtree roots require completed canonical block families")]
    CanonicalBlocksNotLoaded,

    /// Subtree roots were already loaded into this fresh build.
    #[error("canonical subtree roots are already populated; full build cleanup is required")]
    SubtreeRootLoadAlreadyLoaded,

    /// Source subtree roots do not exactly cover the selected load ranges.
    #[error("canonical subtree-root sequence is invalid: {reason}")]
    SubtreeRootSequenceInvalid {
        /// Exact source or chain-identity mismatch.
        reason: String,
    },

    /// Persisted subtree-root rows differ from the authenticated source sequence.
    #[error("canonical subtree-root readback does not match the authenticated source sequence")]
    SubtreeRootReadbackMismatch,

    /// The final source checkpoint does not authenticate the locally accumulated fixed tip.
    #[error("canonical fixed-tip source checkpoint is invalid: {reason}")]
    SourceTipCheckpointMismatch {
        /// Exact identity, time, or frontier mismatch.
        reason: String,
    },

    /// A height-keyed artifact has no row in this store.
    ///
    /// The compact-block range read raises this for a requested height above
    /// the visible tip or below the first retained block. A missing row inside
    /// that span is store damage and raises [`Self::PublicationRefused`].
    #[error(
        "canonical {} artifact at height {} is unavailable",
        .family.wire_label(),
        .height.value()
    )]
    ArtifactUnavailable {
        /// Artifact family that has no row at `height`.
        family: crate::ArtifactFamily,
        /// First requested height whose row is absent.
        height: BlockHeight,
    },

    /// A completed subtree root lies outside this store's subtree-root coverage.
    ///
    /// A store loaded with retained-range coverage holds only the roots its
    /// retained blocks complete. A root that the history predecessor's trees
    /// already completed has no row unless the build loaded a complete prefix.
    #[error(
        "canonical {protocol:?} subtree root {} precedes retained subtree-root coverage",
        .subtree_index.value()
    )]
    SubtreeRootUnavailable {
        /// Shielded protocol of the requested root.
        protocol: ShieldedProtocol,
        /// First requested index whose row is absent.
        subtree_index: zinder_core::SubtreeRootIndex,
    },

    /// A transaction lookup missed in a store whose retained history starts
    /// after a checkpoint, so the miss is not a proven absence.
    #[error(
        "canonical history starts at height {}; a transaction miss is not a proven absence",
        .first_available_height.value()
    )]
    CanonicalHistoryUnavailable {
        /// First height this store retains.
        first_available_height: BlockHeight,
    },

    /// A fresh canonical build is incomplete or changed during cold validation.
    #[error("canonical publication refused: {reason}")]
    PublicationRefused {
        /// Exact missing prerequisite or validation mismatch.
        reason: String,
    },

    /// The atomic write returned an error, so admission must determine whether it committed.
    #[error("canonical publication write outcome is unknown for {path:?}")]
    PublicationWriteOutcomeUnknown {
        /// Store path that must be reopened through normal admission.
        path: PathBuf,
        /// Underlying atomic write failure.
        #[source]
        source: rust_rocksdb::Error,
    },

    /// The atomic write committed but its immediate readback could not certify it.
    #[error(
        "canonical publication committed but immediate verification failed for {path:?}: {reason}"
    )]
    PublicationCommittedButUnverified {
        /// Store path that must be reopened through normal admission.
        path: PathBuf,
        /// Immediate verification failure.
        reason: String,
    },

    /// A READY store refused a live canonical transition before its atomic write.
    #[error("canonical live commit refused: {reason}")]
    LiveCommitRefused {
        /// Exact transition invariant that failed.
        reason: String,
    },

    /// A live atomic write returned an error, so admission must determine its outcome.
    #[error("canonical live commit write outcome is unknown for {path:?}")]
    LiveCommitWriteOutcomeUnknown {
        /// Store path that must be reopened through normal READY admission.
        path: PathBuf,
        /// Underlying atomic write failure.
        #[source]
        source: rust_rocksdb::Error,
    },

    /// A live atomic write committed but immediate exact readback could not certify it.
    #[error(
        "canonical live commit completed but immediate verification failed for {path:?}: {reason}"
    )]
    LiveCommitCompletedButUnverified {
        /// Store path that must be reopened through normal READY admission.
        path: PathBuf,
        /// Immediate verification failure.
        reason: String,
    },

    /// A canonical displaced-fact archive key, value, link, or event fence is invalid.
    #[error("canonical displaced archive refused: {reason}")]
    DisplacedArchiveInvalid {
        /// Exact archive invariant that failed.
        reason: String,
    },

    /// A persisted canonical event cursor names history older than the retained floor.
    #[error(
        "canonical event cursor expired: event sequence {event_sequence}, oldest retained {oldest_retained_sequence}"
    )]
    CanonicalEventCursorExpired {
        /// Persisted cursor sequence.
        event_sequence: u64,
        /// Inclusive oldest retained event sequence.
        oldest_retained_sequence: u64,
    },

    /// A persisted canonical event cursor has an unsupported encoding version.
    #[error("canonical event cursor version {version} is unsupported")]
    CanonicalEventCursorUnknownVersion {
        /// Encoded cursor version.
        version: u8,
    },

    /// A persisted canonical event cursor cannot identify an exact retained position.
    #[error("canonical event cursor is malformed: {reason}")]
    CanonicalEventCursorMalformed {
        /// Stable validation reason.
        reason: &'static str,
    },

    /// A chain-event cursor was issued by a store this one replaced, so it
    /// names a history this store never served.
    #[error("canonical event cursor was issued by a replaced store: {reason}")]
    CanonicalEventCursorStoreReplaced {
        /// Stable validation reason.
        reason: &'static str,
    },

    /// A retained canonical event record has an unsupported version.
    #[error("canonical event {event_sequence} has unsupported version {version}")]
    CanonicalEventVersionUnsupported {
        /// Event row sequence.
        event_sequence: u64,
        /// Encoded record version.
        version: u8,
    },

    /// A retained canonical event record has an invalid range or transition shape.
    #[error("canonical event {event_sequence} is malformed: {reason}")]
    CanonicalEventRecordMalformed {
        /// Event row sequence.
        event_sequence: u64,
        /// Stable validation reason.
        reason: &'static str,
    },

    /// A retained canonical event refers to an epoch whose immutable row is absent.
    #[error("canonical epoch {epoch_id} is not retained")]
    CanonicalEpochNotRetained {
        /// Exact epoch identity requested by a retained transition.
        epoch_id: u64,
    },

    /// A persisted mempool-event cursor is older than the durable retention floor.
    #[error(
        "mempool event cursor expired: event sequence {event_sequence}, oldest retained {oldest_retained_sequence}"
    )]
    MempoolEventCursorExpired {
        /// Persisted cursor sequence.
        event_sequence: u64,
        /// Inclusive oldest retained event sequence.
        oldest_retained_sequence: u64,
    },

    /// A persisted mempool-event cursor does not authenticate an exact retained event.
    #[error("mempool event cursor is invalid: {reason}")]
    MempoolEventCursorInvalid {
        /// Stable validation reason.
        reason: &'static str,
    },

    /// A mempool-snapshot paging cursor does not authenticate its anchor.
    #[error("mempool snapshot page cursor is invalid: {reason}")]
    MempoolSnapshotCursorInvalid {
        /// Stable validation reason.
        reason: &'static str,
    },

    /// A mempool-snapshot paging cursor names an event sequence beyond the durable head.
    #[error(
        "mempool snapshot page cursor expired: cursor anchor sequence {anchor_event_sequence}, current {current_event_sequence}"
    )]
    MempoolSnapshotCursorExpired {
        /// Cursor anchor sequence.
        anchor_event_sequence: u64,
        /// Current durable mempool-event sequence.
        current_event_sequence: u64,
    },

    /// The durable mempool event sequence cannot advance further.
    #[error("mempool event sequence overflow")]
    MempoolEventSequenceOverflow,

    /// A durable mempool-event key, envelope, or head pointer is invalid.
    #[error("mempool event log is invalid: {reason}")]
    MempoolEventLogInvalid {
        /// Exact invariant that failed.
        reason: String,
    },

    /// A projection-build lease cannot preserve a valid retained-event anchor.
    #[error("projection build lease is invalid: {reason}")]
    ProjectionBuildLeaseInvalid {
        /// Stable validation reason.
        reason: &'static str,
    },

    /// A projection-build lease was used after its durable expiry.
    #[error("projection build lease has expired")]
    ProjectionBuildLeaseExpired,

    /// A settled-segment or live-tail storage contract failed.
    #[error("canonical settled-segment operation failed: {reason}")]
    SettledSegment {
        /// Exact invariant or I/O failure.
        reason: String,
    },

    /// A sealed segment stride is recorded outside `settled_segment_index`.
    ///
    /// The index alone sets the sealed tip, so a lost trailing row would
    /// shorten it and expose unsealed rows at sealed heights. Admission
    /// refuses the store instead. `path` names the evidence: a segment file
    /// on a store with no writer, or `segments-manifest.json`, which the
    /// writer rewrites only after the index rows are durable.
    ///
    /// The refusal changes no segment, staging, or manifest file. A primary
    /// handle may already have written its own `RocksDB` metadata.
    #[error(
        "canonical store admission refused: {path:?} records sealed segment {}..={} that settled_segment_index does not cover (index ends at {})",
        .start_height.value(),
        .end_height.value(),
        .indexed_through.map_or_else(|| "no sealed segment".to_owned(), |height| height.value().to_string())
    )]
    SealedSegmentNotIndexed {
        /// Segment file or segments manifest that records the stride.
        path: PathBuf,
        /// First height of the stride.
        start_height: BlockHeight,
        /// Last height of the stride.
        end_height: BlockHeight,
        /// Last height the index covers, or `None` when it is empty.
        indexed_through: Option<BlockHeight>,
    },
}

impl CanonicalStoreError {
    /// Reports whether this failure is only a table file that the handle
    /// still names and the primary has since deleted.
    ///
    /// On a [`RocksDbCanonicalSecondary`] this is the primary's compaction
    /// overtaking the secondary's frozen view, not damage: catching the
    /// secondary up or reopening it clears it. Corruption and every other
    /// failure return `false`. See [`crate::is_missing_table_file_error`].
    #[must_use]
    pub fn is_missing_table_file(&self) -> bool {
        matches!(
            self,
            Self::RocksDbOperation { source, .. } if crate::is_missing_table_file_error(source)
        )
    }

    /// Reports whether this failure to read a store location is one of the
    /// few that a bounded retry can clear.
    ///
    /// Only these are transient: an interrupted, timed-out, would-block, or
    /// busy filesystem call; a symbolic link whose target is missing, as when
    /// its volume is not mounted yet; a busy, timed-out, or try-again
    /// `RocksDB` status; and a `MANIFEST-*`, table (`<n>.sst` or `<n>.ldb`),
    /// or numbered write-ahead log file that `RocksDB` reports missing; and
    /// [`Self::ChangedDuringOpen`], a manifest that a live writer appended to
    /// or replaced while a read-only open read the store. A live writer deletes its
    /// previous manifest once `CURRENT` names the next one, deletes the table
    /// files its compaction replaced, and deletes a log once a flush covers
    /// it, so a read-only open beside it can lose that race and succeed on
    /// the next attempt. The same failures also report a link target,
    /// manifest, table, or log file that is gone for good, and one failure
    /// cannot tell the two apart. A caller therefore retries a small, fixed
    /// number of times and then reports the failure as permanent.
    ///
    /// Every other failure returns `false`, and the caller stops: corruption,
    /// an invalid or unsupported format, a denied permission on the path or
    /// on a store file such as `CURRENT` or the manifest, a filesystem loop, a
    /// path component of the wrong type, an uncategorized I/O failure, an
    /// unknown `RocksDB` status, any other `RocksDB` I/O error, and any
    /// failure that is not a path or `RocksDB` read.
    #[must_use]
    pub fn is_transient_read_failure(&self) -> bool {
        if let Self::PathUnavailable { source, .. } = self {
            return is_transient_path_failure(source.kind());
        }
        matches!(self, Self::ChangedDuringOpen { .. })
            || matches!(
                self,
                Self::RocksDbOperation { source, .. }
                    if is_transient_rocksdb_status(&source.kind(), source.as_ref())
            )
    }

    /// Reports whether this failure is a reader that requires a larger
    /// reorg window than the store records yet.
    ///
    /// The canonical writer raises the recorded window while it reopens, so a
    /// reader that starts alongside it can see the old window until then. A
    /// reader that requires a smaller window than the store records, or that
    /// fails for any other reason, gets `false`.
    #[must_use]
    pub const fn awaits_reorg_window_raise(&self) -> bool {
        matches!(
            self,
            Self::ReorgWindowMismatch {
                persisted_window_blocks,
                requested_window_blocks,
                ..
            } if *persisted_window_blocks < *requested_window_blocks
        )
    }

    /// Reports whether schema admission told this open to wait: another
    /// actor's pending work, such as an unfinished migration step the
    /// writer owns, will admit it once done. The caller stays unready and
    /// opens again. A refusal, or work this open would have to perform, is
    /// `false`.
    #[must_use]
    pub fn awaits_schema_admission(&self) -> bool {
        matches!(
            self,
            Self::SchemaNotAdmitted { disposition, .. }
                if matches!(**disposition, crate::schema_admission::Disposition::Wait(_))
        )
    }

    fn admission(path: &std::path::Path, reason: impl Into<String>) -> Self {
        Self::AdmissionRefused {
            path: path.to_path_buf(),
            reason: reason.into(),
        }
    }

    fn block_replay_sequence(reason: impl Into<String>) -> Self {
        Self::BlockReplaySequenceInvalid {
            reason: reason.into(),
        }
    }

    fn block_load_sequence(reason: impl Into<String>) -> Self {
        Self::BlockLoadSequenceInvalid {
            reason: reason.into(),
        }
    }

    fn subtree_root_sequence(reason: impl Into<String>) -> Self {
        Self::SubtreeRootSequenceInvalid {
            reason: reason.into(),
        }
    }

    fn live_commit(reason: impl Into<String>) -> Self {
        Self::LiveCommitRefused {
            reason: reason.into(),
        }
    }

    fn source_tip_checkpoint(reason: impl Into<String>) -> Self {
        Self::SourceTipCheckpointMismatch {
            reason: reason.into(),
        }
    }

    fn publication(reason: impl Into<String>) -> Self {
        Self::PublicationRefused {
            reason: reason.into(),
        }
    }

    fn displaced_archive(reason: impl Into<String>) -> Self {
        Self::DisplacedArchiveInvalid {
            reason: reason.into(),
        }
    }
}

/// Describes a schema disposition that did not open the store.
fn describe_disposition(disposition: &crate::schema_admission::Disposition) -> String {
    use crate::schema_admission::Disposition;
    match disposition {
        Disposition::Wait(code) => {
            format!("{code}: another actor's pending work admits this open once it finishes")
        }
        Disposition::Refuse(reason) => format!("{reason} (remedy: {:?})", reason.remedy()),
        Disposition::Perform(work) => {
            format!("{}: this open does not perform {work:?}", work.code())
        }
        Disposition::CheckInputs(inputs) => {
            format!("this open does not check the inputs {inputs:?} pending work reads")
        }
        Disposition::Open(_) | Disposition::NoOwnerWork | Disposition::Report => {
            format!("{disposition:?}")
        }
    }
}

impl From<zinder_core::CanonicalBlockReplayEncodeError> for CanonicalStoreError {
    fn from(error: zinder_core::CanonicalBlockReplayEncodeError) -> Self {
        Self::block_replay_sequence(error.to_string())
    }
}

impl From<zinder_rocksdb_bulk_load::BulkLoadError> for CanonicalStoreError {
    fn from(source: zinder_rocksdb_bulk_load::BulkLoadError) -> Self {
        match source {
            zinder_rocksdb_bulk_load::BulkLoadError::InvalidInput { reason } => {
                Self::block_load_sequence(reason)
            }
            zinder_rocksdb_bulk_load::BulkLoadError::AccountedMemoryLimit {
                limit_bytes,
                required_bytes,
            } => Self::block_load_sequence(format!(
                "bulk-load records require {required_bytes} accounted bytes, limit is {limit_bytes}"
            )),
            zinder_rocksdb_bulk_load::BulkLoadError::TemporaryFileLimit {
                limit_bytes,
                required_bytes,
            } => Self::block_load_sequence(format!(
                "bulk-load runs require {required_bytes} temporary bytes, limit is {limit_bytes}"
            )),
            zinder_rocksdb_bulk_load::BulkLoadError::TemporaryFileLimitBeforeFinish {
                limit_bytes,
                required_bytes,
            } => Self::block_load_sequence(format!(
                "bulk-load runs already require at least {required_bytes} temporary bytes before the input ended, limit is {limit_bytes}"
            )),
            zinder_rocksdb_bulk_load::BulkLoadError::MemoryAllocation { operation, source } => {
                Self::block_load_sequence(format!(
                    "bulk-load {operation} allocation failed: {source}"
                ))
            }
            zinder_rocksdb_bulk_load::BulkLoadError::PathUnavailable { path, source } => {
                Self::PathUnavailable { path, source }
            }
            zinder_rocksdb_bulk_load::BulkLoadError::RocksDbOperation { operation, source } => {
                Self::RocksDbOperation { operation, source }
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn test_network_upgrade_activations(
    network: zinder_core::Network,
) -> Result<NetworkUpgradeActivations, zinder_core::NetworkUpgradeActivationsError> {
    let activations = [
        "Overwinter",
        "Sapling",
        "Blossom",
        "Heartwood",
        "Canopy",
        "NU5",
        "NU6",
        "NU6.1",
        "NU6.2",
        "NU6.3",
    ]
    .into_iter()
    .enumerate()
    .map(|(index, name)| zinder_core::NetworkUpgradeActivation {
        branch_id: zinder_core::ConsensusBranchId::new(
            u32::try_from(index).unwrap_or(u32::MAX).saturating_add(1),
        ),
        activation_height: BlockHeight::new(
            u32::try_from(index).unwrap_or(u32::MAX).saturating_add(1),
        ),
        name: name.to_owned(),
    })
    .collect();
    NetworkUpgradeActivations::new(network, activations)
}

#[cfg(test)]
pub(crate) fn test_checkpoint_frontiers(
    network_upgrade_activations: &NetworkUpgradeActivations,
    checkpoint_height: BlockHeight,
) -> Result<CommitmentTreeFrontiers, zinder_core::CommitmentTreeFrontiersError> {
    let active_frontier = |protocol: ShieldedProtocol| {
        network_upgrade_activations
            .activation_height_by_name(protocol.activation_upgrade_name())
            .is_some_and(|activation_height| activation_height <= checkpoint_height)
            .then(|| zinder_core::CommitmentTreeFrontier::empty(protocol))
    };
    CommitmentTreeFrontiers::from_validated_parts(
        active_frontier(ShieldedProtocol::Sapling),
        active_frontier(ShieldedProtocol::Orchard),
        active_frontier(ShieldedProtocol::Ironwood),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_core::{BlockHash, CommitmentTreeFrontier, Network};

    #[test]
    fn reported_artifact_schema_version_is_stable() {
        assert_eq!(CURRENT_ARTIFACT_SCHEMA_VERSION.value(), 1);
    }

    #[test]
    fn complete_build_plan_preserves_genesis_anchor_and_tip()
    -> Result<(), Box<dyn std::error::Error>> {
        let network = zinder_core::Network::ZcashTestnet;
        let activations = test_network_upgrade_activations(network)?;
        let build_tip = BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32]));
        let plan = CanonicalStoreBuildPlan::complete(
            &activations,
            1_234,
            build_tip,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(100)?,
        )?;
        assert_eq!(plan.network(), network);
        assert_eq!(
            plan.network_upgrade_activations_fingerprint(),
            activations.fingerprint(NetworkUpgradeActivationsFingerprintVersion::V1)
        );
        assert_eq!(
            plan.history_predecessor().block_id,
            BlockId::new(BlockHeight::new(0), network.genesis_hash())
        );
        assert_eq!(plan.history_predecessor().block_time_seconds, 1_234);
        assert_eq!(
            plan.history_bounds().first_available_height(),
            BlockHeight::new(1)
        );
        assert_eq!(
            &plan.history_predecessor().frontiers,
            &CommitmentTreeFrontiers::default()
        );
        assert_eq!(plan.build_tip(), build_tip);
        assert_eq!(plan.reorg_policy().reorg_window_blocks(), 100);
        Ok(())
    }

    #[test]
    fn reorg_policy_rejects_zero_window() {
        let error = CanonicalReorgPolicy::new(0).err();

        assert_eq!(
            error,
            Some(CanonicalStoreBuildPlanError::ZeroReorgWindowBlocks)
        );
    }

    #[test]
    fn build_plan_rejects_incomplete_activation_table() -> Result<(), Box<dyn std::error::Error>> {
        let error = CanonicalStoreBuildPlan::complete(
            &NetworkUpgradeActivations::empty(Network::ZcashRegtest),
            0,
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(100)?,
        )
        .err();
        assert_eq!(
            error,
            Some(
                CanonicalStoreBuildPlanError::MissingRequiredNetworkUpgrade { name: "Overwinter" }
            )
        );
        Ok(())
    }

    #[test]
    fn build_plan_accepts_regtest_with_post_canopy_upgrades_disabled()
    -> Result<(), Box<dyn std::error::Error>> {
        let full_activations = test_network_upgrade_activations(Network::ZcashRegtest)?;
        let canopy_only_activations = NetworkUpgradeActivations::new(
            Network::ZcashRegtest,
            full_activations.activations()[..REQUIRED_CANONICAL_NETWORK_UPGRADES.len()].to_vec(),
        )?;
        let build_tip = BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32]));

        let plan = CanonicalStoreBuildPlan::complete(
            &canopy_only_activations,
            0,
            build_tip,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(100)?,
        )?;

        assert_eq!(plan.build_tip(), build_tip);
        Ok(())
    }

    #[test]
    fn build_plan_rejects_tip_before_retained_history() -> Result<(), Box<dyn std::error::Error>> {
        let activations = test_network_upgrade_activations(Network::ZcashRegtest)?;
        let error = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            BlockId::new(BlockHeight::new(0), BlockHash::from_bytes([0; 32])),
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(100)?,
        )
        .err();
        assert!(matches!(
            error,
            Some(CanonicalStoreBuildPlanError::BuildTipPrecedesHistory {
                build_tip: 0,
                first_available_height: 1,
            })
        ));
        Ok(())
    }

    #[test]
    fn checkpointed_build_plan_rejects_height_ceiling() -> Result<(), Box<dyn std::error::Error>> {
        let activations = test_network_upgrade_activations(Network::ZcashRegtest)?;
        let error = CanonicalStoreBuildPlan::checkpointed(
            &activations,
            CommitmentTreeCheckpoint::new(
                BlockId::new(BlockHeight::new(u32::MAX), BlockHash::from_bytes([9; 32])),
                99,
                CommitmentTreeFrontiers::default(),
            ),
            BlockId::new(BlockHeight::new(u32::MAX), BlockHash::from_bytes([9; 32])),
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(100)?,
        )
        .err();
        assert_eq!(
            error,
            Some(CanonicalStoreBuildPlanError::CheckpointHasNoSuccessor)
        );
        Ok(())
    }

    #[test]
    fn checkpointed_build_plan_preserves_tree_position() -> Result<(), Box<dyn std::error::Error>> {
        let checkpoint = BlockId::new(BlockHeight::new(99), BlockHash::from_bytes([9; 32]));
        let activations = test_network_upgrade_activations(Network::ZcashTestnet)?;
        let checkpoint_frontiers = active_empty_frontiers()?;
        let plan = CanonicalStoreBuildPlan::checkpointed(
            &activations,
            CommitmentTreeCheckpoint::new(checkpoint, 1_234, checkpoint_frontiers.clone()),
            BlockId::new(BlockHeight::new(100), BlockHash::from_bytes([10; 32])),
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(100)?,
        )?;

        assert_eq!(plan.history_predecessor().block_id, checkpoint);
        assert_eq!(plan.history_predecessor().block_time_seconds, 1_234);
        assert_eq!(plan.history_predecessor().frontiers, checkpoint_frontiers);
        Ok(())
    }

    #[test]
    fn complete_build_plan_domain_rejects_predecessor_frontiers()
    -> Result<(), Box<dyn std::error::Error>> {
        let network = zinder_core::Network::ZcashTestnet;
        let activations = test_network_upgrade_activations(network)?;
        let error = CanonicalStoreBuildPlan {
            light_client_proofs: false,
            network,
            network_upgrade_activations_fingerprint: activations
                .fingerprint(NetworkUpgradeActivationsFingerprintVersion::V1),
            raw_blob_retention: RawBlobRetention::All,
            reorg_policy: CanonicalReorgPolicy::new(100)?,
            history_bounds: zinder_core::CanonicalHistoryBounds::complete(),
            history_predecessor: CommitmentTreeCheckpoint::new(
                BlockId::new(BlockHeight::new(0), network.genesis_hash()),
                0,
                CommitmentTreeFrontiers::from_validated_parts(
                    Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Sapling)),
                    None,
                    None,
                )?,
            ),
            build_tip: BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
        }
        .validate()
        .err();

        assert_eq!(
            error,
            Some(CanonicalStoreBuildPlanError::CompleteHistoryHasFrontiers)
        );
        Ok(())
    }

    #[test]
    fn checkpointed_build_plan_rejects_genesis_and_activation_mismatch()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = test_network_upgrade_activations(Network::ZcashRegtest)?;
        let genesis = BlockId::new(BlockHeight::new(0), Network::ZcashRegtest.genesis_hash());
        assert_eq!(
            CanonicalStoreBuildPlan::checkpointed(
                &activations,
                CommitmentTreeCheckpoint::new(genesis, 0, CommitmentTreeFrontiers::default(),),
                BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                RawBlobRetention::All,
                CanonicalReorgPolicy::new(100)?,
            )
            .err(),
            Some(CanonicalStoreBuildPlanError::CheckpointAtGenesis)
        );

        let checkpoint = BlockId::new(BlockHeight::new(3), BlockHash::from_bytes([3; 32]));
        assert!(matches!(
            CanonicalStoreBuildPlan::checkpointed(
                &activations,
                CommitmentTreeCheckpoint::new(checkpoint, 0, CommitmentTreeFrontiers::default(),),
                BlockId::new(BlockHeight::new(4), BlockHash::from_bytes([4; 32])),
                RawBlobRetention::All,
                CanonicalReorgPolicy::new(100)?,
            )
            .err(),
            Some(
                CanonicalStoreBuildPlanError::PredecessorFrontierActivationMismatch {
                    protocol: ShieldedProtocol::Sapling,
                    checkpoint_height: 3,
                }
            )
        ));
        Ok(())
    }

    fn active_empty_frontiers()
    -> Result<CommitmentTreeFrontiers, zinder_core::CommitmentTreeFrontiersError> {
        CommitmentTreeFrontiers::from_validated_parts(
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Sapling)),
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Orchard)),
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Ironwood)),
        )
    }
}
