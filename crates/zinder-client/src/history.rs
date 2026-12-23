//! Wallet verification of a tree state under an independently trusted block.

mod scan;

pub use scan::AuthenticatedScan;
#[cfg(feature = "remote")]
pub(crate) use scan::{ScanInputs, scan_boundaries};

use serde::Deserialize;
#[cfg(test)]
mod tests;
use zcash_protocol::consensus::{Network as ConsensusNetwork, Parameters, UPGRADES_IN_ORDER};
use zinder_core::{
    CommitmentTreeFrontier, FinalNoteCommitmentRoot,
    MAX_COMMITMENT_TREE_FRONTIER_FINAL_STATE_BYTES,
    history::{proven_schedule_mismatch, validate_history_request, verify_history},
};

use crate::{
    BlockHeight, BlockId, ConsensusBranchId, HistoryProof, HistoryVerificationError, IndexerError,
    Network, NetworkUpgradeActivation, NetworkUpgradeActivations, ShieldedProtocol,
    TreeStateArtifact, VerifiedHistoryBlock,
};

/// An independently trusted block and the consensus schedule for its network.
///
/// The anchor's header commits through its parent. A proof establishes
/// ancestry under this block. Choosing the best chain and obtaining a recent
/// trusted anchor are the wallet's responsibility.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryAnchor {
    block: BlockId,
    schedule: NetworkUpgradeActivations,
}

impl HistoryAnchor {
    /// Uses the SDK's consensus parameters for Mainnet or Testnet.
    ///
    /// # Errors
    ///
    /// Regtest and custom networks need [explicit activations](Self::with_activations).
    pub fn new(network: Network, block: BlockId) -> Result<Self, IndexerError> {
        let parameters = match network {
            Network::ZcashMainnet => ConsensusNetwork::MainNetwork,
            Network::ZcashTestnet => ConsensusNetwork::TestNetwork,
            Network::ZcashRegtest => {
                return Err(IndexerError::invalid_request(
                    "supply the trusted activation schedule with HistoryAnchor::with_activations",
                ));
            }
            _ => return Err(IndexerError::invalid_request("unsupported history network")),
        };
        let activations = UPGRADES_IN_ORDER
            .iter()
            .filter_map(|&upgrade| {
                let height = parameters.activation_height(upgrade)?;
                Some(NetworkUpgradeActivation {
                    branch_id: ConsensusBranchId::new(upgrade.branch_id().into()),
                    activation_height: BlockHeight::new(height.into()),
                    name: upgrade.to_string(),
                })
            })
            .collect();
        let schedule = NetworkUpgradeActivations::new(network, activations)
            .map_err(|error| IndexerError::invalid_request(error.to_string()))?;
        Ok(Self::with_activations(block, schedule))
    }

    /// Uses a schedule the wallet trusts independently of the proof server.
    #[must_use]
    pub const fn with_activations(block: BlockId, schedule: NetworkUpgradeActivations) -> Self {
        Self { block, schedule }
    }

    /// The last block whose identity the wallet trusted for this proof.
    #[must_use]
    pub const fn block(&self) -> BlockId {
        self.block
    }

    /// Checks the requested block identities, times, and roots offline.
    ///
    /// # Errors
    ///
    /// Rejects inconsistent schedules, heights outside the committed range,
    /// malformed evidence, or a proof that fails to reach this anchor. An
    /// anchor proven to follow an upgrade the schedule lacks or places at
    /// another height is [`HistoryVerificationError::UnscheduledUpgrade`] or
    /// [`HistoryVerificationError::ScheduleMismatch`].
    pub fn verify(
        &self,
        heights: &[BlockHeight],
        proof: &HistoryProof,
    ) -> Result<Vec<VerifiedHistoryBlock>, HistoryVerificationError> {
        verify_history(&self.schedule, self.block, heights, proof)
    }

    pub(crate) fn check_request(
        &self,
        network: Network,
        heights: &[BlockHeight],
    ) -> Result<(), IndexerError> {
        if self.schedule.network() != network {
            return Err(IndexerError::NetworkMismatch {
                expected: self.schedule.network(),
                actual: format!("{network:?}"),
            });
        }
        self.check_heights(heights)
    }

    pub(crate) fn check_heights(&self, heights: &[BlockHeight]) -> Result<(), IndexerError> {
        crate::chain_index::check_history_heights(self.block, heights)?;
        validate_history_request(&self.schedule, self.block, heights).map_err(invalid_proof)
    }

    /// Reports a proven schedule mismatch before any read that depends on the
    /// proof. Success does not verify the proof.
    pub(crate) fn check_schedule(&self, proof: &HistoryProof) -> Result<(), IndexerError> {
        proven_schedule_mismatch(&self.schedule, self.block, proof)
            .map_or(Ok(()), |mismatch| Err(invalid_proof(mismatch)))
    }

    pub(crate) async fn verify_async(
        &self,
        heights: &[BlockHeight],
        proof: HistoryProof,
    ) -> Result<Vec<VerifiedHistoryBlock>, IndexerError> {
        let anchor = self.clone();
        let heights = heights.to_vec();
        run_verification(move || anchor.verify(&heights, &proof).map_err(invalid_proof)).await
    }

    pub(crate) async fn verify_states_in_view<I: crate::ChainIndex + ?Sized>(
        &self,
        index: &I,
        pin: crate::VisibleTipPin,
        heights: &[BlockHeight],
        proof: HistoryProof,
    ) -> Result<Vec<VerifiedTreeState>, IndexerError> {
        self.check_schedule(&proof)?;
        let reads = heights
            .iter()
            .copied()
            .map(|height| index.tree_state_at(height, Some(pin)));
        #[cfg(feature = "remote")]
        let states = {
            use futures_util::{StreamExt as _, TryStreamExt as _};
            futures_util::stream::iter(reads)
                .buffered(2)
                .try_collect::<Vec<_>>()
                .await?
        };
        #[cfg(not(feature = "remote"))]
        let states = {
            let mut states = Vec::with_capacity(heights.len());
            for read in reads {
                states.push(read.await?);
            }
            states
        };

        let anchor = self.clone();
        let heights = heights.to_vec();
        run_verification(move || {
            let blocks = anchor.verify(&heights, &proof).map_err(invalid_proof)?;
            if blocks.len() != states.len() {
                return Err(IndexerError::malformed("history_proof", "missing leaf"));
            }
            states
                .into_iter()
                .zip(blocks)
                .map(|(state, block)| VerifiedTreeState::bind(state, block))
                .collect()
        })
        .await
    }
}

fn invalid_proof(error: HistoryVerificationError) -> IndexerError {
    if matches!(
        error,
        HistoryVerificationError::InvalidRequest
            | HistoryVerificationError::HeightOutsideHistory { .. }
            | HistoryVerificationError::UnsupportedUpgrade { .. }
            | HistoryVerificationError::InvalidSchedule
    ) {
        IndexerError::invalid_request(error.to_string())
    } else if matches!(
        error,
        HistoryVerificationError::UnscheduledUpgrade { .. }
            | HistoryVerificationError::ScheduleMismatch { .. }
    ) {
        IndexerError::UpgradeScheduleMismatch { source: error }
    } else if matches!(
        error,
        HistoryVerificationError::UnsupportedTransactionFormat { .. }
    ) {
        IndexerError::UnsupportedProofFormat {
            reason: error.to_string(),
        }
    } else {
        IndexerError::HistoryVerificationFailed { source: error }
    }
}

fn invalid_state(reason: impl Into<String>) -> IndexerError {
    IndexerError::TreeStateVerificationFailed {
        reason: reason.into(),
    }
}

#[cfg(not(feature = "remote"))]
fn run_verification<T>(
    verify: impl FnOnce() -> Result<T, IndexerError>,
) -> std::future::Ready<Result<T, IndexerError>> {
    std::future::ready(verify())
}

#[cfg(feature = "remote")]
async fn run_verification<T: Send + 'static>(
    verify: impl FnOnce() -> Result<T, IndexerError> + Send + 'static,
) -> Result<T, IndexerError> {
    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        return runtime.spawn_blocking(verify).await.map_err(|error| {
            IndexerError::BlockingTaskFailed {
                reason: error.to_string(),
            }
        })?;
    }
    verify()
}

/// Tree state whose identity, time, and active note commitment roots match
/// the block proven under the caller's anchor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedTreeState {
    state: TreeStateArtifact,
    block: VerifiedHistoryBlock,
    sizes: zinder_core::CompactChainMetadata,
}

impl VerifiedTreeState {
    /// Returns the checked payload and its block metadata.
    #[must_use]
    pub const fn state(&self) -> &TreeStateArtifact {
        &self.state
    }

    /// Takes the checked payload for wallet import.
    #[must_use]
    pub fn into_state(self) -> TreeStateArtifact {
        self.state
    }

    /// Returns the proven block and its anchor.
    #[must_use]
    pub const fn block(&self) -> &VerifiedHistoryBlock {
        &self.block
    }

    /// Checks a separately downloaded state against a previously proven leaf.
    ///
    /// # Errors
    ///
    /// Rejects a different block, extra or missing pools, malformed encodings,
    /// or a frontier whose computed root differs from its history leaf.
    pub fn bind(
        state: TreeStateArtifact,
        block: VerifiedHistoryBlock,
    ) -> Result<Self, IndexerError> {
        if BlockId::new(state.height, state.block_hash) != block.block_id()
            || state.block_time_seconds != block.block_time()
        {
            return Err(invalid_state(
                "block identity or time differs from the history leaf",
            ));
        }
        let roots = block.roots();
        let payload: Frontiers<'_> = serde_json::from_slice(&state.payload_bytes)
            .map_err(|error| invalid_state(error.to_string()))?;
        let sapling_commitment_tree_size = check_pool(
            ShieldedProtocol::Sapling,
            roots.sapling,
            Some(payload.sapling),
        )?;
        let orchard_commitment_tree_size =
            check_pool(ShieldedProtocol::Orchard, roots.orchard, payload.orchard)?;
        let ironwood_commitment_tree_size =
            check_pool(ShieldedProtocol::Ironwood, roots.ironwood, payload.ironwood)?;
        let sizes = zinder_core::CompactChainMetadata {
            sapling_commitment_tree_size,
            orchard_commitment_tree_size,
            ironwood_commitment_tree_size,
        };
        Ok(Self {
            state,
            block,
            sizes,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Frontiers<'a> {
    #[serde(borrow)]
    sapling: Pool<'a>,
    #[serde(borrow, default, deserialize_with = "present_pool")]
    orchard: Option<Pool<'a>>,
    #[serde(borrow, default, deserialize_with = "present_pool")]
    ironwood: Option<Pool<'a>>,
}

fn present_pool<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<Option<Pool<'de>>, D::Error> {
    Pool::deserialize(decoder).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pool<'a> {
    #[serde(borrow)]
    commitments: Commitments<'a>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Commitments<'a> {
    final_state: &'a str,
}

fn check_pool(
    protocol: ShieldedProtocol,
    root: Option<FinalNoteCommitmentRoot>,
    pool: Option<Pool<'_>>,
) -> Result<u32, IndexerError> {
    let (root, encoded) = match (root, pool) {
        (None, None) => return Ok(0),
        (Some(root), Some(pool)) => (root, pool.commitments.final_state),
        _ => {
            return Err(invalid_state(format!(
                "{protocol:?} presence differs from the history leaf"
            )));
        }
    };
    if encoded.len() > MAX_COMMITMENT_TREE_FRONTIER_FINAL_STATE_BYTES * 2 {
        return Err(invalid_state(format!(
            "{protocol:?} frontier exceeds the encoded length limit"
        )));
    }
    let bytes = hex::decode(encoded)
        .map_err(|error| invalid_state(format!("{protocol:?} frontier: {error}")))?;
    CommitmentTreeFrontier::from_canonical_final_state(protocol, root, bytes)
        .map(|frontier| frontier.tree_size())
        .map_err(|error| invalid_state(format!("{protocol:?} frontier: {error}")))
}
