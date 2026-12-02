//! [`NodeSource`] fake for tests that need a node without running one.
//!
//! [`MockNodeSource`] serves a prepared chain, its tree-state checkpoints,
//! subtree roots, value pools, and upstream health from memory. It leaves
//! segment assembly to [`NodeSource::fetch_chain_segment`]'s default, so a
//! test that mutates the tip observes the same connected-block, revert, and
//! parent-link behavior as any other source.
//!
//! Every clone shares one state, so a test keeps a handle after handing a
//! clone to the system under test and moves the tip, swaps blocks, injects a
//! fault, or reads the recorded requests through it.

use std::{collections::BTreeMap, num::NonZeroU32, sync::Arc};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::Notify;
use zinder_core::{
    BlockHeight, BlockId, BlockValuePoolBalances, ChainValuePools, CommitmentTreeCheckpoint,
    NetworkUpgradeActivations, RawTransactionBytes, ShieldedProtocol, StandardFee,
    SubtreeRootIndex, SubtreeRootRange, TransactionBroadcastOutcome,
};
use zinder_source::{
    BroadcastNodeProbe, NodeCapabilities, NodeCapability, NodeSource, NodeStorageMode, SourceBlock,
    SourceError, SourceSubtreeRoot, SourceSubtreeRoots, TransactionBroadcaster,
    UpstreamHealthSnapshot,
};

use crate::{ChainFixture, MockTransactionBroadcaster};

/// A failure [`MockNodeSource::set_fault`] injects into every node call.
///
/// `SourceError` is `non_exhaustive` and not `Clone`, so the mock stores this
/// structural form and rebuilds the error per call.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum MockNodeFault {
    /// Every call fails with [`SourceError::NodeUnavailable`].
    Unavailable {
        /// Reason the node reports.
        reason: String,
    },
    /// Every call fails with [`SourceError::NodeRateLimited`].
    RateLimited {
        /// Node operation that was rate limited.
        operation: &'static str,
    },
    /// Every call starts and never answers, as a node that stopped responding
    /// before its request timeout would. Each stalled call notifies
    /// [`MockNodeSource::hang_started`].
    Hang,
}

impl MockNodeFault {
    /// Returns the fault that fails every call with
    /// [`SourceError::NodeUnavailable`] and `reason`.
    #[must_use]
    pub fn unavailable(reason: impl Into<String>) -> Self {
        Self::Unavailable {
            reason: reason.into(),
        }
    }
}

/// Holds a block request at the gate until a test releases it.
#[derive(Clone, Debug)]
struct BlockFetchGate {
    above_height: BlockHeight,
    requested: Arc<Notify>,
    release: Arc<Notify>,
}

#[derive(Debug)]
struct MockNodeState {
    capabilities: NodeCapabilities,
    storage_mode: NodeStorageMode,
    activations: Option<NetworkUpgradeActivations>,
    blocks: BTreeMap<BlockHeight, SourceBlock>,
    held_blocks_mode: HeldBlocksMode,
    tip: MockTip,
    checkpoints: BTreeMap<BlockHeight, CommitmentTreeCheckpoint>,
    subtree_roots: Option<Vec<(ShieldedProtocol, SourceSubtreeRoot)>>,
    chain_value_pools: Option<ChainValuePools>,
    upstream_health: Option<UpstreamHealthSnapshot>,
    fault: Option<MockNodeFault>,
    tip_fault: Option<MockNodeFault>,
    block_fetch_gate: Option<BlockFetchGate>,
    broadcaster: Option<MockTransactionBroadcaster>,
    requested_block_heights: Vec<BlockHeight>,
    requested_checkpoint_heights: Vec<BlockHeight>,
    call_count: usize,
    broadcast_attempts: usize,
    capability_probe_count: usize,
}

/// How [`BroadcastNodeProbe::holds_block`] determines whether the mock holds a block.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HeldBlocksMode {
    /// Checks the mock's stored block map by height and hash.
    StoredBlocks,
    /// Answers every request with a fixed boolean (used by tip-only doubles).
    Fixed(bool),
}

/// Which block the mock reports as its best tip.
#[derive(Clone, Copy, Debug)]
enum MockTip {
    /// The highest block the mock holds.
    Highest,
    /// The block the mock holds at this height.
    Height(BlockHeight),
    /// This identity, whether or not the mock holds the block.
    Id(BlockId),
}

/// An in-memory [`NodeSource`], [`BroadcastNodeProbe`], and
/// [`TransactionBroadcaster`] for tests.
///
/// Constructors that supply blocks report an archive node, and the others
/// report no storage mode, as the [`NodeSource`] defaults do. Capabilities
/// default to none, so a test that needs one lists it with
/// [`MockNodeSource::with_capabilities`]. Calls the mock has no data for fail
/// with [`SourceError::NodeCapabilityMissing`], or
/// [`SourceError::BlockUnavailable`] for a block it does not hold.
#[derive(Clone, Debug)]
pub struct MockNodeSource {
    state: Arc<Mutex<MockNodeState>>,
    hang_started: Arc<Notify>,
}

impl MockNodeSource {
    /// Creates a node that holds no blocks and reports no tip.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            state: Arc::new(Mutex::new(MockNodeState {
                capabilities: NodeCapabilities::default(),
                storage_mode: NodeStorageMode::Unreported,
                activations: None,
                blocks: BTreeMap::new(),
                held_blocks_mode: HeldBlocksMode::StoredBlocks,
                tip: MockTip::Highest,
                checkpoints: BTreeMap::new(),
                subtree_roots: None,
                chain_value_pools: None,
                upstream_health: None,
                fault: None,
                tip_fault: None,
                block_fetch_gate: None,
                broadcaster: None,
                requested_block_heights: Vec::new(),
                requested_checkpoint_heights: Vec::new(),
                call_count: 0,
                broadcast_attempts: 0,
                capability_probe_count: 0,
            })),
            hang_started: Arc::new(Notify::new()),
        }
    }

    /// Creates a node that fails every call with
    /// [`SourceError::NodeUnavailable`] and `reason`.
    #[must_use]
    pub fn unreachable(reason: impl Into<String>) -> Self {
        let source = Self::empty();
        source.set_fault(Some(MockNodeFault::unavailable(reason)));
        source
    }

    /// Creates a node that reports `tip` as its best tip and holds no blocks,
    /// answering `holds_block` with `true` by default for lightweight tip and
    /// broadcast-probe tests.
    #[must_use]
    pub fn at_tip(tip: BlockId) -> Self {
        let source = Self::empty();
        source.set_tip(tip);
        source.set_holds_block(true);
        source
    }

    /// Creates an archive node that holds `blocks` and reports the highest as
    /// its tip.
    #[must_use]
    pub fn from_blocks(blocks: impl IntoIterator<Item = SourceBlock>) -> Self {
        let source = Self::empty();
        source.replace_blocks(blocks);
        source.state.lock().storage_mode = NodeStorageMode::Archive;
        source
    }

    /// Creates an archive node that holds every block of `chain`.
    #[must_use]
    pub fn from_chain_fixture(chain: &ChainFixture) -> Self {
        let network = chain.network();
        Self::from_blocks(
            chain
                .blocks()
                .iter()
                .map(|fixture_block| fixture_block.source_block(network)),
        )
    }

    /// Sets the capabilities the node advertises.
    #[must_use]
    pub fn with_capabilities(self, capabilities: NodeCapabilities) -> Self {
        self.state.lock().capabilities = capabilities;
        self
    }

    /// Sets the storage mode the node reports.
    #[must_use]
    pub fn with_storage_mode(self, storage_mode: NodeStorageMode) -> Self {
        self.state.lock().storage_mode = storage_mode;
        self
    }

    /// Sets the network upgrade activations the node advertises.
    #[must_use]
    pub fn with_activations(self, activations: NetworkUpgradeActivations) -> Self {
        self.set_activations(activations);
        self
    }

    /// Serves `checkpoints`, each at the height of its block.
    #[must_use]
    pub fn with_checkpoints(
        self,
        checkpoints: impl IntoIterator<Item = CommitmentTreeCheckpoint>,
    ) -> Self {
        self.replace_checkpoints(checkpoints);
        self
    }

    /// Serves `roots` as `protocol`'s completed subtree roots, in index order.
    ///
    /// Once any protocol has roots, a request for a protocol without roots
    /// receives an empty response.
    #[must_use]
    pub fn with_subtree_roots(
        self,
        protocol: ShieldedProtocol,
        roots: impl IntoIterator<Item = SourceSubtreeRoot>,
    ) -> Self {
        let mut state = self.state.lock();
        let stored = state.subtree_roots.get_or_insert_with(Vec::new);
        stored.extend(roots.into_iter().map(|root| (protocol, root)));
        stored.sort_by_key(|(_, root)| root.subtree_index);
        drop(state);
        self
    }

    /// Serves `chain_value_pools` as the chain-wide value pool totals.
    #[must_use]
    pub fn with_chain_value_pools(self, chain_value_pools: ChainValuePools) -> Self {
        self.state.lock().chain_value_pools = Some(chain_value_pools);
        self
    }

    /// Serves `snapshot` as the upstream sync-health signal.
    #[must_use]
    pub fn with_upstream_health(self, snapshot: UpstreamHealthSnapshot) -> Self {
        self.set_upstream_health(snapshot);
        self
    }

    /// Broadcasts through `broadcaster`, so its outcome and captured calls
    /// stand for the node's `sendrawtransaction`.
    ///
    /// The node's own capabilities, activations, and held blocks answer
    /// first-contact verification as a [`BroadcastNodeProbe`]; the
    /// broadcaster supplies only the broadcast outcome and standard fee.
    #[must_use]
    pub fn with_broadcaster(self, broadcaster: MockTransactionBroadcaster) -> Self {
        self.state.lock().broadcaster = Some(broadcaster);
        self
    }

    /// Holds every request for a block above `above_height` until a test
    /// calls [`Notify::notify_one`] on `release`, and calls
    /// [`Notify::notify_one`] on `requested` when such a request arrives.
    #[must_use]
    pub fn with_block_fetch_gate(
        self,
        above_height: BlockHeight,
        requested: Arc<Notify>,
        release: Arc<Notify>,
    ) -> Self {
        self.state.lock().block_fetch_gate = Some(BlockFetchGate {
            above_height,
            requested,
            release,
        });
        self
    }

    /// Reports `tip` as the best tip from now on, whether or not the node
    /// holds that block.
    pub fn set_tip(&self, tip: BlockId) {
        self.state.lock().tip = MockTip::Id(tip);
    }

    /// Reports the block the node holds at `height` as the best tip from now
    /// on. Tip reads fail while the node holds no block there.
    pub fn set_tip_height(&self, height: BlockHeight) {
        self.state.lock().tip = MockTip::Height(height);
    }

    /// Adds `block`, or replaces the block at its height, checking held
    /// blocks against stored blocks in `holds_block`.
    pub fn insert_block(&self, block: SourceBlock) {
        let mut state = self.state.lock();
        state.held_blocks_mode = HeldBlocksMode::StoredBlocks;
        state.blocks.insert(block.height, block);
    }

    /// Replaces every held block with `blocks`, checking held blocks against
    /// stored blocks in `holds_block`.
    pub fn replace_blocks(&self, blocks: impl IntoIterator<Item = SourceBlock>) {
        let mut state = self.state.lock();
        state.held_blocks_mode = HeldBlocksMode::StoredBlocks;
        state.blocks = blocks
            .into_iter()
            .map(|block| (block.height, block))
            .collect();
    }

    /// Replaces every served checkpoint with `checkpoints`.
    pub fn replace_checkpoints(
        &self,
        checkpoints: impl IntoIterator<Item = CommitmentTreeCheckpoint>,
    ) {
        self.state.lock().checkpoints = checkpoints
            .into_iter()
            .map(|checkpoint| (checkpoint.block_id.height, checkpoint))
            .collect();
    }

    /// Replaces the network upgrade activations the node advertises.
    pub fn set_activations(&self, activations: NetworkUpgradeActivations) {
        self.state.lock().activations = Some(activations);
    }

    /// Replaces the upstream sync-health signal.
    pub fn set_upstream_health(&self, snapshot: UpstreamHealthSnapshot) {
        self.state.lock().upstream_health = Some(snapshot);
    }

    /// Injects `fault` into `tip_id` and `probe_tip_id` calls without affecting
    /// `poll_upstream_health`.
    #[must_use]
    pub fn with_tip_fault(self, fault: MockNodeFault) -> Self {
        self.set_tip_fault(Some(fault));
        self
    }

    /// Injects `fault` into `tip_id` and `probe_tip_id` calls, or clears it,
    /// without affecting `poll_upstream_health`.
    pub fn set_tip_fault(&self, fault: Option<MockNodeFault>) {
        self.state.lock().tip_fault = fault;
    }

    /// Sets the fixed boolean returned by [`BroadcastNodeProbe::holds_block`].
    #[must_use]
    pub fn with_holds_block(self, holds: bool) -> Self {
        self.set_holds_block(holds);
        self
    }

    /// Sets the fixed boolean returned by [`BroadcastNodeProbe::holds_block`].
    pub fn set_holds_block(&self, holds: bool) {
        self.state.lock().held_blocks_mode = HeldBlocksMode::Fixed(holds);
    }

    /// Injects `fault` into every node call from now on, or clears it.
    pub fn set_fault(&self, fault: Option<MockNodeFault>) {
        self.state.lock().fault = fault;
    }

    /// Returns the notifier each call stalled by [`MockNodeFault::Hang`]
    /// signals when it starts.
    #[must_use]
    pub fn hang_started(&self) -> Arc<Notify> {
        Arc::clone(&self.hang_started)
    }

    /// Returns every height requested through
    /// [`NodeSource::fetch_block_at`], in request order, including requests
    /// the default segment assembly makes.
    #[must_use]
    pub fn requested_block_heights(&self) -> Vec<BlockHeight> {
        self.state.lock().requested_block_heights.clone()
    }

    /// Returns every height requested through
    /// [`NodeSource::fetch_chain_checkpoint`], in request order.
    #[must_use]
    pub fn requested_checkpoint_heights(&self) -> Vec<BlockHeight> {
        self.state.lock().requested_checkpoint_heights.clone()
    }

    /// Returns how many node calls the mock received, counting broadcasts and
    /// the calls its default segment assembly makes.
    #[must_use]
    pub fn call_count(&self) -> usize {
        self.state.lock().call_count
    }

    /// Returns how many times a transaction broadcast reached the node.
    #[must_use]
    pub fn broadcast_attempts(&self) -> usize {
        self.state.lock().broadcast_attempts
    }

    /// Returns how many times a caller probed the node's capabilities via
    /// [`NodeSource::probe_capabilities`] or
    /// [`BroadcastNodeProbe::probe_capabilities`].
    #[must_use]
    pub fn capability_probe_count(&self) -> usize {
        self.state.lock().capability_probe_count
    }

    /// Counts the call, then applies the injected fault.
    async fn begin_call(&self) -> Result<(), SourceError> {
        let fault = {
            let mut state = self.state.lock();
            state.call_count += 1;
            state.fault.clone()
        };
        self.apply_fault(fault).await
    }

    async fn apply_fault(&self, fault: Option<MockNodeFault>) -> Result<(), SourceError> {
        match fault {
            None => Ok(()),
            Some(MockNodeFault::Unavailable { reason }) => {
                Err(SourceError::NodeUnavailable { reason })
            }
            Some(MockNodeFault::RateLimited { operation }) => {
                Err(SourceError::NodeRateLimited { operation })
            }
            Some(MockNodeFault::Hang) => {
                self.hang_started.notify_one();
                std::future::pending::<()>().await;
                Ok(())
            }
        }
    }
}

#[async_trait]
impl NodeSource for MockNodeSource {
    fn capabilities(&self) -> NodeCapabilities {
        self.state.lock().capabilities
    }

    async fn probe_capabilities(&self) -> Result<NodeCapabilities, SourceError> {
        self.state.lock().capability_probe_count += 1;
        self.begin_call().await?;
        Ok(self.state.lock().capabilities)
    }

    async fn fetch_network_upgrade_activations(
        &self,
    ) -> Result<NetworkUpgradeActivations, SourceError> {
        self.begin_call().await?;
        self.state
            .lock()
            .activations
            .clone()
            .ok_or(SourceError::NodeCapabilityMissing {
                capability: NodeCapability::JsonRpc,
            })
    }

    async fn fetch_storage_mode(&self) -> Result<NodeStorageMode, SourceError> {
        self.begin_call().await?;
        Ok(self.state.lock().storage_mode)
    }

    async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
        self.state.lock().requested_block_heights.push(height);
        self.begin_call().await?;
        let gate = {
            let state = self.state.lock();
            state
                .block_fetch_gate
                .clone()
                .filter(|gate| height > gate.above_height)
        };
        if let Some(gate) = gate {
            gate.requested.notify_one();
            gate.release.notified().await;
        }
        self.state
            .lock()
            .blocks
            .get(&height)
            .cloned()
            .ok_or_else(|| SourceError::BlockUnavailable {
                height,
                reason: "the mock node source holds no block at the requested height".to_owned(),
            })
    }

    async fn fetch_chain_checkpoint(
        &self,
        height: BlockHeight,
        _network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        self.state.lock().requested_checkpoint_heights.push(height);
        self.begin_call().await?;
        self.state
            .lock()
            .checkpoints
            .get(&height)
            .cloned()
            .ok_or_else(|| SourceError::BlockUnavailable {
                height,
                reason: "the mock node source holds no checkpoint at the requested height"
                    .to_owned(),
            })
    }

    async fn tip_id(&self) -> Result<BlockId, SourceError> {
        self.begin_call().await?;
        let tip_fault = self.state.lock().tip_fault.clone();
        self.apply_fault(tip_fault).await?;
        let state = self.state.lock();
        match state.tip {
            MockTip::Id(tip) => Ok(tip),
            MockTip::Height(height) => state
                .blocks
                .get(&height)
                .map(|block| BlockId::new(height, block.hash))
                .ok_or_else(|| SourceError::BlockUnavailable {
                    height,
                    reason: "the mock node source holds no block at its tip height".to_owned(),
                }),
            MockTip::Highest => state
                .blocks
                .last_key_value()
                .map(|(height, block)| BlockId::new(*height, block.hash))
                .ok_or_else(|| SourceError::NodeUnavailable {
                    reason: "the mock node source holds no blocks".to_owned(),
                }),
        }
    }

    async fn fetch_subtree_roots(
        &self,
        protocol: ShieldedProtocol,
        start_index: SubtreeRootIndex,
        max_entries: NonZeroU32,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        self.begin_call().await?;
        let roots = self
            .state
            .lock()
            .subtree_roots
            .as_ref()
            .map(|stored| {
                stored
                    .iter()
                    .filter(|(root_protocol, root)| {
                        *root_protocol == protocol && root.subtree_index >= start_index
                    })
                    .take(usize::try_from(max_entries.get()).unwrap_or(usize::MAX))
                    .map(|(_, root)| root.clone())
                    .collect::<Vec<_>>()
            })
            .ok_or(SourceError::NodeCapabilityMissing {
                capability: NodeCapability::SubtreeRoots,
            })?;
        Ok(SourceSubtreeRoots::new(protocol, start_index, roots))
    }

    async fn fetch_subtree_root_range(
        &self,
        range: SubtreeRootRange,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        let subtree_roots = self
            .fetch_subtree_roots(range.protocol, range.start_index, range.max_entries)
            .await?;
        let expected_count = usize::try_from(range.max_entries.get()).unwrap_or(usize::MAX);
        let has_exact_indices = subtree_roots
            .subtree_roots
            .iter()
            .zip(range)
            .all(|(root, expected_index)| root.subtree_index == expected_index);
        if subtree_roots.protocol != range.protocol
            || subtree_roots.start_index != range.start_index
            || subtree_roots.subtree_roots.len() != expected_count
            || !has_exact_indices
        {
            return Err(SourceError::SubtreeRootsUnavailable {
                protocol: range.protocol,
                start_index: range.start_index,
                reason: format!(
                    "expected {expected_count} contiguous subtree roots, got {}",
                    subtree_roots.subtree_roots.len()
                ),
            });
        }
        Ok(subtree_roots)
    }

    async fn fetch_chain_value_pools_at_tip(&self) -> Result<ChainValuePools, SourceError> {
        self.begin_call().await?;
        self.state
            .lock()
            .chain_value_pools
            .clone()
            .ok_or(SourceError::NodeCapabilityMissing {
                capability: NodeCapability::ChainValuePools,
            })
    }

    async fn fetch_block_value_pool_balances(
        &self,
        _block_id: BlockId,
    ) -> Result<BlockValuePoolBalances, SourceError> {
        self.begin_call().await?;
        Err(SourceError::NodeCapabilityMissing {
            capability: NodeCapability::BlockValuePoolBalances,
        })
    }

    async fn poll_upstream_health(&self) -> Result<UpstreamHealthSnapshot, SourceError> {
        self.begin_call().await?;
        self.state
            .lock()
            .upstream_health
            .clone()
            .ok_or(SourceError::NodeCapabilityMissing {
                capability: NodeCapability::ReadinessProbe,
            })
    }
}

#[async_trait]
impl BroadcastNodeProbe for MockNodeSource {
    async fn probe_capabilities(&self) -> Result<NodeCapabilities, SourceError> {
        NodeSource::probe_capabilities(self).await
    }

    async fn fetch_network_upgrade_activations(
        &self,
    ) -> Result<NetworkUpgradeActivations, SourceError> {
        NodeSource::fetch_network_upgrade_activations(self).await
    }

    async fn holds_block(&self, block: BlockId) -> Result<bool, SourceError> {
        self.begin_call().await?;
        let state = self.state.lock();
        match state.held_blocks_mode {
            HeldBlocksMode::Fixed(holds) => Ok(holds),
            HeldBlocksMode::StoredBlocks => state
                .blocks
                .get(&block.height)
                .map(|stored| stored.hash == block.hash)
                .ok_or_else(|| SourceError::BlockUnavailable {
                    height: block.height,
                    reason: "the mock node source holds no block at the requested height"
                        .to_owned(),
                }),
        }
    }
}

#[async_trait]
impl TransactionBroadcaster for MockNodeSource {
    async fn broadcast_transaction(
        &self,
        raw_transaction: RawTransactionBytes,
    ) -> Result<TransactionBroadcastOutcome, SourceError> {
        self.state.lock().broadcast_attempts += 1;
        self.begin_call().await?;
        let broadcaster = self.state.lock().broadcaster.clone();
        match broadcaster {
            Some(broadcaster) => broadcaster.broadcast_transaction(raw_transaction).await,
            None => Err(SourceError::TransactionBroadcastDisabled),
        }
    }

    async fn standard_fee(&self) -> Result<StandardFee, SourceError> {
        self.begin_call().await?;
        let broadcaster = self.state.lock().broadcaster.clone();
        match broadcaster {
            Some(broadcaster) => broadcaster.standard_fee().await,
            None => Err(SourceError::NodeCapabilityMissing {
                capability: NodeCapability::StandardFee,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{error::Error, num::NonZeroU32, time::Duration};

    use zinder_core::{
        BlockHash, BlockHeight, BlockId, BroadcastAccepted, Network, RawTransactionBytes,
        ShieldedProtocol, SubtreeRootHash, SubtreeRootIndex, SubtreeRootRange,
        TransactionBroadcastOutcome, TransactionId,
    };
    use zinder_source::{
        NodeCapabilities, NodeCapability, NodeSource, NodeStorageMode, SourceBlock,
        SourceChainCursor, SourceChainSegmentLimits, SourceChainUpdate, SourceError,
        SourceSubtreeRoot, TransactionBroadcaster, UpstreamHealthSnapshot,
    };

    use super::{MockNodeFault, MockNodeSource};
    use crate::{ChainFixture, MockTransactionBroadcaster};

    type TestResult = Result<(), Box<dyn Error>>;

    fn chain_blocks(count: u32) -> Vec<SourceBlock> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(count);
        chain
            .blocks()
            .iter()
            .map(|fixture_block| fixture_block.source_block(Network::ZcashRegtest))
            .collect()
    }

    fn limits_after(cursor: SourceChainCursor, max_blocks: u32) -> SourceChainSegmentLimits {
        SourceChainSegmentLimits::new(
            cursor,
            NonZeroU32::new(max_blocks).unwrap_or(NonZeroU32::MIN),
            u64::MAX,
            u64::MAX,
        )
    }

    #[tokio::test]
    async fn from_chain_fixture_serves_blocks_and_reports_the_highest_as_tip() -> TestResult {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
        let source = MockNodeSource::from_chain_fixture(&chain);

        let tip = source.tip_id().await?;

        assert_eq!(Some(tip.height), chain.tip_height());
        assert_eq!(Some(tip.hash), chain.tip_hash());
        assert_eq!(source.fetch_storage_mode().await?, NodeStorageMode::Archive);
        assert_eq!(
            source.fetch_block_at(BlockHeight::new(2)).await?.height,
            BlockHeight::new(2)
        );
        Ok(())
    }

    #[tokio::test]
    async fn default_segment_assembly_stops_at_the_tip_and_the_block_limit() -> TestResult {
        let source = MockNodeSource::from_blocks(chain_blocks(5));
        source.set_tip_height(BlockHeight::new(4));

        let segment = source
            .fetch_chain_segment(limits_after(
                SourceChainCursor::before_height(BlockHeight::new(1)),
                3,
            ))
            .await?;
        let heights = segment
            .updates()
            .iter()
            .filter_map(|update| match update {
                SourceChainUpdate::ConnectedBlock { block, .. } => Some(block.height.value()),
                SourceChainUpdate::RevertedBlock { .. } => None,
            })
            .collect::<Vec<_>>();

        assert_eq!(heights, [1, 2, 3]);
        Ok(())
    }

    #[tokio::test]
    async fn insert_block_and_set_tip_move_a_shared_clone() -> TestResult {
        let blocks = chain_blocks(3);
        let source = MockNodeSource::from_blocks(blocks.iter().take(2).cloned());
        let observer = source.clone();

        assert_eq!(observer.tip_id().await?.height, BlockHeight::new(2));
        source.insert_block(blocks[2].clone());
        assert_eq!(observer.tip_id().await?.height, BlockHeight::new(3));
        source.set_tip(BlockId::new(BlockHeight::new(9), blocks[2].hash));
        assert_eq!(observer.tip_id().await?.height, BlockHeight::new(9));
        Ok(())
    }

    #[tokio::test]
    async fn a_missing_block_is_unavailable_and_recorded() -> TestResult {
        let source = MockNodeSource::from_blocks(chain_blocks(1));

        let missing = source.fetch_block_at(BlockHeight::new(7)).await;

        assert!(matches!(
            missing,
            Err(SourceError::BlockUnavailable { height, .. }) if height == BlockHeight::new(7)
        ));
        assert_eq!(source.requested_block_heights(), [BlockHeight::new(7)]);
        Ok(())
    }

    #[tokio::test]
    async fn unreachable_fails_every_call_and_counts_them() {
        let source = MockNodeSource::unreachable("planned outage");

        let block = source.fetch_block_at(BlockHeight::new(1)).await;
        let tip = source.tip_id().await;
        let broadcast = source
            .broadcast_transaction(RawTransactionBytes::new(vec![1]))
            .await;

        for outcome in [block.map(|_| ()), tip.map(|_| ()), broadcast.map(|_| ())] {
            assert!(matches!(
                outcome,
                Err(SourceError::NodeUnavailable { reason }) if reason == "planned outage"
            ));
        }
        assert_eq!(source.call_count(), 3);
        assert_eq!(source.broadcast_attempts(), 1);
    }

    #[tokio::test]
    async fn clearing_a_fault_restores_the_node() -> TestResult {
        let source = MockNodeSource::from_blocks(chain_blocks(1));
        source.set_fault(Some(MockNodeFault::unavailable("down")));
        assert!(source.tip_id().await.is_err());

        source.set_fault(None);

        assert_eq!(source.tip_id().await?.height, BlockHeight::new(1));
        Ok(())
    }

    #[tokio::test]
    async fn a_rate_limit_fault_names_its_operation() {
        let source = MockNodeSource::empty();
        source.set_fault(Some(MockNodeFault::RateLimited {
            operation: "getblockchaininfo",
        }));

        let outcome = source.fetch_chain_value_pools_at_tip().await;

        assert!(matches!(
            outcome,
            Err(SourceError::NodeRateLimited {
                operation: "getblockchaininfo"
            })
        ));
    }

    #[tokio::test]
    async fn a_hang_fault_stalls_the_call_and_signals_its_start() -> TestResult {
        let source = MockNodeSource::from_blocks(chain_blocks(1));
        source.set_fault(Some(MockNodeFault::Hang));
        let started = source.hang_started();

        let stalled = tokio::time::timeout(Duration::from_millis(50), source.tip_id()).await;

        assert!(stalled.is_err(), "a hanging call must not answer");
        tokio::time::timeout(Duration::from_secs(1), started.notified()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn block_fetch_gate_holds_only_requests_above_its_height() -> TestResult {
        let requested = std::sync::Arc::new(tokio::sync::Notify::new());
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let source = MockNodeSource::from_blocks(chain_blocks(3)).with_block_fetch_gate(
            BlockHeight::new(1),
            std::sync::Arc::clone(&requested),
            std::sync::Arc::clone(&release),
        );

        source.fetch_block_at(BlockHeight::new(1)).await?;
        let gated = tokio::spawn({
            let source = source.clone();
            async move { source.fetch_block_at(BlockHeight::new(2)).await }
        });
        tokio::time::timeout(Duration::from_secs(1), requested.notified()).await?;
        assert!(!gated.is_finished(), "the gated request must wait");
        release.notify_one();

        assert_eq!(gated.await??.height, BlockHeight::new(2));
        Ok(())
    }

    #[tokio::test]
    async fn checkpoints_are_keyed_by_height_and_requests_are_recorded() -> TestResult {
        let tip = BlockId::new(BlockHeight::new(4), chain_blocks(1)[0].hash);
        let checkpoint = zinder_core::CommitmentTreeCheckpoint::new(
            tip,
            0,
            zinder_core::CommitmentTreeFrontiers::default(),
        );
        let source = MockNodeSource::at_tip(tip).with_checkpoints([checkpoint.clone()]);
        let activations = crate::sample_regtest_upgrade_activations();

        let served = source
            .fetch_chain_checkpoint(BlockHeight::new(4), &activations)
            .await?;
        let missing = source
            .fetch_chain_checkpoint(BlockHeight::new(5), &activations)
            .await;

        assert_eq!(served, checkpoint);
        assert!(missing.is_err());
        assert_eq!(
            source.requested_checkpoint_heights(),
            [BlockHeight::new(4), BlockHeight::new(5)]
        );
        Ok(())
    }

    #[tokio::test]
    async fn subtree_roots_filter_by_protocol_start_index_and_limit() -> TestResult {
        let root = |index: u32| {
            SourceSubtreeRoot::new(
                SubtreeRootIndex::new(index),
                SubtreeRootHash::from_bytes([0x51; 32]),
                BlockHeight::new(index + 1),
            )
        };
        let source = MockNodeSource::empty()
            .with_subtree_roots(ShieldedProtocol::Sapling, [root(0), root(1), root(2)]);

        let response = source
            .fetch_subtree_roots(
                ShieldedProtocol::Sapling,
                SubtreeRootIndex::new(1),
                NonZeroU32::MIN,
            )
            .await?;
        let other_protocol = source
            .fetch_subtree_roots(
                ShieldedProtocol::Orchard,
                SubtreeRootIndex::new(0),
                NonZeroU32::MIN,
            )
            .await?;

        assert_eq!(response.subtree_roots, [root(1)]);
        assert_eq!(other_protocol.subtree_roots, []);

        let two_entries = NonZeroU32::new(2).unwrap_or(NonZeroU32::MIN);
        let contiguous = source
            .fetch_subtree_root_range(SubtreeRootRange::new(
                ShieldedProtocol::Sapling,
                SubtreeRootIndex::new(1),
                two_entries,
            ))
            .await?;
        assert_eq!(contiguous.subtree_roots, [root(1), root(2)]);
        assert!(matches!(
            source
                .fetch_subtree_root_range(SubtreeRootRange::new(
                    ShieldedProtocol::Sapling,
                    SubtreeRootIndex::new(2),
                    two_entries,
                ))
                .await,
            Err(SourceError::SubtreeRootsUnavailable { .. })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn unconfigured_data_reports_the_missing_capability() {
        let source = MockNodeSource::empty();
        let block_id = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1u8; 32]));

        assert!(matches!(
            source.fetch_chain_value_pools_at_tip().await,
            Err(SourceError::NodeCapabilityMissing {
                capability: NodeCapability::ChainValuePools
            })
        ));
        assert!(matches!(
            source.fetch_block_value_pool_balances(block_id).await,
            Err(SourceError::NodeCapabilityMissing {
                capability: NodeCapability::BlockValuePoolBalances
            })
        ));
        assert!(matches!(
            source.poll_upstream_health().await,
            Err(SourceError::NodeCapabilityMissing {
                capability: NodeCapability::ReadinessProbe
            })
        ));
        assert!(matches!(
            source
                .fetch_subtree_roots(
                    ShieldedProtocol::Sapling,
                    SubtreeRootIndex::new(0),
                    NonZeroU32::MIN
                )
                .await,
            Err(SourceError::NodeCapabilityMissing {
                capability: NodeCapability::SubtreeRoots
            })
        ));
        assert!(matches!(
            source
                .fetch_subtree_root_range(SubtreeRootRange::new(
                    ShieldedProtocol::Sapling,
                    SubtreeRootIndex::new(0),
                    NonZeroU32::MIN
                ))
                .await,
            Err(SourceError::NodeCapabilityMissing {
                capability: NodeCapability::SubtreeRoots
            })
        ));
        assert_eq!(source.call_count(), 5);
    }

    #[tokio::test]
    async fn upstream_health_follows_the_latest_snapshot() -> TestResult {
        let source = MockNodeSource::empty().with_upstream_health(UpstreamHealthSnapshot::ready(
            "test_probe",
            Some(1),
            Some(1),
            Some(1.0),
        ));
        assert!(source.poll_upstream_health().await?.ready_for_queries);

        source.set_upstream_health(UpstreamHealthSnapshot::not_ready(
            "test_probe",
            "syncing",
            Some(1),
            Some(2),
            Some(0.5),
        ));

        assert!(!source.poll_upstream_health().await?.ready_for_queries);
        Ok(())
    }

    #[tokio::test]
    async fn broadcast_delegates_to_the_broadcaster_and_counts_attempts() -> TestResult {
        let transaction_id = TransactionId::from_bytes([0x05; 32]);
        let source = MockNodeSource::empty()
            .with_capabilities(NodeCapabilities::new([
                NodeCapability::TransactionBroadcast,
            ])?)
            .with_broadcaster(MockTransactionBroadcaster::accepted(transaction_id));

        let outcome = source
            .broadcast_transaction(RawTransactionBytes::new(vec![7]))
            .await?;

        assert!(matches!(
            outcome,
            TransactionBroadcastOutcome::Accepted(BroadcastAccepted { transaction_id: accepted })
                if accepted == transaction_id
        ));
        assert_eq!(source.broadcast_attempts(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn broadcast_without_a_broadcaster_is_disabled() {
        let source = MockNodeSource::empty();

        let outcome = source
            .broadcast_transaction(RawTransactionBytes::new(vec![7]))
            .await;

        assert!(matches!(
            outcome,
            Err(SourceError::TransactionBroadcastDisabled)
        ));
    }

    #[tokio::test]
    async fn tip_fault_fails_tip_calls_without_failing_upstream_health() -> TestResult {
        let tip = BlockId::new(
            BlockHeight::new(1),
            zinder_core::BlockHash::from_bytes([1u8; 32]),
        );
        let source = MockNodeSource::at_tip(tip)
            .with_upstream_health(UpstreamHealthSnapshot::ready(
                "test_probe",
                Some(1),
                Some(1),
                Some(1.0),
            ))
            .with_tip_fault(MockNodeFault::unavailable("tip outage"));

        assert!(matches!(
            source.tip_id().await,
            Err(SourceError::NodeUnavailable { reason }) if reason == "tip outage"
        ));
        assert!(matches!(
            source.probe_tip_id().await,
            Err(SourceError::NodeUnavailable { reason }) if reason == "tip outage"
        ));
        assert!(source.poll_upstream_health().await?.ready_for_queries);

        source.set_tip_fault(None);
        assert_eq!(source.probe_tip_id().await?, tip);
        Ok(())
    }

    #[tokio::test]
    async fn node_source_probe_capabilities_counts_probes_and_applies_faults() -> TestResult {
        let caps = NodeCapabilities::new([NodeCapability::TipId, NodeCapability::JsonRpc])?;
        let source = MockNodeSource::empty().with_capabilities(caps);

        assert_eq!(NodeSource::probe_capabilities(&source).await?, caps);
        assert_eq!(source.capability_probe_count(), 1);

        source.set_fault(Some(MockNodeFault::unavailable("offline")));
        assert!(matches!(
            NodeSource::probe_capabilities(&source).await,
            Err(SourceError::NodeUnavailable { reason }) if reason == "offline"
        ));
        assert_eq!(source.capability_probe_count(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn holds_block_checks_stored_blocks_or_explicit_override() -> TestResult {
        let blocks = chain_blocks(2);
        let block_0 = blocks[0].clone();
        let block_1 = blocks[1].clone();
        let block_0_id = BlockId::new(block_0.height, block_0.hash);
        let tip = BlockId::new(block_1.height, block_1.hash);
        let mismatched = BlockId::new(
            block_1.height,
            zinder_core::BlockHash::from_bytes([0xffu8; 32]),
        );
        let missing = BlockId::new(
            BlockHeight::new(9),
            zinder_core::BlockHash::from_bytes([0x09u8; 32]),
        );

        let block_backed = MockNodeSource::from_blocks(blocks);
        assert!(zinder_source::BroadcastNodeProbe::holds_block(&block_backed, tip).await?);
        assert!(!zinder_source::BroadcastNodeProbe::holds_block(&block_backed, mismatched).await?);
        assert!(matches!(
            zinder_source::BroadcastNodeProbe::holds_block(&block_backed, missing).await,
            Err(SourceError::BlockUnavailable { height, .. }) if height == BlockHeight::new(9)
        ));

        let tip_only = MockNodeSource::at_tip(tip);
        assert!(zinder_source::BroadcastNodeProbe::holds_block(&tip_only, missing).await?);
        let refused_override = tip_only.with_holds_block(false);
        assert!(!zinder_source::BroadcastNodeProbe::holds_block(&refused_override, tip).await?);

        let after_insert = MockNodeSource::at_tip(tip);
        after_insert.insert_block(block_0);
        assert!(zinder_source::BroadcastNodeProbe::holds_block(&after_insert, block_0_id).await?);
        assert!(matches!(
            zinder_source::BroadcastNodeProbe::holds_block(&after_insert, mismatched).await,
            Err(SourceError::BlockUnavailable { height, .. }) if height == block_1.height
        ));
        assert!(matches!(
            zinder_source::BroadcastNodeProbe::holds_block(&after_insert, missing).await,
            Err(SourceError::BlockUnavailable { height, .. }) if height == BlockHeight::new(9)
        ));

        let after_replace = MockNodeSource::at_tip(tip);
        after_replace.replace_blocks([block_1]);
        assert!(zinder_source::BroadcastNodeProbe::holds_block(&after_replace, tip).await?);
        assert!(matches!(
            zinder_source::BroadcastNodeProbe::holds_block(&after_replace, mismatched).await,
            Ok(false)
        ));
        assert!(matches!(
            zinder_source::BroadcastNodeProbe::holds_block(&after_replace, missing).await,
            Err(SourceError::BlockUnavailable { height, .. }) if height == BlockHeight::new(9)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn faulted_requests_record_attempted_block_and_checkpoint_heights() {
        let source = MockNodeSource::empty().with_capabilities(NodeCapabilities::default());
        source.set_fault(Some(MockNodeFault::unavailable("offline")));
        let activations = zinder_core::NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        let block_id = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1u8; 32]));

        assert!(matches!(
            source.fetch_block_at(BlockHeight::new(3)).await,
            Err(SourceError::NodeUnavailable { ref reason }) if reason == "offline"
        ));
        assert!(matches!(
            source
                .fetch_chain_checkpoint(BlockHeight::new(5), &activations)
                .await,
            Err(SourceError::NodeUnavailable { ref reason }) if reason == "offline"
        ));
        assert!(matches!(
            source
                .fetch_subtree_root_range(SubtreeRootRange::new(
                    ShieldedProtocol::Sapling,
                    SubtreeRootIndex::new(0),
                    NonZeroU32::MIN,
                ))
                .await,
            Err(SourceError::NodeUnavailable { ref reason }) if reason == "offline"
        ));
        assert!(matches!(
            source.fetch_block_value_pool_balances(block_id).await,
            Err(SourceError::NodeUnavailable { ref reason }) if reason == "offline"
        ));
        assert_eq!(source.requested_block_heights(), [BlockHeight::new(3)]);
        assert_eq!(source.requested_checkpoint_heights(), [BlockHeight::new(5)]);
        assert_eq!(source.call_count(), 4);
    }
}
