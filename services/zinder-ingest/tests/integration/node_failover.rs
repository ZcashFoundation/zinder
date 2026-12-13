#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

use std::{
    collections::BTreeMap,
    num::NonZeroU32,
    path::Path,
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use parking_lot::Mutex;
use serde_json::json;
use tempfile::tempdir;
use tokio::{sync::Notify, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, CommitmentTreeCheckpoint, ConsensusBranchId, Network,
    NetworkUpgradeActivation, NetworkUpgradeActivations, ShieldedProtocol, SubtreeRootIndex,
    SubtreeRootRange,
};
use zinder_ingest::{
    CanonicalConstructionError, CanonicalFollowConfig, CanonicalFollower, CanonicalWriterConfig,
    CanonicalWriterError, EndpointAdmission, EndpointExclusion, FailoverReadiness,
    IneligibleReason, IngestError, MempoolReadyGate, NodeEndpointAdmissions, NodeEndpointState,
    NodeFailover, NodeFailoverPolicy, REQUIRED_INGEST_NODE_CAPABILITIES,
    RetainedHistoryRequirement, RetainedHistoryShortfall, admit_canonical_store,
    check_single_endpoint_genesis, check_single_endpoint_retained_history, follow_canonical_tip,
    follow_canonical_tip_with_control, mempool_ready_channel, read_ready_store_summary,
    spawn_node_endpoint_monitor, spawn_upstream_health_probe_task,
};
use zinder_proto::v1::ingest::CanonicalWriterStatusResponse;
use zinder_runtime::{
    ActiveNodeEndpoint, ComposedReadiness, Readiness, ReadinessCause, ReadinessInput,
    emit_runtime_error,
};
use zinder_source::{
    NodeAuth, NodeCapabilities, NodeCapability, NodeSet, NodeSource, NodeStorageMode, SourceBlock,
    SourceChainCursor, SourceChainSegment, SourceChainSegmentLimits, SourceError, SourceKnownTip,
    SourceSubtreeRoots, UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK,
    UpstreamHealthSnapshot, ZebraJsonRpcSource,
};
use zinder_store::{CanonicalReadyStoreSummary, RocksDbCanonicalStore};
use zinder_testkit::{
    JsonRpcTestServer, LogCapture, RpcReply, method, sample_regtest_upgrade_activations,
};

use crate::common::construction_fixture::multi_block_writer_config;

use super::canonical_follow::{
    RecordingParseableSource, block_id, checkpoints_for_parseable_chain,
    construction_source_with_completed_subtrees, forked_parseable_chain, parseable_chain,
    parseable_multi_block_chain, publish_parseable_store,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// How an endpoint answers every call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
    None,
    /// Every call fails as `node_unreachable`.
    Unreachable,
    /// Every call fails as `stream_disconnected`.
    StreamDisconnected,
    /// Every call waits forever, as a black-holed host does.
    Hangs,
}

/// The call that ends an endpoint's startup check, which hands a permit to
/// the endpoint that must answer after it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FinalCall {
    Probe,
    StorageMode,
    /// The block read at this height.
    Block(BlockHeight),
}

/// Permits capability discovery takes first, and how many.
type ProbeGate = (Arc<tokio::sync::Semaphore>, u32);

/// The call that hands a permit out, and where.
type PermitRelease = (FinalCall, Arc<tokio::sync::Semaphore>);

/// The block read that waits, and the permits it waits for.
type BlockReadGate = (BlockHeight, Arc<tokio::sync::Semaphore>);

/// The storage-mode read, by count, that waits, and the permits it waits
/// for.
type StorageReadGate = (usize, Arc<tokio::sync::Semaphore>);

#[derive(Clone, Copy, Debug)]
enum ConstructionFault {
    WarmingUp,
    Disconnected,
    TransportReset,
    RateLimited,
    ProtocolMismatch,
    Reorg,
}

/// The status tonic reports when the node closes a busy HTTP/2 connection
/// under an in-flight `GetBlock` call.
const TRANSPORT_RESET_REASON: &str = "Zebra indexer GetBlock failed: code: 'The service is currently unavailable', message: \"h2 protocol error: error reading a body from connection\"";

impl ConstructionFault {
    fn error(self) -> SourceError {
        match self {
            Self::WarmingUp => SourceError::NodeUnavailable {
                reason: "node is warming up".to_owned(),
            },
            Self::TransportReset => SourceError::NodeUnavailable {
                reason: TRANSPORT_RESET_REASON.to_owned(),
            },
            Self::Disconnected => SourceError::ChainTipStreamUnavailable {
                reason: "connection lost".to_owned(),
            },
            Self::RateLimited => SourceError::NodeRateLimited {
                operation: "getblock",
            },
            Self::ProtocolMismatch => SourceError::SourceProtocolMismatch {
                reason: "bad block metadata",
            },
            Self::Reorg => SourceError::BlockReorgDuringFetch {
                height: BlockHeight::new(2),
                reason: "parent block changed",
            },
        }
    }
}

struct PipelinedConstructionFault {
    metrics: PrometheusHandle,
    head_started: Notify,
    later_segment_ready: Notify,
    failure_started: AtomicBool,
    saw_buffered_segment: AtomicBool,
    head_cancelled: AtomicBool,
}

struct StalledFetch<'a>(&'a AtomicBool);

impl Drop for StalledFetch<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl PipelinedConstructionFault {
    async fn fetch(
        &self,
        source: &RecordingParseableSource,
        height: BlockHeight,
        limits: SourceChainSegmentLimits,
    ) -> Result<SourceChainSegment, SourceError> {
        match height.value() {
            5 => {
                let _stalled = StalledFetch(&self.head_cancelled);
                self.head_started.notify_one();
                std::future::pending().await
            }
            7 => {
                if !self.failure_started.swap(true, Ordering::SeqCst) {
                    self.later_segment_ready.notified().await;
                    // Heights 1–4 have been emitted. With 5 stalled and all
                    // fetches past 9 held, only segment 9 can be buffered.
                    while !self
                        .metrics
                        .render()
                        .lines()
                        .any(|line| line == "zinder_ingest_source_segment_reassembly_segments 1")
                    {
                        tokio::task::yield_now().await;
                    }
                    self.saw_buffered_segment.store(true, Ordering::SeqCst);
                }
                Err(ConstructionFault::Disconnected.error())
            }
            9 => {
                self.head_started.notified().await;
                let segment = source.fetch_chain_segment(limits).await?;
                self.later_segment_ready.notify_one();
                Ok(segment)
            }
            11.. => std::future::pending().await,
            _ => source.fetch_chain_segment(limits).await,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum VerificationRead {
    Checkpoint(BlockHeight),
    Roots(SubtreeRootRange),
}

/// A node endpoint with switchable faults over a parseable fixture chain.
#[derive(Clone)]
struct FailoverEndpoint {
    chain: RecordingParseableSource,
    capabilities: NodeCapabilities,
    activations: NetworkUpgradeActivations,
    /// Replaces `activations` in every later answer once set.
    advertised_activations: Arc<Mutex<Option<NetworkUpgradeActivations>>>,
    genesis_hash: BlockHash,
    storage_mode: Arc<Mutex<Result<NodeStorageMode, &'static str>>>,
    fault: Arc<Mutex<Fault>>,
    /// Holds discovery until the other endpoint finishes its admission reads.
    probe_gate: Option<Arc<Notify>>,
    /// Opens the other endpoint's probe gate after the last admission read.
    admission_read_done: Option<Arc<Notify>>,
    /// Makes the upstream health check wait forever.
    health_hangs: Arc<AtomicBool>,
    /// Delay before the upstream health check answers.
    health_delay: Arc<Mutex<Duration>>,
    /// Blocks above this height are unavailable.
    blocks_unavailable_above: Arc<Mutex<Option<BlockHeight>>>,
    /// Replaces `storage_mode` once a block at this height is read, as a
    /// node that prunes while ingest prepares that block.
    prune_on_block_read: Arc<Mutex<Option<(BlockHeight, NodeStorageMode)>>>,
    /// Every height whose block was read, in order.
    block_reads: Arc<Mutex<Vec<BlockHeight>>>,
    /// Storage-mode reads answered so far.
    storage_reads: Arc<std::sync::atomic::AtomicUsize>,
    /// Fails a storage-mode read that follows a block read, as a node that
    /// drops its connection once ingest has read a block but before it
    /// commits.
    fail_storage_after_block_read: Arc<AtomicBool>,
    /// Fails every upgrade-table read.
    fail_activation_reads: Arc<AtomicBool>,
    /// Whether a block was read since the last storage-mode read.
    block_read_since_storage: Arc<AtomicBool>,
    /// Capability discovery first takes this many permits, so the endpoint
    /// answers only after the endpoints that hand them out.
    probe_waits_for: Arc<Mutex<Option<ProbeGate>>>,
    /// Hands one permit out as the named call returns.
    releases_after: Arc<Mutex<Option<PermitRelease>>>,
    /// The block read at this height waits for a permit before it answers.
    block_read_gate: Arc<Mutex<Option<BlockReadGate>>>,
    /// Cancels the token as the storage-mode read with this count answers,
    /// a passing answer included.
    cancel_on_storage_read: Arc<Mutex<Option<(usize, CancellationToken)>>>,
    /// The storage-mode read with this count waits for a permit before it
    /// reads the reported storage.
    storage_read_gate: Arc<Mutex<Option<StorageReadGate>>>,
    ready: Arc<AtomicBool>,
    construction_segment_fault: Option<ConstructionFault>,
    construction_checkpoint_fault: Option<ConstructionFault>,
    construction_checkpoint_hang: Option<BlockHeight>,
    construction_subtree_fault: Option<SubtreeRootRange>,
    verification_requests: Arc<Mutex<Vec<VerificationRead>>>,
    construction_requests: Arc<Mutex<Vec<SourceChainSegmentLimits>>>,
    construction_tip_source: Option<ZebraJsonRpcSource>,
    tip_source: Option<ZebraJsonRpcSource>,
    pipelined_construction_fault: Option<Arc<PipelinedConstructionFault>>,
    require_cancelled_prefetch: Option<Arc<PipelinedConstructionFault>>,
}

impl FailoverEndpoint {
    fn serving(blocks: &BTreeMap<BlockHeight, SourceBlock>, tip_height: u32) -> TestResult<Self> {
        let activations = sample_regtest_upgrade_activations();
        let chain = RecordingParseableSource::new(
            blocks.clone(),
            checkpoints_for_parseable_chain(blocks, &activations)?,
            BlockHeight::new(tip_height),
        );
        Self::from_chain(chain, activations)
    }

    fn from_chain(
        chain: RecordingParseableSource,
        activations: NetworkUpgradeActivations,
    ) -> TestResult<Self> {
        Ok(Self {
            chain,
            capabilities: NodeCapabilities::new(
                REQUIRED_INGEST_NODE_CAPABILITIES
                    .iter()
                    .copied()
                    .chain([NodeCapability::ChainValuePools]),
            )?,
            activations,
            advertised_activations: Arc::new(Mutex::new(None)),
            genesis_hash: Network::ZcashRegtest.genesis_hash(),
            storage_mode: Arc::new(Mutex::new(Ok(NodeStorageMode::Archive))),
            fault: Arc::new(Mutex::new(Fault::None)),
            probe_gate: None,
            admission_read_done: None,
            health_hangs: Arc::new(AtomicBool::new(false)),
            health_delay: Arc::new(Mutex::new(Duration::ZERO)),
            blocks_unavailable_above: Arc::new(Mutex::new(None)),
            prune_on_block_read: Arc::new(Mutex::new(None)),
            block_reads: Arc::new(Mutex::new(Vec::new())),
            storage_reads: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            fail_storage_after_block_read: Arc::new(AtomicBool::new(false)),
            fail_activation_reads: Arc::new(AtomicBool::new(false)),
            block_read_since_storage: Arc::new(AtomicBool::new(false)),
            probe_waits_for: Arc::new(Mutex::new(None)),
            releases_after: Arc::new(Mutex::new(None)),
            block_read_gate: Arc::new(Mutex::new(None)),
            cancel_on_storage_read: Arc::new(Mutex::new(None)),
            storage_read_gate: Arc::new(Mutex::new(None)),
            ready: Arc::new(AtomicBool::new(true)),
            construction_segment_fault: None,
            construction_checkpoint_fault: None,
            construction_checkpoint_hang: None,
            construction_subtree_fault: None,
            verification_requests: Arc::default(),
            construction_requests: Arc::default(),
            construction_tip_source: None,
            tip_source: None,
            pipelined_construction_fault: None,
            require_cancelled_prefetch: None,
        })
    }

    fn set_unreachable(&self, unreachable: bool) {
        self.set_fault(if unreachable {
            Fault::Unreachable
        } else {
            Fault::None
        });
    }

    fn set_fault(&self, fault: Fault) {
        *self.fault.lock() = fault;
    }

    fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::SeqCst);
    }

    /// Hands its permit out when `call` returns, if it is the final call.
    fn release_after(&self, call: FinalCall) {
        let release = self.releases_after.lock().clone();
        if let Some((final_call, permits)) = release
            && final_call == call
        {
            permits.add_permits(1);
        }
    }

    async fn answer(&self) -> Result<(), SourceError> {
        let fault = *self.fault.lock();
        match fault {
            Fault::None => Ok(()),
            Fault::Unreachable => Err(SourceError::NodeUnavailable {
                reason: "connection refused".to_owned(),
            }),
            Fault::StreamDisconnected => Err(SourceError::ChainTipStreamUnavailable {
                reason: "stream reset".to_owned(),
            }),
            Fault::Hangs => std::future::pending().await,
        }
    }
}

#[async_trait]
impl NodeSource for FailoverEndpoint {
    fn capabilities(&self) -> NodeCapabilities {
        self.capabilities
    }

    async fn probe_capabilities(&self) -> Result<NodeCapabilities, SourceError> {
        if let Some(fault) = &self.require_cancelled_prefetch
            && fault.failure_started.load(Ordering::SeqCst)
            && !fault.head_cancelled.load(Ordering::SeqCst)
        {
            return Err(SourceError::SourceProtocolMismatch {
                reason: "standby admission began before the stalled primary fetch finished",
            });
        }
        if let Some(gate) = &self.probe_gate {
            gate.notified().await;
        }
        let waits_for = self.probe_waits_for.lock().clone();
        if let Some((permits, count)) = waits_for {
            let _released =
                permits
                    .acquire_many(count)
                    .await
                    .map_err(|_| SourceError::NodeUnavailable {
                        reason: "probe gate closed".to_owned(),
                    })?;
        }
        self.answer().await?;
        self.release_after(FinalCall::Probe);
        Ok(self.capabilities)
    }

    async fn fetch_network_upgrade_activations(
        &self,
    ) -> Result<NetworkUpgradeActivations, SourceError> {
        self.answer().await?;
        if self.fail_activation_reads.load(Ordering::SeqCst) {
            return Err(SourceError::NodeUnavailable {
                reason: "connection refused".to_owned(),
            });
        }
        Ok(self
            .advertised_activations
            .lock()
            .clone()
            .unwrap_or_else(|| self.activations.clone()))
    }

    async fn fetch_storage_mode(&self) -> Result<NodeStorageMode, SourceError> {
        self.answer().await?;
        // A real read waits on the network, so other tasks run first.
        tokio::task::yield_now().await;
        let read = self.storage_reads.fetch_add(1, Ordering::SeqCst) + 1;
        let gate = self.storage_read_gate.lock().clone();
        if let Some((at, permits)) = gate
            && at == read
        {
            let _opened = permits
                .acquire()
                .await
                .map_err(|_| SourceError::NodeUnavailable {
                    reason: "storage gate closed".to_owned(),
                })?;
        }
        let cancel_on = self.cancel_on_storage_read.lock().clone();
        if let Some((at, cancel)) = cancel_on
            && at == read
        {
            cancel.cancel();
        }
        if self.block_read_since_storage.swap(false, Ordering::SeqCst)
            && self.fail_storage_after_block_read.load(Ordering::SeqCst)
        {
            return Err(SourceError::NodeUnavailable {
                reason: "connection refused".to_owned(),
            });
        }
        if let Some(done) = &self.admission_read_done {
            done.notify_one();
        }
        let storage_mode = *self.storage_mode.lock();
        self.release_after(FinalCall::StorageMode);
        storage_mode.map_err(|reason| SourceError::NodeUnavailable {
            reason: reason.to_owned(),
        })
    }

    async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
        self.answer().await?;
        if height == BlockHeight::new(0) {
            self.release_after(FinalCall::Block(height));
            if let Some(done) = &self.admission_read_done {
                done.notify_one();
            }
            return Ok(SourceBlock {
                network: Network::ZcashRegtest,
                height,
                hash: self.genesis_hash,
                parent_hash: BlockHash::from_bytes([0; 32]),
                block_time_seconds: 0,
                raw_block_bytes: Vec::new(),
            });
        }
        let unavailable_above = *self.blocks_unavailable_above.lock();
        if unavailable_above.is_some_and(|limit| height > limit) {
            return Err(SourceError::BlockUnavailable {
                height,
                reason: "block not yet available".to_owned(),
            });
        }
        self.block_reads.lock().push(height);
        self.block_read_since_storage.store(true, Ordering::SeqCst);
        // A pruned Zakura 1.8.6 node keeps genesis and fails `getblock`
        // below its horizon.
        if let Ok(NodeStorageMode::Pruned {
            earliest_retained_height,
        }) = *self.storage_mode.lock()
            && height < earliest_retained_height
        {
            return Err(SourceError::BlockUnavailable {
                height,
                reason: "Block not found".to_owned(),
            });
        }
        let block = self.chain.fetch_block_at(height).await;
        self.release_after(FinalCall::Block(height));
        let gate = self.block_read_gate.lock().clone();
        if let Some((at, permits)) = gate
            && at == height
        {
            let _opened = permits
                .acquire()
                .await
                .map_err(|_| SourceError::NodeUnavailable {
                    reason: "block gate closed".to_owned(),
                })?;
        }
        let mut prune_on_read = self.prune_on_block_read.lock();
        if let Some((at, pruned)) = *prune_on_read
            && at == height
        {
            *self.storage_mode.lock() = Ok(pruned);
            *prune_on_read = None;
        }
        block
    }

    async fn fetch_chain_segment(
        &self,
        limits: SourceChainSegmentLimits,
    ) -> Result<SourceChainSegment, SourceError> {
        self.answer().await?;
        if let Some(height) = limits.cursor.next_connected_height() {
            self.construction_requests.lock().push(limits);
            if let Some(fault) = &self.pipelined_construction_fault {
                return fault.fetch(&self.chain, height, limits).await;
            }
            if height >= BlockHeight::new(2)
                && let Some(source) = &self.construction_tip_source
            {
                let _tip = source.tip_id().await?;
            }
            if height >= BlockHeight::new(2)
                && let Some(fault) = self.construction_segment_fault
            {
                return Err(fault.error());
            }
        }
        self.chain.fetch_chain_segment(limits).await
    }

    async fn fetch_chain_checkpoint(
        &self,
        height: BlockHeight,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, SourceError> {
        self.answer().await?;
        self.verification_requests
            .lock()
            .push(VerificationRead::Checkpoint(height));
        if self.construction_checkpoint_hang == Some(height) {
            return std::future::pending().await;
        }
        if let Some(fault) = self.construction_checkpoint_fault {
            return Err(fault.error());
        }
        self.chain
            .fetch_chain_checkpoint(height, network_upgrade_activations)
            .await
    }

    async fn tip_id(&self) -> Result<BlockId, SourceError> {
        self.answer().await?;
        if let Some(source) = &self.tip_source {
            return source.tip_id().await;
        }
        self.chain.tip_id().await
    }

    async fn fetch_subtree_root_range(
        &self,
        range: SubtreeRootRange,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        self.answer().await?;
        self.verification_requests
            .lock()
            .push(VerificationRead::Roots(range));
        if self.construction_subtree_fault == Some(range) {
            return Err(ConstructionFault::Disconnected.error());
        }
        self.chain.fetch_subtree_root_range(range).await
    }

    async fn poll_upstream_health(&self) -> Result<UpstreamHealthSnapshot, SourceError> {
        if self.health_hangs.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let health_delay = *self.health_delay.lock();
        tokio::time::sleep(health_delay).await;
        self.answer().await?;
        Ok(if self.ready.load(Ordering::SeqCst) {
            UpstreamHealthSnapshot::ready(
                UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK,
                None,
                None,
                None,
            )
        } else {
            UpstreamHealthSnapshot::not_ready(
                UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK,
                "syncing",
                None,
                None,
                None,
            )
        })
    }
}

fn fast_policy() -> NodeFailoverPolicy {
    NodeFailoverPolicy {
        standby_evaluation_interval: Duration::from_millis(20),
        switch_check_timeout: Duration::from_secs(1),
        ..NodeFailoverPolicy::default()
    }
}

/// A canonical store published to height 2, settled at height 1, over the
/// four-block fixture chain.
struct PublishedStore {
    blocks: BTreeMap<BlockHeight, SourceBlock>,
    store: RocksDbCanonicalStore,
    _directory: tempfile::TempDir,
}

async fn published_store() -> TestResult<PublishedStore> {
    let directory = tempdir()?;
    let (blocks, store) = publish_fixture_store(&directory.path().join("canonical")).await?;
    Ok(PublishedStore {
        blocks,
        store,
        _directory: directory,
    })
}

/// Height the long fixture store is published to.
const LONG_STORE_TIP: u32 = 8;

/// The long fixture store's recovery floor: its settled tip, height 6, minus
/// its two-block window.
const LONG_STORE_RECOVERY_FLOOR: u32 = 4;

/// A canonical store published to height 8, settled at height 6 with a
/// two-block window, over a 12-block chain, so its recovery floor, height
/// 4, sits above its first retained height.
async fn published_long_store() -> TestResult<PublishedStore> {
    let directory = tempdir()?;
    let blocks = parseable_chain(12)?;
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let builder_source = RecordingParseableSource::new(
        blocks.clone(),
        checkpoints_for_parseable_chain(&blocks, &activations)?,
        BlockHeight::new(12),
    );
    let published: BTreeMap<_, _> = blocks
        .range(..=BlockHeight::new(LONG_STORE_TIP))
        .map(|(height, block)| (*height, block.clone()))
        .collect();
    let store = publish_parseable_store(
        &builder_source,
        &published,
        activations,
        &directory.path().join("canonical"),
        2,
        BlockHeight::new(LONG_STORE_TIP - 2),
    )
    .await?;
    Ok(PublishedStore {
        blocks,
        store,
        _directory: directory,
    })
}

/// Publishes the [`PublishedStore`] fixture at `store_path`, without a
/// writer-admitted schedule revision.
async fn publish_fixture_store(
    store_path: &Path,
) -> TestResult<(BTreeMap<BlockHeight, SourceBlock>, RocksDbCanonicalStore)> {
    let blocks = parseable_multi_block_chain()?;
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let builder_source = RecordingParseableSource::new(
        blocks.clone(),
        checkpoints_for_parseable_chain(&blocks, &activations)?,
        BlockHeight::new(4),
    );
    let published: BTreeMap<_, _> = blocks
        .range(..=BlockHeight::new(2))
        .map(|(height, block)| (*height, block.clone()))
        .collect();
    let store = publish_parseable_store(
        &builder_source,
        &published,
        activations,
        store_path,
        2,
        BlockHeight::new(1),
    )
    .await?;
    Ok((blocks, store))
}

/// One failover run: the policy, whether `[node.health]` gates readiness,
/// and the height the follower stops at.
#[derive(Clone, Copy)]
struct FailoverRun {
    policy: NodeFailoverPolicy,
    gates_node_source_input: bool,
    target_height: u32,
}

impl FailoverRun {
    fn to_height(target_height: u32) -> Self {
        Self {
            policy: fast_policy(),
            gates_node_source_input: false,
            target_height,
        }
    }
}

/// Admitted endpoints with a running standby monitor.
struct StartedFailover {
    nodes: NodeSet<FailoverEndpoint>,
    failover: NodeFailover,
    readiness: Readiness,
    composed: ComposedReadiness,
    activations: Arc<NetworkUpgradeActivations>,
    cancel: CancellationToken,
    monitor: JoinHandle<()>,
}

impl StartedFailover {
    async fn start(endpoints: Vec<FailoverEndpoint>, run: FailoverRun) -> TestResult<Self> {
        Self::start_for_store(endpoints, run, None).await
    }

    /// Admits `endpoints` against the READY `store`, as ingest does before
    /// following it.
    async fn start_for_store(
        endpoints: Vec<FailoverEndpoint>,
        run: FailoverRun,
        store: Option<&CanonicalReadyStoreSummary>,
    ) -> TestResult<Self> {
        let mut endpoints = endpoints.into_iter();
        let primary = endpoints.next().ok_or("the node list needs [node]")?;
        let (nodes, switch) = NodeSet::new(primary, endpoints);
        let admissions =
            NodeEndpointAdmissions::admit(&nodes, Network::ZcashRegtest, store).await?;
        let readiness = Readiness::default();
        let required_inputs: &[ReadinessInput] = if run.gates_node_source_input {
            &[ReadinessInput::NodeSource]
        } else {
            &[]
        };
        let composed = ComposedReadiness::new(readiness.clone(), required_inputs);
        let (failover, monitor) = NodeFailover::new(
            nodes.clone(),
            switch,
            &admissions,
            run.policy,
            FailoverReadiness {
                readiness: composed.clone(),
                gates_node_source_input: run.gates_node_source_input,
            },
        );
        let activations = Arc::new(sample_regtest_upgrade_activations());
        let cancel = CancellationToken::new();
        let monitor =
            spawn_node_endpoint_monitor(monitor, Arc::clone(&activations), cancel.clone());
        Ok(Self {
            nodes,
            failover,
            readiness,
            composed,
            activations,
            cancel,
            monitor,
        })
    }

    fn follower(&self, target_height: u32) -> CanonicalFollower<'_, NodeSet<FailoverEndpoint>> {
        self.follower_with_mempool_gate(target_height, None)
    }

    fn follower_with_mempool_gate(
        &self,
        target_height: u32,
        mempool_ready_gate: Option<MempoolReadyGate>,
    ) -> CanonicalFollower<'_, NodeSet<FailoverEndpoint>> {
        CanonicalFollower::new(
            &self.nodes,
            Arc::clone(&self.activations),
            CanonicalFollowConfig {
                request_timeout: Duration::from_secs(5),
                poll_interval: Duration::ZERO,
                lag_threshold_blocks: 0,
                target_height: Some(BlockHeight::new(target_height)),
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(1),
                mempool_ready_gate,
                max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: Some(self.failover.clone()),
                retained_history_check_interval: None,
                source_tip_wake: None,
            },
            &self.composed,
            &self.cancel,
        )
    }

    /// A follower that also checks its node's retained history every
    /// `interval`, as the ingest runtime configures it.
    fn follower_checking_retained_history(
        &self,
        target_height: u32,
        interval: Duration,
    ) -> CanonicalFollower<'_, NodeSet<FailoverEndpoint>> {
        CanonicalFollower::new(
            &self.nodes,
            Arc::clone(&self.activations),
            CanonicalFollowConfig {
                request_timeout: Duration::from_secs(5),
                poll_interval: Duration::ZERO,
                lag_threshold_blocks: 0,
                target_height: Some(BlockHeight::new(target_height)),
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(1),
                mempool_ready_gate: None,
                max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: Some(self.failover.clone()),
                retained_history_check_interval: Some(interval),
                source_tip_wake: None,
            },
            &self.composed,
            &self.cancel,
        )
    }

    async fn stop(self) -> TestResult<FailoverOutcomeHandles> {
        self.cancel.cancel();
        self.monitor.await?;
        Ok(FailoverOutcomeHandles {
            failover: self.failover,
            readiness: self.readiness,
            composed: self.composed,
        })
    }
}

struct FailoverOutcomeHandles {
    failover: NodeFailover,
    readiness: Readiness,
    composed: ComposedReadiness,
}

struct FailoverOutcome {
    store: RocksDbCanonicalStore,
    failover: NodeFailover,
    readiness: Readiness,
    composed: ComposedReadiness,
}

/// Admits `endpoints`, starts the standby monitor, and follows to the run's
/// target height with failover enabled.
async fn follow_with_failover(
    store: RocksDbCanonicalStore,
    endpoints: Vec<FailoverEndpoint>,
    run: FailoverRun,
    before_follow: impl FnOnce(),
) -> TestResult<FailoverOutcome> {
    let started = StartedFailover::start(endpoints, run).await?;
    before_follow();
    let follow_outcome = tokio::time::timeout(
        Duration::from_secs(30),
        Box::pin(follow_canonical_tip(
            store,
            started.follower(run.target_height),
        )),
    )
    .await;
    let FailoverOutcomeHandles {
        failover,
        readiness,
        composed,
    } = started.stop().await?;
    Ok(FailoverOutcome {
        store: follow_outcome??,
        failover,
        readiness,
        composed,
    })
}

struct ConstructionRun {
    outcome: Result<RocksDbCanonicalStore, CanonicalWriterError>,
    failover: Option<NodeFailover>,
    readiness: Readiness,
}

async fn run_construction(
    path: &Path,
    primary: FailoverEndpoint,
    fallback: Option<FailoverEndpoint>,
) -> TestResult<ConstructionRun> {
    run_construction_with_pipeline(path, primary, fallback, NonZeroU32::MIN, NonZeroU32::MIN).await
}

async fn run_construction_with_pipeline(
    path: &Path,
    primary: FailoverEndpoint,
    fallback: Option<FailoverEndpoint>,
    blocks_per_segment: NonZeroU32,
    in_flight_requests: NonZeroU32,
) -> TestResult<ConstructionRun> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let mut config = multi_block_writer_config(path.to_owned(), Arc::clone(&activations), true);
    config
        .construction
        .pipeline_limits
        .source_segment_max_blocks = blocks_per_segment;
    config
        .construction
        .pipeline_limits
        .source_fetch_max_in_flight_requests = in_flight_requests;
    run_construction_config(config, primary, fallback).await
}

async fn run_construction_config(
    mut config: CanonicalWriterConfig,
    primary: FailoverEndpoint,
    fallback: Option<FailoverEndpoint>,
) -> TestResult<ConstructionRun> {
    let (nodes, switch) = NodeSet::new(primary, fallback);
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[]);
    let activations = Arc::clone(&config.construction.network_upgrade_activations);
    let failover = if nodes.has_fallbacks() {
        let admissions = NodeEndpointAdmissions::admit(&nodes, Network::ZcashRegtest, None).await?;
        Some(
            NodeFailover::new(
                nodes.clone(),
                switch,
                &admissions,
                fast_policy(),
                FailoverReadiness {
                    readiness: composed.clone(),
                    gates_node_source_input: false,
                },
            )
            .0,
        )
    } else {
        None
    };
    config.follow.node_failover.clone_from(&failover);
    let outcome = Box::pin(admit_canonical_store(
        &nodes,
        activations,
        &config,
        &composed,
        &CancellationToken::new(),
    ))
    .await;
    Ok(ConstructionRun {
        outcome,
        failover,
        readiness,
    })
}

#[tokio::test]
async fn construction_switches_mid_build_and_publishes_the_same_digest() -> TestResult {
    let directory = tempdir()?;
    let blocks = parseable_multi_block_chain()?;
    let baseline = run_construction(
        &directory.path().join("baseline"),
        FailoverEndpoint::serving(&blocks, 3)?,
        None,
    )
    .await?
    .outcome?;
    let mut primary = FailoverEndpoint::serving(&blocks, 3)?;
    primary.construction_segment_fault = Some(ConstructionFault::WarmingUp);
    let primary_requests = Arc::clone(&primary.construction_requests);
    let fallback = FailoverEndpoint::serving(&blocks, 4)?;
    let fallback_requests = Arc::clone(&fallback.construction_requests);
    let ConstructionRun {
        outcome, readiness, ..
    } = run_construction(&directory.path().join("failover"), primary, Some(fallback)).await?;
    let switched = outcome?;
    assert_eq!(switched.event_fence().visible_tip(), block_id(&blocks, 2)?);
    assert_eq!(
        switched.event_fence().sequence_digest(),
        baseline.event_fence().sequence_digest()
    );
    assert_eq!(
        primary_requests
            .lock()
            .first()
            .and_then(|request| request.cursor.next_connected_height()),
        Some(BlockHeight::new(1))
    );
    assert_eq!(
        primary_requests
            .lock()
            .iter()
            .filter(|request| request.cursor.next_connected_height() == Some(BlockHeight::new(2)))
            .count(),
        5
    );
    assert_eq!(
        fallback_requests
            .lock()
            .iter()
            .filter_map(|request| request.cursor.next_connected_height())
            .collect::<Vec<_>>(),
        vec![BlockHeight::new(2)]
    );
    assert_eq!(
        readiness.report().active_node,
        Some(ActiveNodeEndpoint { position: 1 })
    );
    Ok(())
}

#[tokio::test]
async fn construction_recovers_with_pending_and_completed_prefetch() -> TestResult {
    let directory = tempdir()?;
    let blocks = forked_parseable_chain(&BTreeMap::new(), 1, 14, 37)?;
    let blocks_per_segment = NonZeroU32::MIN.saturating_add(1);
    let in_flight_requests = NonZeroU32::MIN.saturating_add(2);
    let baseline = run_construction_with_pipeline(
        &directory.path().join("baseline"),
        FailoverEndpoint::serving(&blocks, 14)?,
        None,
        blocks_per_segment,
        in_flight_requests,
    )
    .await?
    .outcome?;

    let recorder = PrometheusBuilder::new().build_recorder();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let fault = Arc::new(PipelinedConstructionFault {
        metrics: recorder.handle(),
        head_started: Notify::new(),
        later_segment_ready: Notify::new(),
        failure_started: AtomicBool::new(false),
        saw_buffered_segment: AtomicBool::new(false),
        head_cancelled: AtomicBool::new(false),
    });
    let mut primary = FailoverEndpoint::serving(&blocks, 14)?;
    primary.pipelined_construction_fault = Some(Arc::clone(&fault));
    let mut standby = FailoverEndpoint::serving(&blocks, 13)?;
    standby.require_cancelled_prefetch = Some(Arc::clone(&fault));
    let standby_requests = Arc::clone(&standby.construction_requests);
    let built = run_construction_with_pipeline(
        &directory.path().join("failover"),
        primary,
        Some(standby),
        blocks_per_segment,
        in_flight_requests,
    )
    .await?;

    assert!(fault.saw_buffered_segment.load(Ordering::SeqCst));
    assert_eq!(
        built.outcome?.event_fence().sequence_digest(),
        baseline.event_fence().sequence_digest()
    );
    let requests = standby_requests.lock();
    let first = requests
        .first()
        .ok_or("standby did not fetch any segments")?;
    assert_eq!(
        first.cursor,
        SourceChainCursor::at_block(block_id(&blocks, 4)?)
    );
    assert_eq!(
        first.known_tip,
        Some(SourceKnownTip::new(BlockHeight::new(13), 1))
    );
    let mut requested_heights = requests
        .iter()
        .filter_map(|request| {
            request
                .cursor
                .next_connected_height()
                .map(|height| (height, request))
        })
        .flat_map(|(start, request)| {
            start.value()..start.value() + request.max_connected_blocks.get()
        })
        .collect::<Vec<_>>();
    drop(requests);
    requested_heights.sort_unstable();
    assert_eq!(requested_heights, (5..=13).collect::<Vec<_>>());
    Ok(())
}

#[tokio::test]
async fn construction_does_not_switch_on_a_malformed_tip_reply() -> TestResult {
    let directory = tempdir()?;
    let blocks = parseable_multi_block_chain()?;
    let server = JsonRpcTestServer::start([
        method("getbestblockheightandhash").reply(RpcReply::result(json!({ "height": "two" })))
    ])?;
    let mut primary = FailoverEndpoint::serving(&blocks, 3)?;
    primary.construction_tip_source = Some(ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::None,
        Duration::from_secs(5),
    )?);
    let standby = FailoverEndpoint::serving(&blocks, 4)?;
    let standby_requests = Arc::clone(&standby.construction_requests);
    let path = directory.path().join("canonical");
    let built = run_construction(&path, primary, Some(standby)).await?;
    assert!(matches!(
        built.outcome,
        Err(CanonicalWriterError::Construction(
            CanonicalConstructionError::Source {
                source: IngestError::SourceRequestFailed { attempt: 1, source, .. },
            }
        )) if matches!(
            *source,
            SourceError::SourceProtocolMismatch {
                reason: "getbestblockheightandhash returned an invalid tip object",
            }
        )
    ));
    assert_eq!(server.requests()?.len(), 1);
    assert!(standby_requests.lock().is_empty());
    assert_eq!(
        built.readiness.report().active_node,
        Some(ActiveNodeEndpoint { position: 0 })
    );
    assert!(!path.exists());
    Ok(())
}

#[tokio::test]
async fn construction_does_not_revisit_a_failed_endpoint_without_progress() -> TestResult {
    let directory = tempdir()?;
    let blocks = parseable_multi_block_chain()?;
    let mut primary = FailoverEndpoint::serving(&blocks, 3)?;
    let mut standby = FailoverEndpoint::serving(&blocks, 4)?;
    primary.construction_segment_fault = Some(ConstructionFault::Disconnected);
    standby.construction_segment_fault = Some(ConstructionFault::Disconnected);
    let standby_requests = Arc::clone(&standby.construction_requests);
    let path = directory.path().join("canonical");
    let built = Box::pin(run_construction(&path, primary, Some(standby))).await?;
    assert!(matches!(
        built.outcome,
        Err(CanonicalWriterError::Construction(
            CanonicalConstructionError::Source {
                source: IngestError::SourceRetryDeadlineExceeded { .. },
            }
        ))
    ));
    assert_eq!(standby_requests.lock().len(), 5);
    assert_eq!(
        built.readiness.report().active_node,
        Some(ActiveNodeEndpoint { position: 1 })
    );
    assert!(!path.exists());
    Ok(())
}

#[tokio::test]
async fn construction_switches_if_the_final_checkpoint_read_fails() -> TestResult {
    let directory = tempdir()?;
    let blocks = parseable_multi_block_chain()?;
    let mut primary = FailoverEndpoint::serving(&blocks, 3)?;
    primary.construction_checkpoint_fault = Some(ConstructionFault::Disconnected);
    let fallback = FailoverEndpoint::serving(&blocks, 4)?;
    let fallback_requests = Arc::clone(&fallback.construction_requests);
    let built =
        run_construction(&directory.path().join("canonical"), primary, Some(fallback)).await?;
    assert_eq!(
        built.outcome?.event_fence().visible_tip(),
        block_id(&blocks, 2)?
    );
    assert_eq!(
        built.readiness.report().active_node,
        Some(ActiveNodeEndpoint { position: 1 })
    );
    assert!(fallback_requests.lock().is_empty());
    Ok(())
}

fn completed_subtree_build_config(
    path: &Path,
    activations: Arc<NetworkUpgradeActivations>,
) -> CanonicalWriterConfig {
    let mut config = multi_block_writer_config(path.to_owned(), activations, false);
    config.checkpoint_height = Some(BlockHeight::new(2));
    config.construction.request_timeout = Duration::from_millis(100);
    config
}

#[tokio::test(start_paused = true)]
async fn construction_restarts_every_final_verification_read_on_the_standby() -> TestResult {
    let directory = tempdir()?;
    let (source, activations) = construction_source_with_completed_subtrees()?;
    let endpoint = || FailoverEndpoint::from_chain(source.clone(), activations.as_ref().clone());
    let config = |name| {
        completed_subtree_build_config(&directory.path().join(name), Arc::clone(&activations))
    };
    let baseline = run_construction_config(config("baseline"), endpoint()?, None)
        .await?
        .outcome?;
    let sapling = SubtreeRootRange::new(
        ShieldedProtocol::Sapling,
        SubtreeRootIndex::new(0),
        NonZeroU32::MIN,
    );
    let orchard = SubtreeRootRange::new(
        ShieldedProtocol::Orchard,
        SubtreeRootIndex::new(0),
        NonZeroU32::MIN,
    );
    let build_tip = BlockHeight::new(4);

    for (name, fail_at_checkpoint) in [("root-outage", false), ("checkpoint-timeout", true)] {
        let mut primary = endpoint()?;
        if fail_at_checkpoint {
            primary.construction_checkpoint_hang = Some(build_tip);
        } else {
            primary.construction_subtree_fault = Some(orchard);
        }
        let primary_reads = Arc::clone(&primary.verification_requests);
        let standby = endpoint()?;
        let standby_reads = Arc::clone(&standby.verification_requests);
        let built = run_construction_config(config(name), primary, Some(standby)).await?;
        let switched = built.outcome?;
        assert_eq!(
            built.readiness.report().active_node,
            Some(ActiveNodeEndpoint { position: 1 })
        );
        assert_eq!(
            switched.event_fence().sequence_digest(),
            baseline.event_fence().sequence_digest()
        );
        for range in [sapling, orchard] {
            let roots = switched.subtree_roots(range)?;
            assert_eq!(roots.len(), 1);
            assert_eq!(roots, baseline.subtree_roots(range)?);
        }
        let mut expected_primary_reads = vec![
            VerificationRead::Checkpoint(BlockHeight::new(2)),
            VerificationRead::Roots(sapling),
        ];
        if fail_at_checkpoint {
            expected_primary_reads.push(VerificationRead::Roots(orchard));
        }
        let retried_read = if fail_at_checkpoint {
            VerificationRead::Checkpoint(build_tip)
        } else {
            VerificationRead::Roots(orchard)
        };
        expected_primary_reads.extend([retried_read; 5]);
        assert_eq!(primary_reads.lock().as_slice(), expected_primary_reads);
        assert_eq!(
            standby_reads.lock().as_slice(),
            &[
                VerificationRead::Roots(sapling),
                VerificationRead::Roots(orchard),
                VerificationRead::Checkpoint(build_tip),
            ]
        );
    }
    Ok(())
}

#[tokio::test]
async fn follower_switches_when_the_node_reports_no_blocks_in_state() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let run = FailoverRun::to_height(4);
    let threshold = run.policy.transport_failures_before_switch.get();
    let recorder = PrometheusBuilder::new().build_recorder();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let server = JsonRpcTestServer::start([method("getbestblockheightandhash")
        .reply_with(|_| RpcReply::error_with_code(-1, "No blocks in state"))])?;
    let mut primary = FailoverEndpoint::serving(&blocks, 2)?;
    primary.tip_source = Some(ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::None,
        Duration::from_secs(5),
    )?);
    let standby = FailoverEndpoint::serving(&blocks, 4)?;
    let followed = follow_with_failover(store, vec![primary, standby], run, || {}).await?;
    assert_eq!(followed.failover.active_position(), 1);
    assert_eq!(
        followed.store.event_fence().visible_tip(),
        block_id(&blocks, 4)?
    );
    let metrics = recorder.handle().render();
    assert!(
        metrics.lines().any(|line| line
            == format!(
                "zinder_ingest_canonical_source_recoveries_total{{failure_class=\"node_unreachable\"}} {threshold}"
            )),
        "{metrics}"
    );
    Ok(())
}

#[tokio::test]
async fn construction_exhausts_final_checkpoint_retries_without_a_standby() -> TestResult {
    let directory = tempdir()?;
    let blocks = parseable_multi_block_chain()?;
    let mut primary = FailoverEndpoint::serving(&blocks, 3)?;
    primary.construction_checkpoint_fault = Some(ConstructionFault::Disconnected);
    let path = directory.path().join("canonical");
    let built = run_construction(&path, primary, None).await?;
    assert!(matches!(
        built.outcome,
        Err(CanonicalWriterError::Construction(CanonicalConstructionError::Source {
            source: IngestError::SourceRetryDeadlineExceeded { operation, .. },
        })) if operation == "fetch fixed-tip checkpoint"
    ));
    assert!(!path.exists());
    Ok(())
}

#[tokio::test]
async fn construction_refuses_a_divergent_build_tip_or_a_pruned_standby() -> TestResult {
    let directory = tempdir()?;
    let blocks = parseable_multi_block_chain()?;
    let fork = forked_parseable_chain(&blocks, 1, 4, 37)?;
    let wrong_tip = FailoverEndpoint::serving(&fork, 4)?;
    let pruned = FailoverEndpoint::serving(&blocks, 4)?;
    *pruned.storage_mode.lock() = Ok(pruned_from(0));
    let missing_tip = FailoverEndpoint::serving(&blocks, 4)?;
    *missing_tip.blocks_unavailable_above.lock() = Some(BlockHeight::new(1));
    for (name, standby, reason) in [
        ("forked", wrong_tip, IneligibleReason::BuildTipMismatch),
        ("missing", missing_tip, IneligibleReason::BuildTipMismatch),
        (
            "pruned",
            pruned,
            IneligibleReason::Refused(EndpointExclusion::Pruned),
        ),
    ] {
        assert_construction_refuses_standby(
            &directory.path().join(name),
            &blocks,
            standby,
            NodeEndpointState::Ineligible(reason),
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn construction_refuses_a_lagging_or_malformed_standby() -> TestResult {
    let directory = tempdir()?;
    let blocks = parseable_multi_block_chain()?;
    let server = JsonRpcTestServer::start([
        method("getbestblockheightandhash").reply(RpcReply::result(json!({ "height": "two" })))
    ])?;
    let mut malformed = FailoverEndpoint::serving(&blocks, 4)?;
    malformed.tip_source = Some(ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::None,
        Duration::from_secs(5),
    )?);
    for (name, standby, reason) in [
        (
            "lagging",
            FailoverEndpoint::serving(&blocks, 1)?,
            IneligibleReason::Lagging,
        ),
        ("malformed", malformed, IneligibleReason::ProtocolMismatch),
    ] {
        assert_construction_refuses_standby(
            &directory.path().join(name),
            &blocks,
            standby,
            NodeEndpointState::Ineligible(reason),
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn construction_respects_startup_exclusions_for_standbys() -> TestResult {
    let directory = tempdir()?;
    let blocks = parseable_multi_block_chain()?;
    let mut wrong_genesis = FailoverEndpoint::serving(&blocks, 4)?;
    wrong_genesis.genesis_hash = Network::ZcashTestnet.genesis_hash();
    let other_schedule = FailoverEndpoint::serving(&blocks, 4)?;
    *other_schedule.advertised_activations.lock() =
        Some(with_future_upgrade(&other_schedule.activations)?);
    let mut pruned = FailoverEndpoint::serving(&blocks, 4)?;
    pruned.capabilities = archive_capabilities_withheld(pruned.capabilities)?;
    *pruned.storage_mode.lock() = Ok(pruned_from(0));
    for (name, standby, exclusion) in [
        (
            "wrong-network",
            wrong_genesis,
            EndpointExclusion::GenesisMismatch,
        ),
        (
            "other-schedule",
            other_schedule,
            EndpointExclusion::ScheduleConflict,
        ),
        ("pruned", pruned, EndpointExclusion::Pruned),
    ] {
        assert_construction_refuses_standby(
            &directory.path().join(name),
            &blocks,
            standby,
            NodeEndpointState::Excluded(exclusion),
        )
        .await?;
    }
    Ok(())
}

async fn assert_construction_refuses_standby(
    path: &Path,
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    mut standby: FailoverEndpoint,
    expected: NodeEndpointState,
) -> TestResult {
    let mut primary = FailoverEndpoint::serving(blocks, 3)?;
    if matches!(expected, NodeEndpointState::Excluded(_)) {
        let gate = Arc::new(Notify::new());
        primary.probe_gate = Some(Arc::clone(&gate));
        standby.admission_read_done = Some(gate);
    }
    primary.construction_segment_fault = Some(ConstructionFault::Disconnected);
    let built = run_construction(path, primary, Some(standby)).await?;
    assert!(matches!(
        built.outcome,
        Err(CanonicalWriterError::Construction(
            CanonicalConstructionError::Source {
                source: IngestError::SourceRetryDeadlineExceeded { .. },
            },
        ))
    ));
    let failover = built
        .failover
        .ok_or("construction requires configured failover")?;
    assert_eq!(
        failover.endpoint_states(),
        vec![NodeEndpointState::Active, expected]
    );
    assert!(!path.exists());
    Ok(())
}

#[tokio::test]
async fn construction_exits_when_transport_retries_expire_without_a_standby() -> TestResult {
    let directory = tempdir()?;
    let blocks = parseable_multi_block_chain()?;
    let mut primary = FailoverEndpoint::serving(&blocks, 3)?;
    primary.construction_segment_fault = Some(ConstructionFault::Disconnected);
    let path = directory.path().join("canonical");
    let built = run_construction(&path, primary, None).await?;
    assert!(matches!(
        built.outcome,
        Err(CanonicalWriterError::Construction(
            CanonicalConstructionError::Source {
                source: IngestError::SourceRetryDeadlineExceeded { .. },
            }
        ))
    ));
    assert!(!path.exists());
    Ok(())
}

/// The fatal ingest log of a construction that ran out of retries names the
/// failed request, its heights, its attempts, and the transport status.
#[tokio::test]
async fn construction_fatal_log_names_the_request_heights_attempts_and_transport_cause()
-> TestResult {
    let directory = tempdir()?;
    let blocks = parseable_multi_block_chain()?;
    let mut primary = FailoverEndpoint::serving(&blocks, 3)?;
    primary.construction_segment_fault = Some(ConstructionFault::TransportReset);
    let path = directory.path().join("canonical");
    let built = run_construction(&path, primary, None).await?;
    let Err(error) = built.outcome else {
        return Err("construction must fail after the transport retries expire".into());
    };

    let capture = LogCapture::install_for_target("zinder::ingest");
    let exit = emit_runtime_error(zinder_ingest::runtime::SERVICE, &error);
    let logged = capture
        .events()
        .iter()
        .find(|event| event.field("event") == Some("ingest_run_failed"))
        .and_then(|event| event.field("error").map(str::to_owned))
        .ok_or("the fatal ingest event must carry an error field")?;

    assert_eq!(exit, ExitCode::FAILURE);
    assert_eq!(
        logged,
        format!(
            "canonical construction source pipeline failed: ingest source retry deadline \
             exceeded during fetch source chain segment for heights 2 through 2 after 5 \
             attempts: upstream node is unavailable: {TRANSPORT_RESET_REASON}"
        )
    );
    Ok(())
}

#[tokio::test]
async fn construction_does_not_switch_on_protocol_chain_or_rate_limit_failures() -> TestResult {
    let directory = tempdir()?;
    let blocks = parseable_multi_block_chain()?;
    for (name, fault) in [
        ("protocol", ConstructionFault::ProtocolMismatch),
        ("reorg", ConstructionFault::Reorg),
        ("rate-limited", ConstructionFault::RateLimited),
    ] {
        let path = directory.path().join(name);
        let mut primary = FailoverEndpoint::serving(&blocks, 3)?;
        primary.construction_segment_fault = Some(fault);
        let standby = FailoverEndpoint::serving(&blocks, 4)?;
        let requests = Arc::clone(&standby.construction_requests);
        let built = run_construction(&path, primary, Some(standby)).await?;
        let Err(CanonicalWriterError::Construction(CanonicalConstructionError::Source { source })) =
            built.outcome
        else {
            return Err("expected a construction source failure".into());
        };
        if matches!(fault, ConstructionFault::RateLimited) {
            assert!(matches!(
                source,
                IngestError::SourceRetryDeadlineExceeded { .. }
            ));
        } else {
            let IngestError::SourceRequestFailed { source: error, .. } = source else {
                return Err("unexpected construction failure".into());
            };
            assert_eq!(
                error.upstream_classification(),
                fault.error().upstream_classification()
            );
        }
        assert_eq!(
            built.readiness.report().active_node,
            Some(ActiveNodeEndpoint { position: 0 })
        );
        assert!(requests.lock().is_empty());
        assert!(!path.exists());
    }
    Ok(())
}

#[tokio::test]
async fn follower_switches_after_three_unreachable_recoveries_and_keeps_appending() -> TestResult {
    let recorder = PrometheusBuilder::new().build_recorder();
    let recorded_metrics = recorder.handle();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let primary = FailoverEndpoint::serving(&blocks, 2)?;
    let fallback = FailoverEndpoint::serving(&blocks, 4)?;
    let failing_primary = primary.clone();

    let FailoverOutcome {
        store,
        failover,
        readiness,
        ..
    } = follow_with_failover(
        store,
        vec![primary, fallback],
        FailoverRun::to_height(4),
        || failing_primary.set_unreachable(true),
    )
    .await?;

    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 4)?);
    assert_eq!(failover.active_position(), 1);
    assert_eq!(
        readiness.report().active_node,
        Some(ActiveNodeEndpoint { position: 1 })
    );
    let rendered = recorded_metrics.render();
    assert!(
        rendered.lines().any(|line| line.starts_with(
            "zinder_ingest_node_endpoint_switches_total{from_position=\"0\",to_position=\"1\",failure_class=\"node_unreachable\"} 1"
        )),
        "{rendered}"
    );
    assert!(rendered.contains("zinder_ingest_node_endpoint_active{position=\"1\"} 1"));
    Ok(())
}

/// A lagging standby is skipped: the follower stays on its endpoint and
/// resumes once that endpoint recovers.
#[tokio::test]
async fn follower_stays_on_its_endpoint_when_the_standby_lags() -> TestResult {
    stays_on_the_active_endpoint(
        |blocks| FailoverEndpoint::serving(blocks, 1),
        IneligibleReason::Lagging,
    )
    .await
}

/// A standby on another branch at or below the settled tip is skipped, so a
/// switch never parks the writer on a fork deeper than its window.
#[tokio::test]
async fn follower_stays_on_its_endpoint_when_the_standby_diverged_below_settlement() -> TestResult {
    stays_on_the_active_endpoint(
        |blocks| FailoverEndpoint::serving(&forked_parseable_chain(blocks, 1, 4, 37)?, 4),
        IneligibleReason::DivergedAtOrBelowSettlement,
    )
    .await
}

async fn stays_on_the_active_endpoint(
    make_standby: impl FnOnce(&BTreeMap<BlockHeight, SourceBlock>) -> TestResult<FailoverEndpoint>,
    expected: IneligibleReason,
) -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let primary = FailoverEndpoint::serving(&blocks, 4)?;
    let standby = make_standby(&blocks)?;
    let recovering_primary = primary.clone();

    let FailoverOutcome {
        store, failover, ..
    } = follow_with_failover(
        store,
        vec![primary, standby],
        FailoverRun::to_height(4),
        move || {
            recovering_primary.set_unreachable(true);
            tokio::spawn(async move {
                // The third failed recovery, which attempts the switch,
                // follows two production backoffs.
                tokio::time::sleep(Duration::from_secs(5)).await;
                recovering_primary.set_unreachable(false);
            });
        },
    )
    .await?;

    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 4)?);
    assert_eq!(failover.active_position(), 0);
    assert_eq!(
        failover.endpoint_states().get(1).copied(),
        Some(NodeEndpointState::Ineligible(expected))
    );
    Ok(())
}

/// A standby that shares the settled tip but not the visible tip takes over
/// only when no standby holds the visible tip, and the switch then replaces
/// the diverged suffix within the reorg window.
#[tokio::test]
async fn standby_holding_the_visible_tip_wins_over_a_diverged_one() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let diverged_chain = forked_parseable_chain(&blocks, 2, 4, 41)?;
    let primary = FailoverEndpoint::serving(&blocks, 2)?;
    let diverged = FailoverEndpoint::serving(&diverged_chain, 4)?;
    let holding = FailoverEndpoint::serving(&blocks, 4)?;
    let failing_primary = primary.clone();

    let FailoverOutcome {
        store, failover, ..
    } = follow_with_failover(
        store,
        vec![primary, diverged, holding],
        FailoverRun::to_height(4),
        || failing_primary.set_unreachable(true),
    )
    .await?;

    assert_eq!(failover.active_position(), 2);
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 4)?);
    Ok(())
}

#[tokio::test]
async fn a_diverged_standby_takes_over_when_it_is_the_only_one() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let diverged_chain = forked_parseable_chain(&blocks, 2, 4, 43)?;
    let primary = FailoverEndpoint::serving(&blocks, 2)?;
    let diverged = FailoverEndpoint::serving(&diverged_chain, 4)?;
    let failing_primary = primary.clone();

    let FailoverOutcome {
        store, failover, ..
    } = follow_with_failover(
        store,
        vec![primary, diverged],
        FailoverRun::to_height(4),
        || failing_primary.set_unreachable(true),
    )
    .await?;

    assert_eq!(failover.active_position(), 1);
    assert_eq!(
        store.event_fence().visible_tip(),
        block_id(&diverged_chain, 4)?
    );
    assert_eq!(store.displaced_block_count()?, 1);
    Ok(())
}

/// A reachable endpoint that reports not ready past the bound is left at the
/// top of a follow iteration, without any source error.
#[tokio::test]
async fn sustained_not_ready_switches_at_the_top_of_an_iteration() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let primary = FailoverEndpoint::serving(&blocks, 2)?;
    let fallback = FailoverEndpoint::serving(&blocks, 4)?;
    let unready_primary = primary.clone();

    let FailoverOutcome {
        store, failover, ..
    } = follow_with_failover(
        store,
        vec![primary, fallback],
        FailoverRun {
            policy: NodeFailoverPolicy {
                upstream_not_ready_before_switch: Duration::from_millis(100),
                ..fast_policy()
            },
            ..FailoverRun::to_height(4)
        },
        || unready_primary.set_ready(false),
    )
    .await?;

    assert_eq!(failover.active_position(), 1);
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 4)?);
    Ok(())
}

#[tokio::test]
async fn startup_reads_from_the_first_admitted_endpoint() -> TestResult {
    let blocks = parseable_multi_block_chain()?;
    let unreachable = FailoverEndpoint::serving(&blocks, 4)?;
    unreachable.set_unreachable(true);
    let admitted = FailoverEndpoint::serving(&blocks, 4)?;
    let (nodes, _switch) = NodeSet::new(unreachable, [admitted]);

    let admissions = NodeEndpointAdmissions::admit(&nodes, Network::ZcashRegtest, None).await?;

    assert_eq!(admissions.active_position(), 1);
    assert!(matches!(
        admissions.verdicts().next(),
        Some((0, EndpointAdmission::Unreachable(_)))
    ));
    Ok(())
}

/// Only positive evidence excludes an endpoint; a storage mode the node did
/// not report leaves it unreachable, to be evaluated again.
#[tokio::test]
async fn startup_excludes_endpoints_only_on_positive_evidence() -> TestResult {
    let blocks = parseable_multi_block_chain()?;
    let primary = FailoverEndpoint::serving(&blocks, 4)?;
    // Admission returns once `[node]` is admitted, so `[node]` waits for a
    // permit from each fallback's final call. A fallback hands its permit
    // out in the poll that also decides its verdict, so every verdict lands
    // before `[node]` answers.
    let permits = Arc::new(tokio::sync::Semaphore::new(0));
    *primary.probe_waits_for.lock() = Some((Arc::clone(&permits), 5));
    let mut pruned = FailoverEndpoint::serving(&blocks, 4)?;
    pruned.capabilities = archive_capabilities_withheld(pruned.capabilities)?;
    *pruned.storage_mode.lock() = Ok(pruned_from(0));
    let mut unreported = FailoverEndpoint::serving(&blocks, 4)?;
    unreported.capabilities = archive_capabilities_withheld(unreported.capabilities)?;
    *unreported.storage_mode.lock() = Err("getblockchaininfo timed out");
    let mut wrong_network = FailoverEndpoint::serving(&blocks, 4)?;
    wrong_network.genesis_hash = Network::ZcashTestnet.genesis_hash();
    let mut other_schedule = FailoverEndpoint::serving(&blocks, 4)?;
    other_schedule.activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let mut without_tree_state = FailoverEndpoint::serving(&blocks, 4)?;
    without_tree_state.capabilities = NodeCapabilities::new(
        without_tree_state
            .capabilities
            .iter()
            .filter(|capability| *capability != NodeCapability::TreeState),
    )?;
    for (endpoint, final_call) in [
        (&pruned, FinalCall::StorageMode),
        (&unreported, FinalCall::StorageMode),
        (&wrong_network, FinalCall::Block(BlockHeight::new(0))),
        (&other_schedule, FinalCall::Block(BlockHeight::new(0))),
        (&without_tree_state, FinalCall::Probe),
    ] {
        *endpoint.releases_after.lock() = Some((final_call, Arc::clone(&permits)));
    }
    let (nodes, _switch) = NodeSet::new(
        primary,
        [
            pruned,
            unreported,
            wrong_network,
            other_schedule,
            without_tree_state,
        ],
    );

    let admissions = NodeEndpointAdmissions::admit(&nodes, Network::ZcashRegtest, None).await?;
    let labels = admissions
        .verdicts()
        .map(|(_, verdict)| verdict.label())
        .collect::<Vec<_>>();

    assert_eq!(admissions.active_position(), 0);
    assert_eq!(
        labels,
        [
            "admitted",
            EndpointExclusion::Pruned.label(),
            "unreachable",
            EndpointExclusion::GenesisMismatch.label(),
            EndpointExclusion::ScheduleConflict.label(),
            EndpointExclusion::CapabilityMissing(NodeCapability::TreeState).label(),
        ]
    );
    Ok(())
}

/// Only `[node]` may bring a table other than the store's admitted revision.
///
/// A fallback that would remove a pending activation never becomes active,
/// so it cannot rewrite the schedule while `[node]` is unreachable.
#[tokio::test]
async fn startup_refuses_a_fallback_that_would_change_the_admitted_schedule() -> TestResult {
    let PublishedStore {
        blocks,
        mut store,
        _directory: directory,
    } = published_store().await?;
    let store_activations = sample_regtest_upgrade_activations();
    store.admit_network_upgrade_schedule(&store_activations)?;
    assert!(read_ready_store_summary(&directory.path().join("absent"))?.is_none());
    let store_summary = read_ready_store_summary(&directory.path().join("canonical"))?
        .ok_or("the store is READY")?;
    assert!(store_summary.follows_activations(&store_activations));
    let older_table = NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        store_activations
            .activations()
            .split_last()
            .map_or_default(|(_, older)| older.to_vec()),
    )?;
    let unreachable_primary = || -> TestResult<FailoverEndpoint> {
        let primary = FailoverEndpoint::serving(&blocks, 4)?;
        primary.set_unreachable(true);
        Ok(primary)
    };
    let older_fallback = || -> TestResult<FailoverEndpoint> {
        let mut fallback = FailoverEndpoint::serving(&blocks, 4)?;
        fallback.activations = older_table.clone();
        Ok(fallback)
    };

    let (only_older, _switch) = NodeSet::new(unreachable_primary()?, [older_fallback()?]);
    let refusal =
        NodeEndpointAdmissions::admit(&only_older, Network::ZcashRegtest, Some(&store_summary))
            .await
            .err()
            .ok_or("an older fallback must not start ingest")?;
    let message = refusal.to_string();
    assert!(message.contains("position 1: excluded"), "{message}");

    let (with_matching, _switch) = NodeSet::new(
        unreachable_primary()?,
        [older_fallback()?, FailoverEndpoint::serving(&blocks, 4)?],
    );
    let admissions =
        NodeEndpointAdmissions::admit(&with_matching, Network::ZcashRegtest, Some(&store_summary))
            .await?;
    assert_eq!(admissions.active_position(), 2);
    assert_eq!(
        admissions
            .verdicts()
            .nth(1)
            .map(|(_, verdict)| verdict.label()),
        Some(EndpointExclusion::ScheduleConflict.label())
    );

    let mut older_primary = FailoverEndpoint::serving(&blocks, 4)?;
    older_primary.activations = older_table;
    let (primary_changes, _switch) =
        NodeSet::new(older_primary, [FailoverEndpoint::serving(&blocks, 4)?]);
    let admissions = NodeEndpointAdmissions::admit(
        &primary_changes,
        Network::ZcashRegtest,
        Some(&store_summary),
    )
    .await?;
    assert_eq!(admissions.active_position(), 0);
    Ok(())
}

/// A fallback that answers before `[node]` with the new table `[node]` also
/// brings stays a standby: the store's revision is compared only for the
/// endpoint that becomes active.
#[tokio::test]
async fn startup_keeps_a_fallback_that_advertises_the_new_table_node_brings() -> TestResult {
    let PublishedStore {
        blocks,
        mut store,
        _directory: directory,
    } = published_store().await?;
    let store_activations = sample_regtest_upgrade_activations();
    store.admit_network_upgrade_schedule(&store_activations)?;
    let store_summary = read_ready_store_summary(&directory.path().join("canonical"))?
        .ok_or("the store is READY")?;
    let upgraded_table = with_future_upgrade(&store_activations)?;
    let mut upgraded_primary = FailoverEndpoint::serving(&blocks, 4)?;
    upgraded_primary.activations = upgraded_table.clone();
    // `[node]` answers only after the fallback's final call decided it: the
    // takeover check's read of the store's visible tip, height 2.
    let permits = Arc::new(tokio::sync::Semaphore::new(0));
    *upgraded_primary.probe_waits_for.lock() = Some((Arc::clone(&permits), 1));
    let mut upgraded_fallback = FailoverEndpoint::serving(&blocks, 4)?;
    upgraded_fallback.activations = upgraded_table;
    *upgraded_fallback.releases_after.lock() =
        Some((FinalCall::Block(BlockHeight::new(2)), permits));
    let (nodes, _switch) = NodeSet::new(upgraded_primary, [upgraded_fallback]);

    let admissions =
        NodeEndpointAdmissions::admit(&nodes, Network::ZcashRegtest, Some(&store_summary)).await?;

    assert_eq!(admissions.active_position(), 0);
    assert!(matches!(
        admissions.verdicts().nth(1),
        Some((1, EndpointAdmission::Admitted(_)))
    ));
    Ok(())
}

/// `table` with one more upgrade, activating far above every fixture tip.
fn with_future_upgrade(table: &NetworkUpgradeActivations) -> TestResult<NetworkUpgradeActivations> {
    let mut activations = table.activations().to_vec();
    activations.push(NetworkUpgradeActivation {
        branch_id: ConsensusBranchId::new(0x0fed_cba9),
        activation_height: BlockHeight::new(1_000_000),
        name: "FutureUpgrade".to_owned(),
    });
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        activations,
    )?)
}

/// A fallback must match the writer's schedule even when the READY store
/// still sits at the staging path.
#[tokio::test]
async fn startup_refuses_a_fallback_that_would_revise_the_staged_store_schedule() -> TestResult {
    let directory = tempdir()?;
    let storage_path = directory.path().join("canonical");
    let (blocks, staged_store) =
        publish_fixture_store(&directory.path().join("canonical.building")).await?;
    drop(staged_store);
    let store_summary =
        read_ready_store_summary(&storage_path)?.ok_or("the staged store is READY")?;
    let construction_table = sample_regtest_upgrade_activations();
    let appended_table = with_future_upgrade(&construction_table)?;
    assert!(store_summary.follows_activations(&construction_table));
    assert!(!store_summary.follows_activations(&appended_table));
    let unreachable_primary = || -> TestResult<FailoverEndpoint> {
        let primary = FailoverEndpoint::serving(&blocks, 4)?;
        primary.set_unreachable(true);
        Ok(primary)
    };
    let mut appended_fallback = FailoverEndpoint::serving(&blocks, 4)?;
    appended_fallback.activations = appended_table;

    let (only_appended, _switch) =
        NodeSet::new(unreachable_primary()?, [appended_fallback.clone()]);
    let refusal =
        NodeEndpointAdmissions::admit(&only_appended, Network::ZcashRegtest, Some(&store_summary))
            .await
            .err()
            .ok_or("a fallback must not revise the staged store schedule")?;
    let message = refusal.to_string();
    assert!(message.contains("position 1: excluded"), "{message}");

    let (with_construction_table, _switch) = NodeSet::new(
        unreachable_primary()?,
        [appended_fallback, FailoverEndpoint::serving(&blocks, 4)?],
    );
    let admissions = NodeEndpointAdmissions::admit(
        &with_construction_table,
        Network::ZcashRegtest,
        Some(&store_summary),
    )
    .await?;
    assert_eq!(admissions.active_position(), 2);
    Ok(())
}

/// Admission keeps the table it compared with the store, so a fallback that
/// changes its table after admission never hands the writer an unchecked one.
#[tokio::test]
async fn admission_keeps_the_table_it_checked_after_the_endpoint_changes_it() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory: directory,
    } = published_store().await?;
    drop(store);
    let store_summary = read_ready_store_summary(&directory.path().join("canonical"))?
        .ok_or("the store is READY")?;
    let construction_table = sample_regtest_upgrade_activations();
    let primary = FailoverEndpoint::serving(&blocks, 4)?;
    primary.set_unreachable(true);
    let fallback = FailoverEndpoint::serving(&blocks, 4)?;
    let changing_fallback = fallback.clone();
    let (nodes, _switch) = NodeSet::new(primary, [fallback]);

    let admissions =
        NodeEndpointAdmissions::admit(&nodes, Network::ZcashRegtest, Some(&store_summary)).await?;
    let appended_table = with_future_upgrade(&construction_table)?;
    *changing_fallback.advertised_activations.lock() = Some(appended_table.clone());

    assert_eq!(admissions.active_position(), 1);
    assert_eq!(
        changing_fallback
            .fetch_network_upgrade_activations()
            .await?,
        appended_table
    );
    assert_eq!(*admissions.active_activations(), construction_table);
    Ok(())
}

/// With a READY store, a fallback starts ingest only when it could take over
/// as a switch target, so startup never follows a fork below settlement.
///
/// A fallback that differs from the store at or below the settled tip, lags
/// the visible tip, or reports not ready is skipped, not excluded, and the
/// next one that qualifies starts ingest.
#[tokio::test]
async fn startup_skips_a_fallback_that_could_not_take_over_the_store() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory: directory,
    } = published_store().await?;
    drop(store);
    let store_summary = read_ready_store_summary(&directory.path().join("canonical"))?
        .ok_or("the store is READY")?;
    assert_eq!(store_summary.visible_tip(), block_id(&blocks, 2)?);
    assert_eq!(store_summary.settled_tip(), block_id(&blocks, 1)?);
    let unreachable_primary = FailoverEndpoint::serving(&blocks, 4)?;
    unreachable_primary.set_unreachable(true);
    let forked_below_settlement =
        FailoverEndpoint::serving(&forked_parseable_chain(&blocks, 1, 4, 53)?, 4)?;
    let lagging = FailoverEndpoint::serving(&blocks, 1)?;
    let syncing = FailoverEndpoint::serving(&blocks, 4)?;
    syncing.set_ready(false);
    let holding = FailoverEndpoint::serving(&blocks, 4)?;
    let (nodes, _switch) = NodeSet::new(
        unreachable_primary,
        [forked_below_settlement, lagging, syncing, holding],
    );

    let admissions =
        NodeEndpointAdmissions::admit(&nodes, Network::ZcashRegtest, Some(&store_summary)).await?;
    let labels = admissions
        .verdicts()
        .map(|(_, verdict)| verdict.label())
        .collect::<Vec<_>>();

    assert_eq!(admissions.active_position(), 4);
    assert_eq!(
        labels,
        [
            "unreachable",
            IneligibleReason::DivergedAtOrBelowSettlement.label(),
            IneligibleReason::Lagging.label(),
            IneligibleReason::NotReady.label(),
            "admitted",
        ]
    );
    Ok(())
}

#[tokio::test]
async fn startup_fails_when_no_endpoint_is_admitted() -> TestResult {
    let blocks = parseable_multi_block_chain()?;
    let primary = FailoverEndpoint::serving(&blocks, 4)?;
    primary.set_unreachable(true);
    let mut fallback = FailoverEndpoint::serving(&blocks, 4)?;
    fallback.genesis_hash = Network::ZcashMainnet.genesis_hash();
    let (nodes, _switch) = NodeSet::new(primary, [fallback]);

    let refusal = NodeEndpointAdmissions::admit(&nodes, Network::ZcashRegtest, None)
        .await
        .err()
        .ok_or("no admitted endpoint must fail startup")?;

    assert!(matches!(
        refusal.primary(),
        Some(EndpointAdmission::Unreachable(
            SourceError::NodeUnavailable { .. }
        ))
    ));
    let message = refusal.to_string();
    assert!(message.contains("position 0: unreachable"), "{message}");
    assert!(message.contains("position 1: excluded"), "{message}");
    Ok(())
}

/// Without fallbacks, `[node]` starts ingest only on the network's genesis.
///
/// Testnet and Regtest share Zebra's `test` chain name, so only the genesis
/// block tells them apart.
#[tokio::test]
async fn a_single_endpoint_on_another_chain_is_excluded() -> TestResult {
    let blocks = parseable_multi_block_chain()?;
    let regtest_node = FailoverEndpoint::serving(&blocks, 4)?;

    check_single_endpoint_genesis(&regtest_node, Network::ZcashRegtest).await?;
    for configured in [Network::ZcashTestnet, Network::ZcashMainnet] {
        let refusal = check_single_endpoint_genesis(&regtest_node, configured)
            .await
            .err()
            .ok_or("a node on another chain must not start ingest")?;
        assert!(
            matches!(
                refusal.primary(),
                Some(EndpointAdmission::Excluded(
                    EndpointExclusion::GenesisMismatch
                ))
            ),
            "{refusal}"
        );
        let message = refusal.to_string();
        assert!(message.contains("position 0: excluded"), "{message}");
    }
    Ok(())
}

/// A single endpoint that cannot serve block 0 yet, as while it warms up, is
/// unreachable rather than excluded, so startup fails as any other unanswered
/// startup read does.
#[tokio::test]
async fn a_single_endpoint_that_cannot_serve_block_zero_is_unreachable() -> TestResult {
    let blocks = parseable_multi_block_chain()?;
    let warming_up = FailoverEndpoint::serving(&blocks, 4)?;
    warming_up.set_unreachable(true);

    let refusal = check_single_endpoint_genesis(&warming_up, Network::ZcashRegtest)
        .await
        .err()
        .ok_or("an unanswered genesis read must not admit the endpoint")?;

    assert!(
        matches!(
            refusal.primary(),
            Some(EndpointAdmission::Unreachable(
                SourceError::NodeUnavailable { .. }
            ))
        ),
        "{refusal}"
    );
    Ok(())
}

/// A fallback that never answers does not hold back a healthy `[node]`; it
/// is left to the standby monitor.
#[tokio::test]
async fn startup_does_not_wait_for_a_fallback_that_does_not_answer() -> TestResult {
    let blocks = parseable_multi_block_chain()?;
    let primary = FailoverEndpoint::serving(&blocks, 4)?;
    let black_holed = FailoverEndpoint::serving(&blocks, 4)?;
    black_holed.set_fault(Fault::Hangs);
    let (nodes, _switch) = NodeSet::new(primary, [black_holed]);

    let admissions = tokio::time::timeout(
        Duration::from_secs(5),
        NodeEndpointAdmissions::admit(&nodes, Network::ZcashRegtest, None),
    )
    .await??;

    assert_eq!(admissions.active_position(), 0);
    assert!(matches!(
        admissions.verdicts().nth(1),
        Some((1, EndpointAdmission::Deferred))
    ));
    Ok(())
}

/// The monitor checks a deferred endpoint's genesis block, so an endpoint
/// on another network never becomes a candidate.
#[tokio::test]
async fn the_monitor_checks_the_genesis_block_of_a_deferred_endpoint() -> TestResult {
    let blocks = parseable_multi_block_chain()?;
    let primary = FailoverEndpoint::serving(&blocks, 4)?;
    let mut other_network = FailoverEndpoint::serving(&blocks, 4)?;
    other_network.genesis_hash = Network::ZcashTestnet.genesis_hash();
    // The endpoint answers only once admission has returned, so startup
    // defers it.
    let permits = Arc::new(tokio::sync::Semaphore::new(0));
    *other_network.probe_waits_for.lock() = Some((Arc::clone(&permits), 1));

    let started =
        StartedFailover::start(vec![primary, other_network], FailoverRun::to_height(4)).await?;
    permits.add_permits(1);
    let expected = NodeEndpointState::Ineligible(IneligibleReason::Refused(
        EndpointExclusion::GenesisMismatch,
    ));
    let observed = tokio::time::timeout(Duration::from_secs(5), async {
        while started.failover.endpoint_states().get(1).copied() != Some(expected) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    started.stop().await?;

    assert!(
        observed.is_ok(),
        "the monitor never checked the genesis block"
    );
    Ok(())
}

/// An active endpoint whose health check hangs past every evaluation bound
/// does not hold back the evidence that a standby can take over.
#[tokio::test]
async fn a_standby_takes_over_while_the_active_health_check_hangs() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let primary = FailoverEndpoint::serving(&blocks, 2)?;
    let fallback = FailoverEndpoint::serving(&blocks, 4)?;
    let failing_primary = primary.clone();

    let FailoverOutcome {
        store, failover, ..
    } = follow_with_failover(
        store,
        vec![primary, fallback],
        FailoverRun::to_height(4),
        || {
            failing_primary.health_hangs.store(true, Ordering::SeqCst);
            failing_primary.set_unreachable(true);
        },
    )
    .await?;

    assert_eq!(failover.active_position(), 1);
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 4)?);
    Ok(())
}

/// A switch evaluates the endpoint ingest left at once.
///
/// The monitor starts a new round even while the previous one still waits
/// on that endpoint, rather than one cadence later.
#[tokio::test]
async fn a_switch_evaluates_the_endpoint_it_left_at_once() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let primary = FailoverEndpoint::serving(&blocks, 2)?;
    let fallback = FailoverEndpoint::serving(&blocks, 4)?;
    let failing_primary = primary.clone();
    let started = StartedFailover::start(
        vec![primary, fallback],
        FailoverRun {
            policy: NodeFailoverPolicy {
                standby_evaluation_interval: Duration::from_hours(1),
                ..fast_policy()
            },
            ..FailoverRun::to_height(4)
        },
    )
    .await?;
    // The active health check never answers, so the round that qualifies the
    // fallback is still in flight when the follower switches to it.
    failing_primary.health_hangs.store(true, Ordering::SeqCst);
    failing_primary.set_unreachable(true);

    let followed = tokio::time::timeout(
        Duration::from_secs(30),
        Box::pin(follow_canonical_tip(store, started.follower(4))),
    )
    .await;
    let evaluated = tokio::time::timeout(Duration::from_secs(5), async {
        while started.failover.endpoint_states().first() == Some(&NodeEndpointState::Pending) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let failover = started.failover.clone();
    started.stop().await?;

    followed??;
    assert_eq!(failover.active_position(), 1);
    assert!(evaluated.is_ok(), "the endpoint ingest left stayed pending");
    assert_eq!(
        failover.endpoint_states().first(),
        Some(&NodeEndpointState::Unreachable)
    );
    Ok(())
}

#[tokio::test]
async fn follower_switches_after_three_stream_disconnected_recoveries() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let primary = FailoverEndpoint::serving(&blocks, 2)?;
    let fallback = FailoverEndpoint::serving(&blocks, 4)?;
    let failing_primary = primary.clone();

    let FailoverOutcome {
        store, failover, ..
    } = follow_with_failover(
        store,
        vec![primary, fallback],
        FailoverRun::to_height(4),
        || failing_primary.set_fault(Fault::StreamDisconnected),
    )
    .await?;

    assert_eq!(failover.active_position(), 1);
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 4)?);
    Ok(())
}

/// With `[node.health]` gating readiness, a switch withholds readiness
/// until the probe observes the new endpoint.
#[tokio::test]
async fn a_switch_resets_the_gated_node_source_input_to_starting() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let primary = FailoverEndpoint::serving(&blocks, 2)?;
    let fallback = FailoverEndpoint::serving(&blocks, 4)?;
    let failing_primary = primary.clone();

    let FailoverOutcome {
        failover, composed, ..
    } = follow_with_failover(
        store,
        vec![primary, fallback],
        FailoverRun {
            gates_node_source_input: true,
            ..FailoverRun::to_height(4)
        },
        || failing_primary.set_unreachable(true),
    )
    .await?;

    assert_eq!(failover.active_position(), 1);
    assert!(matches!(
        composed.input_cause(ReadinessInput::NodeSource),
        Some(ReadinessCause::Starting)
    ));
    Ok(())
}

/// A switch withholds ingest readiness until the mempool owner certifies a
/// generation from the new endpoint.
///
/// That holds before the owner has processed the end of the previous
/// endpoint's stream, and when the owner finishes reconciling a snapshot from
/// the previous endpoint after the switch.
#[tokio::test]
async fn a_switch_withholds_readiness_until_the_new_endpoint_mempool_is_certified() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let primary = FailoverEndpoint::serving(&blocks, 2)?;
    let fallback = FailoverEndpoint::serving(&blocks, 4)?;
    let failing_primary = primary.clone();
    let started =
        StartedFailover::start(vec![primary, fallback], FailoverRun::to_height(4)).await?;
    failing_primary.set_unreachable(true);
    let (mempool_signal, mempool_gate) = mempool_ready_channel();
    let mempool_signal =
        mempool_signal.following_node_endpoints(started.nodes.subscribe_switches());
    // The owner certified `[node]`'s mempool and has not yet seen the switch.
    mempool_signal.certify_source_tip(
        block_id(&blocks, 2)?,
        mempool_signal.observe_node_endpoint(),
    );
    // Another `[node]` snapshot is still being reconciled across the switch.
    let observed_before_switch = mempool_signal.observe_node_endpoint();

    let follow_outcome = tokio::time::timeout(
        Duration::from_secs(30),
        Box::pin(follow_canonical_tip(
            store,
            started.follower_with_mempool_gate(4, Some(mempool_gate.clone())),
        )),
    )
    .await;
    let FailoverOutcomeHandles {
        failover,
        readiness,
        ..
    } = started.stop().await?;
    let store = follow_outcome??;

    assert_eq!(failover.active_position(), 1);
    let visible_tip = store.event_fence().visible_tip();
    assert_eq!(visible_tip, block_id(&blocks, 4)?);
    assert!(!readiness.report().is_ready);
    assert!(!mempool_gate.admits_canonical_tip(visible_tip));
    mempool_signal.certify_source_tip(visible_tip, observed_before_switch);
    assert!(!mempool_gate.admits_canonical_tip(visible_tip));
    mempool_signal.certify_source_tip(visible_tip, mempool_signal.observe_node_endpoint());
    assert!(mempool_gate.admits_canonical_tip(visible_tip));
    Ok(())
}

/// A switch to an endpoint holding the visible tip keeps the tip confirmed,
/// so readers keep serving while that endpoint's first iterations fail.
#[tokio::test]
async fn a_switch_to_an_endpoint_holding_the_visible_tip_keeps_the_tip_confirmed() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let fallback = FailoverEndpoint::serving(&blocks, 4)?;
    let SwitchStatuses {
        confirmed,
        after_switch,
        store,
    } = writer_statuses_around_switch(&blocks, store, fallback, BlockHeight::new(2)).await?;

    assert!(!confirmed.tip_unconfirmed);
    assert!(!after_switch.tip_unconfirmed);
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 4)?);
    Ok(())
}

/// A switch to a diverged endpoint reports the tip unconfirmed until the
/// replacement of the diverged suffix commits.
#[tokio::test]
async fn a_switch_to_a_diverged_endpoint_reports_the_tip_unconfirmed() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let diverged_chain = forked_parseable_chain(&blocks, 2, 4, 47)?;
    let diverged = FailoverEndpoint::serving(&diverged_chain, 4)?;
    let SwitchStatuses {
        confirmed,
        after_switch,
        store,
    } = writer_statuses_around_switch(&blocks, store, diverged, BlockHeight::new(2)).await?;

    assert!(!confirmed.tip_unconfirmed);
    assert!(after_switch.tip_unconfirmed);
    assert_eq!(
        store.event_fence().visible_tip(),
        block_id(&diverged_chain, 4)?
    );
    Ok(())
}

struct SwitchStatuses {
    confirmed: CanonicalWriterStatusResponse,
    after_switch: CanonicalWriterStatusResponse,
    store: RocksDbCanonicalStore,
}

/// Reads `WriterStatus` before and right after ingest switches to `fallback`.
///
/// The follower runs to height 4 over `[node]` and `fallback`; the first
/// status is read once the tip is confirmed and the second right after
/// `[node]` fails and ingest switches. `fallback` serves no block above
/// `blocked_above` until the second status is read, so its first iterations
/// fail.
async fn writer_statuses_around_switch(
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    store: RocksDbCanonicalStore,
    fallback: FailoverEndpoint,
    blocked_above: BlockHeight,
) -> TestResult<SwitchStatuses> {
    let primary = FailoverEndpoint::serving(blocks, 2)?;
    *fallback.blocks_unavailable_above.lock() = Some(blocked_above);
    let failing_primary = primary.clone();
    let healing_fallback = fallback.clone();
    let started =
        StartedFailover::start(vec![primary, fallback], FailoverRun::to_height(4)).await?;
    let (canonical, commands) = zinder_ingest::canonical_control_channel();

    let observe = async {
        while !started.readiness.report().is_ready {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let confirmed = canonical.writer_status().await?;
        failing_primary.set_unreachable(true);
        while started.failover.active_position() != 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Let the follower fail several iterations on the new endpoint.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let after_switch = canonical.writer_status().await?;
        *healing_fallback.blocks_unavailable_above.lock() = None;
        Ok::<_, tonic::Status>((confirmed, after_switch))
    };
    let (statuses, outcome) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            observe,
            Box::pin(follow_canonical_tip_with_control(
                store,
                started.follower(4),
                commands,
            )),
        )
    })
    .await?;
    let (confirmed, after_switch) = statuses?;
    let store = outcome?;
    started.stop().await?;
    Ok(SwitchStatuses {
        confirmed,
        after_switch,
        store,
    })
}

/// A switch attempt that finds no candidate is not repeated, or logged
/// again, until the monitor applies another standby evaluation.
#[tokio::test]
async fn a_failed_switch_is_retried_only_after_a_new_standby_evaluation() -> TestResult {
    let capture = LogCapture::install_for_target("zinder::ingest");
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let primary = FailoverEndpoint::serving(&blocks, 2)?;
    let standby = FailoverEndpoint::serving(&blocks, 4)?;
    standby.set_ready(false);
    let unready_primary = primary.clone();
    let recovering_standby = standby.clone();

    let FailoverOutcome { failover, .. } = follow_with_failover(
        store,
        vec![primary, standby],
        FailoverRun {
            policy: NodeFailoverPolicy {
                upstream_not_ready_before_switch: Duration::from_millis(50),
                standby_evaluation_interval: Duration::from_millis(200),
                ..fast_policy()
            },
            ..FailoverRun::to_height(4)
        },
        move || {
            unready_primary.set_ready(false);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(1_500)).await;
                recovering_standby.set_ready(true);
            });
        },
    )
    .await?;

    let unavailable = capture
        .events()
        .iter()
        .filter(|event| event.field("event") == Some("node_endpoint_switch_unavailable"))
        .count();
    assert_eq!(failover.active_position(), 1);
    // About eight standby evaluations land before the standby recovers; the
    // follower loops at its tip thousands of times in that window.
    assert!((1..=15).contains(&unavailable), "{unavailable}");
    Ok(())
}

#[tokio::test]
async fn upstream_health_probe_observes_the_new_endpoint_right_after_a_switch() -> TestResult {
    let blocks = parseable_multi_block_chain()?;
    let primary = FailoverEndpoint::serving(&blocks, 4)?;
    let syncing_fallback = FailoverEndpoint::serving(&blocks, 4)?;
    syncing_fallback.set_ready(false);
    let (nodes, switch) = NodeSet::new(primary, [syncing_fallback]);
    let composed = ComposedReadiness::new(Readiness::default(), &[ReadinessInput::NodeSource]);
    let cancel = CancellationToken::new();
    let probe = spawn_upstream_health_probe_task(
        Arc::new(nodes.clone()),
        composed.clone(),
        Duration::from_hours(1),
        Some(nodes.subscribe_switches()),
        cancel.clone(),
    );

    assert!(switch.switch_to(1));
    let observed = tokio::time::timeout(Duration::from_secs(5), async {
        while !matches!(
            composed.input_cause(ReadinessInput::NodeSource),
            Some(ReadinessCause::UpstreamNotReady(_))
        ) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    cancel.cancel();
    probe.await?;

    assert!(observed.is_ok(), "the probe waited for its next tick");
    Ok(())
}

/// A probe of `[node]` still in flight when ingest switches publishes
/// nothing, so it never replaces the reset input with the previous
/// endpoint's health, even when the new endpoint does not answer.
#[tokio::test]
async fn upstream_health_probe_discards_an_observation_of_the_previous_endpoint() -> TestResult {
    let blocks = parseable_multi_block_chain()?;
    let slow_primary = FailoverEndpoint::serving(&blocks, 4)?;
    *slow_primary.health_delay.lock() = Duration::from_millis(300);
    let silent_fallback = FailoverEndpoint::serving(&blocks, 4)?;
    silent_fallback.set_unreachable(true);
    let (nodes, switch) = NodeSet::new(slow_primary, [silent_fallback]);
    let composed = ComposedReadiness::new(Readiness::default(), &[ReadinessInput::NodeSource]);
    let cancel = CancellationToken::new();
    let probe = spawn_upstream_health_probe_task(
        Arc::new(nodes.clone()),
        composed.clone(),
        Duration::from_millis(10),
        Some(nodes.subscribe_switches()),
        cancel.clone(),
    );

    // Switch while the first probe of `[node]` is in flight, resetting the
    // input as the failover does.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(switch.switch_to(1));
    composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Starting);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let input = composed.input_cause(ReadinessInput::NodeSource);
    cancel.cancel();
    probe.await?;

    assert!(matches!(input, Some(ReadinessCause::Starting)), "{input:?}");
    Ok(())
}

/// A switch abandons a probe of `[node]` that never answers, so the new
/// endpoint's health replaces the reset input at once instead of after the
/// previous endpoint's request times out.
#[tokio::test(start_paused = true)]
async fn a_switch_abandons_a_probe_of_the_previous_endpoint() -> TestResult {
    let blocks = parseable_multi_block_chain()?;
    let silent_primary = FailoverEndpoint::serving(&blocks, 4)?;
    silent_primary.health_hangs.store(true, Ordering::SeqCst);
    let syncing_fallback = FailoverEndpoint::serving(&blocks, 4)?;
    syncing_fallback.set_ready(false);
    let (nodes, switch) = NodeSet::new(silent_primary, [syncing_fallback]);
    let composed = ComposedReadiness::new(Readiness::default(), &[ReadinessInput::NodeSource]);
    let cancel = CancellationToken::new();
    let probe = spawn_upstream_health_probe_task(
        Arc::new(nodes.clone()),
        composed.clone(),
        Duration::from_secs(1),
        Some(nodes.subscribe_switches()),
        cancel.clone(),
    );

    // The first probe of `[node]` starts after one interval and never ends.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(switch.switch_to(1));
    composed.publish_input(ReadinessInput::NodeSource, ReadinessCause::Starting);
    let observed = tokio::time::timeout(Duration::from_millis(500), async {
        while !matches!(
            composed.input_cause(ReadinessInput::NodeSource),
            Some(ReadinessCause::UpstreamNotReady(_))
        ) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    cancel.cancel();
    probe.await?;

    assert!(
        observed.is_ok(),
        "the probe of the previous endpoint held back the new endpoint's"
    );
    Ok(())
}

/// Storage of a pruned node whose retained bodies start at `height`.
fn pruned_from(height: u32) -> NodeStorageMode {
    NodeStorageMode::Pruned {
        earliest_retained_height: BlockHeight::new(height),
    }
}

/// An endpoint over `blocks` that prunes bodies below `horizon`, as a
/// pruned Zakura 1.8.6 node reports it.
fn pruned_endpoint(
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    horizon: NodeStorageMode,
) -> TestResult<FailoverEndpoint> {
    pruned_endpoint_to(blocks, 4, horizon)
}

/// [`pruned_endpoint`] with its tip at `tip_height`. Reads below the
/// horizon fail as a pruned Zakura 1.8.6 node fails them.
fn pruned_endpoint_to(
    blocks: &BTreeMap<BlockHeight, SourceBlock>,
    tip_height: u32,
    horizon: NodeStorageMode,
) -> TestResult<FailoverEndpoint> {
    let mut endpoint = FailoverEndpoint::serving(blocks, tip_height)?;
    endpoint.capabilities = archive_capabilities_withheld(endpoint.capabilities)?;
    *endpoint.storage_mode.lock() = Ok(horizon);
    Ok(endpoint)
}

/// The fixture store's recovery floor: its settled tip, height 1, minus its
/// two-block window, clamped to its first retained height, 1.
const FIXTURE_RECOVERY_FLOOR: u32 = 1;

/// A READY store admits pruned endpoints that reach its recovery floor.
///
/// They are admitted beside archive endpoints, and a pruned endpoint one
/// block short of the floor or without a verifiable horizon is excluded.
#[tokio::test]
async fn a_ready_store_admits_pruned_endpoints_whose_horizon_reaches_its_recovery_floor()
-> TestResult {
    let PublishedStore {
        blocks,
        store: _store,
        _directory: directory,
    } = published_store().await?;
    let store_summary = read_ready_store_summary(&directory.path().join("canonical"))?
        .ok_or("the store is READY")?;
    let floor = BlockHeight::new(FIXTURE_RECOVERY_FLOOR);
    // Admission waits for every position below the first admitted one, so
    // the refused endpoints come first and every verdict is final.
    let admitted_labels = |admissions: &NodeEndpointAdmissions| {
        admissions
            .verdicts()
            .map(|(_, verdict)| verdict.label())
            .collect::<Vec<_>>()
    };
    let (pruned_at_floor, _switch) = NodeSet::new(
        pruned_endpoint(&blocks, pruned_from(FIXTURE_RECOVERY_FLOOR + 1))?,
        [
            pruned_endpoint(&blocks, NodeStorageMode::PrunedHorizonUnverifiable)?,
            pruned_endpoint(&blocks, pruned_from(FIXTURE_RECOVERY_FLOOR))?,
        ],
    );
    let admissions = NodeEndpointAdmissions::admit(
        &pruned_at_floor,
        Network::ZcashRegtest,
        Some(&store_summary),
    )
    .await?;
    assert_eq!(admissions.active_position(), 2);
    assert_eq!(
        admitted_labels(&admissions),
        [
            "prune_horizon_above_recovery_floor",
            "prune_horizon_unverifiable",
            "admitted",
        ]
    );
    let (mixed, _switch) = NodeSet::new(
        pruned_endpoint(&blocks, pruned_from(FIXTURE_RECOVERY_FLOOR + 1))?,
        [FailoverEndpoint::serving(&blocks, 4)?],
    );
    let mixed_admissions =
        NodeEndpointAdmissions::admit(&mixed, Network::ZcashRegtest, Some(&store_summary)).await?;
    assert_eq!(mixed_admissions.active_position(), 1);
    assert_eq!(
        admitted_labels(&mixed_admissions),
        ["prune_horizon_above_recovery_floor", "admitted"]
    );
    let (from_zero, _switch) = NodeSet::new(pruned_endpoint(&blocks, pruned_from(0))?, []);
    let from_zero_admissions =
        NodeEndpointAdmissions::admit(&from_zero, Network::ZcashRegtest, Some(&store_summary))
            .await?;
    assert_eq!(admitted_labels(&from_zero_admissions), ["admitted"]);
    assert!(matches!(
        admissions.verdicts().next(),
        Some((
            0,
            EndpointAdmission::Excluded(EndpointExclusion::RetainedHistory(
                RetainedHistoryShortfall::HorizonAboveRecoveryFloor {
                    earliest_retained_height,
                    required_recovery_floor,
                }
            ))
        )) if *earliest_retained_height == BlockHeight::new(FIXTURE_RECOVERY_FLOOR + 1)
            && *required_recovery_floor == floor
    ));
    Ok(())
}

/// A deployment with only `[node]` applies the same retained-history rule.
#[tokio::test]
async fn a_lone_node_follows_under_the_same_retained_history_rule() -> TestResult {
    let PublishedStore {
        blocks,
        store: _store,
        _directory: directory,
    } = published_store().await?;
    let store_summary = read_ready_store_summary(&directory.path().join("canonical"))?
        .ok_or("the store is READY")?;
    let floor = BlockHeight::new(FIXTURE_RECOVERY_FLOOR);
    let requirement = RetainedHistoryRequirement::for_store(Some(&store_summary));
    assert_eq!(
        requirement,
        RetainedHistoryRequirement::RecoveryFloor(floor)
    );
    check_single_endpoint_retained_history(
        &pruned_endpoint(&blocks, pruned_from(FIXTURE_RECOVERY_FLOOR))?,
        requirement,
    )
    .await?;
    let refusal = check_single_endpoint_retained_history(
        &pruned_endpoint(&blocks, pruned_from(FIXTURE_RECOVERY_FLOOR + 1))?,
        requirement,
    )
    .await
    .err()
    .ok_or("a pruned node short of the floor must not follow the store")?;
    assert_eq!(
        refusal.primary().map(EndpointAdmission::label),
        Some("prune_horizon_above_recovery_floor")
    );
    Ok(())
}

/// Construction refuses every pruned endpoint.
///
/// Without a READY store ingest builds one from genesis, so even a pruned
/// endpoint that still retains genesis is refused.
#[tokio::test]
async fn construction_refuses_every_pruned_endpoint() -> TestResult {
    let blocks = parseable_multi_block_chain()?;
    let (nodes, _switch) = NodeSet::new(
        pruned_endpoint(&blocks, pruned_from(0))?,
        [FailoverEndpoint::serving(&blocks, 4)?],
    );

    let admissions = NodeEndpointAdmissions::admit(&nodes, Network::ZcashRegtest, None).await?;

    assert_eq!(admissions.active_position(), 1);
    assert!(matches!(
        admissions.verdicts().next(),
        Some((0, EndpointAdmission::Excluded(EndpointExclusion::Pruned)))
    ));
    let single = pruned_endpoint(&blocks, pruned_from(0))?;
    let refusal = check_single_endpoint_retained_history(
        &single,
        RetainedHistoryRequirement::for_store(None),
    )
    .await
    .err()
    .ok_or("a pruned node must not construct a store")?;
    assert!(matches!(
        refusal.primary(),
        Some(EndpointAdmission::Excluded(EndpointExclusion::Pruned))
    ));
    Ok(())
}

/// The follower holds while its node's horizon is above the floor.
///
/// It commits nothing and reports the typed readiness cause, and it resumes
/// when a later check finds the floor covered again.
#[tokio::test]
async fn follower_holds_while_the_pruned_horizon_is_above_the_recovery_floor() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let node = pruned_endpoint(&blocks, pruned_from(FIXTURE_RECOVERY_FLOOR + 1))?;
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        &node,
        Arc::new(sample_regtest_upgrade_activations()),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::ZERO,
            lag_threshold_blocks: 0,
            target_height: Some(BlockHeight::new(4)),
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: Some(Duration::from_millis(20)),
            source_tip_wake: None,
        },
        &composed,
        &cancel,
    );
    let held_report = async {
        loop {
            let report = readiness.report();
            if matches!(
                report.cause,
                ReadinessCause::NodeRetainedHistoryInsufficient { .. }
            ) {
                return report;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let observe = async {
        let held = tokio::time::timeout(Duration::from_secs(10), held_report).await?;
        // Three more checks later the writer still holds at its admitted tip.
        let checked = node.storage_reads.load(Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(10), async {
            while node.storage_reads.load(Ordering::SeqCst) < checked + 3 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        let still_held = readiness.report();
        *node.storage_mode.lock() = Ok(pruned_from(FIXTURE_RECOVERY_FLOOR));
        Ok::<_, tokio::time::error::Elapsed>((held, still_held))
    };

    let (follow_outcome, observed) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(30),
            follow_canonical_tip(store, follower)
        ),
        observe
    );
    let store = follow_outcome??;
    let (held, still_held) = observed?;

    assert_eq!(
        held.cause,
        ReadinessCause::NodeRetainedHistoryInsufficient {
            earliest_retained_height: Some(FIXTURE_RECOVERY_FLOOR + 1),
            required_recovery_floor: FIXTURE_RECOVERY_FLOOR,
        }
    );
    assert!(!held.is_ready);
    assert_eq!(held.current_height, Some(2));
    assert_eq!(still_held.cause, held.cause);
    assert_eq!(still_held.current_height, Some(2));
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 4)?);
    Ok(())
}

/// A node without a verifiable horizon holds the follower.
///
/// No evidence covers the recovery interval.
#[tokio::test]
async fn follower_holds_when_the_node_reports_no_verifiable_horizon() -> TestResult {
    for storage_mode in [
        NodeStorageMode::PrunedHorizonUnverifiable,
        NodeStorageMode::Unreported,
    ] {
        let PublishedStore {
            blocks,
            store,
            _directory,
        } = published_store().await?;
        let node = pruned_endpoint(&blocks, storage_mode)?;
        let readiness = Readiness::default();
        let composed = ComposedReadiness::new(readiness.clone(), &[]);
        let cancel = CancellationToken::new();
        let follower = CanonicalFollower::new(
            &node,
            Arc::new(sample_regtest_upgrade_activations()),
            CanonicalFollowConfig {
                request_timeout: Duration::from_secs(5),
                poll_interval: Duration::ZERO,
                lag_threshold_blocks: 0,
                target_height: Some(BlockHeight::new(4)),
                event_retention_window: None,
                event_retention_check_interval: Duration::from_secs(1),
                mempool_ready_gate: None,
                max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
                node_failover: None,
                retained_history_check_interval: Some(Duration::from_millis(20)),
                source_tip_wake: None,
            },
            &composed,
            &cancel,
        );
        let stop_when_held = async {
            while !matches!(
                readiness.report().cause,
                ReadinessCause::NodeRetainedHistoryInsufficient { .. }
            ) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let report = readiness.report();
            cancel.cancel();
            report
        };

        let (follow_outcome, held) = tokio::join!(
            tokio::time::timeout(
                Duration::from_secs(30),
                follow_canonical_tip(store, follower)
            ),
            stop_when_held
        );
        let store = follow_outcome??;

        assert_eq!(
            held.cause,
            ReadinessCause::NodeRetainedHistoryInsufficient {
                earliest_retained_height: None,
                required_recovery_floor: FIXTURE_RECOVERY_FLOOR,
            },
            "{storage_mode:?}"
        );
        assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 2)?);
    }
    Ok(())
}

/// A pruned standby stops qualifying once its horizon passes the floor.
///
/// It qualifies while its horizon reaches the follower's recovery floor.
#[tokio::test]
async fn standby_stops_qualifying_once_its_pruned_horizon_passes_the_recovery_floor() -> TestResult
{
    let PublishedStore {
        blocks,
        store,
        _directory: directory,
    } = published_store().await?;
    let store_summary = read_ready_store_summary(&directory.path().join("canonical"))?
        .ok_or("the store is READY")?;
    let primary = FailoverEndpoint::serving(&blocks, 4)?;
    let standby = pruned_endpoint(&blocks, pruned_from(FIXTURE_RECOVERY_FLOOR))?;
    let pruning_standby = standby.clone();
    let started = StartedFailover::start_for_store(
        vec![primary, standby],
        FailoverRun::to_height(4),
        Some(&store_summary),
    )
    .await?;

    let store = tokio::time::timeout(
        Duration::from_secs(30),
        follow_canonical_tip(store, started.follower(4)),
    )
    .await??;
    let qualified = wait_for_endpoint_state(&started.failover, 1, NodeEndpointState::Standby).await;
    *pruning_standby.storage_mode.lock() = Ok(pruned_from(FIXTURE_RECOVERY_FLOOR + 1));
    let expected = NodeEndpointState::Ineligible(IneligibleReason::Refused(
        EndpointExclusion::RetainedHistory(RetainedHistoryShortfall::HorizonAboveRecoveryFloor {
            earliest_retained_height: BlockHeight::new(FIXTURE_RECOVERY_FLOOR + 1),
            required_recovery_floor: BlockHeight::new(FIXTURE_RECOVERY_FLOOR),
        }),
    ));
    let refused = wait_for_endpoint_state(&started.failover, 1, expected).await;
    started.stop().await?;

    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 4)?);
    assert!(qualified, "the pruned standby never qualified");
    assert!(refused, "the pruned standby kept qualifying past the floor");
    Ok(())
}

/// A follow config that checks retained history every `interval`, for a
/// follower without failover.
fn checking_follow_config(target_height: u32, interval: Duration) -> CanonicalFollowConfig {
    CanonicalFollowConfig {
        request_timeout: Duration::from_secs(5),
        poll_interval: Duration::ZERO,
        lag_threshold_blocks: 0,
        target_height: Some(BlockHeight::new(target_height)),
        event_retention_window: None,
        event_retention_check_interval: Duration::from_secs(1),
        mempool_ready_gate: None,
        max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
        node_failover: None,
        retained_history_check_interval: Some(interval),
        source_tip_wake: None,
    }
}

/// A commit rests on evidence read after its blocks.
///
/// The node passes the check before the follower reads block 9 and prunes
/// past the floor while it is read, so the append must not commit.
#[tokio::test]
async fn a_commit_rechecks_a_horizon_that_advanced_while_its_blocks_were_read() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_long_store().await?;
    let node = pruned_endpoint_to(&blocks, 10, pruned_from(LONG_STORE_RECOVERY_FLOOR))?;
    *node.prune_on_block_read.lock() = Some((
        BlockHeight::new(LONG_STORE_TIP + 1),
        pruned_from(LONG_STORE_RECOVERY_FLOOR + 1),
    ));
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        &node,
        Arc::new(sample_regtest_upgrade_activations()),
        checking_follow_config(10, Duration::from_millis(50)),
        &composed,
        &cancel,
    );
    let observe = async {
        let held = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let report = readiness.report();
                if matches!(
                    report.cause,
                    ReadinessCause::NodeRetainedHistoryInsufficient { .. }
                ) {
                    return report;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        *node.storage_mode.lock() = Ok(pruned_from(LONG_STORE_RECOVERY_FLOOR));
        Ok::<_, tokio::time::error::Elapsed>(held)
    };

    let (follow_outcome, held) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(30),
            follow_canonical_tip(store, follower)
        ),
        observe
    );
    let store = follow_outcome??;
    let held = held?;

    assert_eq!(
        held.cause,
        ReadinessCause::NodeRetainedHistoryInsufficient {
            earliest_retained_height: Some(LONG_STORE_RECOVERY_FLOOR + 1),
            required_recovery_floor: LONG_STORE_RECOVERY_FLOOR,
        }
    );
    assert_eq!(held.current_height, Some(LONG_STORE_TIP));
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 10)?);
    Ok(())
}

/// The at-tip wait ends for a due retention check.
///
/// The tip poll is an hour, far longer than the retention interval, so a
/// node that prunes past the floor while ingest waits at its tip is still
/// found within the retention interval.
#[tokio::test]
async fn a_long_tip_poll_still_checks_retained_history_on_its_interval() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let node = pruned_endpoint_to(&blocks, 2, pruned_from(FIXTURE_RECOVERY_FLOOR))?;
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        &node,
        Arc::new(sample_regtest_upgrade_activations()),
        CanonicalFollowConfig {
            poll_interval: Duration::from_hours(1),
            ..checking_follow_config(4, Duration::from_millis(50))
        },
        &composed,
        &cancel,
    );
    let observe = async {
        let at_tip = tokio::time::timeout(Duration::from_secs(10), async {
            while readiness.report().cause != ReadinessCause::Ready {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        *node.storage_mode.lock() = Ok(pruned_from(FIXTURE_RECOVERY_FLOOR + 1));
        let held = tokio::time::timeout(Duration::from_secs(5), async {
            while !matches!(
                readiness.report().cause,
                ReadinessCause::NodeRetainedHistoryInsufficient { .. }
            ) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        cancel.cancel();
        (at_tip.is_ok(), held.is_ok())
    };

    let (follow_outcome, (at_tip, held)) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(30),
            follow_canonical_tip(store, follower)
        ),
        observe
    );
    follow_outcome??;

    assert!(at_tip, "the follower never reported ready at its tip");
    assert!(
        held,
        "the pruned horizon was not checked during the tip poll"
    );
    Ok(())
}

/// A replacement rests on evidence read after its blocks.
///
/// The node serves a fork from height 7 and prunes past the floor while
/// ingest reads the fork's blocks, so the replacement must not commit until
/// the floor is covered again.
#[tokio::test]
async fn a_replacement_rechecks_a_horizon_that_advanced_while_its_blocks_were_read() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_long_store().await?;
    let forked = forked_parseable_chain(&blocks, LONG_STORE_TIP - 1, 10, 53)?;
    let node = pruned_endpoint_to(&forked, 10, pruned_from(LONG_STORE_RECOVERY_FLOOR))?;
    *node.prune_on_block_read.lock() = Some((
        BlockHeight::new(LONG_STORE_TIP - 1),
        pruned_from(LONG_STORE_RECOVERY_FLOOR + 1),
    ));
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        &node,
        Arc::new(sample_regtest_upgrade_activations()),
        checking_follow_config(10, Duration::from_millis(50)),
        &composed,
        &cancel,
    );
    let observe = async {
        let held = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let report = readiness.report();
                if matches!(
                    report.cause,
                    ReadinessCause::NodeRetainedHistoryInsufficient { .. }
                ) {
                    return report;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        *node.storage_mode.lock() = Ok(pruned_from(LONG_STORE_RECOVERY_FLOOR));
        Ok::<_, tokio::time::error::Elapsed>(held)
    };

    let (follow_outcome, held) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(30),
            follow_canonical_tip(store, follower)
        ),
        observe
    );
    let store = follow_outcome??;
    let held = held?;

    assert_eq!(
        held.cause,
        ReadinessCause::NodeRetainedHistoryInsufficient {
            earliest_retained_height: Some(LONG_STORE_RECOVERY_FLOOR + 1),
            required_recovery_floor: LONG_STORE_RECOVERY_FLOOR,
        }
    );
    assert_eq!(held.current_height, Some(LONG_STORE_TIP));
    assert_eq!(store.event_fence().visible_tip(), block_id(&forked, 10)?);
    assert_eq!(store.displaced_block_count()?, 2);
    Ok(())
}

/// The last sample before a commit runs after the control drain.
///
/// A control write queued while block 9 is prepared runs in the drain, and
/// the node prunes past the floor once that write is answered. The sample
/// before block 9 commits reads the node only after the prune, so a sample
/// taken before the drain waits for a reply only the drain sends and the
/// test fails; the sample after it holds the writer at 8.
#[tokio::test]
async fn the_last_sample_follows_the_control_drain() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_long_store().await?;
    let node = pruned_endpoint_to(&blocks, 10, pruned_from(LONG_STORE_RECOVERY_FLOOR))?;
    let block_nine_read = Arc::new(tokio::sync::Semaphore::new(0));
    *node.releases_after.lock() = Some((
        FinalCall::Block(BlockHeight::new(LONG_STORE_TIP + 1)),
        Arc::clone(&block_nine_read),
    ));
    // Block 9's read, and so its preparation, finishes only once the write
    // is queued, so the drain after preparation always applies it.
    let write_queued = Arc::new(tokio::sync::Semaphore::new(0));
    *node.block_read_gate.lock() = Some((
        BlockHeight::new(LONG_STORE_TIP + 1),
        Arc::clone(&write_queued),
    ));
    // Read 1 is the first due check; read 2, the sample before block 9
    // commits, answers only once the prune is in place.
    let pruned = Arc::new(tokio::sync::Semaphore::new(0));
    *node.storage_read_gate.lock() = Some((2, Arc::clone(&pruned)));
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        &node,
        Arc::new(sample_regtest_upgrade_activations()),
        checking_follow_config(10, Duration::from_hours(1)),
        &composed,
        &cancel,
    );
    let (canonical, commands) = zinder_ingest::canonical_control_channel();
    let prune_during_the_drain = async {
        let _read = block_nine_read.acquire().await;
        let mut write = Box::pin(canonical.release_projection_build_lease(
            zinder_proto::v1::ingest::CanonicalProjectionBuildLease::default(),
        ));
        // The first poll queues the write; the request then waits for its
        // reply, which only the drain sends.
        let queued = tokio::time::timeout(Duration::ZERO, &mut write)
            .await
            .is_err();
        write_queued.add_permits(1);
        let _reply = write.await;
        *node.storage_mode.lock() = Ok(pruned_from(LONG_STORE_RECOVERY_FLOOR + 1));
        pruned.add_permits(1);
        let held = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let report = readiness.report();
                if matches!(
                    report.cause,
                    ReadinessCause::NodeRetainedHistoryInsufficient { .. }
                ) {
                    return report;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        cancel.cancel();
        (queued, held)
    };

    let (follow_outcome, (queued, held)) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(30),
            follow_canonical_tip_with_control(store, follower, commands),
        ),
        prune_during_the_drain
    );
    let store = follow_outcome??;
    let held = held?;
    assert!(queued, "the write was answered before the drain");
    // The hold comes from the sample before block 9 commits, read 2, not
    // from a later due check after that sample failed or timed out.
    assert_eq!(
        node.storage_reads.load(Ordering::SeqCst),
        2,
        "the writer held on a later sample than the one before the commit"
    );

    assert_eq!(held.current_height, Some(LONG_STORE_TIP));
    assert_eq!(
        store.event_fence().visible_tip(),
        block_id(&blocks, LONG_STORE_TIP)?
    );
    Ok(())
}

/// Shutdown during a passing last sample commits nothing.
///
/// The node cancels the writer while it answers the sample before block 9
/// commits, with a horizon that covers the floor, so only the cancellation
/// check between the sample and the commit keeps the fence at 8.
#[tokio::test]
async fn cancellation_during_a_passing_last_sample_keeps_the_fence() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_long_store().await?;
    let node = pruned_endpoint_to(&blocks, 10, pruned_from(LONG_STORE_RECOVERY_FLOOR))?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    // Read 1 is the first due check; read 2 is the sample before block 9
    // commits.
    *node.cancel_on_storage_read.lock() = Some((2, cancel.clone()));
    let follower = CanonicalFollower::new(
        &node,
        Arc::new(sample_regtest_upgrade_activations()),
        checking_follow_config(10, Duration::from_hours(1)),
        &readiness,
        &cancel,
    );

    let store = tokio::time::timeout(
        Duration::from_secs(30),
        follow_canonical_tip(store, follower),
    )
    .await??;

    assert_eq!(node.storage_reads.load(Ordering::SeqCst), 2);
    assert!(
        node.block_reads
            .lock()
            .contains(&BlockHeight::new(LONG_STORE_TIP + 1)),
        "block 9 was never prepared"
    );
    assert_eq!(
        store.event_fence().visible_tip(),
        block_id(&blocks, LONG_STORE_TIP)?
    );
    Ok(())
}

/// A failed last sample is a source failure like any other read.
///
/// The active node drops its connection on every storage read that follows
/// a block read, so only the sample before each commit fails. Those
/// failures count toward failover, and ingest switches to the standby.
#[tokio::test]
async fn repeated_failures_of_the_last_sample_reach_failover() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory: directory,
    } = published_long_store().await?;
    let store_summary = read_ready_store_summary(&directory.path().join("canonical"))?
        .ok_or("the store is READY")?;
    let primary = pruned_endpoint_to(&blocks, 10, pruned_from(LONG_STORE_RECOVERY_FLOOR))?;
    primary
        .fail_storage_after_block_read
        .store(true, Ordering::SeqCst);
    let standby = FailoverEndpoint::serving(&blocks, 10)?;
    let started = StartedFailover::start_for_store(
        vec![primary, standby],
        FailoverRun::to_height(10),
        Some(&store_summary),
    )
    .await?;

    let store = tokio::time::timeout(
        Duration::from_secs(60),
        follow_canonical_tip(
            store,
            started.follower_checking_retained_history(10, Duration::from_millis(50)),
        ),
    )
    .await??;
    let failover = started.failover.clone();
    started.stop().await?;

    assert_eq!(failover.active_position(), 1);
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 10)?);
    Ok(())
}

/// A hold keeps applying control writes as they arrive.
///
/// The recheck interval is an hour, so a write answered within seconds was
/// applied during the hold, not after it.
#[tokio::test]
async fn a_hold_applies_control_writes_while_it_waits() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_store().await?;
    let node = pruned_endpoint(&blocks, pruned_from(FIXTURE_RECOVERY_FLOOR + 1))?;
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        &node,
        Arc::new(sample_regtest_upgrade_activations()),
        checking_follow_config(4, Duration::from_hours(1)),
        &composed,
        &cancel,
    );
    let (canonical, commands) = zinder_ingest::canonical_control_channel();
    let write_during_hold = async {
        let held = tokio::time::timeout(Duration::from_secs(10), async {
            while !matches!(
                readiness.report().cause,
                ReadinessCause::NodeRetainedHistoryInsufficient { .. }
            ) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .is_ok();
        let answered = tokio::time::timeout(
            Duration::from_secs(5),
            canonical.release_projection_build_lease(
                zinder_proto::v1::ingest::CanonicalProjectionBuildLease::default(),
            ),
        )
        .await;
        cancel.cancel();
        (held, answered)
    };

    let (follow_outcome, (held, answered)) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(30),
            follow_canonical_tip_with_control(store, follower, commands),
        ),
        write_during_hold
    );
    let store = follow_outcome??;

    assert!(held, "the follower never held");
    let reply = answered.map_err(|_| "the held writer never applied the write")?;
    if let Err(status) = reply {
        assert!(
            !status.message().contains("did not service"),
            "the held writer did not service the write: {status:?}"
        );
    }
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 2)?);
    Ok(())
}

/// A switch skips a standby that pruned past the floor after its last
/// evaluation and takes the next qualifying one.
///
/// The standby monitor evaluates only once, so the switch alone must catch
/// the change.
#[tokio::test]
async fn a_switch_skips_a_standby_that_pruned_past_the_floor_since_its_evaluation() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory: directory,
    } = published_long_store().await?;
    let store_summary = read_ready_store_summary(&directory.path().join("canonical"))?
        .ok_or("the store is READY")?;
    let primary = FailoverEndpoint::serving(&blocks, LONG_STORE_TIP)?;
    let pruned = pruned_endpoint_to(&blocks, 10, pruned_from(LONG_STORE_RECOVERY_FLOOR))?;
    let archive = FailoverEndpoint::serving(&blocks, 10)?;
    let failing_primary = primary.clone();
    let pruning_standby = pruned.clone();
    let started = StartedFailover::start_for_store(
        vec![primary, pruned, archive],
        FailoverRun {
            policy: NodeFailoverPolicy {
                standby_evaluation_interval: Duration::from_hours(1),
                switch_check_timeout: Duration::from_secs(1),
                ..NodeFailoverPolicy::default()
            },
            ..FailoverRun::to_height(10)
        },
        Some(&store_summary),
    )
    .await?;
    let failover = started.failover.clone();
    let stage_the_switch = async {
        let both_standby = wait_for_endpoint_state(&failover, 1, NodeEndpointState::Standby).await
            && wait_for_endpoint_state(&failover, 2, NodeEndpointState::Standby).await;
        *pruning_standby.storage_mode.lock() = Ok(pruned_from(LONG_STORE_RECOVERY_FLOOR + 1));
        failing_primary.set_unreachable(true);
        both_standby
    };

    let (follow_outcome, both_standby) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(60),
            follow_canonical_tip(
                store,
                started.follower_checking_retained_history(10, Duration::from_millis(50)),
            ),
        ),
        stage_the_switch
    );
    let store = follow_outcome??;
    started.stop().await?;

    assert!(both_standby, "the standbys never qualified");
    assert_eq!(failover.active_position(), 2);
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 10)?);
    Ok(())
}

/// A pruned node whose reads below its horizon fail serves following across
/// a writer restart and a replacement of the whole reorg window.
#[tokio::test]
async fn a_pruned_node_serves_following_across_a_restart_and_a_full_window_replacement()
-> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory: directory,
    } = published_long_store().await?;
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let node = pruned_endpoint_to(&blocks, 10, pruned_from(LONG_STORE_RECOVERY_FLOOR))?;
    let store = follow_canonical_tip(
        store,
        CanonicalFollower::new(
            &node,
            Arc::clone(&activations),
            checking_follow_config(10, Duration::from_millis(50)),
            &readiness,
            &cancel,
        ),
    )
    .await?;
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 10)?);
    drop(store);

    // After the restart the store is settled at 8, so its floor is 6, and a
    // fork from height 9 replaces both blocks of the window.
    let reopened = RocksDbCanonicalStore::open_ready_with_network_upgrade_schedule(
        directory.path().join("canonical"),
        &activations,
        zinder_store::RawBlobRetention::None,
        zinder_store::CanonicalReorgPolicy::new(2)?,
        zinder_store::RocksDbResourceBudget::for_local_tests(),
    )?;
    let new_floor = LONG_STORE_RECOVERY_FLOOR + 2;
    let forked = forked_parseable_chain(&blocks, 9, 12, 47)?;
    let forked_node = pruned_endpoint_to(&forked, 12, pruned_from(new_floor))?;
    let store = follow_canonical_tip(
        reopened,
        CanonicalFollower::new(
            &forked_node,
            Arc::clone(&activations),
            checking_follow_config(12, Duration::from_millis(50)),
            &readiness,
            &cancel,
        ),
    )
    .await?;

    assert_eq!(store.event_fence().visible_tip(), block_id(&forked, 12)?);
    assert_eq!(store.displaced_block_count()?, 2);
    for (node, horizon) in [
        (&node, LONG_STORE_RECOVERY_FLOOR),
        (&forked_node, new_floor),
    ] {
        let reads = node.block_reads.lock().clone();
        assert!(
            reads
                .iter()
                .all(|height| *height == BlockHeight::new(0) || height.value() >= horizon),
            "a read went below the horizon {horizon}: {reads:?}"
        );
    }
    Ok(())
}

/// Startup checks retained history against the window the writer opens
/// with.
///
/// A configured window larger than the persisted one lowers the floor
/// before any block is read. A smaller one is refused at startup, as the
/// writer's own open refuses it, so no node is admitted against a window
/// the writer would not open with.
#[tokio::test]
async fn startup_checks_retained_history_against_the_window_the_writer_opens_with() -> TestResult {
    let PublishedStore {
        blocks,
        store,
        _directory: directory,
    } = published_long_store().await?;
    drop(store);
    let store_path = directory.path().join("canonical");
    let persisted = read_ready_store_summary(&store_path)?.ok_or("the store is READY")?;
    let node = pruned_endpoint_to(&blocks, 10, pruned_from(LONG_STORE_RECOVERY_FLOOR - 1))?;
    let opened_with = |window| -> TestResult<_> {
        Ok(persisted.clone().opened_with_reorg_policy(
            &store_path,
            zinder_store::CanonicalReorgPolicy::new(window)?,
        ))
    };

    let persisted_floor = RetainedHistoryRequirement::for_store(Some(
        &opened_with(2)?.map_err(|error| format!("the persisted window must open: {error}"))?,
    ));
    assert_eq!(
        persisted_floor,
        RetainedHistoryRequirement::RecoveryFloor(BlockHeight::new(LONG_STORE_RECOVERY_FLOOR))
    );
    check_single_endpoint_retained_history(&node, persisted_floor).await?;
    let raised_floor = RetainedHistoryRequirement::for_store(Some(
        &opened_with(4)?.map_err(|error| format!("a raised window must open: {error}"))?,
    ));
    assert_eq!(
        raised_floor,
        RetainedHistoryRequirement::RecoveryFloor(BlockHeight::new(LONG_STORE_RECOVERY_FLOOR - 2))
    );
    let refusal = check_single_endpoint_retained_history(&node, raised_floor)
        .await
        .err()
        .ok_or("a horizon above the raised window's floor must be refused")?;
    assert_eq!(
        refusal.primary().map(EndpointAdmission::label),
        Some("prune_horizon_above_recovery_floor")
    );

    let lowered = opened_with(1)?
        .err()
        .ok_or("startup must refuse a window below the persisted one")?;
    let writer_open = RocksDbCanonicalStore::open_ready_with_network_upgrade_schedule(
        &store_path,
        &sample_regtest_upgrade_activations(),
        zinder_store::RawBlobRetention::None,
        zinder_store::CanonicalReorgPolicy::new(1)?,
        zinder_store::RocksDbResourceBudget::for_local_tests(),
    )
    .err()
    .ok_or("the writer must refuse a window below the persisted one")?;
    assert_eq!(lowered.to_string(), writer_open.to_string());
    Ok(())
}

/// Waits up to ten seconds for the endpoint at `position` to reach `state`.
async fn wait_for_endpoint_state(
    failover: &NodeFailover,
    position: usize,
    state: NodeEndpointState,
) -> bool {
    tokio::time::timeout(Duration::from_secs(10), async {
        while failover.endpoint_states().get(position) != Some(&state) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok()
}

fn archive_capabilities_withheld(capabilities: NodeCapabilities) -> TestResult<NodeCapabilities> {
    Ok(NodeCapabilities::new(capabilities.iter().filter(
        |capability| *capability != NodeCapability::HistoricalBlockBodies,
    ))?)
}

/// Follows the long store from 8 to 10 from `node` with a one-hour
/// retained-history interval and returns how many storage-mode reads it took.
async fn storage_reads_following_two_blocks(node: &FailoverEndpoint) -> TestResult<usize> {
    storage_reads_following_two_blocks_checking(node, Some(Duration::from_hours(1))).await
}

/// Follows the long store from 8 to 10 from `node` with the retained-history
/// interval `interval`, `None` for no check, and returns how many
/// storage-mode reads it took.
async fn storage_reads_following_two_blocks_checking(
    node: &FailoverEndpoint,
    interval: Option<Duration>,
) -> TestResult<usize> {
    let PublishedStore {
        blocks,
        store,
        _directory,
    } = published_long_store().await?;
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = CanonicalFollower::new(
        node,
        Arc::new(sample_regtest_upgrade_activations()),
        CanonicalFollowConfig {
            retained_history_check_interval: interval,
            ..checking_follow_config(10, Duration::from_hours(1))
        },
        &readiness,
        &cancel,
    );
    let store = tokio::time::timeout(
        Duration::from_secs(30),
        follow_canonical_tip(store, follower),
    )
    .await??;
    assert_eq!(store.event_fence().visible_tip(), block_id(&blocks, 10)?);
    Ok(node.storage_reads.load(Ordering::SeqCst))
}

/// A commit from an archive node reuses the archive answer of the last
/// sample, so following two blocks within one interval reads the storage
/// mode once.
#[tokio::test]
async fn archive_node_commits_reuse_the_last_archive_answer() -> TestResult {
    let PublishedStore { blocks, .. } = published_long_store().await?;
    let node = FailoverEndpoint::serving(&blocks, 10)?;
    assert_eq!(storage_reads_following_two_blocks(&node).await?, 1);
    Ok(())
}

/// A pruned node's horizon moves as it prunes, so each of its commits still
/// samples: the first due check, then one sample before each of blocks 9
/// and 10.
#[tokio::test]
async fn pruned_node_commits_each_sample_again() -> TestResult {
    let PublishedStore { blocks, .. } = published_long_store().await?;
    let node = pruned_endpoint_to(&blocks, 10, pruned_from(LONG_STORE_RECOVERY_FLOOR))?;
    assert_eq!(storage_reads_following_two_blocks(&node).await?, 3);
    Ok(())
}

/// A failed upgrade-table read retires the archive answer read before it.
///
/// The failure is a failed read of the node, so the commit after it samples
/// again: the first due check, then the sample before block 9 that the
/// failure forces. Block 10 reuses that fresh answer.
#[tokio::test]
async fn a_failed_upgrade_table_read_retires_the_archive_answer() -> TestResult {
    let PublishedStore { blocks, .. } = published_long_store().await?;
    let node = FailoverEndpoint::serving(&blocks, 10)?;
    node.fail_activation_reads.store(true, Ordering::SeqCst);
    assert_eq!(storage_reads_following_two_blocks(&node).await?, 2);
    Ok(())
}

/// Without a retained-history check, a failed upgrade-table read samples
/// nothing.
#[tokio::test]
async fn a_failed_upgrade_table_read_samples_nothing_without_a_check() -> TestResult {
    let PublishedStore { blocks, .. } = published_long_store().await?;
    let node = FailoverEndpoint::serving(&blocks, 10)?;
    node.fail_activation_reads.store(true, Ordering::SeqCst);
    assert_eq!(
        storage_reads_following_two_blocks_checking(&node, None).await?,
        0
    );
    Ok(())
}
