#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

//! `TreeStateAtHeight` answers every retained height from canonical storage.
//!
//! Each store below holds construction checkpoints only every 100 blocks, so
//! most heights are reconstructed from the nearest checkpoint and the stored
//! compact blocks. The expected trees come from appending every block's note
//! commitments from genesis, independent of any stored checkpoint.
//!
//! The tests probe the heights beside each checkpoint, pool activation, and
//! replaced range: the first height above a seed, the longest replay below a
//! checkpoint, and replays that cross an activation. Heights between them take
//! the same replay path, so probing them would only add cost: each probe
//! derives every pool's root, which takes milliseconds in a debug build.
//!
//! A height outside retained history is not found, while a retained height
//! whose seed checkpoint is missing is store damage. A read pinned to an
//! epoch keeps answering that epoch's block and tree state after a reorg.

use std::sync::Arc;

use eyre::eyre;
use serde_json::{Map, Value, json};
use tonic::{Code, Request};
use tonic_types::StatusExt as _;
use zinder_core::{
    BlockHeight, CommitmentTreeCheckpoint, Network, NetworkUpgradeActivation,
    NetworkUpgradeActivations, ShieldedProtocol,
    wire::{encode_height_key_ascending, encode_rpc_block_hash_hex},
};
use zinder_proto::capabilities::CHAIN_READ_TREE_STATE_AT_HEIGHT_V1;
use zinder_proto::v1::chain;
use zinder_proto::v1::chain::chain_index_server::ChainIndex as ChainIndexService;
use zinder_query::{
    AdmittedIngestControl, EpochPinRetention, NativeIndexGrpcAdapter, OrderedBroadcaster,
    RocksDbCanonicalReader, RocksDbWalletReader, WalletEndpointMetadata, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair,
};
use zinder_source::{NodeCapabilities, NodeCapability};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, IngestControlFixture, MockNodeSource,
    WalletServingStoreFixture, commitment_tree_checkpoints, sample_regtest_upgrade_activations,
    with_note_commitments,
};

/// Orchard activates inside the first construction gap and Ironwood inside
/// the second, so replays cross both activation boundaries.
const ORCHARD_ACTIVATION_HEIGHT: u32 = 37;
const IRONWOOD_ACTIVATION_HEIGHT: u32 = 150;

#[tokio::test]
async fn tree_state_around_checkpoints_and_activations_matches_the_trees_its_compact_blocks_build()
-> eyre::Result<()> {
    let activations = gap_activations()?;
    let chain = with_note_commitments(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(230),
        &activations,
    )?;
    let probed_heights = [
        1, 2, 36, 37, 38, 99, 100, 101, 149, 150, 151, 199, 200, 201, 229, 230,
    ]
    .map(BlockHeight::new);
    let expected = commitment_tree_checkpoints(&chain, &activations, &probed_heights)?;
    let writer = CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &activations)?;
    let served = NodelessQuery::over(writer.into_serving_store_fixture()?).await?;

    assert!(
        served
            .advertised_capabilities()
            .await?
            .iter()
            .any(|capability| capability == CHAIN_READ_TREE_STATE_AT_HEIGHT_V1),
        "tree state at height must be advertised without a node"
    );
    for checkpoint in &expected {
        served.assert_tree_state(checkpoint).await?;
    }
    let status = served
        .tree_state_status(BlockHeight::new(231))
        .await?
        .ok_or_else(|| eyre!("a height above the visible tip must be refused"))?;
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(reason(&status), "BLOCK_NOT_IN_BEST_CHAIN");
    assert_eq!(
        served.node_calls(),
        0,
        "tree state must never contact the node"
    );
    served.shutdown().await
}

#[tokio::test]
async fn tree_state_at_a_checkpointed_store_replays_from_its_history_floor() -> eyre::Result<()> {
    let activations = gap_activations()?;
    let floor_height = BlockHeight::new(130);
    let chain = with_note_commitments(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(260),
        &activations,
    )?;
    let probed_heights =
        [130, 131, 132, 149, 150, 151, 199, 200, 201, 259, 260].map(BlockHeight::new);
    let expected = commitment_tree_checkpoints(&chain, &activations, &probed_heights)?;
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_history_floor(floor_height),
        &activations,
    )?;
    let served = NodelessQuery::over(writer.into_serving_store_fixture()?).await?;

    for below_floor in [1, 100, floor_height.value() - 1] {
        let status = served
            .tree_state_status(BlockHeight::new(below_floor))
            .await?
            .ok_or_else(|| eyre!("height {below_floor} below the history floor was served"))?;
        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(reason(&status), "BLOCK_NOT_IN_BEST_CHAIN");
    }
    for checkpoint in &expected {
        served.assert_tree_state(checkpoint).await?;
    }
    assert_eq!(served.node_calls(), 0);
    served.shutdown().await
}

#[tokio::test]
async fn tree_state_after_a_live_replacement_serves_the_replacement_chain() -> eyre::Result<()> {
    let activations = gap_activations()?;
    let first_replaced_height = BlockHeight::new(131);
    let base = ChainFixture::new(Network::ZcashRegtest).extend_blocks(150);
    let original = with_note_commitments(&base, &activations)?;
    let replacement = with_note_commitments(
        &base.fork_at(first_replaced_height)?.extend_blocks(25),
        &activations,
    )?;
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&original).with_settled_tip(BlockHeight::new(120)),
        &activations,
    )?;
    writer.replace_live_blocks(&replacement, first_replaced_height)?;
    let probed_heights = [
        1, 99, 100, 101, 119, 120, 121, 130, 131, 132, 149, 150, 151, 154, 155,
    ]
    .map(BlockHeight::new);
    let expected = commitment_tree_checkpoints(&replacement, &activations, &probed_heights)?;
    let replaced_heights = [131, 132, 149, 150].map(BlockHeight::new);
    let displaced = commitment_tree_checkpoints(&original, &activations, &replaced_heights)?;
    let replacing = commitment_tree_checkpoints(&replacement, &activations, &replaced_heights)?;
    for (displaced, replacing) in displaced.iter().zip(&replacing) {
        assert_ne!(
            displaced.frontiers,
            replacing.frontiers,
            "the replacement chain must change the trees at height {}",
            displaced.block_id.height.value()
        );
    }
    let served = NodelessQuery::over(writer.into_serving_store_fixture()?).await?;

    for checkpoint in &expected {
        served.assert_tree_state(checkpoint).await?;
    }
    assert_eq!(served.node_calls(), 0);
    served.shutdown().await
}

/// Reads pinned to one epoch keep answering its snapshot through a reorg.
///
/// The client pins the epoch of its first response and reads the header,
/// compact block, and tree state at a height that a reorg then replaces.
/// Unpinned reads move to the replacement chain, and a released or unknown
/// pin fails with `CHAIN_EPOCH_PIN_UNAVAILABLE` instead of answering from
/// another chain.
#[tokio::test]
async fn a_pinned_epoch_keeps_one_snapshot_through_a_reorg_until_its_pin_is_released()
-> eyre::Result<()> {
    let activations = three_pool_activations()?;
    let probed_height = BlockHeight::new(6);
    let base = ChainFixture::new(Network::ZcashRegtest).extend_blocks(8);
    let original = with_note_commitments(&base, &activations)?;
    let replacement =
        with_note_commitments(&base.fork_at(probed_height)?.extend_blocks(3), &activations)?;
    let original_trees = commitment_tree_checkpoints(&original, &activations, &[probed_height])?;
    let replacement_trees =
        commitment_tree_checkpoints(&replacement, &activations, &[probed_height])?;
    let (original_tree, replacement_tree) =
        original_trees
            .first()
            .zip(replacement_trees.first())
            .ok_or_else(|| eyre!("both chains must have a tree state at the probed height"))?;
    assert_ne!(original_tree.block_id.hash, replacement_tree.block_id.hash);
    assert_ne!(original_tree.frontiers, replacement_tree.frontiers);

    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&original).with_settled_tip(BlockHeight::new(4)),
        &activations,
    )?;
    let mut original_store = writer.serving_store_fixture()?;
    let original_pair = crate::common::serving_pair_slot(&mut original_store)?.capture();
    writer.replace_live_blocks(&replacement, probed_height)?;
    let mut replacement_store = writer.serving_store_fixture()?;
    let replacement_pair = crate::common::serving_pair_slot(&mut replacement_store)?.capture();
    let (slot, updater) =
        WalletServingPairSlot::with_updater(original_pair, EpochPinRetention::default());
    let served = NodelessQuery::over_slot(slot, original_store).await?;

    let first = served.tree_state(probed_height, None).await?;
    let pinned_epoch_id = epoch_id_of(first.chain_view.as_ref())?;
    let before_reorg = served
        .pinned_snapshot(probed_height, pinned_epoch_id)
        .await?;
    before_reorg.assert_consistent_with(original_tree, pinned_epoch_id)?;

    updater.publish(replacement_pair)?;
    let unpinned = served.tree_state(probed_height, None).await?;
    assert_ne!(epoch_id_of(unpinned.chain_view.as_ref())?, pinned_epoch_id);
    assert_tree_state_response(&unpinned, replacement_tree)?;
    let after_reorg = served
        .pinned_snapshot(probed_height, pinned_epoch_id)
        .await?;
    assert_eq!(after_reorg, before_reorg, "a retained pin must not move");

    assert_eq!(updater.evict_retained().len(), 1);
    for unavailable_epoch_id in [pinned_epoch_id, u64::MAX] {
        let status = served
            .tree_state(probed_height, Some(unavailable_epoch_id))
            .await
            .err()
            .ok_or_else(|| eyre!("an unretained pin must be refused"))?;
        assert_pin_unavailable(&status, unavailable_epoch_id)?;
    }
    drop(replacement_store);
    served.shutdown().await
}

#[tokio::test]
async fn tree_state_without_its_history_predecessor_checkpoint_reports_damaged_storage()
-> eyre::Result<()> {
    let activations = gap_activations()?;
    let chain = with_note_commitments(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(3),
        &activations,
    )?;
    let tip_height = BlockHeight::new(3);
    let expected_tip = commitment_tree_checkpoints(&chain, &activations, &[tip_height])?;
    let writer = CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &activations)?;
    let canonical_primary_path = writer.canonical_primary_path().to_owned();
    let mut store_fixture = writer.into_serving_store_fixture()?;
    delete_tree_state_checkpoint(&canonical_primary_path, BlockHeight::new(0))?;
    let (mut canonical, wallet) = store_fixture.take_readers()?;
    canonical.try_catch_up()?;
    let slot = WalletServingPairSlot::new(Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?));
    let served = NodelessQuery::over_slot(slot, store_fixture).await?;

    for seedless in [1, 2] {
        let status = served
            .tree_state_status(BlockHeight::new(seedless))
            .await?
            .ok_or_else(|| eyre!("height {seedless} was served without a seed checkpoint"))?;
        assert_eq!(status.code(), Code::Unavailable, "height {seedless}");
        assert_eq!(reason(&status), "STORAGE_UNAVAILABLE", "height {seedless}");
    }
    for checkpoint in &expected_tip {
        served.assert_tree_state(checkpoint).await?;
    }
    let above_tip = served
        .tree_state_status(BlockHeight::new(4))
        .await?
        .ok_or_else(|| eyre!("a height above the visible tip must be refused"))?;
    assert_eq!(above_tip.code(), Code::NotFound);
    assert_eq!(reason(&above_tip), "BLOCK_NOT_IN_BEST_CHAIN");
    served.shutdown().await
}

/// Raw `payload_bytes` of a tree state whose three pools are all active.
///
/// The bytes are the base revision's wire output: pool objects in ascending
/// name order, no whitespace, `finalState` as lowercase hexadecimal. Writing
/// them out keeps the test independent of the serializer that produces them.
const THREE_POOL_PAYLOAD: &[u8] = concat!(
    r#"{"ironwood":{"commitments":{"finalState":""#,
    "01daa66d2b00030000000000000000000000000000000000000000000000000000001f",
    "00000000000000000000000000000000000000000000000000000000000000",
    r#""}},"orchard":{"commitments":{"finalState":""#,
    "0178dde6e401020000000000000000000000000000000000000000000000000000001f",
    "0180be2f81414cf2c73c2eb5c59db17b62b352d7410d78ff26aa380d51597c5c22",
    "000000000000000000000000000000000000000000000000000000000000",
    r#""}},"sapling":{"commitments":{"finalState":""#,
    "013c6ef372010100000000000000000000000000000000000000000000000000000178dde6e4",
    "000100000000000000000000000000000000000000000000000000001f",
    "011a35bf37458bdb4f7ab8cf4ad101e8b3474de87819799351ea2a0f33d529e934",
    "000000000000000000000000000000000000000000000000000000000000",
    r#""}}}"#,
)
.as_bytes();

#[tokio::test]
async fn native_tree_state_rpcs_emit_the_literal_three_pool_payload_bytes() -> eyre::Result<()> {
    let activations = three_pool_activations()?;
    let chain = with_note_commitments(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(4),
        &activations,
    )?;
    let tip_height = BlockHeight::new(4);
    let tip = commitment_tree_checkpoints(&chain, &activations, &[tip_height])?;
    let tip = tip
        .first()
        .ok_or_else(|| eyre!("the fixture chain must have a tip checkpoint"))?;
    for protocol in [
        ShieldedProtocol::Sapling,
        ShieldedProtocol::Orchard,
        ShieldedProtocol::Ironwood,
    ] {
        assert!(
            tip.frontiers.get(protocol).is_some(),
            "{protocol:?} must be active at the tip"
        );
    }
    let writer = CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &activations)?;
    let served = NodelessQuery::over(writer.into_serving_store_fixture()?).await?;

    let at_height = ChainIndexService::tree_state_at_height(
        &served.adapter,
        Request::new(chain::TreeStateAtHeightRequest {
            height: tip_height.value(),
            at_epoch_id: None,
            at_visible_tip: None,
        }),
    )
    .await?
    .into_inner();
    let latest = ChainIndexService::latest_tree_state_checkpoint(
        &served.adapter,
        Request::new(chain::LatestTreeStateCheckpointRequest::default()),
    )
    .await?
    .into_inner();

    assert_eq!(at_height.payload_bytes, THREE_POOL_PAYLOAD);
    assert_eq!(latest.payload_bytes, THREE_POOL_PAYLOAD);
    served.shutdown().await
}

/// Regtest activations where Sapling, Orchard, and Ironwood are all active
/// by height 3.
fn three_pool_activations() -> eyre::Result<NetworkUpgradeActivations> {
    let sample = sample_regtest_upgrade_activations();
    let activations = sample
        .activations()
        .iter()
        .map(|activation| {
            let activation_height = match activation.name.as_str() {
                "NU5" | "NU6" | "NU6.1" | "NU6.2" => BlockHeight::new(2),
                "NU6.3" | "NU7" => BlockHeight::new(3),
                _ => activation.activation_height,
            };
            NetworkUpgradeActivation {
                activation_height,
                ..activation.clone()
            }
        })
        .collect();
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        activations,
    )?)
}

/// Regtest activations with Orchard and Ironwood activating between
/// construction checkpoints.
fn gap_activations() -> eyre::Result<NetworkUpgradeActivations> {
    let sample = sample_regtest_upgrade_activations();
    let activations = sample
        .activations()
        .iter()
        .map(|activation| {
            let activation_height = match activation.name.as_str() {
                "NU5" | "NU6" | "NU6.1" | "NU6.2" => BlockHeight::new(ORCHARD_ACTIVATION_HEIGHT),
                "NU6.3" => BlockHeight::new(IRONWOOD_ACTIVATION_HEIGHT),
                _ => activation.activation_height,
            };
            NetworkUpgradeActivation {
                activation_height,
                ..activation.clone()
            }
        })
        .collect();
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        activations,
    )?)
}

/// A native query whose node advertises nothing it can serve and counts
/// every call it receives.
struct NodelessQuery {
    adapter: NativeIndexGrpcAdapter<
        WalletServingQuery<Option<OrderedBroadcaster<MockNodeSource>>, AdmittedIngestControl>,
    >,
    node: MockNodeSource,
    _store_fixture: WalletServingStoreFixture,
    ingest_control_fixture: IngestControlFixture,
}

impl NodelessQuery {
    async fn over(mut store_fixture: WalletServingStoreFixture) -> eyre::Result<Self> {
        let slot = crate::common::serving_pair_slot(&mut store_fixture)?;
        Self::over_slot(slot, store_fixture).await
    }

    /// Serves `slot`, whose readers `store_fixture` keeps the paths of.
    async fn over_slot(
        slot: WalletServingPairSlot,
        store_fixture: WalletServingStoreFixture,
    ) -> eyre::Result<Self> {
        let node = unreachable_node()?;
        let (ingest_control, ingest_control_fixture) =
            crate::common::admitted_ingest_control_fixture().await?;
        let query = WalletServingQuery::from_admitted_native_serving_pair(slot, ingest_control)
            .with_node_broadcast(Some(OrderedBroadcaster::new(node.clone(), [])));
        Ok(Self {
            adapter: NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default()),
            node,
            _store_fixture: store_fixture,
            ingest_control_fixture,
        })
    }

    async fn advertised_capabilities(&self) -> eyre::Result<Vec<String>> {
        Ok(
            ChainIndexService::server_info(
                &self.adapter,
                Request::new(chain::ServerInfoRequest {}),
            )
            .await?
            .into_inner()
            .info
            .and_then(|server_info| server_info.common)
            .ok_or_else(|| eyre!("ServerInfo omitted common metadata"))?
            .capabilities,
        )
    }

    async fn assert_tree_state(&self, expected: &CommitmentTreeCheckpoint) -> eyre::Result<()> {
        let height = expected.block_id.height;
        let response = self
            .tree_state(height, None)
            .await
            .map_err(|status| eyre!("height {} was refused: {status:?}", height.value()))?;
        assert_tree_state_response(&response, expected)
    }

    async fn tree_state(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<u64>,
    ) -> Result<chain::TreeStateResponse, tonic::Status> {
        Ok(ChainIndexService::tree_state_at_height(
            &self.adapter,
            Request::new(chain::TreeStateAtHeightRequest {
                height: height.value(),
                at_epoch_id,
                at_visible_tip: None,
            }),
        )
        .await?
        .into_inner())
    }

    /// Reads the header, compact block, and tree state at `height`, each
    /// pinned to `chain_epoch_id`.
    async fn pinned_snapshot(
        &self,
        height: BlockHeight,
        chain_epoch_id: u64,
    ) -> eyre::Result<PinnedSnapshot> {
        let header = ChainIndexService::block_header_by_selector(
            &self.adapter,
            Request::new(chain::BlockSelectorRequest {
                include_consensus_header: false,
                selector: Some(chain::BlockSelector {
                    selector: Some(chain::block_selector::Selector::Height(height.value())),
                }),
                at_epoch_id: Some(chain_epoch_id),
                at_visible_tip: None,
            }),
        )
        .await?
        .into_inner();
        let compact_block = ChainIndexService::compact_block(
            &self.adapter,
            Request::new(chain::CompactBlockRequest {
                height: height.value(),
                at_epoch_id: Some(chain_epoch_id),
                at_visible_tip: None,
            }),
        )
        .await?
        .into_inner();
        let tree_state = self.tree_state(height, Some(chain_epoch_id)).await?;
        Ok(PinnedSnapshot {
            header,
            compact_block,
            tree_state,
        })
    }

    async fn tree_state_status(&self, height: BlockHeight) -> eyre::Result<Option<tonic::Status>> {
        Ok(self.tree_state(height, None).await.err())
    }

    fn node_calls(&self) -> usize {
        self.node.call_count()
    }

    async fn shutdown(self) -> eyre::Result<()> {
        self.ingest_control_fixture.shutdown().await?;
        Ok(())
    }
}

/// Native reads at one height, each pinned to the same chain epoch.
#[derive(Debug, PartialEq)]
struct PinnedSnapshot {
    header: chain::BlockHeaderResponse,
    compact_block: chain::CompactBlockResponse,
    tree_state: chain::TreeStateResponse,
}

impl PinnedSnapshot {
    /// Checks that every read answers from `chain_epoch_id` and names the
    /// block whose tree state is `expected`.
    fn assert_consistent_with(
        &self,
        expected: &CommitmentTreeCheckpoint,
        chain_epoch_id: u64,
    ) -> eyre::Result<()> {
        for chain_view in [
            self.header.chain_view.as_ref(),
            self.compact_block.chain_view.as_ref(),
            self.tree_state.chain_view.as_ref(),
        ] {
            assert_eq!(epoch_id_of(chain_view)?, chain_epoch_id);
        }
        let expected_hash = encode_rpc_block_hash_hex(expected.block_id.hash);
        let header_block = self
            .header
            .block_header
            .as_ref()
            .and_then(|header| header.block_id.as_ref())
            .ok_or_else(|| eyre!("the header response omitted its block identity"))?;
        let compact_block = self
            .compact_block
            .compact_block
            .as_ref()
            .ok_or_else(|| eyre!("the compact-block response omitted its block"))?;
        assert_eq!(header_block.height, expected.block_id.height.value());
        assert_eq!(header_block.block_hash, expected_hash);
        assert_eq!(compact_block.height, expected.block_id.height.value());
        assert_eq!(compact_block.block_hash, expected_hash);
        assert_tree_state_response(&self.tree_state, expected)
    }
}

fn assert_tree_state_response(
    response: &chain::TreeStateResponse,
    expected: &CommitmentTreeCheckpoint,
) -> eyre::Result<()> {
    let height = expected.block_id.height.value();
    let payload: Value = serde_json::from_slice(&response.payload_bytes)?;
    assert_eq!(response.height, height);
    assert_eq!(
        response.block_hash,
        encode_rpc_block_hash_hex(expected.block_id.hash),
        "block hash at height {height}"
    );
    assert_eq!(
        response.block_time_seconds,
        Some(expected.block_time_seconds),
        "block time at height {height}"
    );
    assert_eq!(
        payload,
        expected_payload(expected),
        "tree state at height {height}"
    );
    Ok(())
}

fn epoch_id_of(chain_view: Option<&chain::ChainView>) -> eyre::Result<u64> {
    chain_view
        .and_then(|chain_view| chain_view.chain_epoch.as_ref())
        .map(|chain_epoch| chain_epoch.chain_epoch_id)
        .ok_or_else(|| eyre!("the response omitted its chain epoch"))
}

/// Checks the status a pinned read gets when no retained epoch answers its
/// pin.
fn assert_pin_unavailable(status: &tonic::Status, chain_epoch_id: u64) -> eyre::Result<()> {
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(reason(status), "CHAIN_EPOCH_PIN_UNAVAILABLE");
    let violation = status
        .get_details_precondition_failure()
        .and_then(|failure| failure.violations.into_iter().next())
        .ok_or_else(|| eyre!("the status carries no precondition violation"))?;
    assert_eq!(violation.r#type, "CHAIN_EPOCH_PIN_UNAVAILABLE");
    assert_eq!(violation.subject, format!("chain_epoch:{chain_epoch_id}"));
    Ok(())
}

fn expected_payload(checkpoint: &CommitmentTreeCheckpoint) -> Value {
    let mut payload = Map::new();
    for protocol in [
        ShieldedProtocol::Sapling,
        ShieldedProtocol::Orchard,
        ShieldedProtocol::Ironwood,
    ] {
        if let Some(frontier) = checkpoint.frontiers.get(protocol) {
            payload.insert(
                protocol.rpc_pool_name().to_owned(),
                json!({
                    "commitments": {
                        "finalState": hex::encode(frontier.final_state_bytes())
                    }
                }),
            );
        }
    }
    Value::Object(payload)
}

/// Deletes the stored tree-state checkpoint at `height` from a closed
/// canonical primary, as store damage would.
#[allow(
    clippy::disallowed_methods,
    reason = "test inspects or mutates raw RocksDB column families outside the bounded production open path"
)]
fn delete_tree_state_checkpoint(
    canonical_primary_path: &std::path::Path,
    height: BlockHeight,
) -> eyre::Result<()> {
    let options = rust_rocksdb::Options::default();
    let families = rust_rocksdb::DB::list_cf(&options, canonical_primary_path)?;
    let db = rust_rocksdb::DB::open_cf(&options, canonical_primary_path, &families)?;
    let family = db
        .cf_handle("tree_state_checkpoint")
        .ok_or_else(|| eyre!("the canonical primary has no tree-state checkpoint family"))?;
    db.delete_cf(&family, encode_height_key_ascending(height))?;
    db.flush_cf(&family)?;
    Ok(())
}

fn reason(status: &tonic::Status) -> String {
    status
        .get_details_error_info()
        .map_or_default(|error_info| error_info.reason)
}

/// Node double that admits discovery only and fails every call.
fn unreachable_node() -> eyre::Result<MockNodeSource> {
    Ok(
        MockNodeSource::unreachable("tree-state test node is unreachable")
            .with_capabilities(NodeCapabilities::new([NodeCapability::OpenRpcDiscovery])?),
    )
}
