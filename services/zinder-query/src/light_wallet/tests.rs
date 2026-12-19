use std::{num::NonZeroU32, sync::Arc, time::Duration};

use arc_swap::ArcSwap;
use eyre::{Result, eyre};
use metrics_exporter_prometheus::PrometheusBuilder;
use zinder_core::{BlockHeight, Network};
use zinder_source::{NodeAuth, ZebraJsonRpcSource};
use zinder_testkit::{
    ChainFixture, LogCapture, WalletServingStoreFixture, sample_regtest_upgrade_activations,
};

use super::{
    LightWalletNodeQuery, TreeStateReplayLimit, canonical_latest_tree_state_checkpoint,
    tree_state_response,
};
use crate::{
    CanonicalReader as _, IntoArcServedReader as _, QueryError, RocksDbCanonicalReader,
    ServedTreeStateHex,
};

fn reader(
    chain: &ChainFixture,
) -> Result<(WalletServingStoreFixture, Arc<RocksDbCanonicalReader>)> {
    let mut store =
        WalletServingStoreFixture::from_chain(chain, &sample_regtest_upgrade_activations())?;
    let (canonical, _) = store.take_readers()?;
    let reader = Arc::new(RocksDbCanonicalReader::new(canonical)?);
    Ok((store, reader))
}

fn query(slot: &Arc<ArcSwap<RocksDbCanonicalReader>>) -> Result<LightWalletNodeQuery> {
    let capture = Arc::clone(slot);
    Ok(LightWalletNodeQuery::new(
        move || capture.load_full(),
        ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            "http://127.0.0.1:1",
            NodeAuth::None,
            Duration::from_secs(1),
        )?,
        Duration::from_secs(1),
        NonZeroU32::MIN,
    ))
}

#[tokio::test]
async fn queued_replay_releases_the_generation_and_rejects_a_replaced_block() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(24);
    let height = BlockHeight::new(17);
    let (_old_store, original) = reader(&chain)?;
    let (_new_store, replacement) = reader(&chain.fork_at(height)?.extend_blocks(8))?;
    assert!(matches!(
        original.tree_state_lookup(height, None).await?,
        Some(zinder_store::TreeStateLookup::Replay(_))
    ));
    let slot = Arc::new(ArcSwap::from(original));
    let mut query = query(&slot)?;
    query.replays = TreeStateReplayLimit::new(NonZeroU32::MIN, Duration::from_secs(5))
        .with_waiters_per_slot(NonZeroU32::MIN);
    let occupied = query.replays.admit().await?;
    let queued = {
        let query = query.clone();
        let initial = slot.load_full();
        tokio::spawn(async move { query.tree_state(initial, Some(height)).await })
    };
    let old = slot.swap(replacement);
    tokio::time::timeout(Duration::from_secs(3), async {
        while Arc::strong_count(&old) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let refused = query
        .tree_state(Arc::clone(&old), Some(BlockHeight::new(16)))
        .await;
    assert!(
        matches!(refused, Err(QueryError::TreeStateReplayLimitReached { .. })),
        "{refused:?}"
    );
    drop(occupied);
    assert!(matches!(
        queued.await?,
        Err(QueryError::BlockNotInBestChain)
    ));
    let final_state = query.tree_state(slot.load_full(), Some(height)).await?;
    assert_eq!(
        final_state.block_hash,
        slot.load_full()
            .block_header_at(height)
            .await?
            .ok_or_else(|| eyre!("replacement header missing"))?
            .block_hash
    );
    Ok(())
}

#[tokio::test]
async fn a_cached_reader_recaptures_once_and_rejects_a_replacement_fork() -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(4);
    let height = Some(BlockHeight::new(2));
    let (_old, original) = reader(&chain)?;
    let (_new, replacement) = reader(&chain.fork_at(BlockHeight::new(2))?.extend_blocks(3))?;
    let slot = Arc::new(ArcSwap::from(Arc::clone(&original)));
    let mut query = query(&slot)?;
    let expected = query.tree_state(Arc::clone(&original), height).await?;
    let captures = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&captures);
    let current = Arc::clone(&slot);
    query.capture = Arc::new(move || {
        observed.fetch_add(1, Ordering::Relaxed);
        current.load_full().into_arc_served_reader()
    });
    assert_eq!(
        query.tree_state(Arc::clone(&original), height).await?,
        expected
    );
    assert_eq!(captures.load(Ordering::Relaxed), 1);
    slot.store(replacement);
    assert!(matches!(
        query.tree_state(original, height).await,
        Err(QueryError::BlockNotInBestChain)
    ));
    Ok(())
}

#[tokio::test]
async fn latest_tree_state_reads_storage_once_per_reader_generation() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(4);
    let tip = BlockHeight::new(4);
    let (_old_store, original) = reader(&chain)?;
    let (_new_store, replacement) = reader(&chain.fork_at(tip)?.extend_blocks(1))?;
    let slot = Arc::new(ArcSwap::from(Arc::clone(&original)));
    let query = query(&slot)?;

    let first = query.tree_state(Arc::clone(&original), None).await?;
    let first_hex = query.tree_state_hex(Arc::clone(&original), None).await?;
    assert_eq!(query.tree_state(Arc::clone(&original), None).await?, first);
    assert_eq!(
        query.tree_state_hex(Arc::clone(&original), None).await?,
        first_hex
    );
    assert_eq!(first.height, tip);
    assert_eq!(
        original.storage_reads_for_test(),
        1,
        "one reader generation reads its latest checkpoint once"
    );

    slot.store(Arc::clone(&replacement));
    let forked_hex = query.tree_state_hex(Arc::clone(&replacement), None).await?;
    let forked = query.tree_state(Arc::clone(&replacement), None).await?;
    assert_eq!(replacement.storage_reads_for_test(), 1);
    assert_eq!(forked_hex, ServedTreeStateHex::from_tree_state(&forked));
    assert_eq!(forked.height, tip);
    assert_ne!(forked.block_hash, first.block_hash);

    assert_eq!(
        query.tree_state_hex(Arc::clone(&original), None).await?,
        first_hex,
        "a request holding the replaced generation answers for its captured epoch"
    );
    assert_eq!(original.storage_reads_for_test(), 1);
    Ok(())
}

#[tokio::test]
async fn cached_latest_tree_state_matches_the_uncached_computation() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(4);
    let (_store, reader) = reader(&chain)?;
    let epoch = reader.chain_epoch();
    let uncached = tree_state_response(
        epoch,
        canonical_latest_tree_state_checkpoint(reader.as_ref(), epoch.visible_tip_height).await?,
    );
    let slot = Arc::new(ArcSwap::from(Arc::clone(&reader)));
    let query = query(&slot)?;

    for _ in 0..2 {
        assert_eq!(
            query.tree_state_hex(Arc::clone(&reader), None).await?,
            ServedTreeStateHex::from_tree_state(&uncached)
        );
        assert_eq!(query.tree_state(Arc::clone(&reader), None).await?, uncached);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_tree_state_cache_refuses_reorged_pin_before_slot_refresh() -> Result<()> {
    use zinder_core::UnixTimestampMillis;

    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let chain = ChainFixture::new(network).extend_blocks(3);
    let segment_dir = tempfile::tempdir()?;
    let (mut writer, captured) =
        open_postgres_tree_state_fixture(&chain, segment_dir.path()).await?;
    let epoch = captured.chain_epoch();
    let settled_height = epoch.settled_tip_height;
    let tip_height = epoch.visible_tip_height;
    let current = Arc::clone(&captured);
    let mut query = LightWalletNodeQuery::new(
        move || Arc::clone(&current),
        ZebraJsonRpcSource::new(
            network,
            "http://127.0.0.1:1",
            NodeAuth::None,
            Duration::from_secs(1),
        )?,
        Duration::ZERO,
        NonZeroU32::MIN,
    );
    query.replays = TreeStateReplayLimit::new(NonZeroU32::MIN, Duration::ZERO);
    let replay_height = BlockHeight::new(1);
    let held = query.replays.admit().await?;
    let refused = query
        .tree_state(Arc::clone(&captured), Some(replay_height))
        .await;
    assert!(matches!(
        refused,
        Err(QueryError::TreeStateReplayLimitReached { .. })
    ));
    query
        .tree_state(Arc::clone(&captured), Some(settled_height))
        .await?;
    drop(held);

    let replayed = query
        .tree_state(Arc::clone(&captured), Some(replay_height))
        .await?;
    assert_eq!(replayed.height, replay_height);

    assert!(
        query
            .replays
            .cached_for_generation_addr(settled_height, tip_height, captured.generation_addr(),)
            .is_some()
    );

    let uncached = tree_state_response(
        epoch,
        canonical_latest_tree_state_checkpoint(captured.as_ref(), tip_height).await?,
    );
    assert_eq!(
        query.tree_state_hex(Arc::clone(&captured), None).await?,
        ServedTreeStateHex::from_tree_state(&uncached)
    );
    assert_eq!(
        query.tree_state(Arc::clone(&captured), None).await?,
        uncached
    );

    let fork = chain.fork_at(tip_height)?.extend_blocks(1);
    let replacement = postgres_tree_state_blocks(&fork)?
        .pop()
        .ok_or_else(|| eyre!("missing replacement"))?;
    writer
        .commit_live_replacement(
            tip_height,
            vec![(replacement, Vec::new())],
            &activations,
            UnixTimestampMillis::new(2),
        )
        .await?;

    assert_tree_state_refuses_replaced_pin(&query, captured, settled_height).await;
    Ok(())
}

async fn assert_tree_state_refuses_replaced_pin(
    query: &LightWalletNodeQuery,
    captured: Arc<crate::ServedCanonicalReader>,
    settled_height: BlockHeight,
) {
    let epoch = captured.chain_epoch().id;
    let logs = LogCapture::install_for_target("zinder::query");
    for read in [
        query
            .tree_state(Arc::clone(&captured), Some(settled_height))
            .await,
        query.tree_state(Arc::clone(&captured), None).await,
    ] {
        assert!(
            matches!(
                read,
                Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id }) if chain_epoch_id == epoch
            ),
            "{read:?}"
        );
    }
    let hex = query.tree_state_hex(captured, Some(settled_height)).await;
    assert!(
        matches!(
            hex,
            Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id }) if chain_epoch_id == epoch
        ),
        "{hex:?}"
    );
    assert!(logs.any(|event| {
        event
            .field("error")
            .is_some_and(|error| error.contains("replaced by reorg"))
    }));
}

async fn open_postgres_tree_state_fixture(
    chain: &ChainFixture,
    segment_dir: &std::path::Path,
) -> Result<(
    zinder_postgres::PostgresCanonicalWriter,
    Arc<crate::ServedCanonicalReader>,
)> {
    use zinder_core::{BlockId, UnixTimestampMillis};
    use zinder_postgres::{
        PostgresCanonicalBuilder, PostgresPoolConfig, PostgresReaderConfig, PostgresSslMode,
        PostgresWriterConfig,
    };
    use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
    use zinder_store::{CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention};

    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let blocks = postgres_tree_state_blocks(chain)?;
    let settled = blocks[1]
        .tree_state_checkpoint
        .as_ref()
        .ok_or_else(|| eyre!("missing settled checkpoint"))?
        .block_id;
    let tip = BlockId::new(BlockHeight::new(3), blocks[2].facts.block_header.block_hash);
    let schema = format!("zpg_light_wallet_cache_{}", std::process::id());
    let database_url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let mut pool = PostgresPoolConfig::new(database_url.into(), schema);
    pool.ssl_mode = PostgresSslMode::Prefer;
    let blobs: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(segment_dir)?);
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(10)?,
    )?;
    zinder_postgres::upgrade_canonical_schema(&pool, activations.network()).await?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        PostgresWriterConfig::new(pool.clone(), Arc::clone(&blobs), "light-wallet-cache-test"),
        plan,
        [0x42; 32],
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(settled, UnixTimestampMillis::new(1), &activations)
        .await?;

    let (_, snapshot, _) = zinder_postgres::PostgresCanonicalReader::open(
        PostgresReaderConfig::new(pool, blobs, network),
    )
    .await?;
    let captured = Arc::new(crate::PostgresSnapshotReader::new(snapshot)).into_arc_served_reader();
    Ok((writer, captured))
}

fn postgres_tree_state_blocks(
    chain: &ChainFixture,
) -> Result<Vec<zinder_store::CanonicalBuildBlock>> {
    use zinder_canonical_facts::{
        CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
        SerializedBytesDigest, encode_canonical_block_replay,
    };
    use zinder_core::{
        BlockId, CommitmentTreeAccumulator, CommitmentTreeCheckpoint, CommitmentTreeFrontiers,
        CompactBlock,
    };
    let activations = sample_regtest_upgrade_activations();
    let mut trees = CommitmentTreeAccumulator::from_validated_frontiers(
        BlockHeight::new(0),
        &CommitmentTreeFrontiers::default(),
        &activations,
    )?;
    let mut blocks = Vec::new();
    for block in chain.blocks() {
        let mut header = block.block_header_artifact();
        if blocks.is_empty() {
            header.parent_hash = activations.network().genesis_hash();
        }
        let block_id = BlockId::new(header.height, header.block_hash);
        let facts = CanonicalBlockFacts {
            block_header: header,
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
            transactions: Vec::new(),
        };
        let replay_envelope = encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
        trees.append_block_commitments(block.height, &[], &[], &[])?;
        blocks.push(zinder_store::CanonicalBuildBlock {
            proof_input: None,
            compact_block: CompactBlock::empty(
                block_id,
                facts.block_header.parent_hash,
                block.block_time_seconds,
                block.compact_block_artifact().chain_metadata(),
            ),
            facts,
            replay_envelope,
            tip_metadata: trees.tip_metadata(),
            tree_state_checkpoint: if block.height == BlockHeight::new(1) {
                None
            } else {
                Some(CommitmentTreeCheckpoint::new(
                    block_id,
                    block.block_time_seconds,
                    trees.cross_checked_frontiers()?,
                ))
            },
            transaction_blobs: Vec::new(),
            block_blob: None,
        });
    }
    Ok(blocks)
}

#[tokio::test]
async fn replacement_keeps_the_queued_wallet_ahead_of_the_next_admission() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let (_old, initial) = reader(&chain)?;
    let (_new, replacement) = reader(&chain.extend_blocks(1))?;
    let slot = Arc::new(ArcSwap::from(initial.clone()));
    let mut query = query(&slot)?;
    query.replays = TreeStateReplayLimit::new(NonZeroU32::MIN, Duration::from_secs(4));
    let occupied = query.replays.admit().await?;
    let first = tokio::spawn({
        let query = query.clone();
        async move { query.tree_state(initial, Some(BlockHeight::new(2))).await }
    });
    query.replays.wait_for_waiters(1).await?;
    let later = query.replays.admit();
    tokio::pin!(later);
    assert!(futures_util::poll!(&mut later).is_pending());
    slot.store(replacement);
    drop(occupied);
    let answer = first.await??;
    assert_eq!(answer.height, BlockHeight::new(2));
    assert_eq!(answer.chain_epoch.visible_tip_height, BlockHeight::new(4));
    drop(later.await?);
    Ok(())
}

#[tokio::test]
async fn tree_state_metrics_count_each_height_read_from_its_served_outcome() -> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let (_initial_store, initial) = reader(&chain)?;
    let slot = Arc::new(ArcSwap::from(Arc::clone(&initial)));
    let query = query(&slot)?;
    query.tree_state(Arc::clone(&initial), None).await?;
    query
        .tree_state(Arc::clone(&initial), Some(BlockHeight::new(3)))
        .await?;
    let height = BlockHeight::new(2);
    let Some(zinder_store::TreeStateLookup::Replay(replay)) =
        initial.tree_state_lookup(height, None).await?
    else {
        return Err(eyre!("expected to rebuild the tree state at height 2"));
    };
    query.tree_state(Arc::clone(&initial), Some(height)).await?;

    let mut stored = WalletServingStoreFixture::from_chain_after_live_append(
        &chain,
        &sample_regtest_upgrade_activations(),
    )?;
    let (canonical, _) = stored.take_readers()?;
    slot.store(Arc::new(RocksDbCanonicalReader::new(canonical)?));
    query.tree_state(initial, Some(height)).await?;

    let rendered = metrics.render();
    for expected in [
        r#"zinder_query_tree_state_reads_total{source="stored"} 2"#,
        r#"zinder_query_tree_state_reads_total{source="replayed"} 1"#,
        "zinder_query_tree_state_replayed_blocks_count 1",
        &format!(
            "zinder_query_tree_state_replayed_blocks_sum {}",
            replay.replayed_blocks()
        ),
        r#"zinder_query_tree_state_replayed_commitments_count{pool="sapling"} 1"#,
        r#"zinder_query_tree_state_replayed_commitments_count{pool="orchard"} 1"#,
        r#"zinder_query_tree_state_replayed_commitments_count{pool="ironwood"} 1"#,
        "zinder_query_tree_state_replay_duration_seconds_count 1",
        "zinder_query_tree_state_replay_admissions_total 1",
    ] {
        assert!(
            rendered.lines().any(|line| line == expected),
            "missing {expected}:\n{rendered}"
        );
    }
    Ok(())
}

/// The sample regtest upgrades one per height, so the node's upgrade table
/// compares equal whatever order it lists them in.
fn one_upgrade_per_height() -> Result<zinder_core::NetworkUpgradeActivations> {
    Ok(zinder_core::NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        sample_regtest_upgrade_activations()
            .activations()
            .iter()
            .zip(1..)
            .map(
                |(activation, height)| zinder_core::NetworkUpgradeActivation {
                    activation_height: BlockHeight::new(height),
                    ..activation.clone()
                },
            )
            .collect(),
    )?)
}

/// A node double that serves `schedule` and holds `tip` at its height.
fn node_holding(
    schedule: &zinder_core::NetworkUpgradeActivations,
    tip: zinder_core::BlockHash,
) -> Result<zinder_testkit::JsonRpcTestServer> {
    use serde_json::json;
    use zinder_testkit::{RpcReply, method};
    let upgrades: serde_json::Map<String, serde_json::Value> = schedule
        .activations()
        .iter()
        .map(|activation| {
            (
                zinder_core::wire::encode_branch_id_hex(activation.branch_id),
                json!({"name": activation.name, "status": "active",
                    "activationheight": activation.activation_height.value()}),
            )
        })
        .collect();
    zinder_testkit::JsonRpcTestServer::start([
        method("rpc.discover")
            .reply_with(|_| RpcReply::result(json!({"methods": [{"name": "sendrawtransaction"}]}))),
        method("getblockchaininfo")
            .reply_with(move |_| RpcReply::result(json!({ "upgrades": upgrades }))),
        method("getblockhash").reply_with(move |_| {
            RpcReply::result(json!(zinder_core::wire::encode_rpc_block_hash_hex(tip)))
        }),
    ])
}

#[tokio::test]
async fn node_admission_checks_the_reader_the_request_captured() -> Result<()> {
    let schedule = one_upgrade_per_height()?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(12);
    let sibling = chain.fork_at(BlockHeight::new(12))?.extend_blocks(1);
    let open = |chain: &ChainFixture| -> Result<_> {
        let mut store = WalletServingStoreFixture::from_chain(chain, &schedule)?;
        let reader = Arc::new(RocksDbCanonicalReader::new(store.take_readers()?.0)?);
        Ok((store, reader))
    };
    let (_captured_store, captured) = open(&chain)?;
    let (_sibling_store, published) = open(&sibling)?;
    let request_target = super::VerifiedNodeTarget::of(&captured)?;
    let published_target = super::VerifiedNodeTarget::of(&published)?;
    // The reader the request captured is replaced by a sibling, and the node
    // follows the sibling.
    let slot = Arc::new(ArcSwap::from(Arc::clone(&published)));
    let tip = sibling
        .blocks()
        .last()
        .ok_or_else(|| eyre!("missing sibling tip"))?
        .hash;
    let node = node_holding(&schedule, tip)?;
    let capture = Arc::clone(&slot);
    let query = LightWalletNodeQuery::new(
        move || capture.load_full(),
        ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            node.url(),
            NodeAuth::None,
            Duration::from_secs(2),
        )?,
        Duration::from_secs(1),
        NonZeroU32::MIN,
    );

    assert!(
        query.verified_node(&request_target).await.is_err(),
        "admitted a node that does not hold the captured reader's tip"
    );
    query.verified_node(&published_target).await?;
    Ok(())
}

/// While ingest holds below an upgrade that only the node's table names, one
/// above the served tip, reads of the served chain keep their node and new
/// transactions do not.
#[tokio::test]
async fn a_node_only_upgrade_above_the_served_tip_keeps_reads_and_refuses_new_transactions()
-> Result<()> {
    let schedule = one_upgrade_per_height()?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(12);
    let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let reader = Arc::new(RocksDbCanonicalReader::new(store.take_readers()?.0)?);
    let tip = chain
        .blocks()
        .last()
        .ok_or_else(|| eyre!("missing chain tip"))?;
    let held_upgrade = tip
        .height
        .next()
        .ok_or_else(|| eyre!("the tip is the last height"))?;
    let mut node_table = schedule.activations().to_vec();
    node_table.push(zinder_core::NetworkUpgradeActivation {
        branch_id: zinder_core::ConsensusBranchId::new(0x4242_4242),
        activation_height: held_upgrade,
        name: "Undecodable".to_owned(),
    });
    let node = node_holding(
        &zinder_core::NetworkUpgradeActivations::new(Network::ZcashRegtest, node_table)?,
        tip.hash,
    )?;
    let served = Arc::clone(&reader);
    let query = LightWalletNodeQuery::new(
        move || Arc::clone(&served),
        ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            node.url(),
            NodeAuth::None,
            Duration::from_secs(2),
        )?,
        Duration::from_secs(1),
        NonZeroU32::MIN,
    );
    let reads = super::VerifiedNodeTarget::of(&reader)?;
    let new_transactions = super::VerifiedNodeTarget::for_new_transactions(&reader)?;
    let schedule_mismatch = |outcome: &std::result::Result<_, zinder_source::SourceError>| {
        matches!(
            outcome,
            Err(zinder_source::SourceError::SourceProtocolMismatch { .. })
        )
    };

    query.schedule_verified_node(&reads).await?;
    query.verified_node(&reads).await?;
    let refused = query.verified_node(&new_transactions).await.map(|_| ());
    assert!(schedule_mismatch(&refused), "{refused:?}");
    let refused =
        query
            .verified_current_node()
            .await
            .map(|_| ())
            .map_err(|refusal| match refusal {
                super::CurrentVerificationError::Node(error) => error,
                changing @ super::CurrentVerificationError::ServedViewChanging { .. } => {
                    zinder_source::SourceError::NodeUnavailable {
                        reason: changing.to_string(),
                    }
                }
            });
    assert!(schedule_mismatch(&refused), "{refused:?}");
    // The refused checks keep the node's table, so reads still pass.
    query.schedule_verified_node(&reads).await?;
    assert!(query.upstream_node_identity().is_none());
    Ok(())
}

/// Readers that a node double publishes, one before it answers each
/// `getblockhash` call, so the served view changes during verification.
type Publications =
    Arc<parking_lot::Mutex<std::collections::VecDeque<Arc<RocksDbCanonicalReader>>>>;

/// A light-wallet query whose served reader the node double moves.
struct MovingView {
    node: zinder_testkit::JsonRpcTestServer,
    query: LightWalletNodeQuery,
    publications: Publications,
    /// Keeps every reader's store open.
    _stores: Vec<WalletServingStoreFixture>,
    readers: Vec<Arc<RocksDbCanonicalReader>>,
}

/// How the node double answers `getblockhash`.
#[derive(Clone, Copy)]
enum TipReply {
    /// The hash `node_chain` holds at the height.
    Chain,
    /// The error a node that has not reached the height returns.
    OutOfRange,
}

impl MovingView {
    /// Serves the first of `chains`, with a node double whose best chain is
    /// `node_chain`.
    fn start(chains: &[ChainFixture], node_chain: &ChainFixture, tip: TipReply) -> Result<Self> {
        use serde_json::json;
        use zinder_testkit::{RpcReply, method};

        let schedule = one_upgrade_per_height()?;
        let mut stores = Vec::new();
        let mut readers = Vec::new();
        for chain in chains {
            let mut store = WalletServingStoreFixture::from_chain(chain, &schedule)?;
            readers.push(Arc::new(RocksDbCanonicalReader::new(
                store.take_readers()?.0,
            )?));
            stores.push(store);
        }
        let first = readers.first().ok_or_else(|| eyre!("no served chain"))?;
        let slot = Arc::new(ArcSwap::from(Arc::clone(first)));
        let publications = Publications::default();
        let hashes: std::collections::HashMap<u64, zinder_core::BlockHash> = node_chain
            .blocks()
            .iter()
            .map(|block| (u64::from(block.height.value()), block.hash))
            .collect();
        let upgrades: serde_json::Map<String, serde_json::Value> = schedule
            .activations()
            .iter()
            .map(|activation| {
                (
                    zinder_core::wire::encode_branch_id_hex(activation.branch_id),
                    json!({"name": activation.name, "status": "active",
                        "activationheight": activation.activation_height.value()}),
                )
            })
            .collect();
        let (published, served) = (Arc::clone(&publications), Arc::clone(&slot));
        let node = zinder_testkit::JsonRpcTestServer::start([
            method("rpc.discover").reply_with(|_| {
                RpcReply::result(json!({"methods": [{"name": "sendrawtransaction"}]}))
            }),
            method("getblockchaininfo")
                .reply_with(move |_| RpcReply::result(json!({ "upgrades": upgrades }))),
            method("getblockhash").reply_with(move |params| {
                let next = published.lock().pop_front();
                if let Some(next) = next {
                    served.store(next);
                }
                let hash = params
                    .get(0)
                    .and_then(serde_json::Value::as_u64)
                    .and_then(|height| hashes.get(&height));
                match (tip, hash) {
                    (TipReply::Chain, Some(hash)) => {
                        RpcReply::result(json!(zinder_core::wire::encode_rpc_block_hash_hex(*hash)))
                    }
                    (TipReply::Chain | TipReply::OutOfRange, _) => {
                        RpcReply::error("Block height out of range")
                    }
                }
            }),
            method("sendrawtransaction").reply_with(|_| RpcReply::result(json!("ab".repeat(32)))),
        ])?;
        let capture = Arc::clone(&slot);
        let query = LightWalletNodeQuery::new(
            move || capture.load_full(),
            ZebraJsonRpcSource::new(
                Network::ZcashRegtest,
                node.url(),
                NodeAuth::None,
                Duration::from_secs(2),
            )?,
            Duration::from_secs(1),
            NonZeroU32::MIN,
        );
        Ok(Self {
            node,
            query,
            publications,
            _stores: stores,
            readers,
        })
    }

    /// Publishes the readers at `positions`, one per later `getblockhash` call.
    fn publish_during_tip_checks(&self, positions: impl IntoIterator<Item = usize>) -> Result<()> {
        for position in positions {
            let reader = self
                .readers
                .get(position)
                .ok_or_else(|| eyre!("no reader at {position}"))?;
            self.publications.lock().push_back(Arc::clone(reader));
        }
        Ok(())
    }

    fn calls(&self, method: &str) -> Result<usize> {
        Ok(self.node.requests_for(method)?.len())
    }
}

/// `count` chains, each one block longer than the last, from 12 blocks.
fn growing_chains(count: u32) -> Vec<ChainFixture> {
    let first = ChainFixture::new(Network::ZcashRegtest).extend_blocks(12);
    (0..count)
        .map(|extra| first.clone().extend_blocks(extra))
        .collect()
}

#[tokio::test]
async fn a_block_served_during_verification_verifies_the_new_tip_and_sends_once() -> Result<()> {
    let chains = growing_chains(2);
    let node_chain = chains.last().ok_or_else(|| eyre!("no chain"))?.clone();
    let view = MovingView::start(&chains, &node_chain, TipReply::Chain)?;
    view.publish_during_tip_checks([1])?;

    let outcome = view
        .query
        .broadcast(zinder_core::RawTransactionBytes::new(vec![0; 16]))
        .await?;

    assert!(
        matches!(
            outcome,
            zinder_core::TransactionBroadcastOutcome::Accepted(_)
        ),
        "{outcome:?}"
    );
    assert_eq!(view.calls("getblockhash")?, 2);
    assert_eq!(view.calls("sendrawtransaction")?, 1);
    Ok(())
}

/// A reorg that replaces the served tip at the same height during
/// verification fails the check of the displaced tip, and the replacement
/// passes.
#[tokio::test]
async fn a_tip_replaced_at_its_height_during_verification_verifies_the_replacement() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(12);
    let replacement = chain.fork_at(BlockHeight::new(12))?.extend_blocks(1);
    let view = MovingView::start(&[chain, replacement.clone()], &replacement, TipReply::Chain)?;
    view.publish_during_tip_checks([1])?;

    view.query.verified_current_node().await.map(|_| ())?;

    assert_eq!(view.calls("getblockhash")?, 2);
    Ok(())
}

#[tokio::test]
async fn a_served_view_that_changes_during_every_verification_sends_nothing() -> Result<()> {
    let chains = growing_chains(7);
    let node_chain = chains.last().ok_or_else(|| eyre!("no chain"))?.clone();
    let view = MovingView::start(&chains, &node_chain, TipReply::Chain)?;
    let logs = LogCapture::install_for_target("zinder::wallet_serving");
    view.publish_during_tip_checks(1..=3)?;

    let refused = view.query.verified_current_node().await.map(|_| ());

    assert!(
        matches!(
            refused,
            Err(super::CurrentVerificationError::ServedViewChanging { attempts: 3 })
        ),
        "{refused:?}"
    );
    assert_eq!(view.calls("getblockhash")?, 3);

    view.publish_during_tip_checks(4..=6)?;
    let refused = view
        .query
        .broadcast(zinder_core::RawTransactionBytes::new(vec![0; 16]))
        .await;

    assert!(
        matches!(refused, Err(QueryError::ServedViewChanged)),
        "{refused:?}"
    );
    assert_eq!(view.calls("getblockhash")?, 6);
    assert_eq!(view.calls("sendrawtransaction")?, 0);
    let churn_logs = logs
        .events()
        .iter()
        .filter(|event| {
            event.field("event") == Some("served_view_changed_during_each_node_verification")
        })
        .count();
    assert_eq!(
        churn_logs, 1,
        "a second refusal within the interval logged again"
    );
    assert!(
        !logs.any(|event| { event.field("event") == Some("broadcast_endpoint_failed") }),
        "a changing served view was logged as a node failure"
    );
    Ok(())
}

#[tokio::test]
async fn a_node_error_fails_without_another_attempt_even_when_the_view_changed() -> Result<()> {
    let chains = growing_chains(2);
    let node_chain = chains.last().ok_or_else(|| eyre!("no chain"))?.clone();
    let view = MovingView::start(&chains, &node_chain, TipReply::OutOfRange)?;
    view.publish_during_tip_checks([1])?;

    let refused = view.query.verified_current_node().await.map(|_| ());

    assert!(
        matches!(refused, Err(super::CurrentVerificationError::Node(_))),
        "{refused:?}"
    );
    assert_eq!(view.calls("getblockhash")?, 1);
    Ok(())
}

#[tokio::test]
async fn a_node_on_another_tip_fails_once_while_the_view_holds_still() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(12);
    let other = chain.fork_at(BlockHeight::new(12))?.extend_blocks(1);
    let view = MovingView::start(&[chain], &other, TipReply::Chain)?;

    let refused = view.query.verified_current_node().await.map(|_| ());

    assert!(
        matches!(
            refused,
            Err(super::CurrentVerificationError::Node(
                zinder_source::SourceError::SourceProtocolMismatch { .. }
            ))
        ),
        "{refused:?}"
    );
    assert_eq!(view.calls("getblockhash")?, 1);
    Ok(())
}

/// Waits until `runtime` admits traffic, or fails after `limit`.
async fn until_ready(runtime: &zinder_runtime::Readiness, limit: Duration) -> Result<()> {
    tokio::time::timeout(limit, async {
        while !runtime.report().is_ready {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .map_err(|_| eyre!("readiness never admitted traffic: {:?}", runtime.report()))
}

/// A node double for the light-wallet readiness probe, verifications, and
/// broadcast at `tip`, whose first `rpc.discover` answer waits `first_delay`,
/// as a node behind a cold connection does.
fn node_answering_first_after(
    schedule: &zinder_core::NetworkUpgradeActivations,
    tip: zinder_core::BlockId,
    first_delay: Duration,
) -> Result<zinder_testkit::JsonRpcTestServer> {
    use serde_json::json;
    use zinder_testkit::{RpcReply, method};

    let (tip_height, tip_hash) = (tip.height.value(), tip.hash);
    let upgrades: serde_json::Map<String, serde_json::Value> = schedule
        .activations()
        .iter()
        .map(|activation| {
            (
                zinder_core::wire::encode_branch_id_hex(activation.branch_id),
                json!({"name": activation.name, "status": "active",
                    "activationheight": activation.activation_height.value()}),
            )
        })
        .collect();
    let discover = || RpcReply::result(json!({"methods": [{"name": "sendrawtransaction"}]}));
    zinder_testkit::JsonRpcTestServer::start([
        method("rpc.discover").reply(RpcReply::delayed(first_delay, discover())),
        method("rpc.discover").reply_with(move |_| discover()),
        method("getblockchaininfo").reply_with(move |_| {
            RpcReply::result(json!({"upgrades": upgrades, "blocks": tip_height}))
        }),
        method("getblockhash").reply_with(move |_| {
            RpcReply::result(json!(zinder_core::wire::encode_rpc_block_hash_hex(
                tip_hash
            )))
        }),
        method("getbestblockheightandhash").reply_with(move |_| {
            RpcReply::result(json!({"height": tip_height, "hash": tip_hash.as_bytes()}))
        }),
        method("sendrawtransaction").reply_with(|_| RpcReply::result(json!("ab".repeat(32)))),
    ])
}

/// A light-wallet query that serves `reader` and forwards to `node`.
fn query_serving(
    reader: &Arc<RocksDbCanonicalReader>,
    node: &zinder_testkit::JsonRpcTestServer,
) -> Result<LightWalletNodeQuery> {
    let served = Arc::clone(reader);
    Ok(LightWalletNodeQuery::new(
        move || Arc::clone(&served),
        ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            node.url(),
            NodeAuth::None,
            Duration::from_secs(10),
        )?,
        Duration::from_secs(1),
        NonZeroU32::MIN,
    ))
}

/// A new reader whose node answers slowly at first stays out of traffic.
///
/// Readiness waits for the node probe's first observation, so the first
/// node-backed lookup and broadcast reuse the warm node instead of waiting
/// on the node themselves.
#[tokio::test]
async fn readiness_waits_out_a_slow_first_node_answer_and_requests_find_the_node_warm() -> Result<()>
{
    const FIRST_ANSWER_DELAY: Duration = Duration::from_millis(1_500);
    let schedule = one_upgrade_per_height()?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(12);
    let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let reader = Arc::new(RocksDbCanonicalReader::new(store.take_readers()?.0)?);
    let tip = chain
        .blocks()
        .last()
        .ok_or_else(|| eyre!("missing chain tip"))?;
    let tip_height = tip.height.value();
    let node = node_answering_first_after(
        &schedule,
        zinder_core::BlockId::new(tip.height, tip.hash),
        FIRST_ANSWER_DELAY,
    )?;
    let query = query_serving(&reader, &node)?;
    let runtime = zinder_runtime::Readiness::default();
    let readiness = crate::WalletServingReadiness::new(runtime.clone());
    readiness
        .canonical_admission()
        .publish_admission(zinder_runtime::ReadinessState::ready(Some(tip_height)));
    assert_eq!(
        runtime.report().cause,
        zinder_runtime::ReadinessCause::Starting,
        "admitted traffic before the node probe observed the node"
    );

    let cancel = tokio_util::sync::CancellationToken::new();
    let _stop_probe = cancel.clone().drop_guard();
    let probe_started = tokio::time::Instant::now();
    let _probe = query.clone().spawn_node_readiness_probe(
        readiness,
        Duration::from_secs(60),
        cancel.clone(),
    );
    until_ready(&runtime, Duration::from_secs(10)).await?;
    assert!(
        probe_started.elapsed() >= FIRST_ANSWER_DELAY,
        "admitted traffic after {:?}, before the node's first answer",
        probe_started.elapsed()
    );
    assert!(
        runtime
            .report()
            .degraded
            .iter()
            .all(|dependency| { dependency.input != zinder_runtime::ReadinessInput::NodeSource })
    );

    let discover_calls = node.requests_for("rpc.discover")?.len();
    let requests_started = tokio::time::Instant::now();
    let lookup_target = super::VerifiedNodeTarget::of(&reader)?;
    query.schedule_verified_node(&lookup_target).await?;
    let broadcast = query
        .broadcast(zinder_core::RawTransactionBytes::new(vec![0; 16]))
        .await?;
    assert!(
        matches!(
            broadcast,
            zinder_core::TransactionBroadcastOutcome::Accepted(_)
        ),
        "{broadcast:?}"
    );
    assert!(
        requests_started.elapsed() < FIRST_ANSWER_DELAY,
        "node-backed requests took {:?} after readiness",
        requests_started.elapsed()
    );
    assert_eq!(
        node.requests_for("rpc.discover")?.len(),
        discover_calls,
        "requests verified the node again instead of reusing the probe's check"
    );
    Ok(())
}
