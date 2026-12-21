use std::{num::NonZeroU32, sync::Arc};

use eyre::eyre;
use tonic::{Code, Request};
use zinder_core::{
    BlockId, CompactBlock, CompactChainMetadata, CompactSaplingOutput, CompactTransaction,
    CompactTransactionData, SUBTREE_LEAF_COUNT, ShieldedProtocol, SubtreeRootIndex,
    SubtreeRootRange, TransactionId, wire::encode_rpc_block_hash_bytes,
};
use zinder_lightwalletd::LightwalletdGrpcAdapter;
use zinder_proto::compat::lightwalletd::{self, compact_tx_streamer_server::CompactTxStreamer};
use zinder_query::{
    EpochPinRetention, QueryError, RocksDbCanonicalReader, RocksDbWalletReader, WalletQueryApi,
    WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
};
use zinder_testkit::{
    CanonicalWriterFixture, ChainFixture, FIXTURE_NOTE_COMMITMENT, FixtureTransactionRows,
    WalletServingStoreFixture,
};

use super::{
    drain_subtree_roots, fixture_subtree_root_hash, sapling_subtree_roots_request,
    writer_with_sapling_subtree_roots, writer_with_sapling_tree_size,
};

const OPENING_SAPLING_ROOTS: u32 = 1_030;

#[derive(Clone)]
struct WithoutEpochProbe(WalletServingQuery<()>);

crate::common::delegate_wallet_query_api!(WithoutEpochProbe, 0);

#[tokio::test]
async fn subtree_root_burst_finishes_after_the_opening_epoch_retires() -> eyre::Result<()> {
    let (mut writer, chain) =
        writer_with_sapling_tree_size((OPENING_SAPLING_ROOTS + 1) * SUBTREE_LEAF_COUNT - 1)?;
    let (_initial_store, initial_pair) = serving_pair(&mut writer)?;
    let opening = initial_pair.chain_epoch();
    let (slot, updater) =
        WalletServingPairSlot::with_updater(initial_pair, EpochPinRetention::default());
    let query = WalletServingQuery::from_serving_pair_slot(slot);
    let adapter = LightwalletdGrpcAdapter::new(query.clone());
    let mut streams = Vec::new();
    for (protocol, root_count) in [
        (lightwalletd::ShieldedProtocol::Sapling, 1_030),
        (lightwalletd::ShieldedProtocol::Orchard, 1),
        (lightwalletd::ShieldedProtocol::Ironwood, 1),
    ] {
        let response = adapter
            .get_subtree_roots(Request::new(lightwalletd::GetSubtreeRootsArg {
                shielded_protocol: protocol.into(),
                start_index: 0,
                max_entries: 0,
            }))
            .await?;
        streams.push((protocol, root_count, response.into_inner()));
    }

    // The Sapling stream can buffer only 64 messages, so it has not read
    // the second page when the new serving view replaces the opening one.
    let chain = extend_with_sapling_commitment(chain)?;
    writer.append_live_block(&chain)?;
    let (_appended_store, appended_pair) = serving_pair(&mut writer)?;
    let appended_query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
        Arc::clone(&appended_pair),
    ));
    let new_subtree = appended_query
        .subtree_roots(
            SubtreeRootRange::new(
                ShieldedProtocol::Sapling,
                SubtreeRootIndex::new(OPENING_SAPLING_ROOTS),
                NonZeroU32::MIN,
            ),
            None,
        )
        .await?;
    let new_root = new_subtree
        .subtree_roots
        .first()
        .ok_or_else(|| eyre!("append did not complete a root"))?;
    assert_eq!(
        new_root.completing_block_height,
        new_subtree.chain_epoch.visible_tip_height
    );
    assert!(
        (0..OPENING_SAPLING_ROOTS)
            .all(|index| new_root.root_hash != fixture_subtree_root_hash(index))
    );
    let _released = updater.publish(appended_pair)?;
    let _evicted = updater.evict_retained();
    assert!(matches!(
        query.visible_tip_block(Some(opening.id)).await,
        Err(QueryError::ChainEpochPinUnavailable { .. })
    ));

    for (protocol, root_count, stream) in streams {
        let (roots, status) = drain_subtree_roots(stream).await;
        assert!(
            status.is_none(),
            "{protocol:?} stream ended with {status:?}"
        );
        assert_eq!(roots.len(), root_count, "{protocol:?}");
        for (index, root) in (0_u32..).zip(roots) {
            assert_ne!(root.root_hash, new_root.root_hash.as_bytes());
            assert_eq!(root.root_hash, fixture_subtree_root_hash(index).as_bytes());
            assert_eq!(
                root.completing_block_hash,
                encode_rpc_block_hash_bytes(opening.visible_tip_hash)
            );
            assert_eq!(
                root.completing_block_height,
                u64::from(opening.visible_tip_height.value())
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn subtree_root_stream_refuses_a_reorg_that_replaces_the_opening_tip() -> eyre::Result<()> {
    let (mut writer, chain) = writer_with_sapling_subtree_roots(1_030)?;
    let metadata = tip_metadata(&chain)?;
    let chain = extend_without_commitments(chain, metadata)?;
    let tip = chain.blocks().last().ok_or_else(|| eyre!("missing tip"))?;
    let (height, hash) = (tip.height, tip.hash);
    let chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
        TransactionId::from_bytes([0x33; 32]),
        height,
        hash,
        b"displaced-coinbase".to_vec(),
    ));
    writer.append_live_block(&chain)?;
    let (_initial_store, initial_pair) = serving_pair(&mut writer)?;
    let opening = initial_pair.chain_epoch();
    let (slot, updater) =
        WalletServingPairSlot::with_updater(initial_pair, EpochPinRetention::default());
    let query = WithoutEpochProbe(WalletServingQuery::from_serving_pair_slot(slot));
    let adapter = LightwalletdGrpcAdapter::new(query.clone());
    let stream = adapter
        .get_subtree_roots(Request::new(sapling_subtree_roots_request(0, 0)))
        .await?
        .into_inner();

    let replacement = extend_without_commitments(chain.fork_at(height)?, metadata)?;
    writer.replace_live_blocks(&replacement, height)?;
    let (_replacement_store, replacement_pair) = serving_pair(&mut writer)?;
    assert_ne!(replacement_pair.chain_epoch().visible_tip_hash, hash);
    let _released = updater.publish(replacement_pair)?;
    assert!(query.current_chain_epoch().is_none());
    let displaced = query
        .subtree_roots(
            SubtreeRootRange::new(
                ShieldedProtocol::Sapling,
                SubtreeRootIndex::new(1_000),
                NonZeroU32::MIN,
            ),
            Some(opening.id),
        )
        .await?;
    assert_eq!(displaced.chain_epoch, opening);
    assert_eq!(displaced.subtree_roots.len(), 1);

    let (roots, status) = drain_subtree_roots(stream).await;
    assert_eq!(roots.len(), 1_000);
    for (index, root) in (0_u32..).zip(roots) {
        assert_eq!(root.root_hash, fixture_subtree_root_hash(index).as_bytes());
    }
    assert_eq!(
        status
            .ok_or_else(|| eyre!("replaced stream ended with OK"))?
            .code(),
        Code::Unavailable
    );
    Ok(())
}

fn extend_with_sapling_commitment(chain: ChainFixture) -> eyre::Result<ChainFixture> {
    let mut metadata = tip_metadata(&chain)?;
    metadata.sapling_commitment_tree_size += 1;
    let chain = chain.extend_blocks(1);
    let block = chain
        .blocks()
        .last()
        .ok_or_else(|| eyre!("missing appended block"))?;
    let transaction_id = TransactionId::from_bytes([0x34; 32]);
    let coinbase = FixtureTransactionRows::coinbase(
        transaction_id,
        block.height,
        block.hash,
        b"subtree-completing-coinbase".to_vec(),
    );
    let compact = CompactBlock::new(
        BlockId::new(block.height, block.hash),
        block.parent_hash,
        block.block_time_seconds,
        vec![CompactTransaction {
            index: 0,
            transaction_id,
            data: CompactTransactionData {
                sapling_outputs: vec![CompactSaplingOutput {
                    commitment: FIXTURE_NOTE_COMMITMENT,
                    ephemeral_key: [0; 32],
                    ciphertext: [0; 52],
                }],
                ..CompactTransactionData::default()
            },
        }],
        metadata,
    )?;
    Ok(chain
        .with_transaction_rows(coinbase)
        .with_compact_block_artifact(compact))
}

fn serving_pair(
    writer: &mut CanonicalWriterFixture,
) -> eyre::Result<(WalletServingStoreFixture, Arc<WalletServingReadPair>)> {
    let mut store = writer.serving_store_fixture()?;
    let (canonical, wallet) = store.take_readers()?;
    let pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    Ok((store, pair))
}

fn extend_without_commitments(
    chain: ChainFixture,
    metadata: CompactChainMetadata,
) -> eyre::Result<ChainFixture> {
    let chain = chain.extend_blocks(1);
    let block = chain
        .blocks()
        .last()
        .ok_or_else(|| eyre!("missing appended block"))?;
    let compact = CompactBlock::empty(
        BlockId::new(block.height, block.hash),
        block.parent_hash,
        block.block_time_seconds,
        metadata,
    );
    Ok(chain.with_compact_block_artifact(compact))
}

fn tip_metadata(chain: &ChainFixture) -> eyre::Result<CompactChainMetadata> {
    chain
        .compact_block_artifacts()
        .last()
        .map(CompactBlock::chain_metadata)
        .ok_or_else(|| eyre!("missing compact tip"))
}

/// Proves warm `GetSubtreeRoots` cache hits incur `0` `spawn_blocking` hops
/// while the only blocking thread is occupied, and invalidate when the epoch
/// advances or reorgs.
#[test]
#[allow(
    clippy::too_many_lines,
    reason = "verifies inline warm GetSubtreeRoots hits under an occupied blocking pool plus append and reorg invalidation"
)]
fn warm_subtree_roots_cache_serves_inline_without_blocking_and_invalidates_on_reorg()
-> eyre::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let initial_roots = 4_u32;
            let (mut writer, chain) =
                writer_with_sapling_tree_size((initial_roots + 1) * SUBTREE_LEAF_COUNT - 1)?;
            let (_initial_store, initial_pair) = serving_pair(&mut writer)?;
            let (slot, updater) =
                WalletServingPairSlot::with_updater(initial_pair, EpochPinRetention::default());
            let query = WalletServingQuery::from_serving_pair_slot(slot);
            let adapter = LightwalletdGrpcAdapter::new(query);

            // Cold call populates the cache for the opening epoch.
            let (warmed, status) = drain_subtree_roots(
                adapter
                    .get_subtree_roots(Request::new(sapling_subtree_roots_request(0, 0)))
                    .await?
                    .into_inner(),
            )
            .await;
            assert!(status.is_none(), "cold call ended with {status:?}");
            assert_eq!(warmed.len(), usize::try_from(initial_roots)?);

            // Occupy the only blocking thread: warm hits must complete inline.
            let (occupied, entered_blocking_pool) = tokio::sync::oneshot::channel();
            let (release, blocked) = tokio::sync::oneshot::channel();
            let blocking_slot = tokio::task::spawn_blocking(move || {
                let _ = occupied.send(());
                let _ = blocked.blocking_recv();
            });
            entered_blocking_pool.await?;

            for (start_index, max_entries, expected_len) in [(0, 0, 4), (1, 2, 2), (99, 0, 0)] {
                let stream = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    adapter.get_subtree_roots(Request::new(sapling_subtree_roots_request(
                        start_index,
                        max_entries,
                    ))),
                )
                .await??
                .into_inner();
                let (roots, status) = drain_subtree_roots(stream).await;
                assert!(status.is_none(), "warm hit ended with {status:?}");
                assert_eq!(roots.len(), expected_len);
                for (offset, root) in roots.iter().enumerate() {
                    let expected_index = start_index + u32::try_from(offset)?;
                    assert_eq!(
                        root.root_hash,
                        fixture_subtree_root_hash(expected_index).as_bytes()
                    );
                }
            }

            release
                .send(())
                .map_err(|()| eyre!("blocking pool gate closed early"))?;
            blocking_slot.await?;

            // Append a block that completes a new subtree root: cache must
            // invalidate for the new epoch and return 5 roots.
            let chain = extend_with_sapling_commitment(chain)?;
            writer.append_live_block(&chain)?;
            let (_appended_store, appended_pair) = serving_pair(&mut writer)?;
            let _released = updater.publish(appended_pair)?;

            let (after_append, status) = drain_subtree_roots(
                adapter
                    .get_subtree_roots(Request::new(sapling_subtree_roots_request(0, 0)))
                    .await?
                    .into_inner(),
            )
            .await;
            assert!(status.is_none(), "post-append call ended with {status:?}");
            assert_eq!(after_append.len(), usize::try_from(initial_roots + 1)?);

            // Reorg the tip back to a fork without the extra commitment: cache
            // must invalidate on reorg and return 4 roots again.
            let fork_height = chain
                .blocks()
                .last()
                .ok_or_else(|| eyre!("missing tip"))?
                .height;
            let mut prev_metadata = tip_metadata(&chain)?;
            prev_metadata.sapling_commitment_tree_size -= 1;
            let replacement =
                extend_without_commitments(chain.fork_at(fork_height)?, prev_metadata)?;
            writer.replace_live_blocks(&replacement, fork_height)?;
            let (_reorg_store, reorg_pair) = serving_pair(&mut writer)?;
            let _released = updater.publish(reorg_pair)?;

            let (after_reorg, status) = drain_subtree_roots(
                adapter
                    .get_subtree_roots(Request::new(sapling_subtree_roots_request(0, 0)))
                    .await?
                    .into_inner(),
            )
            .await;
            assert!(status.is_none(), "post-reorg call ended with {status:?}");
            assert_eq!(after_reorg.len(), usize::try_from(initial_roots)?);
            Ok(())
        })
}

#[test]
fn partial_subtree_root_request_populates_cache_and_serves_inline() -> eyre::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let initial_roots = 4_u32;
            let (mut writer, _chain) = writer_with_sapling_subtree_roots(initial_roots)?;
            let (_store, pair) = serving_pair(&mut writer)?;
            let query =
                WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
            let adapter = LightwalletdGrpcAdapter::new(query);

            // A partial request (max_entries = 2 < total = 4) must eagerly populate the cache.
            let (first, status) = drain_subtree_roots(
                adapter
                    .get_subtree_roots(Request::new(sapling_subtree_roots_request(0, 2)))
                    .await?
                    .into_inner(),
            )
            .await;
            assert!(status.is_none(), "cold partial call ended with {status:?}");
            assert_eq!(first.len(), 2);

            // Occupy the only blocking thread: subsequent partial and offset calls must hit inline.
            let (occupied, entered_blocking_pool) = tokio::sync::oneshot::channel();
            let (release, blocked) = tokio::sync::oneshot::channel();
            let blocking_slot = tokio::task::spawn_blocking(move || {
                let _ = occupied.send(());
                let _ = blocked.blocking_recv();
            });
            entered_blocking_pool.await?;

            for (start_index, max_entries, expected_len) in [(0, 2, 2), (2, 2, 2), (1, 1, 1)] {
                let stream = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    adapter.get_subtree_roots(Request::new(sapling_subtree_roots_request(
                        start_index,
                        max_entries,
                    ))),
                )
                .await??
                .into_inner();
                let (roots, status) = drain_subtree_roots(stream).await;
                assert!(status.is_none(), "warm partial hit ended with {status:?}");
                assert_eq!(roots.len(), expected_len);
                for (offset, root) in roots.iter().enumerate() {
                    let expected_index = start_index + u32::try_from(offset)?;
                    assert_eq!(
                        root.root_hash,
                        fixture_subtree_root_hash(expected_index).as_bytes()
                    );
                }
            }

            release
                .send(())
                .map_err(|()| eyre!("blocking pool gate closed early"))?;
            blocking_slot.await?;
            Ok(())
        })
}

/// Proves settled subtree-root collections larger than one native page
/// (`> 1,024` roots) stay cached across forward tip advances with `0`
/// `spawn_blocking` hops on warm hits.
#[test]
#[allow(
    clippy::too_many_lines,
    reason = "advances past the reorg window, populates > 1,024 roots, advances the tip, and proves inline hits under an occupied blocking pool"
)]
fn settled_subtree_roots_above_one_page_survive_tip_advances_without_blocking() -> eyre::Result<()>
{
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let (mut writer, mut chain) = writer_with_sapling_subtree_roots(OPENING_SAPLING_ROOTS)?;
            let metadata = tip_metadata(&chain)?;
            let (_opening_store, opening_pair) = serving_pair(&mut writer)?;
            let opening_epoch = opening_pair.chain_epoch();
            let completing_height = opening_epoch.visible_tip_height;
            let reorg_depth = opening_epoch
                .visible_tip_height
                .value()
                .saturating_sub(opening_epoch.settled_tip_height.value());
            for _ in 0..reorg_depth {
                chain = extend_without_commitments(chain, metadata)?;
                writer.append_live_block(&chain)?;
            }
            let (_settled_store, settled_pair) = serving_pair(&mut writer)?;
            assert!(
                settled_pair.chain_epoch().settled_tip_height >= completing_height,
                "all {OPENING_SAPLING_ROOTS} roots must be settled before warming cache"
            );
            let settled_epoch = settled_pair.chain_epoch();
            let (slot, updater) =
                WalletServingPairSlot::with_updater(settled_pair, EpochPinRetention::default());
            let query = WalletServingQuery::from_serving_pair_slot(slot);
            let adapter = LightwalletdGrpcAdapter::new(query);

            // Cold call streams > 1,024 roots across multiple native pages and caches them.
            let (cold_roots, status) = drain_subtree_roots(
                adapter
                    .get_subtree_roots(Request::new(sapling_subtree_roots_request(0, 0)))
                    .await?
                    .into_inner(),
            )
            .await;
            assert!(status.is_none(), "cold call ended with {status:?}");
            assert_eq!(cold_roots.len(), usize::try_from(OPENING_SAPLING_ROOTS)?);

            // Advance the tip without completing a new subtree root.
            chain = extend_without_commitments(chain, metadata)?;
            writer.append_live_block(&chain)?;
            let (_advanced_store, advanced_pair) = serving_pair(&mut writer)?;
            let advanced_epoch = advanced_pair.chain_epoch();
            assert_ne!(advanced_epoch.id, settled_epoch.id);
            assert_ne!(advanced_epoch.pin(), settled_epoch.pin());
            let _released = updater.publish(advanced_pair)?;

            // Occupy the sole blocking thread: warm hits at the new epoch must run inline.
            let (occupied, entered_blocking_pool) = tokio::sync::oneshot::channel();
            let (release, blocked) = tokio::sync::oneshot::channel();
            let blocking_slot = tokio::task::spawn_blocking(move || {
                let _ = occupied.send(());
                let _ = blocked.blocking_recv();
            });
            entered_blocking_pool.await?;

            for (start_index, max_entries, expected_len) in
                [(0, 0, 1_030), (500, 100, 100), (1_020, 0, 10)]
            {
                let stream = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    adapter.get_subtree_roots(Request::new(sapling_subtree_roots_request(
                        start_index,
                        max_entries,
                    ))),
                )
                .await??
                .into_inner();
                let (roots, status) = drain_subtree_roots(stream).await;
                assert!(
                    status.is_none(),
                    "warm hit after tip advance ended with {status:?}"
                );
                assert_eq!(roots.len(), expected_len);
                for (offset, root) in roots.iter().enumerate() {
                    let expected_index = start_index + u32::try_from(offset)?;
                    assert_eq!(
                        root.root_hash,
                        fixture_subtree_root_hash(expected_index).as_bytes()
                    );
                }
            }

            release
                .send(())
                .map_err(|()| eyre!("blocking pool gate closed early"))?;
            blocking_slot.await?;
            Ok(())
        })
}

async fn assert_partial_sapling_subtrees_warm_cache_inline<Backend>(
    adapter: &LightwalletdGrpcAdapter<Backend>,
) -> eyre::Result<()>
where
    LightwalletdGrpcAdapter<Backend>: CompactTxStreamer,
    <LightwalletdGrpcAdapter<Backend> as CompactTxStreamer>::GetSubtreeRootsStream: Unpin,
{
    let (first, status) = drain_subtree_roots(
        adapter
            .get_subtree_roots(Request::new(sapling_subtree_roots_request(0, 10)))
            .await?
            .into_inner(),
    )
    .await;
    assert!(status.is_none(), "cold partial call ended with {status:?}");
    assert_eq!(first.len(), 10);

    let (occupied, entered_blocking_pool) = tokio::sync::oneshot::channel();
    let (release, blocked) = tokio::sync::oneshot::channel();
    let blocking_slot = tokio::task::spawn_blocking(move || {
        let _ = occupied.send(());
        let _ = blocked.blocking_recv();
    });
    entered_blocking_pool.await?;

    for (start_index, max_entries, expected_len) in [
        (0, 10, 10),
        (1_000, 30, 30),
        (0, 0, OPENING_SAPLING_ROOTS as usize),
    ] {
        let stream = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            adapter.get_subtree_roots(Request::new(sapling_subtree_roots_request(
                start_index,
                max_entries,
            ))),
        )
        .await??
        .into_inner();
        let (roots, status) = drain_subtree_roots(stream).await;
        assert!(status.is_none(), "warm partial hit ended with {status:?}");
        assert_eq!(roots.len(), expected_len);
        for (offset, root) in roots.iter().enumerate() {
            let expected_index = start_index + u32::try_from(offset)?;
            assert_eq!(
                root.root_hash,
                fixture_subtree_root_hash(expected_index).as_bytes()
            );
        }
    }

    release
        .send(())
        .map_err(|()| eyre!("blocking pool gate closed early"))?;
    blocking_slot.await?;
    Ok(())
}

#[test]
fn wallet_partial_sapling_subtree_roots_above_default_page_warms_cache_inline() -> eyre::Result<()>
{
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let (mut writer, _chain) = writer_with_sapling_subtree_roots(OPENING_SAPLING_ROOTS)?;
            let (_store, pair) = serving_pair(&mut writer)?;
            let query =
                WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
            let adapter = LightwalletdGrpcAdapter::new(query);
            assert_partial_sapling_subtrees_warm_cache_inline(&adapter).await
        })
}

#[test]
fn light_wallet_partial_sapling_subtree_roots_above_default_page_warms_cache_inline()
-> eyre::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let (mut writer, _chain) = writer_with_sapling_subtree_roots(OPENING_SAPLING_ROOTS)?;
            let mut store = writer.serving_store_fixture()?;
            let (mut canonical, _) = store.take_readers()?;
            canonical.try_catch_up()?;
            let reader = Arc::new(RocksDbCanonicalReader::new(canonical)?);
            let slot = zinder_lightwalletd::CanonicalReaderSlot::new(reader);
            let node = zinder_testkit::JsonRpcTestServer::start([])?;
            let source = zinder_source::ZebraJsonRpcSource::new(
                zinder_core::Network::ZcashRegtest,
                node.url(),
                zinder_source::NodeAuth::None,
                std::time::Duration::from_secs(2),
            )?;
            let adapter = LightwalletdGrpcAdapter::for_light_wallet(
                slot,
                source,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
                zinder_query::ForwardedReadLimit::default(),
            );
            assert_partial_sapling_subtrees_warm_cache_inline(&adapter).await
        })
}
