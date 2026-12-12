use std::{num::NonZeroU32, sync::Arc};

use eyre::eyre;
use tonic::{Code, Request};
use zinder_compat_lightwalletd::LightwalletdGrpcAdapter;
use zinder_core::{
    BlockId, CompactBlockArtifact, CompactChainMetadata, CompactSaplingOutput, CompactTransaction,
    CompactTransactionData, SUBTREE_LEAF_COUNT, ShieldedProtocol, SubtreeRootIndex,
    SubtreeRootRange, TransactionId, wire::encode_rpc_block_hash_bytes,
};
use zinder_proto::compat::lightwalletd::{self, compact_tx_streamer_server::CompactTxStreamer};
use zinder_testkit::{
    CanonicalWriterFixture, ChainFixture, FIXTURE_NOTE_COMMITMENT, FixtureTransactionRows,
    WalletServingStoreFixture,
};
use zinder_wallet_query::{
    EpochPinRetention, QueryError, RocksDbCanonicalReader, RocksDbWalletReader, WalletQueryApi,
    WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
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
    let compact = CompactBlockArtifact::new(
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
    let compact = CompactBlockArtifact::empty(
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
        .map(CompactBlockArtifact::chain_metadata)
        .ok_or_else(|| eyre!("missing compact tip"))
}
