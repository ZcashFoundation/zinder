use std::sync::Arc;

use eyre::eyre;
use tonic::{Code, Request};
use zinder_compat_lightwalletd::LightwalletdGrpcAdapter;
use zinder_core::{
    BlockId, CompactBlockArtifact, CompactChainMetadata, TransactionId,
    wire::encode_rpc_block_hash_bytes,
};
use zinder_proto::compat::lightwalletd::{self, compact_tx_streamer_server::CompactTxStreamer};
use zinder_query::{
    QueryError, RocksDbCanonicalReader, RocksDbWalletReader, WalletQueryApi, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair,
};
use zinder_testkit::{
    CanonicalWriterFixture, ChainFixture, FixtureTransactionRows, WalletServingStoreFixture,
};

use super::{
    drain_subtree_roots, fixture_subtree_root_hash, sapling_subtree_roots_request,
    tip_wait::published_query::PublishedQuery, writer_with_sapling_subtree_roots,
};

#[tokio::test]
async fn subtree_root_burst_finishes_after_the_opening_epoch_retires() -> eyre::Result<()> {
    let (mut writer, chain) = writer_with_sapling_subtree_roots(1_030)?;
    let (_initial_store, initial_query) = serving_query(&mut writer)?;
    let opening = initial_query.visible_tip_block(None).await?.chain_epoch;
    let published = PublishedQuery::new(initial_query);
    let adapter = LightwalletdGrpcAdapter::new(published.clone());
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
    let metadata = tip_metadata(&chain)?;
    let chain = extend_without_commitments(chain, metadata)?;
    writer.append_live_block(&chain)?;
    let (_appended_store, appended_query) = serving_query(&mut writer)?;
    published.publish(appended_query);
    assert!(matches!(
        published.visible_tip_block(Some(opening.id)).await,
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
    let (_initial_store, initial_query) = serving_query(&mut writer)?;
    let published = PublishedQuery::new(initial_query);
    let adapter = LightwalletdGrpcAdapter::new(published.clone());
    let stream = adapter
        .get_subtree_roots(Request::new(sapling_subtree_roots_request(0, 0)))
        .await?
        .into_inner();

    let replacement = extend_without_commitments(chain.fork_at(height)?, metadata)?;
    writer.replace_live_blocks(&replacement, height)?;
    let (_replacement_store, replacement_query) = serving_query(&mut writer)?;
    assert_ne!(
        replacement_query.visible_tip_block(None).await?.block_hash,
        hash
    );
    published.publish(replacement_query);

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

fn serving_query(
    writer: &mut CanonicalWriterFixture,
) -> eyre::Result<(WalletServingStoreFixture, WalletServingQuery<()>)> {
    let mut store = writer.serving_store_fixture()?;
    let (canonical, wallet) = store.take_readers()?;
    let pair = WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?;
    Ok((
        store,
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(pair))),
    ))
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
