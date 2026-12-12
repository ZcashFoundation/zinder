use std::sync::Arc;

use eyre::eyre;
use tonic::Code;
use zinder_core::{
    BlockHash, BlockHeight,
    wire::{encode_internal_block_hash, encode_rpc_block_hash_hex},
};
use zinder_proto::compat::lightwalletd::{
    self, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_testkit::{CanonicalBaseline, CanonicalWriterFixture, ChainFixture};
use zinder_wallet_query::{EpochPinRetention, WalletServingPairSlot, WalletServingQuery};

use super::fixture::{CompatListener, scanner_activations, serve_store};

const TIP: u32 = 130;
const FIRST_DISPLACED_HEIGHT: u32 = 110;
const PROBED_HEIGHT: u32 = 115;

/// A hash selector never returns a different block, even after a reorg.
///
/// The ZODL OHTTP gateway caches hash-only `GetTreeState`, `GetBlock`, and
/// `GetBlockNullifiers` answers as immutable
/// (`zodl-ohttp@ecf9134:gateway/src/rpc_cache.rs:213-232`), which is sound only
/// if an answer addressed by a hash always describes that hash. The selector
/// must return the block with that hash or fail, and never the block that now
/// holds its height, before and after a reorg displaces it.
#[tokio::test]
async fn hash_addressed_reads_never_describe_a_different_block_after_a_reorg() -> eyre::Result<()> {
    let activations = scanner_activations()?;
    let base = ChainFixture::new(zinder_core::Network::ZcashRegtest).extend_blocks(TIP);
    let original = zinder_testkit::with_note_commitments(&base, &activations)?;
    let reorged = zinder_testkit::with_note_commitments(
        &base
            .fork_at(BlockHeight::new(FIRST_DISPLACED_HEIGHT))?
            .extend_blocks(TIP - FIRST_DISPLACED_HEIGHT + 1),
        &activations,
    )?;
    let hash_at = |chain: &ChainFixture, height: u32| -> eyre::Result<BlockHash> {
        Ok(chain
            .block_at(BlockHeight::new(height))
            .ok_or_else(|| eyre!("fixture chain has no block at {height}"))?
            .hash)
    };
    let displaced_hash = hash_at(&original, PROBED_HEIGHT)?;
    let replacing_hash = hash_at(&reorged, PROBED_HEIGHT)?;
    assert_ne!(
        displaced_hash, replacing_hash,
        "the fork must replace the block"
    );
    let common_hash = hash_at(&original, FIRST_DISPLACED_HEIGHT - 1)?;
    assert_eq!(common_hash, hash_at(&reorged, FIRST_DISPLACED_HEIGHT - 1)?);

    // The reorg is applied to the store that held the displaced block, so a
    // stale hash index in the store would survive it.
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&original).with_settled_tip(BlockHeight::new(105)),
        &activations,
    )?;
    let original_served = serve_store(writer.serving_store_fixture()?)?;
    writer.replace_live_blocks(&reorged, BlockHeight::new(FIRST_DISPLACED_HEIGHT))?;
    let reorged_served = serve_store(writer.into_serving_store_fixture()?)?;
    let (slot, updater) = WalletServingPairSlot::with_updater(
        Arc::clone(&original_served.pair),
        EpochPinRetention::default(),
    );
    let listener = CompatListener::start(WalletServingQuery::from_serving_pair_slot(slot)).await?;
    let mut client = listener.client().await?;

    // Before the reorg, a read twice over warms any answer cached by hash.
    for _ in 0..2 {
        for (hash, height) in [
            (displaced_hash, PROBED_HEIGHT),
            (common_hash, FIRST_DISPLACED_HEIGHT - 1),
        ] {
            assert_answers_block(&mut client, hash, height).await?;
        }
    }

    let _released = updater.publish(Arc::clone(&reorged_served.pair))?;

    for _ in 0..2 {
        assert_answers_block(&mut client, replacing_hash, PROBED_HEIGHT).await?;
        assert_answers_block(&mut client, common_hash, FIRST_DISPLACED_HEIGHT - 1).await?;
        assert_refuses_block(&mut client, displaced_hash).await?;
    }
    Ok(())
}

#[allow(
    deprecated,
    reason = "The protocol deprecates the nullifier-only methods, and wallets still call them."
)]
async fn assert_answers_block(
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
    hash: BlockHash,
    height: u32,
) -> eyre::Result<()> {
    let internal = encode_internal_block_hash(hash).to_vec();
    let mut rpc_order = hash.as_bytes();
    rpc_order.reverse();

    let by_hash = lightwalletd::BlockId {
        height: 0,
        hash: internal.clone(),
    };
    let block = client.get_block(by_hash.clone()).await?.into_inner();
    assert_eq!(
        (block.height, &block.hash),
        (u64::from(height), &internal),
        "GetBlock"
    );
    let nullifiers = client.get_block_nullifiers(by_hash).await?.into_inner();
    assert_eq!(
        (nullifiers.height, &nullifiers.hash),
        (u64::from(height), &internal),
        "GetBlockNullifiers"
    );
    let tree_state = client
        .get_tree_state(lightwalletd::BlockId {
            height: 0,
            hash: rpc_order.to_vec(),
        })
        .await?
        .into_inner();
    assert_eq!(
        (tree_state.height, tree_state.hash),
        (u64::from(height), encode_rpc_block_hash_hex(hash)),
        "GetTreeState"
    );
    Ok(())
}

/// The hash is no longer in the best chain: each read fails with the status
/// the reference lightwalletd gives for an unknown hash, and returns no block.
#[allow(
    deprecated,
    reason = "The protocol deprecates the nullifier-only methods, and wallets still call them."
)]
async fn assert_refuses_block(
    client: &mut CompactTxStreamerClient<tonic::transport::Channel>,
    hash: BlockHash,
) -> eyre::Result<()> {
    let internal = encode_internal_block_hash(hash).to_vec();
    let mut rpc_order = hash.as_bytes();
    rpc_order.reverse();

    let by_hash = lightwalletd::BlockId {
        height: 0,
        hash: internal,
    };
    let status = client
        .get_block(by_hash.clone())
        .await
        .err()
        .ok_or_else(|| eyre!("GetBlock answered for a displaced hash"))?;
    assert_eq!(status.code(), Code::NotFound, "GetBlock");
    let status = client
        .get_block_nullifiers(by_hash)
        .await
        .err()
        .ok_or_else(|| eyre!("GetBlockNullifiers answered for a displaced hash"))?;
    assert_eq!(status.code(), Code::NotFound, "GetBlockNullifiers");
    // Go lightwalletd reports a failed `z_gettreestate` lookup as
    // `INVALID_ARGUMENT`, and Zinder matches it.
    let status = client
        .get_tree_state(lightwalletd::BlockId {
            height: 0,
            hash: rpc_order.to_vec(),
        })
        .await
        .err()
        .ok_or_else(|| eyre!("GetTreeState answered for a displaced hash"))?;
    assert_eq!(status.code(), Code::InvalidArgument, "GetTreeState");
    Ok(())
}
