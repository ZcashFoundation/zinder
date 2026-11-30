mod coinbase_unwind;

use std::{num::NonZeroU32, sync::Arc};

use eyre::{Result, eyre};
use tokio::sync::Semaphore;
use tonic::{Code, transport::Server};
use zinder_compat_lightwalletd::{LightwalletdGrpcAdapter, StaleTipLimit};
use zinder_core::{
    BlockHeight, BlockId, CommitmentTreeFrontier, CommitmentTreeFrontiers, CompactBlockArtifact,
    CompactChainMetadata, SUBTREE_LEAF_COUNT, ShieldedProtocol, SubtreeRootHash, SubtreeRootIndex,
    TransactionId,
    wire::{encode_internal_block_hash, encode_rpc_block_hash_hex},
};
use zinder_proto::compat::lightwalletd;
use zinder_store::{
    CanonicalBuildSubtreeRoot, CanonicalReorgPolicy, RawBlobRetention, TreeStateCheckpointSelection,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    completed_subtree_frontier, sample_regtest_upgrade_activations,
};

use super::{
    Endpoint, EpochPinRecorder, NETWORK, ReaderFixture, assert_one_linked_chain,
    assert_stream_ended_with, block_range_request, damage_compact_block_row, direct_recorder,
    drain_slowly, fixture_block,
};
use crate::integration::lightwalletd_grpc::{sapling_subtree_roots_request, unix_now};

const CHUNK_END: u32 = 1_000;
const TIP: u32 = 1_008;
const INTERLEAVED_REORG_DEPTH: u32 = 3;

fn chain_with_coinbases(first: u32, last: u32) -> Result<ChainFixture> {
    let mut chain = ChainFixture::new(NETWORK)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(last);
    for height in first..=last {
        let block = fixture_block(&chain, BlockHeight::new(height))?;
        chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
            coinbase_id(height),
            block.height,
            block.hash,
            height.to_le_bytes(),
        ));
    }
    Ok(chain)
}

fn coinbase_id(height: u32) -> TransactionId {
    let mut txid = [0x89; 32];
    txid[..4].copy_from_slice(&height.to_le_bytes());
    TransactionId::from_bytes(txid)
}

fn assert_branch(
    blocks: &[lightwalletd::CompactBlock],
    chain: &ChainFixture,
    first: u32,
    last: u32,
) -> Result<()> {
    assert_one_linked_chain(blocks, u64::from(first), u64::from(last));
    for block in blocks {
        let expected = fixture_block(chain, BlockHeight::new(u32::try_from(block.height)?))?;
        assert_eq!(block.hash, encode_internal_block_hash(expected.hash));
    }
    Ok(())
}

async fn stream_through_replacement(
    fork: u32,
    replacement_tip: u32,
    expected_ending: Option<Code>,
) -> Result<()> {
    let chain = chain_with_coinbases(CHUNK_END, TIP)?;
    let replacement = chain
        .fork_at(BlockHeight::new(fork))?
        .extend_blocks(replacement_tip - fork + 1);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(CHUNK_END - 1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let before = ReaderFixture::new(writer.serving_store_fixture()?)?;
    writer.replace_live_blocks(&replacement, BlockHeight::new(fork))?;
    let after = ReaderFixture::new(writer.into_serving_store_fixture()?)?;

    let recorder = direct_recorder(before.query).with_later_views(vec![after.query]);
    let mut endpoint = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
    )
    .await?;
    let request = block_range_request(1, u64::from(TIP));
    let stream = endpoint.client.get_block_range(request).await?.into_inner();
    let drained = drain_slowly(stream).await;
    assert!(!recorder.recorded_encoded_ranges.lock().is_empty());

    if let Some(code) = expected_ending {
        assert_stream_ended_with(drained.ending.as_ref(), code);
        assert_branch(&drained.blocks, &chain, 1, CHUNK_END)?;
    } else {
        assert!(drained.ending.is_none(), "{:?}", drained.ending);
        assert_branch(&drained.blocks, &replacement, 1, TIP)?;
    }
    Ok(())
}

#[tokio::test]
async fn range_continues_through_last_requested_height_after_an_unsent_fork() -> Result<()> {
    stream_through_replacement(CHUNK_END + 1, TIP, None).await
}

#[tokio::test]
async fn range_aborts_with_an_exact_prefix_when_its_last_sent_block_is_replaced() -> Result<()> {
    stream_through_replacement(CHUNK_END, TIP, Some(Code::Aborted)).await
}

#[tokio::test]
async fn range_ends_out_of_range_when_a_fork_above_the_prefix_lowers_the_tip() -> Result<()> {
    stream_through_replacement(CHUNK_END + 1, TIP - 1, Some(Code::OutOfRange)).await
}

#[tokio::test]
async fn missing_retained_row_ends_range_unavailable_after_an_exact_prefix() -> Result<()> {
    let chain = ChainFixture::new(NETWORK).extend_blocks(TIP);
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(CHUNK_END)),
        &sample_regtest_upgrade_activations(),
    )?;
    let primary = writer.canonical_primary_path().to_path_buf();
    let paths = writer.into_serving_store_fixture()?;
    damage_compact_block_row(&primary, BlockHeight::new(TIP - 1), None)?;
    let served = ReaderFixture::new(paths)?;

    let mut endpoint = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(served.query).into_server()),
    )
    .await?;
    let request = block_range_request(1, u64::from(TIP));
    let stream = endpoint.client.get_block_range(request).await?.into_inner();
    let drained = drain_slowly(stream).await;
    assert_stream_ended_with(drained.ending.as_ref(), Code::Unavailable);
    assert_branch(&drained.blocks, &chain, 1, CHUNK_END)
}

#[tokio::test]
async fn old_unconfirmed_tip_calls_return_the_stale_tip_cause() -> Result<()> {
    let chain = ChainFixture::new(NETWORK).extend_blocks(2);
    let served = ReaderFixture::new(
        CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain),
            &sample_regtest_upgrade_activations(),
        )?
        .into_serving_store_fixture()?,
    )?;
    let recorder = EpochPinRecorder::new(served.query);
    recorder.set_block_time(unix_now()? - 30 * 60);
    let mut endpoint = Endpoint::start(
        Server::builder().add_service(
            LightwalletdGrpcAdapter::new(recorder)
                .with_stale_tip_limit(StaleTipLimit::after(std::time::Duration::from_mins(25)))
                .into_server(),
        ),
    )
    .await?;
    let latest = endpoint
        .client
        .get_latest_block(lightwalletd::ChainSpec {})
        .await
        .err()
        .ok_or_else(|| eyre!("GetLatestBlock accepted the stale tip"))?;
    let lightd = endpoint
        .client
        .get_lightd_info(lightwalletd::Empty {})
        .await
        .err()
        .ok_or_else(|| eyre!("GetLightdInfo accepted the stale tip"))?;
    for status in [latest, lightd] {
        assert_eq!(status.code(), Code::Unavailable);
        assert!(
            status
                .message()
                .contains("past its 25-minute stale-tip limit")
        );
        assert!(
            status
                .message()
                .contains("its node has not confirmed that block as the chain tip")
        );
    }
    let blocks = endpoint.blocks(block_range_request(1, 2)).await?;
    assert_branch(&blocks, &chain, 1, 2)
}

fn subtree_reorg_fixture(settled: u32) -> Result<(CanonicalWriterFixture, ChainFixture)> {
    let chain = chain_with_coinbases(settled + 1, settled + INTERLEAVED_REORG_DEPTH)?;
    let completing_block = fixture_block(&chain, BlockHeight::new(settled))?;
    let root = CanonicalBuildSubtreeRoot {
        protocol: ShieldedProtocol::Sapling,
        subtree_index: SubtreeRootIndex::new(0),
        root_hash: SubtreeRootHash::from_bytes([9; 32]),
        completing_block_height: completing_block.height,
    };
    let mut chain = chain.with_commitment_tree_frontiers_at(
        BlockHeight::new(settled),
        CommitmentTreeFrontiers::from_validated_parts(
            Some(completed_subtree_frontier(ShieldedProtocol::Sapling)?),
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Orchard)),
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Ironwood)),
        )?,
    );
    for height in settled..=settled + INTERLEAVED_REORG_DEPTH {
        chain = with_completed_sapling_tree(chain, height)?;
    }
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain)
            .with_settled_tip(BlockHeight::new(settled))
            .with_reorg_policy(CanonicalReorgPolicy::new(INTERLEAVED_REORG_DEPTH)?)
            .with_subtree_root(root)
            .with_tree_state_checkpoint_selection(TreeStateCheckpointSelection::CommitmentBudget(
                NonZeroU32::MIN,
            )),
        &sample_regtest_upgrade_activations(),
    )?;
    Ok((writer, chain))
}

fn with_completed_sapling_tree(chain: ChainFixture, height: u32) -> Result<ChainFixture> {
    let block = fixture_block(&chain, BlockHeight::new(height))?;
    let compact = CompactBlockArtifact::empty(
        BlockId::new(block.height, block.hash),
        block.parent_hash,
        block.block_time_seconds,
        CompactChainMetadata {
            sapling_commitment_tree_size: SUBTREE_LEAF_COUNT,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    );
    Ok(chain.with_compact_block_artifact(compact))
}

async fn assert_tree(endpoint: &mut Endpoint, chain: &ChainFixture, height: u32) -> Result<()> {
    let block = fixture_block(chain, BlockHeight::new(height))?;
    let selector = lightwalletd::BlockId {
        height: u64::from(height),
        hash: Vec::new(),
    };
    let state = endpoint.client.get_tree_state(selector).await?.into_inner();
    assert_eq!(state.height, u64::from(height));
    assert_eq!(state.hash, encode_rpc_block_hash_hex(block.hash));
    assert_eq!(
        state.sapling_tree,
        hex::encode(completed_subtree_frontier(ShieldedProtocol::Sapling)?.final_state_bytes())
    );
    Ok(())
}

async fn assert_subtree_root(
    endpoint: &mut Endpoint,
    chain: &ChainFixture,
    height: u32,
) -> Result<()> {
    let block = fixture_block(chain, BlockHeight::new(height))?;
    let mut roots = endpoint
        .client
        .get_subtree_roots(sapling_subtree_roots_request(0, 0))
        .await?
        .into_inner();
    let root = roots
        .message()
        .await?
        .ok_or_else(|| eyre!("missing subtree root"))?;
    assert_eq!(root.root_hash, [9; 32]);
    assert_eq!(root.completing_block_height, u64::from(height));
    assert_eq!(
        root.completing_block_hash,
        zinder_core::wire::encode_rpc_block_hash_bytes(block.hash)
    );
    assert!(roots.message().await?.is_none());
    Ok(())
}

async fn assert_interleaved_reorg(settled: u32) -> Result<()> {
    let (mut writer, chain) = subtree_reorg_fixture(settled)?;
    let segment = writer
        .canonical_primary_path()
        .join("segments/shielded/0000000001-0000004096.zshrng02");
    assert_eq!(segment.is_file(), settled == 4_096);
    let before = ReaderFixture::new(writer.serving_store_fixture()?)?;
    let tip = settled + INTERLEAVED_REORG_DEPTH;
    let start = settled + 1 - CHUNK_END;
    let mut replacement = chain
        .fork_at(BlockHeight::new(settled + 1))?
        .extend_blocks(INTERLEAVED_REORG_DEPTH);
    for height in settled + 1..=tip {
        replacement = with_completed_sapling_tree(replacement, height)?;
    }
    writer.replace_live_blocks(&replacement, BlockHeight::new(settled + 1))?;
    let after = ReaderFixture::new(writer.into_serving_store_fixture()?)?;

    let gate = Arc::new(Semaphore::new(0));
    let recorder = direct_recorder(before.query)
        .with_later_views(vec![after.query.clone()])
        .with_later_chunk_gate(Arc::clone(&gate));
    let mut established = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
    )
    .await?;
    assert_tree(&mut established, &chain, settled).await?;
    let mut range = established
        .client
        .get_block_range(block_range_request(u64::from(start), u64::from(tip)))
        .await?
        .into_inner();
    let mut blocks = Vec::new();
    for _ in 0..CHUNK_END {
        blocks.push(
            range
                .message()
                .await?
                .ok_or_else(|| eyre!("range ended before the fork"))?,
        );
    }
    assert_branch(&blocks, &chain, start, settled)?;
    crate::integration::lightwalletd_grpc::later_chunk_read_at_gate(&recorder).await?;
    let mut refreshed = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(after.query).into_server()),
    )
    .await?;
    assert_subtree_root(&mut refreshed, &replacement, settled).await?;
    assert_tree(&mut refreshed, &replacement, tip).await?;
    gate.add_permits(1);
    let drained = drain_slowly(range).await;
    assert!(drained.ending.is_none(), "{:?}", drained.ending);
    blocks.extend(drained.blocks);
    assert_branch(&blocks, &replacement, start, tip)?;
    assert_eq!(recorder.recorded_encoded_ranges.lock().len(), 2);
    Ok(())
}

#[tokio::test]
async fn interleaved_tree_range_and_subtree_answers_link_across_a_sealed_prefix() -> Result<()> {
    assert_interleaved_reorg(4_096).await
}

#[tokio::test]
async fn interleaved_tree_range_and_subtree_answers_link_across_an_unsealed_prefix() -> Result<()> {
    assert_interleaved_reorg(CHUNK_END).await
}
