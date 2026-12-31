mod checked_retry;
mod coinbase_unwind;

use std::{num::NonZeroU32, sync::Arc};

use eyre::{Result, eyre};
use tokio::sync::Semaphore;
use tonic::{Code, transport::Server};
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, ChainEpochId, CommitmentTreeAccumulator,
    CommitmentTreeFrontier, CommitmentTreeFrontiers, CompactBlock, CompactChainMetadata,
    CompactSaplingOutput, CompactSaplingSpend, CompactTransaction, CompactTransactionData,
    SUBTREE_LEAF_COUNT, ShieldedProtocol, SubtreeRootHash, SubtreeRootIndex, TransactionId,
    wire::{encode_internal_block_hash, encode_rpc_block_hash_bytes, encode_rpc_block_hash_hex},
};
use zinder_lightwalletd::{LightwalletdGrpcAdapter, StaleTipLimit};
use zinder_proto::compat::lightwalletd;
use zinder_query::{WalletQueryApi as _, WalletServingQuery};
use zinder_store::{
    CanonicalBuildSubtreeRoot, CanonicalReorgPolicy, RawBlobRetention, TreeStateCheckpointSelection,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FIXTURE_NOTE_COMMITMENT,
    FixtureTransactionRows, frontier_of_size, sample_regtest_upgrade_activations,
};

use super::{
    Endpoint, EpochPinRecorder, NETWORK, ReaderFixture, assert_one_linked_chain,
    assert_stream_ended_with, block_range_request, damage_compact_block_row, dense_history,
    direct_recorder, drain_slowly, fixture_block,
};
use crate::integration::lightwalletd_grpc::{later_chunk_read_at_gate, unix_now};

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

const OPENING_FORK_INSIDE_PREFIX: u32 = 200;

async fn stream_through_replacement(
    fork: u32,
    replacement_tip: u32,
    expected_ending: Option<Code>,
) -> Result<()> {
    let chain = chain_with_coinbases(OPENING_FORK_INSIDE_PREFIX, TIP)?;
    let replacement = chain
        .fork_at(BlockHeight::new(fork))?
        .extend_blocks(replacement_tip - fork + 1);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain)
            .with_settled_tip(BlockHeight::new(OPENING_FORK_INSIDE_PREFIX - 1))
            .with_reorg_policy(CanonicalReorgPolicy::new(TIP)?),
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
        let delivered_end = u32::try_from(
            drained
                .blocks
                .last()
                .ok_or_else(|| eyre!("missing prefix before reorg ending"))?
                .height,
        )?;
        if code == Code::Aborted {
            assert!((1..=CHUNK_END).contains(&delivered_end));
            assert_branch(&drained.blocks, &chain, 1, delivered_end)?;
        } else {
            // A fork above the opening prefix links through the replacement
            // branch up to its lowered tip before ending OUT_OF_RANGE.
            assert_eq!(delivered_end, replacement_tip);
            assert_branch(&drained.blocks, &replacement, 1, delivered_end)?;
        }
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
    stream_through_replacement(OPENING_FORK_INSIDE_PREFIX, TIP, Some(Code::Aborted)).await
}

#[tokio::test]
async fn range_ends_out_of_range_when_a_fork_above_the_prefix_lowers_the_tip() -> Result<()> {
    stream_through_replacement(CHUNK_END + 1, TIP - 1, Some(Code::OutOfRange)).await
}

/// A replacement that lowers the tip after a later chunk last looked at it
/// ends the stream `OUT_OF_RANGE` at the tip the read ran at, never
/// `NOT_FOUND` for the rows the lowered tip no longer holds.
#[tokio::test]
async fn range_ends_out_of_range_at_the_read_tip_when_the_tip_lowers_under_a_chunk_read()
-> Result<()> {
    let chain = chain_with_coinbases(CHUNK_END, TIP)?;
    let lowered_tip = TIP - 1;
    let replacement = chain
        .fork_at(BlockHeight::new(CHUNK_END + 1))?
        .extend_blocks(lowered_tip - CHUNK_END);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(CHUNK_END - 1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let before = ReaderFixture::new(writer.serving_store_fixture()?)?;
    writer.replace_live_blocks(&replacement, BlockHeight::new(CHUNK_END + 1))?;
    let after = ReaderFixture::new(writer.into_serving_store_fixture()?)?;
    let lowered_epoch = after.query.visible_tip_block(None).await?.chain_epoch;
    assert_eq!(
        lowered_epoch.visible_tip_height,
        BlockHeight::new(lowered_tip)
    );

    // The second chunk sees `before` until its read, which runs at `after`.
    let recorder = direct_recorder(before.query.clone())
        .with_later_views(vec![before.query, after.query])
        .replacing_before_next_current_encoded_read();
    let mut endpoint = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
    )
    .await?;
    let request = block_range_request(1, u64::from(TIP));
    let stream = endpoint.client.get_block_range(request).await?.into_inner();
    let drained = drain_slowly(stream).await;

    assert_stream_ended_with(drained.ending.as_ref(), Code::OutOfRange);
    let message = drained
        .ending
        .as_ref()
        .map_or_else(String::new, |status| status.message().to_owned());
    assert!(
        message.contains(&format!("latest block {lowered_tip}")),
        "{message}"
    );
    assert_branch(&drained.blocks, &replacement, 1, lowered_tip)
}

/// The direct-range read of a later chunk checks its reach at the epoch it
/// reads too: a replacement that lowers the tip under it ends the stream
/// `OUT_OF_RANGE` at that epoch's tip, never `NOT_FOUND`.
#[tokio::test]
async fn direct_range_ends_out_of_range_at_the_read_tip_when_the_tip_lowers_under_a_chunk_read()
-> Result<()> {
    let chain = chain_with_coinbases(CHUNK_END, TIP)?;
    let lowered_tip = TIP - 1;
    let replacement = chain
        .fork_at(BlockHeight::new(CHUNK_END + 1))?
        .extend_blocks(lowered_tip - CHUNK_END);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(CHUNK_END - 1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let before = ReaderFixture::new(writer.serving_store_fixture()?)?;
    writer.replace_live_blocks(&replacement, BlockHeight::new(CHUNK_END + 1))?;
    let after = ReaderFixture::new(writer.into_serving_store_fixture()?)?;

    // Without the encoded path every chunk reads compact blocks. The second
    // chunk sees `before` until its read, which runs at `after`.
    let recorder = EpochPinRecorder::new(before.query.clone())
        .with_later_views(vec![before.query, after.query])
        .replacing_before_next_current_range_read();
    let mut endpoint = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
    )
    .await?;
    let request = block_range_request(1, u64::from(TIP));
    let stream = endpoint.client.get_block_range(request).await?.into_inner();
    let drained = drain_slowly(stream).await;

    assert!(recorder.recorded_encoded_ranges.lock().is_empty());
    assert!(recorder.recorded_epoch_ids().contains(&None));
    assert_stream_ended_with(drained.ending.as_ref(), Code::OutOfRange);
    let message = drained
        .ending
        .as_ref()
        .map_or_else(String::new, |status| status.message().to_owned());
    assert!(
        message.contains(&format!("latest block {lowered_tip}")),
        "{message}"
    );
    assert_branch(&drained.blocks, &replacement, 1, lowered_tip)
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
    let prefix_end = u32::try_from(
        drained
            .blocks
            .last()
            .ok_or_else(|| eyre!("missing prefix before unavailable later chunk"))?
            .height,
    )?;
    assert!((1..=CHUNK_END).contains(&prefix_end));
    assert_branch(&drained.blocks, &chain, 1, prefix_end)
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

pub(crate) struct ReorgEndpoint {
    endpoint: Endpoint,
    recorder: EpochPinRecorder<WalletServingQuery<()>>,
    gate: Arc<Semaphore>,
}

pub(crate) struct HeldRange {
    pub(crate) prefix: Vec<lightwalletd::CompactBlock>,
    stream: tonic::Streaming<lightwalletd::CompactBlock>,
}

impl ReorgEndpoint {
    pub(crate) async fn start(query: WalletServingQuery<()>) -> Result<Self> {
        let gate = Arc::new(Semaphore::new(0));
        let recorder = direct_recorder(query).with_later_chunk_gate(Arc::clone(&gate));
        let endpoint = Endpoint::start(
            Server::builder()
                .add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
        )
        .await?;
        Ok(Self {
            endpoint,
            recorder,
            gate,
        })
    }

    pub(crate) async fn hold_range(&mut self, first: u32, last: u32) -> Result<HeldRange> {
        let read_index = self.recorder.recorded_encoded_ranges.lock().len();
        let mut stream = self
            .endpoint
            .client
            .get_block_range(block_range_request(u64::from(first), u64::from(last)))
            .await?
            .into_inner();
        later_chunk_read_at_gate(&self.recorder).await?;
        let covered = self
            .recorder
            .recorded_encoded_ranges
            .lock()
            .get(read_index)
            .copied()
            .ok_or_else(|| eyre!("first compact-block chunk was not recorded"))?;
        assert_eq!(covered.start, BlockHeight::new(first));
        let prefix_end = covered.end.value();
        assert!((first..last).contains(&prefix_end));
        assert!(prefix_end - first < CHUNK_END);
        let mut prefix = Vec::new();
        for height in covered {
            let block = stream
                .message()
                .await?
                .ok_or_else(|| eyre!("range ended before height {}", height.value()))?;
            prefix.push(block);
        }
        assert_one_linked_chain(&prefix, u64::from(first), u64::from(prefix_end));
        Ok(HeldRange { prefix, stream })
    }

    pub(crate) fn publish(&self, query: WalletServingQuery<()>) {
        *self.recorder.published_view.lock() = Some(query);
    }

    pub(crate) async fn tree_and_subtree(
        &mut self,
        block: BlockId,
        pool: lightwalletd::ShieldedProtocol,
        index: SubtreeRootIndex,
        expected_root: SubtreeRootHash,
    ) -> Result<lightwalletd::TreeState> {
        let height = u64::from(block.height.value());
        let tree = self
            .endpoint
            .client
            .get_tree_state(lightwalletd::BlockId {
                height,
                hash: Vec::new(),
            })
            .await?
            .into_inner();
        assert_eq!(tree.height, height);
        assert_eq!(tree.hash, encode_rpc_block_hash_hex(block.hash));

        let mut roots = self
            .endpoint
            .client
            .get_subtree_roots(lightwalletd::GetSubtreeRootsArg {
                shielded_protocol: pool.into(),
                start_index: index.value(),
                max_entries: 1,
            })
            .await?
            .into_inner();
        let root = roots
            .message()
            .await?
            .ok_or_else(|| eyre!("missing root at index {}", index.value()))?;
        assert_eq!(root.root_hash, expected_root.as_bytes());
        assert_eq!(root.completing_block_height, height);
        assert_eq!(
            root.completing_block_hash,
            encode_rpc_block_hash_bytes(block.hash)
        );
        assert!(roots.message().await?.is_none());
        Ok(tree)
    }

    pub(crate) async fn finish(
        &self,
        mut held: HeldRange,
    ) -> Result<Vec<lightwalletd::CompactBlock>> {
        self.gate.add_permits(1);
        let tail = drain_slowly(held.stream).await;
        if let Some(status) = tail.ending {
            return Err(status.into());
        }
        held.prefix.extend(tail.blocks);
        Ok(held.prefix)
    }
}

#[tokio::test]
async fn a_dense_prefix_aborts_without_skipping_heights_when_replaced() -> Result<()> {
    let tip = CHUNK_END + 1;
    let dense = dense_history()?;
    let dense_tip = dense
        .tip_height()
        .ok_or_else(|| eyre!("dense fixture is empty"))?;
    let original = dense.extend_blocks(tip - dense_tip.value());
    let fork = BlockHeight::new(2);
    let replacement = original
        .fork_at(fork)?
        .extend_blocks(tip - fork.value() + 1);
    let reader = |chain: &ChainFixture| {
        ReaderFixture::new(
            CanonicalWriterFixture::publish(
                &CanonicalBaseline::new(chain)
                    .with_settled_tip(BlockHeight::new(1))
                    .with_reorg_policy(CanonicalReorgPolicy::new(CHUNK_END)?),
                &sample_regtest_upgrade_activations(),
            )?
            .into_serving_store_fixture()?,
        )
    };
    let before = reader(&original)?;
    let mut endpoint = ReorgEndpoint::start(before.query.clone()).await?;
    let held = endpoint.hold_range(fork.value(), tip).await?;
    let prefix_end = held
        .prefix
        .last()
        .ok_or_else(|| eyre!("missing first chunk"))?
        .height;
    assert!((u64::from(fork.value())..u64::from(CHUNK_END)).contains(&prefix_end));
    assert_branch(
        &held.prefix,
        &original,
        fork.value(),
        u32::try_from(prefix_end)?,
    )?;

    let after = reader(&replacement)?;
    endpoint.publish(after.query.clone());
    endpoint.gate.add_permits(1);
    let tail = drain_slowly(held.stream).await;
    assert_eq!(tail.blocks, [] as [lightwalletd::CompactBlock; 0]);
    assert_stream_ended_with(tail.ending.as_ref(), Code::Aborted);
    Ok(())
}

fn sapling_seed() -> Result<CommitmentTreeFrontiers> {
    Ok(CommitmentTreeFrontiers::from_validated_parts(
        Some(frontier_of_size(
            ShieldedProtocol::Sapling,
            SUBTREE_LEAF_COUNT - 1,
        )?),
        Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Orchard)),
        Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Ironwood)),
    )?)
}

fn subtree_branch(
    mut chain: ChainFixture,
    settled: u32,
    commitment: [u8; 32],
) -> Result<(ChainFixture, CanonicalBuildSubtreeRoot, String)> {
    let fork = settled + 1;
    let activations = sample_regtest_upgrade_activations();
    let seed = sapling_seed()?;
    let mut trees = CommitmentTreeAccumulator::from_validated_frontiers(
        BlockHeight::new(settled),
        &seed,
        &activations,
    )?;
    trees.append_block_commitments(BlockHeight::new(fork), &[commitment], &[], &[])?;
    let completed = trees
        .completed_subtree_roots()
        .first()
        .ok_or_else(|| eyre!("fixture did not complete a subtree"))?;
    let root = CanonicalBuildSubtreeRoot {
        protocol: completed.protocol,
        subtree_index: completed.subtree_index,
        root_hash: completed.root_hash,
        completing_block_height: completed.completing_block_height,
    };
    let frontiers = trees.validated_frontiers()?;
    let tree = frontiers
        .sapling()
        .ok_or_else(|| eyre!("fixture has no Sapling frontier"))?;
    let tree = hex::encode(tree.final_state_bytes());
    chain = chain.with_commitment_tree_frontiers_at(BlockHeight::new(settled), seed);
    for height in settled..=settled + INTERLEAVED_REORG_DEPTH {
        chain = subtree_block(chain, height, settled, commitment)?;
    }
    Ok((chain, root, tree))
}

fn subtree_block(
    chain: ChainFixture,
    height: u32,
    settled: u32,
    commitment: [u8; 32],
) -> Result<ChainFixture> {
    let block = fixture_block(&chain, BlockHeight::new(height))?;
    let mut transactions = Vec::new();
    let mut coinbase = None;
    if height == settled + 1 {
        let txid = coinbase_id(height);
        let mut rows =
            FixtureTransactionRows::coinbase(txid, block.height, block.hash, height.to_le_bytes());
        rows.facts.public_facts.counts.sapling_output_count = 1;
        coinbase = Some(rows);
        transactions.push(CompactTransaction {
            index: 0,
            transaction_id: txid,
            data: CompactTransactionData {
                sapling_outputs: vec![CompactSaplingOutput {
                    commitment,
                    ephemeral_key: [3; 32],
                    ciphertext: [4; 52],
                }],
                ..Default::default()
            },
        });
    }
    let compact = CompactBlock::new(
        BlockId::new(block.height, block.hash),
        block.parent_hash,
        block.block_time_seconds,
        transactions,
        CompactChainMetadata {
            sapling_commitment_tree_size: SUBTREE_LEAF_COUNT - u32::from(height == settled),
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    )?;
    let chain = chain.with_compact_block_artifact(compact);
    Ok(match coinbase {
        Some(rows) => chain.with_transaction_rows(rows),
        None => chain,
    })
}

async fn assert_interleaved_reorg(settled: u32) -> Result<()> {
    let fork = settled + 1;
    let tip = settled + INTERLEAVED_REORG_DEPTH;
    let start = fork - CHUNK_END;
    let (original, old_root, old_tree) = subtree_branch(
        chain_with_coinbases(fork + 1, tip)?,
        settled,
        FIXTURE_NOTE_COMMITMENT,
    )?;
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&original)
            .with_settled_tip(BlockHeight::new(settled))
            .with_reorg_policy(CanonicalReorgPolicy::new(INTERLEAVED_REORG_DEPTH)?)
            .with_subtree_root(old_root)
            .with_tree_state_checkpoint_selection(TreeStateCheckpointSelection::CommitmentBudget(
                NonZeroU32::MIN,
            )),
        &sample_regtest_upgrade_activations(),
    )?;
    let segment = writer
        .canonical_primary_path()
        .join("segments/shielded/0000000001-0000004096.zshrng01");
    assert_eq!(segment.is_file(), settled == 4_096);
    let before = ReaderFixture::new(writer.serving_store_fixture()?)?;
    let mut endpoint = ReorgEndpoint::start(before.query.clone()).await?;
    let old_block = BlockId::new(
        BlockHeight::new(fork),
        fixture_block(&original, BlockHeight::new(fork))?.hash,
    );
    let pool = lightwalletd::ShieldedProtocol::Sapling;
    assert_eq!(
        endpoint
            .tree_and_subtree(old_block, pool, old_root.subtree_index, old_root.root_hash)
            .await?
            .sapling_tree,
        old_tree
    );
    let held = endpoint.hold_range(start, tip).await?;
    let last_prefix = held.prefix.last().ok_or_else(|| eyre!("missing prefix"))?;
    let prefix_end = u32::try_from(last_prefix.height)?;
    assert!((start..=settled).contains(&prefix_end));
    assert_branch(&held.prefix, &original, start, prefix_end)?;

    let mut replacement_commitment = FIXTURE_NOTE_COMMITMENT;
    replacement_commitment[0] += 1;
    let (replacement, new_root, new_tree) = subtree_branch(
        original
            .fork_at(BlockHeight::new(fork))?
            .extend_blocks(INTERLEAVED_REORG_DEPTH),
        settled,
        replacement_commitment,
    )?;
    assert_ne!(new_root.root_hash, old_root.root_hash);
    writer.replace_live_blocks(&replacement, BlockHeight::new(fork))?;
    let after = ReaderFixture::new(writer.into_serving_store_fixture()?)?;
    endpoint.publish(after.query.clone());
    let replacement_block = BlockId::new(
        BlockHeight::new(fork),
        fixture_block(&replacement, BlockHeight::new(fork))?.hash,
    );
    assert_ne!(replacement_block.hash, old_block.hash);
    assert_eq!(
        endpoint
            .tree_and_subtree(
                replacement_block,
                pool,
                new_root.subtree_index,
                new_root.root_hash
            )
            .await?
            .sapling_tree,
        new_tree
    );
    let blocks = endpoint.finish(held).await?;
    assert_branch(&blocks, &replacement, start, tip)?;
    assert_eq!(endpoint.recorder.recorded_encoded_ranges.lock().len(), 2);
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

fn densify_blocks(
    mut chain: ChainFixture,
    first: u32,
    last: u32,
    salt: u8,
) -> Result<ChainFixture> {
    for height in first..=last {
        let block = fixture_block(&chain, BlockHeight::new(height))?;
        let byte = u8::try_from(height)?;
        let mut tx_bytes = [byte; 32];
        tx_bytes[0] ^= salt;
        let txid = TransactionId::from_bytes(tx_bytes);
        let mut rows =
            FixtureTransactionRows::coinbase(txid, block.height, block.hash, [byte, salt]);
        rows.facts.public_facts.counts.sapling_spend_count = 2048;
        let compact = CompactBlock::new(
            BlockId::new(block.height, block.hash),
            block.parent_hash,
            block.block_time_seconds,
            vec![CompactTransaction {
                index: 0,
                transaction_id: txid,
                data: CompactTransactionData {
                    sapling_spends: vec![
                        CompactSaplingSpend {
                            nullifier: tx_bytes
                        };
                        2048
                    ],
                    ..Default::default()
                },
            }],
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        )?;
        chain = chain
            .with_transaction_rows(rows)
            .with_compact_block_artifact(compact);
    }
    Ok(chain)
}

async fn read_chunk_blocks(
    stream: &mut tonic::Streaming<lightwalletd::CompactBlock>,
    covered: BlockHeightRange,
) -> Result<Vec<lightwalletd::CompactBlock>> {
    let mut blocks = Vec::new();
    for height in covered {
        let block = stream
            .message()
            .await?
            .ok_or_else(|| eyre!("range ended before height {}", height.value()))?;
        blocks.push(block);
    }
    Ok(blocks)
}

async fn next_gated_chunk(
    gates: &mut tokio::sync::mpsc::UnboundedReceiver<
        crate::integration::lightwalletd_grpc::GatedChunkRead,
    >,
) -> Result<crate::integration::lightwalletd_grpc::GatedChunkRead> {
    tokio::time::timeout(std::time::Duration::from_secs(10), gates.recv())
        .await?
        .ok_or_else(|| eyre!("chunk gate channel closed before next handoff"))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ObservedRangeView {
    epoch_id: ChainEpochId,
    tip_height: BlockHeight,
    tip_hash: BlockHash,
}

async fn observe_view(query: &WalletServingQuery<()>) -> Result<ObservedRangeView> {
    let epoch = query.visible_tip_block(None).await?.chain_epoch;
    Ok(ObservedRangeView {
        epoch_id: epoch.id,
        tip_height: epoch.visible_tip_height,
        tip_hash: epoch.visible_tip_hash,
    })
}

fn assert_blocks_differ_from_branch(
    blocks: &[lightwalletd::CompactBlock],
    other: &ChainFixture,
) -> Result<()> {
    for block in blocks {
        let other_block = fixture_block(other, BlockHeight::new(u32::try_from(block.height)?))?;
        assert_ne!(
            block.hash,
            encode_internal_block_hash(other_block.hash),
            "height {} matched the replaced branch",
            block.height
        );
    }
    Ok(())
}

async fn open_gated_range(
    endpoint: &Endpoint,
    gates: &mut tokio::sync::mpsc::UnboundedReceiver<
        crate::integration::lightwalletd_grpc::GatedChunkRead,
    >,
    initial_query: &WalletServingQuery<()>,
    tip: BlockHeight,
) -> Result<(
    tonic::Streaming<lightwalletd::CompactBlock>,
    ObservedRangeView,
)> {
    let mut opening_client = endpoint.client.clone();
    let opening = tokio::spawn(async move {
        opening_client
            .get_block_range(block_range_request(2, u64::from(tip.value())))
            .await
    });
    let chunk_one_gate = next_gated_chunk(gates).await?;
    let observed = observe_view(initial_query).await?;
    chunk_one_gate
        .release
        .send(())
        .map_err(|()| eyre!("chunk 1 gate closed"))?;
    Ok((opening.await??.into_inner(), observed))
}

async fn publish_replacement_and_release(
    writer: &mut CanonicalWriterFixture,
    recorder: &EpochPinRecorder<WalletServingQuery<()>>,
    branch: &ChainFixture,
    fork: BlockHeight,
    gate: crate::integration::lightwalletd_grpc::GatedChunkRead,
) -> Result<(ReaderFixture, ObservedRangeView)> {
    writer.replace_live_blocks(branch, fork)?;
    let reader = ReaderFixture::new(writer.serving_store_fixture()?)?;
    let observed = observe_view(&reader.query).await?;
    *recorder.published_view.lock() = Some(reader.query.clone());
    gate.release
        .send(())
        .map_err(|()| eyre!("chunk handoff gate closed"))?;
    Ok((reader, observed))
}

struct GatedDenseEndpoint {
    chain_a: ChainFixture,
    tip: BlockHeight,
    writer: CanonicalWriterFixture,
    view_a: ReaderFixture,
    recorder: EpochPinRecorder<WalletServingQuery<()>>,
    endpoint: Endpoint,
    gates:
        tokio::sync::mpsc::UnboundedReceiver<crate::integration::lightwalletd_grpc::GatedChunkRead>,
}

async fn start_gated_dense_endpoint() -> Result<GatedDenseEndpoint> {
    let chain_a = densify_blocks(
        ChainFixture::new(NETWORK)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(40),
        2,
        40,
        0,
    )?;
    let tip = chain_a
        .tip_height()
        .ok_or_else(|| eyre!("dense fixture is empty"))?;
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain_a)
            .with_settled_tip(BlockHeight::new(1))
            .with_reorg_policy(CanonicalReorgPolicy::new(tip.value())?),
        &sample_regtest_upgrade_activations(),
    )?;
    let view_a = ReaderFixture::new(writer.serving_store_fixture()?)?;
    #[allow(
        clippy::disallowed_methods,
        reason = "EpochPinRecorder::gated_chunk_reads uses an unbounded mpsc sender for test handoff gates."
    )]
    let (gate_tx, gates) = tokio::sync::mpsc::unbounded_channel();
    let mut recorder = direct_recorder(view_a.query.clone());
    recorder.gated_chunk_reads = Some(gate_tx);
    let endpoint = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
    )
    .await?;
    Ok(GatedDenseEndpoint {
        chain_a,
        tip,
        writer,
        view_a,
        recorder,
        endpoint,
        gates,
    })
}

#[tokio::test]
async fn range_aborts_after_return_to_original_branch() -> Result<()> {
    let mut fixture = start_gated_dense_endpoint().await?;
    let tip = fixture.tip;
    let (mut stream, observed_a) = open_gated_range(
        &fixture.endpoint,
        &mut fixture.gates,
        &fixture.view_a.query,
        tip,
    )
    .await?;
    let chunk_two_gate = next_gated_chunk(&mut fixture.gates).await?;
    let chunk_one_range = fixture.recorder.recorded_encoded_ranges.lock()[0];
    assert_eq!(chunk_one_range.start, BlockHeight::new(2));
    let chunk_one_end = chunk_one_range.end.value();
    assert!(chunk_one_end < tip.value());
    let mut emitted = read_chunk_blocks(&mut stream, chunk_one_range).await?;
    assert_branch(&emitted, &fixture.chain_a, 2, chunk_one_end)?;

    let fork = chunk_one_end + 1;
    let chain_b = densify_blocks(
        fixture
            .chain_a
            .fork_at(BlockHeight::new(fork))?
            .extend_blocks(tip.value() - fork + 1),
        fork,
        tip.value(),
        0x5a,
    )?;
    let (_view_b, observed_b) = publish_replacement_and_release(
        &mut fixture.writer,
        &fixture.recorder,
        &chain_b,
        BlockHeight::new(fork),
        chunk_two_gate,
    )
    .await?;
    assert_eq!(observed_b.tip_height, tip);
    assert_ne!(observed_b.tip_hash, observed_a.tip_hash);

    let chunk_three_gate = next_gated_chunk(&mut fixture.gates).await?;
    let chunk_two_range = fixture.recorder.recorded_encoded_ranges.lock()[1];
    assert_eq!(chunk_two_range.start, BlockHeight::new(fork));
    let chunk_two_end = chunk_two_range.end.value();
    assert!((fork..tip.value()).contains(&chunk_two_end));
    let b_only_blocks = read_chunk_blocks(&mut stream, chunk_two_range).await?;
    assert_ne!(b_only_blocks.len(), 0);
    assert_branch(&b_only_blocks, &chain_b, fork, chunk_two_end)?;
    assert_blocks_differ_from_branch(&b_only_blocks, &fixture.chain_a)?;
    emitted.extend(b_only_blocks);

    let (_view_a_restored, observed_a_restored) = publish_replacement_and_release(
        &mut fixture.writer,
        &fixture.recorder,
        &fixture.chain_a,
        BlockHeight::new(fork),
        chunk_three_gate,
    )
    .await?;
    assert_eq!(observed_a_restored.tip_height, tip);
    assert_eq!(observed_a_restored.tip_hash, observed_a.tip_hash);
    assert_ne!(observed_a_restored.epoch_id, observed_b.epoch_id);

    let tail = drain_slowly(stream).await;
    assert_eq!(tail.blocks, [] as [lightwalletd::CompactBlock; 0]);
    assert_stream_ended_with(tail.ending.as_ref(), Code::Aborted);
    assert_branch(&emitted, &chain_b, 2, chunk_two_end)?;
    assert_eq!(fixture.recorder.recorded_encoded_ranges.lock().len(), 3);
    let observed_views = [observed_a, observed_b, observed_a_restored];
    assert_eq!(
        observed_views.map(|view| view.tip_hash),
        [
            observed_a.tip_hash,
            observed_b.tip_hash,
            observed_a.tip_hash
        ]
    );

    drop(fixture.gates);
    let retried = fixture
        .endpoint
        .blocks(block_range_request(2, u64::from(tip.value())))
        .await?;
    assert_branch(&retried, &fixture.chain_a, 2, tip.value())
}
