//! One read of a wallet reader's most recent compact blocks after it starts
//! serving, so recent ranges are in its block cache before clients ask for
//! them.

use std::time::Instant;

use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use zinder_core::{BlockHeight, BlockHeightRange};
use zinder_store::HeightOrder;

use crate::WalletServingPairSlot;

/// Stored bytes one warm-up read keeps at most, as a compat block-range
/// chunk does, so the warm-up never holds more decoded blocks than a request.
const WARM_READ_MAX_BYTES: usize = 2 * 1024 * 1024;

/// Most heights one warm-up read asks for.
const WARM_READ_MAX_BLOCKS: u32 = 200;

/// Reads the last `blocks` compact blocks of the chain `slot` serves, once,
/// and returns how many it read; `None`, and nothing read, for `blocks == 0`.
///
/// After a restart a `RocksDB` reader's block cache is empty, and its storage
/// reads bypass the page cache, so the first wallets asking for the newest
/// blocks wait on disk reads. The warm-up reads from the visible tip down,
/// at most 200 heights and 2 MiB of stored blocks per read, never below the
/// first height the served chain retains. Each read captures the current
/// pair, so the warm-up never keeps one generation published for its whole
/// length. It stops at the first failed read and as soon as `cancel` fires,
/// and dropping the returned handle aborts it. It only reads: what a later
/// request returns is unchanged, and the blocks it loads stay evictable in
/// the reader's bounded block cache.
#[must_use]
pub fn spawn_recent_block_warm(
    slot: WalletServingPairSlot,
    blocks: u32,
    cancel: CancellationToken,
) -> Option<AbortOnDropHandle<u32>> {
    if blocks == 0 {
        return None;
    }
    Some(AbortOnDropHandle::new(tokio::spawn(async move {
        tokio::select! {
            biased;
            () = cancel.cancelled() => 0,
            read = warm_recent_blocks(&slot, blocks) => read,
        }
    })))
}

/// The lowest height a warm-up of `blocks` from `tip` reads: never below
/// `first_available`, the first height the served chain retains, so a read
/// never asks for a height outside retained history.
const fn warm_floor(tip: u32, blocks: u32, first_available: u32) -> u32 {
    let wanted = tip.saturating_sub(blocks.saturating_sub(1));
    if wanted > first_available {
        wanted
    } else {
        first_available
    }
}

async fn warm_recent_blocks(slot: &WalletServingPairSlot, blocks: u32) -> u32 {
    let started = Instant::now();
    let pair = slot.capture_ephemeral();
    let tip = pair.canonical_fence().visible_tip().height.value();
    let floor = warm_floor(
        tip,
        blocks,
        pair.canonical()
            .history_bounds()
            .first_available_height()
            .value(),
    );
    drop(pair);
    let mut end = tip;
    let mut read = 0_u32;
    while end >= floor {
        let start = end.saturating_sub(WARM_READ_MAX_BLOCKS - 1).max(floor);
        let range = BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end));
        let pair = slot.capture_ephemeral();
        let Ok(chunk) = pair
            .canonical()
            .compact_blocks_in_range_up_to(range, HeightOrder::Descending, WARM_READ_MAX_BYTES)
            .await
        else {
            break;
        };
        // The blocks come back in ascending order and cover consecutive
        // heights ending at `end`, so the next read ends below the lowest.
        let Some(lowest) = chunk.first().map(|block| block.height().value()) else {
            break;
        };
        read = read.saturating_add(u32::try_from(chunk.len()).unwrap_or(u32::MAX));
        let Some(next_end) = lowest.checked_sub(1) else {
            break;
        };
        end = next_end;
    }
    tracing::info!(
        target: "zinder::wallet_serving",
        event = "recent_blocks_warmed",
        blocks = read,
        tip_height = tip,
        elapsed_seconds = started.elapsed().as_secs_f64(),
        "read the most recent compact blocks once so recent ranges are cached"
    );
    read
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, num::NonZeroU32, sync::Arc};

    use async_trait::async_trait;
    use parking_lot::Mutex;
    use tokio_util::sync::CancellationToken;
    use zinder_core::{
        BlockBlobArtifact, BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact,
        BlockHeight, BlockHeightRange, BlockSpentOutputValues, BlockSpentOutputsWithinBudget,
        CanonicalBlockFacts, CanonicalHistoryBounds, ChainEpoch, ChainEpochId, CompactBlock,
        DisplacedBlock, DisplacedBlockArchiveCoverage, FinalNoteCommitmentRoot, Network,
        NetworkUpgradeActivations, SubtreeRootArtifact, SubtreeRootRange, TransactionId,
        TransactionLocation,
    };
    use zinder_store::{
        BlockHashLookup, CanonicalActivationSchedule, CanonicalEventFence, ChainEventEnvelope,
        ChainEventStreamFamily, ChainEventStreamResume, ChainEventsResumePoint,
        CompactBlockSpliceSelection, DisplacedBlockCursor, DisplacedBlockSummaryPage,
        DisplacedFinalRootPage, DisplacedRootCursor, EncodedCompactBlockRange,
        EncodedCompactBlockRangeRequest, EventStreamStartPosition, HeightOrder, RawBlobRetention,
        ServedTreeState, StreamCursorTokenV1, TreeStateLookup, TreeStateReplay,
        TreeStateReplayOutcome,
    };
    use zinder_testkit::{
        ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations,
    };

    use super::{WARM_READ_MAX_BLOCKS, WARM_READ_MAX_BYTES, spawn_recent_block_warm, warm_floor};
    use crate::{
        CanonicalReader, CanonicalReplayFactsStream, EncodedCompactBlockLookup, IndexedTransaction,
        RocksDbCanonicalReader, RocksDbWalletReader, StorageReadError, WalletServingPairSlot,
        WalletServingReadPair,
    };

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct WarmReadCall {
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
        heights: Vec<u32>,
    }

    struct RecordingCanonicalReader {
        inner: RocksDbCanonicalReader,
        byte_cap_override: Option<usize>,
        calls: Mutex<Vec<WarmReadCall>>,
    }

    impl RecordingCanonicalReader {
        fn new(inner: RocksDbCanonicalReader, byte_cap_override: Option<usize>) -> Self {
            Self {
                inner,
                byte_cap_override,
                calls: Mutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> Vec<WarmReadCall> {
            self.calls.lock().clone()
        }
    }

    #[async_trait]
    impl CanonicalReader for RecordingCanonicalReader {
        fn network(&self) -> Network {
            self.inner.network()
        }

        fn network_upgrade_schedule(&self) -> Option<&CanonicalActivationSchedule> {
            self.inner.network_upgrade_schedule()
        }

        async fn chain_epoch_at(
            &self,
            epoch_id: ChainEpochId,
        ) -> Result<Option<ChainEpoch>, StorageReadError> {
            self.inner.chain_epoch_at(epoch_id).await
        }

        async fn validate_snapshot(&self) -> Result<(), StorageReadError> {
            self.inner.validate_snapshot().await
        }

        fn raw_blob_retention(&self) -> RawBlobRetention {
            self.inner.raw_blob_retention()
        }

        fn reorg_window_blocks(&self) -> Option<u32> {
            self.inner.reorg_window_blocks()
        }

        fn event_fence(&self) -> CanonicalEventFence {
            self.inner.event_fence()
        }

        fn chain_epoch(&self) -> ChainEpoch {
            self.inner.chain_epoch()
        }

        fn history_bounds(&self) -> CanonicalHistoryBounds {
            self.inner.history_bounds()
        }

        fn sealed_tip_at_or_below(&self, height: BlockHeight) -> Option<zinder_core::BlockId> {
            self.inner.sealed_tip_at_or_below(height)
        }

        fn oldest_retained_event_sequence(&self) -> u64 {
            self.inner.oldest_retained_event_sequence()
        }

        fn history_predecessor_digest(&self) -> Option<[u8; 32]> {
            self.inner.history_predecessor_digest()
        }

        fn stream_token_authenticator(&self) -> Option<zinder_store::StreamTokenAuthenticator> {
            self.inner.stream_token_authenticator()
        }

        async fn block_header_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
            self.inner.block_header_at(height).await
        }

        async fn block_headers_at(
            &self,
            heights: &[BlockHeight],
        ) -> Result<Vec<Option<BlockHeaderArtifact>>, StorageReadError> {
            self.inner.block_headers_at(heights).await
        }

        async fn block_hashes_in_range(
            &self,
            range: BlockHeightRange,
        ) -> Result<Vec<BlockHash>, StorageReadError> {
            self.inner.block_hashes_in_range(range).await
        }

        async fn block_hash_lookup(
            &self,
            block_hash: BlockHash,
        ) -> Result<BlockHashLookup, StorageReadError> {
            self.inner.block_hash_lookup(block_hash).await
        }

        async fn block_header_by_hash(
            &self,
            block_hash: BlockHash,
        ) -> Result<Option<BlockHeaderArtifact>, StorageReadError> {
            self.inner.block_header_by_hash(block_hash).await
        }

        async fn compact_block_by_hash(
            &self,
            block_hash: BlockHash,
        ) -> Result<Option<CompactBlock>, StorageReadError> {
            self.inner.compact_block_by_hash(block_hash).await
        }

        async fn compact_block_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<CompactBlock>, StorageReadError> {
            self.inner.compact_block_at(height).await
        }

        async fn encoded_compact_block_at(
            &self,
            height: BlockHeight,
            selection: CompactBlockSpliceSelection,
        ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
            self.inner.encoded_compact_block_at(height, selection).await
        }

        async fn encoded_compact_block_by_hash(
            &self,
            block_hash: BlockHash,
            selection: CompactBlockSpliceSelection,
        ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
            self.inner
                .encoded_compact_block_by_hash(block_hash, selection)
                .await
        }

        async fn compact_blocks_in_range(
            &self,
            range: BlockHeightRange,
        ) -> Result<Vec<CompactBlock>, StorageReadError> {
            self.inner.compact_blocks_in_range(range).await
        }

        async fn compact_blocks_in_range_up_to(
            &self,
            range: BlockHeightRange,
            order: HeightOrder,
            max_bytes: usize,
        ) -> Result<Vec<CompactBlock>, StorageReadError> {
            let effective_max_bytes = self.byte_cap_override.unwrap_or(max_bytes);
            let chunk = self
                .inner
                .compact_blocks_in_range_up_to(range, order, effective_max_bytes)
                .await?;
            let heights = chunk.iter().map(|block| block.height().value()).collect();
            self.calls.lock().push(WarmReadCall {
                range,
                order,
                max_bytes,
                heights,
            });
            Ok(chunk)
        }

        async fn encoded_compact_block_range_up_to(
            &self,
            request: EncodedCompactBlockRangeRequest,
            cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        ) -> Result<Option<EncodedCompactBlockRange>, StorageReadError> {
            self.inner
                .encoded_compact_block_range_up_to(request, cancel)
                .await
        }

        async fn block_blob_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<BlockBlobArtifact>, StorageReadError> {
            self.inner.block_blob_at(height).await
        }

        async fn block_blobs_in_range(
            &self,
            range: BlockHeightRange,
        ) -> Result<Vec<Option<BlockBlobArtifact>>, StorageReadError> {
            self.inner.block_blobs_in_range(range).await
        }

        async fn mined_transaction(
            &self,
            transaction_id: TransactionId,
        ) -> Result<Option<IndexedTransaction>, StorageReadError> {
            self.inner.mined_transaction(transaction_id).await
        }

        async fn mined_transaction_without_body(
            &self,
            transaction_id: TransactionId,
        ) -> Result<Option<IndexedTransaction>, StorageReadError> {
            self.inner
                .mined_transaction_without_body(transaction_id)
                .await
        }

        async fn mined_transactions(
            &self,
            transaction_ids: &[TransactionId],
        ) -> Result<Vec<Option<IndexedTransaction>>, StorageReadError> {
            self.inner.mined_transactions(transaction_ids).await
        }

        async fn tree_state_checkpoint_at_or_before(
            &self,
            height: BlockHeight,
        ) -> Result<Option<ServedTreeState>, StorageReadError> {
            self.inner.tree_state_checkpoint_at_or_before(height).await
        }

        async fn stored_tree_state_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<ServedTreeState>, StorageReadError> {
            self.inner.stored_tree_state_at(height).await
        }

        async fn tree_state_lookup(
            &self,
            height: BlockHeight,
            cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        ) -> Result<Option<TreeStateLookup>, StorageReadError> {
            self.inner.tree_state_lookup(height, cancel).await
        }

        async fn replay_tree_state(
            &self,
            replay: TreeStateReplay,
            cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        ) -> Result<Option<TreeStateReplayOutcome>, StorageReadError> {
            self.inner.replay_tree_state(replay, cancel).await
        }

        async fn subtree_roots(
            &self,
            range: SubtreeRootRange,
        ) -> Result<Vec<SubtreeRootArtifact>, StorageReadError> {
            self.inner.subtree_roots(range).await
        }

        async fn transaction_locations(
            &self,
            transaction_ids: &[TransactionId],
        ) -> Result<Vec<Option<TransactionLocation>>, StorageReadError> {
            self.inner.transaction_locations(transaction_ids).await
        }

        async fn block_replay_facts_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<CanonicalBlockFacts>, StorageReadError> {
            self.inner.block_replay_facts_at(height).await
        }

        fn stream_block_replay_facts_at_heights(
            &self,
            heights: Vec<BlockHeight>,
        ) -> CanonicalReplayFactsStream<'_> {
            self.inner.stream_block_replay_facts_at_heights(heights)
        }

        async fn block_spent_outputs_within_budget(
            &self,
            height: BlockHeight,
            max_script_bytes: u64,
        ) -> Result<Option<BlockSpentOutputsWithinBudget>, StorageReadError> {
            self.inner
                .block_spent_outputs_within_budget(height, max_script_bytes)
                .await
        }

        async fn block_spent_output_values_at_heights(
            &self,
            heights: &[BlockHeight],
        ) -> Result<Vec<Option<BlockSpentOutputValues>>, StorageReadError> {
            self.inner
                .block_spent_output_values_at_heights(heights)
                .await
        }

        async fn stored_final_note_commitment_roots_in_range(
            &self,
            range: BlockHeightRange,
            activations: &NetworkUpgradeActivations,
        ) -> Result<Option<Vec<Option<BlockFinalNoteCommitmentRoots>>>, StorageReadError> {
            self.inner
                .stored_final_note_commitment_roots_in_range(range, activations)
                .await
        }

        async fn displaced_block_summary_page(
            &self,
            after: Option<DisplacedBlockCursor>,
            limit: NonZeroU32,
        ) -> Result<DisplacedBlockSummaryPage, StorageReadError> {
            self.inner.displaced_block_summary_page(after, limit).await
        }

        async fn displaced_block_count(&self) -> Result<u64, StorageReadError> {
            self.inner.displaced_block_count().await
        }

        async fn displaced_block_archive_coverage(
            &self,
        ) -> Result<Option<DisplacedBlockArchiveCoverage>, StorageReadError> {
            self.inner.displaced_block_archive_coverage().await
        }

        async fn displaced_block_by_hash(
            &self,
            block_hash: BlockHash,
        ) -> Result<Option<DisplacedBlock>, StorageReadError> {
            self.inner.displaced_block_by_hash(block_hash).await
        }

        async fn search_displaced_final_note_commitment_roots_page(
            &self,
            root: FinalNoteCommitmentRoot,
            after: Option<DisplacedRootCursor>,
            limit: NonZeroU32,
        ) -> Result<DisplacedFinalRootPage, StorageReadError> {
            self.inner
                .search_displaced_final_note_commitment_roots_page(root, after, limit)
                .await
        }

        async fn wallet_chain_event_history(
            &self,
            from_cursor: Option<StreamCursorTokenV1>,
            family: ChainEventStreamFamily,
            max_events: NonZeroU32,
        ) -> Result<Vec<ChainEventEnvelope>, StorageReadError> {
            self.inner
                .wallet_chain_event_history(from_cursor, family, max_events)
                .await
        }

        async fn wallet_chain_event_resume_point(
            &self,
            family: ChainEventStreamFamily,
        ) -> Result<ChainEventsResumePoint, StorageReadError> {
            self.inner.wallet_chain_event_resume_point(family).await
        }

        async fn resolve_wallet_chain_event_stream_start(
            &self,
            start: EventStreamStartPosition,
            requested_family: ChainEventStreamFamily,
        ) -> Result<ChainEventStreamResume, StorageReadError> {
            self.inner
                .resolve_wallet_chain_event_stream_start(start, requested_family)
                .await
        }
    }

    fn slot_with_blocks(
        blocks: u32,
    ) -> eyre::Result<(WalletServingStoreFixture, WalletServingPairSlot)> {
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(blocks);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        Ok((store, WalletServingPairSlot::new(pair)))
    }

    fn recording_slot_with_blocks(
        blocks: u32,
        byte_cap_override: Option<usize>,
    ) -> eyre::Result<(
        WalletServingStoreFixture,
        Arc<RecordingCanonicalReader>,
        WalletServingPairSlot,
    )> {
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(blocks);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, wallet) = store.take_readers()?;
        let recorder = Arc::new(RecordingCanonicalReader::new(
            RocksDbCanonicalReader::new(canonical)?,
            byte_cap_override,
        ));
        let pair = Arc::new(WalletServingReadPair::new(
            recorder.clone(),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        Ok((store, recorder, WalletServingPairSlot::new(pair)))
    }

    fn assert_every_height_visited_once(calls: &[WarmReadCall], expected_floor: u32, tip: u32) {
        let mut visited = Vec::new();
        for call in calls {
            assert_eq!(call.order, HeightOrder::Descending);
            assert_eq!(call.max_bytes, WARM_READ_MAX_BYTES);
            visited.extend_from_slice(&call.heights);
        }
        let unique: BTreeSet<u32> = visited.iter().copied().collect();
        let expected: BTreeSet<u32> = (expected_floor..=tip).collect();
        assert_eq!(
            visited.len(),
            unique.len(),
            "warm-up must not duplicate heights: {visited:?}"
        );
        assert_eq!(unique, expected, "warm-up must visit every height once");
    }

    #[tokio::test]
    async fn the_warm_up_reads_the_most_recent_blocks_once() -> eyre::Result<()> {
        let (_store, slot) = slot_with_blocks(6)?;

        let read = spawn_recent_block_warm(slot, 4, CancellationToken::new())
            .ok_or_else(|| eyre::eyre!("a non-zero count must start the warm-up"))?
            .await?;

        assert_eq!(read, 4);
        Ok(())
    }

    #[tokio::test]
    async fn the_warm_up_reads_multiple_chunks_without_skipping_or_duplicating() -> eyre::Result<()>
    {
        let (_store, recorder, slot) = recording_slot_with_blocks(260, None)?;
        let requested = WARM_READ_MAX_BLOCKS + 50;

        let read = spawn_recent_block_warm(slot, requested, CancellationToken::new())
            .ok_or_else(|| eyre::eyre!("a non-zero count must start the warm-up"))?
            .await?;

        assert_eq!(read, requested);
        let calls = recorder.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(
            calls[0].range,
            BlockHeightRange::inclusive(BlockHeight::new(61), BlockHeight::new(260))
        );
        assert_eq!(
            calls[0].heights.len(),
            usize::try_from(WARM_READ_MAX_BLOCKS)?
        );
        assert_eq!(
            calls[1].range,
            BlockHeightRange::inclusive(BlockHeight::new(11), BlockHeight::new(60))
        );
        assert_eq!(calls[1].heights.len(), 50);
        assert_every_height_visited_once(&calls, 11, 260);
        Ok(())
    }

    #[tokio::test]
    async fn the_warm_up_resumes_from_a_byte_capped_partial_chunk_without_skipping_or_duplicating()
    -> eyre::Result<()> {
        // Cap each underlying read to 1 byte so RocksDB returns one block per
        // chunk (a partial chunk below WARM_READ_MAX_BYTES) and the loop must
        // step downward one block at a time.
        let (_store, recorder, slot) = recording_slot_with_blocks(10, Some(1))?;

        let read = spawn_recent_block_warm(slot, 8, CancellationToken::new())
            .ok_or_else(|| eyre::eyre!("a non-zero count must start the warm-up"))?
            .await?;

        assert_eq!(read, 8);
        let calls = recorder.calls();
        assert_eq!(calls.len(), 8);
        assert_eq!(
            calls[0].range,
            BlockHeightRange::inclusive(BlockHeight::new(3), BlockHeight::new(10))
        );
        assert_eq!(calls[0].heights, vec![10]);
        assert_eq!(
            calls[7].range,
            BlockHeightRange::inclusive(BlockHeight::new(3), BlockHeight::new(3))
        );
        assert_eq!(calls[7].heights, vec![3]);
        assert_every_height_visited_once(&calls, 3, 10);
        Ok(())
    }

    #[tokio::test]
    async fn the_warm_up_reads_every_retained_block_when_asked_for_more() -> eyre::Result<()> {
        let (_store, slot) = slot_with_blocks(3)?;
        let pair = slot.capture_ephemeral();
        let retained = pair.canonical_fence().visible_tip().height.value() + 1
            - pair
                .canonical()
                .history_bounds()
                .first_available_height()
                .value();
        drop(pair);

        let read = spawn_recent_block_warm(slot, 500, CancellationToken::new())
            .ok_or_else(|| eyre::eyre!("a non-zero count must start the warm-up"))?
            .await?;

        assert_eq!(read, retained);
        Ok(())
    }

    #[tokio::test]
    async fn a_cancelled_warm_up_reads_nothing() -> eyre::Result<()> {
        let (_store, slot) = slot_with_blocks(4)?;
        let cancel = CancellationToken::new();
        cancel.cancel();

        let read = spawn_recent_block_warm(slot, 4, cancel)
            .ok_or_else(|| eyre::eyre!("a non-zero count must start the warm-up"))?
            .await?;

        assert_eq!(read, 0);
        Ok(())
    }

    #[test]
    fn the_warm_up_never_reads_below_the_retained_history() {
        // A checkpointed reader retaining 951..=1000 warms those 50 blocks.
        assert_eq!(warm_floor(1_000, 200, 951), 951);
        assert_eq!(warm_floor(1_000, 20, 951), 981);
        assert_eq!(warm_floor(10, 500, 0), 0);
    }

    #[test]
    fn a_zero_count_reads_nothing() -> eyre::Result<()> {
        let (_store, slot) = slot_with_blocks(2)?;

        assert!(spawn_recent_block_warm(slot, 0, CancellationToken::new()).is_none());
        Ok(())
    }
}
