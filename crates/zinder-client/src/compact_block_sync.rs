//! Resumable ascending compact-block reads for native wallet consumers.

use std::cmp::Ordering;

use futures_util::{StreamExt as _, stream};
use zinder_core::{BlockHeightRange, BlockId, BlockSelector, ChainEpoch, CompactBlockArtifact};

use crate::{ChainIndex, IndexStream, IndexerError, RemoteChainIndex, RetryPolicy};

/// Durable position of an ascending compact-block sync.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompactBlockSyncCheckpoint {
    /// Last compact block applied by the wallet.
    pub block: BlockId,
    /// Final block to keep after an interruption. This is the range epoch's
    /// settled tip or, if the wallet has applied fewer blocks, `block`.
    pub settled_tip: BlockId,
}

/// Compact block and resume position delivered together by a range sync.
#[derive(Debug)]
pub struct SyncedCompactBlock {
    /// The next compact block to apply.
    pub block: CompactBlockArtifact,
    /// Resume position to persist atomically with the applied block.
    pub checkpoint: CompactBlockSyncCheckpoint,
    /// Canonical epoch from which this block was read.
    pub chain_epoch: ChainEpoch,
}

impl RemoteChainIndex {
    /// Streams compact blocks in ascending order, resuming after a saved checkpoint.
    ///
    /// Pass the original inclusive range and the last checkpoint committed with
    /// wallet state. The checkpoint may also immediately precede the range.
    /// The stream begins at the first unread height and reads up to the range
    /// end or the current visible tip, whichever is lower.
    ///
    /// The client selects wide or bounded requests and refreshes expired pins.
    /// When a range ends with [`IndexerError::CompactRangeTailChanged`], the
    /// client keeps progress through the reported final block. If the last
    /// applied block is above that boundary, the stream ends with
    /// [`IndexerError::CompactBlockSyncRewindRequired`] before yielding more
    /// blocks. Reusing a saved checkpoint above its settled tip also requires
    /// a rewind. In either case, discard blocks and derived state above the
    /// rewind point, then resume from a checkpoint at that block. Start the
    /// resume range at or before the following height.
    ///
    /// An inverted range yields an empty stream without an RPC. A checkpoint
    /// at or beyond the range end is still checked before completion. RPCs
    /// start when the stream is polled. After an interruption or terminal
    /// error, pass the last durably applied checkpoint to a new stream.
    ///
    /// Use [`crate::ChainSnapshot`] when a set of reads must remain on one epoch.
    /// Sync can advance to a new epoch while preserving the verified prefix.
    pub fn sync_compact_blocks(
        &self,
        range: BlockHeightRange,
        checkpoint: Option<CompactBlockSyncCheckpoint>,
    ) -> IndexStream<SyncedCompactBlock> {
        if range.start > range.end {
            return Box::pin(stream::empty());
        }
        let sync = CompactBlockSync {
            index: self.clone(),
            range,
            checkpoint,
            active: None,
        };
        Box::pin(stream::try_unfold(sync, |mut sync| async move {
            Ok(sync.next_block().await?.map(|block| (block, sync)))
        }))
    }
}

struct CompactBlockSync {
    index: RemoteChainIndex,
    range: BlockHeightRange,
    checkpoint: Option<CompactBlockSyncCheckpoint>,
    active: Option<(ChainEpoch, IndexStream<CompactBlockArtifact>)>,
}

/// Additional refreshes permitted without delivering another block.
const MAX_EPOCH_REFRESHES: u8 = 3;

impl CompactBlockSync {
    async fn next_block(&mut self) -> Result<Option<SyncedCompactBlock>, IndexerError> {
        for _ in 0..MAX_EPOCH_REFRESHES {
            match self.read_block().await {
                Err(error) if error.retry_policy() == RetryPolicy::RefreshChainEpoch => {
                    self.active = None;
                }
                outcome => return outcome,
            }
        }
        self.read_block().await
    }

    async fn read_block(&mut self) -> Result<Option<SyncedCompactBlock>, IndexerError> {
        if self.active.is_none() {
            self.open_range().await?;
        }
        let Some((epoch, blocks)) = &mut self.active else {
            return Ok(None);
        };
        let next = blocks.next().await;
        if let Some(Err(IndexerError::CompactRangeTailChanged { final_block })) = &next {
            // An error can arrive before a range header. The selected epoch
            // also binds the rewind point in that case.
            if *final_block != settled_tip(*epoch) {
                return Err(IndexerError::malformed(
                    "error_info.metadata.final_block",
                    "final block differs from the selected epoch's settled tip",
                ));
            }
            if let Some(checkpoint) = self.checkpoint
                && checkpoint.block.height > final_block.height
            {
                return Err(checkpoint.rewind_required(Some(*final_block)));
            }
        }
        let Some(block) = next.transpose()? else {
            return Ok(None);
        };
        if self
            .checkpoint
            .is_some_and(|checkpoint| block.previous_block_hash() != checkpoint.block.hash)
        {
            return Err(IndexerError::malformed(
                "compact_block.previous_block_hash",
                "block does not extend the verified compact-block sync position",
            ));
        }
        let block_id = BlockId::new(block.height(), block.block_hash());
        let settled_tip = if block.height() <= epoch.settled_tip_height {
            block_id
        } else {
            settled_tip(*epoch)
        };
        let checkpoint = CompactBlockSyncCheckpoint {
            block: block_id,
            settled_tip,
        };
        self.checkpoint = Some(checkpoint);
        Ok(Some(SyncedCompactBlock {
            block,
            checkpoint,
            chain_epoch: *epoch,
        }))
    }

    async fn open_range(&mut self) -> Result<(), IndexerError> {
        let mut start = Some(self.range.start);
        if let Some(checkpoint) = self.checkpoint {
            start = checkpoint.block.height.next();
            if (checkpoint.settled_tip.height >= checkpoint.block.height
                && checkpoint.settled_tip != checkpoint.block)
                || start.is_some_and(|height| height < self.range.start)
            {
                return Err(IndexerError::invalid_request(
                    "compact-block sync checkpoint must cover the range's preceding height and contain an earlier or equal settled block",
                ));
            }
        }

        let epoch = self.index.current_epoch().await?;
        if let Some(checkpoint) = self.checkpoint {
            let final_is_canonical =
                Self::is_final(&self.index, checkpoint.settled_tip, epoch).await?;
            if !final_is_canonical || checkpoint.block != checkpoint.settled_tip {
                return Err(checkpoint
                    .rewind_required(final_is_canonical.then_some(checkpoint.settled_tip)));
            }
        }

        let end = self.range.end.min(epoch.visible_tip_height);
        if let Some(start) = start.filter(|start| *start <= end) {
            let range = BlockHeightRange::inclusive(start, end);
            let blocks = self
                .index
                .compact_blocks_in_range(range, Some(epoch.id))
                .await?;
            self.active = Some((epoch, blocks));
        }
        Ok(())
    }

    async fn is_final(
        index: &RemoteChainIndex,
        block: BlockId,
        epoch: ChainEpoch,
    ) -> Result<bool, IndexerError> {
        match block.height.cmp(&epoch.settled_tip_height) {
            Ordering::Greater => Ok(false),
            Ordering::Equal => Ok(block == settled_tip(epoch)),
            Ordering::Less => {
                let canonical = index
                    .block_id_by_selector(BlockSelector::from_height(block.height), Some(epoch.id))
                    .await?;
                Ok(canonical == block)
            }
        }
    }
}

impl CompactBlockSyncCheckpoint {
    const fn rewind_required(self, rewind_to: Option<BlockId>) -> IndexerError {
        IndexerError::CompactBlockSyncRewindRequired {
            last_applied: self.block,
            rewind_to,
        }
    }
}

const fn settled_tip(epoch: ChainEpoch) -> BlockId {
    BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash)
}
