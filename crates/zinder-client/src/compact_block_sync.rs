//! Resumable ascending compact-block reads for native wallet consumers.

use futures_util::{StreamExt as _, stream};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, BlockSelector, ChainEpoch, CompactBlockArtifact,
};

use crate::{ChainIndex, IndexStream, IndexerError, RemoteChainIndex, RetryPolicy};

/// Durable position of an ascending compact-block sync.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompactBlockSyncCheckpoint {
    /// Last compact block applied by the wallet.
    pub block: BlockId,
    /// Settlement cutoff of the range epoch. This can be above the last
    /// applied block when part of the settled range is still unread.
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
    /// end or the selected epoch's visible tip, whichever is lower. If the target is
    /// still ahead, the stream ends with
    /// [`IndexerError::CompactBlockSyncTargetNotVisible`].
    ///
    /// The client selects wide or bounded requests and refreshes expired pins.
    /// When a range ends with [`IndexerError::CompactRangeTailChanged`], the
    /// client keeps progress through the reported final block. If the last
    /// applied block is above that boundary, the stream ends with
    /// [`IndexerError::CompactBlockSyncRewindRequired`] before yielding more
    /// blocks. On reconnect, the client verifies the saved block against the
    /// refreshed epoch. A displaced block also requires a rewind. Discard
    /// blocks and derived state above the rewind point, then resume from a
    /// checkpoint at that block. Start the resume range at or before the
    /// following height.
    ///
    /// An inverted range yields an empty stream without an RPC. A checkpoint
    /// at or beyond the range end is still checked. A clean end confirms the
    /// range for the epoch that served it. The next sync verifies the saved
    /// checkpoint again. After an interruption or terminal error, pass the
    /// last durably applied checkpoint to a new stream. RPCs start when the
    /// stream is polled.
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
        let next = blocks
            .next()
            .await
            .transpose()
            .map_err(|error| range_interrupted(error, self.checkpoint, *epoch))?;
        let Some(block) = next else {
            check_target(self.range.end, epoch.visible_tip_height)?;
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
        let checkpoint = CompactBlockSyncCheckpoint {
            block: block_id,
            settled_tip: settled_tip(*epoch),
        };
        self.checkpoint = Some(checkpoint);
        Ok(Some(SyncedCompactBlock {
            block,
            checkpoint,
            chain_epoch: *epoch,
        }))
    }

    async fn open_range(&mut self) -> Result<(), IndexerError> {
        let start = self
            .checkpoint
            .map_or(Some(self.range.start), |checkpoint| {
                checkpoint.block.height.next()
            });
        if start.is_some_and(|height| height < self.range.start) {
            return Err(IndexerError::invalid_request(
                "compact-block sync checkpoint must cover the range's preceding height",
            ));
        }

        let epoch = self.index.current_epoch().await?;
        if let Some(checkpoint) = self.checkpoint {
            Self::verify_checkpoint(&self.index, checkpoint, epoch).await?;
        }

        let end = self.range.end.min(epoch.visible_tip_height);
        if let Some(start) = start.filter(|start| *start <= end) {
            let range = BlockHeightRange::inclusive(start, end);
            let blocks = self
                .index
                .compact_blocks_in_range(range, Some(epoch.id))
                .await
                .map_err(|error| range_interrupted(error, self.checkpoint, epoch))?;
            self.active = Some((epoch, blocks));
        } else {
            check_target(self.range.end, epoch.visible_tip_height)?;
        }
        Ok(())
    }

    async fn verify_checkpoint(
        index: &RemoteChainIndex,
        checkpoint: CompactBlockSyncCheckpoint,
        epoch: ChainEpoch,
    ) -> Result<(), IndexerError> {
        let applied = checkpoint.block;
        let anchor = checkpoint.settled_tip;
        let applied_is_canonical = Self::is_canonical(index, applied, epoch).await?;
        let basis_changed =
            epoch.settled_tip_height <= anchor.height && settled_tip(epoch) != anchor;
        if applied_is_canonical && !basis_changed {
            return Ok(());
        }

        let has_earlier_anchor = anchor.height < applied.height;
        let anchor_is_canonical = if anchor == applied {
            applied_is_canonical
        } else {
            (basis_changed || has_earlier_anchor)
                && Self::is_canonical(index, anchor, epoch).await?
        };
        if applied_is_canonical && anchor_is_canonical {
            return Ok(());
        }
        Err(checkpoint
            .rewind_required((has_earlier_anchor && anchor_is_canonical).then_some(anchor)))
    }

    async fn is_canonical(
        index: &RemoteChainIndex,
        block: BlockId,
        epoch: ChainEpoch,
    ) -> Result<bool, IndexerError> {
        if block.height >= epoch.visible_tip_height {
            return Ok(block == BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash));
        }
        if block.height == epoch.settled_tip_height {
            return Ok(block == settled_tip(epoch));
        }
        let canonical = index
            .block_id_by_selector(BlockSelector::from_height(block.height), Some(epoch.id))
            .await?;
        Ok(canonical == block)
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

fn range_interrupted(
    error: IndexerError,
    checkpoint: Option<CompactBlockSyncCheckpoint>,
    epoch: ChainEpoch,
) -> IndexerError {
    let IndexerError::CompactRangeTailChanged { final_block } = error else {
        return error;
    };
    // The selected epoch also binds the rewind point if the error arrives
    // before a range header.
    if final_block != settled_tip(epoch) {
        return IndexerError::malformed(
            "error_info.metadata.final_block",
            "final block differs from the selected epoch's settled tip",
        );
    }
    if let Some(checkpoint) = checkpoint
        && checkpoint.block.height > final_block.height
    {
        return checkpoint.rewind_required(Some(final_block));
    }
    error
}

fn check_target(target: BlockHeight, visible_tip: BlockHeight) -> Result<(), IndexerError> {
    if visible_tip < target {
        return Err(IndexerError::CompactBlockSyncTargetNotVisible {
            target,
            visible_tip,
        });
    }
    Ok(())
}
