//! Resumable ascending compact-block reads for native wallet consumers.

use futures_util::{StreamExt as _, stream};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, BlockSelector, ChainEpoch, CompactBlockArtifact,
};

use crate::{
    ChainIndex, CompactBlockSyncCheckpoint, IndexStream, IndexerError, RemoteChainIndex,
    RetryPolicy, remote::settled_tip_error, retry::ReadBackoff,
};

/// Compact block and resume position delivered together by a range sync.
#[derive(Debug)]
pub struct SyncedCompactBlock {
    /// The next compact block to apply.
    pub block: CompactBlockArtifact,
    /// Resume position to persist atomically with the applied block.
    pub checkpoint: CompactBlockSyncCheckpoint,
    /// Opening epoch that binds the range. A wide stream may serve settled
    /// blocks from later epochs. Use [`crate::ChainSnapshot`] to pair reads
    /// that must share one epoch.
    pub chain_epoch: ChainEpoch,
}

impl RemoteChainIndex {
    /// Streams compact blocks in ascending order, resuming after a saved checkpoint.
    ///
    /// Pass the original inclusive range and the last checkpoint committed
    /// with wallet state. It may immediately precede the range. The SDK starts
    /// at the first unread height and verifies the saved block before keeping
    /// progress, even after a clean stream end. On pin expiry or a tail change,
    /// it refreshes the epoch and verifies the checkpoint again. If a retryable
    /// server or transport interruption follows the header, the SDK uses the
    /// opening cutoff. It asks for a rewind if this range delivered applied
    /// blocks above the cutoff. Otherwise it verifies the saved block on a
    /// refreshed epoch and continues. An interruption the SDK cannot retry
    /// returns [`IndexerError::CompactRangeInterrupted`] with its cutoff and cause.
    ///
    /// A [`IndexerError::MalformedResponse`], [`IndexerError::NetworkMismatch`],
    /// or range interruption without a trusted cutoff leaves the partial
    /// response untrusted. Restore the checkpoint from before the sync and
    /// discard the wallet changes applied by that attempt, even below the
    /// opening epoch's settled tip.
    ///
    /// Apply each block and persist its checkpoint in one wallet transaction.
    /// Reopening from an older checkpoint can redeliver a block. If you apply
    /// outside that transaction, make application idempotent by block identity.
    /// On [`IndexerError::CompactBlockSyncRewindRequired`], roll back blocks and
    /// derived state above the returned checkpoint and save it in the same
    /// transaction. If it is absent, restore trusted state preceding the range
    /// and resume with no checkpoint. Pass the same range on resume.
    ///
    /// [`IndexerError::CompactBlockSyncTargetNotVisible`] leaves saved progress
    /// pending until a reader reaches the required height. If the reader
    /// cannot honor already applied settlement, the stream returns
    /// [`IndexerError::CompactBlockSyncBasisChanged`]. Keep the wallet's saved
    /// state and reconnect to a reader that honors that settlement.
    ///
    /// An inverted range yields an empty stream. RPCs start when the stream is
    /// polled. Use [`crate::ChainSnapshot`] for reads that must share one epoch.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use tokio_stream::StreamExt as _;
    /// use zinder_client::{
    ///     BlockHeightRange, CompactBlockSyncCheckpoint, IndexerError, RemoteChainIndex,
    ///     SyncedCompactBlock,
    /// };
    ///
    /// async fn sync_range<E: From<IndexerError>>(
    ///     index: &RemoteChainIndex,
    ///     range: BlockHeightRange,
    ///     mut saved: Option<CompactBlockSyncCheckpoint>,
    ///     mut apply_and_save: impl AsyncFnMut(SyncedCompactBlock) -> Result<(), E>,
    ///     mut rewind_and_save: impl AsyncFnMut(Option<CompactBlockSyncCheckpoint>) -> Result<(), E>,
    /// ) -> Result<(), E> {
    ///     'resume: loop {
    ///         let starting_checkpoint = saved;
    ///         let mut blocks = index.sync_compact_blocks(range, saved);
    ///         while let Some(block) = blocks.next().await {
    ///             match block {
    ///                 Ok(block) => apply_and_save(block).await?,
    ///                 Err(IndexerError::CompactBlockSyncRewindRequired { rewind_to, .. }) => {
    ///                     saved = rewind_to.map(|checkpoint| *checkpoint);
    ///                     rewind_and_save(saved).await?;
    ///                     continue 'resume;
    ///                 }
    ///                 Err(error) => {
    ///                     let untrusted = match &error {
    ///                         IndexerError::MalformedResponse { .. }
    ///                         | IndexerError::NetworkMismatch { .. } => true,
    ///                         IndexerError::CompactRangeInterrupted { .. } => {
    ///                             error.compact_range_settled_tip().is_none()
    ///                         }
    ///                         _ => false,
    ///                     };
    ///                     if untrusted {
    ///                         rewind_and_save(starting_checkpoint).await?;
    ///                     }
    ///                     return Err(error.into());
    ///                 }
    ///             }
    ///         }
    ///         return Ok(());
    ///     }
    /// }
    /// ```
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
    active: Option<ActiveCompactRange>,
}

struct ActiveCompactRange {
    epoch: ChainEpoch,
    blocks: IndexStream<CompactBlockArtifact>,
    delivered: bool,
}

/// Additional refreshes permitted without delivering another block.
const MAX_EPOCH_REFRESHES: u8 = 3;

impl CompactBlockSync {
    async fn next_block(&mut self) -> Result<Option<SyncedCompactBlock>, IndexerError> {
        let mut refreshes = 0;
        let mut backoff = ReadBackoff::new();
        loop {
            let outcome = self.read_block().await;
            let Err(error) = outcome else {
                return outcome;
            };
            if let IndexerError::CompactRangeInterrupted { cause, .. } = &error {
                let Some(cutoff) = error.compact_range_settled_tip() else {
                    return Err(error);
                };
                let policy = cause.retry_policy();
                if !matches!(
                    policy,
                    RetryPolicy::RetryWithBackoff | RetryPolicy::RefreshChainEpoch
                ) {
                    return Err(error);
                }
                let rewind = if self.active.as_ref().is_some_and(|range| range.delivered)
                    && let Some(checkpoint) = self.checkpoint
                    && checkpoint.block.height > cutoff.height
                {
                    Some(self.rewind_to_cutoff(checkpoint.block, cutoff))
                } else {
                    None
                };
                if policy == RetryPolicy::RetryWithBackoff
                    && (rewind.is_some() || refreshes < MAX_EPOCH_REFRESHES)
                {
                    tokio::time::sleep(backoff.next_delay()).await;
                }
                if let Some(rewind) = rewind {
                    return Err(rewind);
                }
            } else if error.retry_policy() != RetryPolicy::RefreshChainEpoch {
                return Err(error);
            }
            if refreshes == MAX_EPOCH_REFRESHES {
                return Err(error);
            }
            refreshes += 1;
            self.active = None;
        }
    }

    async fn read_block(&mut self) -> Result<Option<SyncedCompactBlock>, IndexerError> {
        if self.active.is_none() {
            self.open_range().await?;
        }
        let Some(active) = &mut self.active else {
            return Ok(None);
        };
        let epoch = active.epoch;
        let next = active
            .blocks
            .next()
            .await
            .transpose()
            .map_err(|error| range_error(error, epoch))?;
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
        let checkpoint =
            CompactBlockSyncCheckpoint {
                range_start: self.range.start,
                block: block_id,
                settled_tip: settled_tip(epoch),
                previous_block: block.height().value().checked_sub(1).map(|height| {
                    BlockId::new(BlockHeight::new(height), block.previous_block_hash())
                }),
            };
        self.checkpoint = Some(checkpoint);
        active.delivered = true;
        Ok(Some(SyncedCompactBlock {
            block,
            checkpoint,
            chain_epoch: epoch,
        }))
    }

    async fn open_range(&mut self) -> Result<(), IndexerError> {
        if self
            .checkpoint
            .is_some_and(|checkpoint| self.range.start < checkpoint.range_start)
        {
            return Err(IndexerError::invalid_request(
                "compact-block sync range begins before the saved start height",
            ));
        }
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
            Self::verify_checkpoint(&self.index, self.range.start, checkpoint, epoch).await?;
        }

        let end = self.range.end.min(epoch.visible_tip_height);
        if let Some(start) = start.filter(|start| *start <= end) {
            let range = BlockHeightRange::inclusive(start, end);
            let blocks = self
                .index
                .compact_blocks_in_range(range, Some(epoch.id))
                .await
                .map_err(|error| range_error(error, epoch))?;
            self.active = Some(ActiveCompactRange {
                epoch,
                blocks,
                delivered: false,
            });
        } else {
            check_target(self.range.end, epoch.visible_tip_height)?;
        }
        Ok(())
    }

    fn rewind_to_cutoff(&self, last_applied: BlockId, cutoff: BlockId) -> IndexerError {
        let checkpoint = CompactBlockSyncCheckpoint {
            range_start: self.range.start,
            block: cutoff,
            settled_tip: cutoff,
            previous_block: None,
        };
        IndexerError::CompactBlockSyncRewindRequired {
            last_applied,
            rewind_to: (cutoff.height >= self.range.start).then(|| Box::new(checkpoint)),
        }
    }

    async fn verify_checkpoint(
        index: &RemoteChainIndex,
        first: BlockHeight,
        checkpoint: CompactBlockSyncCheckpoint,
        epoch: ChainEpoch,
    ) -> Result<(), IndexerError> {
        let applied = checkpoint.block;
        check_target(applied.height, epoch.visible_tip_height)?;

        let protected = if checkpoint.settled_tip.height <= applied.height {
            checkpoint.settled_tip
        } else {
            applied
        };
        let observed = settled_tip(epoch);
        let basis_changed = || IndexerError::CompactBlockSyncBasisChanged {
            protected,
            observed,
        };
        let applied_is_canonical = Self::is_canonical(index, applied, epoch).await?;
        if observed.height < protected.height
            || (observed.height == protected.height && observed != protected)
        {
            return Err(basis_changed());
        }
        if applied_is_canonical {
            return Ok(());
        }
        if protected == applied || !Self::is_canonical(index, protected, epoch).await? {
            return Err(basis_changed());
        }

        let rewind = if let Some(previous) = checkpoint.previous_block
            && previous.height.next() == Some(applied.height)
            && previous.height >= first
            && previous.height >= protected.height
            && (previous == protected || Self::is_canonical(index, previous, epoch).await?)
        {
            Some(previous)
        } else {
            (protected.height >= first).then_some(protected)
        };
        Err(IndexerError::CompactBlockSyncRewindRequired {
            last_applied: applied,
            rewind_to: rewind.map(|block| {
                Box::new(CompactBlockSyncCheckpoint {
                    range_start: first,
                    block,
                    settled_tip: observed,
                    previous_block: None,
                })
            }),
        })
    }

    async fn is_canonical(
        index: &RemoteChainIndex,
        block: BlockId,
        epoch: ChainEpoch,
    ) -> Result<bool, IndexerError> {
        if block.height == epoch.visible_tip_height {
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

const fn settled_tip(epoch: ChainEpoch) -> BlockId {
    BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash)
}

fn range_error(error: IndexerError, epoch: ChainEpoch) -> IndexerError {
    if error.compact_range_settled_tip().is_some() {
        return settled_tip_error(error, settled_tip(epoch));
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
