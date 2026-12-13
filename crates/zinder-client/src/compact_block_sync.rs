//! Resumable ascending compact-block reads for native wallet consumers.

use futures_util::{StreamExt as _, stream};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, BlockSelector, ChainEpoch, CompactBlockArtifact,
};

use crate::{
    Capability, ChainIndex, CompactBlockSyncCheckpoint, CompactRangeQuery, IndexStream,
    IndexerError, RemoteChainIndex, RetryPolicy,
    remote::{AdmittedChannel, CompactRangeFailure, CompactRangeStream, compact_range_needs_wide},
    retry::ReadBackoff,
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
    /// Keep the original start height and pass the last checkpoint committed
    /// with wallet state. The end height may advance as the chain grows. The
    /// SDK verifies the saved block before keeping progress, even after a
    /// clean stream end. On pin expiry or a retryable interruption with a
    /// trusted opening cutoff, it refreshes the epoch and verifies the last
    /// applied hash. Canonical blocks are kept. If the SDK exhausts its
    /// refresh attempts, follow the returned error's retry policy and resume
    /// with the last saved checkpoint. Every reopen verifies it again.
    ///
    /// On [`IndexerError::CompactBlockSyncRangeInvalid`], roll back to the
    /// checkpoint at the start of the offending call and surface the cause.
    /// The rollback removes that call's effects, even below settlement. If
    /// the checkpoint is absent, restore the state from before the range.
    /// Earlier completed calls keep their progress.
    ///
    /// Apply each block and persist the checkpoint's
    /// [`CompactBlockSyncCheckpoint::to_bytes`] token in one wallet
    /// transaction. If wallet changes outlive a crash before their checkpoint
    /// does, restore the state at the durable checkpoint before resuming.
    /// The same height may be delivered again with a different hash. A
    /// checkpoint from another network or range start is rejected with
    /// [`IndexerError::InvalidRequest`] before any read.
    ///
    /// On [`IndexerError::CompactBlockSyncRewindRequired`], roll back blocks
    /// and derived state above the returned checkpoint and save it in the
    /// same transaction. Resume with that checkpoint and the original start.
    /// The returned checkpoint is the highest recorded locator block still on
    /// the refreshed chain, which can sit below the fork point, or the settled
    /// anchor or the block before the range when no recorded block above them
    /// survives. If the checkpoint is absent, find a trusted starting state
    /// before opening another range.
    ///
    /// When a call ends, the SDK checks its last block against that call's
    /// epoch, because no later block of the call links to it. A last block
    /// from another fork ends the stream with
    /// [`IndexerError::CompactBlockSyncRewindRequired`] naming that block.
    /// The returned checkpoint keeps the call's earlier blocks that are still
    /// on the chain, even below settlement. Poll the stream until it ends, so
    /// this check runs before the next sync.
    ///
    /// [`IndexerError::CompactBlockSyncTargetNotVisible`] and
    /// [`IndexerError::CompactBlockSyncSettlementPending`] leave progress saved.
    /// Retry with backoff when the reader is behind. If the applied
    /// settlement block is missing from the reader's chain, the stream
    /// returns [`IndexerError::CompactBlockSyncBasisChanged`]. Preserve the
    /// saved state and surface the error to the operator.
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
    ///     let mut retried_rewind = false;
    ///     'resume: loop {
    ///         let mut blocks = index.sync_compact_blocks(range, saved.clone());
    ///         while let Some(block) = blocks.next().await {
    ///             match block {
    ///                 Ok(block) => apply_and_save(block).await?,
    ///                 Err(error) => {
    ///                     match &error {
    ///                         IndexerError::CompactBlockSyncRewindRequired {
    ///                             rewind_to: Some(checkpoint), ..
    ///                         } => {
    ///                             saved = Some(checkpoint.as_ref().clone());
    ///                             rewind_and_save(saved.clone()).await?;
    ///                             if !retried_rewind {
    ///                                 retried_rewind = true;
    ///                                 continue 'resume;
    ///                             }
    ///                         }
    ///                         IndexerError::CompactBlockSyncRangeInvalid { rewind_to, .. } => {
    ///                             rewind_and_save(rewind_to.as_deref().cloned()).await?;
    ///                         }
    ///                         _ => {}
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
            pin: None,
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
    pin: Option<PinnedCompactRange>,
    active: Option<ActiveCompactCall>,
}

struct PinnedCompactRange {
    epoch: ChainEpoch,
    wide_admission: Option<AdmittedChannel>,
}

struct ActiveCompactCall {
    opened_from: Option<CompactBlockSyncCheckpoint>,
    blocks: CompactRangeStream<(BlockId, CompactBlockArtifact)>,
}

/// Additional refreshes permitted without delivering another block.
const MAX_EPOCH_REFRESHES: u8 = 3;

impl CompactBlockSync {
    async fn next_block(&mut self) -> Result<Option<SyncedCompactBlock>, IndexerError> {
        let mut backoff = ReadBackoff::new();
        let mut refreshes = 0;
        loop {
            let outcome = self.read_block().await;
            let failure = match outcome {
                Ok(block) => return Ok(block),
                Err(failure) => failure,
            };
            let CompactRangeFailure { error, retry } = failure;
            let backoff_required =
                if let IndexerError::CompactRangeInterrupted { cause, .. } = &error {
                    let policy = cause.retry_policy();
                    if error.compact_range_settled_tip().is_none()
                        || !matches!(
                            policy,
                            RetryPolicy::RetryWithBackoff | RetryPolicy::RefreshChainEpoch
                        )
                    {
                        return Err(error);
                    }
                    policy == RetryPolicy::RetryWithBackoff
                } else {
                    if error.retry_policy() != RetryPolicy::RefreshChainEpoch {
                        return Err(error);
                    }
                    false
                };
            if refreshes == MAX_EPOCH_REFRESHES {
                return Err(error);
            }
            let Some(delay) = backoff.delay(retry, backoff_required) else {
                return Err(error);
            };
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            refreshes += 1;
            self.active = None;
            self.pin = None;
        }
    }

    async fn read_block(&mut self) -> Result<Option<SyncedCompactBlock>, CompactRangeFailure> {
        loop {
            let pin = match &mut self.pin {
                Some(pin) => pin,
                None => self.pin.insert(
                    Self::pin_range(&self.index, self.range, self.checkpoint.as_ref()).await?,
                ),
            };
            let epoch = pin.epoch;
            if self.active.is_none() {
                self.active =
                    Self::open_call(&self.index, self.range, self.checkpoint.as_ref(), pin).await?;
            }
            let Some(active) = &mut self.active else {
                check_target(self.range.end, epoch.visible_tip_height)?;
                return Ok(None);
            };
            let next = active.blocks.next().await.transpose().and_then(|block| {
                if let Some((_, block)) = &block
                    && self
                        .checkpoint
                        .as_ref()
                        .is_some_and(|saved| block.previous_block_hash() != saved.block().hash)
                {
                    return Err(IndexerError::malformed(
                        "compact_block.previous_block_hash",
                        "block does not extend the verified compact-block sync position",
                    )
                    .into());
                }
                Ok(block)
            });
            let Some((header_settled_tip, block)) = next.map_err(|failure| {
                failure.map_error(|error| call_error(error, pin, active.opened_from.as_ref()))
            })?
            else {
                let opened_from = self.active.take().and_then(|call| call.opened_from);
                Self::verify_call_end(&self.index, self.checkpoint.as_ref(), opened_from, epoch)
                    .await?;
                continue;
            };
            let checkpoint = self.delivered_checkpoint(
                &block,
                lowest_settled_tip(settled_tip(epoch), header_settled_tip),
            );
            self.checkpoint = Some(checkpoint.clone());
            return Ok(Some(SyncedCompactBlock {
                block,
                checkpoint,
                chain_epoch: epoch,
            }));
        }
    }

    /// Verifies the last block a cleanly ended call delivered against the
    /// call's pinned epoch.
    ///
    /// Each block extends the one before it, so a canonical last block
    /// vouches for the whole call. A last block from another fork has no
    /// later block in the call to catch it, so the call that delivered it
    /// takes the blame here: the wallet rolls back to the highest delivered
    /// block still on the chain and keeps the call's earlier blocks.
    async fn verify_call_end(
        index: &RemoteChainIndex,
        delivered: Option<&CompactBlockSyncCheckpoint>,
        opened_from: Option<CompactBlockSyncCheckpoint>,
        epoch: ChainEpoch,
    ) -> Result<(), IndexerError> {
        let opened_at = opened_from.map(|checkpoint| checkpoint.block());
        let Some(delivered) = delivered else {
            return Ok(());
        };
        let applied = delivered.block();
        if opened_at == Some(applied) || Self::is_canonical(index, applied, epoch).await? {
            return Ok(());
        }
        let rewind = Self::verified_rewind(index, delivered, epoch, opened_at).await?;
        Err(IndexerError::CompactBlockSyncRewindRequired {
            last_applied: applied,
            rewind_to: rewind
                .map(|block| Box::new(delivered.rewound_to(block, delivered.settled_tip()))),
        })
    }

    fn delivered_checkpoint(
        &self,
        block: &CompactBlockArtifact,
        settled_tip: BlockId,
    ) -> CompactBlockSyncCheckpoint {
        let parent = block
            .height()
            .value()
            .checked_sub(1)
            .map(|height| BlockId::new(BlockHeight::new(height), block.previous_block_hash()));
        let applied = BlockId::new(block.height(), block.block_hash());
        self.checkpoint.as_ref().map_or_else(
            || {
                CompactBlockSyncCheckpoint::first(
                    self.index.expected_network(),
                    self.range.start,
                    applied,
                    parent,
                    settled_tip,
                )
            },
            |saved| saved.advanced(applied, parent, settled_tip),
        )
    }

    async fn pin_range(
        index: &RemoteChainIndex,
        range: BlockHeightRange,
        checkpoint: Option<&CompactBlockSyncCheckpoint>,
    ) -> Result<PinnedCompactRange, IndexerError> {
        if let Some(checkpoint) = checkpoint {
            if checkpoint.network() != index.expected_network() {
                return Err(IndexerError::invalid_request(format!(
                    "compact-block sync checkpoint belongs to {:?}, not {:?}",
                    checkpoint.network(),
                    index.expected_network()
                )));
            }
            if range.start != checkpoint.range_start()
                || range.start.value().saturating_sub(1) > checkpoint.block().height.value()
            {
                return Err(IndexerError::invalid_request(
                    "compact-block sync requires the saved range start and a checkpoint within or immediately before it",
                ));
            }
        }
        let epoch = index.current_epoch().await?;
        if let Some(checkpoint) = checkpoint {
            Self::verify_checkpoint(index, checkpoint, epoch).await?;
        }
        let end = range.end.min(epoch.visible_tip_height);
        let wide_admission = if let Some(start) = next_height(range.start, checkpoint)
            && start <= end
            && compact_range_needs_wide(start, end)
        {
            Some(
                index
                    .require_capabilities_channel(&[Capability::WideCompactBlockRange])
                    .await?,
            )
        } else {
            None
        };
        Ok(PinnedCompactRange {
            epoch,
            wide_admission,
        })
    }

    async fn open_call(
        index: &RemoteChainIndex,
        range: BlockHeightRange,
        checkpoint: Option<&CompactBlockSyncCheckpoint>,
        pin: &PinnedCompactRange,
    ) -> Result<Option<ActiveCompactCall>, CompactRangeFailure> {
        const WIDE_CAPABILITY: &[Capability] = &[Capability::WideCompactBlockRange];
        let end = range.end.min(pin.epoch.visible_tip_height);
        let Some(start) = next_height(range.start, checkpoint).filter(|start| *start <= end) else {
            return Ok(None);
        };
        let wide_admission = if compact_range_needs_wide(start, end) {
            let admitted = match &pin.wide_admission {
                Some(admitted) if index.slot_matches_active(admitted) => admitted.clone(),
                Some(_) | None => index
                    .require_capabilities_channel(WIDE_CAPABILITY)
                    .await
                    .map_err(CompactRangeFailure::from)?,
            };
            Some(admitted)
        } else {
            None
        };
        let required = if wide_admission.is_some() {
            WIDE_CAPABILITY
        } else {
            &[]
        };
        let blocks = index
            .compact_block_range_call_with_retry_hint(
                CompactRangeQuery {
                    at_epoch: Some(pin.epoch.pin()),
                    ..CompactRangeQuery::new(start, end)
                },
                Some(settled_tip(pin.epoch)),
                wide_admission.as_ref(),
                required,
            )
            .await
            .map_err(|failure| failure.map_error(|error| call_error(error, pin, checkpoint)))?;
        Ok(Some(ActiveCompactCall {
            opened_from: checkpoint.cloned(),
            blocks,
        }))
    }

    async fn verify_checkpoint(
        index: &RemoteChainIndex,
        checkpoint: &CompactBlockSyncCheckpoint,
        epoch: ChainEpoch,
    ) -> Result<(), IndexerError> {
        let applied = checkpoint.block();
        check_target(applied.height, epoch.visible_tip_height)?;

        let protected = if checkpoint.settled_tip().height <= applied.height {
            checkpoint.settled_tip()
        } else {
            applied
        };
        let observed = settled_tip(epoch);
        let basis_changed = || IndexerError::CompactBlockSyncBasisChanged {
            protected,
            observed,
        };
        if observed.height < protected.height {
            return Err(if Self::is_canonical(index, protected, epoch).await? {
                IndexerError::CompactBlockSyncSettlementPending {
                    protected,
                    observed,
                }
            } else {
                basis_changed()
            });
        }
        if observed.height == protected.height && observed != protected {
            return Err(basis_changed());
        }
        if Self::is_canonical(index, applied, epoch).await? {
            return Ok(());
        }
        if protected == applied || !Self::is_canonical(index, protected, epoch).await? {
            return Err(basis_changed());
        }

        let rewind = Self::verified_rewind(index, checkpoint, epoch, Some(protected)).await?;
        Err(IndexerError::CompactBlockSyncRewindRequired {
            last_applied: applied,
            rewind_to: rewind.map(|block| Box::new(checkpoint.rewound_to(block, observed))),
        })
    }

    /// Finds the highest verified canonical block at or below the displaced
    /// last applied block: an applied block from the checkpoint's locator,
    /// the `verified` anchor, or the block before the range.
    ///
    /// `verified` is an applied block already known to be canonical, such as
    /// the settled anchor or the position a call opened from. The search
    /// looks only above it.
    async fn verified_rewind(
        index: &RemoteChainIndex,
        checkpoint: &CompactBlockSyncCheckpoint,
        epoch: ChainEpoch,
        verified: Option<BlockId>,
    ) -> Result<Option<BlockId>, IndexerError> {
        let first = checkpoint.range_start();
        let above_anchor: Vec<BlockId> = checkpoint
            .applied_ancestors()
            .iter()
            .copied()
            .take_while(|ancestor| verified.is_none_or(|anchor| ancestor.height > anchor.height))
            .collect();
        if let Some(recorded) = Self::highest_canonical(index, &above_anchor, epoch).await? {
            return Ok(Some(recorded));
        }
        if let Some(anchor) = verified
            && anchor.height >= first
        {
            return Ok(Some(anchor));
        }
        if let Some(parent) = checkpoint.range_parent()
            && parent.height.next() == Some(first)
            && (verified == Some(parent) || Self::is_canonical(index, parent, epoch).await?)
        {
            return Ok(Some(parent));
        }
        Ok(None)
    }

    /// Returns the highest canonical block of `applied`, ordered highest
    /// first. Each applied block extends the one before it, so a canonical
    /// block's applied ancestors are canonical too and a binary search over
    /// at most 32 blocks needs at most 6 lookups.
    async fn highest_canonical(
        index: &RemoteChainIndex,
        applied: &[BlockId],
        epoch: ChainEpoch,
    ) -> Result<Option<BlockId>, IndexerError> {
        let (mut displaced, mut canonical) = (0, applied.len());
        while displaced < canonical {
            let middle = displaced + (canonical - displaced) / 2;
            let Some(&block) = applied.get(middle) else {
                break;
            };
            if Self::is_canonical(index, block, epoch).await? {
                canonical = middle;
            } else {
                displaced = middle + 1;
            }
        }
        Ok(applied.get(canonical).copied())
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
            .block_id_by_selector(BlockSelector::from_height(block.height), Some(epoch.pin()))
            .await?;
        Ok(canonical == block)
    }
}

const fn settled_tip(epoch: ChainEpoch) -> BlockId {
    BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash)
}

/// Returns the lower of two settled tips of one pinned range.
///
/// Readers with different `reorg_window_blocks` report different settled
/// tips for the same visible tip. A range read across them keeps the lowest
/// one, so it never treats a block as settled that one of them may replace.
fn lowest_settled_tip(opening: BlockId, reported: BlockId) -> BlockId {
    if reported.height < opening.height {
        reported
    } else {
        opening
    }
}

fn next_height(
    first: BlockHeight,
    checkpoint: Option<&CompactBlockSyncCheckpoint>,
) -> Option<BlockHeight> {
    checkpoint.map_or(Some(first), |checkpoint| checkpoint.block().height.next())
}

fn call_error(
    error: IndexerError,
    pin: &PinnedCompactRange,
    opened_from: Option<&CompactBlockSyncCheckpoint>,
) -> IndexerError {
    let error = error.with_lowest_compact_range_settled_tip(settled_tip(pin.epoch));
    if error.breaks_stream_contract()
        || (matches!(error, IndexerError::CompactRangeInterrupted { .. })
            && error.compact_range_settled_tip().is_none())
    {
        return IndexerError::CompactBlockSyncRangeInvalid {
            rewind_to: opened_from.cloned().map(Box::new),
            cause: Box::new(error),
        };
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
