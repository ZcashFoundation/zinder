//! `ChainIndex.FollowBlocks` over a remote endpoint.

use std::sync::Arc;

use futures_util::stream::try_unfold;
use tonic::{Request, Streaming};
use zinder_core::{BlockHeight, BlockId, ChainFreshness, CompactBlock};
use zinder_proto::{
    v1::chain::{self, follow_blocks_step::Step},
    wire::decode_chain_freshness,
};

use super::{
    RemoteChainIndex, RemoteChannelSlot, block_id_from_message, compact_block_from_message,
    within_call_deadline,
};
use crate::{
    Capability, FollowCheckpoint, FollowFamily, FollowStart, FollowStep, FollowStream, IndexerError,
};

impl RemoteChainIndex {
    /// Follows the server's chain from `start`, one [`FollowStep`] at a time.
    ///
    /// The server resolves every fork: when a reorg replaces applied blocks,
    /// the stream sends [`FollowStep::Rewind`] to the exact common ancestor
    /// and then the new branch. Apply each step and save its checkpoint in
    /// one transaction, then resume after a restart or a dropped stream with
    /// [`FollowStart::Checkpoint`]. A quiet stream sends
    /// [`FollowStep::Idle`] with the writer's freshness, so a stalled index
    /// shows as `Unknown` or `Disconnected` rather than as silence.
    ///
    /// # Errors
    ///
    /// Opening fails with [`IndexerError::ResnapshotRequired`] when no
    /// trusted point reaches the saved checkpoint; the stream can also end
    /// with it. Discard the followed state and rebuild it from a snapshot. A
    /// checkpoint from another store or network fails with the
    /// `FOLLOW_CHECKPOINT_INVALID` reason and changes nothing. A server
    /// without the `chain.follow.blocks_v1` capability fails before any
    /// read.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use tokio_stream::StreamExt as _;
    /// use zinder_client::{
    ///     BlockHeight, FollowFamily, FollowStart, FollowStep, IndexerError, RemoteChainIndex,
    /// };
    ///
    /// # async fn follow(index: RemoteChainIndex) -> Result<(), IndexerError> {
    /// let mut steps = index
    ///     .follow_blocks(FollowStart::Height(BlockHeight::new(1)), FollowFamily::Visible)
    ///     .await?;
    /// while let Some(step) = steps.next().await {
    ///     match step? {
    ///         FollowStep::Apply { block, checkpoint } => {
    ///             // Apply `block` and save `checkpoint.as_bytes()` together.
    ///             let _ = (block, checkpoint);
    ///         }
    ///         FollowStep::Rewind { fork_point, checkpoint } => {
    ///             // Undo blocks above `fork_point.height`, save `checkpoint`.
    ///             let _ = (fork_point, checkpoint);
    ///         }
    ///         FollowStep::Settle { .. } | FollowStep::Idle { .. } => {}
    ///         _ => {}
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn follow_blocks(
        &self,
        start: FollowStart,
        family: FollowFamily,
    ) -> Result<FollowStream, IndexerError> {
        let admitted = self
            .require_capabilities_channel(&[Capability::FollowBlocks])
            .await?;
        let progress = FollowProgress::new(family, &start);
        let request = chain::FollowBlocksRequest {
            start: Some(match start {
                FollowStart::Height(height) => {
                    chain::follow_blocks_request::Start::FromHeight(height.value())
                }
                FollowStart::Checkpoint(checkpoint) => {
                    chain::follow_blocks_request::Start::Checkpoint(checkpoint.into_bytes())
                }
            }),
            family: follow_family_message(family) as i32,
        };
        let response = within_call_deadline(
            self.call_deadline,
            admitted.client().chain.follow_blocks(Request::new(request)),
        )
        .await
        .map_err(|status| self.map_status_for_slot(admitted.slot(), status))?;
        let state = FollowState {
            wire: response.into_inner(),
            progress,
            index: self.clone(),
            slot: Arc::clone(admitted.slot()),
        };
        // `try_unfold` ends the stream after the first error it yields.
        let stream = try_unfold(state, |mut state| async move {
            let Some(message) = state
                .wire
                .message()
                .await
                .map_err(|status| state.index.map_status_for_slot(&state.slot, status))?
            else {
                // A follow stream has no last step, so a clean end means a
                // proxy or the server closed it early.
                return Err(IndexerError::ServiceUnavailable {
                    reason: "the follow stream ended; resume from the last saved checkpoint"
                        .to_owned(),
                });
            };
            let step = state.progress.accept(message)?;
            Ok(Some((step, state)))
        });
        Ok(Box::pin(stream))
    }
}

struct FollowState {
    wire: Streaming<chain::FollowBlocksStep>,
    progress: FollowProgress,
    index: RemoteChainIndex,
    slot: Arc<RemoteChannelSlot>,
}

/// The stream's contract as far as the client can check it.
///
/// Blocks extend the last applied block, and a rewind goes below it but
/// never below a settled tip. A settled tip lies on the applied chain at or
/// below the last block and never moves back. Once the first height is
/// known, a settled tip is at or above it, so a height start settles nothing
/// before its first block.
///
/// The server never sends a block below the caller's first height, so a
/// rewind below that height resumes at it. A height start names that height.
/// A checkpoint resume hides it, so the first height is at most the lowest
/// block this stream applied, and it is known once a rewind skips up to it.
struct FollowProgress {
    family: FollowFamily,
    first_height: Option<BlockHeight>,
    lowest_applied: Option<BlockHeight>,
    last: Option<BlockId>,
    settled: Option<BlockId>,
    after_rewind: bool,
}

impl FollowProgress {
    const fn new(family: FollowFamily, start: &FollowStart) -> Self {
        Self {
            family,
            first_height: match start {
                FollowStart::Height(height) => Some(*height),
                FollowStart::Checkpoint(_) => None,
            },
            lowest_applied: None,
            last: None,
            settled: None,
            after_rewind: false,
        }
    }

    fn accept(&mut self, message: chain::FollowBlocksStep) -> Result<FollowStep, IndexerError> {
        let step = message.step.ok_or_else(|| {
            IndexerError::malformed("follow_blocks_step.step", "field is missing")
        })?;
        match step {
            Step::Apply(apply) => self.apply(apply),
            Step::Rewind(rewind) => self.rewind(rewind),
            Step::Settle(settle) => self.settle(settle),
            Step::Idle(idle) => Ok(FollowStep::Idle {
                freshness: freshness_from_message(idle.freshness)?,
            }),
        }
    }

    /// Whether `block` continues the stream: the block after the last one
    /// links to it, and only the first block after a rewind below the
    /// caller's first height skips, landing on that height.
    fn continues_with(&self, block: &CompactBlock) -> bool {
        let height = block.height();
        let Some(last) = self.last else {
            return self.first_height.is_none_or(|first| height == first);
        };
        let links = last.height.next() == Some(height) && block.previous_block_hash() == last.hash;
        if !self.after_rewind {
            return links;
        }
        match self.first_height {
            Some(first) if last.height.next().is_some_and(|next| next < first) => height == first,
            Some(_) => links,
            None => {
                links
                    || (last.height.next().is_some_and(|next| height > next)
                        && self.lowest_applied.is_none_or(|lowest| height <= lowest))
            }
        }
    }

    fn apply(&mut self, apply: chain::FollowBlocksApply) -> Result<FollowStep, IndexerError> {
        let block = compact_block_from_message(apply.block.ok_or_else(|| {
            IndexerError::malformed("follow_blocks_apply.block", "field is missing")
        })?)?;
        if !self.continues_with(&block) {
            return Err(IndexerError::malformed(
                "follow_blocks_apply.block",
                "block does not extend the last applied block",
            ));
        }
        let height = block.height();
        if self.after_rewind && self.last.and_then(|last| last.height.next()) != Some(height) {
            self.first_height = Some(height);
        }
        self.lowest_applied = Some(
            self.lowest_applied
                .map_or(height, |lowest| lowest.min(height)),
        );
        self.last = Some(BlockId::new(height, block.block_hash()));
        self.after_rewind = false;
        Ok(FollowStep::Apply {
            block,
            checkpoint: checkpoint_from_message(
                "follow_blocks_apply.checkpoint",
                apply.checkpoint,
            )?,
        })
    }

    fn rewind(&mut self, rewind: chain::FollowBlocksRewind) -> Result<FollowStep, IndexerError> {
        if self.family == FollowFamily::Settled {
            return Err(IndexerError::malformed(
                "follow_blocks_step.rewind",
                "a settled follow stream never rewinds",
            ));
        }
        let fork_point = block_id_from_message(rewind.fork_point)?;
        if self
            .settled
            .is_some_and(|settled| !at_or_above(fork_point, settled))
        {
            return Err(IndexerError::malformed(
                "follow_blocks_rewind.fork_point",
                "fork point is below the settled tip",
            ));
        }
        // A height start has applied nothing to rewind until its first block.
        let nothing_to_rewind = self.last.is_none() && self.first_height.is_some();
        if nothing_to_rewind
            || self
                .last
                .is_some_and(|last| fork_point.height >= last.height)
        {
            return Err(IndexerError::malformed(
                "follow_blocks_rewind.fork_point",
                "fork point is not below the last applied block",
            ));
        }
        self.last = Some(fork_point);
        self.after_rewind = true;
        Ok(FollowStep::Rewind {
            fork_point,
            checkpoint: checkpoint_from_message(
                "follow_blocks_rewind.checkpoint",
                rewind.checkpoint,
            )?,
        })
    }

    fn settle(&mut self, settle: chain::FollowBlocksSettle) -> Result<FollowStep, IndexerError> {
        let settled_tip = block_id_from_message(settle.settled_tip)?;
        if self
            .first_height
            .is_some_and(|first| self.last.is_none() || settled_tip.height < first)
        {
            return Err(IndexerError::malformed(
                "follow_blocks_settle.settled_tip",
                "settled tip is not a block this stream applied",
            ));
        }
        if self
            .last
            .is_some_and(|last| !at_or_above(last, settled_tip))
        {
            return Err(IndexerError::malformed(
                "follow_blocks_settle.settled_tip",
                "settled tip is not on the applied chain at or below the last block",
            ));
        }
        if self
            .settled
            .is_some_and(|settled| !at_or_above(settled_tip, settled))
        {
            return Err(IndexerError::malformed(
                "follow_blocks_settle.settled_tip",
                "settled tip moved below the earlier settled tip",
            ));
        }
        self.settled = Some(settled_tip);
        Ok(FollowStep::Settle { settled_tip })
    }
}

/// Whether `block` is `floor` or above its height. A block at the floor's
/// height with another hash is on a branch that abandoned the floor.
fn at_or_above(block: BlockId, floor: BlockId) -> bool {
    block.height > floor.height || block == floor
}

fn checkpoint_from_message(
    field: &'static str,
    token: Vec<u8>,
) -> Result<FollowCheckpoint, IndexerError> {
    FollowCheckpoint::from_bytes(token)
        .map_err(|error| IndexerError::malformed(field, error.to_string()))
}

fn freshness_from_message(
    message: Option<chain::ChainFreshness>,
) -> Result<ChainFreshness, IndexerError> {
    let message = message.ok_or_else(|| {
        IndexerError::malformed("follow_blocks_idle.freshness", "field is missing")
    })?;
    decode_chain_freshness(&message)
        .map_err(|error| IndexerError::malformed("follow_blocks_idle.freshness", error.to_string()))
}

const fn follow_family_message(family: FollowFamily) -> chain::ChainEventStreamFamily {
    match family {
        FollowFamily::Visible => chain::ChainEventStreamFamily::Visible,
        FollowFamily::Settled => chain::ChainEventStreamFamily::Settled,
    }
}

#[cfg(test)]
mod tests {
    use zinder_core::{BlockHash, BlockHeight, CompactChainMetadata};
    use zinder_proto::wire::{chain_freshness_message, compact_block_message};

    use super::*;

    const CHECKPOINT: [u8; 4] = [1, 2, 3, 4];

    fn hash(byte: u8) -> BlockHash {
        BlockHash::from_bytes([byte; 32])
    }

    fn block_id(height: u32, byte: u8) -> chain::BlockId {
        chain::BlockId {
            height,
            block_hash: format!("{byte:02x}").repeat(32),
        }
    }

    fn apply(height: u32, byte: u8, parent: u8) -> chain::FollowBlocksStep {
        let block = CompactBlock::empty(
            BlockId::new(BlockHeight::new(height), hash(byte)),
            hash(parent),
            0,
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        );
        step(Step::Apply(chain::FollowBlocksApply {
            block: Some(compact_block_message(&block)),
            checkpoint: CHECKPOINT.to_vec(),
        }))
    }

    fn rewind(height: u32, byte: u8) -> chain::FollowBlocksStep {
        step(Step::Rewind(chain::FollowBlocksRewind {
            fork_point: Some(block_id(height, byte)),
            checkpoint: CHECKPOINT.to_vec(),
        }))
    }

    fn settle(height: u32, byte: u8) -> chain::FollowBlocksStep {
        step(Step::Settle(chain::FollowBlocksSettle {
            settled_tip: Some(block_id(height, byte)),
        }))
    }

    const fn step(step: Step) -> chain::FollowBlocksStep {
        chain::FollowBlocksStep { step: Some(step) }
    }

    /// Progress for a checkpoint resume, which hides the caller's first
    /// height.
    const fn progress(family: FollowFamily) -> FollowProgress {
        FollowProgress {
            family,
            first_height: None,
            lowest_applied: None,
            last: None,
            settled: None,
            after_rewind: false,
        }
    }

    const fn from_height(height: u32) -> FollowProgress {
        FollowProgress::new(
            FollowFamily::Visible,
            &FollowStart::Height(BlockHeight::new(height)),
        )
    }

    fn apply_chain(
        follow: &mut FollowProgress,
        heights: std::ops::RangeInclusive<u8>,
    ) -> Result<(), IndexerError> {
        for height in heights {
            follow.accept(apply(u32::from(height), height, height - 1))?;
        }
        Ok(())
    }

    fn malformed_field(outcome: &Result<FollowStep, IndexerError>) -> Option<&'static str> {
        match outcome {
            Err(IndexerError::MalformedResponse { field, .. }) => Some(*field),
            Ok(_) | Err(_) => None,
        }
    }

    #[test]
    fn each_applied_block_must_extend_the_last_one() -> Result<(), IndexerError> {
        let mut follow = progress(FollowFamily::Visible);
        follow.accept(apply(5, 5, 4))?;
        follow.accept(apply(6, 6, 5))?;

        for out_of_line in [apply(8, 8, 7), apply(7, 7, 9), apply(6, 16, 5)] {
            assert_eq!(
                malformed_field(&follow.accept(out_of_line)),
                Some("follow_blocks_apply.block")
            );
        }
        Ok(())
    }

    #[test]
    fn a_rewind_must_go_below_the_last_block_and_the_branch_continues_from_it()
    -> Result<(), IndexerError> {
        let mut follow = progress(FollowFamily::Visible);
        follow.accept(apply(5, 5, 4))?;
        follow.accept(apply(6, 6, 5))?;
        assert_eq!(
            malformed_field(&follow.accept(rewind(6, 6))),
            Some("follow_blocks_rewind.fork_point")
        );

        let rewound = follow.accept(rewind(5, 5))?;
        assert!(matches!(
            rewound,
            FollowStep::Rewind { fork_point, .. } if fork_point == BlockId::new(BlockHeight::new(5), hash(5))
        ));
        assert_eq!(
            malformed_field(&follow.accept(apply(6, 16, 15))),
            Some("follow_blocks_apply.block")
        );
        follow.accept(apply(6, 16, 5))?;
        Ok(())
    }

    #[test]
    fn a_rewind_below_the_first_height_resumes_at_that_height() -> Result<(), IndexerError> {
        let mut follow = progress(FollowFamily::Visible);
        follow.accept(apply(5, 5, 4))?;
        follow.accept(apply(6, 6, 5))?;
        follow.accept(rewind(2, 2))?;
        assert_eq!(
            malformed_field(&follow.accept(apply(3, 13, 12))),
            Some("follow_blocks_apply.block"),
            "the block right after the fork point still links to it"
        );
        follow.accept(apply(5, 15, 14))?;
        assert_eq!(
            malformed_field(&follow.accept(apply(7, 17, 16))),
            Some("follow_blocks_apply.block"),
            "only the first block after a rewind may start above the fork point"
        );
        follow.accept(apply(6, 16, 15))?;
        Ok(())
    }

    #[test]
    fn a_block_after_a_rewind_never_skips_above_the_first_height() -> Result<(), IndexerError> {
        for mut follow in [from_height(5), progress(FollowFamily::Visible)] {
            apply_chain(&mut follow, 5..=9)?;
            follow.accept(rewind(6, 6))?;
            assert_eq!(
                malformed_field(&follow.accept(apply(8, 18, 17))),
                Some("follow_blocks_apply.block"),
                "height 7 is above the first height, so the branch resumes there"
            );
            follow.accept(apply(7, 17, 6))?;
        }
        Ok(())
    }

    #[test]
    fn a_height_start_begins_and_resumes_at_its_height() -> Result<(), IndexerError> {
        let mut follow = from_height(5);
        assert_eq!(
            malformed_field(&follow.accept(rewind(4, 4))),
            Some("follow_blocks_rewind.fork_point"),
            "nothing is applied yet"
        );
        assert_eq!(
            malformed_field(&follow.accept(apply(6, 6, 5))),
            Some("follow_blocks_apply.block")
        );
        apply_chain(&mut follow, 5..=6)?;
        follow.accept(rewind(2, 2))?;
        for below_or_past in [apply(3, 13, 2), apply(6, 16, 15)] {
            assert_eq!(
                malformed_field(&follow.accept(below_or_past)),
                Some("follow_blocks_apply.block")
            );
        }
        follow.accept(apply(5, 15, 14))?;
        Ok(())
    }

    #[test]
    fn a_resumed_stream_learns_its_first_height_from_a_skip() -> Result<(), IndexerError> {
        let mut follow = progress(FollowFamily::Visible);
        follow.accept(rewind(2, 2))?;
        follow.accept(apply(7, 7, 6))?;
        follow.accept(apply(8, 8, 7))?;
        follow.accept(rewind(3, 3))?;
        for off_the_first_height in [apply(4, 14, 3), apply(8, 18, 17), apply(6, 16, 15)] {
            assert_eq!(
                malformed_field(&follow.accept(off_the_first_height)),
                Some("follow_blocks_apply.block")
            );
        }
        follow.accept(apply(7, 17, 16))?;
        assert_eq!(
            malformed_field(&follow.accept(settle(6, 16))),
            Some("follow_blocks_settle.settled_tip"),
            "the skip showed that the stream applied nothing below 7"
        );
        follow.accept(settle(7, 17))?;
        Ok(())
    }

    #[test]
    fn a_settled_stream_never_rewinds() -> Result<(), IndexerError> {
        let mut follow = progress(FollowFamily::Settled);
        follow.accept(apply(5, 5, 4))?;
        assert_eq!(
            malformed_field(&follow.accept(rewind(4, 4))),
            Some("follow_blocks_step.rewind")
        );
        Ok(())
    }

    #[test]
    fn a_settled_tip_never_passes_the_last_applied_block() -> Result<(), IndexerError> {
        let mut follow = progress(FollowFamily::Visible);
        follow.accept(settle(4, 4))?;
        follow.accept(apply(5, 5, 4))?;
        follow.accept(settle(5, 5))?;
        assert_eq!(
            malformed_field(&follow.accept(settle(6, 6))),
            Some("follow_blocks_settle.settled_tip")
        );
        Ok(())
    }

    #[test]
    fn a_settled_tip_at_the_last_height_must_be_the_last_block() -> Result<(), IndexerError> {
        let mut follow = progress(FollowFamily::Visible);
        follow.accept(apply(5, 5, 4))?;
        follow.accept(apply(6, 6, 5))?;
        assert_eq!(
            malformed_field(&follow.accept(settle(6, 16))),
            Some("follow_blocks_settle.settled_tip"),
            "another block at the last height is off the applied chain"
        );
        follow.accept(settle(6, 6))?;
        Ok(())
    }

    #[test]
    fn a_height_start_settles_only_blocks_it_applied() -> Result<(), IndexerError> {
        let mut follow = from_height(5);
        for unapplied in [settle(100, 100), settle(4, 4)] {
            assert_eq!(
                malformed_field(&follow.accept(unapplied)),
                Some("follow_blocks_settle.settled_tip"),
                "nothing is applied before the first block"
            );
        }
        follow.accept(apply(5, 5, 4))?;
        assert_eq!(
            malformed_field(&follow.accept(settle(4, 4))),
            Some("follow_blocks_settle.settled_tip"),
            "the stream never applied a block below its first height"
        );
        follow.accept(settle(5, 5))?;
        Ok(())
    }

    #[test]
    fn a_checkpoint_resume_settles_blocks_it_applied_before() -> Result<(), IndexerError> {
        let start = FollowStart::Checkpoint(FollowCheckpoint::from_bytes(CHECKPOINT)?);
        let mut follow = FollowProgress::new(FollowFamily::Visible, &start);
        follow.accept(settle(4, 4))?;
        follow.accept(apply(5, 5, 4))?;
        follow.accept(settle(5, 5))?;
        Ok(())
    }

    #[test]
    fn a_settled_tip_never_moves_back() -> Result<(), IndexerError> {
        let mut follow = from_height(1);
        apply_chain(&mut follow, 1..=6)?;
        follow.accept(settle(5, 5))?;
        for moved_back in [settle(4, 4), settle(5, 15)] {
            assert_eq!(
                malformed_field(&follow.accept(moved_back)),
                Some("follow_blocks_settle.settled_tip")
            );
        }
        follow.accept(settle(6, 6))?;
        Ok(())
    }

    #[test]
    fn a_rewind_never_goes_below_the_settled_tip() -> Result<(), IndexerError> {
        for mut follow in [from_height(1), progress(FollowFamily::Visible)] {
            apply_chain(&mut follow, 1..=6)?;
            follow.accept(settle(5, 5))?;
            for below_settled in [rewind(4, 4), rewind(5, 15)] {
                assert_eq!(
                    malformed_field(&follow.accept(below_settled)),
                    Some("follow_blocks_rewind.fork_point"),
                    "settled blocks are never undone"
                );
            }
            follow.accept(rewind(5, 5))?;
            follow.accept(apply(6, 16, 5))?;
        }
        Ok(())
    }

    #[test]
    fn a_resumed_stream_checks_rewinds_against_a_settled_tip_it_was_sent()
    -> Result<(), IndexerError> {
        let mut follow = progress(FollowFamily::Visible);
        follow.accept(settle(9, 9))?;
        assert_eq!(
            malformed_field(&follow.accept(rewind(8, 8))),
            Some("follow_blocks_rewind.fork_point")
        );
        follow.accept(rewind(9, 9))?;
        follow.accept(apply(10, 10, 9))?;
        Ok(())
    }

    #[test]
    fn a_rewind_to_just_below_the_first_height_links_the_first_block() -> Result<(), IndexerError> {
        let mut follow = from_height(5);
        apply_chain(&mut follow, 5..=7)?;
        follow.accept(rewind(4, 4))?;
        assert_eq!(
            malformed_field(&follow.accept(apply(5, 15, 14))),
            Some("follow_blocks_apply.block"),
            "the first height is right after the fork point, so it must link"
        );
        follow.accept(apply(5, 15, 4))?;
        Ok(())
    }

    #[test]
    fn consecutive_rewinds_each_go_below_the_last_fork_point() -> Result<(), IndexerError> {
        let mut follow = from_height(1);
        apply_chain(&mut follow, 1..=8)?;
        follow.accept(rewind(6, 6))?;
        assert_eq!(
            malformed_field(&follow.accept(rewind(6, 6))),
            Some("follow_blocks_rewind.fork_point")
        );
        follow.accept(rewind(4, 4))?;
        assert_eq!(
            malformed_field(&follow.accept(apply(7, 17, 6))),
            Some("follow_blocks_apply.block"),
            "the branch continues from the latest fork point"
        );
        follow.accept(apply(5, 15, 4))?;
        Ok(())
    }

    #[test]
    fn steps_without_their_required_fields_are_malformed() {
        let mut follow = progress(FollowFamily::Visible);
        assert_eq!(
            malformed_field(&follow.accept(chain::FollowBlocksStep { step: None })),
            Some("follow_blocks_step.step")
        );
        assert_eq!(
            malformed_field(&follow.accept(step(Step::Apply(chain::FollowBlocksApply {
                block: None,
                checkpoint: CHECKPOINT.to_vec(),
            })))),
            Some("follow_blocks_apply.block")
        );
        assert_eq!(
            malformed_field(&follow.accept(step(Step::Idle(chain::FollowBlocksIdle {
                freshness: None,
            })))),
            Some("follow_blocks_idle.freshness")
        );
        assert_eq!(
            malformed_field(&follow.accept(step(Step::Rewind(chain::FollowBlocksRewind {
                fork_point: Some(block_id(1, 1)),
                checkpoint: Vec::new(),
            })))),
            Some("follow_blocks_rewind.checkpoint")
        );
    }

    #[test]
    fn an_idle_step_carries_the_relayed_freshness() -> Result<(), IndexerError> {
        let mut follow = progress(FollowFamily::Visible);
        let idle = follow.accept(step(Step::Idle(chain::FollowBlocksIdle {
            freshness: Some(chain_freshness_message(&ChainFreshness::unknown())),
        })))?;
        assert_eq!(
            idle,
            FollowStep::Idle {
                freshness: ChainFreshness::unknown()
            }
        );
        Ok(())
    }

    #[test]
    fn a_checkpoint_must_be_one_to_max_bytes() {
        assert!(FollowCheckpoint::from_bytes(Vec::new()).is_err());
        assert!(
            FollowCheckpoint::from_bytes(vec![0; FollowCheckpoint::MAX_ENCODED_LEN + 1]).is_err()
        );
        let largest = vec![7; FollowCheckpoint::MAX_ENCODED_LEN];
        assert!(
            FollowCheckpoint::from_bytes(largest.clone())
                .is_ok_and(|checkpoint| checkpoint.as_bytes() == largest.as_slice())
        );
    }
}
