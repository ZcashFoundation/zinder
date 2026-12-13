//! Types of the compact-block follow stream.

use zinder_core::{BlockHeight, BlockId, ChainFreshness, CompactBlock};

use crate::{IndexStream, IndexerError};

/// Where a follow stream starts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FollowStart {
    /// Height of the first block to apply, for state with no saved progress.
    Height(BlockHeight),
    /// The checkpoint saved with the last step the state applied.
    Checkpoint(FollowCheckpoint),
}

/// Which chain a follow stream delivers.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum FollowFamily {
    /// Every visible block. A reorg arrives as a [`FollowStep::Rewind`].
    Visible,
    /// Only blocks below the server's settled watermark. The stream never
    /// rewinds.
    Settled,
}

/// Follow position the server issued with a step.
///
/// The token is opaque and versioned, and only the store that issued it
/// accepts it. Save [`Self::as_bytes`] in the same transaction as the step's
/// effects, and pass [`Self::from_bytes`] of the saved bytes to
/// [`FollowStart::Checkpoint`] to resume.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct FollowCheckpoint(Vec<u8>);

impl FollowCheckpoint {
    /// Largest token this client accepts.
    pub const MAX_ENCODED_LEN: usize = 1024;

    /// Restores a saved checkpoint.
    ///
    /// # Errors
    ///
    /// Returns [`IndexerError::InvalidRequest`] when `token` is empty or
    /// longer than [`Self::MAX_ENCODED_LEN`]. The server checks the rest:
    /// a token another store or network issued fails with the
    /// `FOLLOW_CHECKPOINT_INVALID` reason.
    pub fn from_bytes(token: impl Into<Vec<u8>>) -> Result<Self, IndexerError> {
        let token = token.into();
        if token.is_empty() || token.len() > Self::MAX_ENCODED_LEN {
            return Err(IndexerError::InvalidRequest {
                reason: format!(
                    "follow checkpoint must be 1 to {} bytes, got {}",
                    Self::MAX_ENCODED_LEN,
                    token.len()
                ),
            });
        }
        Ok(Self(token))
    }

    /// Returns the token to save.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Returns the token to save, consuming the checkpoint.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

/// One step of a follow stream. Apply each step's effects and save its
/// checkpoint, when it has one, in one transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum FollowStep {
    /// Apply the next block on the followed chain.
    Apply {
        /// The block to apply.
        block: CompactBlock,
        /// Position after this block.
        checkpoint: FollowCheckpoint,
    },
    /// Undo every applied block above `fork_point`, the exact common
    /// ancestor of the applied branch and the server's chain. The blocks of
    /// the server's branch follow as [`Self::Apply`] steps, starting at the
    /// stream's first height when `fork_point` is below it.
    Rewind {
        /// Last block to keep.
        fork_point: BlockId,
        /// Position after the rewind.
        checkpoint: FollowCheckpoint,
    },
    /// Blocks at or below `settled_tip` are final and will never be rewound.
    Settle {
        /// Highest applied block below the server's settled watermark.
        settled_tip: BlockId,
    },
    /// No step was due for one idle interval. `freshness` tells a quiet
    /// chain from a stalled index.
    Idle {
        /// The writer's freshness attestation as the server relays it now.
        freshness: ChainFreshness,
    },
}

/// Stream of follow steps.
pub type FollowStream = IndexStream<FollowStep>;
