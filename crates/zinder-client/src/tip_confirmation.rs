//! Whether a candidate tip is still current before a plugin publishes.

use std::time::Instant;

use zinder_core::{BlockId, ChainFreshness};

/// Whether a plugin may publish output derived through a candidate tip, as
/// [`RemoteChainIndex::confirm_current`](crate::RemoteChainIndex::confirm_current)
/// decides it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TipConfirmation {
    /// The server's chain holds the candidate, and its writer recently
    /// confirmed that chain against its node.
    Current(CurrentTip),
    /// Publishing now could expose output from a displaced or stale chain.
    Withheld(WithholdReason),
}

/// A candidate tip the server confirmed as current, until
/// [`Self::valid_until`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CurrentTip {
    tip: BlockId,
    freshness: ChainFreshness,
    valid_until: Instant,
}

impl CurrentTip {
    pub(crate) const fn new(tip: BlockId, freshness: ChainFreshness, valid_until: Instant) -> Self {
        Self {
            tip,
            freshness,
            valid_until,
        }
    }

    /// The confirmed candidate.
    #[must_use]
    pub const fn tip(&self) -> BlockId {
        self.tip
    }

    /// The writer's attestation the confirmation rests on.
    #[must_use]
    pub const fn freshness(&self) -> ChainFreshness {
        self.freshness
    }

    /// When the writer's attestation becomes too old to vouch for the
    /// candidate. Publish before then, or ask again.
    #[must_use]
    pub const fn valid_until(&self) -> Instant {
        self.valid_until
    }

    /// Whether the confirmation still holds now.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        Instant::now() < self.valid_until
    }
}

/// Why [`TipConfirmation::Withheld`] withholds a candidate tip.
///
/// When more than one reason applies, [`Self::StaleWriter`] wins, because
/// an attestation the server no longer vouches for cannot show a
/// replacement. Otherwise [`Self::Displaced`] wins over
/// [`Self::AboveServedTip`] and [`Self::Unconfirmed`]: a fresh attestation
/// that confirms another block at the candidate's height displaces the
/// candidate whether or not the server has reached that height.
///
/// One exception: when the writer confirmed a block above the candidate,
/// the check reads that block's height again, and if the attestation in
/// that second reply confirms a different block, the result is
/// [`Self::Unconfirmed`], even when the new block is another block at the
/// candidate's height. Ask again: a check that starts from the new
/// attestation reports [`Self::Displaced`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum WithholdReason {
    /// A reorg displaced the candidate: the chain the writer confirmed holds
    /// `replacement` at the candidate's height. The server need not serve
    /// that height yet.
    Displaced {
        /// The block the writer's confirmed chain holds at the candidate's
        /// height.
        replacement: BlockId,
    },
    /// The server's chain ends below the candidate, as on a replica that has
    /// not caught up with it, while its writer's attestation still confirms
    /// a block and is under 20 seconds old, and that block is not another
    /// block at the candidate's height.
    AboveServedTip {
        /// The server's visible tip.
        served_tip: BlockId,
    },
    /// The writer's latest attestation confirms no block against its node:
    /// the writer cannot reach its node, has halted, awaits a replacement
    /// branch, or has not attested for too long.
    StaleWriter {
        /// The attestation the server relayed.
        freshness: ChainFreshness,
    },
    /// The writer has not yet confirmed the chain this server serves through
    /// the candidate's height: the block it last confirmed is below the
    /// candidate, or not on this server's chain, as on a replica that lags
    /// its writer, or it confirmed another block while the check ran. Ask
    /// again shortly.
    Unconfirmed {
        /// The block the writer last confirmed against its node.
        confirmed: BlockId,
    },
}
