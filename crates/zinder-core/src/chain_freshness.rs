//! Writer-attested chain freshness.
//!
//! The canonical writer records what it last confirmed about its node, and a
//! reader relays that observation with its age. A reader never reports its
//! own readiness as freshness.

use std::time::{Duration, SystemTime};

use crate::{BlockHeight, BlockId};

/// Age at which a reader with the default `FollowBlocks` idle interval stops
/// vouching for the writer's attestation and reports it as `Unknown`.
pub const DEFAULT_CHAIN_FRESHNESS_MAX_AGE: Duration = Duration::from_secs(20);

/// What the writer last confirmed about its node.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum ChainFreshnessState {
    /// The writer confirmed its canonical tip against its node and has no
    /// missing blocks to commit.
    Current,
    /// The writer is committing, but its node reports blocks the writer has
    /// not committed yet.
    CatchingUp,
    /// The writer's stored tip left its node's chain and the replacement
    /// branch is not committed yet.
    AwaitingReplacement,
    /// The writer cannot reach its node or the node lacks a required
    /// capability.
    Disconnected,
    /// The writer stopped committing on purpose and needs an operator.
    Parked,
    /// No recent writer observation, or a writer state that confirms nothing.
    Unknown,
}

impl ChainFreshnessState {
    /// Returns whether this state carries a writer-confirmed block.
    #[must_use]
    pub const fn confirms_block(self) -> bool {
        matches!(self, Self::Current | Self::CatchingUp)
    }
}

/// The node's heights at the writer's observation.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct UpstreamHeights {
    /// Highest height the node has committed.
    pub committed_height: Option<BlockHeight>,
    /// Highest height the node estimates exists on the network.
    pub estimated_height: Option<BlockHeight>,
}

/// Writer-attested freshness, as a reader relays it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ChainFreshness {
    /// Freshness state. [`ChainFreshnessState::Unknown`] once the
    /// observation is older than the reader's bound.
    pub state: ChainFreshnessState,
    /// Time of the writer's observation, by the writer's clock.
    pub observed_at: Option<SystemTime>,
    /// Age of the observation when the reader built this value.
    pub age: Option<Duration>,
    /// Canonical tip the writer confirmed against its node. Present only for
    /// states that [confirm a block](ChainFreshnessState::confirms_block).
    pub confirmed_block: Option<BlockId>,
    /// The node's heights at the observation.
    pub upstream: UpstreamHeights,
}

impl ChainFreshness {
    /// Freshness with no writer observation.
    #[must_use]
    pub const fn unknown() -> Self {
        Self {
            state: ChainFreshnessState::Unknown,
            observed_at: None,
            age: None,
            confirmed_block: None,
            upstream: UpstreamHeights {
                committed_height: None,
                estimated_height: None,
            },
        }
    }

    /// Builds an observation. A confirmed block is dropped for a state that
    /// confirms none.
    #[must_use]
    pub fn observed(
        state: ChainFreshnessState,
        observed_at: SystemTime,
        age: Duration,
        confirmed_block: Option<BlockId>,
        upstream: UpstreamHeights,
    ) -> Self {
        Self {
            state,
            observed_at: Some(observed_at),
            age: Some(age),
            confirmed_block: confirmed_block.filter(|_| state.confirms_block()),
            upstream,
        }
    }

    /// Returns this freshness as `Unknown` when its observation is missing or
    /// older than `max_age`.
    ///
    /// The observation time, age, and node heights stay, so a caller can see
    /// how old the last observation is. The confirmed block goes, because an
    /// expired observation confirms nothing.
    #[must_use]
    pub fn expire_after(self, max_age: Duration) -> Self {
        if self.age.is_some_and(|age| age <= max_age) {
            return self;
        }
        Self {
            state: ChainFreshnessState::Unknown,
            confirmed_block: None,
            ..self
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BlockHash;

    fn current(age: Duration) -> ChainFreshness {
        ChainFreshness::observed(
            ChainFreshnessState::Current,
            SystemTime::UNIX_EPOCH,
            age,
            Some(BlockId::new(
                BlockHeight::new(7),
                BlockHash::from_bytes([7; 32]),
            )),
            UpstreamHeights::default(),
        )
    }

    #[test]
    fn an_observation_within_the_bound_keeps_its_state() {
        let fresh = current(Duration::from_secs(20));
        assert_eq!(fresh.expire_after(Duration::from_secs(20)), fresh);
    }

    #[test]
    fn an_observation_past_the_bound_reports_unknown_without_a_confirmed_block() {
        let expired = current(Duration::from_millis(20_001)).expire_after(Duration::from_secs(20));
        assert_eq!(expired.state, ChainFreshnessState::Unknown);
        assert_eq!(expired.confirmed_block, None);
        assert_eq!(expired.age, Some(Duration::from_millis(20_001)));
    }

    #[test]
    fn a_missing_observation_is_unknown() {
        assert_eq!(
            ChainFreshness::unknown().expire_after(Duration::MAX).state,
            ChainFreshnessState::Unknown
        );
    }

    #[test]
    fn only_current_and_catching_up_keep_a_confirmed_block() {
        let block = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]));
        for (state, keeps) in [
            (ChainFreshnessState::Current, true),
            (ChainFreshnessState::CatchingUp, true),
            (ChainFreshnessState::AwaitingReplacement, false),
            (ChainFreshnessState::Disconnected, false),
            (ChainFreshnessState::Parked, false),
            (ChainFreshnessState::Unknown, false),
        ] {
            let freshness = ChainFreshness::observed(
                state,
                SystemTime::UNIX_EPOCH,
                Duration::ZERO,
                Some(block),
                UpstreamHeights::default(),
            );
            assert_eq!(freshness.confirmed_block.is_some(), keeps, "{state:?}");
        }
    }
}
