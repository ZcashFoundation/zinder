//! Data coverage a read states: which data classes it serves, from which
//! height, and how much of settled history is physically sealed.

use crate::{BlockHeight, BlockId, CanonicalHistoryBounds, ChainEpoch};

/// A family of chain data that a deployment serves, or does not.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub enum DataClass {
    /// Block headers and block identities.
    BlockHeaders,
    /// Compact blocks: shielded scan data and transparent script inputs and
    /// outputs.
    CompactBlocks,
    /// Raw blocks and the raw bytes of mined transactions.
    FullBlocks,
    /// Note commitment tree states and completed subtree roots.
    TreeStates,
    /// Post-quantum inputs and outputs of version 7 transactions, block by
    /// block. Compact blocks omit them.
    PostQuantumData,
    /// Transparent and post-quantum address balances, unspent outputs, address
    /// history, and outpoint spend status.
    TransparentAddressIndex,
}

impl DataClass {
    /// Every data class, in declaration order.
    pub const ALL: [Self; 6] = [
        Self::BlockHeaders,
        Self::CompactBlocks,
        Self::FullBlocks,
        Self::TreeStates,
        Self::PostQuantumData,
        Self::TransparentAddressIndex,
    ];

    const fn index(self) -> usize {
        match self {
            Self::BlockHeaders => 0,
            Self::CompactBlocks => 1,
            Self::FullBlocks => 2,
            Self::TreeStates => 3,
            Self::PostQuantumData => 4,
            Self::TransparentAddressIndex => 5,
        }
    }
}

/// How much canonical history a deployment keeps.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum HistoryRetention {
    /// Every block from height 1 through the visible tip.
    FromGenesis,
    /// Every block after the checkpoint the store was bootstrapped from.
    FromCheckpoint,
}

impl HistoryRetention {
    /// Returns the retention of a store with `bounds`.
    #[must_use]
    pub const fn of(bounds: CanonicalHistoryBounds) -> Self {
        match bounds.preceding_checkpoint() {
            None => Self::FromGenesis,
            Some(_) => Self::FromCheckpoint,
        }
    }
}

/// Coverage one read states at its chain epoch.
///
/// Each covered class is contiguous from its first height through the
/// epoch's visible tip. Sealing is physical storage state: `sealed_tip` is
/// the highest block of a sealed settled segment, or `None` when nothing is
/// sealed. The event floors are the oldest retained event sequence of each
/// chain-event family.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ChainCoverage {
    history_floor: BlockHeight,
    class_floors: [Option<BlockHeight>; DataClass::ALL.len()],
    sealed_tip: Option<BlockId>,
    visible_event_floor: Option<u64>,
    settled_event_floor: Option<u64>,
}

impl ChainCoverage {
    /// Creates coverage with no class and no event floor, retaining history
    /// from `history_floor`.
    #[must_use]
    pub const fn new(history_floor: BlockHeight, sealed_tip: Option<BlockId>) -> Self {
        Self {
            history_floor,
            class_floors: [None; DataClass::ALL.len()],
            sealed_tip,
            visible_event_floor: None,
            settled_event_floor: None,
        }
    }

    /// Covers `class` from `first_height`.
    #[must_use]
    pub const fn with_class(mut self, class: DataClass, first_height: BlockHeight) -> Self {
        self.class_floors[class.index()] = Some(first_height);
        self
    }

    /// States the oldest retained event sequence of the visible family.
    #[must_use]
    pub const fn with_visible_event_floor(mut self, oldest_retained_event_sequence: u64) -> Self {
        self.visible_event_floor = Some(oldest_retained_event_sequence);
        self
    }

    /// States the oldest retained event sequence of the settled family.
    #[must_use]
    pub const fn with_settled_event_floor(mut self, oldest_retained_event_sequence: u64) -> Self {
        self.settled_event_floor = Some(oldest_retained_event_sequence);
        self
    }

    /// Returns the first height of retained canonical history.
    #[must_use]
    pub const fn history_floor(&self) -> BlockHeight {
        self.history_floor
    }

    /// Returns the first covered height of `class`, or `None` when the read
    /// does not cover it.
    #[must_use]
    pub const fn first_height(&self, class: DataClass) -> Option<BlockHeight> {
        self.class_floors[class.index()]
    }

    /// Returns every covered class with its first covered height.
    pub fn classes(&self) -> impl Iterator<Item = (DataClass, BlockHeight)> + '_ {
        DataClass::ALL
            .into_iter()
            .filter_map(|class| self.first_height(class).map(|height| (class, height)))
    }

    /// Returns the highest sealed block, or `None` when nothing is sealed.
    #[must_use]
    pub const fn sealed_tip(&self) -> Option<BlockId> {
        self.sealed_tip
    }

    /// Returns the oldest retained event sequence of the visible family, when
    /// stated.
    #[must_use]
    pub const fn visible_event_floor(&self) -> Option<u64> {
        self.visible_event_floor
    }

    /// Returns the oldest retained event sequence of the settled family, when
    /// stated.
    #[must_use]
    pub const fn settled_event_floor(&self) -> Option<u64> {
        self.settled_event_floor
    }

    /// Checks that this coverage is consistent with `chain_epoch`.
    ///
    /// Coverage is ordered `sealed_tip <= settled_tip <= visible_tip` and
    /// starts at or above the history floor. Neither the history floor nor an
    /// event floor is 0: retained history starts at height 1 or later, and
    /// events are numbered from 1.
    ///
    /// # Errors
    ///
    /// Returns [`ChainCoverageError`] naming the first violated rule.
    pub fn check_against(&self, chain_epoch: &ChainEpoch) -> Result<(), ChainCoverageError> {
        if self.history_floor == BlockHeight::new(0) {
            return Err(ChainCoverageError::HistoryFloorAtZero);
        }
        if let Some(sealed_tip) = self.sealed_tip {
            let at_settled_tip = sealed_tip.height == chain_epoch.settled_tip_height
                && sealed_tip.hash != chain_epoch.settled_tip_hash;
            if sealed_tip.height > chain_epoch.settled_tip_height || at_settled_tip {
                return Err(ChainCoverageError::SealedAboveSettledTip);
            }
            if sealed_tip.height < self.history_floor {
                return Err(ChainCoverageError::SealedBelowHistoryFloor);
            }
        }
        if self
            .classes()
            .any(|(_, first_height)| first_height < self.history_floor)
        {
            return Err(ChainCoverageError::ClassBelowHistoryFloor);
        }
        if [self.visible_event_floor, self.settled_event_floor].contains(&Some(0)) {
            return Err(ChainCoverageError::EventFloorAtZero);
        }
        Ok(())
    }
}

/// A [`ChainCoverage`] that contradicts its chain epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum ChainCoverageError {
    /// The history floor is height 0, below where retained history starts.
    #[error("coverage history floor is height 0")]
    HistoryFloorAtZero,
    /// The sealed tip is above the settled tip, or at its height with another
    /// hash.
    #[error("coverage sealed tip is not at or below the settled tip")]
    SealedAboveSettledTip,
    /// The sealed tip is below the history floor.
    #[error("coverage sealed tip is below the history floor")]
    SealedBelowHistoryFloor,
    /// A class starts below the history floor.
    #[error("coverage class starts below the history floor")]
    ClassBelowHistoryFloor,
    /// An event floor names sequence 0, which no event has.
    #[error("coverage event floor is sequence 0")]
    EventFloorAtZero,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ArtifactSchemaVersion, BlockHash, ChainEpochId, ChainTipMetadata, Network,
        UnixTimestampMillis,
    };

    fn epoch(settled: u32, visible: u32) -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(7),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(visible),
            visible_tip_hash: BlockHash::from_bytes([2; 32]),
            settled_tip_height: BlockHeight::new(settled),
            settled_tip_hash: BlockHash::from_bytes([1; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(0),
        }
    }

    #[test]
    fn coverage_lists_only_classes_it_covers() {
        let coverage = ChainCoverage::new(BlockHeight::new(1), None)
            .with_class(DataClass::CompactBlocks, BlockHeight::new(1))
            .with_class(DataClass::TreeStates, BlockHeight::new(5));

        assert_eq!(
            coverage.classes().collect::<Vec<_>>(),
            vec![
                (DataClass::CompactBlocks, BlockHeight::new(1)),
                (DataClass::TreeStates, BlockHeight::new(5)),
            ]
        );
        assert_eq!(coverage.first_height(DataClass::FullBlocks), None);
    }

    #[test]
    fn sealed_tip_at_the_settled_tip_must_match_its_hash() {
        let settled = BlockId::new(BlockHeight::new(10), BlockHash::from_bytes([1; 32]));
        let other = BlockId::new(BlockHeight::new(10), BlockHash::from_bytes([9; 32]));

        assert_eq!(
            ChainCoverage::new(BlockHeight::new(1), Some(settled)).check_against(&epoch(10, 12)),
            Ok(())
        );
        assert_eq!(
            ChainCoverage::new(BlockHeight::new(1), Some(other)).check_against(&epoch(10, 12)),
            Err(ChainCoverageError::SealedAboveSettledTip)
        );
    }

    #[test]
    fn coverage_rejects_sealing_above_the_settled_tip() {
        let sealed = BlockId::new(BlockHeight::new(11), BlockHash::from_bytes([3; 32]));

        assert_eq!(
            ChainCoverage::new(BlockHeight::new(1), Some(sealed)).check_against(&epoch(10, 12)),
            Err(ChainCoverageError::SealedAboveSettledTip)
        );
    }

    #[test]
    fn coverage_rejects_classes_and_sealing_below_the_history_floor() {
        let sealed = BlockId::new(BlockHeight::new(4), BlockHash::from_bytes([3; 32]));

        assert_eq!(
            ChainCoverage::new(BlockHeight::new(5), Some(sealed)).check_against(&epoch(10, 12)),
            Err(ChainCoverageError::SealedBelowHistoryFloor)
        );
        assert_eq!(
            ChainCoverage::new(BlockHeight::new(5), None)
                .with_class(DataClass::BlockHeaders, BlockHeight::new(4))
                .check_against(&epoch(10, 12)),
            Err(ChainCoverageError::ClassBelowHistoryFloor)
        );
    }

    #[test]
    fn coverage_rejects_a_history_floor_at_height_zero() {
        assert_eq!(
            ChainCoverage::new(BlockHeight::new(0), None)
                .with_class(DataClass::CompactBlocks, BlockHeight::new(0))
                .check_against(&epoch(10, 12)),
            Err(ChainCoverageError::HistoryFloorAtZero)
        );
    }

    #[test]
    fn coverage_rejects_an_event_floor_at_sequence_zero() {
        assert_eq!(
            ChainCoverage::new(BlockHeight::new(1), None)
                .with_settled_event_floor(0)
                .check_against(&epoch(10, 12)),
            Err(ChainCoverageError::EventFloorAtZero)
        );
    }
}
