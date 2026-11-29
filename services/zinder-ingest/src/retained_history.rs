//! Retained-history admission of pruned validators.
//!
//! Fresh construction reads every block from genesis, so it admits only an
//! archive node. An existing READY store can follow a pruned validator when
//! the validator still retains every block body from the store's required
//! recovery floor through its tip. See
//! [ADR-0006](../../../docs/adrs/0006-node-source-boundary.md) decision 9 and
//! [ADR-0007](../../../docs/adrs/0007-node-failure-recovery-and-transport-policy.md)
//! decision 11.

use std::fmt;

use zinder_core::BlockHeight;
use zinder_runtime::ReadinessState;
use zinder_source::NodeStorageMode;
use zinder_store::CanonicalReadyStoreSummary;

/// What ingest needs from a node's retained block bodies.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetainedHistoryRequirement {
    /// No READY store exists, so construction reads every block and only an
    /// archive node qualifies.
    Archive,
    /// A READY store is followed. The node must retain every block body from
    /// this height through its tip.
    RecoveryFloor(BlockHeight),
}

impl RetainedHistoryRequirement {
    /// Returns the requirement for the READY `store` the writer will open,
    /// or [`Self::Archive`] when it will construct one.
    #[must_use]
    pub fn for_store(store: Option<&CanonicalReadyStoreSummary>) -> Self {
        store.map_or(Self::Archive, |store| {
            Self::RecoveryFloor(required_recovery_floor(
                store.settled_tip().height,
                store.reorg_policy().reorg_window_blocks(),
                store.first_retained_height(),
            ))
        })
    }

    /// Classifies a node's reported storage against this requirement.
    #[must_use]
    pub fn verdict(self, storage_mode: NodeStorageMode) -> RetainedHistoryVerdict {
        #[allow(
            clippy::wildcard_enum_match_arm,
            reason = "a storage mode added later proves no retained history until it is classified here"
        )]
        match (self, storage_mode) {
            (_, NodeStorageMode::Archive) => RetainedHistoryVerdict::Covered,
            (
                Self::Archive,
                NodeStorageMode::Pruned { .. } | NodeStorageMode::PrunedHorizonUnverifiable,
            ) => RetainedHistoryVerdict::PrunedWithoutStore,
            (
                Self::RecoveryFloor(required_recovery_floor),
                NodeStorageMode::Pruned {
                    earliest_retained_height,
                },
            ) => {
                if earliest_retained_height <= required_recovery_floor {
                    RetainedHistoryVerdict::Covered
                } else {
                    RetainedHistoryVerdict::Shortfall(
                        RetainedHistoryShortfall::HorizonAboveRecoveryFloor {
                            earliest_retained_height,
                            required_recovery_floor,
                        },
                    )
                }
            }
            (
                Self::RecoveryFloor(required_recovery_floor),
                NodeStorageMode::PrunedHorizonUnverifiable,
            ) => RetainedHistoryVerdict::Shortfall(RetainedHistoryShortfall::HorizonUnverifiable {
                required_recovery_floor,
            }),
            _ => RetainedHistoryVerdict::Unreported,
        }
    }
}

/// Returns the lowest height a validator must retain to follow a store:
/// the settled tip minus `reorg_safety_margin`, never below the store's
/// first retained height.
///
/// The margin is the store's effective reorg window, so recovery keeps one
/// window of history below the settled tip.
#[must_use]
pub fn required_recovery_floor(
    settled_tip: BlockHeight,
    reorg_safety_margin: u32,
    first_retained_height: BlockHeight,
) -> BlockHeight {
    BlockHeight::new(
        settled_tip
            .value()
            .saturating_sub(reorg_safety_margin)
            .max(first_retained_height.value()),
    )
}

/// How a node's reported storage meets a [`RetainedHistoryRequirement`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetainedHistoryVerdict {
    /// The node is an archive, or its retained bodies start at or below the
    /// recovery floor.
    Covered,
    /// The node prunes and no READY store exists to follow.
    PrunedWithoutStore,
    /// The node prunes past what the store needs, or its horizon cannot be
    /// verified.
    Shortfall(RetainedHistoryShortfall),
    /// The node did not report its storage mode, which proves nothing.
    Unreported,
}

/// Evidence that a pruned validator cannot serve the store's recovery
/// interval.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetainedHistoryShortfall {
    /// The node reports pruned storage without a horizon at or below its
    /// tip.
    HorizonUnverifiable {
        /// Lowest height the node must retain.
        required_recovery_floor: BlockHeight,
    },
    /// The node's retained bodies start above the recovery floor.
    HorizonAboveRecoveryFloor {
        /// Start of the node's contiguous retained bodies.
        earliest_retained_height: BlockHeight,
        /// Lowest height the node must retain.
        required_recovery_floor: BlockHeight,
    },
    /// The node stopped reporting its storage mode while ingest followed it.
    StorageModeUnreported {
        /// Lowest height the node must retain.
        required_recovery_floor: BlockHeight,
    },
}

impl RetainedHistoryShortfall {
    /// Stable label used in logs and metrics.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::HorizonUnverifiable { .. } => "prune_horizon_unverifiable",
            Self::HorizonAboveRecoveryFloor { .. } => "prune_horizon_above_recovery_floor",
            Self::StorageModeUnreported { .. } => "storage_mode_unreported",
        }
    }

    /// Start of the node's retained bodies, when it reported one it could
    /// verify.
    #[must_use]
    pub const fn earliest_retained_height(self) -> Option<BlockHeight> {
        match self {
            Self::HorizonAboveRecoveryFloor {
                earliest_retained_height,
                ..
            } => Some(earliest_retained_height),
            Self::HorizonUnverifiable { .. } | Self::StorageModeUnreported { .. } => None,
        }
    }

    /// Lowest height the node must retain.
    #[must_use]
    pub const fn required_recovery_floor(self) -> BlockHeight {
        match self {
            Self::HorizonUnverifiable {
                required_recovery_floor,
            }
            | Self::HorizonAboveRecoveryFloor {
                required_recovery_floor,
                ..
            }
            | Self::StorageModeUnreported {
                required_recovery_floor,
            } => required_recovery_floor,
        }
    }

    /// Readiness of a writer that cannot follow because of this shortfall.
    #[must_use]
    pub fn readiness_state(self) -> ReadinessState {
        ReadinessState::node_retained_history_insufficient(
            self.earliest_retained_height().map(BlockHeight::value),
            self.required_recovery_floor().value(),
        )
    }
}

impl fmt::Display for RetainedHistoryShortfall {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let floor = self.required_recovery_floor().value();
        match self {
            Self::HorizonUnverifiable { .. } => write!(
                formatter,
                "the node reports pruned storage without a verifiable prune horizon; the store needs block bodies from height {floor}"
            ),
            Self::HorizonAboveRecoveryFloor {
                earliest_retained_height,
                ..
            } => write!(
                formatter,
                "the node retains block bodies from height {}, above the store's recovery floor {floor}",
                earliest_retained_height.value()
            ),
            Self::StorageModeUnreported { .. } => write!(
                formatter,
                "the node stopped reporting its storage mode; the store needs block bodies from height {floor}"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FLOOR: BlockHeight = BlockHeight::new(1_900);

    fn pruned_from(height: u32) -> NodeStorageMode {
        NodeStorageMode::Pruned {
            earliest_retained_height: BlockHeight::new(height),
        }
    }

    #[test]
    fn a_horizon_at_the_floor_is_covered_and_one_above_it_is_a_shortfall() {
        let requirement = RetainedHistoryRequirement::RecoveryFloor(FLOOR);

        assert_eq!(
            requirement.verdict(pruned_from(1_900)),
            RetainedHistoryVerdict::Covered
        );
        assert_eq!(
            requirement.verdict(pruned_from(0)),
            RetainedHistoryVerdict::Covered
        );
        assert_eq!(
            requirement.verdict(pruned_from(1_901)),
            RetainedHistoryVerdict::Shortfall(
                RetainedHistoryShortfall::HorizonAboveRecoveryFloor {
                    earliest_retained_height: BlockHeight::new(1_901),
                    required_recovery_floor: FLOOR,
                }
            )
        );
    }

    #[test]
    fn an_unverifiable_horizon_never_covers_a_floor() {
        assert_eq!(
            RetainedHistoryRequirement::RecoveryFloor(FLOOR)
                .verdict(NodeStorageMode::PrunedHorizonUnverifiable),
            RetainedHistoryVerdict::Shortfall(RetainedHistoryShortfall::HorizonUnverifiable {
                required_recovery_floor: FLOOR,
            })
        );
    }

    #[test]
    fn construction_admits_only_an_archive() {
        let requirement = RetainedHistoryRequirement::Archive;

        assert_eq!(
            requirement.verdict(NodeStorageMode::Archive),
            RetainedHistoryVerdict::Covered
        );
        for pruned in [pruned_from(0), NodeStorageMode::PrunedHorizonUnverifiable] {
            assert_eq!(
                requirement.verdict(pruned),
                RetainedHistoryVerdict::PrunedWithoutStore
            );
        }
    }

    #[test]
    fn an_unreported_storage_mode_proves_nothing() {
        for requirement in [
            RetainedHistoryRequirement::Archive,
            RetainedHistoryRequirement::RecoveryFloor(FLOOR),
        ] {
            assert_eq!(
                requirement.verdict(NodeStorageMode::Unreported),
                RetainedHistoryVerdict::Unreported
            );
        }
    }

    #[test]
    fn the_floor_keeps_one_reorg_window_below_the_settled_tip() {
        assert_eq!(
            required_recovery_floor(BlockHeight::new(2_000), 100, BlockHeight::new(1)),
            BlockHeight::new(1_900)
        );
    }

    #[test]
    fn the_floor_clamps_to_the_first_retained_height_on_a_short_chain() {
        assert_eq!(
            required_recovery_floor(BlockHeight::new(60), 100, BlockHeight::new(1)),
            BlockHeight::new(1)
        );
        assert_eq!(
            required_recovery_floor(BlockHeight::new(2_000), 100, BlockHeight::new(1_950)),
            BlockHeight::new(1_950)
        );
    }

    #[test]
    fn a_shortfall_reports_both_heights_to_readiness() {
        let shortfall = RetainedHistoryShortfall::HorizonAboveRecoveryFloor {
            earliest_retained_height: BlockHeight::new(1_901),
            required_recovery_floor: FLOOR,
        };

        assert_eq!(
            shortfall.readiness_state().cause,
            zinder_runtime::ReadinessCause::NodeRetainedHistoryInsufficient {
                earliest_retained_height: Some(1_901),
                required_recovery_floor: 1_900,
            }
        );
        assert_eq!(
            RetainedHistoryShortfall::HorizonUnverifiable {
                required_recovery_floor: FLOOR
            }
            .readiness_state()
            .cause,
            zinder_runtime::ReadinessCause::NodeRetainedHistoryInsufficient {
                earliest_retained_height: None,
                required_recovery_floor: 1_900,
            }
        );
    }
}
