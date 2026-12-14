use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, ChainCoverage, ChainEpoch, DataClass, HistoryRetention,
};

use crate::Capability;

/// Data a chain snapshot covers, as the server stated it for the snapshot's
/// epoch.
///
/// Coverage is unknown when the server stated none: the endpoint lacks
/// [`crate::Capability::DataCoverage`], the reader that answered could not
/// vouch for the epoch, or the statement contradicted the epoch. Unknown
/// coverage fails every check, so missing metadata never reads as complete
/// data.
///
/// # Examples
///
/// ```no_run
/// # use zinder_client::{BlockHeight, BlockHeightRange, ChainIndex, DataClass, IndexerError};
/// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
/// let snapshot = client.snapshot().await?;
/// let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(100));
/// snapshot
///     .coverage()
///     .require(&[DataClass::CompactBlocks, DataClass::TreeStates], range)?;
/// # Ok(()) }
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DataCoverage {
    visible_tip_height: BlockHeight,
    stated: Option<ChainCoverage>,
}

impl DataCoverage {
    /// Coverage the server did not state for `chain_epoch`.
    #[must_use]
    pub const fn unknown(chain_epoch: &ChainEpoch) -> Self {
        Self {
            visible_tip_height: chain_epoch.visible_tip_height,
            stated: None,
        }
    }

    /// Coverage of a response that names no chain epoch, which fails every
    /// check.
    #[cfg(feature = "remote")]
    pub(crate) const fn without_epoch() -> Self {
        Self {
            visible_tip_height: BlockHeight::new(0),
            stated: None,
        }
    }

    /// Coverage the server stated for `chain_epoch`.
    ///
    /// A statement that contradicts the epoch, such as a sealed tip above
    /// the settled tip, is unknown.
    #[must_use]
    pub fn stated(chain_epoch: &ChainEpoch, coverage: ChainCoverage) -> Self {
        Self {
            visible_tip_height: chain_epoch.visible_tip_height,
            stated: coverage.check_against(chain_epoch).ok().map(|()| coverage),
        }
    }

    /// Returns the coverage the server stated, or `None` when it is unknown.
    #[must_use]
    pub const fn chain_coverage(&self) -> Option<ChainCoverage> {
        self.stated
    }

    /// Checks that every class in `classes` covers every height in `range`.
    ///
    /// A class covers the heights from its first height through the
    /// snapshot's visible tip.
    ///
    /// # Errors
    ///
    /// Returns [`CoverageError`] naming the first class or bound that fails,
    /// and [`CoverageError::Unknown`] when the server stated no coverage.
    pub fn require(
        &self,
        classes: &[DataClass],
        range: BlockHeightRange,
    ) -> Result<(), CoverageError> {
        let coverage = self.stated.ok_or(CoverageError::Unknown)?;
        for &class in classes {
            let first_height = coverage
                .first_height(class)
                .ok_or(CoverageError::ClassNotServed { class })?;
            if range.start > range.end {
                continue;
            }
            if range.end > self.visible_tip_height {
                return Err(CoverageError::AboveVisibleTip {
                    visible_tip_height: self.visible_tip_height,
                    requested: range,
                });
            }
            if range.start < first_height {
                return Err(CoverageError::BelowFirstHeight {
                    class,
                    first_height,
                    requested: range,
                });
            }
        }
        Ok(())
    }

    /// Returns the highest sealed block in the snapshot's epoch, or `None`
    /// when nothing is sealed.
    ///
    /// Sealed blocks are settled and stored in immutable segments.
    ///
    /// # Errors
    ///
    /// Returns [`CoverageError::Unknown`] when the server stated no coverage.
    pub fn sealed_tip(&self) -> Result<Option<BlockId>, CoverageError> {
        self.stated
            .map(|coverage| coverage.sealed_tip())
            .ok_or(CoverageError::Unknown)
    }
}

/// Data classes an endpoint serves, as it advertises in
/// [`crate::ServerInfo::data_coverage`].
///
/// The policy describes the endpoint. [`DataCoverage`] states what a given
/// chain epoch covers.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct DataCoveragePolicy {
    /// Data classes the endpoint serves.
    pub served_classes: Vec<DataClass>,
    /// Where the endpoint's history starts, or `None` for a value this
    /// client does not know.
    pub history_retention: Option<HistoryRetention>,
    /// Methods whose responses leave out some data classes.
    pub method_omissions: Vec<MethodOmission>,
}

/// Data classes that one method leaves out of its responses.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct MethodOmission {
    /// Capability of the method.
    pub capability: Capability,
    /// Classes the method's responses omit.
    pub omitted_classes: Vec<DataClass>,
}

impl DataCoveragePolicy {
    /// Creates a policy.
    #[must_use]
    pub const fn new(
        served_classes: Vec<DataClass>,
        history_retention: Option<HistoryRetention>,
        method_omissions: Vec<MethodOmission>,
    ) -> Self {
        Self {
            served_classes,
            history_retention,
            method_omissions,
        }
    }
}

impl MethodOmission {
    /// Creates a method omission.
    #[must_use]
    pub const fn new(capability: Capability, omitted_classes: Vec<DataClass>) -> Self {
        Self {
            capability,
            omitted_classes,
        }
    }
}

/// Requested data that a snapshot's [`DataCoverage`] does not cover.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum CoverageError {
    /// The server stated no coverage for the snapshot's epoch.
    ///
    /// Query an endpoint that advertises [`crate::Capability::DataCoverage`].
    #[error("the server stated no data coverage for this chain epoch")]
    Unknown,

    /// The server does not serve this data class.
    #[error("the server does not serve {class:?}")]
    ClassNotServed {
        /// Class the server does not serve.
        class: DataClass,
    },

    /// The requested range starts below the class's first covered height.
    #[error(
        "{class:?} starts at height {}, above the requested start {}",
        first_height.value(),
        requested.start.value()
    )]
    BelowFirstHeight {
        /// Class that starts above the requested range.
        class: DataClass,
        /// First height the class covers.
        first_height: BlockHeight,
        /// Range the caller requested.
        requested: BlockHeightRange,
    },

    /// The requested range ends above the snapshot's visible tip.
    #[error(
        "the requested range ends at height {}, above the visible tip {}",
        requested.end.value(),
        visible_tip_height.value()
    )]
    AboveVisibleTip {
        /// Visible tip of the snapshot's epoch.
        visible_tip_height: BlockHeight,
        /// Range the caller requested.
        requested: BlockHeightRange,
    },
}

#[cfg(test)]
mod tests {
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, ChainEpochId, ChainTipMetadata, Network,
        UnixTimestampMillis,
    };

    use super::*;

    fn epoch() -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(7),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(100),
            visible_tip_hash: BlockHash::from_bytes([2; 32]),
            settled_tip_height: BlockHeight::new(90),
            settled_tip_hash: BlockHash::from_bytes([1; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(0),
        }
    }

    fn range(start: u32, end: u32) -> BlockHeightRange {
        BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end))
    }

    fn compact_blocks_from(first_height: u32) -> ChainCoverage {
        ChainCoverage::new(BlockHeight::new(1), None)
            .with_class(DataClass::CompactBlocks, BlockHeight::new(first_height))
    }

    #[test]
    fn unknown_coverage_fails_every_check() {
        let coverage = DataCoverage::unknown(&epoch());

        assert_eq!(
            coverage.require(&[DataClass::CompactBlocks], range(1, 10)),
            Err(CoverageError::Unknown)
        );
        assert_eq!(
            coverage.require(&[], range(1, 10)),
            Err(CoverageError::Unknown)
        );
        assert_eq!(coverage.sealed_tip(), Err(CoverageError::Unknown));
        assert_eq!(coverage.chain_coverage(), None);
    }

    #[test]
    fn stated_coverage_that_contradicts_the_epoch_is_unknown() {
        let above_settled = BlockId::new(BlockHeight::new(95), BlockHash::from_bytes([3; 32]));
        let coverage = DataCoverage::stated(
            &epoch(),
            ChainCoverage::new(BlockHeight::new(1), Some(above_settled)),
        );

        assert_eq!(coverage.sealed_tip(), Err(CoverageError::Unknown));
    }

    #[test]
    fn require_checks_each_class_against_its_first_height_and_the_visible_tip() {
        let coverage = DataCoverage::stated(&epoch(), compact_blocks_from(10));

        assert_eq!(
            coverage.require(&[DataClass::CompactBlocks], range(10, 100)),
            Ok(())
        );
        assert_eq!(
            coverage.require(&[DataClass::CompactBlocks], range(9, 20)),
            Err(CoverageError::BelowFirstHeight {
                class: DataClass::CompactBlocks,
                first_height: BlockHeight::new(10),
                requested: range(9, 20),
            })
        );
        assert_eq!(
            coverage.require(&[DataClass::CompactBlocks], range(10, 101)),
            Err(CoverageError::AboveVisibleTip {
                visible_tip_height: BlockHeight::new(100),
                requested: range(10, 101),
            })
        );
        assert_eq!(
            coverage.require(
                &[DataClass::CompactBlocks, DataClass::PostQuantumData],
                range(10, 20)
            ),
            Err(CoverageError::ClassNotServed {
                class: DataClass::PostQuantumData
            })
        );
    }

    #[test]
    fn an_empty_range_needs_only_served_classes() {
        let coverage = DataCoverage::stated(&epoch(), compact_blocks_from(10));
        let empty = BlockHeightRange::empty_at(BlockHeight::new(200));

        assert_eq!(coverage.require(&[DataClass::CompactBlocks], empty), Ok(()));
        assert_eq!(
            coverage.require(&[DataClass::FullBlocks], empty),
            Err(CoverageError::ClassNotServed {
                class: DataClass::FullBlocks
            })
        );
    }

    #[test]
    fn sealed_tip_separates_nothing_sealed_from_unknown() {
        let sealed = BlockId::new(BlockHeight::new(64), BlockHash::from_bytes([4; 32]));

        assert_eq!(
            DataCoverage::stated(&epoch(), compact_blocks_from(1)).sealed_tip(),
            Ok(None)
        );
        assert_eq!(
            DataCoverage::stated(
                &epoch(),
                ChainCoverage::new(BlockHeight::new(1), Some(sealed))
            )
            .sealed_tip(),
            Ok(Some(sealed))
        );
    }
}
