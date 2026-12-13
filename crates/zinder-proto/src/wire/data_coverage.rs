//! Data-coverage wire codec.
//!
//! Maps [`zinder_core::DataClass`] and [`zinder_core::ChainCoverage`] to the
//! `zinder.v1.chain` coverage messages carried on `ChainView.coverage`.

use thiserror::Error;
use zinder_core::wire::{decode_rpc_block_hash_hex, encode_rpc_block_hash_hex};
use zinder_core::{BlockHeight, BlockId, ChainCoverage, DataClass, HistoryRetention};

use crate::v1::chain;

/// Translates a native data class into the wire enum.
///
/// A class this build has no wire value for encodes as `UNSPECIFIED`, which
/// every decoder treats as not covered.
#[must_use]
pub const fn encode_data_class(class: DataClass) -> chain::DataClass {
    match class {
        DataClass::BlockHeaders => chain::DataClass::BlockHeaders,
        DataClass::CompactBlocks => chain::DataClass::CompactBlocks,
        DataClass::FullBlocks => chain::DataClass::FullBlocks,
        DataClass::TreeStates => chain::DataClass::TreeStates,
        DataClass::PostQuantumData => chain::DataClass::PostQuantumData,
        DataClass::TransparentAddressIndex => chain::DataClass::TransparentAddressIndex,
        _ => chain::DataClass::Unspecified,
    }
}

/// Translates a generated data-class value into the native class.
///
/// Returns `None` for `UNSPECIFIED` and for values this build does not know.
/// A consumer treats such a class as not covered.
#[must_use]
pub fn decode_data_class(wire_data_class: i32) -> Option<DataClass> {
    match chain::DataClass::try_from(wire_data_class).ok()? {
        chain::DataClass::BlockHeaders => Some(DataClass::BlockHeaders),
        chain::DataClass::CompactBlocks => Some(DataClass::CompactBlocks),
        chain::DataClass::FullBlocks => Some(DataClass::FullBlocks),
        chain::DataClass::TreeStates => Some(DataClass::TreeStates),
        chain::DataClass::PostQuantumData => Some(DataClass::PostQuantumData),
        chain::DataClass::TransparentAddressIndex => Some(DataClass::TransparentAddressIndex),
        chain::DataClass::Unspecified => None,
    }
}

/// Translates a native history retention into the wire enum.
#[must_use]
pub const fn encode_history_retention(retention: HistoryRetention) -> chain::HistoryRetention {
    match retention {
        HistoryRetention::FromGenesis => chain::HistoryRetention::FromGenesis,
        HistoryRetention::FromCheckpoint => chain::HistoryRetention::FromCheckpoint,
        _ => chain::HistoryRetention::Unspecified,
    }
}

/// Translates a generated history-retention value into the native retention.
///
/// Returns `None` for `UNSPECIFIED` and for values this build does not know.
#[must_use]
pub fn decode_history_retention(wire_history_retention: i32) -> Option<HistoryRetention> {
    match chain::HistoryRetention::try_from(wire_history_retention).ok()? {
        chain::HistoryRetention::FromGenesis => Some(HistoryRetention::FromGenesis),
        chain::HistoryRetention::FromCheckpoint => Some(HistoryRetention::FromCheckpoint),
        chain::HistoryRetention::Unspecified => None,
    }
}

/// Encodes the coverage one read states.
#[must_use]
pub fn chain_coverage_message(coverage: &ChainCoverage) -> chain::ChainCoverage {
    let sealing = Some(coverage.sealed_tip().map_or(
        chain::chain_coverage::Sealing::NothingSealed(chain::NothingSealed {}),
        |sealed_tip| {
            chain::chain_coverage::Sealing::SealedTip(chain::BlockId {
                height: sealed_tip.height.value(),
                block_hash: encode_rpc_block_hash_hex(sealed_tip.hash),
            })
        },
    ));
    let event_floors = [
        (
            chain::ChainEventStreamFamily::Visible,
            coverage.visible_event_floor(),
        ),
        (
            chain::ChainEventStreamFamily::Settled,
            coverage.settled_event_floor(),
        ),
    ]
    .into_iter()
    .filter_map(|(family, floor)| {
        floor.map(|oldest_retained_event_sequence| chain::ChainEventFloor {
            family: family.into(),
            oldest_retained_event_sequence,
        })
    })
    .collect();
    chain::ChainCoverage {
        history_floor_height: coverage.history_floor().value(),
        classes: coverage
            .classes()
            .map(|(class, first_height)| chain::DataClassCoverage {
                data_class: encode_data_class(class).into(),
                first_height: first_height.value(),
            })
            .collect(),
        sealing,
        event_floors,
    }
}

/// Decodes the coverage one read states.
///
/// A class this build does not know is skipped, so it stays not covered.
///
/// # Errors
///
/// Returns [`ChainCoverageWireError`] when the message states no sealing, has
/// a malformed sealed tip, or repeats a class or family.
pub fn chain_coverage_from_message(
    message: &chain::ChainCoverage,
) -> Result<ChainCoverage, ChainCoverageWireError> {
    let sealed_tip = match message
        .sealing
        .as_ref()
        .ok_or(ChainCoverageWireError::SealingNotStated)?
    {
        chain::chain_coverage::Sealing::NothingSealed(_) => None,
        chain::chain_coverage::Sealing::SealedTip(block) => Some(BlockId::new(
            BlockHeight::new(block.height),
            decode_rpc_block_hash_hex(&block.block_hash)
                .map_err(|_| ChainCoverageWireError::MalformedSealedTip)?,
        )),
    };
    let mut coverage =
        ChainCoverage::new(BlockHeight::new(message.history_floor_height), sealed_tip);
    for class_coverage in &message.classes {
        let Some(class) = decode_data_class(class_coverage.data_class) else {
            continue;
        };
        if coverage.first_height(class).is_some() {
            return Err(ChainCoverageWireError::RepeatedEntry);
        }
        coverage = coverage.with_class(class, BlockHeight::new(class_coverage.first_height));
    }
    for floor in &message.event_floors {
        let sequence = floor.oldest_retained_event_sequence;
        coverage = match chain::ChainEventStreamFamily::try_from(floor.family) {
            Ok(chain::ChainEventStreamFamily::Visible) => {
                if coverage.visible_event_floor().is_some() {
                    return Err(ChainCoverageWireError::RepeatedEntry);
                }
                coverage.with_visible_event_floor(sequence)
            }
            Ok(chain::ChainEventStreamFamily::Settled) => {
                if coverage.settled_event_floor().is_some() {
                    return Err(ChainCoverageWireError::RepeatedEntry);
                }
                coverage.with_settled_event_floor(sequence)
            }
            Err(_) => coverage,
        };
    }
    Ok(coverage)
}

/// A `ChainCoverage` message that cannot be decoded.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[non_exhaustive]
pub enum ChainCoverageWireError {
    /// The message sets neither `sealed_tip` nor `nothing_sealed`.
    #[error("chain coverage does not state its sealing")]
    SealingNotStated,
    /// The sealed tip's block hash is not 64 hex characters.
    #[error("chain coverage sealed tip has a malformed block hash")]
    MalformedSealedTip,
    /// A data class or event family appears more than once.
    #[error("chain coverage repeats a data class or event family")]
    RepeatedEntry,
}

#[cfg(test)]
mod tests {
    use zinder_core::BlockHash;

    use super::*;

    #[test]
    fn every_data_class_round_trips() {
        for class in DataClass::ALL {
            assert_eq!(
                decode_data_class(encode_data_class(class).into()),
                Some(class)
            );
        }
        assert_eq!(
            decode_data_class(chain::DataClass::Unspecified.into()),
            None
        );
        assert_eq!(decode_data_class(9_999), None);
    }

    #[test]
    fn every_history_retention_round_trips() {
        for retention in [
            HistoryRetention::FromGenesis,
            HistoryRetention::FromCheckpoint,
        ] {
            assert_eq!(
                decode_history_retention(encode_history_retention(retention).into()),
                Some(retention)
            );
        }
        assert_eq!(
            decode_history_retention(chain::HistoryRetention::Unspecified.into()),
            None
        );
    }

    #[test]
    fn chain_coverage_round_trips() -> Result<(), ChainCoverageWireError> {
        let sealed = BlockId::new(BlockHeight::new(4_096), BlockHash::from_bytes([7; 32]));
        let coverage = ChainCoverage::new(BlockHeight::new(1), Some(sealed))
            .with_class(DataClass::BlockHeaders, BlockHeight::new(1))
            .with_class(DataClass::FullBlocks, BlockHeight::new(1))
            .with_visible_event_floor(3)
            .with_settled_event_floor(3);

        assert_eq!(
            chain_coverage_from_message(&chain_coverage_message(&coverage))?,
            coverage
        );
        let nothing_sealed = ChainCoverage::new(BlockHeight::new(9), None);
        assert_eq!(
            chain_coverage_from_message(&chain_coverage_message(&nothing_sealed))?,
            nothing_sealed
        );
        Ok(())
    }

    #[test]
    fn coverage_without_sealing_is_rejected() {
        let mut message = chain_coverage_message(&ChainCoverage::new(BlockHeight::new(1), None));
        message.sealing = None;

        assert_eq!(
            chain_coverage_from_message(&message),
            Err(ChainCoverageWireError::SealingNotStated)
        );
    }

    #[test]
    fn unknown_classes_stay_uncovered_and_repeats_are_rejected() {
        let mut message = chain_coverage_message(
            &ChainCoverage::new(BlockHeight::new(1), None)
                .with_class(DataClass::TreeStates, BlockHeight::new(1)),
        );
        message.classes.push(chain::DataClassCoverage {
            data_class: 9_999,
            first_height: 1,
        });
        assert_eq!(
            chain_coverage_from_message(&message).map(|coverage| coverage.classes().count()),
            Ok(1)
        );

        message.classes.push(chain::DataClassCoverage {
            data_class: chain::DataClass::TreeStates.into(),
            first_height: 2,
        });
        assert_eq!(
            chain_coverage_from_message(&message),
            Err(ChainCoverageWireError::RepeatedEntry)
        );
    }

    #[test]
    fn a_malformed_sealed_tip_and_repeated_event_floors_are_rejected() {
        let sealed = BlockId::new(BlockHeight::new(4_096), BlockHash::from_bytes([7; 32]));
        let mut malformed_tip =
            chain_coverage_message(&ChainCoverage::new(BlockHeight::new(1), Some(sealed)));
        if let Some(chain::chain_coverage::Sealing::SealedTip(block)) =
            malformed_tip.sealing.as_mut()
        {
            block.block_hash = "07".to_owned();
        }
        assert_eq!(
            chain_coverage_from_message(&malformed_tip),
            Err(ChainCoverageWireError::MalformedSealedTip)
        );

        let mut repeated_floor = chain_coverage_message(
            &ChainCoverage::new(BlockHeight::new(1), None).with_settled_event_floor(3),
        );
        repeated_floor.event_floors.push(chain::ChainEventFloor {
            family: chain::ChainEventStreamFamily::Settled.into(),
            oldest_retained_event_sequence: 4,
        });
        assert_eq!(
            chain_coverage_from_message(&repeated_floor),
            Err(ChainCoverageWireError::RepeatedEntry)
        );
    }
}
