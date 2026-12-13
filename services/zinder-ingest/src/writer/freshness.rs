//! The canonical writer's freshness attestation.
//!
//! The writer writes its admission after every node observation, so the
//! admission's cause and the time it was written date what the writer last
//! confirmed about its node. Readers relay this attestation: over `RocksDB`
//! through `WriterStatus`, and over `PostgreSQL` from the row the writer
//! publishes.

use std::time::{Duration, Instant, SystemTime};

use zinder_core::{
    BlockHeight, BlockId, ChainEpoch, ChainFreshness, ChainFreshnessState, UpstreamHeights,
};
use zinder_runtime::{ComposedReadiness, ReadinessCause, ReadinessState};

/// One freshness observation and when the writer made it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WriterAttestation {
    state: ChainFreshnessState,
    observed: Instant,
    confirmed_block: Option<BlockId>,
    upstream: UpstreamHeights,
}

impl WriterAttestation {
    /// Reads the writer's latest observation, or `None` before the writer
    /// has made one.
    ///
    /// A parked writer stops observing its node but is alive to answer, so
    /// its observation is dated now.
    pub(crate) fn observe(
        readiness: &ComposedReadiness,
        chain_epoch: Option<ChainEpoch>,
        upstream: UpstreamHeights,
    ) -> Option<Self> {
        let (admission, written_at) = readiness.admission_observation();
        let state = freshness_state(&admission, chain_epoch);
        let observed = if state == ChainFreshnessState::Parked {
            Instant::now()
        } else {
            written_at?
        };
        Some(Self {
            state,
            observed,
            confirmed_block: chain_epoch.map(|chain_epoch| {
                BlockId::new(chain_epoch.visible_tip_height, chain_epoch.visible_tip_hash)
            }),
            upstream,
        })
    }

    /// Time since the observation.
    pub(crate) fn age(&self) -> Duration {
        self.observed.elapsed()
    }

    /// The attestation, dated by the writer's wall clock.
    pub(crate) fn freshness(&self) -> ChainFreshness {
        let age = self.age();
        let now = SystemTime::now();
        ChainFreshness::observed(
            self.state,
            now.checked_sub(age).unwrap_or(now),
            age,
            self.confirmed_block,
            self.upstream,
        )
    }
}

/// Node heights an `UpstreamTip` reports, as freshness upstream heights.
pub(crate) fn upstream_heights(committed: Option<u32>, estimated: Option<u32>) -> UpstreamHeights {
    UpstreamHeights {
        committed_height: committed.map(BlockHeight::new),
        estimated_height: estimated.map(BlockHeight::new),
    }
}

/// Maps the writer's admission to the freshness state it attests.
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "Only causes a canonical writer publishes as its admission confirm or deny freshness; every other cause attests nothing."
)]
fn freshness_state(
    admission: &ReadinessState,
    chain_epoch: Option<ChainEpoch>,
) -> ChainFreshnessState {
    match &admission.cause {
        ReadinessCause::Ready | ReadinessCause::CursorAtRisk { .. } => {
            let committed_node_tip = chain_epoch.is_some_and(|chain_epoch| {
                admission
                    .target_height
                    .is_none_or(|target| target <= chain_epoch.visible_tip_height.value())
            });
            if committed_node_tip {
                ChainFreshnessState::Current
            } else {
                ChainFreshnessState::CatchingUp
            }
        }
        ReadinessCause::Syncing { .. } | ReadinessCause::UpstreamNotReady(_) => {
            ChainFreshnessState::CatchingUp
        }
        ReadinessCause::NodeUnavailable(_) | ReadinessCause::NodeCapabilityMissing { .. } => {
            ChainFreshnessState::Disconnected
        }
        ReadinessCause::CanonicalTipUnconfirmed => ChainFreshnessState::AwaitingReplacement,
        ReadinessCause::ReorgWindowExceeded { .. }
        | ReadinessCause::UpgradeNotDecodable { .. }
        | ReadinessCause::NodeRetainedHistoryInsufficient { .. } => ChainFreshnessState::Parked,
        _ => ChainFreshnessState::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, ChainEpochId, ChainTipMetadata, Network,
        UnixTimestampMillis,
    };
    use zinder_runtime::NodeUnavailableDetail;

    use super::*;

    fn epoch_at(visible_tip: u32) -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(1),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(visible_tip),
            visible_tip_hash: BlockHash::from_bytes([0x0a; 32]),
            settled_tip_height: BlockHeight::new(1),
            settled_tip_hash: BlockHash::from_bytes([0x01; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(20),
            tip_metadata: ChainTipMetadata::new(0, 0, 0),
            created_at: UnixTimestampMillis::new(0),
        }
    }

    #[test]
    fn a_ready_writer_is_current_only_at_the_node_tip_it_committed() {
        let at_tip = ReadinessState::ready_with_target(Some(10), Some(10));
        let behind = ReadinessState::ready_with_target(Some(10), Some(12));
        assert_eq!(
            freshness_state(&at_tip, Some(epoch_at(10))),
            ChainFreshnessState::Current
        );
        assert_eq!(
            freshness_state(&behind, Some(epoch_at(10))),
            ChainFreshnessState::CatchingUp
        );
        assert_eq!(
            freshness_state(&at_tip, None),
            ChainFreshnessState::CatchingUp,
            "a writer with no committed epoch confirms no block"
        );
    }

    #[test]
    fn each_writer_condition_maps_to_the_state_it_attests() {
        let epoch = Some(epoch_at(10));
        let cases = [
            (
                ReadinessState::syncing(Some(2), Some(10), Some(12)),
                ChainFreshnessState::CatchingUp,
            ),
            (
                ReadinessState::not_ready(ReadinessCause::NodeUnavailable(
                    NodeUnavailableDetail::first_iteration(
                        "node_unreachable",
                        "connection refused",
                    ),
                )),
                ChainFreshnessState::Disconnected,
            ),
            (
                ReadinessState::not_ready(ReadinessCause::CanonicalTipUnconfirmed),
                ChainFreshnessState::AwaitingReplacement,
            ),
            (
                ReadinessState::not_ready(ReadinessCause::ReorgWindowExceeded {
                    depth: 120,
                    configured: 100,
                    covered: None,
                }),
                ChainFreshnessState::Parked,
            ),
            (ReadinessState::starting(), ChainFreshnessState::Unknown),
        ];
        for (admission, expected) in cases {
            assert_eq!(
                freshness_state(&admission, epoch),
                expected,
                "{:?}",
                admission.cause
            );
        }
    }

    #[test]
    fn an_attestation_is_dated_by_its_age() {
        let attestation = WriterAttestation {
            state: ChainFreshnessState::Current,
            observed: Instant::now(),
            confirmed_block: Some(BlockId::new(
                BlockHeight::new(10),
                BlockHash::from_bytes([0x0a; 32]),
            )),
            upstream: upstream_heights(Some(10), Some(11)),
        };
        let freshness = attestation.freshness();
        let age = freshness.age.unwrap_or(Duration::MAX);
        assert!(age < Duration::from_secs(5), "{age:?}");
        let observed_at = freshness.observed_at.unwrap_or(SystemTime::UNIX_EPOCH);
        let since = SystemTime::now()
            .duration_since(observed_at)
            .unwrap_or(Duration::MAX);
        assert!(since >= age && since < Duration::from_secs(5), "{since:?}");
        assert_eq!(freshness.confirmed_block, attestation.confirmed_block);
        assert_eq!(
            freshness.upstream.estimated_height,
            Some(BlockHeight::new(11))
        );
    }
}
