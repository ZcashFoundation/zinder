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
use zinder_proto::v1::ops;
use zinder_runtime::{ComposedReadiness, ReadinessCause, ReadinessInput, ReadinessState};
use zinder_source::upstream_health_shows_node_behind_peers;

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
    /// `tip_confirmed` is false while the writer has not confirmed that its
    /// node still holds the visible tip, such as after switching to a node
    /// that diverged from it. A recorded `upstream_tip_regressed` outranks
    /// outages and upgrade parks so a subsequent outage never clears the
    /// regression row on PostgreSQL readers. A reorg halt outranks everything.
    pub(crate) fn observe(
        readiness: &ComposedReadiness,
        chain_epoch: Option<ChainEpoch>,
        upstream: UpstreamHeights,
        (tip_confirmed, upstream_tip_regressed): (bool, Option<ops::UpstreamTipRegressedDetail>),
    ) -> Option<Self> {
        let (admission, written_at) = readiness.admission_observation();
        if matches!(admission.cause, ReadinessCause::ReorgWindowExceeded { .. }) {
            return Some(Self {
                state: ChainFreshnessState::Parked,
                observed: written_at.unwrap_or_else(Instant::now),
                confirmed_block: chain_epoch.map(|chain_epoch| {
                    BlockId::new(chain_epoch.visible_tip_height, chain_epoch.visible_tip_hash)
                }),
                upstream,
            });
        }
        if let Some(detail) = upstream_tip_regressed {
            return Some(Self {
                state: ChainFreshnessState::AwaitingReplacement,
                observed: written_at.unwrap_or_else(Instant::now),
                confirmed_block: None,
                upstream: UpstreamHeights {
                    committed_height: Some(BlockHeight::new(detail.observed_tip_height)),
                    estimated_height: None,
                },
            });
        }
        let state = if readiness.writer_upgrade_park().is_some() {
            ChainFreshnessState::Parked
        } else {
            freshness_state(
                &admission,
                readiness.input_cause(ReadinessInput::NodeSource).as_ref(),
                chain_epoch,
                tip_confirmed,
            )
        };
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

/// Maps the writer's admission, its node-health input, and its tip
/// confirmation to the freshness state it attests.
///
/// A halt outranks every node condition, and an unreachable node outranks
/// an unconfirmed tip. A writer at its node's tip is only current when the
/// node is not behind its peers: a node's tip-age report alone does not
/// count, because a quiet chain raises it too.
fn freshness_state(
    admission: &ReadinessState,
    node_source: Option<&ReadinessCause>,
    chain_epoch: Option<ChainEpoch>,
    tip_confirmed: bool,
) -> ChainFreshnessState {
    let attested = admission_state(admission, chain_epoch);
    if matches!(
        attested,
        ChainFreshnessState::Parked
            | ChainFreshnessState::Unknown
            | ChainFreshnessState::Disconnected
    ) {
        return attested;
    }
    if node_source.is_some_and(node_unreachable) {
        return ChainFreshnessState::Disconnected;
    }
    if !tip_confirmed {
        return ChainFreshnessState::AwaitingReplacement;
    }
    if attested == ChainFreshnessState::Current && node_source.is_some_and(node_behind_peers) {
        return ChainFreshnessState::CatchingUp;
    }
    attested
}

/// Maps the writer's admission alone to the freshness state it attests.
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "Only causes a canonical writer publishes as its admission confirm or deny freshness; every other cause attests nothing."
)]
fn admission_state(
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
        cause if node_unreachable(cause) => ChainFreshnessState::Disconnected,
        ReadinessCause::CanonicalTipUnconfirmed | ReadinessCause::UpstreamTipRegressed { .. } => {
            ChainFreshnessState::AwaitingReplacement
        }
        ReadinessCause::ReorgWindowExceeded { .. }
        | ReadinessCause::UpgradeNotDecodable { .. }
        | ReadinessCause::NodeRetainedHistoryInsufficient { .. } => ChainFreshnessState::Parked,
        _ => ChainFreshnessState::Unknown,
    }
}

fn node_unreachable(cause: &ReadinessCause) -> bool {
    matches!(
        cause,
        ReadinessCause::NodeUnavailable(_) | ReadinessCause::NodeCapabilityMissing { .. }
    )
}

fn node_behind_peers(cause: &ReadinessCause) -> bool {
    matches!(
        cause,
        ReadinessCause::UpstreamNotReady(detail)
            if upstream_health_shows_node_behind_peers(
                &detail.upstream_health.source,
                &detail.upstream_health.reason,
            )
    )
}

#[cfg(test)]
mod tests {
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, ChainEpochId, ChainTipMetadata, Network,
        UnixTimestampMillis,
    };
    use zinder_proto::v1::ops::UpgradeNotDecodableDetail;
    use zinder_runtime::{
        NodeUnavailableDetail, Readiness, UpstreamHealth, UpstreamNotReadyDetail,
    };
    use zinder_source::{
        UPSTREAM_HEALTH_REASON_SYNCING, UPSTREAM_HEALTH_SOURCE_ZEBRA_READY_ENDPOINT,
    };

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

    fn node_not_ready(source: &'static str, reason: &'static str) -> ReadinessCause {
        ReadinessCause::UpstreamNotReady(UpstreamNotReadyDetail {
            upstream_committed_height: Some(10),
            upstream_estimated_height: Some(12),
            upstream_verification_progress: None,
            upstream_health: UpstreamHealth {
                source: source.into(),
                reason: reason.into(),
            },
        })
    }

    fn node_unavailable() -> ReadinessCause {
        ReadinessCause::NodeUnavailable(NodeUnavailableDetail::first_iteration(
            "node_unreachable",
            "connection refused",
        ))
    }

    fn reorg_window_exceeded() -> ReadinessState {
        ReadinessState::not_ready(ReadinessCause::ReorgWindowExceeded {
            depth: 120,
            configured: 100,
            covered: None,
        })
    }

    #[test]
    fn a_ready_writer_is_current_only_at_the_node_tip_it_committed() {
        let at_tip = ReadinessState::ready_with_target(Some(10), Some(10));
        let behind = ReadinessState::ready_with_target(Some(10), Some(12));
        let ready = Some(&ReadinessCause::Ready);
        assert_eq!(
            freshness_state(&at_tip, ready, Some(epoch_at(10)), true),
            ChainFreshnessState::Current
        );
        assert_eq!(
            freshness_state(&behind, ready, Some(epoch_at(10)), true),
            ChainFreshnessState::CatchingUp
        );
        assert_eq!(
            freshness_state(&at_tip, ready, None, true),
            ChainFreshnessState::CatchingUp,
            "a writer with no committed epoch confirms no block"
        );
    }

    #[test]
    fn each_writer_admission_maps_to_the_state_it_attests() {
        let epoch = Some(epoch_at(10));
        let cases = [
            (
                ReadinessState::syncing(Some(2), Some(10), Some(12)),
                ChainFreshnessState::CatchingUp,
            ),
            (
                ReadinessState::not_ready(node_unavailable()),
                ChainFreshnessState::Disconnected,
            ),
            (reorg_window_exceeded(), ChainFreshnessState::Parked),
            (ReadinessState::starting(), ChainFreshnessState::Unknown),
        ];
        for (admission, expected) in cases {
            assert_eq!(
                freshness_state(&admission, Some(&ReadinessCause::Ready), epoch, true),
                expected,
                "{:?}",
                admission.cause
            );
        }
    }

    #[test]
    fn the_node_health_input_qualifies_a_writer_at_its_node_tip() {
        let at_tip = ReadinessState::ready_with_target(Some(10), Some(10));
        let epoch = Some(epoch_at(10));
        let cases = [
            (
                node_not_ready(
                    UPSTREAM_HEALTH_SOURCE_ZEBRA_READY_ENDPOINT,
                    UPSTREAM_HEALTH_REASON_SYNCING,
                ),
                ChainFreshnessState::CatchingUp,
            ),
            (
                node_not_ready(UPSTREAM_HEALTH_SOURCE_ZEBRA_READY_ENDPOINT, "tip_age=900s"),
                ChainFreshnessState::Current,
            ),
            (node_unavailable(), ChainFreshnessState::Disconnected),
            (ReadinessCause::Starting, ChainFreshnessState::Current),
        ];
        for (node_source, expected) in cases {
            assert_eq!(
                freshness_state(&at_tip, Some(&node_source), epoch, true),
                expected,
                "{node_source:?}"
            );
        }
        assert_eq!(
            freshness_state(&at_tip, None, epoch, true),
            ChainFreshnessState::Current,
            "a writer without a node-health input attests its admission"
        );
    }

    #[test]
    fn an_unconfirmed_tip_awaits_replacement_unless_the_writer_halted_or_lost_its_node() {
        let at_tip = ReadinessState::ready_with_target(Some(10), Some(10));
        let epoch = Some(epoch_at(10));
        let ready = Some(&ReadinessCause::Ready);
        assert_eq!(
            freshness_state(&at_tip, ready, epoch, false),
            ChainFreshnessState::AwaitingReplacement
        );
        assert_eq!(
            freshness_state(&reorg_window_exceeded(), ready, epoch, false),
            ChainFreshnessState::Parked
        );
        assert_eq!(
            freshness_state(&at_tip, Some(&node_unavailable()), epoch, false),
            ChainFreshnessState::Disconnected
        );
        assert_eq!(
            freshness_state(
                &ReadinessState::not_ready(ReadinessCause::CanonicalTipUnconfirmed),
                ready,
                epoch,
                true
            ),
            ChainFreshnessState::AwaitingReplacement
        );
    }

    #[test]
    fn a_writer_held_below_an_upgrade_is_parked_whatever_its_admission_says() {
        let readiness = ComposedReadiness::new(Readiness::default(), &[ReadinessInput::NodeSource]);
        readiness.publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        readiness.publish_admission(ReadinessState::ready_with_target(Some(10), Some(10)));
        let attested = |tip_confirmed| {
            WriterAttestation::observe(
                &readiness,
                Some(epoch_at(10)),
                UpstreamHeights::default(),
                (tip_confirmed, None),
            )
            .map(|attestation| attestation.state)
        };
        assert_eq!(attested(true), Some(ChainFreshnessState::Current));
        assert_eq!(
            attested(false),
            Some(ChainFreshnessState::AwaitingReplacement)
        );

        readiness.publish_writer_upgrade_park(Some(UpgradeNotDecodableDetail {
            height: 11,
            consensus_branch_id: 0xFFFF_FFF0,
            transaction_version: None,
        }));
        assert_eq!(attested(false), Some(ChainFreshnessState::Parked));
    }

    #[test]
    fn upstream_tip_regression_outranks_outage_and_upgrade_park_but_not_reorg_halt() {
        let regression = ops::UpstreamTipRegressedDetail {
            local_tip_height: 255,
            observed_tip_height: 252,
        };
        let readiness = ComposedReadiness::new(Readiness::default(), &[ReadinessInput::NodeSource]);
        readiness.publish_input(ReadinessInput::NodeSource, node_unavailable());
        readiness.publish_admission(ReadinessState::not_ready(node_unavailable()));
        readiness.publish_writer_upgrade_park(Some(UpgradeNotDecodableDetail {
            height: 256,
            consensus_branch_id: 0xFFFF_FFF0,
            transaction_version: None,
        }));
        let attested = WriterAttestation::observe(
            &readiness,
            Some(epoch_at(255)),
            UpstreamHeights::default(),
            (false, Some(regression)),
        );
        let freshness = attested.map(|obs| obs.freshness());
        assert_eq!(
            freshness
                .as_ref()
                .map(|f| (f.state, f.confirmed_block, f.upstream.committed_height)),
            Some((
                ChainFreshnessState::AwaitingReplacement,
                None,
                Some(BlockHeight::new(252)),
            ))
        );

        readiness.publish_admission(reorg_window_exceeded());
        let halted = WriterAttestation::observe(
            &readiness,
            Some(epoch_at(255)),
            UpstreamHeights::default(),
            (false, Some(regression)),
        );
        assert_eq!(
            halted.map(|obs| obs.state),
            Some(ChainFreshnessState::Parked)
        );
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
