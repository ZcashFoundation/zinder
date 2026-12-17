//! The canonical writer's freshness attestation, with the schedule revision
//! it was made with.

use zinder_core::{ChainFreshness, ChainFreshnessState};

/// The canonical writer's freshness attestation, with the network-upgrade
/// schedule revision the writer had admitted when it made it.
///
/// A reader relays the attestation on its responses. On a schedule answer it
/// relays it only through [`Self::for_network_upgrade_schedule`], so a
/// `Current` attestation never vouches for an older schedule that a serving
/// pair still holds at an unchanged tip.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriterAttestation {
    /// The writer's freshness attestation.
    pub freshness: ChainFreshness,
    /// Revision of the schedule the writer had admitted, or `None` when the
    /// writer did not report one.
    pub network_upgrade_schedule_revision: Option<u64>,
}

impl WriterAttestation {
    /// An attestation with no writer observation.
    #[must_use]
    pub const fn unknown() -> Self {
        Self {
            freshness: ChainFreshness::unknown(),
            network_upgrade_schedule_revision: None,
        }
    }

    /// Returns the freshness to relay with a schedule that a serving pair
    /// holding `served_revision` answered.
    ///
    /// When the writer reported another revision, or none, the attestation
    /// does not speak for the served schedule: it is relayed as
    /// [`ChainFreshnessState::Unknown`] without a confirmed block, keeping
    /// its observation time and age.
    #[must_use]
    pub fn for_network_upgrade_schedule(self, served_revision: Option<u64>) -> ChainFreshness {
        let attests_served = served_revision
            .is_some_and(|served| self.network_upgrade_schedule_revision == Some(served));
        if attests_served {
            return self.freshness;
        }
        match (self.freshness.observed_at, self.freshness.age) {
            (Some(observed_at), Some(age)) => ChainFreshness::observed(
                ChainFreshnessState::Unknown,
                observed_at,
                age,
                None,
                self.freshness.upstream,
            ),
            _ => ChainFreshness::unknown(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use zinder_core::{BlockHash, BlockHeight, BlockId, UpstreamHeights};

    use super::*;

    fn current(revision: Option<u64>) -> WriterAttestation {
        WriterAttestation {
            freshness: ChainFreshness::observed(
                ChainFreshnessState::Current,
                UNIX_EPOCH + Duration::from_hours(493_000),
                Duration::from_secs(2),
                Some(BlockId::new(
                    BlockHeight::new(5),
                    BlockHash::from_bytes([5; 32]),
                )),
                UpstreamHeights::default(),
            ),
            network_upgrade_schedule_revision: revision,
        }
    }

    #[test]
    fn an_attestation_of_the_served_revision_is_relayed_unchanged() {
        let attestation = current(Some(2));
        assert_eq!(
            attestation.for_network_upgrade_schedule(Some(2)),
            attestation.freshness
        );
    }

    /// A writer that admitted a newer schedule at the same tip does not vouch
    /// for the older one a serving pair still holds.
    #[test]
    fn an_attestation_of_another_revision_confirms_nothing() {
        for (writer, served) in [(Some(3), Some(2)), (None, Some(2)), (Some(2), None)] {
            let attestation = current(writer);
            let relayed = attestation.for_network_upgrade_schedule(served);
            assert_eq!(relayed.state, ChainFreshnessState::Unknown);
            assert_eq!(relayed.confirmed_block, None);
            assert_eq!(relayed.age, attestation.freshness.age);
            assert_eq!(relayed.observed_at, attestation.freshness.observed_at);
        }
    }

    #[test]
    fn no_observation_stays_unknown() {
        assert_eq!(
            WriterAttestation::unknown().for_network_upgrade_schedule(Some(1)),
            ChainFreshness::unknown()
        );
    }
}
