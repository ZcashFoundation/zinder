//! The canonical writer's freshness attestation, with the schedule it was
//! made with.

use zinder_core::{
    ChainFreshness, ChainFreshnessState, NetworkUpgradeActivationsFingerprintVersion,
};
use zinder_store::CanonicalActivationSchedule;

/// Which admitted network-upgrade schedule a writer attestation was made
/// with or a serving pair holds: its revision and the fingerprint of its
/// activation table.
///
/// Revisions count from 1 in each store, so a rebuilt store can hold the
/// same revision as an older pair with a different table. Only the pair of
/// both identifies one table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NetworkUpgradeScheduleIdentity {
    /// Revision of the admitted schedule.
    pub revision: u64,
    /// Current-version fingerprint of the schedule's activation table.
    pub activations_fingerprint: [u8; 32],
}

impl NetworkUpgradeScheduleIdentity {
    /// Returns the identity of `schedule`.
    #[must_use]
    pub fn of(schedule: &CanonicalActivationSchedule) -> Self {
        Self {
            revision: schedule.revision(),
            activations_fingerprint: schedule
                .activations()
                .fingerprint(NetworkUpgradeActivationsFingerprintVersion::CURRENT)
                .as_bytes(),
        }
    }

    /// Returns the identity a writer status reported, or `None` when it
    /// reported no revision or a fingerprint that is not 32 bytes.
    #[must_use]
    pub fn from_writer_status(
        revision: Option<u64>,
        activations_fingerprint: &[u8],
    ) -> Option<Self> {
        Some(Self {
            revision: revision?,
            activations_fingerprint: activations_fingerprint.try_into().ok()?,
        })
    }
}

/// The canonical writer's freshness attestation, with the network-upgrade
/// schedule the writer had admitted when it made it.
///
/// A reader relays the attestation on its responses. On a schedule answer it
/// relays it only through [`Self::for_network_upgrade_schedule`], so a
/// `Current` attestation never vouches for an older schedule that a serving
/// pair still holds at an unchanged tip.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriterAttestation {
    /// The writer's freshness attestation.
    pub freshness: ChainFreshness,
    /// The schedule the writer had admitted, or `None` when the writer did
    /// not report one.
    pub network_upgrade_schedule: Option<NetworkUpgradeScheduleIdentity>,
}

impl WriterAttestation {
    /// An attestation with no writer observation.
    #[must_use]
    pub const fn unknown() -> Self {
        Self {
            freshness: ChainFreshness::unknown(),
            network_upgrade_schedule: None,
        }
    }

    /// Returns the freshness to relay with a schedule that a serving pair
    /// holding `served` answered.
    ///
    /// When the writer reported another schedule, by revision or by table,
    /// or none, the attestation
    /// does not speak for the served schedule: it is relayed as
    /// [`ChainFreshnessState::Unknown`] without a confirmed block, keeping
    /// its observation time and age.
    #[must_use]
    pub fn for_network_upgrade_schedule(
        self,
        served: Option<NetworkUpgradeScheduleIdentity>,
    ) -> ChainFreshness {
        let attests_served =
            served.is_some_and(|served| self.network_upgrade_schedule == Some(served));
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

    const fn schedule(revision: u64, table: u8) -> NetworkUpgradeScheduleIdentity {
        NetworkUpgradeScheduleIdentity {
            revision,
            activations_fingerprint: [table; 32],
        }
    }

    fn current(schedule: Option<NetworkUpgradeScheduleIdentity>) -> WriterAttestation {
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
            network_upgrade_schedule: schedule,
        }
    }

    #[test]
    fn an_attestation_of_the_served_schedule_is_relayed_unchanged() {
        let attestation = current(Some(schedule(2, 7)));
        assert_eq!(
            attestation.for_network_upgrade_schedule(Some(schedule(2, 7))),
            attestation.freshness
        );
    }

    /// A writer that admitted a newer schedule at the same tip, or that a
    /// rebuilt store gave another table at the same revision, does not vouch
    /// for the schedule a serving pair still holds.
    #[test]
    fn an_attestation_of_another_schedule_confirms_nothing() {
        for (writer, served) in [
            (Some(schedule(3, 7)), Some(schedule(2, 7))),
            (Some(schedule(1, 8)), Some(schedule(1, 7))),
            (None, Some(schedule(2, 7))),
            (Some(schedule(2, 7)), None),
        ] {
            let attestation = current(writer);
            let relayed = attestation.for_network_upgrade_schedule(served);
            assert_eq!(relayed.state, ChainFreshnessState::Unknown);
            assert_eq!(relayed.confirmed_block, None);
            assert_eq!(relayed.age, attestation.freshness.age);
            assert_eq!(relayed.observed_at, attestation.freshness.observed_at);
        }
    }

    #[test]
    fn a_writer_status_identifies_a_schedule_only_with_a_whole_fingerprint() {
        assert_eq!(
            NetworkUpgradeScheduleIdentity::from_writer_status(Some(1), &[7; 32]),
            Some(schedule(1, 7))
        );
        for (revision, fingerprint) in
            [(None, &[7_u8; 32][..]), (Some(1), &[7; 31]), (Some(1), &[])]
        {
            assert_eq!(
                NetworkUpgradeScheduleIdentity::from_writer_status(revision, fingerprint),
                None
            );
        }
    }

    #[test]
    fn no_observation_stays_unknown() {
        assert_eq!(
            WriterAttestation::unknown().for_network_upgrade_schedule(Some(schedule(1, 7))),
            ChainFreshness::unknown()
        );
    }
}
