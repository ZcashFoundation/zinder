//! Live canonical-writer authority over a FENCED wallet's READY handoff.

use std::{num::NonZeroU32, time::Duration};

use zinder_core::{Network, UnixTimestampMillis};
use zinder_store::{
    CanonicalEventCursor, CanonicalEventHistoryRequest, ProjectionBuildAnchor,
    ProjectionBuildLease, ProjectionBuildLeaseId, RocksDbCanonicalStore,
};
use zinder_wallet_projection::WalletCanonicalSourceIdentity;

use crate::RocksDbWalletError;

/// Shortest time the writer must still retain the handoff's event when it
/// admits the READY write.
///
/// The margin covers the synchronous READY write and its confirming readback.
/// A clock check cannot cover a process paused between admission and the
/// write for longer than the margin: the store then becomes READY while the
/// writer may already have pruned the event, and following reports an expired
/// event cursor, after which the projector rebuilds the wallet.
pub const READY_HANDOFF_RETENTION_MARGIN: Duration = Duration::from_mins(5);

/// One renewal of the handoff's retention, read from the writer's lease clock.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletRetentionRenewal {
    /// Lease-clock reading taken after the writer's renewal returned.
    pub renewed_at: UnixTimestampMillis,
    /// Lease-clock time until which the writer now retains the event.
    pub retained_until: UnixTimestampMillis,
}

/// The current canonical writer's authority over one READY handoff.
///
/// [`crate::RocksDbWalletFencedStore::advance_to_ready`] replays rows from the
/// canonical view it is given, which can be a secondary pinned at an older
/// fence. That view proves which rows the wallet applies, not that the live
/// writer can still serve the event the wallet will follow from. The
/// authority speaks for the current writer:
///
/// 1. Before any step, [`Self::reorg_window_blocks`] supplies the writer's
///    effective reorg window. The READY write records the deeper of that
///    window and the store's depth as the wallet's undo depth.
/// 2. [`Self::retain_event`] makes the writer retain the canonical event the
///    handoff will publish.
/// 3. [`Self::renew_retention`] runs after every settled step.
/// 4. Once the READY write is assembled, [`Self::admit_ready`] must prove
///    that the writer still admits that event, and its renewal must retain
///    the event for at least [`READY_HANDOFF_RETENTION_MARGIN`] past the
///    lease-clock reading taken after the renewal returns. The write follows
///    immediately.
/// 5. [`Self::renew_retention`] runs once more after the READY write. It must
///    succeed, and its lease-clock reading, taken after the renewal returns,
///    must precede the expiry that admission returned, which proves the
///    retention was continuous across the write.
///
/// The retention stays held after the handoff; the caller releases it or
/// keeps it as following's retention.
pub trait WalletReadyHandoffAuthority {
    /// Returns the current writer's effective reorg window in blocks.
    fn reorg_window_blocks(&mut self) -> Result<u32, RocksDbWalletError>;

    /// Makes the current writer retain `source`'s canonical event.
    fn retain_event(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<(), RocksDbWalletError>;

    /// Renews the retention that [`Self::retain_event`] acquired.
    ///
    /// Renewal fails when that retention expired or was replaced since it was
    /// last acquired or renewed, including when the lease clock reaches the
    /// previous or the renewed expiry before the writer's renewal returns.
    /// The returned reading is taken after that renewal returns.
    fn renew_retention(&mut self) -> Result<WalletRetentionRenewal, RocksDbWalletError>;

    /// Proves that the current writer still admits `source`'s event and
    /// renews its retention as the last step.
    ///
    /// The writer must be on `network`, still retain the event, report the
    /// reorg window the wallet adopts, and record the same epoch, visible
    /// tip, settled tip, and sequence digest at that event, so following can
    /// resume from it with the undo rows the wallet holds.
    fn admit_ready(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<WalletRetentionRenewal, RocksDbWalletError>;
}

/// Handoff authority backed by the in-process canonical primary.
///
/// It retains the handoff's event with a projection retention lease on the
/// primary and checks the primary's own epoch and event records before READY.
pub struct RocksDbCanonicalHandoffAuthority<'writer> {
    writer: &'writer RocksDbCanonicalStore,
    lease_id: ProjectionBuildLeaseId,
    lease_duration: Duration,
    lease_clock: Box<dyn Fn() -> UnixTimestampMillis + 'writer>,
    retained: Option<(WalletCanonicalSourceIdentity, ProjectionBuildLease)>,
    reported_window: Option<u32>,
}

impl<'writer> RocksDbCanonicalHandoffAuthority<'writer> {
    /// Creates an authority that retains events under `lease_id` for
    /// `lease_duration` past each acquisition or renewal, reading lease time
    /// from the system clock.
    #[must_use]
    pub fn new(
        writer: &'writer RocksDbCanonicalStore,
        lease_id: ProjectionBuildLeaseId,
        lease_duration: Duration,
    ) -> Self {
        Self {
            writer,
            lease_id,
            lease_duration,
            lease_clock: Box::new(UnixTimestampMillis::now),
            retained: None,
            reported_window: None,
        }
    }

    /// Reads lease time from `lease_clock` instead of the system clock.
    ///
    /// The writer compares lease expiries with the readings the authority
    /// supplies, so `lease_clock` must agree with the clock every other
    /// lease holder and pruner on that writer uses.
    #[must_use]
    pub fn with_lease_clock(
        mut self,
        lease_clock: impl Fn() -> UnixTimestampMillis + 'writer,
    ) -> Self {
        self.lease_clock = Box::new(lease_clock);
        self
    }

    /// Returns the retention lease the authority holds, if it retained an event.
    #[must_use]
    pub fn retention_lease(&self) -> Option<ProjectionBuildLease> {
        self.retained.map(|(_, lease)| lease)
    }

    fn expiry(&self, now: UnixTimestampMillis) -> UnixTimestampMillis {
        UnixTimestampMillis::new(
            now.value()
                .saturating_add(u64::try_from(self.lease_duration.as_millis()).unwrap_or(u64::MAX)),
        )
    }

    fn require_network(&self, network: Network) -> Result<(), RocksDbWalletError> {
        if self.writer.network() != network {
            return Err(RocksDbWalletError::NetworkMismatch {
                expected: network,
                observed: self.writer.network(),
            });
        }
        Ok(())
    }

    /// Requires the writer to record `source`'s position exactly.
    ///
    /// Following resumes after the handoff's event and chains every later
    /// event from the handoff's tip and sequence digest, and the settled tip
    /// decides which blocks the wallet keeps undo for. A writer that settles
    /// the epoch elsewhere, for example under a different reorg window, could
    /// later replace a block the wallet holds no undo for, and replacement
    /// history at the same position would publish a READY wallet that its
    /// first reconciliation rejects.
    fn require_position(
        &self,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<(), RocksDbWalletError> {
        let position = source.source_position();
        let epoch = self
            .writer
            .chain_epoch_at(position.chain_epoch_id)
            .map_err(|source| RocksDbWalletError::ReadyHandoffRetention { source })?;
        if epoch.visible_tip_height != position.tip.height
            || epoch.visible_tip_hash != position.tip.hash
        {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the current writer records a different tip for the handoff's epoch",
            });
        }
        let settled = source.settled_tip();
        if epoch.settled_tip_height != settled.height || epoch.settled_tip_hash != settled.hash {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the current writer settles the handoff's epoch at a different block",
            });
        }
        if self.writer.ready_evidence().visible_event_sequence < position.event_sequence {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the current writer has not reached the handoff's event",
            });
        }
        self.require_event(source)
    }

    /// Requires the writer's retained event at `source`'s sequence to produce
    /// `source`'s epoch, visible tip, and sequence digest.
    fn require_event(
        &self,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<(), RocksDbWalletError> {
        let position = source.source_position();
        // History resumes strictly after a cursor, so the read starts from
        // the preceding event. The first event has none.
        let preceding = position
            .event_sequence
            .checked_sub(1)
            .filter(|sequence| *sequence > 0)
            .map(CanonicalEventCursor::at)
            .transpose()
            .map_err(|error| RocksDbWalletError::ReadyHandoffRetention { source: error })?
            .map(CanonicalEventCursor::as_bytes);
        let events = self
            .writer
            .canonical_event_history(CanonicalEventHistoryRequest::new(
                preceding.as_ref().map(AsRef::<[u8]>::as_ref),
                NonZeroU32::MIN,
            ))
            .map_err(|error| RocksDbWalletError::ReadyHandoffRetention { source: error })?;
        let Some(event) = events.first() else {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the current writer has not reached the handoff's event",
            });
        };
        let fence = event.resulting_fence();
        if event.cursor().event_sequence() != position.event_sequence
            || fence.chain_event_sequence() != position.event_sequence
            || fence.chain_epoch_id() != position.chain_epoch_id
            || fence.visible_tip() != position.tip
        {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the current writer's event at the handoff position produces a different epoch or tip",
            });
        }
        if fence.sequence_digest() != source.source_sequence_digest() {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the current writer's chain at the handoff position has a different sequence digest",
            });
        }
        Ok(())
    }
}

impl WalletReadyHandoffAuthority for RocksDbCanonicalHandoffAuthority<'_> {
    fn reorg_window_blocks(&mut self) -> Result<u32, RocksDbWalletError> {
        let window = self.writer.reorg_policy().reorg_window_blocks();
        self.reported_window = Some(window);
        Ok(window)
    }

    fn retain_event(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<(), RocksDbWalletError> {
        self.require_network(network)?;
        let position = source.source_position();
        let anchor = ProjectionBuildAnchor::new(
            position.chain_epoch_id,
            CanonicalEventCursor::at(position.event_sequence)
                .map_err(|source| RocksDbWalletError::ReadyHandoffRetention { source })?,
        );
        let now = (self.lease_clock)();
        let lease = self
            .writer
            .acquire_projection_build_lease(
                ProjectionBuildLease::new(self.lease_id, anchor, self.expiry(now)),
                now,
            )
            .map_err(|source| RocksDbWalletError::ReadyHandoffRetention { source })?;
        if let Err(error) = self.require_position(source) {
            // Leave no retention behind for an event the handoff cannot use.
            self.writer
                .release_projection_build_lease(lease)
                .map_err(|source| RocksDbWalletError::ReadyHandoffRetention { source })?;
            return Err(error);
        }
        self.retained = Some((source, lease));
        Ok(())
    }

    fn renew_retention(&mut self) -> Result<WalletRetentionRenewal, RocksDbWalletError> {
        let Some((source, lease)) = self.retained else {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the handoff renewed a retention it never acquired",
            });
        };
        let requested_at = (self.lease_clock)();
        let renewed = self
            .writer
            .renew_projection_build_lease(
                ProjectionBuildLease::new(lease.id(), lease.anchor(), self.expiry(requested_at))
                    .with_generation(lease.generation()),
                requested_at,
            )
            .map_err(|source| RocksDbWalletError::ReadyHandoffRetention { source })?;
        self.retained = Some((source, renewed));
        // The writer judged the lease live only at `requested_at`. A renewal
        // that returns at or after either expiry leaves a moment when the
        // lease was not live and the writer could prune the event.
        let renewed_at = (self.lease_clock)();
        if renewed_at >= lease.expires_at() || renewed_at >= renewed.expires_at() {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the lease clock reached the retention's expiry before its renewal returned",
            });
        }
        Ok(WalletRetentionRenewal {
            renewed_at,
            retained_until: renewed.expires_at(),
        })
    }

    fn admit_ready(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<WalletRetentionRenewal, RocksDbWalletError> {
        self.require_network(network)?;
        if self.retained.map(|(retained, _)| retained) != Some(source) {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the handoff's event differs from the event the writer retains",
            });
        }
        // The READY write records the reported window as the undo depth.
        if self
            .reported_window
            .is_some_and(|window| window != self.writer.reorg_policy().reorg_window_blocks())
        {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the current writer's reorg window changed during the handoff",
            });
        }
        self.require_position(source)?;
        // Renewal re-validates on the live writer that the anchored event is
        // still retained and still produces the anchored epoch.
        self.renew_retention()
    }
}
