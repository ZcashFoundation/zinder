//! Live canonical-writer authority over a FENCED wallet's READY handoff.

use std::{num::NonZeroU32, time::Duration};

use zinder_core::{Network, UnixTimestampMillis};
use zinder_store::{
    CanonicalEventCursor, CanonicalEventHistoryRequest, ProjectionBuildAnchor,
    ProjectionBuildLease, ProjectionBuildLeaseId, RocksDbCanonicalStore,
};
use zinder_wallet_projection::WalletCanonicalSourceIdentity;

use crate::RocksDbWalletError;

/// The current canonical writer's authority over one READY handoff.
///
/// [`crate::RocksDbWalletFencedStore::advance_to_ready`] replays rows from the
/// canonical view it is given, which can be a secondary pinned at an older
/// fence. That view proves which rows the wallet applies, not that the live
/// writer can still serve the event the wallet will follow from. The
/// authority speaks for the current writer:
///
/// 1. Before any step, [`Self::reorg_window_blocks`] supplies the writer's
///    effective reorg window, which the wallet adopts as its undo depth.
/// 2. [`Self::retain_event`] makes the writer retain the canonical event the
///    handoff will publish.
/// 3. [`Self::renew_retention`] runs after every settled step.
/// 4. [`Self::admit_ready`] runs immediately before the READY write and must
///    prove that the writer still admits that event.
/// 5. [`Self::renew_retention`] runs once more after the READY write. It must
///    fail when the retention lapsed or was replaced since the last renewal,
///    so its success proves the writer kept the event across the write.
///
/// Any refusal leaves the wallet FENCED. The retention stays held after the
/// handoff; the caller releases it or keeps it as following's retention.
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
    /// last acquired or renewed.
    fn renew_retention(&mut self) -> Result<(), RocksDbWalletError>;

    /// Proves that the current writer still admits `source`'s event.
    ///
    /// The writer must be on `network`, still retain the event, report the
    /// reorg window the wallet adopted, and record the same epoch, visible
    /// tip, settled tip, and sequence digest at that event, so following can
    /// resume from it with the undo rows the wallet holds.
    fn admit_ready(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<(), RocksDbWalletError>;
}

/// Handoff authority backed by the in-process canonical primary.
///
/// It retains the handoff's event with a projection retention lease on the
/// primary and checks the primary's own epoch and event records before READY.
pub struct RocksDbCanonicalHandoffAuthority<'writer> {
    writer: &'writer RocksDbCanonicalStore,
    lease_id: ProjectionBuildLeaseId,
    lease_duration: Duration,
    retained: Option<(WalletCanonicalSourceIdentity, ProjectionBuildLease)>,
    reported_window: Option<u32>,
}

impl<'writer> RocksDbCanonicalHandoffAuthority<'writer> {
    /// Creates an authority that retains events under `lease_id` for
    /// `lease_duration` past each acquisition or renewal.
    #[must_use]
    pub const fn new(
        writer: &'writer RocksDbCanonicalStore,
        lease_id: ProjectionBuildLeaseId,
        lease_duration: Duration,
    ) -> Self {
        Self {
            writer,
            lease_id,
            lease_duration,
            retained: None,
            reported_window: None,
        }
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
        let now = UnixTimestampMillis::now();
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

    fn renew_retention(&mut self) -> Result<(), RocksDbWalletError> {
        let Some((source, lease)) = self.retained else {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the handoff renewed a retention it never acquired",
            });
        };
        let now = UnixTimestampMillis::now();
        let renewed = self
            .writer
            .renew_projection_build_lease(
                ProjectionBuildLease::new(lease.id(), lease.anchor(), self.expiry(now))
                    .with_generation(lease.generation()),
                now,
            )
            .map_err(|source| RocksDbWalletError::ReadyHandoffRetention { source })?;
        self.retained = Some((source, renewed));
        Ok(())
    }

    fn admit_ready(
        &mut self,
        network: Network,
        source: WalletCanonicalSourceIdentity,
    ) -> Result<(), RocksDbWalletError> {
        self.require_network(network)?;
        if self.retained.map(|(retained, _)| retained) != Some(source) {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the handoff's event differs from the event the writer retains",
            });
        }
        // The wallet adopted the reported window as its undo depth.
        if self
            .reported_window
            .is_some_and(|window| window != self.writer.reorg_policy().reorg_window_blocks())
        {
            return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
                reason: "the current writer's reorg window changed during the handoff",
            });
        }
        // Renewal re-validates on the live writer that the anchored event is
        // still retained and still produces the anchored epoch.
        self.renew_retention()?;
        self.require_position(source)
    }
}
