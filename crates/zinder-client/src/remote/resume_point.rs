//! `ChainIndex.ChainEventsResumePoint` over a remote endpoint.

use zinder_core::{BlockId, ChainEpoch};
use zinder_proto::{v1::chain, wire::chain_coverage_from_message};

use super::{
    RemoteChainIndex, block_id_from_message, chain_epoch_from_chain_view_with_network,
    chain_event_stream_family_to_message,
};
use crate::{
    Capability, CapabilityDescriptor, ChainEventCursor, ChainEventStreamFamily, ChainSnapshot,
    DataCoverage, IndexerError,
};

const REQUIRED: &[Capability] = &[Capability::ChainEventsResumePoint];

/// Length of a [`StoreLineageId`] in bytes.
const STORE_LINEAGE_ID_LEN: usize = 16;

/// Identifies the store that issued a chain-event cursor.
///
/// A store rebuilt from scratch or bootstrapped from another store's
/// snapshot has a new lineage, and the server refuses a cursor from any other
/// lineage with [`IndexerError::StoreReplaced`]. Restoring a private backup of
/// the same store keeps the lineage.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct StoreLineageId([u8; STORE_LINEAGE_ID_LEN]);

impl StoreLineageId {
    /// Creates a lineage from bytes previously returned by Zinder.
    #[must_use]
    pub const fn from_bytes(lineage_bytes: [u8; STORE_LINEAGE_ID_LEN]) -> Self {
        Self(lineage_bytes)
    }

    /// Returns the opaque lineage bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; STORE_LINEAGE_ID_LEN] {
        &self.0
    }
}

/// A snapshot and the chain-event cursor that continues exactly after it,
/// captured from one server admission.
///
/// Seed derived state from [`Self::snapshot`] through
/// [`Self::through_block`], then follow the stream from
/// [`Self::resume_cursor`]. The stream delivers every change after the
/// snapshot exactly once, so a plugin neither misses nor repeats one.
pub struct ChainEventsResumePoint<H> {
    snapshot: ChainSnapshot<H>,
    through_block: BlockId,
    resume_cursor: ChainEventCursor,
    store_lineage_id: StoreLineageId,
}

impl<H> ChainEventsResumePoint<H> {
    /// Returns the snapshot every seeding read should use.
    #[must_use]
    pub const fn snapshot(&self) -> &ChainSnapshot<H> {
        &self.snapshot
    }

    /// Returns the last block the snapshot covers for the requested family:
    /// the visible tip for [`ChainEventStreamFamily::Visible`] and the settled
    /// tip for [`ChainEventStreamFamily::Settled`].
    #[must_use]
    pub const fn through_block(&self) -> BlockId {
        self.through_block
    }

    /// Returns the cursor that resumes the requested family strictly after
    /// [`Self::through_block`].
    #[must_use]
    pub fn resume_cursor(&self) -> ChainEventCursor {
        self.resume_cursor.clone()
    }

    /// Returns the lineage of the store that issued the cursor.
    #[must_use]
    pub const fn store_lineage_id(&self) -> StoreLineageId {
        self.store_lineage_id
    }
}

impl RemoteChainIndex {
    /// Captures a snapshot, the block it reaches for `family`, and the
    /// exclusive chain-event cursor after that block, from one admission.
    ///
    /// A snapshot and a separately opened live-tail stream can miss or repeat
    /// the events between them. Seed from this point instead, then call
    /// `chain_events(EventStreamStart::AfterCursor(point.resume_cursor()))`.
    /// If the stream later fails with [`IndexerError::ChainEventCursorExpired`]
    /// or [`IndexerError::StoreReplaced`], discard the derived state and
    /// start again from a new resume point.
    ///
    /// The endpoint must advertise `chain.events.resume_point_v1`.
    pub async fn chain_events_resume_point(
        &self,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventsResumePoint<&Self>, IndexerError> {
        let admitted = self.require_capabilities_channel(REQUIRED).await?;
        let (slot, response) = self
            .read_rpc_on_admitted(
                &admitted,
                REQUIRED,
                chain::ChainEventsResumePointRequest {
                    family: chain_event_stream_family_to_message(family) as i32,
                },
                async |mut client, request| client.chain.chain_events_resume_point(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let response = response.into_inner();
        let states_coverage = slot
            .cached_descriptor()
            .is_some_and(|descriptor| descriptor.supports(Capability::DataCoverage));
        let coverage = response
            .chain_view
            .as_ref()
            .filter(|_| states_coverage)
            .and_then(|chain_view| chain_view.coverage.as_ref())
            .and_then(|coverage| chain_coverage_from_message(coverage).ok());
        let chain_epoch =
            chain_epoch_from_chain_view_with_network(self.network, response.chain_view)?;
        let coverage = coverage.map_or_else(
            || DataCoverage::unknown(&chain_epoch),
            |coverage| DataCoverage::stated(&chain_epoch, coverage),
        );
        let through_block = block_id_from_message(response.through_block)?;
        if through_block != family_tip(&chain_epoch, family) {
            return Err(IndexerError::malformed(
                "through_block",
                "through block is not the requested family's tip in the chain view",
            ));
        }
        if response.resume_cursor.is_empty() {
            return Err(IndexerError::malformed("resume_cursor", "field is empty"));
        }
        let store_lineage_id =
            <[u8; STORE_LINEAGE_ID_LEN]>::try_from(response.store_lineage_id.as_slice()).map_err(
                |_| IndexerError::malformed("store_lineage_id", "lineage must be exactly 16 bytes"),
            )?;
        Ok(ChainEventsResumePoint {
            snapshot: ChainSnapshot::from_stated_epoch(self, chain_epoch, coverage),
            through_block,
            resume_cursor: ChainEventCursor::from_bytes(response.resume_cursor),
            store_lineage_id: StoreLineageId::from_bytes(store_lineage_id),
        })
    }
}

const fn family_tip(chain_epoch: &ChainEpoch, family: ChainEventStreamFamily) -> BlockId {
    match family {
        ChainEventStreamFamily::Visible => {
            BlockId::new(chain_epoch.visible_tip_height, chain_epoch.visible_tip_hash)
        }
        ChainEventStreamFamily::Settled => {
            BlockId::new(chain_epoch.settled_tip_height, chain_epoch.settled_tip_hash)
        }
    }
}
