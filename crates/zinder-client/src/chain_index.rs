//! Public chain-index trait and consumer-facing domain types.

use std::{num::NonZeroU32, ops::Deref, pin::Pin, sync::Arc};

use crate::{DataCoverage, IndexerError, ServerInfo};
use async_trait::async_trait;
use futures_core::Stream;
use zinder_core::{
    BlockBlobArtifact, BlockHash, BlockHeader, BlockHeight, BlockHeightRange, BlockId,
    BlockSelector, ChainEpoch, ChainEpochPin, ChainFreshness, ChainValuePoolsAtTip, CompactBlock,
    CompactBlockNullifiers, CompactPool, MempoolEntry, MempoolEvictionReason,
    NetworkUpgradeActivations, RawTransactionBytes, StandardFee, SubtreeRootArtifact,
    SubtreeRootRange, TransactionBroadcastOutcome, TransactionId, TransparentAddressBalance,
    TransparentAddressTxIndexArtifact, TransparentLockHash, TransparentOutPoint,
    TransparentOutpointSpendStatus, TransparentUnspentOutput, TreeStateArtifact, TxStatus,
};

#[cfg(any(feature = "remote", feature = "history-proofs"))]
pub(crate) fn check_history_heights(
    anchor: BlockId,
    heights: &[BlockHeight],
) -> Result<(), IndexerError> {
    if !(1..=zinder_proto::MAX_HISTORY_PROOF_LEAVES).contains(&heights.len())
        || heights
            .iter()
            .enumerate()
            .any(|(i, height)| heights[..i].contains(height))
    {
        return Err(IndexerError::invalid_request(
            "supply one to eight distinct history heights",
        ));
    }
    if heights.iter().any(|&height| height >= anchor.height) {
        return Err(IndexerError::invalid_request(
            "the anchor commits only through its parent, so choose a later trusted anchor",
        ));
    }
    Ok(())
}

/// Declares an opaque, byte-backed cursor with `from_bytes` and `as_bytes`.
macro_rules! define_opaque_cursor {
    ($(#[$attr:meta])* $name:ident, $from_bytes_doc:literal) => {
        $(#[$attr])*
        #[derive(Clone, Debug, Eq, Hash, PartialEq)]
        pub struct $name(Vec<u8>);

        impl $name {
            #[doc = $from_bytes_doc]
            #[must_use]
            pub fn from_bytes(cursor_bytes: impl Into<Vec<u8>>) -> Self {
                Self(cursor_bytes.into())
            }

            /// Returns the opaque cursor bytes.
            #[must_use]
            pub fn as_bytes(&self) -> &[u8] {
                &self.0
            }
        }
    };
}

/// Chain-event stream selected by a subscription.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChainEventStreamFamily {
    /// Every visible chain transition, including reorgs.
    Visible,
    /// Newly settled ranges, each ending at the settled tip of its full chain epoch.
    /// The remote endpoint must support native contract revision 12 or later.
    Settled,
}

/// Typed stream returned by chain-index methods.
pub type IndexStream<T> = Pin<Box<dyn Stream<Item = Result<T, IndexerError>> + Send + 'static>>;

/// Chain-event stream returned by [`ChainIndex::chain_events`].
pub type ChainEventStream = IndexStream<ChainEventEnvelope>;

/// Explicit start position for a resumable event-stream subscription.
///
/// Mirrors the wire `EventStreamStart` oneof. `AfterCursor` resumes strictly
/// after an opaque cursor from a previously delivered envelope: it is the
/// reconnect path once at least one event has been applied. A fresh
/// subscription chooses `EarliestRetained` to replay the retention window or
/// `LiveTail` to resolve once at subscribe time to the current stream head,
/// receiving only events applied after subscription.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EventStreamStart<Cursor> {
    /// Resume strictly after this cursor; its encoded family is
    /// authoritative.
    AfterCursor(Cursor),
    /// Replay from the earliest retained event.
    EarliestRetained,
    /// Start at the stream head resolved at subscribe time.
    LiveTail,
}

define_opaque_cursor!(
    /// Opaque chain-event cursor.
    ChainEventCursor,
    "Creates a cursor from bytes previously returned by Zinder."
);

/// Cursor-bound chain event returned to Rust consumers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChainEventEnvelope {
    /// Cursor for resuming strictly after this event.
    pub cursor: ChainEventCursor,
    /// Monotonic sequence in this event stream.
    pub event_sequence: u64,
    /// Chain epoch visible after this event.
    pub chain_epoch: ChainEpoch,
    /// Settled tip height reported with this event.
    pub settled_tip_height: BlockHeight,
    /// Canonical chain transition.
    pub event: ChainEvent,
}

/// Canonical chain transition carried by [`ChainEventEnvelope`].
///
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChainEvent {
    /// A visible chain commit or a newly settled range of blocks.
    ChainCommitted {
        /// Committed epoch payload.
        committed: ChainEpochCommitted,
    },
    /// A range that had not yet reached the settled tip was replaced.
    ChainReorged {
        /// Previously visible range invalidated by this transition.
        reverted: ChainRangeReverted,
        /// Replacement range committed by this transition.
        committed: ChainEpochCommitted,
    },
    /// The stream moved its resume cursor past transitions that left this
    /// stream's blocks unchanged, such as visible commits below an unchanged
    /// settled tip. Save the envelope's cursor; nothing else changed.
    CursorAdvanced,
}

impl ChainEvent {
    /// Returns `true` when this event is the [`Self::ChainCommitted`] variant.
    ///
    /// Convenience for consumers that need a single boolean for tip-change
    /// notifications without `match`-ing on every variant.
    #[must_use]
    pub const fn is_chain_committed(&self) -> bool {
        matches!(self, Self::ChainCommitted { .. })
    }
}

/// Durable range committed by one chain event.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChainEpochCommitted {
    /// Chain epoch visible after the commit.
    pub chain_epoch: ChainEpoch,
    /// Inclusive block range ending at the stream family's tip.
    /// A visible metadata-only commit can carry an empty range.
    pub block_range: BlockHeightRange,
}

/// Durable range reverted by one chain event.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChainRangeReverted {
    /// Chain epoch that contained the reverted range.
    pub chain_epoch: ChainEpoch,
    /// Inclusive block range invalidated by this transition.
    pub block_range: BlockHeightRange,
}

define_opaque_cursor!(
    /// Opaque mempool-event cursor.
    MempoolEventCursor,
    "Creates a cursor from bytes previously returned by Zinder."
);

/// Bounded snapshot request for [`ChainIndex::mempool_snapshot`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct MempoolSnapshotRequest {
    /// Server-enforced maximum entry count.
    pub max_entries: u32,
    /// Optional next-page cursor returned by a previous paged snapshot.
    pub from_cursor: Option<MempoolSnapshotCursor>,
}

define_opaque_cursor!(
    /// Opaque next-page cursor for paged mempool snapshots.
    ///
    /// Pass the cursor returned in one snapshot page to the next request. The
    /// cursor binds the durable event-resume anchor and the last transaction id in
    /// that page; callers must treat its bytes as opaque.
    MempoolSnapshotCursor,
    "Creates a snapshot cursor from bytes returned by Zinder."
);

/// Snapshot view returned by [`ChainIndex::mempool_snapshot`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MempoolSnapshotView {
    /// Chain epoch visible at snapshot time.
    pub chain_epoch: ChainEpoch,
    /// Upstream source tip under which the mempool generation was certified.
    pub source_tip: BlockId,
    /// `MempoolEvents` after-cursor anchored at the moment the snapshot walk
    /// began; identical on every page of one paged walk. `None` when the
    /// server had applied no mempool event yet, in which case a consumer
    /// subscribes with [`EventStreamStart::EarliestRetained`]. Replaying from
    /// it yields at-least-once delivery; consumers apply events idempotently.
    pub events_resume_cursor: Option<MempoolEventCursor>,
    /// Milliseconds since the current source generation's snapshot was certified.
    pub snapshot_age_millis: u64,
    /// Hydrated mempool entries.
    pub entries: Vec<MempoolEntry>,
    /// Next-page cursor when the response was truncated.
    pub next_cursor: Option<MempoolSnapshotCursor>,
}

/// Cursor-bound mempool source-event delivered to resumable consumers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MempoolEventEnvelope {
    /// Cursor for resuming strictly after this event.
    pub cursor: MempoolEventCursor,
    /// Monotonic sequence in the mempool-event stream. Independent from
    /// the chain-event sequence space.
    pub event_sequence: u64,
    /// Wall-clock time when the indexer observed the source change.
    pub source_observed_unix_millis: u64,
    /// Source transition observed by the indexer.
    pub event: MempoolEvent,
}

/// Mempool source transition delivered to consumers.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[allow(
    clippy::large_enum_variant,
    reason = "Added carries the full hydrated MempoolEntry by design; consumers replay state from the event log without a follow-up snapshot call."
)]
pub enum MempoolEvent {
    /// Mempool transaction observed.
    Added {
        /// Hydrated entry observed by the indexer.
        entry: MempoolEntry,
    },
    /// Mempool transaction removed without being mined.
    Invalidated {
        /// Identifier of the invalidated transaction.
        transaction_id: TransactionId,
        /// Source-classified eviction reason.
        reason: MempoolEvictionReason,
    },
    /// Mempool transaction observed mined into a block.
    Mined {
        /// Identifier of the mined transaction.
        transaction_id: TransactionId,
        /// Height at which the source observed the mining.
        mined_height: BlockHeight,
        /// Hash of the block that mined the transaction, as observed by the
        /// source. Lifecycle consumers can resolve mined block identity
        /// without a follow-up tip read.
        block_hash: BlockHash,
    },
}

/// Mempool-event stream returned by [`ChainIndex::mempool_events`].
pub type MempoolEventStream = IndexStream<MempoolEventEnvelope>;

/// An inclusive compact scan in the order of its height endpoints.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompactRangeQuery {
    /// First height to scan.
    pub start_height: BlockHeight,
    /// Last height to scan. May be below the start height.
    pub end_height: BlockHeight,
    /// Pools to include. Empty includes every pool supported by the scan.
    /// Nullifier scans accept shielded pools.
    pub pools: Vec<CompactPool>,
    /// Optional chain epoch to read.
    pub at_epoch: Option<ChainEpochPin>,
}

impl CompactRangeQuery {
    /// Selects every pool for a scan from the first height through the last.
    #[must_use]
    pub const fn new(start_height: BlockHeight, end_height: BlockHeight) -> Self {
        Self {
            start_height,
            end_height,
            pools: Vec::new(),
            at_epoch: None,
        }
    }
}

/// Read parameters for [`ChainIndex::transparent_address_unspent_outputs`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentAddressUnspentOutputsQuery {
    /// Lock hash of the transparent address: a script address or a
    /// post-quantum lookup string. See [`TransparentLockHash`].
    pub lock_hash: TransparentLockHash,
    /// Wallet-birthday floor: minimum mined height to include.
    pub start_height: BlockHeight,
    /// Optional chain-epoch pin. `None` resolves against the live visible
    /// tip; `Some(pin)` pins the unspent read to that epoch.
    pub at_epoch: Option<ChainEpochPin>,
}

/// Stream of unspent transparent outputs returned by
/// [`ChainIndex::transparent_address_unspent_outputs`]. A stream that ends
/// without an error carried the complete unspent set at one pinned chain
/// epoch.
pub type TransparentAddressUnspentOutputsStream = IndexStream<TransparentUnspentOutputChunk>;

define_opaque_cursor!(
    /// Opaque transparent-address tx-history cursor bound to one visible-chain fence.
    TransparentHistoryCursor,
    "Creates a cursor from bytes previously returned by Zinder."
);

/// Read parameters for [`ChainIndex::transparent_address_tx_ids_in_range`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentAddressTxIdsQuery {
    /// Lock hash of the transparent address: a script address or a
    /// post-quantum lookup string. See [`TransparentLockHash`].
    pub lock_hash: TransparentLockHash,
    /// Inclusive minimum block height.
    pub start_height: BlockHeight,
    /// Inclusive maximum block height.
    pub end_height: BlockHeight,
    /// Server-bounded entry cap. `None` defers to the server default.
    pub max_entries: Option<NonZeroU32>,
    /// Optional cursor returned by a previous read. The cursor is valid only
    /// while the visible-chain event fence is unchanged.
    pub from_cursor: Option<TransparentHistoryCursor>,
    /// Optional expected response epoch. `None` accepts the server's current
    /// epoch; `Some(pin)` rejects a response header from any other epoch.
    pub at_epoch: Option<ChainEpochPin>,
}

/// One streamed tx-history chunk.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentAddressTransactionChunk {
    /// Chain epoch used to answer this chunk.
    pub chain_epoch: ChainEpoch,
    /// Indexed tx-history artifact.
    pub artifact: TransparentAddressTxIndexArtifact,
    /// Resume cursor on the last chunk when more entries may be available.
    pub cursor: Option<TransparentHistoryCursor>,
}

/// Stream of tx-history chunks returned by
/// [`ChainIndex::transparent_address_tx_ids_in_range`].
pub type TransparentAddressTxIdsStream = IndexStream<TransparentAddressTransactionChunk>;

/// One streamed unspent transparent output.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentUnspentOutputChunk {
    /// Chain epoch pinned for the entire stream.
    pub chain_epoch: ChainEpoch,
    /// Single unspent output.
    pub output: TransparentUnspentOutput,
}

/// Spend status of a batch of transparent outpoints, read at one chain epoch.
///
/// Returned by [`ChainSnapshot::transparent_outpoint_spend_status`] and
/// [`ChainIndex::transparent_outpoint_spend_status`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentOutpointSpendStatuses {
    /// Chain epoch every status was read at.
    pub chain_epoch: ChainEpoch,
    /// One status per requested outpoint, in request order and including
    /// duplicates, so it zips with the requested slice.
    pub statuses: Vec<TransparentOutpointSpendStatus>,
}

/// The network-upgrade activation table an index serves, with the chain
/// epoch it was read from.
///
/// All three come from one server answer, so a caller decides whether each
/// upgrade is active by comparing its activation height with
/// `chain_epoch.visible_tip_height`, without a second request that could see
/// another epoch.
///
/// `freshness` is the canonical writer's attestation as the reader relayed
/// it, not a check of the returned tip: a reader can serve an older or
/// replaced tip while its writer reports itself current or catching up. The
/// server relays it as `Unknown` when the writer made it with a schedule
/// revision other than the one this table is, so a `Current` attestation
/// never vouches for an older table at an unchanged tip. Before treating a
/// difference from your own schedule as a divergence, check
/// [`Self::current_tip_deadline`] with the time you sent the request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NetworkUpgradeSchedule {
    /// Chain epoch of the serving data the table was read from.
    pub chain_epoch: ChainEpoch,
    /// The canonical writer's freshness attestation, as the reader relayed
    /// it with this answer. It does not attest `chain_epoch`'s tip; compare
    /// `confirmed_block` with that tip. [`ChainFreshness::unknown`] when the
    /// server sent none.
    pub freshness: ChainFreshness,
    /// Activation table the index's canonical writer admitted from its node.
    pub activations: NetworkUpgradeActivations,
}

impl NetworkUpgradeSchedule {
    /// Returns until when the writer's attestation vouches that
    /// `chain_epoch`'s visible tip, and so this table, is current, or `None`
    /// when it does not vouch for it now.
    ///
    /// `sent_at` is the monotonic time taken before the request was sent.
    /// The attestation must be
    /// [`ChainFreshnessState::Current`](crate::ChainFreshnessState::Current),
    /// confirm exactly the returned tip, and carry an age below
    /// [`DEFAULT_CHAIN_FRESHNESS_MAX_AGE`](zinder_core::DEFAULT_CHAIN_FRESHNESS_MAX_AGE).
    /// Its remaining lifetime is counted from `sent_at`, so time the answer
    /// spent in flight shortens it rather than being missed.
    #[must_use]
    pub fn current_tip_deadline(&self, sent_at: std::time::Instant) -> Option<std::time::Instant> {
        self.current_tip_deadline_at(sent_at, std::time::Instant::now())
    }

    fn current_tip_deadline_at(
        &self,
        sent_at: std::time::Instant,
        now: std::time::Instant,
    ) -> Option<std::time::Instant> {
        let tip = BlockId::new(
            self.chain_epoch.visible_tip_height,
            self.chain_epoch.visible_tip_hash,
        );
        if self.freshness.state != zinder_core::ChainFreshnessState::Current
            || self.freshness.confirmed_block != Some(tip)
        {
            return None;
        }
        let remaining = zinder_core::DEFAULT_CHAIN_FRESHNESS_MAX_AGE
            .checked_sub(self.freshness.age?)
            .filter(|remaining| !remaining.is_zero())?;
        let deadline = sent_at.checked_add(remaining)?;
        (now < deadline).then_some(deadline)
    }
}

/// Chain view pinned to one [`ChainEpoch`].
///
/// Capture resolves [`ChainIndex::current_epoch`] exactly once. On the remote
/// client this sends a `VisibleTipBlock` RPC. Canonical requests forward
/// that epoch id, and address-history streams validate their
/// mandatory response header against it. A multi-call operation either
/// remains on one chain view or receives
/// [`IndexerError::ChainEpochPinUnavailable`] after the serving implementation
/// stops retaining that epoch. On that error, capture a new snapshot and
/// restart the whole operation.
///
/// Zinder's wallet-serving runtime keeps serving an exposed epoch for the
/// endpoint's configured retention window after replacement. Reads that
/// send the snapshot's epoch id with the request, such as
/// [`Self::transparent_address_unspent_outputs`], share one view across new
/// blocks while the operation stays inside that window. The first
/// page of [`Self::transparent_address_tx_ids_in_range`] sends no epoch id:
/// the server answers it from its current epoch, so it fails once a newer
/// epoch is published. Its continuation pages resume on the epoch that issued
/// them.
///
/// `H` is the handle the snapshot reads through. [`ChainIndex::snapshot`]
/// returns the borrowed `ChainSnapshot<&I>`, which is `Copy`.
/// [`OwnedChainSnapshot`] holds an [`Arc`] instead, for consumer APIs that must
/// keep a cloneable, `'static` view. Both forms pin every read the same way.
#[derive(Clone, Copy)]
pub struct ChainSnapshot<H> {
    chain_index: H,
    chain_epoch: ChainEpoch,
    coverage: DataCoverage,
}

/// Range stream that reports at most the snapshot's settled tip as its
/// settlement cutoff, even when a same-tip reader with a smaller reorg
/// window answered it.
struct SettlementCeiling<T> {
    blocks: IndexStream<T>,
    ceiling: BlockId,
}

impl<T> Stream for SettlementCeiling<T> {
    type Item = Result<T, IndexerError>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let ceiling = self.ceiling;
        self.blocks.as_mut().poll_next(cx).map(|block| {
            block.map(|block| {
                block.map_err(|error| error.with_lowest_compact_range_settled_tip(ceiling))
            })
        })
    }
}

/// Owned, cloneable chain view pinned to one [`ChainEpoch`].
///
/// This is [`ChainSnapshot`] over an [`Arc`], for consumer APIs that must
/// retain a `'static` chain view, including `OwnedChainSnapshot<dyn ChainIndex>`.
#[cfg(feature = "remote")]
pub type OwnedChainSnapshot<I = crate::RemoteChainIndex> = ChainSnapshot<Arc<I>>;

/// Owned, cloneable chain view pinned to one [`ChainEpoch`].
///
/// This is [`ChainSnapshot`] over an [`Arc`], for consumer APIs that must
/// retain a `'static` chain view, including `OwnedChainSnapshot<dyn ChainIndex>`.
#[cfg(not(feature = "remote"))]
pub type OwnedChainSnapshot<I> = ChainSnapshot<Arc<I>>;

impl<H> ChainSnapshot<H>
where
    H: Deref + Sync,
    H::Target: ChainIndex,
{
    /// Captures the chain index's current visible epoch exactly once.
    pub async fn capture(chain_index: H) -> Result<Self, IndexerError> {
        let (chain_epoch, coverage) = chain_index.current_epoch_and_coverage().await?;
        Ok(Self {
            chain_index,
            chain_epoch,
            coverage,
        })
    }

    /// Builds a snapshot from an epoch and coverage that one response stated
    /// together, without reading the epoch again.
    #[cfg(feature = "remote")]
    pub(crate) const fn from_stated_epoch(
        chain_index: H,
        chain_epoch: ChainEpoch,
        coverage: DataCoverage,
    ) -> Self {
        Self {
            chain_index,
            chain_epoch,
            coverage,
        }
    }

    fn index(&self) -> &H::Target {
        &self.chain_index
    }

    /// Returns the epoch used by every canonical read on this snapshot.
    #[must_use]
    pub const fn chain_epoch(&self) -> ChainEpoch {
        self.chain_epoch
    }

    /// Returns the data coverage the server stated for the snapshot's epoch.
    ///
    /// Check it before a read that needs history from a given height or an
    /// optional data class. Coverage is unknown, and fails every check, when
    /// the server stated none.
    #[must_use]
    pub const fn coverage(&self) -> DataCoverage {
        self.coverage
    }

    /// Caps the settlement cutoff of every error `stream` reports at the
    /// snapshot's settled tip. Every stream a snapshot returns goes through
    /// it, because a same-tip reader with a smaller reorg window can answer
    /// the stream and report a higher settled tip.
    fn below_settlement_ceiling<T: 'static>(&self, stream: IndexStream<T>) -> IndexStream<T> {
        Box::pin(SettlementCeiling {
            blocks: stream,
            ceiling: BlockId::new(
                self.chain_epoch.settled_tip_height,
                self.chain_epoch.settled_tip_hash,
            ),
        })
    }

    /// Returns the captured epoch's visible-tip block identity.
    pub async fn visible_tip_block(&self) -> Result<BlockId, IndexerError> {
        self.index()
            .visible_tip_block(Some(self.chain_epoch.pin()))
            .await
    }

    /// Returns the captured epoch's settled-tip block identity.
    pub async fn settled_tip_block(&self) -> Result<BlockId, IndexerError> {
        self.index()
            .settled_tip_block(Some(self.chain_epoch.pin()))
            .await
    }

    /// Resolves a block selector against the captured canonical epoch.
    pub async fn block_id_by_selector(
        &self,
        selector: BlockSelector,
    ) -> Result<BlockId, IndexerError> {
        self.index()
            .block_id_by_selector(selector, Some(self.chain_epoch.pin()))
            .await
    }

    /// Returns a typed block header from the captured canonical epoch.
    pub async fn block_header_by_selector(
        &self,
        selector: BlockSelector,
    ) -> Result<BlockHeader, IndexerError> {
        self.index()
            .block_header_by_selector(selector, Some(self.chain_epoch.pin()))
            .await
    }

    /// Fetches the exact consensus header, including the Equihash solution.
    pub async fn consensus_header_by_selector(
        &self,
        selector: BlockSelector,
    ) -> Result<Vec<u8>, IndexerError> {
        self.index()
            .consensus_header_by_selector(selector, Some(self.chain_epoch.pin()))
            .await
    }

    /// Fetches unverified ZIP 221 evidence for an independent verifier.
    pub async fn history_proof(
        &self,
        anchor: BlockId,
        heights: &[BlockHeight],
    ) -> Result<crate::HistoryProof, IndexerError> {
        self.index()
            .history_proof(anchor, heights, Some(self.chain_epoch.pin()))
            .await
    }

    /// Checks inclusion under an independently trusted anchor. Results follow
    /// the request order. The anchor must be strictly above every height.
    #[cfg(feature = "history-proofs")]
    pub async fn verified_history(
        &self,
        anchor: &crate::HistoryAnchor,
        heights: &[BlockHeight],
    ) -> Result<Vec<crate::VerifiedHistoryBlock>, IndexerError> {
        anchor.check_request(self.chain_epoch.network, heights)?;
        let proof = self.history_proof(anchor.block(), heights).await?;
        anchor.verify_async(heights, proof).await
    }

    /// Checks the block identity, time, and each active pool's frontier
    /// against a history proof under the trusted anchor in this snapshot.
    #[cfg(feature = "history-proofs")]
    pub async fn verified_tree_state_at(
        &self,
        height: BlockHeight,
        anchor: &crate::HistoryAnchor,
    ) -> Result<crate::VerifiedTreeState, IndexerError> {
        anchor.check_request(self.chain_epoch.network, &[height])?;
        self.index()
            .verified_tree_state_at(height, anchor, Some(self.chain_epoch.pin()))
            .await
    }

    /// Checks several tree states with one history proof in this snapshot.
    /// The results follow the requested heights. Any failure rejects the batch.
    #[cfg(feature = "history-proofs")]
    pub async fn verified_tree_states_at(
        &self,
        heights: &[BlockHeight],
        anchor: &crate::HistoryAnchor,
    ) -> Result<Vec<crate::VerifiedTreeState>, IndexerError> {
        anchor.check_request(self.chain_epoch.network, heights)?;
        self.index()
            .verified_tree_states_at(heights, anchor, Some(self.chain_epoch.pin()))
            .await
    }

    /// Authenticates a shielded scan without leaving this snapshot's view.
    #[cfg(feature = "history-proofs")]
    pub async fn authenticated_scan(
        &self,
        range: BlockHeightRange,
        anchor: &crate::HistoryAnchor,
    ) -> Result<crate::AuthenticatedScan, IndexerError> {
        self.index()
            .authenticated_scan(range, anchor, Some(self.chain_epoch.pin()))
            .await
    }

    /// Reads one compact block from the captured canonical epoch.
    pub async fn compact_block_at(
        &self,
        height: BlockHeight,
    ) -> Result<CompactBlock, IndexerError> {
        self.index()
            .compact_block_at(height, Some(self.chain_epoch.pin()))
            .await
    }

    /// Streams compact blocks from the captured canonical epoch.
    ///
    /// The blocks share the snapshot's epoch with every other read on it.
    /// On an endpoint that serves wide
    /// ranges, one call covers a whole first sync and keeps reading after
    /// the snapshot's epoch leaves retention. The snapshot's
    /// [`ChainEpoch::settled_tip_height`], or a lower settled tip that the
    /// answering reader reported, is the range's settlement cutoff when the
    /// stream ends early, including on a dropped connection. Stream errors
    /// follow [`ChainIndex::compact_blocks_in_range`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, BlockHeightRange, ChainIndex, IndexerError};
    /// use tokio_stream::StreamExt as _;
    ///
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let snapshot = client.snapshot().await?;
    /// let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(100));
    /// let mut blocks = snapshot.compact_blocks_in_range(range).await?;
    /// while let Some(block) = blocks.next().await {
    ///     let block = block?;
    ///     # let _ = block;
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn compact_blocks_in_range(
        &self,
        block_range: BlockHeightRange,
    ) -> Result<IndexStream<CompactBlock>, IndexerError> {
        let blocks = self
            .index()
            .compact_blocks_in_range(block_range, Some(self.chain_epoch.pin()))
            .await?;
        Ok(self.below_settlement_ceiling(blocks))
    }

    /// Requests one retained full block from the captured canonical epoch.
    ///
    /// Availability depends on the implementation's advertised full-block
    /// capability.
    pub async fn full_block_at(
        &self,
        height: BlockHeight,
    ) -> Result<BlockBlobArtifact, IndexerError> {
        self.index()
            .full_block_at(height, Some(self.chain_epoch.pin()))
            .await
    }

    /// Requests retained full blocks from the captured canonical epoch.
    ///
    /// Availability depends on the implementation's advertised full-block
    /// range capability.
    pub async fn full_blocks_in_range(
        &self,
        block_range: BlockHeightRange,
    ) -> Result<IndexStream<BlockBlobArtifact>, IndexerError> {
        let blocks = self
            .index()
            .full_blocks_in_range(block_range, Some(self.chain_epoch.pin()))
            .await?;
        Ok(self.below_settlement_ceiling(blocks))
    }

    /// Reads the tree state at one height from the captured canonical epoch.
    pub async fn tree_state_at(
        &self,
        height: BlockHeight,
    ) -> Result<TreeStateArtifact, IndexerError> {
        self.index()
            .tree_state_at(height, Some(self.chain_epoch.pin()))
            .await
    }

    /// Reads the latest tree-state checkpoint from the captured canonical
    /// epoch.
    pub async fn latest_tree_state_checkpoint(&self) -> Result<TreeStateArtifact, IndexerError> {
        self.index()
            .latest_tree_state_checkpoint(Some(self.chain_epoch.pin()))
            .await
    }

    /// Reads a bounded subtree-root range from the captured canonical epoch.
    pub async fn subtree_roots_in_range(
        &self,
        subtree_root_range: SubtreeRootRange,
    ) -> Result<Vec<SubtreeRootArtifact>, IndexerError> {
        self.index()
            .subtree_roots_in_range(subtree_root_range, Some(self.chain_epoch.pin()))
            .await
    }

    /// Looks up a canonical transaction without consulting live mempool state.
    ///
    /// [`TxStatus::NotFound`] means the transaction is absent from the
    /// captured epoch's canonical chain, from height 1 through its visible
    /// tip. See [`ChainIndex::transaction_by_id`] for the errors that are
    /// never reported as an absence.
    pub async fn transaction_by_id(
        &self,
        transaction_id: TransactionId,
    ) -> Result<TxStatus, IndexerError> {
        self.index()
            .transaction_by_id(transaction_id, Some(self.chain_epoch.pin()))
            .await
    }

    /// Looks up a canonical transaction's status without its body, at the
    /// captured epoch. See [`ChainIndex::transaction_status`].
    pub async fn transaction_status(
        &self,
        transaction_id: TransactionId,
    ) -> Result<TxStatus, IndexerError> {
        self.index()
            .transaction_status(transaction_id, Some(self.chain_epoch.pin()))
            .await
    }

    /// Streams compact blocks in endpoint order from the captured epoch.
    pub async fn scan_compact_blocks(
        &self,
        mut query: CompactRangeQuery,
    ) -> Result<IndexStream<CompactBlock>, IndexerError> {
        query.at_epoch = Some(self.chain_epoch.pin());
        let blocks = self.index().scan_compact_blocks(query).await?;
        Ok(self.below_settlement_ceiling(blocks))
    }

    /// Streams selected shielded nullifiers from the captured epoch.
    pub async fn scan_compact_nullifiers(
        &self,
        mut query: CompactRangeQuery,
    ) -> Result<IndexStream<CompactBlockNullifiers>, IndexerError> {
        query.at_epoch = Some(self.chain_epoch.pin());
        let blocks = self.index().scan_compact_nullifiers(query).await?;
        Ok(self.below_settlement_ceiling(blocks))
    }

    /// Returns the confirmed balance across the selected addresses.
    pub async fn transparent_address_balances(
        &self,
        addresses: &[TransparentLockHash],
    ) -> Result<TransparentAddressBalance, IndexerError> {
        self.index()
            .transparent_address_balances(addresses, Some(self.chain_epoch.pin()))
            .await
    }

    /// Streams the complete unspent set for the selected addresses.
    pub async fn transparent_addresses_unspent_outputs(
        &self,
        addresses: &[TransparentLockHash],
        start_height: BlockHeight,
    ) -> Result<TransparentAddressUnspentOutputsStream, IndexerError> {
        let outputs = self
            .index()
            .transparent_addresses_unspent_outputs(
                addresses,
                start_height,
                Some(self.chain_epoch.pin()),
            )
            .await?;
        Ok(self.below_settlement_ceiling(outputs))
    }

    /// Streams one address's unspent outputs from the captured canonical
    /// epoch.
    pub async fn transparent_address_unspent_outputs(
        &self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
    ) -> Result<TransparentAddressUnspentOutputsStream, IndexerError> {
        let outputs = self
            .index()
            .transparent_address_unspent_outputs(TransparentAddressUnspentOutputsQuery {
                lock_hash,
                start_height,
                at_epoch: Some(self.chain_epoch.pin()),
            })
            .await?;
        Ok(self.below_settlement_ceiling(outputs))
    }

    /// Streams address transaction history from the captured epoch.
    ///
    /// The snapshot replaces `query.at_epoch` with its captured epoch so
    /// the mandatory stream header makes a replaced serving pair fail closed.
    pub async fn transparent_address_tx_ids_in_range(
        &self,
        mut query: TransparentAddressTxIdsQuery,
    ) -> Result<TransparentAddressTxIdsStream, IndexerError> {
        query.at_epoch = Some(self.chain_epoch.pin());
        let transactions = self
            .index()
            .transparent_address_tx_ids_in_range(query)
            .await?;
        Ok(self.below_settlement_ceiling(transactions))
    }

    /// Reports whether each transparent outpoint is unspent, spent by a mined
    /// input, or not found on the captured epoch's chain.
    ///
    /// This is the call a wallet makes to resolve a spend of an output it
    /// already tracks, such as a librustzcash `GetSpendingTx` request. The
    /// statuses follow `outpoints` in order, so they zip with the slice. The
    /// read covers mined transactions only: a spend still in the mempool
    /// leaves the output [`TransparentOutpointSpendStatus::Unspent`].
    ///
    /// Any number of outpoints is accepted. The client splits large slices
    /// into requests of at most
    /// [`MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST`](zinder_core::MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST)
    /// outpoints, all pinned to this snapshot's epoch, and an empty slice
    /// returns no statuses without a network call.
    ///
    /// [`TransparentOutpointSpendStatus::NotFound`] is a proven absence from
    /// height 1 through the visible tip. Other outcomes are errors:
    ///
    /// - [`IndexerError::ChainEpochPinUnavailable`]: the server no longer
    ///   serves the captured epoch. Capture a new snapshot and ask again.
    /// - [`IndexerError::CanonicalHistoryUnavailable`]: the indexer's history
    ///   starts after a checkpoint and a requested outpoint is not in it, so
    ///   the indexer cannot prove the outpoint absent.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{
    /// #     ChainIndex, IndexerError, TransactionId, TransparentOutPoint,
    /// #     TransparentOutpointSpendStatus,
    /// # };
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let snapshot = client.snapshot().await?;
    /// let outpoints = [TransparentOutPoint::new(TransactionId::from_bytes([0u8; 32]), 0)];
    /// let spend_status = snapshot.transparent_outpoint_spend_status(&outpoints).await?;
    /// for (outpoint, status) in outpoints.iter().zip(&spend_status.statuses) {
    ///     match status {
    ///         TransparentOutpointSpendStatus::Unspent => {
    ///             // Still spendable through the snapshot's visible tip.
    ///         }
    ///         TransparentOutpointSpendStatus::SpentBy { transaction_id, .. } => {
    ///             // Fetch the spender at the same epoch.
    ///             let spender = snapshot.transaction_by_id(*transaction_id).await?;
    ///             # let _ = (outpoint, spender);
    ///         }
    ///         TransparentOutpointSpendStatus::NotFound => {
    ///             // No mined transaction created this output on this chain.
    ///         }
    ///     }
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn transparent_outpoint_spend_status(
        &self,
        outpoints: &[TransparentOutPoint],
    ) -> Result<TransparentOutpointSpendStatuses, IndexerError> {
        if outpoints.is_empty() {
            return Ok(TransparentOutpointSpendStatuses {
                chain_epoch: self.chain_epoch,
                statuses: Vec::new(),
            });
        }
        self.index()
            .transparent_outpoint_spend_status(outpoints, Some(self.chain_epoch.pin()))
            .await
    }
}

/// Typed network metadata, canonical and wallet-projection reads, and live
/// endpoint operations.
///
/// The public [`crate::RemoteChainIndex`] implements this trait over the native
/// query endpoint. Callers preflight the deployment's advertised
/// capabilities before depending on optional reads.
///
/// Some methods use live endpoint collaborators rather than stored chain
/// data: broadcast and chain value-pools use the query's admitted upstream
/// source, the mempool reads observe the writer's in-process mempool index,
/// the chain-event stream comes from the writer, and the wallet-plane server
/// descriptor is the endpoint's own advertisement.
///
/// Canonical reads take `at_epoch: Option<ChainEpochPin>`. `None` resolves
/// to the visible chain epoch at call time; `Some(pin)` pins the read to the
/// epoch with that visible tip, which [`ChainEpoch::pin`] returns. The pin
/// names the same chain on every reader, so a read that reaches another
/// replica answers from the same chain or fails with
/// [`IndexerError::ChainEpochPinUnavailable`]. Address history uses the
/// field as an expected response epoch and fails when the mandatory stream
/// header names another epoch.
///
/// A batch read that reports its epoch, such as
/// [`ChainIndex::transparent_outpoint_spend_status`], needs at least one
/// item and fails with [`IndexerError::InvalidRequest`] on an empty batch.
/// Code that forwards caller slices should use the [`ChainSnapshot`] form,
/// which already holds its epoch and answers an empty batch with an empty
/// result.
///
/// All trait methods take and return `zinder-core` types; generated
/// `zinder_proto::*` types appear only in adapter modules, never on this
/// public Rust API.
#[async_trait]
pub trait ChainIndex: Send + Sync + 'static {
    /// Returns the current visible chain epoch.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let epoch = client.current_epoch().await?;
    /// # let _ = epoch; Ok(()) }
    /// ```
    async fn current_epoch(&self) -> Result<ChainEpoch, IndexerError>;

    /// Returns the current visible chain epoch and the data coverage the
    /// server states for it.
    ///
    /// [`ChainSnapshot::capture`] calls this method. The default
    /// implementation reports unknown coverage; an index that knows its
    /// coverage overrides it.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let (epoch, coverage) = client.current_epoch_and_coverage().await?;
    /// # let _ = (epoch, coverage); Ok(()) }
    /// ```
    async fn current_epoch_and_coverage(&self) -> Result<(ChainEpoch, DataCoverage), IndexerError> {
        let chain_epoch = self.current_epoch().await?;
        Ok((chain_epoch, DataCoverage::unknown(&chain_epoch)))
    }

    /// Returns the network-upgrade activation table this index serves and
    /// the chain epoch it was read from, in one request.
    ///
    /// The table is the one the index's canonical writer admitted from its
    /// node. Callers discover it directly from the index instead of through
    /// a snapshot, and judge each upgrade against the returned epoch's
    /// visible tip. The answer also relays the writer's freshness
    /// attestation; take the tip as current only while
    /// [`NetworkUpgradeSchedule::current_tip_deadline`], given the time taken
    /// before the request, returns a deadline. The remote client requires
    /// [`crate::Capability::NetworkUpgradeSchedule`] and refuses a server
    /// without it with [`IndexerError::FailedPrecondition`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use std::time::Instant;
    /// # use zinder_client::{ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let sent_at = Instant::now();
    /// let schedule = client.network_upgrade_schedule().await?;
    /// // The writer's attestation covers the returned tip only while it is
    /// // current, confirms exactly that block, and has not expired since the
    /// // request was sent. Otherwise the reader may serve an older or held
    /// // tip: ask again later.
    /// if schedule.current_tip_deadline(sent_at).is_none() {
    ///     return Ok(());
    /// }
    /// let tip = schedule.chain_epoch.visible_tip_height;
    /// let active = schedule
    ///     .activations
    ///     .activations()
    ///     .iter()
    ///     .filter(|activation| activation.activation_height <= tip)
    ///     .count();
    /// # let _ = active; Ok(()) }
    /// ```
    async fn network_upgrade_schedule(&self) -> Result<NetworkUpgradeSchedule, IndexerError>;

    /// Returns the network-upgrade activation table this index serves,
    /// without its chain epoch. The default reads
    /// [`Self::network_upgrade_schedule`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let activations = client.network_upgrade_activations().await?;
    /// # let _ = activations; Ok(()) }
    /// ```
    async fn network_upgrade_activations(&self) -> Result<NetworkUpgradeActivations, IndexerError> {
        Ok(self.network_upgrade_schedule().await?.activations)
    }

    /// Captures a borrowed canonical-chain view pinned to the current epoch.
    ///
    /// The remote client sends a `VisibleTipBlock` RPC through
    /// [`Self::current_epoch`] to capture the epoch.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let snapshot = client.snapshot().await?;
    /// let tip = snapshot.visible_tip_block().await?;
    /// # let _ = tip; Ok(()) }
    /// ```
    async fn snapshot(&self) -> Result<ChainSnapshot<&Self>, IndexerError>
    where
        Self: Sized,
    {
        ChainSnapshot::capture(self).await
    }

    /// Returns the visible-tip block identity.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let block = client.visible_tip_block(None).await?;
    /// # let _ = block; Ok(()) }
    /// ```
    async fn visible_tip_block(
        &self,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<BlockId, IndexerError>;

    /// Resolves the block at the chain epoch's settled finality watermark.
    /// Wallets still scan through the pinned epoch's visible tip so their
    /// commitment-tree state matches the chain tip passed to the wallet database.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let block = client.settled_tip_block(None).await?;
    /// # let _ = block; Ok(()) }
    /// ```
    async fn settled_tip_block(
        &self,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<BlockId, IndexerError>;

    /// Resolves a block selector against the canonical best chain.
    ///
    /// Hash-only callers pass the `Hash` arm; height-only callers pass the
    /// `Height` arm and receive a normalized [`BlockId`] with the resolved
    /// hash. Returns [`IndexerError::NotFound`] when the selector addresses
    /// a block that is not visible at the request's chain epoch (reorged
    /// out or never indexed).
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, BlockSelector, ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let selector = BlockSelector::from_height(BlockHeight::new(0));
    /// let block = client.block_id_by_selector(selector, None).await?;
    /// # let _ = block; Ok(()) }
    /// ```
    async fn block_id_by_selector(
        &self,
        selector: BlockSelector,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<BlockId, IndexerError>;

    /// Returns the typed block-header read model for a block selector.
    ///
    /// The Zinder header shape is independent of the lightwalletd compact
    /// header and the upstream node's JSON-RPC `getblockheader` shape.
    /// `zinder-query` serves it as `BlockHeaderBySelector` and advertises
    /// `chain.read.block_header_by_selector_v1`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, BlockSelector, ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let selector = BlockSelector::from_height(BlockHeight::new(0));
    /// let header = client.block_header_by_selector(selector, None).await?;
    /// # let _ = header; Ok(()) }
    /// ```
    async fn block_header_by_selector(
        &self,
        selector: BlockSelector,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<BlockHeader, IndexerError>;

    /// Fetches the consensus serialization of a header. The remote adapter
    /// checks its fields and hash against the selected block. This does not
    /// establish chain membership.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, BlockSelector, ChainIndex, IndexerError};
    /// # async fn read(index: &dyn ChainIndex, height: BlockHeight) -> Result<(), IndexerError> {
    /// let selector = BlockSelector::from_height(height);
    /// let header = index.consensus_header_by_selector(selector, None).await?;
    /// # let _ = header; Ok(()) }
    /// ```
    async fn consensus_header_by_selector(
        &self,
        _selector: BlockSelector,
        _at_epoch: Option<ChainEpochPin>,
    ) -> Result<Vec<u8>, IndexerError> {
        Err(IndexerError::FailedPrecondition {
            reason: "this index does not serve consensus headers".into(),
        })
    }

    /// Fetches unverified evidence for one to eight distinct leaves below
    /// the anchor. Enable `history-proofs` for verified snapshot reads.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, BlockId, ChainIndex, IndexerError};
    /// # async fn read(index: &dyn ChainIndex, trusted_block: BlockId, height: BlockHeight) -> Result<(), IndexerError> {
    /// let proof = index.history_proof(trusted_block, &[height], None).await?;
    /// # let _ = proof; Ok(()) }
    /// ```
    async fn history_proof(
        &self,
        _anchor: BlockId,
        _heights: &[BlockHeight],
        _at_epoch: Option<ChainEpochPin>,
    ) -> Result<crate::HistoryProof, IndexerError> {
        Err(IndexerError::FailedPrecondition {
            reason: "this index does not serve history proofs".into(),
        })
    }

    /// Authenticates every shielded scan field in an ascending, inclusive range.
    ///
    /// The caller supplies an independent later anchor. The predecessor must be
    /// at or after Heartwood. The last height must be below the anchor.
    /// The returned range has no fees or transparent data. This neither selects
    /// the best chain nor authenticates complete transactions or memos.
    ///
    /// A caller pin is never refreshed. With no pin a remote read restarts the
    /// entire range once on expiry. Request at most 1,000 blocks. If a
    /// dense range exceeds the byte budget, retry a shorter range on
    /// [`IndexerError::AuthenticatedScanTooLarge`]. A failure returns no scan.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use zinder_client::{BlockHeightRange, ChainIndex, HistoryAnchor, IndexerError};
    /// # async fn read(index: &dyn ChainIndex, range: BlockHeightRange, trusted: &HistoryAnchor) -> Result<(), IndexerError> {
    /// let scan = index.authenticated_scan(range, trusted, None).await?;
    /// let (prior, blocks, end) = scan.into_parts();
    /// # let _ = (prior, blocks, end);
    /// # Ok(()) }
    /// ```
    #[cfg(feature = "history-proofs")]
    async fn authenticated_scan(
        &self,
        _range: BlockHeightRange,
        _anchor: &crate::HistoryAnchor,
        _at_epoch: Option<ChainEpochPin>,
    ) -> Result<crate::AuthenticatedScan, IndexerError> {
        Err(IndexerError::FailedPrecondition {
            reason: "this index does not serve authenticated scans".into(),
        })
    }

    /// Checks a tree state under a trusted, later block in one pinned view.
    /// Obtain the anchor independently. Supply a pin to stay within an existing
    /// sync attempt. With `None`, the remote client can repeat the two reads once
    /// in a fresh view if the first expires. It keeps the same trusted anchor.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, BlockId, ChainIndex, HistoryAnchor, IndexerError, Network};
    /// # async fn read(index: &dyn ChainIndex, checkpoint: BlockId, height: BlockHeight) -> Result<(), IndexerError> {
    /// let anchor = HistoryAnchor::new(Network::ZcashMainnet, checkpoint)?;
    /// let verified = index.verified_tree_state_at(height, &anchor, None).await?;
    /// let state = verified.into_state();
    /// # let _ = state; Ok(()) }
    /// ```
    #[cfg(feature = "history-proofs")]
    async fn verified_tree_state_at(
        &self,
        height: BlockHeight,
        anchor: &crate::HistoryAnchor,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<crate::VerifiedTreeState, IndexerError> {
        let states = self
            .verified_tree_states_at(&[height], anchor, at_epoch)
            .await?;
        let [state]: [_; 1] = states.try_into().map_err(|_| {
            IndexerError::malformed("history_proof", "expected exactly one verified state")
        })?;
        Ok(state)
    }

    /// Verifies one to eight distinct tree states with a single history proof.
    ///
    /// Results follow the request order. All heights must precede the trusted
    /// anchor. Any failed verification rejects the whole batch. Without an
    /// explicit pin, the remote client can repeat the entire read once in a
    /// fresh view if the first expires, retaining the same anchor.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, ChainIndex, HistoryAnchor, IndexerError};
    /// # async fn read(index: &dyn ChainIndex, anchor: &HistoryAnchor, prior: BlockHeight, end: BlockHeight) -> Result<(), IndexerError> {
    /// let states = index.verified_tree_states_at(&[prior, end], anchor, None).await?;
    /// # let _ = states; Ok(()) }
    /// ```
    #[cfg(feature = "history-proofs")]
    async fn verified_tree_states_at(
        &self,
        heights: &[BlockHeight],
        anchor: &crate::HistoryAnchor,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<Vec<crate::VerifiedTreeState>, IndexerError> {
        anchor.check_heights(heights)?;
        let (network, pin) = if let Some(pin) = at_epoch {
            (self.server_info().await?.network, pin)
        } else {
            let epoch = self.current_epoch().await?;
            (epoch.network, epoch.pin())
        };
        anchor.check_request(network, heights)?;
        let proof = self
            .history_proof(anchor.block(), heights, Some(pin))
            .await?;
        anchor
            .verify_states_in_view(self, pin, heights, proof)
            .await
    }

    /// Reads one compact block artifact.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let block = client.compact_block_at(BlockHeight::new(0), None).await?;
    /// # let _ = block; Ok(()) }
    /// ```
    async fn compact_block_at(
        &self,
        height: BlockHeight,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<CompactBlock, IndexerError>;

    /// Streams compact block artifacts for an inclusive range.
    ///
    /// Every block comes from one chain epoch: `at_epoch` when present,
    /// otherwise the epoch visible when the request is answered. Blocks
    /// arrive in ascending height order, and a stream that yields no error
    /// covers every requested height. A remote stream that violates this
    /// contract, including a missing, late, or repeated chain-view header,
    /// ends with [`IndexerError::MalformedResponse`]. The stream ends after
    /// its first error.
    ///
    /// The range can be any width inside the endpoint's retained history.
    /// For a range wider than 1,000 blocks, [`crate::RemoteChainIndex`]
    /// checks the endpoint's advertised capabilities and requires
    /// `Capability::WideCompactBlockRange`, failing closed with
    /// [`IndexerError::FailedPrecondition`] if the endpoint does not
    /// advertise it.
    ///
    /// A wide stream reads blocks at or below its epoch's settled tip from
    /// later epochs, because they never change, and checks every block above
    /// it against its epoch. It ends with
    /// [`IndexerError::CompactRangeEpochUnavailable`] when a block above the
    /// settled tip changed. That error reports the epoch's settled tip as a
    /// settlement cutoff, which can lie above or below every block the
    /// stream sent. A reorg can have replaced sent blocks above it, so keep
    /// only the sent blocks at or below the cutoff, discard the rest, and
    /// read every requested height you did not keep from a new snapshot.
    /// Any other server or transport failure after the header, such as a
    /// dropped connection, ends the stream with
    /// [`IndexerError::CompactRangeInterrupted`], which carries the same
    /// cutoff, so an unpinned call can resume as well;
    /// [`IndexerError::compact_range_settled_tip`] reads it from either
    /// error. Never substitute a newer epoch's settled tip, which can cover
    /// heights a reorg replaced after the stream sent them. When that method
    /// returns `None`, the range ended before its header or the server broke
    /// the stream contract, so discard any blocks it sent. A contract error
    /// nested as the `cause` of [`IndexerError::CompactRangeInterrupted`]
    /// counts the same as a bare [`IndexerError::MalformedResponse`].
    ///
    /// Wallets that combine the blocks with tree states or other reads
    /// should stream through a [`ChainSnapshot`] so every read shares the
    /// same epoch.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, BlockHeightRange, ChainIndex, IndexerError};
    /// use tokio_stream::StreamExt as _;
    ///
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let chain_epoch = client.current_epoch().await?;
    /// let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(100));
    /// let mut blocks = client
    ///     .compact_blocks_in_range(range, Some(chain_epoch.pin()))
    ///     .await?;
    /// while let Some(block) = blocks.next().await {
    ///     let block = block?;
    ///     // Scan `block` for wallet-relevant notes.
    ///     # let _ = block;
    /// }
    /// # Ok(()) }
    /// ```
    async fn compact_blocks_in_range(
        &self,
        block_range: BlockHeightRange,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<IndexStream<CompactBlock>, IndexerError>;

    /// Reads one full serialized block.
    ///
    /// This is an optional protocol method. A serving implementation also
    /// requires retained block blobs (`raw_blob_policy = "all"`); heights with
    /// no retained blob return [`IndexerError::ArtifactUnavailable`]. Remote
    /// callers must preflight `chain.read.full_block_at_v1`; an admitted
    /// wallet-serving endpoint advertises it only for `all` retention.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let block = client.full_block_at(BlockHeight::new(0), None).await?;
    /// # let _ = block; Ok(()) }
    /// ```
    async fn full_block_at(
        &self,
        height: BlockHeight,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<BlockBlobArtifact, IndexerError>;

    /// Streams full serialized blocks for an inclusive range.
    ///
    /// This is an optional protocol method. A serving implementation also
    /// requires retained block blobs (`raw_blob_policy = "all"`); the stream
    /// errors on the first height with no retained blob. Remote callers must
    /// preflight `chain.read.full_block_range_v1`; an admitted
    /// wallet-serving endpoint advertises it only for `all` retention.
    ///
    /// A stream that is still open when the server stops serving its epoch
    /// ends with [`IndexerError::ChainEpochPinUnavailable`] after the blocks
    /// already delivered. Those blocks are not the complete range: discard
    /// them and read the range again at a fresh epoch.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, BlockHeightRange, ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let range = BlockHeightRange::inclusive(BlockHeight::new(0), BlockHeight::new(0));
    /// let stream = client.full_blocks_in_range(range, None).await?;
    /// # let _ = stream; Ok(()) }
    /// ```
    async fn full_blocks_in_range(
        &self,
        block_range: BlockHeightRange,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<IndexStream<BlockBlobArtifact>, IndexerError>;

    /// Reads the tree-state artifact at exactly `height`.
    ///
    /// `at_epoch = None` resolves to the live tip; `Some(pin)` pins the
    /// read to that chain epoch. The returned artifact's height always equals
    /// `height`.
    ///
    /// `RemoteChainIndex` asks the query plane, which serves a stored
    /// checkpoint when one exists at `height` and otherwise rebuilds the tree
    /// state from the nearest stored checkpoint below it and the stored compact
    /// blocks, without contacting a node. A server that is already running its
    /// limit of rebuilds refuses the request with
    /// [`ErrorReason::TreeStateReplayLimitReached`](crate::ErrorReason::TreeStateReplayLimitReached)
    /// and [`RetryPolicy::RetryWithBackoff`](crate::RetryPolicy::RetryWithBackoff).
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let tree = client.tree_state_at(BlockHeight::new(0), None).await?;
    /// # let _ = tree; Ok(()) }
    /// ```
    async fn tree_state_at(
        &self,
        height: BlockHeight,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<TreeStateArtifact, IndexerError>;

    /// Reads the tree-state artifact at the visible tip.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let tree = client.latest_tree_state_checkpoint(None).await?;
    /// # let _ = tree; Ok(()) }
    /// ```
    async fn latest_tree_state_checkpoint(
        &self,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<TreeStateArtifact, IndexerError>;

    /// Reads subtree roots for a bounded range.
    ///
    /// `max_entries` must not exceed
    /// [`MAX_SUBTREE_ROOTS_PER_REQUEST`](crate::MAX_SUBTREE_ROOTS_PER_REQUEST).
    /// A remote endpoint reports larger requests as
    /// [`ErrorReason::SubtreeRootRangeTooLarge`](crate::ErrorReason::SubtreeRootRangeTooLarge)
    /// with [`RetryPolicy::ClientError`](crate::RetryPolicy::ClientError).
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use std::num::NonZeroU32;
    /// # use zinder_client::{
    /// #     ChainIndex, IndexerError, ShieldedProtocol, SubtreeRootIndex, SubtreeRootRange,
    /// # };
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// # let Some(max_entries) = NonZeroU32::new(1) else { return Ok(()) };
    /// let range = SubtreeRootRange::new(
    ///     ShieldedProtocol::Sapling,
    ///     SubtreeRootIndex::new(0),
    ///     max_entries,
    /// );
    /// let roots = client.subtree_roots_in_range(range, None).await?;
    /// # let _ = roots; Ok(()) }
    /// ```
    async fn subtree_roots_in_range(
        &self,
        subtree_root_range: SubtreeRootRange,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<Vec<SubtreeRootArtifact>, IndexerError>;

    /// Looks up a transaction by id.
    ///
    /// `Some(pin)` pins the read to that epoch's canonical chain and never
    /// consults mempool state. `None` reads the visible epoch's canonical
    /// chain and, on a miss, the writer's live mempool at that same epoch.
    ///
    /// [`TxStatus::NotFound`] is a proven absence: the server searched the
    /// canonical chain of the answering epoch from height 1 through its
    /// visible tip (and, without a pin, the live mempool at that epoch) and
    /// found nothing. A pinned absence is checked against the pin. Every
    /// other outcome is an error, never `NotFound`:
    ///
    /// - [`IndexerError::CanonicalHistoryUnavailable`]: the indexer's history
    ///   starts after a checkpoint, so it cannot prove an absence. Without a
    ///   pin, the indexer still reports a pending transaction as
    ///   [`TxStatus::InMempool`] and returns this error only when the mempool
    ///   missed too.
    /// - [`IndexerError::TransactionAbsenceUnverified`]: the server answered
    ///   `NOT_FOUND` without the typed absence signal or history floor metadata,
    ///   so the lookup result is ambiguous.
    /// - [`IndexerError::ChainEpochPinUnavailable`]: the pinned epoch is not
    ///   served or, without a pin, the writer's mempool view has not yet caught
    ///   up with the writer's chain epoch. Retry the lookup.
    /// - Storage, missing-epoch, and dependency failures keep their own typed
    ///   variants, including [`IndexerError::ArtifactUnavailable`],
    ///   [`IndexerError::NotFound`] for a block outside the best chain, and
    ///   [`IndexerError::RemoteFailure`].
    ///
    /// `TxStatus::NotFound` carries no epoch. After an unpinned lookup the
    /// caller cannot tell which epoch, and so which heights, the absence
    /// covers, and the mempool half of an unpinned absence is best effort
    /// around reorgs and block boundaries: it can report a miss for a
    /// transaction that is still pending or was just mined. A decision that
    /// depends on the transaction never being mined, such as releasing a
    /// payment, must therefore use a pinned lookup, which never consults the
    /// mempool: take a
    /// [`ChainSnapshot`](crate::ChainSnapshot) whose epoch's visible tip
    /// covers the height being judged and look the transaction up through it.
    /// A pinned lookup never reports [`TxStatus::InMempool`]; make an
    /// unpinned lookup as well when the pending state matters.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError, TransactionId};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let status = client
    ///     .transaction_by_id(TransactionId::from_bytes([0u8; 32]), None)
    ///     .await?;
    /// # let _ = status; Ok(()) }
    /// ```
    async fn transaction_by_id(
        &self,
        transaction_id: TransactionId,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<TxStatus, IndexerError>;

    /// Looks up a transaction's status without reading its body.
    ///
    /// Answers like [`Self::transaction_by_id`], with the same absence
    /// guarantees and errors, except that a mined status never carries
    /// transaction bytes. A located transaction whose body the server cannot
    /// supply, as on a store that follows a pruned node, still returns
    /// [`TxStatus::Mined`] with the block location and chain context, and the
    /// lookup never fails because the body is unavailable.
    ///
    /// A remote index checks that the endpoint advertises
    /// [`Capability::TransactionStatus`](crate::Capability::TransactionStatus)
    /// first and otherwise returns [`IndexerError::FailedPrecondition`]
    /// without sending the request, because an endpoint without it would
    /// ignore the status-only selector and read the body. Pinned lookups also
    /// require [`Capability::VisibleTipPin`](crate::Capability::VisibleTipPin)
    /// on every attempt. A mined answer
    /// that still carries transaction bytes fails with
    /// [`IndexerError::MalformedResponse`]. The default implementation
    /// returns [`IndexerError::FailedPrecondition`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError, TransactionId, TxStatus};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let snapshot = client.snapshot().await?;
    /// if let TxStatus::Mined(mined) = snapshot
    ///     .transaction_status(TransactionId::from_bytes([0u8; 32]))
    ///     .await?
    /// {
    ///     let _height = mined.location.block_height;
    /// }
    /// # Ok(()) }
    /// ```
    async fn transaction_status(
        &self,
        _transaction_id: TransactionId,
        _at_epoch: Option<ChainEpochPin>,
    ) -> Result<TxStatus, IndexerError> {
        Err(IndexerError::FailedPrecondition {
            reason: "the chain index does not support status-only transaction lookups".to_owned(),
        })
    }

    /// Scans compact blocks in the requested order with the selected pools.
    ///
    /// A successful stream covers every requested height at one chain epoch.
    /// For descending requests, set `start_height` above `end_height`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, ChainIndex, CompactPool, CompactRangeQuery, IndexerError};
    /// # async fn scan<T: ChainIndex>(index: &T) -> Result<(), IndexerError> {
    /// let snapshot = index.snapshot().await?;
    /// let mut query = CompactRangeQuery::new(BlockHeight::new(200), BlockHeight::new(101));
    /// query.pools = vec![CompactPool::Orchard];
    /// let _blocks = snapshot.scan_compact_blocks(query).await?;
    /// # Ok(()) }
    /// ```
    async fn scan_compact_blocks(
        &self,
        query: CompactRangeQuery,
    ) -> Result<IndexStream<CompactBlock>, IndexerError> {
        if query.start_height <= query.end_height && query.pools.is_empty() {
            return self
                .compact_blocks_in_range(
                    BlockHeightRange::inclusive(query.start_height, query.end_height),
                    query.at_epoch,
                )
                .await;
        }
        Err(IndexerError::FailedPrecondition {
            reason: "the chain index does not support descending or pool-filtered scans".to_owned(),
        })
    }

    /// Scans shielded nullifiers in block and transaction order at one epoch.
    ///
    /// This stream carries block identities and selected nullifiers for spend
    /// detection. It can scan heights in either direction.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, ChainIndex, CompactRangeQuery, IndexerError};
    /// # async fn scan<T: ChainIndex>(index: &T) -> Result<(), IndexerError> {
    /// let query = CompactRangeQuery::new(BlockHeight::new(1), BlockHeight::new(100));
    /// let _nullifiers = index.scan_compact_nullifiers(query).await?;
    /// # Ok(()) }
    /// ```
    async fn scan_compact_nullifiers(
        &self,
        query: CompactRangeQuery,
    ) -> Result<IndexStream<CompactBlockNullifiers>, IndexerError>;

    /// Returns the confirmed balance across a bounded address batch at one epoch.
    ///
    /// Supply 1 to 256 lock hashes. Duplicate addresses count once.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError, TransparentLockHash};
    /// # async fn balances<T: ChainIndex>(index: &T, addresses: &[TransparentLockHash]) -> Result<(), IndexerError> {
    /// let snapshot = index.snapshot().await?;
    /// let balance = snapshot.transparent_address_balances(addresses).await?;
    /// # let _ = balance.confirmed_zat; Ok(()) }
    /// ```
    async fn transparent_address_balances(
        &self,
        addresses: &[TransparentLockHash],
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<TransparentAddressBalance, IndexerError>;

    /// Streams the complete unspent set across a bounded address batch at one epoch.
    ///
    /// Supply 1 to 256 lock hashes. Outputs are grouped by each distinct
    /// address in first-seen order. The mined height floor applies to every address.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{BlockHeight, ChainIndex, IndexerError, TransparentLockHash};
    /// # async fn outputs<T: ChainIndex>(index: &T, addresses: &[TransparentLockHash]) -> Result<(), IndexerError> {
    /// let snapshot = index.snapshot().await?;
    /// let _outputs = snapshot
    ///     .transparent_addresses_unspent_outputs(addresses, BlockHeight::new(1))
    ///     .await?;
    /// # Ok(()) }
    /// ```
    async fn transparent_addresses_unspent_outputs(
        &self,
        addresses: &[TransparentLockHash],
        start_height: BlockHeight,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<TransparentAddressUnspentOutputsStream, IndexerError>;

    /// Streams the complete unspent transparent output set for one
    /// transparent address at a single pinned chain epoch.
    ///
    /// The stream cannot be truncated: there is no cursor and no entry
    /// cap. Zinder reads the set as the stream is consumed, so a consumer
    /// that processes each output as it arrives keeps memory bounded;
    /// collecting the stream costs memory proportional to the address's
    /// unspent set. Dropping the stream stops the server's reads.
    ///
    /// A stream that is still open when the server stops serving its epoch
    /// ends with [`IndexerError::ChainEpochPinUnavailable`] after the outputs
    /// already delivered. Those outputs are not a complete set: discard them
    /// and read the address again at a fresh epoch.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{
    /// #     BlockHeight, ChainIndex, Network, TransparentLockHash,
    /// #     TransparentAddressUnspentOutputsQuery,
    /// # };
    /// # async fn demo<T: ChainIndex>(
    /// #     client: &T,
    /// #     address: &str,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// // `address` is a P2PKH or P2SH address, or a post-quantum lookup string.
    /// let query = TransparentAddressUnspentOutputsQuery {
    ///     lock_hash: TransparentLockHash::of_address(address, Network::ZcashMainnet)?,
    ///     start_height: BlockHeight::new(0),
    ///     at_epoch: None,
    /// };
    /// let stream = client.transparent_address_unspent_outputs(query).await?;
    /// # let _ = stream; Ok(()) }
    /// ```
    async fn transparent_address_unspent_outputs(
        &self,
        query: TransparentAddressUnspentOutputsQuery,
    ) -> Result<TransparentAddressUnspentOutputsStream, IndexerError>;

    /// Streams ascending transparent-address tx-history index entries.
    ///
    /// The returned rows and any resume cursor are bound to the response's
    /// visible chain epoch. `query.at_epoch` validates that header without
    /// adding a wire field. A reorg invalidates a prior resume cursor rather
    /// than resuming it against a different branch.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{
    /// #     BlockHeight, ChainIndex, IndexerError, TransparentLockHash,
    /// #     TransparentAddressTxIdsQuery,
    /// # };
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let query = TransparentAddressTxIdsQuery {
    ///     lock_hash: TransparentLockHash::from_bytes([0u8; 32]),
    ///     start_height: BlockHeight::new(0),
    ///     end_height: BlockHeight::new(0),
    ///     max_entries: None,
    ///     from_cursor: None,
    ///     at_epoch: None,
    /// };
    /// let stream = client.transparent_address_tx_ids_in_range(query).await?;
    /// # let _ = stream; Ok(()) }
    /// ```
    async fn transparent_address_tx_ids_in_range(
        &self,
        query: TransparentAddressTxIdsQuery,
    ) -> Result<TransparentAddressTxIdsStream, IndexerError>;

    /// Reports whether each transparent outpoint is unspent, spent by a mined
    /// input, or not found, reading every outpoint at one chain epoch.
    ///
    /// Prefer [`ChainSnapshot::transparent_outpoint_spend_status`], which
    /// pins the read to the snapshot's epoch. `None` reads at the visible
    /// epoch at call time; `Some(pin)` pins the read and fails with
    /// [`IndexerError::ChainEpochPinUnavailable`] when the server no longer
    /// serves that epoch. Implementations split slices longer than
    /// [`MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST`](zinder_core::MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST)
    /// and pin every later request to the first response's epoch. An empty
    /// slice fails with [`IndexerError::InvalidRequest`], because the
    /// response must name the epoch it was read at; the snapshot form returns
    /// an empty result at its epoch instead. The other errors match the
    /// snapshot form.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError, TransactionId, TransparentOutPoint};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let outpoints = [TransparentOutPoint::new(TransactionId::from_bytes([0u8; 32]), 0)];
    /// let spend_status = client
    ///     .transparent_outpoint_spend_status(&outpoints, None)
    ///     .await?;
    /// # let _ = spend_status; Ok(()) }
    /// ```
    async fn transparent_outpoint_spend_status(
        &self,
        outpoints: &[TransparentOutPoint],
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<TransparentOutpointSpendStatuses, IndexerError>;

    /// Returns the wallet-plane server descriptor advertised by the endpoint.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let descriptor = client.server_info().await?;
    /// # let _ = descriptor; Ok(()) }
    /// ```
    async fn server_info(&self) -> Result<ServerInfo, IndexerError>;

    /// Reads the recommended fee per logical action from a verified upstream node.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError};
    /// # async fn recommended_fee<T: ChainIndex>(index: &T) -> Result<(), IndexerError> {
    /// let fee = index.standard_fee().await?;
    /// # let _ = fee.fee_zat(); Ok(()) }
    /// ```
    async fn standard_fee(&self) -> Result<StandardFee, IndexerError>;

    /// Reads chain-wide value-pool totals at the upstream node's current tip.
    ///
    /// The response is bound to the Zinder chain epoch visible when the writer
    /// answered the proxied source read. The response carries the source tip's
    /// height and hash so callers can verify the snapshot against a canonical
    /// chain identity. The upstream value-pool list is preserved as entries
    /// rather than projected into fixed pool names.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let pools = client.chain_value_pools_at_tip().await?;
    /// # let _ = pools; Ok(()) }
    /// ```
    async fn chain_value_pools_at_tip(&self) -> Result<ChainValuePoolsAtTip, IndexerError>;

    /// Broadcasts raw transaction bytes without mutating canonical storage.
    ///
    /// The server starts without contacting its node and sends nothing to a
    /// node that has not passed first-contact verification. Until then, and
    /// during a node outage, the call fails with
    /// [`ErrorReason::NodeUnavailable`](crate::ErrorReason::NodeUnavailable),
    /// which [`RetryPolicy::RetryWithBackoff`](crate::RetryPolicy::RetryWithBackoff)
    /// covers. A failure with that reason can follow a send whose reply was
    /// lost, so the node may hold the transaction.
    ///
    /// If a server returns
    /// [`ErrorReason::ServedViewChanged`](crate::ErrorReason::ServedViewChanged),
    /// this attempt submitted nothing. You can resend after the advertised
    /// delay. The client never resends a broadcast on its own.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError, RawTransactionBytes};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let outcome = client
    ///     .broadcast_transaction(RawTransactionBytes::new(Vec::<u8>::new()))
    ///     .await?;
    /// # let _ = outcome; Ok(()) }
    /// ```
    async fn broadcast_transaction(
        &self,
        raw_transaction: RawTransactionBytes,
    ) -> Result<TransactionBroadcastOutcome, IndexerError>;

    /// Opens a visible chain-event stream, or resumes the family of a supplied cursor.
    ///
    /// [`crate::RemoteChainIndex`] verifies the native contract revision against
    /// [`crate::MIN_SUPPORTED_CONTRACT_REVISION`] via `ServerInfo` before opening
    /// the stream.
    ///
    /// The stream fails with [`IndexerError::MalformedResponse`] instead of
    /// yielding an event whose `event_sequence` does not strictly increase or
    /// whose cursor repeats one already delivered on the stream. Cursor
    /// retention for that check is bounded, and exhausting it fails the stream
    /// the same way; reconnect from the last accepted cursor to continue.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, EventStreamStart, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let stream = client.chain_events(EventStreamStart::EarliestRetained).await?;
    /// # let _ = stream; Ok(()) }
    /// ```
    async fn chain_events(
        &self,
        start: EventStreamStart<ChainEventCursor>,
    ) -> Result<ChainEventStream, IndexerError> {
        self.chain_events_for_family(start, ChainEventStreamFamily::Visible)
            .await
    }

    /// Streams chain events for the requested family.
    ///
    /// A [Settled](ChainEventStreamFamily::Settled) subscription delivers each
    /// newly settled range as a commit on endpoints supporting the current
    /// contract revision. When resuming from a cursor, the default
    /// [Visible](ChainEventStreamFamily::Visible) selection accepts either
    /// family. Selecting Settled requires a Settled cursor.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{
    /// #     ChainEventStreamFamily, ChainIndex, EventStreamStart, IndexerError,
    /// # };
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let stream = client
    ///     .chain_events_for_family(EventStreamStart::LiveTail, ChainEventStreamFamily::Settled)
    ///     .await?;
    /// # let _ = stream; Ok(()) }
    /// ```
    async fn chain_events_for_family(
        &self,
        start: EventStreamStart<ChainEventCursor>,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventStream, IndexerError>;

    /// Streams chain events with a server-side address invalidation filter
    /// applied.
    ///
    /// `address_filter` is a list of transparent addresses: P2PKH or P2SH
    /// addresses in base58check form, or post-quantum lookup strings. An
    /// empty list disables filtering and delivers every envelope. A non-empty
    /// list narrows commit envelopes to those whose block range touches at
    /// least one of the supplied addresses; reorgs always pass through
    /// regardless of filter. A non-empty list reads
    /// `WalletIndex.TransparentAddressChainEvents`, takes at most 256
    /// addresses, and fails with [`IndexerError::FailedPrecondition`] on a
    /// server that does not advertise
    /// [`Capability::TransparentAddressChainEvents`](crate::Capability::TransparentAddressChainEvents).
    /// The cursor remains opaque. After each received
    /// envelope, read the address again with the transparent-address methods,
    /// such as [`ChainIndex::transparent_address_unspent_outputs`]: compact
    /// blocks leave out post-quantum inputs and outputs.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{
    /// #     ChainEventStreamFamily, ChainIndex, EventStreamStart, IndexerError,
    /// # };
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let stream = client
    ///     .chain_events_with_filter(
    ///         EventStreamStart::EarliestRetained,
    ///         ChainEventStreamFamily::Visible,
    ///         Vec::new(),
    ///     )
    ///     .await?;
    /// # let _ = stream; Ok(()) }
    /// ```
    async fn chain_events_with_filter(
        &self,
        start: EventStreamStart<ChainEventCursor>,
        family: ChainEventStreamFamily,
        address_filter: Vec<String>,
    ) -> Result<ChainEventStream, IndexerError>;

    /// Returns a bounded snapshot of the live mempool index.
    ///
    /// If a page cursor has expired, [`RetryPolicy::RefreshMempoolSnapshot`](crate::RetryPolicy::RefreshMempoolSnapshot)
    /// directs the caller to discard partial pages and restart with an empty cursor.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError, MempoolSnapshotRequest};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let snapshot = client
    ///     .mempool_snapshot(MempoolSnapshotRequest::default())
    ///     .await?;
    /// # let _ = snapshot; Ok(()) }
    /// ```
    async fn mempool_snapshot(
        &self,
        request: MempoolSnapshotRequest,
    ) -> Result<MempoolSnapshotView, IndexerError>;

    /// Streams replayable mempool events.
    ///
    /// An expired event cursor yields [`RetryPolicy::RefreshMempoolSnapshot`](crate::RetryPolicy::RefreshMempoolSnapshot).
    /// Read a complete snapshot and subscribe from its events resume cursor.
    ///
    /// The stream fails with [`IndexerError::MalformedResponse`] instead of
    /// yielding an event whose `event_sequence` does not strictly increase or
    /// whose cursor repeats one already delivered on the stream. Cursor
    /// retention for that check is bounded, and exhausting it fails the stream
    /// the same way; reconnect from the last accepted cursor to continue.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, EventStreamStart, IndexerError};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let stream = client.mempool_events(EventStreamStart::LiveTail).await?;
    /// # let _ = stream; Ok(()) }
    /// ```
    async fn mempool_events(
        &self,
        start: EventStreamStart<MempoolEventCursor>,
    ) -> Result<MempoolEventStream, IndexerError>;

    /// Returns whether `transaction_id` is currently visible in the live
    /// mempool index.
    ///
    /// The remote client answers this with an unpinned
    /// [`ChainIndex::transaction_by_id`], so a lookup that cannot prove the
    /// transaction absent fails with that method's errors instead of
    /// returning `false`. On an indexer whose history starts after a
    /// checkpoint, a pending transaction still returns `true`, and any other
    /// transaction that is not mined above the history floor fails with
    /// [`IndexerError::CanonicalHistoryUnavailable`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use zinder_client::{ChainIndex, IndexerError, TransactionId};
    /// # async fn demo<T: ChainIndex>(client: &T) -> Result<(), IndexerError> {
    /// let present = client
    ///     .is_in_mempool(TransactionId::from_bytes([0u8; 32]))
    ///     .await?;
    /// # let _ = present; Ok(()) }
    /// ```
    async fn is_in_mempool(&self, transaction_id: TransactionId) -> Result<bool, IndexerError>;
}

#[cfg(test)]
mod tests {
    use zinder_core::ChainEpochId;
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, ChainTipMetadata, Network, UnixTimestampMillis,
    };

    use super::*;
    use crate::{Capability, NodeServerInfo};

    /// A schedule at the stub's epoch whose attestation is `state`, confirms
    /// `confirmed`, and was `age` old when the server relayed it.
    fn schedule_attested(
        state: zinder_core::ChainFreshnessState,
        confirmed: Option<BlockId>,
        age: Option<std::time::Duration>,
    ) -> NetworkUpgradeSchedule {
        let freshness = age.map_or_else(ChainFreshness::unknown, |age| {
            ChainFreshness::observed(
                state,
                std::time::SystemTime::UNIX_EPOCH,
                age,
                confirmed,
                zinder_core::UpstreamHeights::default(),
            )
        });
        NetworkUpgradeSchedule {
            chain_epoch: StubChainIndex::new().epoch,
            freshness,
            activations: NetworkUpgradeActivations::empty(Network::ZcashRegtest),
        }
    }

    fn stub_tip() -> BlockId {
        let epoch = StubChainIndex::new().epoch;
        BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash)
    }

    #[test]
    fn a_current_attestation_of_the_returned_tip_vouches_until_its_age_runs_out() {
        use std::time::{Duration, Instant};
        let sent_at = Instant::now();
        let schedule = schedule_attested(
            zinder_core::ChainFreshnessState::Current,
            Some(stub_tip()),
            Some(Duration::from_secs(1)),
        );
        assert_eq!(
            schedule.current_tip_deadline_at(sent_at, sent_at + Duration::from_secs(2)),
            Some(sent_at + Duration::from_secs(19))
        );
    }

    /// An answer built at age 19 s that arrives 2 s after it was requested no
    /// longer vouches for anything, though it is `Current` and confirms the tip.
    #[test]
    fn an_attestation_that_expired_in_flight_vouches_for_nothing() {
        use std::time::{Duration, Instant};
        let sent_at = Instant::now();
        let schedule = schedule_attested(
            zinder_core::ChainFreshnessState::Current,
            Some(stub_tip()),
            Some(Duration::from_secs(19)),
        );
        assert_eq!(
            schedule.current_tip_deadline_at(sent_at, sent_at + Duration::from_secs(2)),
            None
        );
        assert!(
            schedule
                .current_tip_deadline_at(sent_at, sent_at + Duration::from_millis(500))
                .is_some()
        );
    }

    #[test]
    fn an_attestation_at_the_age_bound_or_without_an_age_vouches_for_nothing() {
        use std::time::{Duration, Instant};
        let sent_at = Instant::now();
        let at_bound = schedule_attested(
            zinder_core::ChainFreshnessState::Current,
            Some(stub_tip()),
            Some(Duration::from_secs(20)),
        );
        assert_eq!(at_bound.current_tip_deadline_at(sent_at, sent_at), None);
        let without_age = schedule_attested(
            zinder_core::ChainFreshnessState::Current,
            Some(stub_tip()),
            None,
        );
        assert_eq!(without_age.current_tip_deadline_at(sent_at, sent_at), None);
    }

    #[test]
    fn an_attestation_of_another_tip_or_state_vouches_for_nothing() {
        use std::time::{Duration, Instant};
        let sent_at = Instant::now();
        let age = Some(Duration::from_secs(1));
        let other_tip = BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([9u8; 32]));
        for schedule in [
            schedule_attested(
                zinder_core::ChainFreshnessState::Current,
                Some(other_tip),
                age,
            ),
            schedule_attested(zinder_core::ChainFreshnessState::Current, None, age),
            schedule_attested(
                zinder_core::ChainFreshnessState::CatchingUp,
                Some(stub_tip()),
                age,
            ),
            schedule_attested(
                zinder_core::ChainFreshnessState::Unknown,
                Some(stub_tip()),
                age,
            ),
        ] {
            assert_eq!(schedule.current_tip_deadline_at(sent_at, sent_at), None);
        }
    }

    struct StubChainIndex {
        epoch: ChainEpoch,
    }

    impl StubChainIndex {
        fn new() -> Self {
            Self {
                epoch: ChainEpoch {
                    id: ChainEpochId::new(7),
                    network: Network::ZcashRegtest,
                    visible_tip_height: BlockHeight::new(2),
                    visible_tip_hash: BlockHash::from_bytes([2u8; 32]),
                    settled_tip_height: BlockHeight::new(1),
                    settled_tip_hash: BlockHash::from_bytes([1u8; 32]),
                    artifact_schema_version: ArtifactSchemaVersion::new(1),
                    tip_metadata: ChainTipMetadata::empty(),
                    created_at: UnixTimestampMillis::new(1),
                },
            }
        }

        fn unsupported<T>() -> Result<T, IndexerError> {
            Err(IndexerError::NoVisibleChainEpoch)
        }
    }

    #[async_trait]
    impl ChainIndex for StubChainIndex {
        async fn current_epoch(&self) -> Result<ChainEpoch, IndexerError> {
            Ok(self.epoch)
        }

        #[cfg(feature = "history-proofs")]
        async fn verified_tree_state_at(
            &self,
            height: BlockHeight,
            anchor: &crate::HistoryAnchor,
            at_epoch: Option<ChainEpochPin>,
        ) -> Result<crate::VerifiedTreeState, IndexerError> {
            assert_eq!(height, self.epoch.settled_tip_height);
            assert_eq!(anchor.block().hash, self.epoch.visible_tip_hash);
            assert_eq!(at_epoch, Some(self.epoch.pin()));
            Err(IndexerError::ChainEpochPinUnavailable)
        }

        async fn network_upgrade_schedule(
            &self,
        ) -> Result<super::NetworkUpgradeSchedule, IndexerError> {
            Self::unsupported()
        }

        async fn visible_tip_block(
            &self,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<BlockId, IndexerError> {
            Self::unsupported()
        }

        async fn settled_tip_block(
            &self,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<BlockId, IndexerError> {
            Self::unsupported()
        }

        async fn block_id_by_selector(
            &self,
            _selector: BlockSelector,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<BlockId, IndexerError> {
            Self::unsupported()
        }

        async fn block_header_by_selector(
            &self,
            _selector: BlockSelector,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<BlockHeader, IndexerError> {
            Self::unsupported()
        }

        async fn compact_block_at(
            &self,
            _height: BlockHeight,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<CompactBlock, IndexerError> {
            Self::unsupported()
        }

        async fn compact_blocks_in_range(
            &self,
            _block_range: BlockHeightRange,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<IndexStream<CompactBlock>, IndexerError> {
            Self::unsupported()
        }

        async fn full_block_at(
            &self,
            _height: BlockHeight,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<BlockBlobArtifact, IndexerError> {
            Self::unsupported()
        }

        async fn full_blocks_in_range(
            &self,
            _block_range: BlockHeightRange,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<IndexStream<BlockBlobArtifact>, IndexerError> {
            Self::unsupported()
        }

        async fn tree_state_at(
            &self,
            _height: BlockHeight,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<TreeStateArtifact, IndexerError> {
            Self::unsupported()
        }

        async fn latest_tree_state_checkpoint(
            &self,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<TreeStateArtifact, IndexerError> {
            Self::unsupported()
        }

        async fn subtree_roots_in_range(
            &self,
            _subtree_root_range: SubtreeRootRange,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<Vec<SubtreeRootArtifact>, IndexerError> {
            Self::unsupported()
        }

        async fn transaction_by_id(
            &self,
            _transaction_id: TransactionId,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<TxStatus, IndexerError> {
            Self::unsupported()
        }

        async fn scan_compact_nullifiers(
            &self,
            _query: CompactRangeQuery,
        ) -> Result<IndexStream<CompactBlockNullifiers>, IndexerError> {
            Self::unsupported()
        }

        async fn transparent_address_balances(
            &self,
            _addresses: &[TransparentLockHash],
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<TransparentAddressBalance, IndexerError> {
            Self::unsupported()
        }

        async fn transparent_addresses_unspent_outputs(
            &self,
            _addresses: &[TransparentLockHash],
            _start_height: BlockHeight,
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<TransparentAddressUnspentOutputsStream, IndexerError> {
            Self::unsupported()
        }

        async fn transparent_address_unspent_outputs(
            &self,
            _query: TransparentAddressUnspentOutputsQuery,
        ) -> Result<TransparentAddressUnspentOutputsStream, IndexerError> {
            Self::unsupported()
        }

        async fn transparent_address_tx_ids_in_range(
            &self,
            _query: TransparentAddressTxIdsQuery,
        ) -> Result<TransparentAddressTxIdsStream, IndexerError> {
            Self::unsupported()
        }

        async fn transparent_outpoint_spend_status(
            &self,
            _outpoints: &[TransparentOutPoint],
            _at_epoch: Option<ChainEpochPin>,
        ) -> Result<TransparentOutpointSpendStatuses, IndexerError> {
            Self::unsupported()
        }

        async fn server_info(&self) -> Result<ServerInfo, IndexerError> {
            let mut info = ServerInfo::new(Network::ZcashRegtest, "custom-index", "0.1.0");
            info.capabilities = vec![Capability::CompactBlockScan];
            info.node = Some(NodeServerInfo::new(
                Some("1.0.0".to_owned()),
                vec!["jsonrpc".to_owned()],
            ));
            Ok(info)
        }

        async fn standard_fee(&self) -> Result<StandardFee, IndexerError> {
            Self::unsupported()
        }

        async fn chain_value_pools_at_tip(&self) -> Result<ChainValuePoolsAtTip, IndexerError> {
            Self::unsupported()
        }

        async fn broadcast_transaction(
            &self,
            _raw_transaction: RawTransactionBytes,
        ) -> Result<TransactionBroadcastOutcome, IndexerError> {
            Self::unsupported()
        }

        async fn chain_events_for_family(
            &self,
            _start: EventStreamStart<ChainEventCursor>,
            _family: ChainEventStreamFamily,
        ) -> Result<ChainEventStream, IndexerError> {
            Self::unsupported()
        }

        async fn chain_events_with_filter(
            &self,
            _start: EventStreamStart<ChainEventCursor>,
            _family: ChainEventStreamFamily,
            _address_filter: Vec<String>,
        ) -> Result<ChainEventStream, IndexerError> {
            Self::unsupported()
        }

        async fn mempool_snapshot(
            &self,
            _request: MempoolSnapshotRequest,
        ) -> Result<MempoolSnapshotView, IndexerError> {
            Self::unsupported()
        }

        async fn mempool_events(
            &self,
            _start: EventStreamStart<MempoolEventCursor>,
        ) -> Result<MempoolEventStream, IndexerError> {
            Self::unsupported()
        }

        async fn is_in_mempool(
            &self,
            _transaction_id: TransactionId,
        ) -> Result<bool, IndexerError> {
            Self::unsupported()
        }
    }

    #[cfg(feature = "history-proofs")]
    #[tokio::test]
    async fn a_snapshot_passes_its_pin_to_the_verified_read_override() -> eyre::Result<()> {
        let index = StubChainIndex::new();
        let epoch = index.epoch;
        let schedule = zinder_testkit::history_chain::history_chain()?.activations;
        let anchor = crate::HistoryAnchor::with_activations(
            BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
            schedule,
        );
        let snapshot = index.snapshot().await?;
        assert!(matches!(
            snapshot
                .verified_tree_state_at(epoch.settled_tip_height, &anchor)
                .await,
            Err(IndexerError::ChainEpochPinUnavailable)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn custom_chain_index_constructs_server_info_and_captures_snapshots()
    -> Result<(), IndexerError> {
        let index = StubChainIndex::new();
        let info = index.server_info().await?;
        assert_eq!(info.network, Network::ZcashRegtest);
        assert_eq!(info.service_name, "custom-index");
        assert_eq!(info.service_version, "0.1.0");
        assert_eq!(info.contract_revision, zinder_proto::CONTRACT_REVISION);
        assert_eq!(info.schema_version, ArtifactSchemaVersion::new(1));
        assert_eq!(
            info.node,
            Some(NodeServerInfo::new(
                Some("1.0.0".to_owned()),
                vec!["jsonrpc".to_owned()],
            ))
        );

        let borrowed = ChainSnapshot::capture(&index).await?;
        let via_trait = index.snapshot().await?;
        assert_eq!(borrowed.chain_epoch().id, ChainEpochId::new(7));
        assert_eq!(via_trait.chain_epoch(), borrowed.chain_epoch());
        let expected_epoch = borrowed.chain_epoch();

        let arc_index = Arc::new(index);
        let owned = ChainSnapshot::capture(Arc::clone(&arc_index)).await?;
        let aliased = OwnedChainSnapshot::capture(Arc::clone(&arc_index)).await?;
        let trait_object: Arc<dyn ChainIndex> = arc_index;
        let dyn_snapshot = OwnedChainSnapshot::<dyn ChainIndex>::capture(trait_object).await?;

        assert_eq!(owned.chain_epoch(), expected_epoch);
        assert_eq!(aliased.chain_epoch(), expected_epoch);
        assert_eq!(dyn_snapshot.chain_epoch(), expected_epoch);
        Ok(())
    }
}
