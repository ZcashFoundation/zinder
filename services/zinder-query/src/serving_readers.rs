//! Engine-neutral canonical and wallet reads at one admitted fence.
//!
//! A serving runtime reads stored chain data only through [`CanonicalReader`]
//! and [`WalletProjectionReader`]. Their methods answer the questions the
//! serving runtimes ask, such as a byte-bounded compact-block range or the
//! spend state of a batch of outpoints, so a request that needs several
//! lookups makes one call. No signature names a storage engine: reads fail
//! with [`StorageReadError`], and an implementation keeps blocking storage
//! work off the async runtime itself.
//!
//! Every value the interfaces carry can be built by any engine from what its
//! writer stored, such as a fence with [`CanonicalEventFence::new`], a
//! schedule with [`CanonicalActivationSchedule::first_revision`], and a
//! pending reconstruction with [`TreeStateReplay::new`].
//!
//! A caller that already holds a blocking thread, and chooses what to read
//! only once it does, drives a read on that thread with
//! [`read_on_blocking_thread`].

use std::{
    cell::Cell,
    error::Error as StdError,
    num::{NonZeroU16, NonZeroU32},
    sync::{Arc, atomic::AtomicBool},
};

use async_trait::async_trait;
use thiserror::Error;
use zinder_canonical_facts::{
    BlockSpentOutputValues, BlockSpentOutputsWithinBudget, CanonicalBlockFacts,
};
use zinder_core::{
    BlockBlobArtifact, BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact, BlockHeight,
    BlockHeightRange, BlockId, BlockSelector, CanonicalHistoryBounds, ChainEpoch, ChainEpochId,
    CompactBlock, DisplacedBlock, DisplacedBlockArchiveCoverage, FinalNoteCommitmentRoot, Network,
    NetworkUpgradeActivations, StandardFee, SubtreeRootArtifact, SubtreeRootRange,
    TransactionBlobArtifact, TransactionId, TransactionLocation, TransparentLockHash,
    TransparentOutPoint, TransparentOutpointSpendStatus,
};
use zinder_proto::compat::lightwalletd::EncodedBlock;
use zinder_store::{
    ArtifactFamily, BlockHashLookup, CanonicalActivationSchedule, CanonicalEventFence,
    ChainEventEnvelope, ChainEventStreamFamily, ChainEventStreamResume, ChainEventsResumePoint,
    CompactBlockSpliceSelection, DisplacedBlockCursor, DisplacedBlockSummaryPage,
    DisplacedFinalRootPage, DisplacedRootCursor, EncodedCompactBlockRange,
    EncodedCompactBlockRangeRequest, EventStreamStartPosition, HeightOrder, RawBlobRetention,
    ServedTreeState, StreamCursorTokenV1, TreeStateLookup, TreeStateReplay, TreeStateReplayOutcome,
};
use zinder_wallet_projection::{
    WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletProjectionReadyEvidence,
};

use crate::ArtifactKey;

/// Bounded asynchronous stream of `(height, Option<CanonicalBlockFacts>)`
/// pairs yielded in request height order without buffering every decoded block
/// in memory at once.
pub type CanonicalReplayFactsStream<'a> = std::pin::Pin<
    Box<
        dyn futures_util::Stream<
                Item = Result<(BlockHeight, Option<CanonicalBlockFacts>), StorageReadError>,
            > + Send
            + 'a,
    >,
>;

/// Outcome of reading a pre-encoded unary compact block from storage.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EncodedCompactBlockLookup {
    /// Pre-encoded protobuf wire block matching the requested splice selection.
    Block(EncodedBlock),
    /// Block height or hash is not present in the reader's retained best-chain index.
    NotFound,
    /// This reader does not support direct unary wire splicing.
    Unsupported,
}

/// Canonical chain data read at one immutable admitted fence.
///
/// The accessors return what the reader admitted with its fence and never
/// read storage. Every other method reads storage and keeps that work off
/// the async runtime. An implementation never moves its fence: a caller that
/// holds the reader reads the same chain epoch for as long as it holds it.
#[async_trait]
pub trait CanonicalReader: Send + Sync + 'static {
    /// Returns the network admitted with this reader.
    fn network(&self) -> Network;

    /// Returns the network-upgrade schedule the canonical writer admitted
    /// with this fence.
    fn network_upgrade_schedule(&self) -> Option<&CanonicalActivationSchedule>;

    /// Returns the writer-admitted network-upgrade activations table when a
    /// schedule was admitted.
    fn network_upgrade_activations(&self) -> Option<&NetworkUpgradeActivations> {
        self.network_upgrade_schedule()
            .map(CanonicalActivationSchedule::activations)
    }

    /// Reads the retained historical chain epoch matching `epoch_id`, or
    /// `Ok(None)` when the epoch is older than retained history, absent, or
    /// above [`Self::chain_epoch`]. A reader never answers an epoch its
    /// writer committed after the reader's fence.
    async fn chain_epoch_at(
        &self,
        _epoch_id: ChainEpochId,
    ) -> Result<Option<ChainEpoch>, StorageReadError> {
        Ok(None)
    }

    /// Confirms that the snapshot this reader pins still serves its chain
    /// epoch.
    ///
    /// A `PostgreSQL` snapshot pins a tip that a reorg can replace, after
    /// which this fails with [`StorageReadError::ReaderInvalidated`]. A reader
    /// whose snapshot cannot be displaced confirms it without a read.
    async fn validate_snapshot(&self) -> Result<(), StorageReadError> {
        Ok(())
    }

    /// Returns a fresh writer-published fee for the pinned tip, if available.
    async fn published_standard_fee(&self) -> Option<StandardFee> {
        None
    }

    /// Returns whether this reader serves from `PostgreSQL` rather than local
    /// `RocksDB` and settled-segment storage.
    fn is_postgres(&self) -> bool {
        false
    }

    /// Returns the raw-blob retention the store was built with.
    fn raw_blob_retention(&self) -> RawBlobRetention;

    /// Returns the replacement depth the canonical writer admitted with this
    /// fence, or `None` when the reader does not expose it.
    fn reorg_window_blocks(&self) -> Option<u32> {
        None
    }

    /// How to serve history reads, or `None` if this fence lacks complete proof material.
    fn history_read_mode(&self) -> Option<crate::HistoryReadMode> {
        None
    }

    /// Reads a typed header with its exact consensus bytes at this fence.
    async fn consensus_header_by_selector(
        &self,
        _selector: BlockSelector,
    ) -> Result<Option<(BlockHeaderArtifact, Vec<u8>)>, StorageReadError> {
        Ok(None)
    }

    /// Reads all selected history rows and headers at this fence. An absent
    /// result means the anchor is unavailable or proofs were not retained.
    async fn history_proof(
        &self,
        _plan: &zinder_store::light_client_proofs::HistoryProofPlan,
    ) -> Result<Option<zinder_core::history::HistoryProof>, StorageReadError> {
        Ok(None)
    }

    /// Reads one bounded batch of ZIP 221 leaves under this pin.
    async fn history_leaves(
        &self,
        _range: zinder_core::BlockHeightRange,
    ) -> Result<Option<Vec<Vec<u8>>>, StorageReadError> {
        Ok(None)
    }

    /// Returns the exact admitted canonical event fence.
    fn event_fence(&self) -> CanonicalEventFence;

    /// Returns the chain epoch visible at the admitted fence.
    fn chain_epoch(&self) -> ChainEpoch;

    /// Returns the canonical history range the store retains.
    fn history_bounds(&self) -> CanonicalHistoryBounds;

    /// Returns the last block of the highest settled segment the reader
    /// admitted that ends at or below `height`, or `None` when none does.
    ///
    /// Sealed segments are immutable, so the answer holds for every epoch
    /// whose settled tip is at or above `height`.
    fn sealed_tip_at_or_below(&self, height: BlockHeight) -> Option<BlockId>;

    /// Returns the oldest canonical event sequence the store retained when the
    /// reader admitted it. Both chain-event families share this floor.
    fn oldest_retained_event_sequence(&self) -> u64;

    /// Returns a 32-byte digest of the store's full admitted history predecessor
    /// checkpoint (block ID, timestamp, and every shielded seed frontier), or
    /// `None` when the reader does not expose one.
    fn history_predecessor_digest(&self) -> Option<[u8; 32]> {
        None
    }

    /// Returns the authenticator of opaque tokens this store issues, so a
    /// token verifies only on the store that issued it, or `None` when the
    /// reader cannot issue tokens.
    fn stream_token_authenticator(&self) -> Option<zinder_store::StreamTokenAuthenticator> {
        None
    }

    /// Reads the canonical header at `height`, or `None` above the visible
    /// tip or below retained history.
    async fn block_header_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockHeaderArtifact>, StorageReadError>;

    /// Reads canonical block headers for each requested height in order.
    async fn block_headers_at(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockHeaderArtifact>>, StorageReadError> {
        let mut headers = Vec::with_capacity(heights.len());
        for &height in heights {
            headers.push(self.block_header_at(height).await?);
        }
        Ok(headers)
    }

    /// Reads canonical block headers for `range`.
    ///
    /// A height without a stored header, including one above the visible
    /// tip or below retained history, fails with
    /// [`StorageReadError::ArtifactUnavailable`] for
    /// [`ArtifactFamily::BlockHeader`] at that height. The default reads one
    /// header per height.
    async fn block_hashes_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<BlockHash>, StorageReadError> {
        let mut hashes = Vec::with_capacity(range.into_iter().len());
        for height in range {
            let header = self.block_header_at(height).await?.ok_or(
                StorageReadError::ArtifactUnavailable {
                    family: ArtifactFamily::BlockHeader,
                    key: ArtifactKey::BlockHeight(height),
                },
            )?;
            hashes.push(header.block_hash);
        }
        Ok(hashes)
    }

    /// Resolves `block_hash` through the canonical best-chain index.
    async fn block_hash_lookup(
        &self,
        block_hash: BlockHash,
    ) -> Result<BlockHashLookup, StorageReadError>;

    /// Reads the header of the visible best-chain block named by
    /// `block_hash`, resolving the hash and reading the header in one read.
    ///
    /// `None` when no block of the visible best chain has that hash, such as
    /// a block a reorg displaced.
    async fn block_header_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<BlockHeaderArtifact>, StorageReadError>;

    /// Reads the compact block of the visible best-chain block named by
    /// `block_hash`, resolving the hash and reading the block in one read.
    ///
    /// `None` when no block of the visible best chain has that hash. A
    /// best-chain block whose compact block the store does not hold fails
    /// with [`StorageReadError::ArtifactUnavailable`] for
    /// [`ArtifactFamily::CompactBlock`] at its height, so a caller can tell
    /// a missing block from an unknown hash.
    async fn compact_block_by_hash(
        &self,
        block_hash: BlockHash,
    ) -> Result<Option<CompactBlock>, StorageReadError>;

    /// Reads the compact block at `height`, or `None` above the visible tip
    /// or below retained history.
    async fn compact_block_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<CompactBlock>, StorageReadError>;

    /// Reads one wire-encoded unary compact block at `height` directly from canonical
    /// `ZSHRNG01` + `ZSTSUP01` or `live_tail_block` when supported.
    async fn encoded_compact_block_at(
        &self,
        _height: BlockHeight,
        _selection: CompactBlockSpliceSelection,
    ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
        Ok(EncodedCompactBlockLookup::Unsupported)
    }

    /// Reads one wire-encoded unary compact block by `block_hash` when supported,
    /// resolving the best-chain height and splicing in one storage call.
    ///
    /// [`EncodedCompactBlockLookup::NotFound`] when no block of the visible
    /// best chain has that hash. A best-chain block whose compact block the
    /// store does not hold fails with [`StorageReadError::ArtifactUnavailable`]
    /// for [`ArtifactFamily::CompactBlock`] at its height, as
    /// [`Self::compact_block_by_hash`] does.
    async fn encoded_compact_block_by_hash(
        &self,
        _block_hash: BlockHash,
        _selection: CompactBlockSpliceSelection,
    ) -> Result<EncodedCompactBlockLookup, StorageReadError> {
        Ok(EncodedCompactBlockLookup::Unsupported)
    }

    /// Reads every compact block of an inclusive range in ascending height
    /// order.
    ///
    /// A range that reaches below retained history or above the visible tip
    /// fails with [`StorageReadError::ArtifactUnavailable`] naming the
    /// lowest such height.
    async fn compact_blocks_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<CompactBlock>, StorageReadError>;

    /// Reads compact blocks from the end of `range` that `order` visits
    /// first, until the next block would take their stored bytes past
    /// `max_bytes`.
    ///
    /// The read always keeps one block, so a block larger than `max_bytes`
    /// comes back alone. The blocks come back in ascending height order and
    /// cover consecutive heights at the starting end. The whole of `range`
    /// is checked as [`Self::compact_blocks_in_range`] checks it, even where
    /// the budget would stop the read first.
    async fn compact_blocks_in_range_up_to(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<CompactBlock>, StorageReadError>;

    /// Reads compact blocks like [`Self::compact_blocks_in_range_up_to`] for an
    /// unpinned read against the reader's current published snapshot.
    ///
    /// Backends whose historical settled segments are immutable may skip
    /// per-chunk tip-pin SQL checks when `range` lies completely within settled
    /// historical segments.
    async fn compact_blocks_in_range_up_to_current(
        &self,
        range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<Vec<CompactBlock>, StorageReadError> {
        self.compact_blocks_in_range_up_to(range, order, max_bytes)
            .await
    }

    /// Reads encoded compact-block wire payloads or pre-batched frames directly from canonical
    /// `ZSHRNG01` settled segments and `live_tail_block` up to `request.max_bytes`, keeping at
    /// least one block.
    ///
    /// Readers without segment wire framing return `Ok(None)` so adapters can fall back to
    /// [`Self::compact_blocks_in_range_up_to`].
    async fn encoded_compact_block_range_up_to(
        &self,
        _request: EncodedCompactBlockRangeRequest,
        _cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<EncodedCompactBlockRange>, StorageReadError> {
        Ok(None)
    }

    /// Reads encoded compact-block payloads like
    /// [`Self::encoded_compact_block_range_up_to`] for an unpinned read against
    /// the reader's current published snapshot.
    async fn encoded_compact_block_range_up_to_current(
        &self,
        request: EncodedCompactBlockRangeRequest,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<EncodedCompactBlockRange>, StorageReadError> {
        self.encoded_compact_block_range_up_to(request, cancel)
            .await
    }

    /// Synchronously serves `request` without waiting on storage I/O from
    /// already-open resident segment pages and the in-memory live-tail frame
    /// cache, including ranges crossing the sealed tip.
    ///
    /// Returns `None` on any miss, non-resident page, or when the reader has
    /// no synchronous non-waiting read path.
    fn try_read_cached_encoded_compact_block_range(
        &self,
        _request: EncodedCompactBlockRangeRequest,
    ) -> Option<Result<EncodedCompactBlockRange, StorageReadError>> {
        None
    }

    /// Reads the retained raw block at `height`, or `None` when the store
    /// does not hold it.
    async fn block_blob_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<BlockBlobArtifact>, StorageReadError>;

    /// Reads the retained raw blocks of an inclusive range, one entry per
    /// height in ascending order, `None` where the store does not hold it.
    async fn block_blobs_in_range(
        &self,
        range: BlockHeightRange,
    ) -> Result<Vec<Option<BlockBlobArtifact>>, StorageReadError>;

    /// Reads the mined transaction `transaction_id` names, with the header
    /// of its block and its raw bytes when the store retains them.
    ///
    /// `None` is a proven absence from the canonical chain from height 1
    /// through the visible tip. A store whose retained history starts after
    /// a checkpoint cannot prove an absence, so it answers a miss with
    /// [`StorageReadError::CanonicalHistoryUnavailable`].
    async fn mined_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<Option<IndexedTransaction>, StorageReadError>;

    /// Reads the mined transaction `transaction_id` names, with the header
    /// of its block but never its raw bytes.
    ///
    /// Answers as [`Self::mined_transaction`] does, including a proven
    /// absence and an unprovable miss, except that `transaction_blob` is
    /// always `None`. Readers without a body-free lookup refuse the request.
    async fn mined_transaction_without_body(
        &self,
        _transaction_id: TransactionId,
    ) -> Result<Option<IndexedTransaction>, StorageReadError> {
        Err(StorageReadError::AdmissionRefused {
            reason: "this reader does not support body-free transaction lookups".to_owned(),
        })
    }

    /// Reads the mined transactions `transaction_ids` name, one entry per
    /// requested id in request order, with the header of each block and raw
    /// bytes when the store retains them.
    ///
    /// Unlike [`Self::mined_transaction`], a miss is `None` even when the
    /// store's retained history starts after a checkpoint; callers check
    /// [`Self::history_bounds`] when turning `None` into a proven absence so
    /// earlier hits in the same batch are still served first.
    async fn mined_transactions(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<IndexedTransaction>>, StorageReadError> {
        let mut transactions = Vec::with_capacity(transaction_ids.len());
        for &transaction_id in transaction_ids {
            match self.mined_transaction(transaction_id).await {
                Ok(transaction) => transactions.push(transaction),
                Err(StorageReadError::CanonicalHistoryUnavailable { .. }) => {
                    transactions.push(None);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(transactions)
    }

    /// Reads the newest tree-state checkpoint stored at or below `height`.
    async fn tree_state_checkpoint_at_or_before(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, StorageReadError>;

    /// Reads a checkpoint at exactly this height without reconstructing its frontier.
    async fn stored_tree_state_at(
        &self,
        height: BlockHeight,
    ) -> Result<Option<ServedTreeState>, StorageReadError> {
        Ok(self
            .tree_state_checkpoint_at_or_before(height)
            .await?
            .filter(|state| state.block_id().height == height))
    }

    /// Finds how the tree state at `height` is answered under the admitted
    /// network-upgrade schedule: by the checkpoint stored there, or by a
    /// reconstruction [`Self::replay_tree_state`] runs.
    ///
    /// When `cancel` is `Some`, storage backends check the flag before a
    /// queued read starts and before validating the seed. `None` for a height
    /// below retained history or above the visible tip.
    async fn tree_state_lookup(
        &self,
        height: BlockHeight,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<TreeStateLookup>, StorageReadError>;

    /// Reconstructs the tree state `replay` names from stored compact
    /// blocks, or answers from a checkpoint this reader stores at its
    /// height, and reports which.
    ///
    /// A reader replays from a seed it read itself. It replays a seed as
    /// given only when its own engine's lookup issued `replay` and recorded
    /// the seed's provenance, and reads its own seed at the height for any
    /// other, such as one built with [`TreeStateReplay::new`], which proves
    /// nothing about its seed. The outcome names the seed it replayed.
    ///
    /// When `cancel` is `Some`, engines with a block replay loop check the
    /// flag between blocks.
    async fn replay_tree_state(
        &self,
        replay: TreeStateReplay,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<TreeStateReplayOutcome>, StorageReadError>;

    /// Reads a contiguous range of the subtree roots the visible chain has
    /// completed, which its chain epoch's tip metadata counts.
    ///
    /// A completed root the store does not hold, because its retained
    /// history starts after the block that completed it, fails with
    /// [`StorageReadError::ArtifactUnavailable`] for
    /// [`ArtifactFamily::SubtreeRoot`].
    async fn subtree_roots(
        &self,
        range: SubtreeRootRange,
    ) -> Result<Vec<SubtreeRootArtifact>, StorageReadError>;

    /// Resolves a batch of canonical transaction locations in request order.
    async fn transaction_locations(
        &self,
        transaction_ids: &[TransactionId],
    ) -> Result<Vec<Option<TransactionLocation>>, StorageReadError> {
        let transactions = self.mined_transactions(transaction_ids).await?;
        Ok(transactions
            .into_iter()
            .map(|entry| entry.map(|tx| tx.location))
            .collect())
    }

    /// Reads canonical transaction and block replay facts at `height`, or `None`
    /// if the engine or retention window does not hold them.
    async fn block_replay_facts_at(
        &self,
        _height: BlockHeight,
    ) -> Result<Option<CanonicalBlockFacts>, StorageReadError> {
        Ok(None)
    }

    /// Streams canonical replay facts for each height in `heights` in request
    /// order without buffering every decoded block in memory at once.
    fn stream_block_replay_facts_at_heights(
        &self,
        heights: Vec<BlockHeight>,
    ) -> CanonicalReplayFactsStream<'_> {
        Box::pin(futures_util::stream::unfold(
            (heights, 0usize),
            move |(heights, index)| async move {
                let height = *heights.get(index)?;
                let facts_result = self
                    .block_replay_facts_at(height)
                    .await
                    .map(|facts| (height, facts));
                Some((facts_result, (heights, index + 1)))
            },
        ))
    }

    /// Reads the recorded spent outputs of the block at `height`, keeping
    /// their scripts only while they fit `max_script_bytes`.
    ///
    /// Scripts count against the budget in record order, and the first one
    /// that does not fit ends it, as [`BlockSpentOutputsWithinBudget`]
    /// describes. The block reads as `None` when the engine holds no complete
    /// record for it: the record has not reached it yet, the block lies
    /// outside the retained visible chain, or it spends an output created
    /// below the retained history.
    async fn block_spent_outputs_within_budget(
        &self,
        _height: BlockHeight,
        _max_script_bytes: u64,
    ) -> Result<Option<BlockSpentOutputsWithinBudget>, StorageReadError> {
        Ok(None)
    }

    /// Reads the values of the outputs recorded for each block at `heights`,
    /// in request order, without their scripts.
    ///
    /// A block reads as `None` whenever
    /// [`Self::block_spent_outputs_within_budget`] reads it as `None`.
    async fn block_spent_output_values_at_heights(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<BlockSpentOutputValues>>, StorageReadError> {
        Ok(vec![None; heights.len()])
    }

    /// Reads stored final note commitment roots across `range` under
    /// `activations`, or `Ok(None)` when the schedule or storage does not admit
    /// them.
    async fn stored_final_note_commitment_roots_in_range(
        &self,
        _range: BlockHeightRange,
        _activations: &NetworkUpgradeActivations,
    ) -> Result<Option<Vec<Option<BlockFinalNoteCommitmentRoots>>>, StorageReadError> {
        Ok(None)
    }

    /// Reads a bounded newest-first page of archived displaced block summaries
    /// strictly older than `after`.
    async fn displaced_block_summary_page(
        &self,
        _after: Option<DisplacedBlockCursor>,
        _limit: NonZeroU32,
    ) -> Result<DisplacedBlockSummaryPage, StorageReadError> {
        Ok(DisplacedBlockSummaryPage {
            blocks: Vec::new(),
            has_more: false,
            next_cursor: None,
        })
    }

    /// Returns the total archived displaced-block count.
    async fn displaced_block_count(&self) -> Result<u64, StorageReadError> {
        Ok(0)
    }

    /// Returns archived displaced-block coverage bounds, if maintained.
    async fn displaced_block_archive_coverage(
        &self,
    ) -> Result<Option<DisplacedBlockArchiveCoverage>, StorageReadError> {
        Ok(None)
    }

    /// Reads the newest archived displaced block matching `block_hash`, if any.
    async fn displaced_block_by_hash(
        &self,
        _block_hash: BlockHash,
    ) -> Result<Option<DisplacedBlock>, StorageReadError> {
        Ok(None)
    }

    /// Reads a bounded newest-first page of archived displaced blocks matching
    /// `root`.
    async fn search_displaced_final_note_commitment_roots_page(
        &self,
        _root: FinalNoteCommitmentRoot,
        _after: Option<DisplacedRootCursor>,
        _limit: NonZeroU32,
    ) -> Result<DisplacedFinalRootPage, StorageReadError> {
        Ok(DisplacedFinalRootPage {
            matches: Vec::new(),
            has_more: false,
            next_cursor: None,
            coverage: None,
            scan_complete: true,
            scanned_work: 0,
        })
    }

    /// Reads at most `max_events` retained wallet chain events after
    /// `from_cursor`, or from the oldest retained event of `family`.
    ///
    /// A cursor records its family, which applies to the events after it
    /// whatever `family` names. [`ChainEventStreamFamily::Settled`] emits a
    /// `ChainCommitted` for the baseline's retained settled blocks and for
    /// each subsequent range of newly settled blocks. Each event keeps the
    /// sequence and epoch of the canonical transition that settled the range.
    async fn wallet_chain_event_history(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
        family: ChainEventStreamFamily,
        max_events: NonZeroU32,
    ) -> Result<Vec<ChainEventEnvelope>, StorageReadError>;

    /// Resolves where a wallet chain-event subscription starting at `start`
    /// begins.
    ///
    /// After a cursor the subscription reads the cursor's family. The
    /// default `requested_family`, [`ChainEventStreamFamily::Visible`],
    /// resumes a cursor of either family, and any other must match the
    /// cursor's or fails with [`StorageReadError::ChainEventCursorInvalid`].
    async fn resolve_wallet_chain_event_stream_start(
        &self,
        start: EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, StorageReadError>;

    /// Reads this reader's admitted epoch together with the cursor that
    /// resumes `family`'s chain-event stream exactly after it.
    async fn wallet_chain_event_resume_point(
        &self,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventsResumePoint, StorageReadError>;
}

/// Wallet projection state read at one immutable READY source identity.
///
/// The accessors return what the reader admitted and never read storage.
/// Every other method reads storage and keeps that work off the async
/// runtime. An implementation never follows the projector: a caller that
/// holds the reader reads the same source for as long as it holds it. On
/// PostgreSQL, settlement advancing past the held source ends the reader with
/// [`StorageReadError::ReaderInvalidated`] even without a reorg, so the caller
/// reopens it.
#[async_trait]
pub trait WalletProjectionReader: Send + Sync + 'static {
    /// Returns the network admitted with this reader.
    fn network(&self) -> Network;

    /// Returns the READY evidence this reader admitted.
    fn ready_evidence(&self) -> &WalletProjectionReadyEvidence;

    /// Returns whether balance, history, and unspent-output reads answer for
    /// post-quantum locks as they do for script locks.
    ///
    /// Both [`RocksDbWalletReader`](crate::RocksDbWalletReader) and
    /// [`PostgresWalletReader`](crate::PostgresWalletReader) serve post-quantum
    /// lookups. The default stays `false` for mock or custom readers that do
    /// not declare post-quantum support.
    fn serves_post_quantum_addresses(&self) -> bool {
        false
    }

    /// Returns whether this reader benefits from reading first unspent-output
    /// pages for multiple addresses in one batched call.
    fn prefers_batched_unspent_first_pages(&self) -> bool {
        false
    }

    /// Reads at most `page_size` of the address's unspent outputs created at
    /// or above `start_height`, after the `after` key, in ascending
    /// `(height, outpoint)` order.
    ///
    /// `next_page_after` is set exactly when more outputs may follow.
    async fn address_unspent_outputs_page_from_height(
        &self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, StorageReadError>;

    /// Reads the first unspent-output page at or above `start_height` for each
    /// address in `lock_hashes`, returning one page per entry in exact request
    /// order.
    ///
    /// Empty input returns `Ok(Vec::new())`.
    async fn addresses_unspent_outputs_first_pages_from_height(
        &self,
        lock_hashes: Vec<TransparentLockHash>,
        start_height: BlockHeight,
        page_size: NonZeroU16,
    ) -> Result<Vec<WalletAddressUnspentOutputsPage>, StorageReadError> {
        let mut pages = Vec::with_capacity(lock_hashes.len());
        for lock_hash in lock_hashes {
            pages.push(
                self.address_unspent_outputs_page_from_height(
                    lock_hash,
                    start_height,
                    None,
                    page_size,
                )
                .await?,
            );
        }
        Ok(pages)
    }

    /// Reads at most `page_size` of the transactions touching the address
    /// within an inclusive height range, after the `after` key, in ascending
    /// `(height, transaction index)` order.
    ///
    /// `next_page_after` is set exactly when more transactions may follow.
    async fn address_transaction_history_range_page(
        &self,
        lock_hash: TransparentLockHash,
        height_range: BlockHeightRange,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, StorageReadError>;

    /// Sums the confirmed balances of `addresses`, counting an address with
    /// no balance as zero and saturating at `u64::MAX`.
    ///
    /// The caller removes duplicates: an address listed twice counts twice.
    async fn total_address_balance(
        &self,
        addresses: Vec<TransparentLockHash>,
    ) -> Result<u64, StorageReadError>;

    /// Reads how the projection holds each outpoint, one status per outpoint
    /// in request order: unspent, spent by a mined input, or `NotFound` when
    /// the projection holds no output there.
    ///
    /// The projection moves an output from unspent to spent in the
    /// transition that mines its spend, and back only when a reorg reverts
    /// that spend, so each outpoint has exactly one status. `NotFound`
    /// proves an absence only when the canonical history the projection
    /// covers starts at height 1, which the caller checks. A caller that
    /// cannot prove an absence fails the request at the first `NotFound`, so
    /// it passes [`SpendStatusReadEnd::FirstNotFound`] and the returned
    /// statuses end at the first `NotFound`. An engine may look ahead within
    /// one bounded batch, but never returns a status after it.
    async fn outpoint_spend_statuses(
        &self,
        outpoints: Vec<TransparentOutPoint>,
        end: SpendStatusReadEnd,
    ) -> Result<Vec<TransparentOutpointSpendStatus>, StorageReadError>;
}

/// Where a [`WalletProjectionReader::outpoint_spend_statuses`] read ends.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpendStatusReadEnd {
    /// The read classifies every requested outpoint.
    AllOutpoints,
    /// The read ends with the first `NotFound` status, which is then its
    /// last returned status. An engine may read a bounded batch ahead, but
    /// returns nothing after it.
    FirstNotFound,
}

/// A mined transaction as the canonical store indexes it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IndexedTransaction {
    /// Canonical location of the transaction.
    pub location: TransactionLocation,
    /// Header of the block that mines the transaction. `None` only when the
    /// store holds the location without its block's header.
    pub block_header: Option<BlockHeaderArtifact>,
    /// Raw transaction bytes, or `None` when the store does not retain them.
    pub transaction_blob: Option<TransactionBlobArtifact>,
}

/// Why a canonical or wallet read returned no value.
///
/// The first variants are outcomes a request can cause, and each keeps the
/// public status of the matching [`QueryError`](crate::QueryError) variant.
/// The others report that storage could not answer, which serving reports
/// as `STORAGE_UNAVAILABLE`.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum StorageReadError {
    /// The read named an artifact the reader does not hold.
    #[error("{family:?} artifact is unavailable for {key}")]
    ArtifactUnavailable {
        /// Artifact family requested.
        family: ArtifactFamily,
        /// Requested lookup key.
        key: ArtifactKey,
    },

    /// The reader's retained history starts after a checkpoint, so a lookup
    /// that missed cannot prove its subject absent.
    #[error(
        "canonical history starts at height {}; absence cannot be proven",
        .first_available_height.value()
    )]
    CanonicalHistoryUnavailable {
        /// First height the store retains.
        first_available_height: BlockHeight,
    },

    /// A chain-event cursor points before retained event history.
    #[error(
        "chain-event cursor expired: event sequence {event_sequence}, oldest retained {oldest_retained_sequence}"
    )]
    ChainEventCursorExpired {
        /// Cursor event sequence.
        event_sequence: u64,
        /// Oldest retained event sequence.
        oldest_retained_sequence: u64,
    },

    /// A chain-event cursor failed validation.
    #[error("chain-event cursor is invalid: {reason}")]
    ChainEventCursorInvalid {
        /// Cursor validation failure reason.
        reason: &'static str,
    },

    /// A chain-event cursor was issued by a store this one replaced.
    #[error("chain-event cursor was issued by a replaced store: {reason}")]
    ChainEventStoreReplaced {
        /// Why the cursor names another store.
        reason: &'static str,
    },

    /// The reader's view of storage was invalidated under it, so this reader
    /// cannot answer, while a reader admitted afresh can.
    ///
    /// The `RocksDB` reader reports a table file that the writer's compaction
    /// deleted under its secondary; a fresh reader answers at the same fence.
    /// The `PostgreSQL` reader reports a reorg that replaced its pinned tip; a
    /// fresh reader answers at the newer fence, so a read pinned to the old
    /// epoch is refused.
    #[error(transparent)]
    ReaderInvalidated {
        /// Engine-specific failure.
        source: Box<dyn StdError + Send + Sync>,
    },

    /// The task that ran the read failed before it answered, such as by
    /// panicking or because the runtime shut down.
    #[error("query read task failed: {reason}")]
    ReadTaskFailed {
        /// Operator-facing failure reason.
        reason: String,
    },

    /// An admitted stored artifact failed wire or integrity verification on read.
    #[error("corrupt {family:?} artifact: {reason}")]
    ArtifactCorrupt {
        /// Corrupt artifact family.
        family: ArtifactFamily,
        /// Exact verification or decoding failure reason.
        reason: String,
    },

    /// Cooperative cancellation stopped the storage read before completion.
    #[error("canonical storage read cancelled")]
    Cancelled,

    /// Caller passed a malformed or out-of-range read parameter (such as an archive cursor).
    #[error("invalid storage read request: {reason}")]
    InvalidRequest {
        /// Validation failure detail.
        reason: String,
    },

    /// Reader refused the operation because schedule or store admission constraints
    /// were not satisfied.
    #[error("storage read refused by admission constraints: {reason}")]
    AdmissionRefused {
        /// Exact admission incompatibility.
        reason: String,
    },

    /// Storage failed to answer.
    #[error(transparent)]
    Unavailable {
        /// Engine-specific failure.
        source: Box<dyn StdError + Send + Sync>,
    },
}

thread_local! {
    /// Whether [`read_on_blocking_thread`] drives a read on this thread.
    static DRIVING_BLOCKING_READ: Cell<bool> = const { Cell::new(false) };
}

/// Runs `read`, a read of a [`CanonicalReader`] or a
/// [`WalletProjectionReader`], to completion on the calling thread.
///
/// The calling thread must be one that may block inside a Tokio runtime,
/// such as one running a `tokio::task::spawn_blocking` closure. A reader that
/// moves its blocking storage work off the async runtime runs that work on
/// this thread instead, so the read waits for no other thread. A caller that
/// decides what to read only once it holds a blocking thread reads this way,
/// such as a compact-blocks range chunk that reads whichever reader is
/// current when its thread starts and releases it before it encodes.
///
/// # Panics
///
/// Panics outside a Tokio runtime or on a thread that runs asynchronous
/// tasks, as [`tokio::runtime::Handle::block_on`] does.
pub fn read_on_blocking_thread<Read: Future>(read: Read) -> Read::Output {
    let _driving = DrivingBlockingRead::enter();
    #[allow(
        clippy::disallowed_methods,
        reason = "drives an already-scheduled blocking-thread storage read with DRIVING_BLOCKING_READ set so it runs inline without a second hop"
    )]
    tokio::runtime::Handle::current().block_on(read)
}

/// Reports whether [`read_on_blocking_thread`] drives the read polling on
/// this thread, so a reader runs its blocking storage work here.
pub(crate) fn drives_blocking_read() -> bool {
    DRIVING_BLOCKING_READ.get()
}

/// Marks the thread as driving a read until dropped, then restores the mark
/// it found, including when the read panics.
struct DrivingBlockingRead {
    previous: bool,
}

impl DrivingBlockingRead {
    fn enter() -> Self {
        Self {
            previous: DRIVING_BLOCKING_READ.replace(true),
        }
    }
}

impl Drop for DrivingBlockingRead {
    fn drop(&mut self) {
        DRIVING_BLOCKING_READ.set(self.previous);
    }
}
