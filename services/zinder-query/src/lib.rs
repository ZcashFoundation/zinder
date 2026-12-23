//! Wallet and application query boundary for Zinder.
//!
//! This crate serves indexed artifacts from an admitted wallet-serving pair
//! through [`WalletServingQuery`] without mutating canonical storage or using
//! upstream nodes as a fallback for indexed history. Only transaction
//! broadcast and the recommended-fee read contact an upstream node.

use std::{
    num::{NonZeroU16, NonZeroU32},
    sync::{Arc, atomic::AtomicBool},
    time::Instant,
};

use async_trait::async_trait;
use thiserror::Error;
use tokio::sync::mpsc;
use zinder_core::{
    BlockBlobArtifact, BlockHeader, BlockHeight, BlockHeightRange, BlockId, BlockSelector,
    ChainEpoch, ChainEpochId, CompactBlock, CompactBlockNullifiers, CompactPool,
    MAX_SUBTREE_ROOTS_PER_REQUEST, NetworkUpgradeActivations, RawTransactionBytes,
    ShieldedProtocol, StandardFee, SubtreeRootArtifact, SubtreeRootIndex, SubtreeRootRange,
    TransactionBroadcastOutcome, TransactionId, TransparentAddressBalance,
    TransparentAddressTxIndexArtifact, TransparentLockHash, TransparentOutPoint,
    TransparentOutpointSpendStatus, TxStatus, VisibleTipPin,
};
use zinder_proto::compat::lightwalletd::EncodedBlock;
use zinder_source::SourceError;
use zinder_store::{
    ArtifactFamily, ChainEventEnvelope, ChainEventStreamFamily, ChainEventStreamResume,
    ChainEventsResumePoint, CompactBlockSpliceSelection, DEFAULT_MAX_CHAIN_EVENT_HISTORY_EVENTS,
    EncodedCompactBlockRange, EncodedCompactBlockRangeRequest, EventStreamStartPosition,
    HeightOrder, StreamCursorTokenV1,
};

mod abandonable_work;
mod broadcast_byte_budget;
mod byte_cache;
mod cold_transaction;
mod compact_range_stream;
mod data_coverage;
mod forwarded_read;
mod grpc;
mod history_reads;
pub mod in_process;
mod ingest_control;
mod light_wallet;
mod native_wallet_endpoint_capabilities;
mod node_broadcast;
mod node_identity;
#[cfg(test)]
mod observed_canonical_reader;
mod ordered_transactions;
pub use light_wallet::{AsCanonicalReader, LightWalletNodeQuery, VerifiedNodeTarget};
mod postgres_canonical_follow;
mod postgres_mempool_feed;
mod postgres_serving_readers;
mod postgres_wallet_follow;
mod rocksdb_serving_readers;
pub mod runtime;
mod served_canonical_reader;
mod serving_read;
mod serving_readers;
mod transparent_unspent_output_stream;
mod tree_state_replay_limit;
mod wallet_serving_pair;
mod wallet_serving_pair_publisher;
mod wallet_serving_query;
mod writer_attestation;

pub use abandonable_work::run_abandonable_on_blocking_thread;
pub use broadcast_byte_budget::BROADCAST_BYTE_BUDGET;
pub use data_coverage::{
    DataCoveragePolicy, MethodOmission, canonical_chain_coverage_at, canonical_coverage_part,
};
pub use forwarded_read::{
    DEFAULT_FORWARDED_HISTORY_STREAM_MAX_CONCURRENT, DEFAULT_FORWARDED_HISTORY_STREAM_MAX_WAITERS,
    DEFAULT_FORWARDED_READ_MAX_CONCURRENT, DEFAULT_FORWARDED_READ_WAIT,
    DEFAULT_FORWARDED_READ_WAITERS_PER_SLOT, DEFAULT_FORWARDED_TRANSACTION_CACHE_BYTES,
    DEFAULT_FORWARDED_UTXO_RESPONSE_MAX_CONCURRENT, DEFAULT_FORWARDED_UTXO_RESPONSE_MAX_WAITERS,
    FORWARDED_HISTORY_DEADLINE, FORWARDED_READ_REFUSAL_WARNING_INTERVAL, ForwardedReadConfig,
    ForwardedReadConfigError, ForwardedReadConfigSection, ForwardedReadKind, ForwardedReadLimit,
    ForwardedReadRefused, ForwardedResponseKind, ForwardedResponsePermit,
    ForwardedTransactionError, MAX_FORWARDED_HISTORY_STREAM_MAX_CONCURRENT,
    MAX_FORWARDED_READ_MAX_CONCURRENT, MAX_FORWARDED_READ_WAIT,
    MAX_FORWARDED_READ_WAITERS_PER_SLOT, MAX_FORWARDED_RESPONSE_MAX_WAITERS,
    MAX_FORWARDED_TRANSACTION_CACHE_BYTES, MAX_FORWARDED_UTXO_RESPONSE_BYTES,
    MAX_FORWARDED_UTXO_RESPONSE_MAX_CONCURRENT,
};
pub use grpc::{
    CHAIN_INDEX_FIELD_LIMITS, DEFAULT_MAX_CONCURRENT_COMPACT_BLOCK_STREAMS,
    InProcessMempoolEventStream, InProcessWriter, InProcessWriterBackend, NativeIndexGrpcAdapter,
    NativeIndexServers, PostgresLiveMempool, WALLET_INDEX_FIELD_LIMITS, WalletEndpointMetadata,
    address_lookup_to_lock_hash, compact_blocks_in_range_header, compact_blocks_in_range_item,
    parse_transparent_lock, parse_transparent_lookup, status_from_query_error,
};
pub use history_reads::HistoryReadMode;
pub use in_process::{
    RocksDbCanonicalPrimaryReader, RocksDbWalletPrimaryReader, initial_in_process_pair_slot,
    run_in_process_pair_publisher,
};
pub use ingest_control::{
    AdmittedIngestControl, IngestControlAdmissionError, WALLET_INGEST_CONTROL_REQUEST_TIMEOUT,
    wallet_ingest_control_request, wallet_mempool_events_request,
};
pub use native_wallet_endpoint_capabilities::{
    NativeWalletEndpointCapabilities, UpstreamNodeCapabilities,
};
pub use node_broadcast::OrderedBroadcaster;
pub use ordered_transactions::{
    CanonicalRefill, CompletedCanonicalRefill, PendingTransaction, TransactionsInOrder,
};
pub use postgres_canonical_follow::{
    OpenedPostgresCanonical, PostgresCanonicalFollowError, PostgresCanonicalRefresh,
    open_postgres_canonical, postgres_reader_config, publish_postgres_storage_readiness,
    spawn_postgres_canonical_refresh,
};
pub use postgres_mempool_feed::{
    PostgresMempoolEventFeed, PostgresMempoolEvents, PostgresMempoolFeedError,
};
pub use postgres_serving_readers::{
    PostgresSnapshotReader, PostgresWalletReader, build_postgres_pool_config,
    build_segment_blob_store, map_postgres_store_error,
};
pub use postgres_wallet_follow::{
    OpenedPostgresWalletPair, PostgresWalletFollowError, PostgresWalletFollowPolicy,
    PostgresWalletRefresh, open_postgres_wallet_serving_pair, spawn_postgres_wallet_refresh,
};
pub use rocksdb_serving_readers::{
    MinedTransactionDigest, RocksDbCanonicalReader, RocksDbLockedCanonicalReader,
    RocksDbWalletReader, map_canonical_store_error,
};
pub use served_canonical_reader::{IntoArcServedReader, ServedCanonicalReader};
pub use serving_readers::{
    CanonicalReader, CanonicalReplayFactsStream, EncodedCompactBlockLookup, IndexedTransaction,
    SpendStatusReadEnd, StorageReadError, WalletProjectionReader, read_on_blocking_thread,
};
pub use transparent_unspent_output_stream::{
    TRANSPARENT_UNSPENT_OUTPUT_PAGE_SIZE, TransparentAddressUnspentOutputs,
};
pub use tree_state_replay_limit::{
    DEFAULT_TREE_STATE_REPLAY_WAIT, DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
    MAX_TREE_STATE_REPLAY_WAIT, MAX_TREE_STATE_REPLAY_WAITERS_PER_SLOT, ServedTreeStateHex,
};
pub use wallet_serving_pair::{
    ChainEpochHold, EpochPinRetention, WalletServingAdmissionError, WalletServingPairSlot,
    WalletServingPairUpdateError, WalletServingPairUpdater, WalletServingReadPair,
};
pub use wallet_serving_pair_publisher::{
    WalletServingConvergence, WalletServingPairConfig, WalletServingPairError,
    WalletServingPairPublisher, WalletServingPairTeardownError, WalletServingReadiness,
    spawn_wallet_ingest_control_readiness_probe,
};
pub use wallet_serving_query::WalletServingQuery;
pub use writer_attestation::{NetworkUpgradeScheduleIdentity, WriterAttestation};
pub use zinder_store::{
    EncodedCompactBlockLink as CanonicalEncodedCompactBlockLink,
    EncodedCompactBlockOutput as CanonicalEncodedCompactBlockOutput,
    EncodedCompactBlockPayload as CanonicalEncodedCompactBlockPayload,
    EncodedCompactBlockRange as CanonicalEncodedCompactBlockRange,
    EncodedCompactBlockRangeRequest as CanonicalEncodedCompactBlockRangeRequest,
};
/// Wallet-facing read API backed by epoch-bound canonical reads.
///
/// Canonical reads take `at_epoch_id: Option<ChainEpochId>`. `None` resolves to
/// the visible chain epoch at call time; `Some(id)` pins the read to that epoch.
/// Current materialized-view reads expose their chain epoch in the response
/// instead of accepting a pin.
#[async_trait]
pub trait WalletQueryApi: Send + Sync + 'static {
    /// Returns whether this query serves from `PostgreSQL` rather than local
    /// `RocksDB` and settled-segment storage.
    fn is_postgres(&self) -> bool {
        false
    }

    /// Subscribes to replacements of the serving data this query reads, so a
    /// caller can wait for a newer visible tip without polling.
    ///
    /// The receiver reports a change for every replacement made after this
    /// call. `None` means the query publishes no replacements, and a caller
    /// must not wait for one.
    fn subscribe_publications(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        None
    }

    /// Returns the visible tip height of the serving data current now,
    /// without keeping that data readable for epoch pins.
    ///
    /// A caller that only compares heights, such as one waiting for a newer
    /// tip, reads it this way so its checks never retain a replaced
    /// generation. `None` means the query has no such read, and the caller
    /// reads the tip through [`Self::visible_tip_block`].
    fn current_visible_tip_height(&self) -> Option<BlockHeight> {
        None
    }

    /// Returns the chain epoch of the serving data current now, without
    /// keeping that data readable for epoch pins.
    ///
    /// A probe that exposes no epoch, such as a tip or staleness check, reads
    /// it this way. The caller must not pin a read to the returned epoch.
    /// `None` means the query has no such read, and the caller reads the
    /// epoch through [`Self::visible_tip_block`].
    fn current_chain_epoch(&self) -> Option<ChainEpoch> {
        None
    }

    /// Returns the id of the current or retained epoch that `pin` names on
    /// this reader, or `None` when no such epoch is readable.
    ///
    /// With `chain_epoch_id`, only the epoch with that id qualifies, so a
    /// request that sets both pins reads the epoch its id names even when a
    /// reorg restored the same visible tip in a newer epoch. The id is local
    /// to this reader, so a caller passes it straight to a pinned read here.
    /// The default resolves against [`Self::current_chain_epoch`] only.
    fn chain_epoch_id_for_pin(
        &self,
        pin: VisibleTipPin,
        chain_epoch_id: Option<ChainEpochId>,
    ) -> Option<ChainEpochId> {
        self.current_chain_epoch()
            .filter(|chain_epoch| {
                pin.names(chain_epoch) && chain_epoch_id.is_none_or(|id| id == chain_epoch.id)
            })
            .map(|chain_epoch| chain_epoch.id)
    }

    /// Returns the authenticator of opaque tokens the store serving now
    /// issues, or `None` when this query issues none.
    ///
    /// A follow checkpoint carries a tag from it, so only the store that
    /// issued the checkpoint accepts it.
    fn stream_token_authenticator(&self) -> Option<zinder_store::StreamTokenAuthenticator> {
        None
    }

    /// Reads a block the writer displaced in a reorg by its hash, as the
    /// archive stood at `at_epoch_id`, or `Ok(None)` when the store had not
    /// displaced it or no longer archives it.
    ///
    /// The default refuses with [`QueryError::EndpointCapabilityUnavailable`]
    /// for `chain.follow.blocks_v1`.
    async fn displaced_block_by_hash(
        &self,
        block_hash: zinder_core::BlockHash,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<Option<zinder_core::DisplacedBlock>, QueryError> {
        let _ = (block_hash, at_epoch_id);
        Err(QueryError::EndpointCapabilityUnavailable {
            capability: zinder_proto::capabilities::CHAIN_FOLLOW_BLOCKS_V1,
        })
    }

    /// Returns the immutable structural capability set derived when this query
    /// was composed and admitted.
    fn native_endpoint_capabilities(&self) -> &NativeWalletEndpointCapabilities;

    /// Returns the diagnostic capability snapshot of the first verified node
    /// endpoint, in broadcast preference order, that this query broadcasts
    /// through, or `None` while no endpoint has passed first-contact
    /// verification.
    fn upstream_node_capabilities(&self) -> Option<UpstreamNodeCapabilities>;

    /// Returns the cached build identity of the selected upstream node, or
    /// `None` while its identity is unknown. This read never contacts a node.
    fn upstream_node_identity(&self) -> Option<zinder_source::NodeBuildIdentity> {
        None
    }

    /// Returns the replacement depth the canonical writer admitted with the
    /// current serving pair, or `None` when its reader does not expose one.
    fn served_reorg_window_blocks(&self) -> Option<u32> {
        None
    }

    /// Returns the network-upgrade activation table the canonical writer
    /// admitted with the current serving pair, and that pair's chain epoch.
    ///
    /// Both come from one pair, so a client decides whether each upgrade is
    /// active at the epoch's visible tip without a second read.
    async fn network_upgrade_schedule(&self) -> Result<NetworkUpgradeSchedule, QueryError>;

    /// Returns the network-upgrade activation table the canonical writer
    /// admitted with the current serving pair, without its epoch.
    ///
    /// The table names no epoch, so an implementation reads it without
    /// keeping the pair readable for pins, unlike
    /// [`Self::network_upgrade_schedule`]. There is no default: a wrapper
    /// delegates both methods, so it keeps the wrapped query's retention.
    async fn network_upgrade_activations(&self) -> Result<NetworkUpgradeActivations, QueryError>;

    /// Returns the current serving pair's activation table and whether that
    /// same pair serves post-quantum address lookups.
    ///
    /// This is the only source of that support: a server advertises it and
    /// admits each lookup from this answer, so a wrapper cannot advertise
    /// lookups it refuses. Both fields come from one pair, because a pair
    /// published between two reads could answer one of them. Like
    /// [`Self::network_upgrade_activations`], this does not keep the pair
    /// readable for pins.
    async fn served_network_upgrades(&self) -> Result<ServedNetworkUpgrades, QueryError>;

    /// Reads the visible-tip block identity.
    async fn visible_tip_block(
        &self,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<VisibleTipBlock, QueryError>;

    /// Reads the visible-tip block for a request that reads again by its
    /// epoch, and holds that epoch for the request.
    ///
    /// A query whose pair slot has request-scoped retention
    /// ([`EpochPinRetention::request_scoped`]) keeps a replaced epoch
    /// readable for pins only while a hold on it lives, within the retention
    /// window, so the request keeps the hold until its last pinned read
    /// ends. Elsewhere the hold is empty. The default reads
    /// [`Self::visible_tip_block`] unpinned and returns an empty hold.
    async fn hold_visible_tip_block(
        &self,
    ) -> Result<(VisibleTipBlock, ChainEpochHold), QueryError> {
        Ok((
            self.visible_tip_block(None).await?,
            ChainEpochHold::default(),
        ))
    }

    /// Reads the visible tip and its block time for one single-shot answer,
    /// such as a latest-block or server-info response.
    ///
    /// The caller must not read again by the returned epoch. A query that
    /// serves from a pair slot answers from one pair without keeping that
    /// pair readable for pins, so frequent tip calls never hold a serving
    /// generation. The default composes the pinned reads.
    async fn served_tip_snapshot(&self) -> Result<ServedTipSnapshot, QueryError> {
        let tip = self.visible_tip_block(None).await?;
        let header = self
            .block_header_by_selector(BlockSelector::Height(tip.height), Some(tip.chain_epoch.id))
            .await?;
        Ok(ServedTipSnapshot {
            chain_epoch: tip.chain_epoch,
            block_time_unix_seconds: header.block_header.block_time,
        })
    }

    /// Reads the visible tip, its block time, and the current serving pair's
    /// network-upgrade metadata from one pair when available.
    ///
    /// The caller must not read again by the returned epoch. The default
    /// delegates to [`Self::served_tip_snapshot`] and returns `None` for the
    /// network-upgrade metadata.
    async fn served_tip_and_network_upgrades(
        &self,
    ) -> Result<(ServedTipSnapshot, Option<ServedNetworkUpgrades>), QueryError> {
        Ok((self.served_tip_snapshot().await?, None))
    }

    /// Reads the block at the chain epoch's settled finality watermark.
    /// Mirrors `visible_tip_block` but resolves to
    /// `chain_epoch.settled_tip_height` rather than `chain_epoch.visible_tip_height`.
    async fn settled_tip_block(
        &self,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<SettledTipBlock, QueryError>;

    /// Resolves a typed block selector against the canonical best chain.
    async fn block_id_by_selector(
        &self,
        selector: BlockSelector,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<BlockIdAtEpoch, QueryError>;

    /// Reads the typed block-header read model at a typed block selector.
    async fn block_header_by_selector(
        &self,
        selector: BlockSelector,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<BlockHeaderAtEpoch, QueryError>;

    /// Reads the typed header and its consensus bytes from a single generation.
    async fn consensus_header_by_selector(
        &self,
        _selector: BlockSelector,
        _at_epoch_id: Option<ChainEpochId>,
    ) -> Result<(BlockHeaderAtEpoch, Vec<u8>), QueryError> {
        Err(QueryError::EndpointCapabilityUnavailable {
            capability: zinder_proto::capabilities::CHAIN_READ_CONSENSUS_HEADER_V1,
        })
    }

    /// Proves the selected heights against an exact, later block in one view.
    async fn history_proof(
        &self,
        _anchor: BlockId,
        _heights: Vec<BlockHeight>,
        _at_epoch_id: Option<ChainEpochId>,
    ) -> Result<(ChainEpoch, zinder_core::history::HistoryProof), QueryError> {
        Err(QueryError::EndpointCapabilityUnavailable {
            capability: zinder_proto::capabilities::CHAIN_READ_HISTORY_PROOF_V1,
        })
    }

    /// Returns a nonempty prefix of the requested evidence under one pin.
    async fn compact_block_witnesses(
        &self,
        _range: BlockHeightRange,
        _at_epoch_id: ChainEpochId,
    ) -> Result<(ChainEpoch, Vec<zinder_core::history::CompactBlockWitness>), QueryError> {
        Err(QueryError::EndpointCapabilityUnavailable {
            capability: zinder_proto::capabilities::CHAIN_READ_COMPACT_BLOCK_WITNESSES_V1,
        })
    }

    /// Reads one compact block artifact at a given height.
    async fn compact_block_at(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<CompactBlockAtEpoch, QueryError>;

    /// Reads one pre-encoded lightwalletd compact-block wire payload at `height`
    /// directly from canonical `ZSHRNG01` + `ZSTSUP01` or `live_tail_block`, or
    /// returns `Ok(None)` when the implementation does not expose segment framing.
    async fn encoded_compact_block_at(
        &self,
        _height: BlockHeight,
        _selection: CompactBlockSpliceSelection,
        _at_epoch_id: Option<ChainEpochId>,
    ) -> Result<Option<EncodedCompactBlock>, QueryError> {
        Ok(None)
    }

    /// Streams compact blocks in the requested height order at one epoch.
    async fn ordered_compact_block_stream(
        &self,
        block_range: BlockHeightRange,
        order: HeightOrder,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<CompactBlockStream, QueryError> {
        let _ = (block_range, order, at_epoch_id);
        Err(QueryError::EndpointCapabilityUnavailable {
            capability: zinder_proto::capabilities::CHAIN_READ_COMPACT_BLOCK_RANGE_V1,
        })
    }

    /// Streams shielded nullifiers in height order at one chain epoch.
    async fn compact_nullifier_stream(
        &self,
        _block_range: BlockHeightRange,
        _order: HeightOrder,
        _pools: Vec<CompactPool>,
        _at_epoch_id: Option<ChainEpochId>,
    ) -> Result<CompactBlockStream<CompactBlockNullifiers>, QueryError> {
        Err(QueryError::EndpointCapabilityUnavailable {
            capability: zinder_proto::capabilities::CHAIN_READ_COMPACT_NULLIFIER_RANGE_V1,
        })
    }

    /// Reads compact block artifacts from one end of an inclusive height
    /// range, up to a byte budget.
    ///
    /// The read starts at the end of `block_range` that `order` visits first
    /// and stops before the block that would take the stored bytes of the
    /// blocks it keeps past `max_bytes`. It always keeps one block, so a
    /// block larger than `max_bytes` is returned alone. The response's
    /// `block_range` is the heights kept, and its blocks are in ascending
    /// height order.
    ///
    /// Validation checks the whole of `block_range`: a range that reaches
    /// outside retained history fails even where the budget would stop the
    /// read first.
    async fn compact_blocks_in_range_up_to(
        &self,
        block_range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<CompactBlockRange, QueryError>;

    /// Reads compact blocks as [`Self::compact_blocks_in_range_up_to`] does,
    /// unpinned, at the chain epoch current when the read runs.
    ///
    /// An epoch whose visible tip is below `block_range` answers
    /// [`CompactBlockRangeRead::TipBelowRange`] without reading. The default
    /// looks at the current epoch before an unpinned read, so a tip lowered
    /// between the two still reads as missing rows; a query that serves from
    /// a pair slot checks the reach inside the read, at the epoch it names.
    async fn current_compact_blocks_in_range_up_to(
        &self,
        block_range: BlockHeightRange,
        order: HeightOrder,
        max_bytes: usize,
    ) -> Result<CompactBlockRangeRead, QueryError> {
        validate_block_range(block_range, DEFAULT_MAX_COMPACT_BLOCK_RANGE)?;
        let chain_epoch = match self.current_chain_epoch() {
            Some(chain_epoch) => chain_epoch,
            None => self.hold_visible_tip_block().await?.0.chain_epoch,
        };
        if chain_epoch.visible_tip_height < block_range.end {
            return Ok(CompactBlockRangeRead::TipBelowRange { chain_epoch });
        }
        self.compact_blocks_in_range_up_to(block_range, order, max_bytes, None)
            .await
            .map(CompactBlockRangeRead::Read)
    }

    /// Synchronously serves `request` without waiting on storage I/O from
    /// already-open resident segment pages and the in-memory live-tail frame
    /// cache, including ranges crossing the sealed tip.
    ///
    /// When `at_epoch_id` is `Some(id)`, the read answers only if that epoch
    /// is currently served without pinning it. Returns `None` on any miss,
    /// non-resident page, error, range exceeding the served epoch's visible
    /// tip, or when the implementation has no synchronous non-waiting read
    /// path.
    fn try_read_cached_encoded_compact_block_range(
        &self,
        _request: EncodedCompactBlockRangeRequest,
        _at_epoch_id: Option<ChainEpochId>,
    ) -> Option<EncodedCompactBlockRangeRead> {
        None
    }

    /// Reads pre-encoded lightwalletd compact-block wire payloads or batched frames
    /// directly from canonical `ZSHRNG01` settled segments and `live_tail_block`,
    /// bounded by `request.max_bytes` while always keeping at least one block.
    ///
    /// The read and its reach check run at one chain epoch, which the answer
    /// names: an epoch whose visible tip is below `request.range` answers
    /// [`EncodedCompactBlockRangeRead::TipBelowRange`] without reading, so a
    /// tip lowered after the caller last looked never reads as missing rows.
    ///
    /// Implementations without direct canonical segment access keep the default
    /// `Ok(None)` so callers can fall back to [`Self::compact_blocks_in_range_up_to`].
    async fn encoded_compact_block_range_up_to(
        &self,
        _request: EncodedCompactBlockRangeRequest,
        _at_epoch_id: Option<ChainEpochId>,
        _cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Option<EncodedCompactBlockRangeRead>, QueryError> {
        Ok(None)
    }

    /// Reads one full serialized block at a given height.
    ///
    /// Served from the stored block blob, present only when the writer
    /// deployment retains block blobs (`raw_blob_policy = "all"`). Heights with
    /// no retained blob return [`QueryError::ArtifactUnavailable`].
    async fn full_block_at(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<FullBlock, QueryError>;

    /// Streams full serialized blocks for an inclusive height range under one
    /// pinned chain epoch.
    ///
    /// Served from stored block blobs. The whole stream reads one epoch,
    /// resolved before this call returns, so an epoch-pin failure surfaces as
    /// the returned error rather than mid-stream. Blocks arrive ascending and
    /// contiguous; the first height with no retained blob terminates the
    /// stream with [`QueryError::ArtifactUnavailable`] after the blocks
    /// already delivered.
    async fn full_blocks_in_range(
        &self,
        block_range: BlockHeightRange,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<FullBlockStream, QueryError>;

    /// Reads typed transaction status by transaction id, optionally bounded by
    /// `deadline`.
    ///
    /// Returns [`TxStatus::Mined`] for mined transactions, with epoch-bound
    /// [`zinder_core::MinedTransactionChainContext`] enrichment, and
    /// [`TxStatus::NotFound`] only for a proven absence from the canonical
    /// chain of the returned epoch. A store whose history starts after a
    /// checkpoint cannot prove an absence and returns
    /// [`QueryError::CanonicalHistoryUnavailable`] on a miss; storage faults,
    /// a missing epoch, and a pin this store cannot serve are other
    /// [`QueryError`] values. This method never consults live mempool state;
    /// mempool fall-through is the caller's responsibility on this trait.
    ///
    /// When `deadline` is `Some`, exceeding it during canonical lookup returns
    /// [`QueryError::CanonicalTransactionReadTimedOut`]; exceeding it while
    /// fetching an omitted mined body from the node returns
    /// [`QueryError::TransactionBodyReadTimedOut`].
    async fn transaction(
        &self,
        transaction_id: TransactionId,
        at_epoch_id: Option<ChainEpochId>,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<TransactionStatus, QueryError>;

    /// Reads typed transaction status by transaction id without the body.
    ///
    /// Answers like [`Self::transaction`], except that a mined status never
    /// carries `raw_transaction_bytes` and the read never needs the body, so a
    /// located transaction whose body is unavailable still returns
    /// [`TxStatus::Mined`] instead of
    /// [`QueryError::TransactionBodyUnavailable`]. Absence and the other
    /// errors follow [`Self::transaction`].
    ///
    /// The default refuses with [`QueryError::EndpointCapabilityUnavailable`]
    /// for `chain.read.transaction_status_v1`, so an implementation that does
    /// not override it never answers a status-only request with a body read.
    async fn transaction_status(
        &self,
        _transaction_id: TransactionId,
        _at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransactionStatus, QueryError> {
        Err(QueryError::EndpointCapabilityUnavailable {
            capability: zinder_proto::capabilities::CHAIN_READ_TRANSACTION_STATUS_V1,
        })
    }

    /// Opens an ordered reader for `transaction_ids` at `at_epoch_id`.
    ///
    /// Canonical locations, block headers, and retained bodies are read in
    /// bounded multi-get batches, and uncached cold bodies are fetched as
    /// independent [`PendingTransaction`] futures charged to
    /// [`ForwardedReadKind::History`].
    ///
    /// The default implementation resolves the current visible epoch once when
    /// `at_epoch_id` is `None` and starts [`Self::transaction`] futures pinned
    /// to that single epoch on demand as the caller polls
    /// [`TransactionsInOrder`], never materializing more transaction bodies than
    /// the caller's batch capacity. An implementation that wraps another should
    /// forward this method to keep batched canonical reads active.
    async fn transactions_in_order(
        &self,
        transaction_ids: Vec<TransactionId>,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransactionsInOrder, QueryError>
    where
        Self: Sized + Clone,
    {
        let resolved_epoch_id = match at_epoch_id {
            Some(epoch_id) => epoch_id,
            None => self.visible_tip_block(None).await?.chain_epoch.id,
        };
        Ok(TransactionsInOrder::from_lazy_query(
            self.clone(),
            transaction_ids,
            resolved_epoch_id,
        ))
    }

    /// Streams unspent transparent outputs at one pinned chain epoch across a
    /// bounded list of addresses.
    ///
    /// The epoch is resolved before this call returns, so an epoch-pin
    /// failure surfaces as the returned error. Outputs are then read in pages
    /// of at most [`TRANSPARENT_UNSPENT_OUTPUT_PAGE_SIZE`] as the caller
    /// consumes them.
    async fn transparent_addresses_unspent_outputs(
        &self,
        addresses: Vec<TransparentLockHash>,
        start_height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentAddressUnspentOutputs, QueryError>;

    /// Streams the outputs [`Self::transparent_addresses_unspent_outputs`]
    /// streams for one address, in the same order and at the same pinned epoch,
    /// reading storage only on demand.
    ///
    /// The stream reads nothing until it is first polled and never reads
    /// ahead: it reads a page only when the caller polls it with no output
    /// left. The first page holds `first_page_size` outputs, at most
    /// [`TRANSPARENT_UNSPENT_OUTPUT_PAGE_SIZE`], and each later page doubles
    /// up to that size as the caller consumes them, so a caller that merges
    /// many of these streams holds at most one page per stream. Use it when
    /// one request opens many streams at once. Set each stream's
    /// [page limit](TransparentAddressUnspentOutputs::with_on_demand_page_limit)
    /// before polling it to share a row budget across the request.
    ///
    /// The default opens the eager stream, so an implementation that wraps
    /// another must forward this method to keep its reads on demand.
    async fn transparent_address_unspent_outputs_on_demand(
        &self,
        request: TransparentAddressUnspentOutputsRequest,
        first_page_size: NonZeroU16,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentAddressUnspentOutputs, QueryError> {
        let _ = first_page_size;
        self.transparent_addresses_unspent_outputs(
            vec![request.lock_hash],
            request.start_height,
            at_epoch_id,
        )
        .await
    }

    /// Opens on-demand unspent-output streams for every address in `request`,
    /// returning one stream per entry in exact request order at one pinned
    /// chain epoch.
    ///
    /// Engines that support batched first-page reads preload the initial page
    /// for each address in bounded chunks and spawn background continuation
    /// tasks only for addresses whose first page reports more rows.
    async fn transparent_addresses_unspent_outputs_on_demand(
        &self,
        request: TransparentAddressesUnspentOutputsBatchRequest,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<Vec<TransparentAddressUnspentOutputs>, QueryError> {
        let mut streams = Vec::with_capacity(request.lock_hashes.len());
        for lock_hash in request.lock_hashes {
            let stream = self
                .transparent_address_unspent_outputs_on_demand(
                    TransparentAddressUnspentOutputsRequest {
                        lock_hash,
                        start_height: request.start_height,
                    },
                    request.first_page_size,
                    at_epoch_id,
                )
                .await?
                .with_on_demand_page_limit(request.page_size_limit);
            streams.push(stream);
        }
        Ok(streams)
    }

    /// Reads a bounded page of transparent-address tx-history index
    /// artifacts.
    ///
    /// A continuation resumes at the epoch named by its cursor. A non-`None`
    /// `at_epoch_id` must name that same epoch.
    async fn transparent_address_tx_ids_in_range(
        &self,
        request: TransparentAddressTxIdsInRangeRequest,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentAddressTxIds, QueryError>;

    /// Classifies each transparent outpoint as unspent, spent by a mined
    /// input, or not found, reading every outpoint at one chain epoch.
    ///
    /// The returned statuses follow `outpoints` in order and length,
    /// including duplicates. The read covers mined transactions only.
    ///
    /// Rejects an empty list and any list above
    /// [`zinder_core::MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST`] with
    /// [`QueryError::TransparentOutpointCountOutOfRange`] before reading
    /// storage. `NotFound` is a proven absence from height 1 through the
    /// visible tip; a store whose history starts after a checkpoint answers a
    /// miss with [`QueryError::CanonicalHistoryUnavailable`] instead. Script
    /// and post-quantum outputs are answered alike.
    async fn transparent_outpoint_spend_status(
        &self,
        outpoints: Vec<TransparentOutPoint>,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentOutpointSpendStatuses, QueryError>;

    /// Sums the canonical confirmed balance across one or more transparent
    /// addresses at a single pinned chain epoch.
    ///
    /// Folds the complete unspent transparent output set of every requested
    /// address into one saturating `confirmed_zat` total.
    ///
    /// Rejects an empty address list and any list above
    /// [`MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES`] with
    /// [`QueryError::TransparentBalanceAddressCountExceeded`] so one request
    /// cannot fan out into an unbounded number of unspent-set reads.
    async fn transparent_address_balance(
        &self,
        addresses: Vec<TransparentLockHash>,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TransparentAddressBalance, QueryError>;

    /// Reads the tree state at exactly `height`.
    ///
    /// Served from a stored checkpoint when one exists at `height`, otherwise
    /// rebuilt from the nearest stored checkpoint below it and the stored
    /// compact blocks, without contacting the node. The returned height always
    /// equals `height`.
    ///
    /// A height above the visible tip or below retained history fails with
    /// [`QueryError::BlockNotInBestChain`]. A rebuild requested while the
    /// query already runs its limit of them waits a bounded time for a slot
    /// and then fails with [`QueryError::TreeStateReplayLimitReached`].
    async fn tree_state_at(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TreeState, QueryError>;

    /// Reads the tree state at exactly `height`, pre-encoded in lowercase
    /// hexadecimal for lightwalletd `GetTreeState` serving.
    ///
    /// Validation and errors match [`Self::tree_state_at`]. Because the
    /// returned value exposes no chain epoch, an unpinned (`None`) read need
    /// not retain its serving generation for future epoch pins. The default
    /// encodes [`Self::tree_state_at`].
    async fn tree_state_hex_at(
        &self,
        height: BlockHeight,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<ServedTreeStateHex, QueryError> {
        let tree_state = self.tree_state_at(height, at_epoch_id).await?;
        Ok(ServedTreeStateHex::from_tree_state(&tree_state))
    }

    /// Reads the latest tree-state checkpoint at the visible chain epoch tip.
    async fn latest_tree_state_checkpoint(
        &self,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<TreeState, QueryError>;

    /// Reads the latest tree-state checkpoint at the visible chain epoch tip,
    /// pre-encoded in lowercase hexadecimal for lightwalletd
    /// `GetLatestTreeState` serving.
    ///
    /// Validation and errors match [`Self::latest_tree_state_checkpoint`].
    /// Because the returned value exposes no chain epoch, an unpinned (`None`)
    /// read need not retain its serving generation for future epoch pins. The
    /// default encodes [`Self::latest_tree_state_checkpoint`].
    async fn latest_tree_state_checkpoint_hex(
        &self,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<ServedTreeStateHex, QueryError> {
        let tree_state = self.latest_tree_state_checkpoint(at_epoch_id).await?;
        Ok(ServedTreeStateHex::from_tree_state(&tree_state))
    }

    /// Reads subtree-root artifacts for a bounded subtree range.
    ///
    /// Rejects ranges above [`MAX_SUBTREE_ROOTS_PER_REQUEST`] with
    /// [`QueryError::SubtreeRootRangeTooLarge`] before reading storage.
    async fn subtree_roots(
        &self,
        subtree_root_range: SubtreeRootRange,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<SubtreeRoots, QueryError>;

    /// Reads a bounded page from a current view whose best chain contains the
    /// opening tip. Returns the epoch that served the page.
    ///
    /// A replaced opening tip produces [`QueryError::ChainEpochPinUnavailable`].
    /// Implementations with immutable serving views can capture one view for
    /// both the tip check and the read. The default pins the page to the
    /// verified epoch and retries once if that pin retires before the read.
    async fn subtree_roots_on_branch(
        &self,
        range: SubtreeRootRange,
        opening_epoch: ChainEpoch,
    ) -> Result<SubtreeRoots, QueryError> {
        for _ in 0..2 {
            let current = match self.current_chain_epoch() {
                Some(current) => current,
                None => self.visible_tip_block(None).await?.chain_epoch,
            };
            let serving_epoch = if current == opening_epoch {
                opening_epoch
            } else {
                require_subtree_root_opening_tip(
                    opening_epoch,
                    self.block_id_by_selector(
                        BlockSelector::Height(opening_epoch.visible_tip_height),
                        None,
                    )
                    .await,
                )?
            };
            let page = self.subtree_roots(range, Some(serving_epoch.id)).await;
            if !matches!(page, Err(QueryError::ChainEpochPinUnavailable { .. })) {
                return page;
            }
        }
        Err(QueryError::ChainEpochPinUnavailable {
            chain_epoch_id: opening_epoch.id,
        })
    }

    /// Reads a bounded page of replayable chain events.
    async fn chain_events(
        &self,
        from_cursor: Option<StreamCursorTokenV1>,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEvents, QueryError>;

    /// Resolves an event-stream start position for the chain-event family
    /// once at subscribe time.
    async fn resolve_chain_events_start(
        &self,
        start: EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, QueryError>;

    /// Reads one admitted epoch together with the cursor that resumes
    /// `family`'s chain-event stream exactly after it.
    ///
    /// The default refuses with [`QueryError::EndpointCapabilityUnavailable`]
    /// for `chain.events.resume_point_v1`.
    async fn chain_events_resume_point(
        &self,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventsResumePoint, QueryError> {
        let _ = family;
        Err(QueryError::EndpointCapabilityUnavailable {
            capability: zinder_proto::capabilities::CHAIN_EVENTS_RESUME_POINT_V1,
        })
    }

    /// Broadcasts a raw transaction without mutating canonical storage.
    async fn broadcast_transaction(
        &self,
        raw_transaction: RawTransactionBytes,
    ) -> Result<TransactionBroadcastOutcome, QueryError>;

    /// Reads the fee the verified broadcast node recommends for a
    /// transaction to be mined in the next block.
    ///
    /// Fails with [`QueryError::Node`] holding
    /// [`SourceError::NodeCapabilityMissing`] when no verified node
    /// implements `getstandardfee`,
    /// [`SourceError::TransactionBroadcastDisabled`] when no node is
    /// configured, and [`SourceError::SourceProtocolMismatch`] when the node
    /// answers with a zero fee or a reply of another shape.
    async fn standard_fee(&self) -> Result<StandardFee, QueryError>;

    /// Returns the retained canonical history bounds of the current serving
    /// view without observing or pinning it, when available synchronously.
    fn canonical_history_bounds(&self) -> Option<zinder_core::CanonicalHistoryBounds> {
        None
    }

    /// Returns the data coverage a response at `chain_epoch` states.
    ///
    /// `None` means the query does not state coverage for it, and a consumer
    /// treats every data class as not covered.
    fn chain_coverage_at(&self, _chain_epoch: &ChainEpoch) -> Option<zinder_core::ChainCoverage> {
        None
    }

    /// Returns the data coverage policy discovery states, or `None` when the
    /// query does not state one.
    fn data_coverage_policy(&self) -> Option<DataCoveragePolicy> {
        None
    }
}

/// Maximum compact-block count of one bounded range read.
///
/// It bounds [`WalletQueryApi::compact_blocks_in_range_up_to`] and
/// `CompactNullifiersInRange`. `CompactBlocksInRange` streams wider ranges on
/// a query that advertises `chain.read.wide_compact_block_range_v1`. The
/// value is the protocol's [`zinder_proto::BOUNDED_RANGE_MAX_BLOCKS`].
pub const DEFAULT_MAX_COMPACT_BLOCK_RANGE: NonZeroU32 = zinder_proto::BOUNDED_RANGE_MAX_BLOCKS;

/// Stored compact-block bytes one read of a compact-block stream keeps.
///
/// Each read stops before the block that would take its stored bytes past
/// this budget, and always keeps one block, so a stream holds about one
/// budget of blocks plus its channel no matter how wide its range is.
pub const COMPACT_BLOCK_STREAM_SUB_READ_BYTES: usize = 2 * 1024 * 1024;

/// Bounded depth, in blocks, of the compact-block stream channel.
pub const COMPACT_BLOCK_STREAM_CHANNEL_CAPACITY: usize = 16;

/// Default maximum full-block count returned by one range call.
///
/// Sized to one wallet initial-scan batch so a 1000-block window is a single
/// stream. The range is served demand-driven, so this bounds request width,
/// not memory. The value is the protocol's
/// [`zinder_proto::BOUNDED_RANGE_MAX_BLOCKS`].
pub const DEFAULT_MAX_FULL_BLOCK_RANGE: NonZeroU32 = zinder_proto::BOUNDED_RANGE_MAX_BLOCKS;

/// Blocks read per store multi-get while streaming a full-block range.
///
/// Caps the producer's working set to one sub-read regardless of window width.
pub(crate) const FULL_BLOCK_STREAM_SUB_READ_BLOCKS: u32 = 16;

/// Bounded depth of the full-block range channel.
///
/// In-flight blocks a slow consumer can stall behind stay near this many blobs
/// plus one sub-read, so per-stream memory never scales with the window.
pub const FULL_BLOCK_STREAM_CHANNEL_CAPACITY: usize = 4;

/// Hard cap on the number of addresses one balance request may sum across.
///
/// Each address fans out into one complete unspent-output read (and, in the
/// gRPC adapter, one mempool point lookup), so an unbounded list would let one
/// request issue thousands of reads. `u32` matches the `address_count` field
/// on the response so the bound check happens in the wire type's native width.
#[allow(
    clippy::cast_possible_truncation,
    reason = "The shared cap is 256 selectors and fits this preexisting u32 constant."
)]
pub const MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES: u32 =
    zinder_core::MAX_TRANSPARENT_ADDRESSES_PER_BATCH as u32;

/// Metric pair the native index adapter emits per request.
const QUERY_RPC_METRICS: zinder_runtime::RpcMetricNames =
    zinder_runtime::RpcMetricNames::for_service(
        "zinder_query_request_duration_seconds",
        "zinder_query_request_total",
    );

/// Registers `# HELP` and `# TYPE` text for every metric this crate emits.
///
/// Call once at startup, after `install_metrics_recorder` returns and before
/// the gRPC server records its first request. Delegates the RPC metric pair
/// to [`zinder_runtime::describe_rpc_metrics`] so every Zinder service
/// shares one description template; the compact-block-range, tree-state
/// rebuild, and broadcast budget metrics are specific to the native index and stay
/// registered here.
pub fn describe_request_metrics() {
    zinder_runtime::describe_rpc_metrics(QUERY_RPC_METRICS, "ChainIndex and WalletIndex");
    metrics::describe_histogram!(
        "zinder_query_compact_block_range_block_count",
        metrics::Unit::Count,
        "Number of blocks returned by a single CompactBlockRange response, labelled \
         by status. Used to monitor request fan-out and page sizing."
    );
    tree_state_replay_limit::describe_metrics();
    grpc::describe_compact_block_stream_metrics();
    broadcast_byte_budget::describe_metrics();
    forwarded_read::describe_metrics();
}

pub(crate) fn record_wallet_query_outcome<Response>(
    operation: &'static str,
    started_at: Instant,
    query_outcome: &Result<Response, QueryError>,
    block_count: Option<usize>,
) {
    let outcome = outcome_from_query_result(query_outcome);
    zinder_runtime::record_rpc_request(QUERY_RPC_METRICS, operation, started_at.elapsed(), outcome);

    if let Some(block_count) = block_count {
        metrics::histogram!(
            "zinder_query_compact_block_range_block_count",
            "status" => outcome.status_label()
        )
        .record(usize_to_u32_saturating(block_count));
    }
}

fn outcome_from_query_result<Response>(
    query_outcome: &Result<Response, QueryError>,
) -> zinder_runtime::RpcOutcome {
    match query_outcome {
        Ok(_) => zinder_runtime::RpcOutcome::Ok,
        Err(error) => zinder_runtime::RpcOutcome::Error {
            class: query_error_class(Some(error)),
        },
    }
}

fn query_error_class(error: Option<&QueryError>) -> &'static str {
    match error {
        None => "none",
        Some(QueryError::InvalidBlockRange { .. }) => "invalid_block_range",
        Some(QueryError::BlockRangeTooLarge { .. }) => "block_range_too_large",
        Some(QueryError::SubtreeRootRangeTooLarge { .. }) => "subtree_root_range_too_large",
        Some(QueryError::TransparentBalanceAddressCountExceeded { .. }) => {
            "transparent_balance_address_count_exceeded"
        }
        Some(QueryError::TransparentOutpointCountOutOfRange { .. }) => {
            "transparent_outpoint_count_out_of_range"
        }
        Some(QueryError::ArtifactUnavailable { .. }) => "artifact_unavailable",
        Some(QueryError::CompactBlockPayloadMalformed { .. }) => "compact_block_payload_malformed",
        Some(QueryError::UnsupportedShieldedProtocol { .. }) => "unsupported_shielded_protocol",
        Some(QueryError::ChainEventCursorInvalid { .. }) => "chain_event_cursor_invalid",
        Some(QueryError::ChainEventCursorExpired { .. }) => "chain_event_cursor_expired",
        Some(QueryError::ChainEventStoreReplaced { .. }) => "store_replaced",
        Some(QueryError::FollowCheckpointInvalid { .. }) => "follow_checkpoint_invalid",
        Some(QueryError::ResnapshotRequired { .. }) => "resnapshot_required",
        Some(QueryError::TransparentHistoryCursorInvalid { .. }) => {
            "transparent_history_cursor_invalid"
        }
        Some(QueryError::InvalidAddress { .. }) => "invalid_address",
        Some(
            QueryError::ChainEpochPinUnavailable { .. }
            | QueryError::VisibleTipPinUnavailable { .. },
        ) => "chain_epoch_pin_unavailable",
        Some(QueryError::CompactRangeEpochUnavailable { .. }) => "compact_range_epoch_unavailable",
        Some(QueryError::CanonicalHistoryUnavailable { .. }) => "canonical_history_unavailable",
        Some(QueryError::UnsupportedChainEvent { .. }) => "unsupported_chain_event",
        Some(QueryError::UnsupportedBlockSelector { .. }) => "unsupported_block_selector",
        Some(QueryError::UnsupportedTransactionStatus { .. }) => "unsupported_transaction_status",
        Some(QueryError::UnsupportedWalletEncoding { .. }) => "unsupported_wallet_encoding",
        Some(QueryError::BroadcastTransactionTooLarge { .. }) => "broadcast_transaction_too_large",
        Some(QueryError::BroadcastBudgetExhausted { .. }) => "broadcast_budget_exhausted",
        Some(QueryError::ServedViewChanged) => "served_view_changed",
        Some(QueryError::EndpointCapabilityUnavailable { .. }) => "endpoint_capability_unavailable",
        Some(QueryError::TreeStateReplayLimitReached { .. }) => "tree_state_replay_limit_reached",
        Some(QueryError::InvalidHistoryProofRequest) => "invalid_history_proof_request",
        Some(QueryError::HistoryAnchorUnavailable) => "history_anchor_unavailable",
        Some(QueryError::HistoryProofTooLarge) => "history_proof_too_large",
        Some(QueryError::HistoryProofLimitReached) => "history_proof_limit_reached",
        Some(QueryError::CompactBlockStreamLimitReached { .. }) => {
            "compact_block_stream_limit_reached"
        }
        Some(QueryError::ForwardedReadLimitReached { .. }) => "forwarded_read_limit_reached",
        Some(QueryError::CanonicalTransactionReadTimedOut) => {
            "canonical_transaction_read_timed_out"
        }
        Some(
            QueryError::TransactionBodyUnavailable { .. } | QueryError::TransactionBodyReadTimedOut,
        ) => "transaction_body_unavailable",
        Some(QueryError::BlockingTaskFailed { .. }) => "blocking_task_failed",
        Some(QueryError::ArtifactCorrupt { .. }) => "artifact_corrupt",
        Some(QueryError::BlockNotInBestChain) => "block_not_in_best_chain",
        Some(QueryError::WalletProjectionRead { .. }) => "wallet_projection_read",
        Some(QueryError::CanonicalStore(_)) => "canonical_store",
        Some(QueryError::WalletStore(_)) => "wallet_store",
        Some(QueryError::Node(_)) => "node",
    }
}

fn usize_to_u32_saturating(amount: usize) -> u32 {
    u32::try_from(amount).unwrap_or(u32::MAX)
}

/// Records duration + outcome for a native index RPC that the gRPC adapter
/// proxies to the colocated ingest-control writer.
///
/// Shares the `zinder_query_request_*` metric names with
/// [`record_wallet_query_outcome`] so dashboards see one series per
/// operation regardless of which layer handled the request. The
/// `error_class` label carries the `tonic::Code` name rather than a typed
/// `QueryError` variant, because the gRPC adapter handles the response as
/// an opaque `Status`.
pub(crate) fn record_proxy_outcome<ResponseT>(
    operation: &'static str,
    started_at: Instant,
    proxy_outcome: &Result<tonic::Response<ResponseT>, tonic::Status>,
) {
    let outcome = match proxy_outcome {
        Ok(_) => zinder_runtime::RpcOutcome::Ok,
        Err(status) => zinder_runtime::RpcOutcome::Error {
            class: zinder_runtime::status_error_class(status),
        },
    };
    zinder_runtime::record_rpc_request(QUERY_RPC_METRICS, operation, started_at.elapsed(), outcome);
}

/// Visible-tip block identity bound to one chain epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VisibleTipBlock {
    /// Chain epoch used to answer the query.
    pub chain_epoch: ChainEpoch,
    /// Visible-tip block height.
    pub height: BlockHeight,
    /// Visible-tip block hash.
    pub block_hash: zinder_core::BlockHash,
}

/// The writer-admitted network-upgrade activation table and the chain epoch
/// of the serving pair it was read from.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NetworkUpgradeSchedule {
    /// The admitted schedule the serving pair holds, or `None` when its
    /// reader exposes none. A writer attestation speaks for this answer only
    /// when it was made with the same revision of the same table.
    pub schedule_identity: Option<NetworkUpgradeScheduleIdentity>,
    /// Chain epoch of the pair that answered.
    pub chain_epoch: ChainEpoch,
    /// Activation table the canonical writer admitted with that pair.
    pub activations: NetworkUpgradeActivations,
}

/// What one serving pair serves across network upgrades.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServedNetworkUpgrades {
    /// Activation table the canonical writer admitted with the pair.
    pub activations: NetworkUpgradeActivations,
    /// Whether the pair answers balance, history, and unspent-output lookups
    /// for post-quantum keys from a wallet index that covers every block that
    /// can hold a post-quantum coin.
    pub serves_post_quantum_addresses: bool,
}

/// The visible tip and the Unix time in its header, read from one pair for a
/// single-shot answer.
///
/// Its epoch identifies the tip for caching. Reads by that epoch are not
/// guaranteed to be served.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ServedTipSnapshot {
    /// Chain epoch of the pair that answered.
    pub chain_epoch: ChainEpoch,
    /// Unix time in the visible-tip block header.
    pub block_time_unix_seconds: i64,
}

/// Settled-tip block metadata bound to one chain epoch. The block sits at
/// `chain_epoch.settled_tip_height` and marks the reorg-window finality boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SettledTipBlock {
    /// Chain epoch used to answer the query.
    pub chain_epoch: ChainEpoch,
    /// Settled tip height (`chain_epoch.settled_tip_height`).
    pub height: BlockHeight,
    /// Block hash at `settled_tip_height`.
    pub block_hash: zinder_core::BlockHash,
}

/// Block-identity resolver response bound to one chain epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BlockIdAtEpoch {
    /// Chain epoch used to answer the query.
    pub chain_epoch: ChainEpoch,
    /// Resolved block identity in the canonical best chain.
    pub block_id: BlockId,
}

fn require_subtree_root_opening_tip(
    opening_epoch: ChainEpoch,
    lookup: Result<BlockIdAtEpoch, QueryError>,
) -> Result<ChainEpoch, QueryError> {
    let unavailable = QueryError::ChainEpochPinUnavailable {
        chain_epoch_id: opening_epoch.id,
    };
    let opening_tip = BlockId::new(
        opening_epoch.visible_tip_height,
        opening_epoch.visible_tip_hash,
    );
    match lookup {
        Ok(resolved)
            if resolved.chain_epoch.network == opening_epoch.network
                && resolved.block_id == opening_tip =>
        {
            Ok(resolved.chain_epoch)
        }
        Ok(_) | Err(QueryError::BlockNotInBestChain) => Err(unavailable),
        Err(error) => Err(error),
    }
}

/// Block-header read response bound to one chain epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BlockHeaderAtEpoch {
    /// Chain epoch used to answer the query.
    pub chain_epoch: ChainEpoch,
    /// Block-header read-model value at the resolved selector.
    pub block_header: BlockHeader,
}

/// Single compact block response bound to one chain epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompactBlockAtEpoch {
    /// Chain epoch used to answer the query.
    pub chain_epoch: ChainEpoch,
    /// Compact block artifact at the requested height.
    pub compact_block: CompactBlock,
}

/// Pre-encoded single compact block wire payload bound to one chain epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EncodedCompactBlock {
    /// Chain epoch used to answer the query.
    pub chain_epoch: ChainEpoch,
    /// Length-delimited gRPC-framed protobuf `CompactBlock` payload.
    pub compact_block: EncodedBlock,
}

/// Pre-encoded compact block range answer bound to one chain epoch.
#[derive(Clone, Debug)]
pub enum EncodedCompactBlockRangeRead {
    /// Blocks read at `chain_epoch`.
    Read {
        /// Chain epoch used to answer the query.
        chain_epoch: ChainEpoch,
        /// Encoded blocks or frames from the start of the request in its order.
        range: EncodedCompactBlockRange,
    },
    /// The visible tip of `chain_epoch` is below the requested range, so
    /// nothing was read.
    TipBelowRange {
        /// Chain epoch whose visible tip the requested range passes.
        chain_epoch: ChainEpoch,
    },
}

/// Compact block range response bound to one chain epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompactBlockRange {
    /// Chain epoch used for every compact block in this range.
    pub chain_epoch: ChainEpoch,
    /// Inclusive height range the compact blocks cover: the requested range,
    /// or the part of it a byte-bounded read kept.
    pub block_range: BlockHeightRange,
    /// Compact block artifacts in ascending height order.
    pub compact_blocks: Vec<CompactBlock>,
}

/// Compact block range answer read at the chain epoch current when it ran.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CompactBlockRangeRead {
    /// Blocks read at the range's `chain_epoch`.
    Read(CompactBlockRange),
    /// The visible tip of `chain_epoch` is below the requested range, so
    /// nothing was read.
    TipBelowRange {
        /// Chain epoch whose visible tip the requested range passes.
        chain_epoch: ChainEpoch,
    },
}

/// Full serialized block response bound to one chain epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FullBlock {
    /// Chain epoch used to answer the query.
    pub chain_epoch: ChainEpoch,
    /// Raw block blob at the requested height.
    pub block_blob: BlockBlobArtifact,
}

/// Demand-driven full-block range stream bound to one pinned chain epoch.
///
/// [`chain_epoch`](Self::chain_epoch) is resolved once and describes every
/// delivered block. [`blocks`](Self::blocks) yields raw block blobs in
/// ascending, contiguous height order until the range is exhausted; a missing
/// blob or store failure arrives as a terminal `Err` after the blocks already
/// delivered, and dropping the receiver stops the backing producer.
#[derive(Debug)]
pub struct FullBlockStream {
    /// Chain epoch every delivered block is read under.
    pub chain_epoch: ChainEpoch,
    /// Ascending block blobs, then optionally one terminal error.
    pub blocks: mpsc::Receiver<Result<BlockBlobArtifact, QueryError>>,
}

/// Demand-driven compact-block range stream bound to one chain epoch.
///
/// [`chain_epoch`](Self::chain_epoch) is resolved once and describes every
/// delivered block. [`blocks`](Self::blocks) yields compact blocks in
/// the requested, contiguous height order until the range is exhausted; a store
/// failure arrives as a terminal `Err` after the blocks already delivered,
/// and dropping the receiver stops the backing producer.
#[derive(Debug)]
pub struct CompactBlockStream<Block = CompactBlock> {
    /// Chain epoch every delivered block is read under.
    pub chain_epoch: ChainEpoch,
    /// Compact blocks in the requested order, then optionally one terminal error.
    pub blocks: mpsc::Receiver<Result<Block, QueryError>>,
}

/// Typed transaction-status response bound to one chain epoch.
///
/// Returned by [`WalletQueryApi::transaction`]. Carries the typed
/// [`TxStatus`] (`Mined`/`InMempool`/`NotFound`) and
/// the epoch used to answer the read; the wire-side adapter maps
/// `TxStatus::NotFound` to gRPC `NOT_FOUND`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionStatus {
    /// Chain epoch used to answer the query.
    pub chain_epoch: ChainEpoch,
    /// Typed transaction status.
    pub status: TxStatus,
}

/// Transparent-address unspent output request.
///
/// Address inputs are typed: the wire boundary parses string addresses into
/// their [`TransparentLockHash`] before constructing this request. The
/// native API never carries a `String` form on the read path.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentAddressUnspentOutputsRequest {
    /// Lock hash of the address.
    pub lock_hash: TransparentLockHash,
    /// Wallet-birthday floor: minimum mined height to include.
    /// `BlockHeight::new(0)` means scan from genesis.
    pub start_height: BlockHeight,
}

/// Request parameters for opening on-demand unspent-output streams across
/// multiple transparent addresses at one pinned chain epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentAddressesUnspentOutputsBatchRequest {
    /// Transparent lock hashes to read, in request order.
    pub lock_hashes: Vec<TransparentLockHash>,
    /// Wallet-birthday floor: minimum mined height to include.
    /// `BlockHeight::new(0)` means scan from genesis.
    pub start_height: BlockHeight,
    /// Row count for each address's initial page.
    pub first_page_size: NonZeroU16,
    /// Maximum row count for subsequent on-demand pages.
    pub page_size_limit: NonZeroU16,
}

/// Spend status of a batch of transparent outpoints, read at one chain epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentOutpointSpendStatuses {
    /// Chain epoch every status was read at.
    pub chain_epoch: ChainEpoch,
    /// One status per requested outpoint, in request order.
    pub statuses: Vec<TransparentOutpointSpendStatus>,
}

/// Transparent-address tx-history range request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentAddressTxIdsInRangeRequest {
    /// Lock hash of the address.
    pub lock_hash: TransparentLockHash,
    /// Inclusive minimum block height. Ignored when `from_cursor` is `Some`.
    pub start_height: BlockHeight,
    /// Inclusive maximum block height.
    pub end_height: BlockHeight,
    /// Server-bounded maximum entries per page.
    pub max_entries: NonZeroU32,
    /// Optional cursor returned by a previous response. The cursor is bound
    /// to the response's visible-chain event fence and is rejected after a
    /// reorg.
    pub from_cursor: Option<StreamCursorTokenV1>,
}

/// Transparent-address tx-history page response bound to one chain epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentAddressTxIds {
    /// Chain epoch used to answer the query.
    pub chain_epoch: ChainEpoch,
    /// Tx-history artifacts in ascending mined order.
    pub artifacts: Vec<TransparentAddressTxIndexArtifact>,
    /// Resume cursor when more entries may be available.
    pub next_cursor: Option<StreamCursorTokenV1>,
}

/// Typed canonical `z_gettreestate` `finalState` frontier bytes per pool.
///
/// `None` marks a pool that is not active at the tree state's height;
/// `Some(bytes)` holds the raw canonical legacy `CommitmentTree` encoding.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TreeStateFrontiers {
    /// Raw Sapling `finalState` bytes, or `None` before Sapling activation.
    pub sapling_final_state: Option<Vec<u8>>,
    /// Raw Orchard `finalState` bytes, or `None` before NU5 activation.
    pub orchard_final_state: Option<Vec<u8>>,
    /// Raw Ironwood `finalState` bytes, or `None` before NU6.3 activation.
    pub ironwood_final_state: Option<Vec<u8>>,
}

/// Tree-state response bound to one chain epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TreeState {
    /// Chain epoch used to answer the query.
    pub chain_epoch: ChainEpoch,
    /// Height the tree state belongs to.
    pub height: BlockHeight,
    /// Hash of the block this tree state belongs to.
    pub block_hash: zinder_core::BlockHash,
    /// Block timestamp in Unix seconds.
    pub block_time_seconds: u32,
    /// Typed per-pool canonical `finalState` frontier bytes.
    pub frontiers: TreeStateFrontiers,
}

impl TreeState {
    /// Encodes the native `z_gettreestate`-compatible JSON payload bytes.
    pub fn encode_json_payload(&self) -> Result<Vec<u8>, QueryError> {
        #[derive(serde::Serialize)]
        struct CommitmentsPayload {
            #[serde(rename = "finalState")]
            final_state: String,
        }

        #[derive(serde::Serialize)]
        struct PoolPayload {
            commitments: CommitmentsPayload,
        }

        // Field order matches the ascending alphabetical wire key order
        // (`ironwood`, `orchard`, `sapling`).
        #[derive(serde::Serialize)]
        struct TreeStateJsonPayload {
            #[serde(skip_serializing_if = "Option::is_none")]
            ironwood: Option<PoolPayload>,
            #[serde(skip_serializing_if = "Option::is_none")]
            orchard: Option<PoolPayload>,
            #[serde(skip_serializing_if = "Option::is_none")]
            sapling: Option<PoolPayload>,
        }

        let encode_pool = |bytes: Option<&[u8]>| {
            bytes.map(|raw| PoolPayload {
                commitments: CommitmentsPayload {
                    final_state: hex::encode(raw),
                },
            })
        };

        let payload = TreeStateJsonPayload {
            ironwood: encode_pool(self.frontiers.ironwood_final_state.as_deref()),
            orchard: encode_pool(self.frontiers.orchard_final_state.as_deref()),
            sapling: encode_pool(self.frontiers.sapling_final_state.as_deref()),
        };

        serde_json::to_vec(&payload).map_err(|source| QueryError::ArtifactCorrupt {
            family: ArtifactFamily::TreeState,
            reason: source.to_string(),
        })
    }
}

/// Subtree-root response bound to one chain epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SubtreeRoots {
    /// Chain epoch used to answer the query.
    pub chain_epoch: ChainEpoch,
    /// Shielded protocol returned.
    pub protocol: ShieldedProtocol,
    /// First requested subtree-root index.
    pub start_index: SubtreeRootIndex,
    /// Subtree-root artifacts in ascending index order.
    pub subtree_roots: Vec<SubtreeRootArtifact>,
}

/// Bounded page of chain-event envelopes in stream order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChainEvents {
    /// Chain-event envelopes returned for this page.
    pub event_envelopes: Vec<ChainEventEnvelope>,
}

/// Artifact lookup key used in unavailable-artifact errors.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ArtifactKey {
    /// Artifact keyed by block height.
    BlockHeight(BlockHeight),
    /// Artifact keyed by transaction id.
    TransactionId(TransactionId),
    /// Subtree-root artifact keyed by shielded protocol and subtree index.
    SubtreeRootIndex {
        /// Shielded protocol requested.
        protocol: ShieldedProtocol,
        /// Requested subtree-root index.
        index: SubtreeRootIndex,
    },
}

impl std::fmt::Display for ArtifactKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BlockHeight(height) => write!(formatter, "height {}", height.value()),
            Self::TransactionId(transaction_id) => {
                write!(formatter, "transaction id {transaction_id:?}")
            }
            Self::SubtreeRootIndex { protocol, index } => {
                write!(formatter, "{protocol:?} subtree index {}", index.value())
            }
        }
    }
}

/// Error returned by wallet query operations.
#[derive(Debug, Error)]
pub enum QueryError {
    /// Requested block range has an invalid shape.
    #[error("invalid block range: start {start_height:?} exceeds end {end_height:?}")]
    InvalidBlockRange {
        /// First requested height.
        start_height: BlockHeight,
        /// Last requested height.
        end_height: BlockHeight,
    },

    /// Requested block range exceeds the configured response bound.
    #[error("block range is too large: requested {requested}, maximum {maximum}")]
    BlockRangeTooLarge {
        /// Requested block count.
        requested: usize,
        /// Maximum allowed block count.
        maximum: usize,
    },

    /// Requested subtree-root range exceeds the public per-request bound.
    #[error("subtree-root range is too large: requested {requested}, maximum {maximum}")]
    SubtreeRootRangeTooLarge {
        /// Requested subtree-root count.
        requested: u32,
        /// Maximum allowed subtree-root count.
        maximum: u32,
    },

    /// Balance request named an empty address list or more addresses than the
    /// per-request cap.
    #[error(
        "transparent balance address count is out of range: requested {requested}, maximum {maximum}"
    )]
    TransparentBalanceAddressCountExceeded {
        /// Requested address count.
        requested: usize,
        /// Maximum allowed address count.
        maximum: u32,
    },

    /// Outpoint spend-status request named no outpoints or more than the
    /// per-request cap.
    #[error(
        "transparent outpoint count is out of range: requested {requested}, allowed 1 to {maximum}"
    )]
    TransparentOutpointCountOutOfRange {
        /// Requested outpoint count.
        requested: usize,
        /// Maximum allowed outpoint count.
        maximum: usize,
    },

    /// Indexed artifact is unavailable for the requested key.
    #[error("{family:?} artifact is unavailable for {key}")]
    ArtifactUnavailable {
        /// Artifact family requested.
        family: ArtifactFamily,
        /// Requested lookup key.
        key: ArtifactKey,
    },

    /// Indexed compact block payload could not be decoded.
    #[error("compact block payload at height {height:?} is malformed: {reason}")]
    CompactBlockPayloadMalformed {
        /// Requested block height.
        height: BlockHeight,
        /// Decoder failure reason.
        reason: String,
    },

    /// Stored artifact bytes failed Zcash protocol decoding at request time.
    #[error("{family:?} artifact is corrupt: {reason}")]
    ArtifactCorrupt {
        /// Artifact family that failed to decode.
        family: ArtifactFamily,
        /// Decoder failure reason.
        reason: String,
    },

    /// Block selector resolved to no visible block in the canonical best chain.
    #[error("block selector resolved to no visible block in the canonical best chain")]
    BlockNotInBestChain,

    /// The caller's exact anchor is absent from the requested view.
    #[error("the history anchor is unavailable in this chain view")]
    HistoryAnchorUnavailable,

    /// A proof must have distinct, committed leaves and a complete anchor.
    #[error(
        "supply an anchor height and hash and distinct leaf heights from Heartwood through its parent"
    )]
    InvalidHistoryProofRequest,

    /// The requested batch exceeds the work or response limits.
    #[error("history proof exceeds the supported limits, request fewer heights")]
    HistoryProofTooLarge,

    /// The shared proof and consensus header queue reached its capacity or wait limit.
    #[error("history reads are busy, retry after a short delay")]
    HistoryProofLimitReached,

    /// Shielded protocol cannot be represented on the native wallet protocol.
    #[error("{protocol:?} is not supported by the native wallet protocol")]
    UnsupportedShieldedProtocol {
        /// Shielded protocol that cannot be encoded.
        protocol: ShieldedProtocol,
    },

    /// Transparent address tx-history cursor failed validation.
    #[error("transparent history cursor is invalid: {reason}")]
    TransparentHistoryCursorInvalid {
        /// Cursor validation failure reason.
        reason: &'static str,
    },

    /// Transparent address selector failed validation.
    #[error("invalid transparent address: {reason}")]
    InvalidAddress {
        /// Validation failure reason.
        reason: &'static str,
    },

    /// Chain-event cursor failed validation.
    #[error("chain-event cursor is invalid: {reason}")]
    ChainEventCursorInvalid {
        /// Cursor validation failure reason.
        reason: &'static str,
    },

    /// A chain-event cursor was issued by a store that has since been
    /// replaced, so the caller must rebuild its state from a new resume point.
    #[error("chain-event cursor was issued by a replaced store: {reason}")]
    ChainEventStoreReplaced {
        /// Why the cursor names another store.
        reason: &'static str,
    },

    /// Follow checkpoint failed validation: it is malformed, names another
    /// family, or another store or network issued it.
    #[error("follow checkpoint is invalid: {reason}")]
    FollowCheckpointInvalid {
        /// Checkpoint validation failure reason.
        reason: &'static str,
    },

    /// A follow stream cannot reach a block the caller's state still holds,
    /// so the caller must rebuild its state from a fresh snapshot.
    #[error("follow stream needs a fresh snapshot: {reason}")]
    ResnapshotRequired {
        /// Why no trusted resume point exists.
        reason: &'static str,
    },

    /// Chain-event cursor points before retained event history.
    #[error(
        "chain-event cursor expired: event sequence {event_sequence}, oldest retained {oldest_retained_sequence}"
    )]
    ChainEventCursorExpired {
        /// Cursor event sequence.
        event_sequence: u64,
        /// Oldest retained event sequence.
        oldest_retained_sequence: u64,
    },

    /// Requested chain epoch is no longer available.
    #[error("chain-epoch pin is unavailable: {chain_epoch_id:?}")]
    ChainEpochPinUnavailable {
        /// Requested chain epoch id.
        chain_epoch_id: ChainEpochId,
    },

    /// No current or retained epoch of this reader has the pinned visible
    /// tip.
    #[error("visible-tip pin is unavailable: {pin:?}")]
    VisibleTipPinUnavailable {
        /// Requested pin.
        pin: VisibleTipPin,
    },

    /// A compact-block range met requested blocks above its header epoch's
    /// settled tip that the current chain no longer holds.
    ///
    /// `settled_tip` is the header epoch's settlement cutoff, not the last
    /// block the range sent. Every later epoch keeps it and every block below
    /// it, while blocks the range sent above it may belong to a replaced
    /// branch. It travels as `CHAIN_EPOCH_PIN_UNAVAILABLE` with the settled
    /// tip in `ErrorInfo` metadata.
    #[error(
        "chain epoch {chain_epoch_id:?} no longer matches the current chain above its settled height {}",
        settled_tip.height.value()
    )]
    CompactRangeEpochUnavailable {
        /// Header epoch of the range.
        chain_epoch_id: ChainEpochId,
        /// Header epoch's settled tip.
        settled_tip: BlockId,
    },

    /// The store's retained canonical history starts after a checkpoint, so a
    /// transaction or transparent outpoint lookup that missed cannot prove
    /// its subject absent.
    #[error(
        "canonical history starts at height {}; absence cannot be proven",
        .first_available_height.value()
    )]
    CanonicalHistoryUnavailable {
        /// First height the store retains.
        first_available_height: BlockHeight,
    },

    /// Store returned a chain-event variant unsupported by the native protocol.
    #[error("unsupported chain event: {event}")]
    UnsupportedChainEvent {
        /// Unsupported event description.
        event: &'static str,
    },

    /// Block selector variant cannot be resolved by this query implementation.
    #[error("unsupported block selector: {reason}")]
    UnsupportedBlockSelector {
        /// Stable diagnostic reason.
        reason: &'static str,
    },

    /// Typed transaction status cannot be encoded on the native wire protocol.
    #[error("unsupported transaction status: {reason}")]
    UnsupportedTransactionStatus {
        /// Stable diagnostic reason.
        reason: &'static str,
    },

    /// A native domain value has no representation in the wallet protocol.
    #[error("unsupported wallet encoding: {value_kind}")]
    UnsupportedWalletEncoding {
        /// Native value family that cannot be represented.
        value_kind: &'static str,
    },

    /// Raw transaction exceeds the maximum serialized size accepted for broadcast.
    #[error("raw transaction is too large: {actual} bytes exceeds maximum {maximum}")]
    BroadcastTransactionTooLarge {
        /// Serialized length of the submitted transaction.
        actual: usize,
        /// Maximum accepted serialized length.
        maximum: usize,
    },

    /// The served chain view kept changing while the query verified its node
    /// before a broadcast, so it refused before sending the transaction.
    ///
    /// This call submitted nothing, so resending is safe. It travels
    /// as `SERVED_VIEW_CHANGED` with a fixed retry pushback, never as a node
    /// failure.
    #[error(
        "the served chain view changed while the node was verified; the transaction was not sent, retry shortly"
    )]
    ServedViewChanged,

    /// The process is already broadcasting its budget of transaction bytes.
    #[error(
        "broadcast budget exhausted: this server already broadcasts {budget_bytes} bytes of transactions at once; retry with backoff"
    )]
    BroadcastBudgetExhausted {
        /// Transaction bytes the process broadcasts at once.
        budget_bytes: usize,
    },

    /// The composed endpoint does not structurally implement a capability.
    #[error("endpoint capability is unavailable: {capability}")]
    EndpointCapabilityUnavailable {
        /// Exact capability identifier required by the operation.
        capability: &'static str,
    },

    /// A tree state at a height without a stored checkpoint needs a
    /// reconstruction, the query already runs its limit of them, and either
    /// no slot freed within the wait or every waiting place was taken.
    #[error(
        "tree-state reconstruction limit reached: this server already reconstructs {max_concurrent_replays} tree states at once"
    )]
    TreeStateReplayLimitReached {
        /// Most reconstructions the query runs at once.
        max_concurrent_replays: NonZeroU32,
    },

    /// The adapter already serves its limit of open native compact-block
    /// streams: `CompactBlocksInRange` calls and `FollowBlocks` passes.
    #[error(
        "this server already serves {max_streams} compact-block streams; retry after a short delay"
    )]
    CompactBlockStreamLimitReached {
        /// Most streams the adapter serves at once.
        max_streams: NonZeroU32,
    },

    /// A read forwarded to the node found every slot of its kind taken, and
    /// either no slot freed within the wait or every waiting place was taken.
    #[error(
        "forwarded {kind} reads are at their limit of {max_concurrent} at once; retry with backoff"
    )]
    ForwardedReadLimitReached {
        /// The refused kind, as the `kind` metric label names it.
        kind: &'static str,
        /// Most reads of the kind that run at once.
        max_concurrent: u32,
    },

    /// The store locates a mined transaction it keeps no body for, and the
    /// validator that supplies omitted bodies did not return it: a pruned
    /// validator no longer stores it, or the validator has not reached or no
    /// longer holds the block. It never reports an absence.
    #[error(
        "the validator did not return the body of a transaction mined at height {}; a pruned validator may no longer store it",
        .block_height.value()
    )]
    TransactionBodyUnavailable {
        /// Transaction the store locates.
        transaction_id: TransactionId,
        /// Height of the block that mines it.
        block_height: BlockHeight,
    },

    /// Canonical transaction lookup exceeded the caller's deadline.
    #[error("canonical transaction lookup timed out")]
    CanonicalTransactionReadTimedOut,

    /// A canonical location was found, but the node body read exceeded the request deadline.
    #[error("reading the mined transaction body from the node timed out")]
    TransactionBodyReadTimedOut,

    /// A blocking read task failed unexpectedly (panic or runtime shutdown).
    #[error("query read task failed: {reason}")]
    BlockingTaskFailed {
        /// Operator-facing failure reason.
        reason: String,
    },

    /// Typed wallet-projection backend returned a storage failure.
    #[error("wallet projection read failed: {source}")]
    WalletProjectionRead {
        /// Backend-specific source retained without leaking its API contract.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// A canonical read found that storage could not answer.
    ///
    /// [`QueryError::canonical_read`] routes every outcome a request can
    /// cause to its own variant, such as [`QueryError::ArtifactUnavailable`],
    /// so this variant carries only storage failures.
    #[error(transparent)]
    CanonicalStore(StorageReadError),

    /// A wallet projection read found that storage could not answer.
    ///
    /// [`QueryError::wallet_read`] routes every outcome a request can cause
    /// to its own variant, so this variant carries only storage failures.
    #[error(transparent)]
    WalletStore(StorageReadError),

    /// Upstream node operation failed.
    #[error(transparent)]
    Node(#[from] SourceError),
}

impl QueryError {
    /// Converts the outcome of a failed [`CanonicalReader`] read, keeping a
    /// storage failure as [`QueryError::CanonicalStore`].
    #[must_use]
    pub fn canonical_read(error: StorageReadError) -> Self {
        Self::from_storage_read(error, Self::CanonicalStore)
    }

    /// Converts the outcome of a failed [`WalletProjectionReader`] read,
    /// keeping a storage failure as [`QueryError::WalletStore`].
    #[must_use]
    pub fn wallet_read(error: StorageReadError) -> Self {
        Self::from_storage_read(error, Self::WalletStore)
    }

    /// Reports whether this read failed only because the reader it read
    /// through was invalidated, so a reader admitted afresh can answer it.
    pub(crate) const fn invalidates_reader(&self) -> bool {
        matches!(
            self,
            Self::CanonicalStore(StorageReadError::ReaderInvalidated { .. })
                | Self::WalletStore(StorageReadError::ReaderInvalidated { .. })
        )
    }

    /// Returns the epoch this read could not answer at because the reader no
    /// longer serves it, such as after a reorg.
    ///
    /// Repeating the whole read at a newer epoch can answer it. Only a caller
    /// that was not asked for this epoch may do so.
    #[must_use]
    pub fn replaced_epoch(&self) -> Option<ChainEpochId> {
        if let Self::ChainEpochPinUnavailable { chain_epoch_id } = self {
            return Some(*chain_epoch_id);
        }
        self.postgres_pin_lost_to_reorg()
    }

    /// Returns the epoch of a `PostgreSQL` snapshot whose read failed because
    /// a reorg replaced or lowered its pinned tip, which no later snapshot
    /// serves.
    pub(crate) fn postgres_pin_lost_to_reorg(&self) -> Option<ChainEpochId> {
        let zinder_postgres::PostgresStoreError::SnapshotInvalidated { epoch_id, reason } =
            self.postgres_snapshot_invalidation()?
        else {
            return None;
        };
        matches!(
            reason,
            zinder_postgres::PostgresSnapshotInvalidation::TipReplaced { .. }
                | zinder_postgres::PostgresSnapshotInvalidation::TipLowered { .. }
        )
        .then(|| ChainEpochId::new(*epoch_id))
    }

    /// Returns whether this read failed because a `PostgreSQL` snapshot (either
    /// canonical or wallet) was invalidated by a reorg or fork replacement, so
    /// a pinned read must fail immediately instead of waiting for replacement.
    pub(crate) fn is_postgres_pin_lost_to_reorg(&self) -> bool {
        self.postgres_pin_lost_to_reorg().is_some()
            || matches!(
                self.postgres_snapshot_invalidation(),
                Some(zinder_postgres::PostgresStoreError::WalletSnapshotInvalidated { .. })
            )
    }

    /// Returns the `PostgreSQL` store error behind a reader invalidated
    /// because its snapshot no longer matches the store.
    pub(crate) fn postgres_snapshot_invalidation(
        &self,
    ) -> Option<&zinder_postgres::PostgresStoreError> {
        let (Self::CanonicalStore(StorageReadError::ReaderInvalidated { source })
        | Self::WalletStore(StorageReadError::ReaderInvalidated { source })) = self
        else {
            return None;
        };
        // Shared replays retain the original storage error in an Arc.
        let source = if let Some(StorageReadError::ReaderInvalidated {
            source: replay_source,
        }) = source
            .downcast_ref::<Arc<StorageReadError>>()
            .map(Arc::as_ref)
        {
            replay_source
        } else {
            source
        };
        source
            .downcast_ref::<zinder_postgres::PostgresStoreError>()
            .or_else(|| {
                source
                    .downcast_ref::<Arc<zinder_postgres::PostgresStoreError>>()
                    .map(Arc::as_ref)
            })
            .filter(|error| {
                matches!(
                    error,
                    zinder_postgres::PostgresStoreError::SnapshotInvalidated { .. }
                        | zinder_postgres::PostgresStoreError::WalletSnapshotInvalidated { .. }
                )
            })
    }

    fn from_storage_read(
        error: StorageReadError,
        storage_failure: fn(StorageReadError) -> Self,
    ) -> Self {
        match error {
            StorageReadError::ArtifactUnavailable { family, key } => {
                Self::ArtifactUnavailable { family, key }
            }
            StorageReadError::CanonicalHistoryUnavailable {
                first_available_height,
            } => Self::CanonicalHistoryUnavailable {
                first_available_height,
            },
            StorageReadError::ChainEventCursorExpired {
                event_sequence,
                oldest_retained_sequence,
            } => Self::ChainEventCursorExpired {
                event_sequence,
                oldest_retained_sequence,
            },
            StorageReadError::ChainEventCursorInvalid { reason } => {
                Self::ChainEventCursorInvalid { reason }
            }
            StorageReadError::ChainEventStoreReplaced { reason } => {
                Self::ChainEventStoreReplaced { reason }
            }
            StorageReadError::ReadTaskFailed { reason } => Self::BlockingTaskFailed { reason },
            StorageReadError::ArtifactCorrupt { family, reason } => {
                Self::ArtifactCorrupt { family, reason }
            }
            failure @ (StorageReadError::ReaderInvalidated { .. }
            | StorageReadError::Unavailable { .. }
            | StorageReadError::Cancelled
            | StorageReadError::InvalidRequest { .. }
            | StorageReadError::AdmissionRefused { .. }) => storage_failure(failure),
        }
    }
}

impl zinder_proto::BoundaryError for QueryError {
    /// Maps each [`QueryError`] variant to its stable
    /// [`ErrorReason`](zinder_proto::v1::ops::ErrorReason).
    fn error_reason(&self) -> zinder_proto::v1::ops::ErrorReason {
        use zinder_proto::v1::ops::ErrorReason;
        match self {
            Self::InvalidBlockRange { .. } => ErrorReason::InvalidBlockRange,
            Self::BlockRangeTooLarge { .. } => ErrorReason::BlockRangeTooLarge,
            Self::SubtreeRootRangeTooLarge { .. } => ErrorReason::SubtreeRootRangeTooLarge,
            Self::TransparentBalanceAddressCountExceeded { .. } => {
                ErrorReason::TransparentBalanceAddressCountExceeded
            }
            Self::TransparentOutpointCountOutOfRange { .. } => {
                ErrorReason::TransparentOutpointCountOutOfRange
            }
            Self::ChainEventCursorInvalid { .. } => ErrorReason::ChainEventCursorInvalid,
            Self::TransparentHistoryCursorInvalid { .. } => {
                ErrorReason::TransparentHistoryCursorInvalid
            }
            Self::InvalidAddress { .. } => ErrorReason::InvalidAddress,
            Self::UnsupportedShieldedProtocol { .. } => ErrorReason::UnsupportedShieldedProtocol,
            Self::BroadcastTransactionTooLarge { .. } => ErrorReason::BroadcastTransactionTooLarge,
            Self::BroadcastBudgetExhausted { .. } => ErrorReason::BroadcastBudgetExhausted,
            Self::ServedViewChanged => ErrorReason::ServedViewChanged,
            Self::EndpointCapabilityUnavailable { .. } => {
                ErrorReason::EndpointCapabilityUnavailable
            }
            Self::ChainEventCursorExpired { .. } => ErrorReason::ChainEventCursorExpired,
            Self::ChainEventStoreReplaced { .. } => ErrorReason::StoreReplaced,
            Self::FollowCheckpointInvalid { .. } => ErrorReason::FollowCheckpointInvalid,
            Self::ResnapshotRequired { .. } => ErrorReason::ResnapshotRequired,
            Self::ChainEpochPinUnavailable { .. }
            | Self::VisibleTipPinUnavailable { .. }
            | Self::CompactRangeEpochUnavailable { .. } => ErrorReason::ChainEpochPinUnavailable,
            Self::CanonicalHistoryUnavailable { .. } => ErrorReason::CanonicalHistoryUnavailable,
            Self::ArtifactUnavailable { .. } => ErrorReason::ArtifactUnavailable,
            Self::CompactBlockPayloadMalformed { .. } => ErrorReason::CompactBlockPayloadMalformed,
            Self::ArtifactCorrupt { .. } => ErrorReason::ArtifactCorrupt,
            Self::BlockNotInBestChain => ErrorReason::BlockNotInBestChain,
            Self::UnsupportedChainEvent { .. } => ErrorReason::UnsupportedChainEvent,
            Self::UnsupportedBlockSelector { .. } => ErrorReason::UnsupportedBlockSelector,
            Self::UnsupportedTransactionStatus { .. } => ErrorReason::UnsupportedTransactionStatus,
            Self::UnsupportedWalletEncoding { .. } => ErrorReason::UnsupportedWalletEncoding,
            Self::TreeStateReplayLimitReached { .. } => ErrorReason::TreeStateReplayLimitReached,
            Self::HistoryAnchorUnavailable => ErrorReason::HistoryAnchorUnavailable,
            Self::InvalidHistoryProofRequest => ErrorReason::InvalidHistoryProofRequest,
            Self::HistoryProofTooLarge => ErrorReason::HistoryProofTooLarge,
            Self::HistoryProofLimitReached => ErrorReason::HistoryProofLimitReached,
            Self::CompactBlockStreamLimitReached { .. } => {
                ErrorReason::CompactBlockStreamLimitReached
            }
            Self::ForwardedReadLimitReached { .. } => ErrorReason::ForwardedReadLimitReached,
            Self::TransactionBodyUnavailable { .. } | Self::TransactionBodyReadTimedOut => {
                ErrorReason::TransactionBodyUnavailable
            }
            Self::BlockingTaskFailed { .. } => ErrorReason::BlockingTaskFailed,
            Self::Node(source_error) if source_error.is_node_capability_missing() => {
                ErrorReason::NodeCapabilityMissing
            }
            Self::Node(SourceError::NodeRateLimited { .. }) => ErrorReason::NodeRateLimited,
            Self::Node(_) => ErrorReason::NodeUnavailable,
            Self::WalletProjectionRead { .. }
            | Self::CanonicalStore(_)
            | Self::WalletStore(_)
            | Self::CanonicalTransactionReadTimedOut => ErrorReason::StorageUnavailable,
        }
    }
}

pub(crate) fn validate_block_range(
    block_range: BlockHeightRange,
    max_blocks: NonZeroU32,
) -> Result<(), QueryError> {
    if block_range.start > block_range.end {
        return Err(QueryError::InvalidBlockRange {
            start_height: block_range.start,
            end_height: block_range.end,
        });
    }

    let requested = block_range.into_iter().len();
    let maximum = u32_to_usize(max_blocks.get());
    if requested > maximum {
        return Err(QueryError::BlockRangeTooLarge { requested, maximum });
    }

    Ok(())
}

fn validate_subtree_root_range(subtree_root_range: SubtreeRootRange) -> Result<(), QueryError> {
    let requested = subtree_root_range.max_entries.get();
    if requested > MAX_SUBTREE_ROOTS_PER_REQUEST {
        return Err(QueryError::SubtreeRootRangeTooLarge {
            requested,
            maximum: MAX_SUBTREE_ROOTS_PER_REQUEST,
        });
    }
    Ok(())
}

#[allow(
    clippy::cast_possible_truncation,
    reason = "zinder-core rejects targets with pointer widths below 32 bits"
)]
pub(crate) const fn u32_to_usize(count: u32) -> usize {
    count as usize
}

#[cfg(test)]
mod error_reason_tests {
    use zinder_core::MAX_RAW_TRANSACTION_BYTES;
    use zinder_proto::{BoundaryError, v1::ops::ErrorReason};

    use super::*;

    /// One representative of every [`QueryError`] variant.
    ///
    /// The list is exhaustive, so a new variant fails to compile until it is
    /// listed; [`no_query_error_variant_maps_to_unspecified`] then asserts the
    /// new variant carries a real reason.
    #[allow(
        clippy::too_many_lines,
        reason = "One literal per QueryError variant; the length tracks the enum, not branching complexity."
    )]
    fn one_of_each_variant() -> Vec<QueryError> {
        vec![
            QueryError::InvalidBlockRange {
                start_height: BlockHeight::new(2),
                end_height: BlockHeight::new(1),
            },
            QueryError::BlockRangeTooLarge {
                requested: 2,
                maximum: 1,
            },
            QueryError::SubtreeRootRangeTooLarge {
                requested: MAX_SUBTREE_ROOTS_PER_REQUEST.saturating_add(1),
                maximum: MAX_SUBTREE_ROOTS_PER_REQUEST,
            },
            QueryError::TransparentBalanceAddressCountExceeded {
                requested: 257,
                maximum: MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES,
            },
            QueryError::TransparentOutpointCountOutOfRange {
                requested: 0,
                maximum: zinder_core::MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST,
            },
            QueryError::ArtifactUnavailable {
                family: ArtifactFamily::CompactBlock,
                key: ArtifactKey::BlockHeight(BlockHeight::new(1)),
            },
            QueryError::CompactBlockPayloadMalformed {
                height: BlockHeight::new(1),
                reason: "probe".to_owned(),
            },
            QueryError::ArtifactCorrupt {
                family: ArtifactFamily::CompactBlock,
                reason: "probe".to_owned(),
            },
            QueryError::BlockNotInBestChain,
            QueryError::UnsupportedShieldedProtocol {
                protocol: ShieldedProtocol::Sapling,
            },
            QueryError::TransparentHistoryCursorInvalid { reason: "probe" },
            QueryError::InvalidAddress { reason: "probe" },
            QueryError::ChainEventCursorInvalid { reason: "probe" },
            QueryError::FollowCheckpointInvalid { reason: "probe" },
            QueryError::ResnapshotRequired { reason: "probe" },
            QueryError::ChainEventCursorExpired {
                event_sequence: 1,
                oldest_retained_sequence: 2,
            },
            QueryError::ChainEventStoreReplaced { reason: "probe" },
            QueryError::ChainEpochPinUnavailable {
                chain_epoch_id: ChainEpochId::new(1),
            },
            QueryError::CanonicalHistoryUnavailable {
                first_available_height: BlockHeight::new(101),
            },
            QueryError::UnsupportedChainEvent { event: "probe" },
            QueryError::UnsupportedBlockSelector { reason: "probe" },
            QueryError::UnsupportedTransactionStatus { reason: "probe" },
            QueryError::UnsupportedWalletEncoding {
                value_kind: "probe",
            },
            QueryError::BroadcastTransactionTooLarge {
                actual: MAX_RAW_TRANSACTION_BYTES + 1,
                maximum: MAX_RAW_TRANSACTION_BYTES,
            },
            QueryError::BroadcastBudgetExhausted {
                budget_bytes: crate::BROADCAST_BYTE_BUDGET,
            },
            QueryError::ServedViewChanged,
            QueryError::EndpointCapabilityUnavailable {
                capability: "probe",
            },
            QueryError::HistoryAnchorUnavailable,
            QueryError::InvalidHistoryProofRequest,
            QueryError::HistoryProofTooLarge,
            QueryError::HistoryProofLimitReached,
            QueryError::TreeStateReplayLimitReached {
                max_concurrent_replays: NonZeroU32::MIN,
            },
            QueryError::CompactBlockStreamLimitReached {
                max_streams: NonZeroU32::MIN,
            },
            QueryError::ForwardedReadLimitReached {
                kind: "transaction",
                max_concurrent: 24,
            },
            QueryError::CanonicalTransactionReadTimedOut,
            QueryError::TransactionBodyReadTimedOut,
            QueryError::TransactionBodyUnavailable {
                transaction_id: TransactionId::from_bytes([7; 32]),
                block_height: BlockHeight::new(50),
            },
            QueryError::BlockingTaskFailed {
                reason: "probe".to_owned(),
            },
            QueryError::WalletProjectionRead {
                source: Box::new(std::io::Error::other("probe")),
            },
            QueryError::CanonicalStore(StorageReadError::Unavailable {
                source: Box::new(std::io::Error::other("probe")),
            }),
            QueryError::WalletStore(StorageReadError::Unavailable {
                source: Box::new(std::io::Error::other("probe")),
            }),
            QueryError::Node(SourceError::InvalidBlockHashHex {
                reason: "probe".to_owned(),
            }),
        ]
    }

    /// A storage failure keeps the `error_class` of the store that failed.
    ///
    /// Dashboards and alerts that select `canonical_store` or `wallet_store`
    /// keep matching, and an outcome the request caused keeps its own class
    /// from either store.
    #[test]
    fn storage_failures_keep_the_error_class_of_the_store_that_failed() {
        let unavailable = || StorageReadError::Unavailable {
            source: Box::new(std::io::Error::other("probe")),
        };
        let invalidated = || StorageReadError::ReaderInvalidated {
            source: Box::new(std::io::Error::other("probe")),
        };
        for (error, class) in [
            (QueryError::canonical_read(unavailable()), "canonical_store"),
            (QueryError::canonical_read(invalidated()), "canonical_store"),
            (QueryError::wallet_read(unavailable()), "wallet_store"),
            (QueryError::wallet_read(invalidated()), "wallet_store"),
            (
                QueryError::wallet_read(StorageReadError::CanonicalHistoryUnavailable {
                    first_available_height: BlockHeight::new(3),
                }),
                "canonical_history_unavailable",
            ),
            (
                QueryError::canonical_read(StorageReadError::ReadTaskFailed {
                    reason: "probe".to_owned(),
                }),
                "blocking_task_failed",
            ),
        ] {
            assert_eq!(query_error_class(Some(&error)), class, "{error:?}");
            assert_eq!(
                error.error_reason() == ErrorReason::StorageUnavailable,
                matches!(class, "canonical_store" | "wallet_store"),
                "{error:?}"
            );
        }
    }

    #[test]
    fn history_floor_miss_carries_the_first_retained_height_on_the_wire()
    -> Result<(), Box<dyn std::error::Error>> {
        let error = QueryError::canonical_read(StorageReadError::CanonicalHistoryUnavailable {
            first_available_height: BlockHeight::new(101),
        });
        assert!(matches!(
            error,
            QueryError::CanonicalHistoryUnavailable {
                first_available_height
            } if first_available_height == BlockHeight::new(101)
        ));
        let status = crate::status_from_query_error(&error);
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            zinder_proto::wire::canonical_history_first_available_height(&status)?,
            Some(BlockHeight::new(101))
        );
        Ok(())
    }

    #[test]
    fn tree_state_replay_refusal_is_resource_exhausted_on_the_wire() {
        let status = crate::status_from_query_error(&QueryError::TreeStateReplayLimitReached {
            max_concurrent_replays: NonZeroU32::MIN,
        });
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert_eq!(
            tonic_types::StatusExt::get_details_error_info(&status)
                .map(|error_info| error_info.reason),
            Some("TREE_STATE_REPLAY_LIMIT_REACHED".to_owned())
        );
    }

    #[test]
    fn compact_block_stream_refusal_is_resource_exhausted_on_the_wire() {
        let status = crate::status_from_query_error(&QueryError::CompactBlockStreamLimitReached {
            max_streams: NonZeroU32::MIN,
        });
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert_eq!(
            tonic_types::StatusExt::get_details_error_info(&status)
                .map(|error_info| error_info.reason),
            Some("COMPACT_BLOCK_STREAM_LIMIT_REACHED".to_owned())
        );
    }

    #[test]
    fn forwarded_read_refusal_is_resource_exhausted_on_the_wire() {
        let status = crate::status_from_query_error(&QueryError::ForwardedReadLimitReached {
            kind: "transaction",
            max_concurrent: 24,
        });
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert_eq!(
            tonic_types::StatusExt::get_details_error_info(&status)
                .map(|error_info| error_info.reason),
            Some("FORWARDED_READ_LIMIT_REACHED".to_owned())
        );
    }

    #[test]
    fn broadcast_budget_refusal_is_unavailable_on_the_wire() {
        let status = crate::status_from_query_error(&QueryError::BroadcastBudgetExhausted {
            budget_bytes: crate::BROADCAST_BYTE_BUDGET,
        });
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            tonic_types::StatusExt::get_details_error_info(&status)
                .map(|error_info| error_info.reason),
            Some("BROADCAST_BUDGET_EXHAUSTED".to_owned())
        );
    }

    #[test]
    fn no_query_error_variant_maps_to_unspecified() {
        for error in one_of_each_variant() {
            assert_ne!(
                error.error_reason(),
                ErrorReason::Unspecified,
                "QueryError variant {error:?} mapped to ERROR_REASON_UNSPECIFIED"
            );
        }
    }

    #[test]
    fn permanent_historical_node_refusals_map_to_node_capability_missing() {
        for source_error in [
            SourceError::HistoricalTreeStateUnavailable {
                height: BlockHeight::new(1_000_000),
                reason: "probe".to_owned(),
            },
            SourceError::HistoricalBlockBodyUnavailable {
                height: BlockHeight::new(1_000_000),
                reason: "probe".to_owned(),
            },
            SourceError::HistoricalSubtreeRootsUnavailable {
                protocol: ShieldedProtocol::Sapling,
                start_index: zinder_core::SubtreeRootIndex::new(0),
                reason: "probe".to_owned(),
            },
            SourceError::TransparentAddressUnreadableByNode {
                reason: "parse error: invalid Bech32 encoding".to_owned(),
            },
        ] {
            let error = QueryError::Node(source_error);
            assert_eq!(error.error_reason(), ErrorReason::NodeCapabilityMissing);
            assert_eq!(
                crate::status_from_query_error(&error).code(),
                tonic::Code::FailedPrecondition
            );
        }

        let transient = QueryError::Node(SourceError::BlockUnavailable {
            height: BlockHeight::new(1),
            reason: "probe".to_owned(),
        });
        assert_eq!(transient.error_reason(), ErrorReason::NodeUnavailable);
    }

    #[test]
    fn node_rate_limited_maps_to_retryable_unavailable_with_its_own_reason() -> eyre::Result<()> {
        let error = QueryError::Node(SourceError::NodeRateLimited {
            operation: "getrawtransaction",
        });
        assert_eq!(error.error_reason(), ErrorReason::NodeRateLimited);
        let status = crate::status_from_query_error(&error);
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            tonic_types::StatusExt::get_details_error_info(&status)
                .map(|error_info| error_info.reason),
            Some("NODE_RATE_LIMITED".to_owned())
        );
        let delay_ms = status
            .metadata()
            .get("grpc-retry-pushback-ms")
            .ok_or_else(|| eyre::eyre!("missing retry pushback"))?
            .to_str()?
            .parse::<i32>()?;
        assert!((500..=1500).contains(&delay_ms));
        Ok(())
    }

    #[test]
    fn served_view_change_is_its_own_unavailable_reason_with_a_fixed_pushback() -> eyre::Result<()>
    {
        let error = QueryError::ServedViewChanged;
        assert_eq!(error.error_reason(), ErrorReason::ServedViewChanged);
        assert_eq!(query_error_class(Some(&error)), "served_view_changed");
        let status = crate::status_from_query_error(&error);
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            tonic_types::StatusExt::get_details_error_info(&status)
                .map(|error_info| error_info.reason),
            Some("SERVED_VIEW_CHANGED".to_owned())
        );
        let pushback = status.metadata().get_all("grpc-retry-pushback-ms");
        assert_eq!(
            pushback
                .iter()
                .map(|value| value.to_str().map(str::to_owned))
                .collect::<Result<Vec<_>, _>>()?,
            ["250"]
        );
        Ok(())
    }
}

#[cfg(test)]
mod tree_state_payload_tests {
    use serde_json::{Map, Value, json};
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, BlockHeight, ChainEpoch, ChainEpochId, ChainTipMetadata,
        Network, UnixTimestampMillis,
    };

    use super::{TreeState, TreeStateFrontiers};

    /// The payload encoding `WalletServingQuery` produced before frontiers
    /// reached the adapters as typed bytes.
    fn reference_payload(pools: [(&'static str, Option<&[u8]>); 3]) -> Vec<u8> {
        let mut payload = Map::new();
        for (name, bytes) in pools {
            if let Some(bytes) = bytes {
                payload.insert(
                    name.to_owned(),
                    json!({ "commitments": { "finalState": hex::encode(bytes) } }),
                );
            }
        }
        serde_json::to_vec(&Value::Object(payload)).unwrap_or_default()
    }

    fn tree_state(frontiers: TreeStateFrontiers) -> TreeState {
        TreeState {
            chain_epoch: ChainEpoch {
                id: ChainEpochId::new(1),
                network: Network::ZcashRegtest,
                visible_tip_height: BlockHeight::new(1),
                visible_tip_hash: BlockHash::from_bytes([1; 32]),
                settled_tip_height: BlockHeight::new(1),
                settled_tip_hash: BlockHash::from_bytes([1; 32]),
                artifact_schema_version: ArtifactSchemaVersion::new(20),
                tip_metadata: ChainTipMetadata::new(0, 0, 0),
                created_at: UnixTimestampMillis::new(0),
            },
            height: BlockHeight::new(1),
            block_hash: BlockHash::from_bytes([2; 32]),
            block_time_seconds: 1_774_668_401,
            frontiers,
        }
    }

    #[test]
    fn encode_json_payload_is_byte_identical_to_the_previous_encoding_for_every_pool_subset()
    -> Result<(), super::QueryError> {
        let sapling = vec![0x01, 0xaa, 0x00];
        let orchard = vec![0xbb];
        let ironwood = vec![0xcc, 0xdd];

        for subset in 0_u8..8 {
            let pick = |bit: u8, bytes: &[u8]| (subset & bit != 0).then(|| bytes.to_vec());
            let frontiers = TreeStateFrontiers {
                sapling_final_state: pick(1, &sapling),
                orchard_final_state: pick(2, &orchard),
                ironwood_final_state: pick(4, &ironwood),
            };
            let expected = reference_payload([
                ("sapling", frontiers.sapling_final_state.as_deref()),
                ("orchard", frontiers.orchard_final_state.as_deref()),
                ("ironwood", frontiers.ironwood_final_state.as_deref()),
            ]);

            assert_eq!(
                tree_state(frontiers).encode_json_payload()?,
                expected,
                "pool subset {subset:#05b}"
            );
        }
        Ok(())
    }

    /// The wire bytes the base revision emits for three active pools.
    ///
    /// Pools appear in ascending name order (`ironwood`, `orchard`,
    /// `sapling`) with no whitespace. Enabling `serde_json/preserve_order`
    /// would reorder them to match insertion order, so the literal pins the
    /// order independently of the production serializer.
    const THREE_POOL_PAYLOAD: &[u8] = concat!(
        r#"{"ironwood":{"commitments":{"finalState":"cc"}},"#,
        r#""orchard":{"commitments":{"finalState":"bb"}},"#,
        r#""sapling":{"commitments":{"finalState":"aa"}}}"#,
    )
    .as_bytes();

    #[test]
    fn encode_json_payload_writes_three_pools_in_the_literal_wire_order()
    -> Result<(), super::QueryError> {
        let all = tree_state(TreeStateFrontiers {
            sapling_final_state: Some(vec![0xaa]),
            orchard_final_state: Some(vec![0xbb]),
            ironwood_final_state: Some(vec![0xcc]),
        });
        assert_eq!(all.encode_json_payload()?, THREE_POOL_PAYLOAD);

        let orchard_and_sapling = tree_state(TreeStateFrontiers {
            sapling_final_state: Some(vec![0xaa]),
            orchard_final_state: Some(vec![0xbb]),
            ironwood_final_state: None,
        });
        assert_eq!(
            orchard_and_sapling.encode_json_payload()?,
            concat!(
                r#"{"orchard":{"commitments":{"finalState":"bb"}},"#,
                r#""sapling":{"commitments":{"finalState":"aa"}}}"#,
            )
            .as_bytes()
        );
        Ok(())
    }

    #[test]
    fn encode_json_payload_writes_an_empty_object_for_no_active_pool()
    -> Result<(), super::QueryError> {
        let empty = tree_state(TreeStateFrontiers::default());
        assert_eq!(empty.encode_json_payload()?, b"{}");
        Ok(())
    }

    #[test]
    fn encode_json_payload_writes_the_documented_shape_for_all_pools()
    -> Result<(), super::QueryError> {
        let all = tree_state(TreeStateFrontiers {
            sapling_final_state: Some(vec![0xaa]),
            orchard_final_state: Some(vec![0xbb]),
            ironwood_final_state: Some(vec![0xcc]),
        });
        let payload: Value =
            serde_json::from_slice(&all.encode_json_payload()?).map_err(|source| {
                super::QueryError::ArtifactCorrupt {
                    family: super::ArtifactFamily::TreeState,
                    reason: source.to_string(),
                }
            })?;
        assert_eq!(
            payload,
            json!({
                "sapling": { "commitments": { "finalState": "aa" } },
                "orchard": { "commitments": { "finalState": "bb" } },
                "ironwood": { "commitments": { "finalState": "cc" } }
            })
        );
        Ok(())
    }
}
