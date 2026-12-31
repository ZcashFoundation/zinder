//! gRPC implementation for the vendored lightwalletd protocol.

pub(crate) mod light_wallet;

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, HashSet, binary_heap::PeekMut},
    future::Future,
    mem::size_of,
    num::{NonZeroU16, NonZeroU32, NonZeroUsize},
    pin::Pin,
    time::{Duration, Instant},
};

use lru::LruCache;

use prost::Message as _;
use thiserror::Error;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant as TokioInstant, timeout_at};
use tokio_stream as stream;
use tokio_stream::StreamExt as _;
use tonic::{Request, Response, Status, codec::CompressionEncoding};
use tonic_types::{ErrorDetails, StatusExt as _};
use zinder_core::wire::WireDecodeError;
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, BlockSelector, BroadcastAccepted, BroadcastDuplicate,
    BroadcastInvalidEncoding, BroadcastQueued, BroadcastRejected, BroadcastUnknown,
    CanonicalHistoryBounds, ChainEpoch, ChainEpochId, CompactBlock, CompactTransaction,
    MAX_SUBTREE_ROOTS_PER_REQUEST, MinedTransaction, Network, NetworkUpgradeActivations,
    RawTransactionBytes, ShieldedProtocol, SubtreeRootIndex, SubtreeRootRange,
    TransactionBroadcastOutcome, TransactionId, TransactionLocation,
    TransparentAddressTxIndexArtifact, TransparentLockHash, TransparentUnspentOutput, TxStatus,
    VisibleTipPin,
    wire::{
        decode_internal_block_hash, decode_internal_transaction_id, decode_rpc_block_hash_bytes,
        encode_bip70_chain_name, encode_rpc_block_hash_bytes, encode_rpc_transaction_id_hex,
        has_post_quantum_lookup_prefix,
    },
};
use zinder_proto::{
    compat::lightwalletd::{self, EncodedBlock, compact_tx_streamer_server},
    wire::{LightwalletdAddressUtxoError, lightwalletd_address_utxo_message},
};
use zinder_query::{
    ArtifactKey, ChainEpochHold, CompactBlockRangeRead, EncodedCompactBlockRangeRead,
    MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES, PendingTransaction, QueryError,
    ServedNetworkUpgrades, StorageReadError, SubtreeRoots, TRANSPARENT_UNSPENT_OUTPUT_PAGE_SIZE,
    TransactionStatus, TransactionsInOrder, TransparentAddressTxIdsInRangeRequest,
    TransparentAddressUnspentOutputs, TransparentAddressesUnspentOutputsBatchRequest,
    WalletQueryApi, WalletServingQuery, parse_transparent_lock, parse_transparent_lookup,
    status_from_query_error,
};
use zinder_runtime::{
    CanonicalWriterStatusClient, Readiness, RepeatedFieldGuard, ResponseCompression, RetryPushback,
};
use zinder_source::{NodeCapability, SourceError, TransparentReceiver, parse_transparent_receiver};
use zinder_store::{
    ArtifactFamily, CompactBlockSpliceSelection, EncodedCompactBlockRangeRequest, HeightOrder,
    MempoolEvent, RawBlobRetention,
};

use crate::block_methods::{
    BlockMethods, ChunkRead, ChunkReadFailure, ChunkReadOutcome, ChunkView, CompactBlockReads,
    EncodedChunkReadOutcome, LineageDisposition, RequestedBlock, SettledCacheLineage, TipCapture,
    UnaryCompactBlock, requested_block,
};
use crate::block_range::chunk_through_tip;
use crate::compact_block_messages::CompactBlockShape;
use crate::mempool::{
    MempoolExclusions, MempoolSnapshotPage, MempoolSurfaceError, MempoolTransactionLookup,
    SharedMempoolSurface, SharedTipChangeWatcher, TipChangeWatcherError,
};
use crate::node_tip_witness::NodeTipWitness;
use crate::ping::LightwalletdPing;
use crate::recapture::{captured_read_status, mark_replaced_epoch};
use crate::request_limits::COMPACT_TX_STREAMER_FIELD_LIMITS;
use crate::runtime::UnaryResponseDeadline;
use crate::stale_tip::StaleTipLimit;
use crate::tip_wait::TipWait;

/// A server-streaming response of the `CompactTxStreamer` adapters.
pub(crate) type GrpcStream<T> =
    Pin<Box<dyn tonic::codegen::tokio_stream::Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Default number of subtree roots one native read returns while `GetSubtreeRoots` streams.
pub const DEFAULT_MAX_LIGHTWALLETD_SUBTREE_ROOTS: NonZeroU32 = NonZeroU32::MIN.saturating_add(999);
/// Default maximum transparent UTXOs in one compatibility response.
pub const DEFAULT_MAX_LIGHTWALLETD_ADDRESS_UTXOS: NonZeroU32 =
    NonZeroU32::MIN.saturating_add(99_999);
/// Maximum encoded reply-list size for unary UTXO replies and bounded pages.
const ADDRESS_UTXO_RESPONSE_MAX_BYTES: usize = 16 * 1024 * 1024;
/// Native per-request subtree-root cap expressed as a `NonZeroU32`.
const MAX_SUBTREE_ROOT_PAGE_SIZE: NonZeroU32 =
    NonZeroU32::MIN.saturating_add(MAX_SUBTREE_ROOTS_PER_REQUEST - 1);
/// Page size used to drain the native mempool snapshot for lightwalletd.
const LIGHTWALLETD_MEMPOOL_SNAPSHOT_PAGE_SIZE: u32 = 1024;
/// Time a `GetTransaction` canonical miss may wait for the live mempool.
const MEMPOOL_TRANSACTION_TIMEOUT: Duration = Duration::from_secs(8);
/// Transactions a `GetTaddressTransactions` or `GetTaddressTxids` response
/// reads ahead of its client.
const TRANSPARENT_HISTORY_STREAM_CHANNEL_CAPACITY: usize = 8;
/// Subtree roots a `GetSubtreeRoots` response reads ahead of its client.
const SUBTREE_ROOT_STREAM_CHANNEL_CAPACITY: usize = 64;
/// Rows a `GetAddressUtxosStream` response merges ahead of its client.
const ADDRESS_UTXO_STREAM_CHANNEL_CAPACITY: usize = 64;
// The transaction byte limit is the consensus block byte limit. Each output
// consumes at least eight value bytes and one script length byte of that block.
const MAX_TRANSPARENT_OUTPUTS_PER_BLOCK: usize = zinder_core::MAX_RAW_TRANSACTION_BYTES / 9;
// A zero-limit stream keeps at most one storage page per address. Its fixed
// page sizes sum to at most this budget, with a floor of one row per address.
const ADDRESS_UTXO_STORAGE_PAGE_BUDGET: usize = 8 * 1_024;
/// Fewest outputs the first page of one address's UTXO stream reads.
const ADDRESS_UTXO_MIN_FIRST_PAGE_SIZE: NonZeroU16 = NonZeroU16::MIN.saturating_add(15);
/// Most first storage reads one UTXO request runs at once.
///
/// A request reads the first output of each distinct address before it sends
/// a row. Running these reads together makes a request wait for about one
/// read per this many addresses instead of one per address, and the bound
/// keeps one request from taking more than this many blocking-pool threads.
const ADDRESS_UTXO_FIRST_READ_CONCURRENCY: usize = 16;
/// Most distinct transactions one `GetMempoolStream` sends between tip changes.
///
/// The stream remembers each id it sent so it can skip repeats, and that set
/// only resets when the stream closes on a tip change. The bound keeps a
/// stalled tip from growing it without limit; it is far above what a Zcash
/// mempool turns over in one block interval.
const MAX_MEMPOOL_STREAM_TRANSACTIONS: usize = 100_000;
/// Outbound `RawTransaction` messages one `GetMempoolStream` task buffers ahead
/// of its gRPC transport before backpressuring its upstream subscription.
const MEMPOOL_STREAM_CHANNEL_CAPACITY: usize = 16;
/// Entries a mempool snapshot walk buffers ahead of its consumer before
/// backpressuring the next snapshot page read.
const MEMPOOL_SNAPSHOT_ENTRY_CHANNEL_CAPACITY: usize = 16;

const MAX_TRANSACTION_RECOVERY_WAIT: Duration = Duration::from_secs(3);

/// Response bounds for [`LightwalletdGrpcAdapter`].
///
/// These bounds limit response materialization. They do not control advertised
/// compatibility support, which is derived only by
/// [`LightwalletdGrpcAdapter::from_admitted_compatibility_query`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LightwalletdResponseLimits {
    /// Roots one native read returns while `GetSubtreeRoots` streams, clamped to
    /// [`MAX_SUBTREE_ROOTS_PER_REQUEST`].
    ///
    /// It bounds memory per read, not the response: `GetSubtreeRoots` pages
    /// through every requested root, and `maxEntries = 0` means every
    /// remaining root, as in upstream lightwalletd.
    pub max_subtree_roots: NonZeroU32,
    /// Most UTXOs one unary `GetAddressUtxos` reply or height-complete page
    /// returns. In wallet serving, `GetAddressUtxosStream` with zero
    /// `maxEntries` streams the complete set without this cap.
    ///
    /// With a positive `maxEntries`, a page omits a subsequent height that
    /// would exceed the bound. If the first height or an unpaginated unary
    /// reply exceeds the bound, the call fails with `RESOURCE_EXHAUSTED`.
    /// The bound also applies to complete forwarded streams.
    pub max_address_utxos: NonZeroU32,
}

impl Default for LightwalletdResponseLimits {
    fn default() -> Self {
        Self {
            max_subtree_roots: DEFAULT_MAX_LIGHTWALLETD_SUBTREE_ROOTS,
            max_address_utxos: DEFAULT_MAX_LIGHTWALLETD_ADDRESS_UTXOS,
        }
    }
}

/// Structural failure while composing the compatibility transparent-address claim.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum LightwalletdAdmissionError {
    /// The admitted query has neither retained transaction bytes nor a verified node byte source.
    #[error(
        "lightwalletd wallet compatibility requires retained transaction bytes or a verified node byte source; admitted retention is {retention}"
    )]
    TransactionRetentionUnavailable {
        /// Retention authenticated by the admitted canonical serving pair.
        retention: RawBlobRetention,
    },
}

/// gRPC adapter from [`WalletQueryApi`] to lightwalletd `CompactTxStreamer`.
#[derive(Clone)]
pub struct LightwalletdGrpcAdapter<QueryApi> {
    query_api: QueryApi,
    response_limits: LightwalletdResponseLimits,
    /// One permit for each long address list kept outside the response slots.
    address_list_slots: Arc<Semaphore>,
    block_methods: BlockMethods,
    subtree_roots_cache: SubtreeRootsCache,
    settled_transactions: SettledTransactionCache,
    // Set only by admission of a local wallet projection and its raw transaction source.
    wallet_address_index: bool,
    mempool_surface: Option<SharedMempoolSurface>,
    tip_change_watcher: Option<SharedTipChangeWatcher>,
    donation_address: Option<Arc<str>>,
    ping: LightwalletdPing,
    response_compression: ResponseCompression,
    canonical_writer_status: Option<CanonicalWriterStatusClient>,
}

impl<QueryApi> LightwalletdGrpcAdapter<QueryApi> {
    /// Admits an unspent-output request before it decodes its addresses.
    fn admit_utxo_request(
        &self,
        request: lightwalletd::GetAddressUtxosArg,
    ) -> Result<AdmittedUtxoRequest, Status> {
        let decoding =
            AddressListDecoding::admit(&self.address_list_slots, request.addresses.len())?;
        Ok(AdmittedUtxoRequest {
            request,
            decoding,
            list_slots: Arc::clone(&self.address_list_slots),
        })
    }
}

impl<QueryApi: std::fmt::Debug> std::fmt::Debug for LightwalletdGrpcAdapter<QueryApi> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LightwalletdGrpcAdapter")
            .field("query_api", &self.query_api)
            .field("response_limits", &self.response_limits)
            .field("block_methods", &self.block_methods)
            .field("wallet_address_index", &self.wallet_address_index)
            .field("mempool_surface", &self.mempool_surface.is_some())
            .field("tip_change_watcher", &self.tip_change_watcher.is_some())
            .field("ping_enabled", &self.ping.is_enabled())
            .field("response_compression", &self.response_compression)
            .field(
                "has_canonical_writer_status",
                &self.canonical_writer_status.is_some(),
            )
            .finish_non_exhaustive()
    }
}

impl<QueryApi> LightwalletdGrpcAdapter<QueryApi> {
    /// Creates a lightwalletd-compatible gRPC adapter.
    ///
    /// `GetLightdInfo` derives `consensusBranchId`, `upgradeName`,
    /// `upgradeHeight`, and `saplingActivationHeight` from
    /// [`WalletQueryApi::network_upgrade_activations`] on each request.
    ///
    /// The returned adapter does not advertise mempool surfaces. Pair the
    /// adapter with [`LightwalletdGrpcAdapter::with_mempool_surface`] to
    /// expose `GetMempoolStream` and `GetMempoolTx`; without one, both
    /// methods return `Status::unavailable`.
    #[must_use]
    pub fn new(query_api: QueryApi) -> Self {
        Self::with_response_limits(query_api, LightwalletdResponseLimits::default())
    }

    /// Creates a lightwalletd-compatible gRPC adapter with explicit response limits.
    ///
    /// The generic adapter does not advertise transparent-address support
    /// and refuses post-quantum addresses.
    ///
    /// Production compatibility composition must use
    /// [`LightwalletdGrpcAdapter::from_admitted_compatibility_query`].
    #[must_use]
    pub fn with_response_limits(
        query_api: QueryApi,
        response_limits: LightwalletdResponseLimits,
    ) -> Self {
        Self {
            query_api,
            response_limits,
            address_list_slots: Arc::new(Semaphore::new(MAX_LONG_ADDRESS_LISTS)),
            block_methods: BlockMethods::default(),
            subtree_roots_cache: SubtreeRootsCache::default(),
            settled_transactions: SettledTransactionCache::default(),
            wallet_address_index: false,
            mempool_surface: None,
            tip_change_watcher: None,
            donation_address: None,
            ping: LightwalletdPing::default(),
            response_compression: ResponseCompression::DISABLED,
            canonical_writer_status: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_unix_clock(
        mut self,
        unix_clock: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> Self {
        self.block_methods = self.block_methods.with_unix_clock(unix_clock);
        self
    }

    /// Limits how many `GetBlockRange` and `GetBlockRangeNullifiers` streams
    /// this adapter and its clones serve at once.
    ///
    /// A request past the limit waits for a slot before any read, and fails
    /// with `UNAVAILABLE` when none returns in time. The default is
    /// [`crate::DEFAULT_MAX_CONCURRENT_BLOCK_RANGE_STREAMS`].
    #[must_use]
    pub fn with_max_concurrent_block_range_streams(mut self, max_streams: NonZeroU32) -> Self {
        self.block_methods = self
            .block_methods
            .with_max_concurrent_block_range_streams(max_streams);
        self
    }

    /// Sets how long a block-range request past the limit waits for a slot
    /// before it fails with `UNAVAILABLE`. The default is
    /// [`crate::DEFAULT_BLOCK_RANGE_ADMISSION_WAIT`].
    #[must_use]
    pub fn with_block_range_admission_wait(mut self, max_wait: Duration) -> Self {
        self.block_methods = self.block_methods.with_block_range_admission_wait(max_wait);
        self
    }

    /// Overrides the detected container memory budget used to size local
    /// encoded block-range reader permits (`None` selects the unconstrained
    /// default pool; values in `1..=8 GiB` select the constrained pool).
    #[doc(hidden)]
    #[must_use]
    pub fn with_local_range_memory_budget(mut self, budget_bytes: Option<u64>) -> Self {
        self.block_methods = self
            .block_methods
            .with_local_range_memory_budget(budget_bytes);
        self
    }

    /// Sets how old the served tip may be before `GetLatestBlock` and
    /// `GetLightdInfo` fail with `UNAVAILABLE`.
    ///
    /// The adapter defaults to [`StaleTipLimit::DISABLED`]; the
    /// `zinder-lightwalletd` binary sets the configured limit.
    #[must_use]
    pub const fn with_stale_tip_limit(mut self, stale_tip_limit: StaleTipLimit) -> Self {
        self.block_methods.stale_tip_limit = stale_tip_limit;
        self
    }

    /// Sets the witness whose report of the writer's node decides whether an
    /// old served tip is the chain tip or a stale one.
    ///
    /// Without one, no tip is vouched for, so the stale-tip limit refuses
    /// every tip older than the limit.
    #[must_use]
    pub fn with_node_tip_witness(mut self, node_tip_witness: NodeTipWitness) -> Self {
        self.block_methods = self.block_methods.with_node_tip_witness(node_tip_witness);
        self
    }

    /// Sets the readiness this adapter's listener admits traffic by.
    ///
    /// While its cause reports a canonical writer held at a network upgrade
    /// this build cannot decode, `GetLightdInfo` answers with the served tip
    /// below the undecodable block and an `estimatedHeight` of at least that
    /// block, instead of refusing the served tip as stale.
    #[must_use]
    pub fn with_serving_readiness(mut self, serving_readiness: Readiness) -> Self {
        self.block_methods = self.block_methods.with_serving_readiness(serving_readiness);
        self
    }

    /// Lets a block read that names a height just past the visible tip wait
    /// briefly for that height instead of failing at once.
    ///
    /// Applies to `GetBlock`, `GetBlockNullifiers`, `GetBlockRange`,
    /// `GetBlockRangeNullifiers`, the encoded range methods, and, where this
    /// adapter serves it, `GetTreeState`, when they select by height. In
    /// light-wallet serving, it also bounds the wait when forwarded UTXO and
    /// transparent balance reads observe a node tip ahead of the served tip.
    /// It also bounds the wait for a newer writer epoch in `GetTransaction`, and
    /// the wait for a newer served epoch after a reorg replaces a read's tip.
    /// The adapter defaults to [`TipWait::disabled`]; the
    /// `zinder-lightwalletd` binary sets the configured wait.
    #[must_use]
    pub fn with_tip_wait(mut self, tip_wait: TipWait) -> Self {
        self.block_methods = self.block_methods.with_tip_wait(tip_wait);
        self
    }

    /// Wires a mempool read surface into the adapter.
    #[must_use]
    pub fn with_mempool_surface(mut self, mempool_surface: SharedMempoolSurface) -> Self {
        self.mempool_surface = Some(mempool_surface);
        self
    }

    /// Wires a tip-change watcher into the adapter so `GetMempoolStream`
    /// closes cleanly on each best-chain tip change, preserving the
    /// lightwalletd Go server's de-facto contract.
    #[must_use]
    pub fn with_tip_change_watcher(mut self, watcher: SharedTipChangeWatcher) -> Self {
        self.tip_change_watcher = Some(watcher);
        self
    }

    pub(crate) fn with_donation_address(mut self, address: Option<&str>) -> Self {
        self.donation_address = address.map(Arc::from);
        self
    }

    /// Sets how this adapter answers `Ping`. The default refuses it with
    /// `FAILED_PRECONDITION`, as lightwalletd does without
    /// `--ping-very-insecure`.
    #[must_use]
    pub fn with_ping(mut self, ping: LightwalletdPing) -> Self {
        self.ping = ping;
        self
    }

    /// Lets this adapter's server send `response_compression`'s encodings to
    /// clients that accept them.
    ///
    /// The default, [`ResponseCompression::DISABLED`], sends every response
    /// uncompressed, so `GetBlockRange` keeps its direct encoded body when a
    /// client advertises `gzip` or `zstd`. Compression costs server CPU on
    /// every response message.
    #[must_use]
    pub const fn with_response_compression(
        mut self,
        response_compression: ResponseCompression,
    ) -> Self {
        self.response_compression = response_compression;
        self
    }

    /// Sets the canonical writer status client used to select default
    /// post-quantum history ends and verify selected end blocks against the
    /// live canonical writer instead of a potentially lagging wallet pair.
    #[must_use]
    pub fn with_canonical_writer_status(
        mut self,
        canonical_writer_status: CanonicalWriterStatusClient,
    ) -> Self {
        self.canonical_writer_status = Some(canonical_writer_status);
        self
    }

    fn into_field_guarded_server(
        self,
    ) -> RepeatedFieldGuard<compact_tx_streamer_server::CompactTxStreamerServer<Self>>
    where
        Self: compact_tx_streamer_server::CompactTxStreamer,
    {
        let response_compression = self.response_compression;
        let server = response_compression.encodings().fold(
            compact_tx_streamer_server::CompactTxStreamerServer::new(self)
                .accept_compressed(CompressionEncoding::Gzip)
                .accept_compressed(CompressionEncoding::Zstd)
                .max_decoding_message_size(zinder_runtime::MAX_DECODING_MESSAGE_BYTES),
            compact_tx_streamer_server::CompactTxStreamerServer::send_compressed,
        );
        RepeatedFieldGuard::new(server, COMPACT_TX_STREAMER_FIELD_LIMITS).with_request_compression()
    }
}

impl<QueryApi> LightwalletdGrpcAdapter<QueryApi>
where
    QueryApi: WalletQueryApi + Clone + Send + Sync + 'static,
{
    /// Wraps this adapter in the generated tonic server type, behind the
    /// pre-decode bounds of [`COMPACT_TX_STREAMER_FIELD_LIMITS`].
    #[must_use]
    pub fn into_server(
        self,
    ) -> RepeatedFieldGuard<compact_tx_streamer_server::CompactTxStreamerServer<Self>> {
        self.into_field_guarded_server()
    }
}

impl<Broadcaster> LightwalletdGrpcAdapter<WalletServingQuery<Broadcaster>>
where
    Broadcaster: zinder_source::TransactionBroadcaster + Clone,
{
    /// Creates a compatibility adapter from an admitted canonical and wallet
    /// serving pair with retained transaction bytes or a verified node byte source.
    ///
    /// The resulting `taddrSupport` claim is fixed for this process.
    /// `pqTransparentSupport` follows
    /// [`WalletQueryApi::served_network_upgrades`] on each request.
    /// The runtime readiness gate handles serving-pair lag and node outages.
    pub fn from_admitted_compatibility_query(
        query_api: WalletServingQuery<Broadcaster>,
    ) -> Result<Self, LightwalletdAdmissionError> {
        let raw_blob_retention = query_api.admitted_raw_blob_retention();
        if !raw_blob_retention.retains_transaction_blobs()
            && !query_api.has_verified_cold_tx_source()
        {
            return Err(
                LightwalletdAdmissionError::TransactionRetentionUnavailable {
                    retention: raw_blob_retention,
                },
            );
        }
        Ok(Self {
            wallet_address_index: true,
            ..Self::new(query_api)
        })
    }
}

impl<QueryApi: Sync> LightwalletdGrpcAdapter<QueryApi> {
    /// Answers a `GetTransaction` whose canonical read missed from the live
    /// mempool, as lightwalletd does through Zebra's `getrawtransaction`.
    ///
    /// A pending transaction is returned at height 0, the protocol's
    /// "in the mempool" sentinel. A deployment without a mempool surface keeps
    /// `canonical_miss`, and so does a mempool miss after a canonical read
    /// that searched the chain of the same epoch. On a miss from a newer
    /// writer epoch, try to read the transaction after the reader catches up.
    /// A remaining cross-epoch miss is retryable. A mempool failure is
    /// returned instead of `canonical_miss`, because the transaction may be
    /// pending.
    async fn pending_transaction<Recovery>(
        &self,
        transaction_id: TransactionId,
        canonical_miss: CanonicalTransactionMiss,
        deadline: TokioInstant,
        recover: impl FnOnce(ChainEpochId) -> Recovery,
    ) -> Result<lightwalletd::RawTransaction, Status>
    where
        Recovery: Future<Output = Result<Option<CanonicalTransactionRead>, Status>>,
    {
        let Some(mempool_surface) = self.mempool_surface.as_ref() else {
            return Err(canonical_miss.into_status());
        };
        let lookup = timeout_at(
            (TokioInstant::now() + MEMPOOL_TRANSACTION_TIMEOUT).min(deadline),
            mempool_surface.mempool_transaction(transaction_id),
        )
        .await
        .map_err(|_| {
            RetryPushback::Backoff.apply(Status::unavailable(
                "live mempool transaction lookup timed out",
            ))
        })?
        .map_err(status_from_mempool_surface_error)?;
        let writer_epoch = match lookup {
            MempoolTransactionLookup::Pending(entry) => return Ok(mempool_raw_transaction(&entry)),
            MempoolTransactionLookup::Absent { chain_epoch_id } => chain_epoch_id,
        };
        let mut miss = canonical_miss;
        if matches!(miss, CanonicalTransactionMiss::NotInChain { at_epoch_id } if writer_epoch > at_epoch_id)
            && let Some(reread) = recover(writer_epoch).await?
        {
            miss = match reread {
                CanonicalTransactionRead::Found(transaction) => return Ok(transaction),
                CanonicalTransactionRead::Missing(miss) => miss,
            };
        }
        Err(miss.after_mempool_miss(writer_epoch))
    }

    async fn recover_transaction<Reads: CompactBlockReads, Reread>(
        &self,
        reads: &Reads,
        writer_epoch: ChainEpochId,
        request_deadline: TokioInstant,
        reread: impl FnOnce(TokioInstant) -> Reread,
    ) -> Result<Option<CanonicalTransactionRead>, Status>
    where
        Reread: Future<Output = Result<Option<CanonicalTransactionRead>, Status>>,
    {
        let max_wait = self
            .block_methods
            .tip_wait()
            .max_wait()
            .min(MAX_TRANSACTION_RECOVERY_WAIT);
        let now = TokioInstant::now();
        if max_wait.is_zero() || request_deadline <= now {
            return Ok(None);
        }
        let deadline = (now + max_wait).min(request_deadline);
        let publication = timeout_at(
            deadline,
            self.block_methods
                .tip_wait()
                .await_epoch(reads, writer_epoch),
        )
        .await;
        if !publication.unwrap_or(Ok(false))? {
            return Ok(None);
        }
        reread(deadline).await
    }

    async fn mempool_transactions(
        &self,
        request: Request<lightwalletd::GetMempoolTxRequest>,
    ) -> Result<Response<GrpcStream<lightwalletd::CompactTx>>, Status>
    where
        QueryApi: CompatBackend,
    {
        let request = request.into_inner();
        let exclusions = MempoolExclusions::from_suffixes(request.exclude_txid_suffixes)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let shape = CompactBlockShape::for_mempool(&request.pool_types)?;
        let mempool_surface = self
            .mempool_surface
            .as_ref()
            .ok_or_else(|| Status::unavailable("mempool surface is not configured"))?
            .clone();
        let first_page = mempool_surface
            .mempool_snapshot_page(LIGHTWALLETD_MEMPOOL_SNAPSHOT_PAGE_SIZE, None)
            .await
            .map_err(status_from_mempool_surface_error)?;
        if exclusions.is_empty() {
            return Ok(Response::new(stream_mempool_compact_transactions(
                mempool_surface,
                first_page,
                shape,
            )));
        }
        buffered_mempool_transactions(mempool_surface, first_page, shape, exclusions)
            .await
            .map(Response::new)
    }

    async fn mempool_stream(
        &self,
    ) -> Result<Response<GrpcStream<lightwalletd::RawTransaction>>, Status> {
        let mempool_surface = self
            .mempool_surface
            .as_ref()
            .ok_or_else(|| Status::unavailable("mempool surface is not configured"))?
            .clone();
        // Deliver the current mempool contents from the snapshot walk, then
        // continue with events strictly after the walk's resume anchor. The
        // anchor hands off at-least-once: a transaction admitted mid-walk may
        // appear both in a later page and as an event, and an evicted
        // transaction may be added again. lightwalletd sends each txid once
        // per block interval, so the stream drops txids it already sent.
        let watch = self.block_methods.watch_writer_park("GetMempoolStream");
        let (first_page, event_stream) = mempool_surface
            .open_mempool_stream(LIGHTWALLETD_MEMPOOL_SNAPSHOT_PAGE_SIZE)
            .await
            .map_err(status_from_mempool_surface_error)?;
        let snapshot_chain_epoch_id = first_page.chain_epoch_id;
        let entry_stream = mempool_snapshot_entries(
            mempool_surface,
            first_page,
            self.tip_change_watcher
                .as_ref()
                .map(|_| snapshot_chain_epoch_id),
        )
        .chain(stream::StreamExt::filter_map(
            event_stream,
            added_mempool_entry,
        ));
        let raw_transaction_stream = each_once_up_to(
            entry_stream,
            zinder_core::MempoolEntry::transaction_id,
            MAX_MEMPOOL_STREAM_TRANSACTIONS,
        )
        .map(|entry_outcome| entry_outcome.map(|entry| mempool_raw_transaction(&entry)));

        let bounded_stream: GrpcStream<lightwalletd::RawTransaction> =
            if let Some(watcher) = self.tip_change_watcher.clone() {
                Box::pin(close_mempool_stream_on_tip_change(
                    raw_transaction_stream,
                    watcher,
                    snapshot_chain_epoch_id,
                ))
            } else {
                Box::pin(raw_transaction_stream)
            };
        Ok(Response::new(watch.guard(bounded_stream)))
    }
}

/// The chain epoch of the visible tip that one wallet-serving request
/// captured, with the hold that keeps the epoch readable for the request's
/// pinned reads.
///
/// The lightwalletd protocol exposes no epoch, so only the request that
/// captured it reads by it again. The view holds the epoch until it is
/// dropped, and a view taken for a probe holds nothing.
pub(crate) struct WalletView {
    chain_epoch: ChainEpoch,
    served_network_upgrades: Option<ServedNetworkUpgrades>,
    _hold: ChainEpochHold,
}

impl WalletView {
    fn unheld(chain_epoch: ChainEpoch) -> Self {
        Self::unheld_with_upgrades(chain_epoch, None)
    }

    fn unheld_with_upgrades(
        chain_epoch: ChainEpoch,
        served_network_upgrades: Option<ServedNetworkUpgrades>,
    ) -> Self {
        Self {
            chain_epoch,
            served_network_upgrades,
            _hold: ChainEpochHold::default(),
        }
    }
}

/// Returns the part of an ascending `range` that `chain_epoch` serves when its
/// visible tip cuts the range short.
///
/// A read that found the tip below the range retries with this range. Returns
/// `None` when the epoch serves none of the range or all of it, and the read
/// stands.
fn range_cut_at_tip(
    chain_epoch: &ChainEpoch,
    range: BlockHeightRange,
    order: HeightOrder,
) -> Option<BlockHeightRange> {
    chunk_through_tip(chain_epoch.visible_tip_height, range, order)
        .filter(|served| *served != range)
}

/// Returns the tip an ascending range was cut to, which is its last height.
const fn clamp_tip(range: BlockHeightRange) -> BlockHeight {
    range.end
}

/// Most reads one chunk makes while publications keep changing the tip it is
/// cut to, after which the read fails as retryable.
const MAX_TIP_CLAMP_ATTEMPTS: usize = 8;

/// The status of a chunk read that publications kept changing the tip under.
fn tip_churn_status() -> Status {
    Status::unavailable("served chain tip changed repeatedly while reading block range")
}

/// What a current read learned about the visible tip.
enum TipSighting {
    /// The epoch's visible tip is below the range the read was offered.
    BelowRange(ChainEpoch),
    /// The read ran at this epoch.
    ReadAt(ChainEpoch),
    /// The read failed or has nothing to say about the tip.
    Neither,
}

/// Reads `range` at the epoch current when each attempt runs and keeps the
/// answer only when its offered heights are exactly the heights it checked.
///
/// An ascending range that reaches above the tip an epoch reports is read
/// again up to that tip, as many times as publications keep lowering it. A
/// clamped answer is kept only when it ran at the epoch whose tip cut it.
/// Otherwise a publication moved the tip between the two reads, so the range
/// is offered whole again and heights above the clamp are never counted as
/// checked. Every attempt is judged the same way, and an answer that is
/// discarded is dropped before its replacement is read, so a stream never
/// holds more than the chunk it sends and the chunk it reads. A cancelled
/// read starts no further attempt. Returns `None` when
/// [`MAX_TIP_CLAMP_ATTEMPTS`] attempts all needed another.
async fn read_with_tip_clamp<Output, Read, ReadFuture>(
    (range, order): (BlockHeightRange, HeightOrder),
    cancel: &AtomicBool,
    read: Read,
    sighting: impl Fn(&Output) -> TipSighting,
) -> Option<Output>
where
    Read: Fn(BlockHeightRange) -> ReadFuture,
    ReadFuture: Future<Output = Output>,
{
    let mut attempt = range;
    let mut output = read(attempt).await;
    for attempt_number in 1..=MAX_TIP_CLAMP_ATTEMPTS {
        let next = match sighting(&output) {
            TipSighting::BelowRange(chain_epoch) => {
                match range_cut_at_tip(&chain_epoch, attempt, order) {
                    Some(cut) => cut,
                    None => return Some(output),
                }
            }
            TipSighting::ReadAt(chain_epoch)
                if attempt != range && chain_epoch.visible_tip_height != clamp_tip(attempt) =>
            {
                range
            }
            TipSighting::ReadAt(_) | TipSighting::Neither => return Some(output),
        };
        if cancel.load(Ordering::Acquire) {
            return Some(output);
        }
        if attempt_number == MAX_TIP_CLAMP_ATTEMPTS {
            return None;
        }
        drop(output);
        attempt = next;
        output = read(attempt).await;
    }
    None
}

async fn read_encoded_chunk_with_tip_clamp<Query: WalletQueryApi>(
    query: &Query,
    request: EncodedCompactBlockRangeRequest,
    cancel: &Arc<AtomicBool>,
) -> Option<Result<Option<EncodedCompactBlockRangeRead>, QueryError>> {
    read_with_tip_clamp(
        (request.range, request.order),
        cancel,
        |range| {
            query.encoded_compact_block_range_up_to(
                EncodedCompactBlockRangeRequest { range, ..request },
                None,
                Some(Arc::clone(cancel)),
            )
        },
        |outcome| match outcome {
            Ok(Some(EncodedCompactBlockRangeRead::TipBelowRange { chain_epoch })) => {
                TipSighting::BelowRange(*chain_epoch)
            }
            Ok(Some(EncodedCompactBlockRangeRead::Read { chain_epoch, .. })) => {
                TipSighting::ReadAt(*chain_epoch)
            }
            Ok(None) | Err(_) => TipSighting::Neither,
        },
    )
    .await
}

async fn read_current_compact_block_chunk_with_tip_clamp<Query: WalletQueryApi>(
    query: &Query,
    (chunk, order, max_bytes): (BlockHeightRange, HeightOrder, usize),
    cancel: &AtomicBool,
) -> Option<Result<CompactBlockRangeRead, QueryError>> {
    read_with_tip_clamp(
        (chunk, order),
        cancel,
        |range| query.current_compact_blocks_in_range_up_to(range, order, max_bytes),
        |outcome| match outcome {
            Ok(CompactBlockRangeRead::TipBelowRange { chain_epoch }) => {
                TipSighting::BelowRange(*chain_epoch)
            }
            Ok(CompactBlockRangeRead::Read(range)) => TipSighting::ReadAt(range.chain_epoch),
            Err(_) => TipSighting::Neither,
        },
    )
    .await
}

/// Returns whether a cached read at `read_tip` answers exactly what was offered.
///
/// The range was never cut, or it was cut to the tip the read ran at, so no
/// height above the cut can be counted as checked.
const fn cached_read_is_exact(
    read_tip: BlockHeight,
    clamped_end: BlockHeight,
    offered_end: BlockHeight,
) -> bool {
    read_tip.value() >= clamped_end.value()
        && (clamped_end.value() == offered_end.value() || read_tip.value() == clamped_end.value())
}

fn cancelled_status() -> Status {
    Status::cancelled("block-range stream cancelled")
}

/// Maps the answer of an encoded chunk read to the outcome the stream records.
fn encoded_chunk_outcome(
    outcome: Result<Option<EncodedCompactBlockRangeRead>, QueryError>,
    fallback_view: ChunkView<WalletView>,
    cancel: &AtomicBool,
    read_duration: Duration,
) -> EncodedChunkReadOutcome<WalletView> {
    let cancelled = cancel.load(Ordering::Acquire);
    match outcome {
        Ok(Some(EncodedCompactBlockRangeRead::TipBelowRange { chain_epoch })) => {
            if cancelled {
                return EncodedChunkReadOutcome::Failed {
                    read_duration: Some(read_duration),
                    failure: ChunkReadFailure::Failed(cancelled_status()),
                };
            }
            EncodedChunkReadOutcome::Failed {
                read_duration: None,
                failure: ChunkReadFailure::TipBelowChunk(chain_epoch),
            }
        }
        Ok(Some(EncodedCompactBlockRangeRead::Read {
            chain_epoch: read_at,
            range,
        })) => {
            if cancelled {
                EncodedChunkReadOutcome::Failed {
                    read_duration: Some(read_duration),
                    failure: ChunkReadFailure::Failed(cancelled_status()),
                }
            } else {
                EncodedChunkReadOutcome::Direct {
                    read_at,
                    range,
                    read_duration,
                }
            }
        }
        Ok(None) => EncodedChunkReadOutcome::Fallback(fallback_view),
        Err(error) => {
            let status = if matches!(
                error,
                QueryError::CanonicalStore(StorageReadError::Cancelled)
            ) {
                cancelled_status()
            } else {
                captured_read_status(&error)
            };
            EncodedChunkReadOutcome::Failed {
                read_duration: Some(read_duration),
                failure: ChunkReadFailure::Failed(status),
            }
        }
    }
}

/// Reads the compact blocks of one later or first chunk at `view`, or says
/// why no read ran because the view's tip is below the chunk.
async fn read_compact_blocks_at_view<Query: WalletQueryApi>(
    query: &Query,
    view: ChunkView<WalletView>,
    (chunk, order, max_bytes): (BlockHeightRange, HeightOrder, usize),
    cancel: &AtomicBool,
) -> Result<Option<Result<CompactBlockRangeRead, QueryError>>, ChainEpoch> {
    match view {
        // A captured view holds its epoch until the read ends.
        ChunkView::Captured(view) => {
            let Some(chunk) = chunk_through_tip(view.visible_tip_height, chunk, order) else {
                return Err(view.chain_epoch);
            };
            Ok(Some(
                query
                    .compact_blocks_in_range_up_to(chunk, order, max_bytes, Some(view.id))
                    .await
                    .map(CompactBlockRangeRead::Read),
            ))
        }
        // A current read checks its reach at the epoch it reads, which the
        // query names in its answer, so a tip lowered under the read ends the
        // chunk as below the tip rather than as missing rows. An ascending
        // chunk that reaches above that tip is read again up to it.
        ChunkView::Current => Ok(read_current_compact_block_chunk_with_tip_clamp(
            query,
            (chunk, order, max_bytes),
            cancel,
        )
        .await),
    }
}

impl std::ops::Deref for WalletView {
    type Target = ChainEpoch;

    fn deref(&self) -> &ChainEpoch {
        &self.chain_epoch
    }
}

/// Wallet serving reads through its query at the serving pair the query
/// captures.
///
/// A view is the chain epoch of the visible tip, and every read of a view is
/// pinned to it, except the read of a later block-range chunk, which reads
/// unpinned at the pair current when it runs. A view captured for reads
/// holds its epoch while the view lives.
impl<QueryApi> CompactBlockReads for QueryApi
where
    QueryApi: WalletQueryApi + Clone + Send + Sync + 'static,
{
    type View = WalletView;

    fn is_postgres(&self) -> bool {
        WalletQueryApi::is_postgres(self)
    }

    fn subscribe_publications(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        WalletQueryApi::subscribe_publications(self)
    }

    async fn peek_visible_tip_height(&self) -> Result<zinder_core::BlockHeight, Status> {
        match self.current_visible_tip_height() {
            Some(height) => Ok(height),
            None => self
                .capture_view()
                .await
                .map(|view| view.visible_tip_height),
        }
    }

    async fn capture_ephemeral_view(&self) -> Result<WalletView, Status> {
        match self.current_chain_epoch() {
            Some(chain_epoch) => Ok(WalletView::unheld(chain_epoch)),
            None => self.capture_view().await,
        }
    }

    async fn capture_view(&self) -> Result<WalletView, Status> {
        self.hold_visible_tip_block()
            .await
            .map(|(visible_tip_block, hold)| WalletView {
                chain_epoch: visible_tip_block.chain_epoch,
                served_network_upgrades: None,
                _hold: hold,
            })
            .map_err(|error| status_from_query_error(&error))
    }

    async fn capture_tip(&self) -> Result<TipCapture<WalletView>, Status> {
        self.served_tip_and_network_upgrades()
            .await
            .map(|(snapshot, served_network_upgrades)| TipCapture {
                view: WalletView::unheld_with_upgrades(
                    snapshot.chain_epoch,
                    served_network_upgrades,
                ),
                block_time_unix_seconds: Some(snapshot.block_time_unix_seconds),
            })
            .map_err(|error| status_from_query_error(&error))
    }

    fn view_chain_epoch(view: &WalletView) -> ChainEpoch {
        view.chain_epoch
    }

    fn view_history_bounds(
        &self,
        _view: &WalletView,
    ) -> Option<zinder_core::CanonicalHistoryBounds> {
        self.canonical_history_bounds()
    }

    async fn view_activations(
        &self,
        _view: &WalletView,
    ) -> Result<NetworkUpgradeActivations, Status> {
        self.network_upgrade_activations()
            .await
            .map_err(|error| status_from_query_error(&error))
    }

    async fn tip_block_time(&self, view: &WalletView) -> Result<i64, Status> {
        self.block_header_by_selector(
            BlockSelector::Height(view.visible_tip_height),
            Some(view.id),
        )
        .await
        .map(|tip_header| tip_header.block_header.block_time)
        .map_err(|error| captured_read_status(&error))
    }

    async fn read_compact_block(
        &self,
        view: &WalletView,
        block: RequestedBlock,
    ) -> Result<CompactBlock, Status> {
        let height = resolve_block_height(self, view, block)
            .await
            .map_err(|error| captured_read_status(&error))?;
        self.compact_block_at(height, Some(view.id))
            .await
            .map(|compact_block| compact_block.compact_block)
            .map_err(|error| captured_read_status(&error))
    }

    async fn read_encoded_compact_block(
        &self,
        view: &WalletView,
        block: RequestedBlock,
        selection: CompactBlockSpliceSelection,
    ) -> Result<Option<EncodedBlock>, Status> {
        let height = resolve_block_height(self, view, block)
            .await
            .map_err(|error| captured_read_status(&error))?;
        self.encoded_compact_block_at(height, selection, Some(view.id))
            .await
            .map(|encoded| encoded.map(|response| response.compact_block))
            .map_err(|error| captured_read_status(&error))
    }

    fn try_read_cached_encoded_compact_block_chunk(
        &self,
        view: Option<&Self::View>,
        request: EncodedCompactBlockRangeRequest,
    ) -> Option<EncodedChunkReadOutcome<Self::View>> {
        let at_epoch_id = view.map(|view| view.id);
        let offered_end = request.range.end;
        let visible_tip = view
            .map(|view| view.visible_tip_height)
            .or_else(|| self.current_visible_tip_height());
        let request = match visible_tip {
            Some(visible_tip) => EncodedCompactBlockRangeRequest {
                range: chunk_through_tip(visible_tip, request.range, request.order)?,
                ..request
            },
            None => request,
        };
        let started_at = Instant::now();
        let outcome = self.try_read_cached_encoded_compact_block_range(request, at_epoch_id)?;
        let read_duration = started_at.elapsed();
        match outcome {
            EncodedCompactBlockRangeRead::Read {
                chain_epoch: read_at,
                range,
            } if cached_read_is_exact(
                read_at.visible_tip_height,
                request.range.end,
                offered_end,
            ) =>
            {
                Some(EncodedChunkReadOutcome::Direct {
                    read_at,
                    range,
                    read_duration,
                })
            }
            EncodedCompactBlockRangeRead::Read { .. }
            | EncodedCompactBlockRangeRead::TipBelowRange { .. } => None,
        }
    }

    async fn read_encoded_compact_block_chunk(
        &self,
        view: ChunkView<Self::View>,
        request: EncodedCompactBlockRangeRequest,
        cancel: Arc<AtomicBool>,
    ) -> EncodedChunkReadOutcome<Self::View> {
        if cancel.load(Ordering::Acquire) {
            return EncodedChunkReadOutcome::Failed {
                read_duration: None,
                failure: ChunkReadFailure::Failed(Status::cancelled(
                    "block-range stream cancelled",
                )),
            };
        }
        // A captured view goes back as the fallback, so it holds its epoch
        // until the fallback read ends too. A current read checks its reach
        // at the epoch it reads, which the query names in its answer, so a
        // tip lowered under the read ends the chunk as below the tip rather
        // than as missing rows.
        let (at_epoch_id, fallback_view, request) = match view {
            ChunkView::Captured(view) => {
                let Some(range) =
                    chunk_through_tip(view.visible_tip_height, request.range, request.order)
                else {
                    return EncodedChunkReadOutcome::Failed {
                        read_duration: None,
                        failure: ChunkReadFailure::TipBelowChunk(view.chain_epoch),
                    };
                };
                (
                    Some(view.id),
                    ChunkView::Captured(view),
                    EncodedCompactBlockRangeRequest { range, ..request },
                )
            }
            ChunkView::Current => (None, ChunkView::Current, request),
        };
        let started_at = Instant::now();
        let outcome = if at_epoch_id.is_some() {
            self.encoded_compact_block_range_up_to(request, at_epoch_id, Some(Arc::clone(&cancel)))
                .await
        } else if let Some(outcome) =
            read_encoded_chunk_with_tip_clamp(self, request, &cancel).await
        {
            outcome
        } else {
            return EncodedChunkReadOutcome::Failed {
                read_duration: Some(started_at.elapsed()),
                failure: ChunkReadFailure::Failed(tip_churn_status()),
            };
        };
        encoded_chunk_outcome(outcome, fallback_view, &cancel, started_at.elapsed())
    }

    async fn read_compact_block_chunk<Output, Convert>(
        &self,
        read: ChunkRead<WalletView>,
        convert: Convert,
    ) -> ChunkReadOutcome<Output>
    where
        Output: Send + 'static,
        Convert: FnOnce(ChainEpoch, Vec<CompactBlock>) -> Output + Send + 'static,
    {
        if read.cancel.load(Ordering::Acquire) {
            return ChunkReadOutcome::unread(ChunkReadFailure::Failed(Status::cancelled(
                "block-range stream cancelled",
            )));
        }
        let started_at = Instant::now();
        let compact_block_range = match read_compact_blocks_at_view(
            self,
            read.view,
            (read.chunk, read.order, read.max_bytes),
            &read.cancel,
        )
        .await
        {
            Ok(Some(compact_block_range)) => compact_block_range,
            Ok(None) => {
                return ChunkReadOutcome {
                    read_duration: Some(started_at.elapsed()),
                    converted: Err(ChunkReadFailure::Failed(tip_churn_status())),
                };
            }
            Err(chain_epoch) => {
                return ChunkReadOutcome::unread(ChunkReadFailure::TipBelowChunk(chain_epoch));
            }
        };
        // The read stage ends when the query returns, so it leaves out the
        // conversion's wait for a blocking thread.
        let read_duration = Some(started_at.elapsed());
        let compact_block_range = match compact_block_range {
            Ok(CompactBlockRangeRead::Read(compact_block_range)) => compact_block_range,
            Ok(CompactBlockRangeRead::TipBelowRange { chain_epoch }) => {
                if read.cancel.load(Ordering::Acquire) {
                    return ChunkReadOutcome::unread(ChunkReadFailure::Failed(Status::cancelled(
                        "block-range stream cancelled",
                    )));
                }
                return ChunkReadOutcome::unread(ChunkReadFailure::TipBelowChunk(chain_epoch));
            }
            Err(error) => {
                return ChunkReadOutcome {
                    read_duration,
                    converted: Err(ChunkReadFailure::Failed(captured_read_status(&error))),
                };
            }
        };
        let cancel = read.cancel;
        if cancel.load(Ordering::Acquire) {
            return ChunkReadOutcome {
                read_duration,
                converted: Err(ChunkReadFailure::Failed(Status::cancelled(
                    "block-range stream cancelled",
                ))),
            };
        }
        // The query hands the blocks back on this task, so the conversion
        // moves to the blocking pool, inside the caller's span.
        let span = tracing::Span::current();
        let converted = tokio::task::spawn_blocking(move || {
            if cancel.load(Ordering::Acquire) {
                return Err(ChunkReadFailure::Failed(Status::cancelled(
                    "block-range stream cancelled",
                )));
            }
            span.in_scope(|| {
                Ok(convert(
                    compact_block_range.chain_epoch,
                    compact_block_range.compact_blocks,
                ))
            })
        })
        .await
        .unwrap_or_else(|error| {
            Err(ChunkReadFailure::Failed(captured_read_status(
                &QueryError::BlockingTaskFailed {
                    reason: error.to_string(),
                },
            )))
        });
        ChunkReadOutcome {
            read_duration,
            converted,
        }
    }
}

/// Resolves `block` to a height at `view`, which a hash takes one read for.
async fn resolve_block_height<QueryApi>(
    query_api: &QueryApi,
    view: &ChainEpoch,
    block: RequestedBlock,
) -> Result<BlockHeight, QueryError>
where
    QueryApi: WalletQueryApi + Sync,
{
    match block {
        RequestedBlock::Height(height) => Ok(height),
        RequestedBlock::Hash(block_hash) => query_api
            .block_id_by_selector(BlockSelector::Hash(block_hash), Some(view.id))
            .await
            .map(|resolved| resolved.block_id.height),
    }
}

fn reject_genesis_tree_state(
    block: RequestedBlock,
    network: zinder_core::Network,
) -> Result<(), Status> {
    if block == RequestedBlock::Hash(network.genesis_hash()) {
        return Err(pre_sapling_tree_state());
    }
    Ok(())
}

fn tree_state_block_lookup_status(error: &QueryError) -> Status {
    if matches!(error, QueryError::BlockNotInBestChain) {
        return Status::invalid_argument("block hash is not in the best chain");
    }
    tree_state_status(error)
}

impl<Backend> LightwalletdGrpcAdapter<Backend> {
    /// [`TipWait::recapture_once`] over this adapter's served views.
    async fn recapture_once<Output, Attempt>(
        &self,
        method: &'static str,
        deadline: Option<TokioInstant>,
        attempt: impl FnMut() -> Attempt + Send,
    ) -> Result<Output, Status>
    where
        Backend: CompatBackend,
        Attempt: Future<Output = Result<Output, Status>> + Send,
    {
        self.block_methods
            .tip_wait()
            .recapture_once(self.query_api.block_reads(), method, deadline, attempt)
            .await
    }

    async fn unary_block(
        &self,
        method: &'static str,
        request: &Request<lightwalletd::BlockId>,
        shape: CompactBlockShape,
    ) -> Result<UnaryCompactBlock, Status>
    where
        Backend: CompatBackend,
    {
        let deadline = UnaryResponseDeadline::work_deadline(request);
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_block_tip(reads, method, request.get_ref())
            .await?;
        self.recapture_once(method, Some(deadline), || {
            self.block_methods
                .unary_block(reads, request.get_ref(), shape)
        })
        .await
    }

    /// Opens a subtree-root stream at the tip served now and reads its first
    /// page, so a request that cannot be served fails before any root is sent.
    async fn open_subtree_roots(
        &self,
        request: &lightwalletd::GetSubtreeRootsArg,
    ) -> Result<GrpcStream<lightwalletd::SubtreeRoot>, Status>
    where
        Backend: CompatBackend,
    {
        let epoch = self.query_api.capture_subtree_epoch().await?;
        let protocol = shielded_protocol_from_request(request.shielded_protocol)?;
        if let Some(cached) = self.subtree_roots_cache.get(&epoch, protocol) {
            return Ok(inline_subtree_roots_stream(
                cached,
                request.start_index,
                request.max_entries,
            ));
        }
        let total = epoch.tip_metadata.completed_subtree_count(protocol);
        // Partial requests (max_entries > 0) eagerly warm the cache up to
        // EAGER_SUBTREE_ROOT_CACHE_MAX_ENTRIES across bounded pages so Mainnet
        // Sapling (> 1,000 roots) serves subsequent requests inline. Unbounded
        // offset reads (start_index > 0, max_entries == 0) stay streamed to
        // preserve single-page completion and mid-stream epoch-loss behavior.
        let eager_cache_cap = if request.max_entries > 0 {
            EAGER_SUBTREE_ROOT_CACHE_MAX_ENTRIES
        } else {
            self.response_limits
                .max_subtree_roots
                .get()
                .min(EAGER_SUBTREE_ROOT_CACHE_MAX_ENTRIES)
        };
        if total > 0 && total <= eager_cache_cap && request.start_index < total {
            let roots = load_all_subtree_roots(
                &self.query_api,
                epoch,
                protocol,
                total,
                self.response_limits.max_subtree_roots,
            )
            .await?;
            if roots.len() == usize::try_from(total).unwrap_or(usize::MAX) {
                self.subtree_roots_cache
                    .insert(&epoch, protocol, Arc::clone(&roots));
            }
            return Ok(inline_subtree_roots_stream(
                roots,
                request.start_index,
                request.max_entries,
            ));
        }
        let source = SubtreeRootsStream::start(
            self.query_api.clone(),
            (epoch, protocol),
            request,
            self.response_limits.max_subtree_roots,
            self.subtree_roots_cache.clone(),
        )
        .await?;

        if source.next_index.is_none() {
            return Ok(Box::pin(stream::iter(source.page.map(Ok))));
        }

        Ok(spawn_response_stream(
            source,
            SUBTREE_ROOT_STREAM_CHANNEL_CAPACITY,
        ))
    }
}

impl<QueryApi> LightwalletdGrpcAdapter<QueryApi>
where
    QueryApi: WalletQueryApi + Send + Sync + 'static,
{
    /// Opens the merge of every requested address's unspent outputs at the
    /// visible chain epoch, and reads the first output of each, so a request
    /// that cannot be served fails before any row is sent. Up to
    /// [`ADDRESS_UTXO_FIRST_READ_CONCURRENCY`] of those first reads run at
    /// once.
    ///
    /// Each distinct address is read once and its rows are sent once, however
    /// often the request lists it, as lightwalletd drops a repeated address
    /// before it queries the node.
    async fn address_utxo_merge(
        &self,
        admitted: AdmittedUtxoRequest,
        response_limit: Option<NonZeroU32>,
    ) -> Result<AddressUtxoMerge, Status> {
        let AdmittedUtxoRequest {
            request,
            mut decoding,
            list_slots: _,
        } = admitted;
        let response_limit = response_limit.map(|limit| u32_to_usize(limit.get()));
        let max_entries =
            NonZeroU32::new(request.max_entries).map(|max_entries| u32_to_usize(max_entries.get()));
        let mut merge = AddressUtxoMerge::new(max_entries, response_limit);
        if request.addresses.is_empty() {
            return Ok(merge);
        }

        let (visible_tip_block, hold) = self
            .query_api
            .hold_visible_tip_block()
            .await
            .map_err(|error| status_from_query_error(&error))?;
        merge.hold = hold;
        let mut seen_lock_hashes = HashSet::new();
        let mut distinct_addresses = Vec::new();
        let mut post_quantum = false;
        for address in request.addresses {
            decoding.next_address().await;
            let receiver =
                parse_transparent_receiver(&address, visible_tip_block.chain_epoch.network)
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
            let lock_hash = receiver.lock_hash();
            if !seen_lock_hashes.insert(lock_hash) {
                continue;
            }
            post_quantum |= receiver.is_post_quantum();
            distinct_addresses.push((receiver.canonical_text(), lock_hash));
        }
        drop(decoding);
        if post_quantum {
            self.admit_post_quantum_lookup().await?;
        }
        let start_height = u32::try_from(request.start_height)
            .map_err(|_| Status::invalid_argument("startHeight exceeds u32"))?;
        let address_count = distinct_addresses.len();
        let (first_page_size, page_size_limit) = if response_limit.is_none() {
            let share = address_utxo_page_share(address_count);
            (share, share)
        } else {
            (
                address_utxo_first_page_size(address_count, merge.page_entry_limit),
                TRANSPARENT_UNSPENT_OUTPUT_PAGE_SIZE,
            )
        };
        let (addresses, lock_hashes): (Vec<String>, Vec<TransparentLockHash>) =
            distinct_addresses.into_iter().unzip();
        let streams = self
            .query_api
            .transparent_addresses_unspent_outputs_on_demand(
                TransparentAddressesUnspentOutputsBatchRequest {
                    lock_hashes,
                    start_height: BlockHeight::new(start_height),
                    first_page_size,
                    page_size_limit,
                },
                Some(visible_tip_block.chain_epoch.id),
            )
            .await
            .map_err(|error| status_from_query_error(&error))?;
        for (address, outputs) in addresses.into_iter().zip(streams) {
            merge.add_address(address, outputs);
        }
        merge.read_first_outputs().await?;
        Ok(merge)
    }

    /// Starts reading the mined history `filter` selects at the visible
    /// chain epoch, and reads its first page, so a request that cannot be
    /// served fails before any transaction is sent.
    async fn transparent_history(
        &self,
        filter: &lightwalletd::TransparentAddressBlockFilter,
    ) -> Result<GrpcStream<lightwalletd::RawTransaction>, Status>
    where
        QueryApi: Clone,
    {
        let (visible_tip_block, hold) = self
            .query_api
            .hold_visible_tip_block()
            .await
            .map_err(|error| status_from_query_error(&error))?;
        let receiver = parse_compat_receivable_address(
            &filter.address,
            visible_tip_block.chain_epoch.network,
        )?;
        if receiver.is_post_quantum() {
            self.admit_post_quantum_lookup().await?;
        }
        let epoch = visible_tip_block.chain_epoch;
        let (start, end, pq_end) = if receiver.is_post_quantum() {
            let (start, block) = self.post_quantum_history_range(filter, &epoch).await?;
            (start, block.height, Some(block))
        } else {
            let (start, end) = script_history_bounds(filter, &receiver, visible_tip_block.height)?;
            (Some(start), end, None)
        };
        let request = start.map(|start_height| TransparentAddressTxIdsInRangeRequest {
            lock_hash: receiver.lock_hash(),
            start_height,
            end_height: end,
            max_entries: NonZeroU32::MIN.saturating_add(999),
            from_cursor: None,
        });
        TransparentHistory::start(
            self.query_api.clone(),
            request,
            (epoch.id, hold),
            pq_end,
            self.canonical_writer_status.clone(),
        )
        .await
    }

    /// Admits a post-quantum lookup by the answer `GetLightdInfo` advertises.
    async fn admit_post_quantum_lookup(&self) -> Result<(), Status> {
        let served = admitted_network_upgrades(&self.query_api, self.wallet_address_index).await?;
        require_post_quantum_support(served.serves_post_quantum_addresses)
    }

    /// Pair admission binds the READY index to the canonical epoch. Check
    /// its floor too: a spend can match a coin created before the start.
    /// When a canonical writer status client is wired, default-end selection
    /// uses the writer's current tip so a lagging wallet pair cannot truncate
    /// the selected range.
    async fn post_quantum_history_range(
        &self,
        filter: &lightwalletd::TransparentAddressBlockFilter,
        epoch: &ChainEpoch,
    ) -> Result<(Option<BlockHeight>, BlockId), Status> {
        let activation = self.require_post_quantum_schedule().await?;
        let current_writer = match &self.canonical_writer_status {
            Some(client) => Some(canonical_writer_snapshot(&mut client.clone()).await?),
            None => None,
        };
        if let Some(writer) = &current_writer
            && !writer.store_healthy
        {
            return Err(Status::unavailable(
                "canonical writer store cannot verify post-quantum history",
            ));
        }
        let opening_tip_height = current_writer
            .as_ref()
            .map_or(epoch.visible_tip_height, |writer| writer.tip.height);
        let (start, end) = post_quantum_history_bounds(filter, opening_tip_height)?;
        let floor = self
            .query_api
            .chain_coverage_at(epoch)
            .and_then(|coverage| {
                coverage.first_height(zinder_core::DataClass::TransparentAddressIndex)
            })
            .ok_or_else(|| Status::unavailable("post-quantum history coverage unavailable"))?;
        if floor > activation || start.is_some_and(|height| height.max(BlockHeight::new(1)) < floor)
        {
            return Err(status_from_query_error(
                &QueryError::CanonicalHistoryUnavailable {
                    first_available_height: floor,
                },
            ));
        }
        let pair_tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
        let block = if let Some(writer) = current_writer {
            let defaults_to_tip = filter
                .range
                .as_ref()
                .and_then(|range| range.end.as_ref())
                .is_none_or(|block| block.height == 0);
            if defaults_to_tip {
                if start.is_some() && writer.tip != pair_tip {
                    return Err(Status::unavailable(
                        "post-quantum history index lags the current canonical chain",
                    ));
                }
                writer.tip
            } else {
                if end > epoch.visible_tip_height {
                    return Err(Status::unavailable(
                        "post-quantum history index lags the selected end block",
                    ));
                }
                let block = if end == epoch.visible_tip_height {
                    pair_tip
                } else {
                    self.query_api
                        .block_id_by_selector(BlockSelector::Height(end), Some(epoch.id))
                        .await
                        .map_err(|error| status_from_query_error(&error))?
                        .block_id
                };
                if end == writer.tip.height && block != writer.tip {
                    return Err(Status::unavailable(
                        "post-quantum history index disagrees with the current canonical tip",
                    ));
                }
                block
            }
        } else if end == epoch.visible_tip_height {
            pair_tip
        } else {
            self.query_api
                .block_id_by_selector(BlockSelector::Height(end), Some(epoch.id))
                .await
                .map_err(|error| status_from_query_error(&error))?
                .block_id
        };
        Ok((start, block))
    }

    async fn require_post_quantum_schedule(&self) -> Result<BlockHeight, Status> {
        let activations = self
            .query_api
            .network_upgrade_activations()
            .await
            .map_err(|error| status_from_query_error(&error))?;
        zinder_source::decode::post_quantum_activation_height(&activations)
            .ok_or_else(|| Status::unimplemented(POST_QUANTUM_ADDRESS_UNIMPLEMENTED))
    }

    /// Sums confirmed coins at the visible epoch after admitting the addresses.
    async fn compat_balance(
        &self,
        mut addresses: impl stream::Stream<Item = Result<String, Status>> + Unpin,
        (method, deadline): (&'static str, Option<TokioInstant>),
    ) -> Result<lightwalletd::Balance, Status>
    where
        QueryApi: Clone,
    {
        // The network is fixed for the runtime, so this read pins no epoch
        // for the duration of a client's input stream.
        let network = match self.query_api.current_chain_epoch() {
            Some(epoch) => epoch.network,
            None => {
                self.query_api
                    .visible_tip_block(None)
                    .await
                    .map_err(|error| status_from_query_error(&error))?
                    .chain_epoch
                    .network
            }
        };
        let mut distinct = DistinctBalanceAddresses::default();
        let mut post_quantum = false;
        while let Some(address) = addresses.next().await {
            let address = address?;
            let lock_hash = if has_post_quantum_lookup_prefix(&address) {
                let receiver = parse_transparent_lookup(&address, network)
                    .map_err(|error| status_from_query_error(&error))?;
                post_quantum = true;
                receiver.lock_hash()
            } else {
                parse_transparent_lock(&address, network)
                    .map_err(|error| status_from_query_error(&error))?
                    .lock_hash()
            };
            distinct.admit(lock_hash)?;
        }
        if distinct.lock_hashes.is_empty() {
            return Err(Status::invalid_argument(EMPTY_BALANCE_ADDRESSES));
        }
        let balance = self
            .recapture_once(method, deadline, || async {
                let (visible_tip_block, _hold) = self
                    .query_api
                    .hold_visible_tip_block()
                    .await
                    .map_err(|error| status_from_query_error(&error))?;
                if post_quantum {
                    self.admit_post_quantum_lookup().await?;
                }
                self.query_api
                    .transparent_address_balance(
                        distinct.lock_hashes.clone(),
                        Some(visible_tip_block.chain_epoch.id),
                    )
                    .await
                    .map_err(|error| captured_read_status(&error))
            })
            .await?;
        let value_zat = lightwalletd_balance_value_zat(balance)?;
        Ok(lightwalletd::Balance { value_zat })
    }

    async fn tree_state_hex_for_height(
        &self,
        height: BlockHeight,
    ) -> Result<zinder_query::ServedTreeStateHex, Status>
    where
        QueryApi: Clone,
    {
        let view = self.query_api.capture_ephemeral_view().await?;
        reject_future_tree_state_height(height, view.visible_tip_height)?;
        match self.query_api.tree_state_hex_at(height, None).await {
            Ok(tree_state) => Ok(tree_state),
            Err(QueryError::BlockNotInBestChain) => {
                if self
                    .query_api
                    .canonical_history_bounds()
                    .and_then(zinder_core::CanonicalHistoryBounds::preceding_checkpoint)
                    .is_some_and(|checkpoint| height < checkpoint.height)
                {
                    return Err(tree_state_status(&QueryError::BlockNotInBestChain));
                }
                let latest_view = self.query_api.capture_ephemeral_view().await?;
                reject_future_tree_state_height(height, latest_view.visible_tip_height)?;
                let pinned_view = self.query_api.capture_view().await?;
                reject_future_tree_state_height(height, pinned_view.visible_tip_height)?;
                self.query_api
                    .tree_state_hex_at(height, Some(pinned_view.id))
                    .await
                    .map_err(|error| tree_state_status(&error))
            }
            Err(error) => Err(tree_state_status(&error)),
        }
    }
}

const EMPTY_BALANCE_ADDRESSES: &str = "addresses list must not be empty";

const POST_QUANTUM_ADDRESS_UNIMPLEMENTED: &str = "this server does not answer lookups for \
     post-quantum transparent addresses; check pqTransparentSupport in GetLightdInfo";

/// Addresses decoded before other tasks get a turn on the async worker.
///
/// Decoding and ordering this many post-quantum addresses takes about 0.75 ms.
const ADDRESSES_PER_DECODING_TURN: usize = 256;

/// Address lists longer than one decoding turn that one adapter keeps at once
/// outside the response slots and their waiting places: while they decode,
/// and while their request waits for the served tip.
///
/// A list keeps at most 5 MiB while it decodes: its request text and the
/// lookup built from it. Only the lookup is left when it waits for the tip.
/// Together they keep at most 320 MiB.
const MAX_LONG_ADDRESS_LISTS: usize = 64;

/// Takes a slot for a list of `address_count` addresses, or refuses it at
/// once, because a queue would keep the lists that wait in it. A list that
/// decodes in one turn needs no slot.
fn long_address_list_slot(
    slots: &Arc<Semaphore>,
    address_count: usize,
) -> Result<Option<OwnedSemaphorePermit>, Status> {
    (address_count > ADDRESSES_PER_DECODING_TURN)
        .then(|| Arc::clone(slots).try_acquire_owned())
        .transpose()
        .map_err(|_| {
            RetryPushback::Backoff.apply(Status::unavailable(format!(
                "{MAX_LONG_ADDRESS_LISTS} long address lists are already being decoded or \
                 waiting for the served tip; retry with backoff"
            )))
        })
}

/// Lets other tasks run while one request decodes a long address list.
///
/// The request keeps its whole list between turns, so a list longer than one
/// turn holds one of [`MAX_LONG_ADDRESS_LISTS`] slots until this
/// is dropped. A shorter list decodes in one turn and needs none.
struct AddressListDecoding {
    _slot: Option<OwnedSemaphorePermit>,
    decoded_this_turn: usize,
}

impl AddressListDecoding {
    /// Admits a list of `address_count` addresses, or refuses it at once.
    fn admit(slots: &Arc<Semaphore>, address_count: usize) -> Result<Self, Status> {
        Ok(Self {
            _slot: long_address_list_slot(slots, address_count)?,
            decoded_this_turn: 0,
        })
    }

    /// Takes no slot, for addresses whose whole list the caller never holds.
    const fn unlisted() -> Self {
        Self {
            _slot: None,
            decoded_this_turn: 0,
        }
    }

    /// Call before decoding each address.
    async fn next_address(&mut self) {
        if self.decoded_this_turn == ADDRESSES_PER_DECODING_TURN {
            self.decoded_this_turn = 0;
            tokio::task::yield_now().await;
        }
        self.decoded_this_turn += 1;
    }
}

/// An unspent-output request admitted to decode its address list.
struct AdmittedUtxoRequest {
    request: lightwalletd::GetAddressUtxosArg,
    decoding: AddressListDecoding,
    /// The slots a long list takes again if it waits for the served tip.
    list_slots: Arc<Semaphore>,
}

/// Returns the addresses of a client's input stream, letting other tasks run
/// between turns, because buffered messages can arrive without a wait.
///
/// The limit on open client streams bounds what these calls keep. A unary
/// balance request needs no turns: its field limit is two turns long.
fn streamed_addresses(
    received: impl stream::Stream<Item = Result<lightwalletd::Address, Status>> + Send + Unpin,
) -> impl stream::Stream<Item = Result<String, Status>> + Send + Unpin {
    let decoding = AddressListDecoding::unlisted();
    Box::pin(futures_util::stream::unfold(
        (received, decoding),
        |(mut received, mut decoding)| async move {
            decoding.next_address().await;
            let address = received.next().await?;
            Some((address.map(|address| address.address), (received, decoding)))
        },
    ))
}

/// Parses a receivable address with the lightwalletd validation messages.
fn parse_compat_receivable_address(
    text: &str,
    network: Network,
) -> Result<TransparentReceiver, Status> {
    parse_transparent_receiver(text, network)
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

/// What `query_api` serves, without post-quantum lookups unless the adapter
/// was admitted with a wallet address index.
async fn admitted_network_upgrades(
    query_api: &impl WalletQueryApi,
    wallet_address_index: bool,
) -> Result<ServedNetworkUpgrades, Status> {
    let mut served = query_api
        .served_network_upgrades()
        .await
        .map_err(|error| status_from_query_error(&error))?;
    served.serves_post_quantum_addresses &= wallet_address_index;
    Ok(served)
}

/// Refuses a valid post-quantum address with `UNIMPLEMENTED` on a backend
/// that does not advertise `pqTransparentSupport`.
fn require_post_quantum_support(supported: bool) -> Result<(), Status> {
    if supported {
        Ok(())
    } else {
        Err(Status::unimplemented(POST_QUANTUM_ADDRESS_UNIMPLEMENTED))
    }
}

/// The distinct lock hashes of one balance request, in request order.
///
/// A request may repeat an address, so it is counted once; the request is
/// refused at the first distinct address over
/// [`MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES`], before anything past the cap
/// is stored.
#[derive(Default)]
struct DistinctBalanceAddresses {
    lock_hashes: Vec<TransparentLockHash>,
    seen: HashSet<TransparentLockHash>,
}

impl DistinctBalanceAddresses {
    fn admit(&mut self, lock_hash: TransparentLockHash) -> Result<(), Status> {
        if self.seen.contains(&lock_hash) {
            return Ok(());
        }
        if self.lock_hashes.len() >= u32_to_usize(MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES) {
            return Err(status_from_query_error(
                &QueryError::TransparentBalanceAddressCountExceeded {
                    requested: self.lock_hashes.len().saturating_add(1),
                    maximum: MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES,
                },
            ));
        }
        self.seen.insert(lock_hash);
        self.lock_hashes.push(lock_hash);
        Ok(())
    }
}

fn lightwalletd_balance_value_zat(
    balance: zinder_core::TransparentAddressBalance,
) -> Result<i64, Status> {
    i64::try_from(balance.confirmed_zat).map_err(|_| {
        Status::out_of_range(
            "transparent address balance exceeds the lightwalletd int64 balance field",
        )
    })
}

/// Backend contract unified under [`LightwalletdGrpcAdapter`]'s single
/// `CompactTxStreamer` and encoded-block trait implementations.
trait CompatBackend: SubtreeRootReads + Clone + Send + Sync + 'static {
    type BlockReads: CompactBlockReads;

    fn block_reads(&self) -> &Self::BlockReads;

    fn upstream_node_identity(&self) -> Option<zinder_source::NodeBuildIdentity>;

    fn advertises_transparent_address_support(&self, adapter_support: bool) -> bool;

    /// The schedule and post-quantum address support of one served state, for
    /// the `GetLightdInfo` flags. The state is `view`'s or a newer one, and
    /// support follows the rule that admits each lookup.
    fn served_network_upgrades(
        &self,
        adapter_support: bool,
        view: <Self::BlockReads as CompactBlockReads>::View,
    ) -> impl Future<Output = Result<ServedNetworkUpgrades, Status>> + Send;

    fn get_transaction(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: Request<lightwalletd::TxFilter>,
    ) -> impl Future<Output = Result<lightwalletd::RawTransaction, Status>> + Send;

    fn broadcast_transaction(
        &self,
        raw_transaction: RawTransactionBytes,
    ) -> impl Future<Output = Result<TransactionBroadcastOutcome, QueryError>> + Send;

    fn transparent_transactions(
        adapter: &LightwalletdGrpcAdapter<Self>,
        filter: lightwalletd::TransparentAddressBlockFilter,
    ) -> impl Future<Output = Result<GrpcStream<lightwalletd::RawTransaction>, Status>> + Send;

    fn transparent_balance(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: Request<lightwalletd::AddressList>,
    ) -> impl Future<Output = Result<lightwalletd::Balance, Status>> + Send;

    fn transparent_balance_stream(
        adapter: &LightwalletdGrpcAdapter<Self>,
        stream: tonic::Streaming<lightwalletd::Address>,
    ) -> impl Future<Output = Result<lightwalletd::Balance, Status>> + Send;

    fn tree_state(
        adapter: &LightwalletdGrpcAdapter<Self>,
        block: RequestedBlock,
    ) -> impl Future<Output = Result<lightwalletd::TreeState, Status>> + Send;

    fn latest_tree_state(
        &self,
    ) -> impl Future<Output = Result<lightwalletd::TreeState, Status>> + Send;

    fn capture_subtree_epoch(&self) -> impl Future<Output = Result<ChainEpoch, Status>> + Send;

    fn address_utxos(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: Request<lightwalletd::GetAddressUtxosArg>,
    ) -> impl Future<Output = Result<Response<lightwalletd::GetAddressUtxosReplyList>, Status>> + Send;

    fn address_utxos_stream(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: lightwalletd::GetAddressUtxosArg,
    ) -> impl Future<Output = Result<GrpcStream<lightwalletd::GetAddressUtxosReply>, Status>> + Send;

    fn standard_fee(
        &self,
    ) -> impl Future<Output = Result<Response<lightwalletd::StandardFee>, Status>> + Send;
}

impl<QueryApi> CompatBackend for QueryApi
where
    QueryApi: WalletQueryApi + Clone + Send + Sync + 'static,
{
    type BlockReads = Self;

    fn block_reads(&self) -> &Self::BlockReads {
        self
    }

    fn upstream_node_identity(&self) -> Option<zinder_source::NodeBuildIdentity> {
        WalletQueryApi::upstream_node_identity(self)
    }

    fn advertises_transparent_address_support(&self, adapter_support: bool) -> bool {
        adapter_support
    }

    async fn served_network_upgrades(
        &self,
        adapter_support: bool,
        view: WalletView,
    ) -> Result<ServedNetworkUpgrades, Status> {
        if let Some(mut served) = view.served_network_upgrades {
            served.serves_post_quantum_addresses &= adapter_support;
            return Ok(served);
        }
        admitted_network_upgrades(self, adapter_support).await
    }

    async fn get_transaction(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: Request<lightwalletd::TxFilter>,
    ) -> Result<lightwalletd::RawTransaction, Status> {
        let deadline = UnaryResponseDeadline::work_deadline(&request);
        let filter = request.into_inner();
        if filter.hash.is_empty() {
            return Err(Status::invalid_argument("GetTransaction: specify a txid"));
        }
        let transaction_id = decode_internal_transaction_id(&filter.hash)
            .map_err(|error| wire_decode_error_to_status(&error))?;
        if let (Some(epoch), Some(history_bounds)) = (
            adapter.query_api.current_chain_epoch(),
            adapter.query_api.canonical_history_bounds(),
        ) && let Some((location, bytes)) =
            adapter
                .settled_transactions
                .get(transaction_id, &epoch, history_bounds)
        {
            return Ok(lightwalletd::RawTransaction {
                data: bytes.to_vec(),
                height: u64::from(location.block_height.value()),
            });
        }
        let Some(first_read) = adapter
            .recapture_once("get_transaction", Some(deadline), || {
                read_wallet_transaction_at_view(adapter, transaction_id, deadline)
            })
            .await?
        else {
            return Err(canonical_transaction_timeout());
        };
        let canonical_miss = match first_read {
            CanonicalTransactionRead::Found(transaction) => return Ok(transaction),
            CanonicalTransactionRead::Missing(miss) => miss,
        };
        // A transaction the store does not hold may be in the mempool or in
        // a block above the held one, so no answer is current.
        adapter
            .block_methods
            .admit_chain_tip_answer("GetTransaction")?;
        adapter
            .pending_transaction(transaction_id, canonical_miss, deadline, |writer_epoch| {
                adapter.recover_transaction(
                    &adapter.query_api,
                    writer_epoch,
                    deadline,
                    |deadline| read_wallet_transaction_at_view(adapter, transaction_id, deadline),
                )
            })
            .await
    }

    async fn broadcast_transaction(
        &self,
        raw_transaction: RawTransactionBytes,
    ) -> Result<TransactionBroadcastOutcome, QueryError> {
        WalletQueryApi::broadcast_transaction(self, raw_transaction).await
    }

    async fn transparent_transactions(
        adapter: &LightwalletdGrpcAdapter<Self>,
        filter: lightwalletd::TransparentAddressBlockFilter,
    ) -> Result<GrpcStream<lightwalletd::RawTransaction>, Status> {
        adapter.transparent_history(&filter).await
    }

    async fn transparent_balance(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: Request<lightwalletd::AddressList>,
    ) -> Result<lightwalletd::Balance, Status> {
        let deadline = UnaryResponseDeadline::work_deadline(&request);
        let addresses = request.into_inner().addresses;
        adapter
            .compat_balance(
                stream::iter(addresses.into_iter().map(Ok)),
                ("get_taddress_balance", Some(deadline)),
            )
            .await
    }

    async fn transparent_balance_stream(
        adapter: &LightwalletdGrpcAdapter<Self>,
        stream: tonic::Streaming<lightwalletd::Address>,
    ) -> Result<lightwalletd::Balance, Status> {
        adapter
            .compat_balance(
                streamed_addresses(stream),
                ("get_taddress_balance_stream", None),
            )
            .await
    }

    async fn tree_state(
        adapter: &LightwalletdGrpcAdapter<Self>,
        block: RequestedBlock,
    ) -> Result<lightwalletd::TreeState, Status> {
        let tree_state = match block {
            RequestedBlock::Height(height) => adapter.tree_state_hex_for_height(height).await?,
            RequestedBlock::Hash(_) => {
                let view = adapter.query_api.capture_view().await?;
                reject_genesis_tree_state(block, view.network)?;
                let height = resolve_block_height(&adapter.query_api, &view, block)
                    .await
                    .map_err(|error| tree_state_block_lookup_status(&error))?;
                reject_future_tree_state_height(height, view.visible_tip_height)?;
                adapter
                    .query_api
                    .tree_state_hex_at(height, Some(view.id))
                    .await
                    .map_err(|error| tree_state_status(&error))?
            }
        };
        lightwalletd_tree_state_from_hex(tree_state)
    }

    async fn latest_tree_state(&self) -> Result<lightwalletd::TreeState, Status> {
        let tree_state = self
            .latest_tree_state_checkpoint_hex(None)
            .await
            .map_err(|error| tree_state_status(&error))?;
        lightwalletd_tree_state_from_hex(tree_state)
    }

    async fn capture_subtree_epoch(&self) -> Result<ChainEpoch, Status> {
        self.capture_ephemeral_view()
            .await
            .map(|view| view.chain_epoch)
    }

    async fn address_utxos(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: Request<lightwalletd::GetAddressUtxosArg>,
    ) -> Result<Response<lightwalletd::GetAddressUtxosReplyList>, Status> {
        let mut merge = adapter
            .address_utxo_merge(
                adapter.admit_utxo_request(request.into_inner())?,
                Some(adapter.response_limits.max_address_utxos),
            )
            .await?;
        let mut replies = Vec::new();
        while let Some(reply) = merge.next().await {
            replies.push(reply?);
        }
        Ok(Response::new(lightwalletd::GetAddressUtxosReplyList {
            address_utxos: replies,
        }))
    }

    async fn address_utxos_stream(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: lightwalletd::GetAddressUtxosArg,
    ) -> Result<GrpcStream<lightwalletd::GetAddressUtxosReply>, Status> {
        let response_limit =
            (request.max_entries != 0).then_some(adapter.response_limits.max_address_utxos);
        let merge = adapter
            .address_utxo_merge(adapter.admit_utxo_request(request)?, response_limit)
            .await?;
        Ok(spawn_response_stream(
            merge,
            ADDRESS_UTXO_STREAM_CHANNEL_CAPACITY,
        ))
    }

    async fn standard_fee(&self) -> Result<Response<lightwalletd::StandardFee>, Status> {
        standard_fee_response(WalletQueryApi::standard_fee(self).await)
    }
}

#[tonic::async_trait]
impl<Backend> lightwalletd::EncodedBlockRange for LightwalletdGrpcAdapter<Backend>
where
    Backend: CompatBackend,
{
    async fn get_encoded_block_range(
        &self,
        request: Request<lightwalletd::BlockRange>,
    ) -> Result<Response<lightwalletd::EncodedBlockRangeStream>, Status> {
        let request = request.into_inner();
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_range_tip(reads, "get_encoded_block_range", &request)
            .await?;
        self.recapture_once("get_encoded_block_range", None, || {
            self.block_methods
                .encoded_block_range(reads, &request, CompactBlockShape::for_range)
        })
        .await
        .map(Response::new)
    }

    fn supports_encoded_frames(&self) -> bool {
        true
    }

    async fn get_encoded_block_range_frames(
        &self,
        request: Request<lightwalletd::BlockRange>,
    ) -> Result<Response<lightwalletd::EncodedBlockFrameStream>, Status> {
        let request = request.into_inner();
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_range_tip(reads, "get_encoded_block_range", &request)
            .await?;
        self.recapture_once("get_encoded_block_range", None, || {
            self.block_methods.encoded_block_range_frames(
                reads,
                &request,
                CompactBlockShape::for_range,
            )
        })
        .await
        .map(Response::new)
    }
}

#[tonic::async_trait]
impl<Backend> lightwalletd::EncodedBlockRangeNullifiers for LightwalletdGrpcAdapter<Backend>
where
    Backend: CompatBackend,
{
    async fn get_encoded_block_range_nullifiers(
        &self,
        request: Request<lightwalletd::BlockRange>,
    ) -> Result<Response<lightwalletd::EncodedBlockRangeStream>, Status> {
        let request = request.into_inner();
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_range_tip(reads, "get_encoded_block_range_nullifiers", &request)
            .await?;
        self.recapture_once("get_encoded_block_range_nullifiers", None, || {
            self.block_methods.encoded_block_range(
                reads,
                &request,
                CompactBlockShape::for_nullifier_range,
            )
        })
        .await
        .map(Response::new)
    }

    fn supports_encoded_frames(&self) -> bool {
        true
    }

    async fn get_encoded_block_range_nullifier_frames(
        &self,
        request: Request<lightwalletd::BlockRange>,
    ) -> Result<Response<lightwalletd::EncodedBlockFrameStream>, Status> {
        let request = request.into_inner();
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_range_tip(reads, "get_encoded_block_range_nullifiers", &request)
            .await?;
        self.recapture_once("get_encoded_block_range_nullifiers", None, || {
            self.block_methods.encoded_block_range_frames(
                reads,
                &request,
                CompactBlockShape::for_nullifier_range,
            )
        })
        .await
        .map(Response::new)
    }
}

#[tonic::async_trait]
impl<Backend> lightwalletd::EncodedUnaryBlocks for LightwalletdGrpcAdapter<Backend>
where
    Backend: CompatBackend,
{
    async fn get_encoded_block(
        &self,
        request: Request<lightwalletd::BlockId>,
    ) -> Result<Response<EncodedBlock>, Status> {
        self.unary_block("get_block", &request, CompactBlockShape::FULL_BLOCK)
            .await?
            .into_encoded()
            .map(Response::new)
    }

    async fn get_encoded_block_nullifiers(
        &self,
        request: Request<lightwalletd::BlockId>,
    ) -> Result<Response<EncodedBlock>, Status> {
        self.unary_block(
            "get_block_nullifiers",
            &request,
            CompactBlockShape::BLOCK_NULLIFIERS,
        )
        .await?
        .into_encoded()
        .map(Response::new)
    }
}

#[tonic::async_trait]
impl<Backend> compact_tx_streamer_server::CompactTxStreamer for LightwalletdGrpcAdapter<Backend>
where
    Backend: CompatBackend,
{
    fn encoded_unary_blocks(&self) -> Option<&dyn lightwalletd::EncodedUnaryBlocks> {
        Some(self)
    }

    fn encoded_block_range(&self) -> Option<&dyn lightwalletd::EncodedBlockRange> {
        Some(self)
    }

    fn encoded_block_range_nullifiers(
        &self,
    ) -> Option<&dyn lightwalletd::EncodedBlockRangeNullifiers> {
        Some(self)
    }

    async fn get_latest_block(
        &self,
        request: Request<lightwalletd::ChainSpec>,
    ) -> Result<Response<lightwalletd::BlockId>, Status> {
        let deadline = UnaryResponseDeadline::work_deadline(&request);
        let reads = self.query_api.block_reads();
        self.recapture_once("get_latest_block", Some(deadline), || {
            self.block_methods.latest_block(reads)
        })
        .await
        .map(Response::new)
    }

    async fn get_block(
        &self,
        request: Request<lightwalletd::BlockId>,
    ) -> Result<Response<lightwalletd::CompactBlock>, Status> {
        self.unary_block("get_block", &request, CompactBlockShape::FULL_BLOCK)
            .await?
            .into_message()
            .map(Response::new)
    }

    async fn get_block_nullifiers(
        &self,
        request: Request<lightwalletd::BlockId>,
    ) -> Result<Response<lightwalletd::CompactBlock>, Status> {
        self.unary_block(
            "get_block_nullifiers",
            &request,
            CompactBlockShape::BLOCK_NULLIFIERS,
        )
        .await?
        .into_message()
        .map(Response::new)
    }

    type GetBlockRangeStream = GrpcStream<lightwalletd::CompactBlock>;

    async fn get_block_range(
        &self,
        request: Request<lightwalletd::BlockRange>,
    ) -> Result<Response<Self::GetBlockRangeStream>, Status> {
        let request = request.into_inner();
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_range_tip(reads, "get_block_range", &request)
            .await?;
        self.recapture_once("get_block_range", None, || {
            self.block_methods
                .block_range(reads, &request, CompactBlockShape::for_range)
        })
        .await
        .map(Response::new)
    }

    type GetBlockRangeNullifiersStream = GrpcStream<lightwalletd::CompactBlock>;

    async fn get_block_range_nullifiers(
        &self,
        request: Request<lightwalletd::BlockRange>,
    ) -> Result<Response<Self::GetBlockRangeNullifiersStream>, Status> {
        let request = request.into_inner();
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_range_tip(reads, "get_block_range_nullifiers", &request)
            .await?;
        self.recapture_once("get_block_range_nullifiers", None, || {
            self.block_methods
                .block_range(reads, &request, CompactBlockShape::for_nullifier_range)
        })
        .await
        .map(Response::new)
    }

    async fn get_transaction(
        &self,
        request: Request<lightwalletd::TxFilter>,
    ) -> Result<Response<lightwalletd::RawTransaction>, Status> {
        Backend::get_transaction(self, request)
            .await
            .map(Response::new)
    }

    async fn send_transaction(
        &self,
        request: Request<lightwalletd::RawTransaction>,
    ) -> Result<Response<lightwalletd::SendResponse>, Status> {
        let payload = request.into_inner().data;
        if payload.is_empty() {
            return Err(Status::invalid_argument("bad transaction data"));
        }
        let raw_transaction = RawTransactionBytes::new(payload);
        let broadcast_outcome = self
            .query_api
            .broadcast_transaction(raw_transaction)
            .await
            .map_err(|error| send_transaction_status(&error))?;
        Ok(Response::new(send_response_from_broadcast_outcome(
            broadcast_outcome,
        )))
    }

    type GetTaddressTxidsStream = GrpcStream<lightwalletd::RawTransaction>;

    async fn get_taddress_txids(
        &self,
        request: Request<lightwalletd::TransparentAddressBlockFilter>,
    ) -> Result<Response<Self::GetTaddressTxidsStream>, Status> {
        Backend::transparent_transactions(self, request.into_inner())
            .await
            .map(Response::new)
    }

    type GetTaddressTransactionsStream = GrpcStream<lightwalletd::RawTransaction>;

    async fn get_taddress_transactions(
        &self,
        request: Request<lightwalletd::TransparentAddressBlockFilter>,
    ) -> Result<Response<Self::GetTaddressTransactionsStream>, Status> {
        Backend::transparent_transactions(self, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn get_taddress_balance(
        &self,
        request: Request<lightwalletd::AddressList>,
    ) -> Result<Response<lightwalletd::Balance>, Status> {
        Backend::transparent_balance(self, request)
            .await
            .map(Response::new)
    }

    async fn get_taddress_balance_stream(
        &self,
        request: Request<tonic::Streaming<lightwalletd::Address>>,
    ) -> Result<Response<lightwalletd::Balance>, Status> {
        Backend::transparent_balance_stream(self, request.into_inner())
            .await
            .map(Response::new)
    }

    type GetMempoolTxStream = GrpcStream<lightwalletd::CompactTx>;

    async fn get_mempool_tx(
        &self,
        request: Request<lightwalletd::GetMempoolTxRequest>,
    ) -> Result<Response<Self::GetMempoolTxStream>, Status> {
        self.mempool_transactions(request).await
    }

    type GetMempoolStreamStream = GrpcStream<lightwalletd::RawTransaction>;

    async fn get_mempool_stream(
        &self,
        _request: Request<lightwalletd::Empty>,
    ) -> Result<Response<Self::GetMempoolStreamStream>, Status> {
        self.mempool_stream().await
    }

    async fn get_tree_state(
        &self,
        request: Request<lightwalletd::BlockId>,
    ) -> Result<Response<lightwalletd::TreeState>, Status> {
        let deadline = UnaryResponseDeadline::work_deadline(&request);
        let block = requested_block(&request.into_inner(), decode_rpc_block_hash_bytes)?;
        if let RequestedBlock::Height(height) = block {
            self.block_methods
                .await_tip(self.query_api.block_reads(), "get_tree_state", height)
                .await?;
        }
        self.recapture_once("get_tree_state", Some(deadline), || {
            Backend::tree_state(self, block)
        })
        .await
        .map(Response::new)
    }

    async fn get_latest_tree_state(
        &self,
        request: Request<lightwalletd::Empty>,
    ) -> Result<Response<lightwalletd::TreeState>, Status> {
        let deadline = UnaryResponseDeadline::work_deadline(&request);
        self.recapture_once("get_latest_tree_state", Some(deadline), || {
            self.query_api.latest_tree_state()
        })
        .await
        .map(Response::new)
    }

    type GetSubtreeRootsStream = GrpcStream<lightwalletd::SubtreeRoot>;

    async fn get_subtree_roots(
        &self,
        request: Request<lightwalletd::GetSubtreeRootsArg>,
    ) -> Result<Response<Self::GetSubtreeRootsStream>, Status> {
        let request = request.into_inner();
        self.recapture_once("get_subtree_roots", None, || {
            self.open_subtree_roots(&request)
        })
        .await
        .map(Response::new)
    }

    async fn get_address_utxos(
        &self,
        request: Request<lightwalletd::GetAddressUtxosArg>,
    ) -> Result<Response<lightwalletd::GetAddressUtxosReplyList>, Status> {
        Backend::address_utxos(self, request).await
    }

    type GetAddressUtxosStreamStream = GrpcStream<lightwalletd::GetAddressUtxosReply>;

    async fn get_address_utxos_stream(
        &self,
        request: Request<lightwalletd::GetAddressUtxosArg>,
    ) -> Result<Response<Self::GetAddressUtxosStreamStream>, Status> {
        Backend::address_utxos_stream(self, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn get_lightd_info(
        &self,
        request: Request<lightwalletd::Empty>,
    ) -> Result<Response<lightwalletd::LightdInfo>, Status> {
        let deadline = UnaryResponseDeadline::work_deadline(&request);
        let reads = self.query_api.block_reads();
        let taddr_support = self
            .query_api
            .advertises_transparent_address_support(self.wallet_address_index);
        let mut lightd_info = self
            .recapture_once("get_lightd_info", Some(deadline), || {
                self.block_methods
                    .lightd_info(reads, taddr_support, |view| {
                        self.query_api
                            .served_network_upgrades(self.wallet_address_index, view)
                    })
            })
            .await?;
        if let Some(node) = self.query_api.upstream_node_identity() {
            lightd_info.zcashd_build = node.build;
            lightd_info.zcashd_subversion = node.subversion;
        }
        if let Some(address) = &self.donation_address {
            lightd_info.donation_address = address.to_string();
        }
        Ok(Response::new(lightd_info))
    }

    async fn get_standard_fee(
        &self,
        _request: Request<lightwalletd::Empty>,
    ) -> Result<Response<lightwalletd::StandardFee>, Status> {
        self.query_api.standard_fee().await
    }

    async fn ping(
        &self,
        request: Request<lightwalletd::Duration>,
    ) -> Result<Response<lightwalletd::PingResponse>, Status> {
        self.ping
            .respond(request.into_inner())
            .await
            .map(Response::new)
    }
}

/// Where a server-streaming response produced by a reader task gets its
/// items, in response order.
trait ResponseSource: Send + 'static {
    /// One response message.
    type Message: Send + 'static;

    /// Reads the next message, or the status that ends the response, or
    /// `None` once the response is complete.
    fn next(&mut self) -> impl Future<Output = Option<Result<Self::Message, Status>>> + Send;
}

/// Returns a response that sends what `source` reads, at most `capacity`
/// messages ahead of the client, and spawns the task that reads it.
///
/// The response ends after the first status `source` returns, so a client
/// that received rows before a failure sees the failure as the response's
/// status. The task stops and drops `source` once the client drops the
/// response, even while a read is in progress.
fn spawn_response_stream<Source: ResponseSource>(
    mut source: Source,
    capacity: usize,
) -> GrpcStream<Source::Message> {
    let (messages, queued_messages) = tokio::sync::mpsc::channel(capacity);
    tokio::spawn(async move {
        // Reserving the slot before reading keeps the messages read but not
        // yet received within `capacity`.
        while let Ok(slot) = messages.reserve().await {
            let message = tokio::select! {
                biased;
                () = messages.closed() => return,
                message = source.next() => message,
            };
            let Some(message) = message else {
                return;
            };
            let is_terminal = message.is_err();
            slot.send(message);
            if is_terminal {
                return;
            }
        }
    });
    Box::pin(tokio_stream::wrappers::ReceiverStream::new(queued_messages))
}

/// One transparent address's mined transactions at one chain epoch.
///
/// Pages of history entries are read one at a time, with up to
/// [`TRANSPARENT_HISTORY_STREAM_CHANNEL_CAPACITY`] transaction reads in flight
/// or buffered ahead of the client.
struct TransparentHistory<QueryApi> {
    query_api: QueryApi,
    request: TransparentAddressTxIdsInRangeRequest,
    at_epoch_id: ChainEpochId,
    /// Keeps `at_epoch_id` readable for the stream's pinned pages.
    _hold: ChainEpochHold,
    transactions: TransactionsInOrder,
    /// For PQ history each body must match its pinned index entry.
    expected: Option<std::vec::IntoIter<TransparentAddressTxIndexArtifact>>,
    has_later_pages: bool,
}

type HistoryPermit = tokio::sync::mpsc::OwnedPermit<Result<lightwalletd::RawTransaction, Status>>;

struct HistoryPipeline {
    in_flight: futures_util::stream::FuturesOrdered<PendingHistoryRow>,
    refill: Option<zinder_query::CanonicalRefill>,
    permits: Vec<HistoryPermit>,
}

struct PendingHistoryRow {
    permit: Option<HistoryPermit>,
    pending: PendingTransaction,
    expected: Option<(ChainEpochId, TransparentAddressTxIndexArtifact)>,
}

impl Future for PendingHistoryRow {
    type Output = (HistoryPermit, Result<lightwalletd::RawTransaction, Status>);

    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let std::task::Poll::Ready(outcome) = Pin::new(&mut self.pending).poll(cx) else {
            return std::task::Poll::Pending;
        };
        let message = outcome
            .map_err(|error| forwarded_read_status(&error))
            .and_then(|response| {
                let mined = mined_transaction_from_status(response.status)?;
                let location = &mined.location;
                if let Some((epoch, entry)) = self.expected
                    && (response.chain_epoch.id != epoch
                        || entry.transaction_id != location.transaction_id
                        || entry.block_height != location.block_height
                        || entry.block_hash != location.block_hash
                        || entry.tx_index_in_block != location.tx_index_in_block)
                {
                    return Err(Status::data_loss(
                        "mined transaction disagrees with post-quantum history",
                    ));
                }
                raw_transaction_from_mined(mined)
            });
        let Some(permit) = self.permit.take() else {
            return std::task::Poll::Pending;
        };
        std::task::Poll::Ready((permit, message))
    }
}

struct CanonicalWriterSnapshot {
    tip: BlockId,
    store_healthy: bool,
}

async fn canonical_writer_snapshot(
    client: &mut CanonicalWriterStatusClient,
) -> Result<CanonicalWriterSnapshot, Status> {
    let status = client
        .fetch()
        .await
        .map_err(|_| Status::unavailable("canonical writer status unavailable"))?;
    let fence = status
        .fence
        .ok_or_else(|| Status::unavailable("canonical writer status omitted its fence"))?;
    let tip_hash = decode_internal_block_hash(&fence.visible_tip_hash)
        .map_err(|_| Status::unavailable("canonical writer status carried an invalid tip hash"))?;
    Ok(CanonicalWriterSnapshot {
        tip: BlockId::new(BlockHeight::new(fence.visible_tip_height), tip_hash),
        store_healthy: status.reorg_window_exceeded.is_none()
            && status.canonical_store_damaged.is_none(),
    })
}

async fn verify_post_quantum_end<QueryApi: WalletQueryApi>(
    query: &QueryApi,
    canonical_writer_status: Option<CanonicalWriterStatusClient>,
    end: BlockId,
) -> Result<(), Status> {
    let Some(mut client) = canonical_writer_status else {
        let current = query
            .block_id_by_selector(BlockSelector::Height(end.height), None)
            .await
            .map_err(|error| status_from_query_error(&error))?;
        if current.block_id != end {
            return Err(Status::unavailable(
                "post-quantum history end changed during the lookup",
            ));
        }
        return Ok(());
    };
    let writer = canonical_writer_snapshot(&mut client).await?;
    if !writer.store_healthy || writer.tip.height < end.height {
        return Err(Status::unavailable(
            "post-quantum history end changed during the lookup",
        ));
    }
    if writer.tip == end {
        return Ok(());
    }
    if writer.tip.height == end.height {
        return Err(Status::unavailable(
            "post-quantum history end changed during the lookup",
        ));
    }
    let current = query
        .block_id_by_selector(BlockSelector::Height(end.height), None)
        .await
        .map_err(|_| {
            Status::unavailable(
                "post-quantum history end cannot be verified against the current canonical chain",
            )
        })?;
    let pair_tip = BlockId::new(
        current.chain_epoch.visible_tip_height,
        current.chain_epoch.visible_tip_hash,
    );
    if pair_tip == writer.tip {
        if current.block_id != end {
            return Err(Status::unavailable(
                "post-quantum history end changed during the lookup",
            ));
        }
        return Ok(());
    }
    if end.height <= current.chain_epoch.settled_tip_height && current.block_id == end {
        return Ok(());
    }
    Err(Status::unavailable(
        "post-quantum history end cannot be verified against the current canonical chain",
    ))
}

impl<QueryApi> TransparentHistory<QueryApi>
where
    QueryApi: WalletQueryApi + Clone + Send + Sync + 'static,
{
    async fn start(
        query_api: QueryApi,
        request: Option<TransparentAddressTxIdsInRangeRequest>,
        (at_epoch_id, hold): (ChainEpochId, ChainEpochHold),
        pq_end: Option<BlockId>,
        canonical_writer_status: Option<CanonicalWriterStatusClient>,
    ) -> Result<GrpcStream<lightwalletd::RawTransaction>, Status> {
        let mut history = if let Some(request) = request {
            let mut history = Self {
                query_api: query_api.clone(),
                request,
                at_epoch_id,
                _hold: hold,
                transactions: TransactionsInOrder::empty(),
                expected: pq_end.map(|_| std::vec::IntoIter::default()),
                has_later_pages: true,
            };
            history.read_page().await?;
            (history.transactions.has_remaining() || history.has_later_pages).then_some(history)
        } else {
            None
        };

        let Some(active) = history.take() else {
            let Some(end) = pq_end else {
                return Ok(Box::pin(stream::iter(std::iter::empty())));
            };
            return Ok(Box::pin(futures_util::stream::try_unfold(
                Some((query_api, canonical_writer_status)),
                move |state| async move {
                    if let Some((query, writer_status)) = state {
                        verify_post_quantum_end(&query, writer_status, end).await?;
                    }
                    Ok(None)
                },
            )));
        };

        let (messages, rows) =
            tokio::sync::mpsc::channel(TRANSPARENT_HISTORY_STREAM_CHANNEL_CAPACITY);
        let producer = tokio::spawn(async move {
            let mut active = active;
            active.stream_into(messages).await;
        });

        let Some(end) = pq_end else {
            return Ok(Box::pin(tokio_stream::wrappers::ReceiverStream::new(rows)));
        };

        // Recheck H only once the consumer drains the last buffered row,
        // even for an empty index page. An extension above H is harmless when
        // verified against the current canonical chain.
        Ok(Box::pin(futures_util::stream::try_unfold(
            (rows, Some(producer), query_api, canonical_writer_status),
            move |(mut rows, producer, query, writer_status)| async move {
                if let Some(row) = rows.recv().await {
                    return Ok(Some((row?, (rows, producer, query, writer_status))));
                }
                if let Some(task) = producer {
                    task.await.map_err(|_| {
                        Status::unavailable("post-quantum history read interrupted")
                    })?;
                }
                verify_post_quantum_end(&query, writer_status, end).await?;
                Ok(None)
            },
        )))
    }

    async fn read_page(&mut self) -> Result<(), Status> {
        let response = self
            .query_api
            .transparent_address_tx_ids_in_range(self.request.clone(), Some(self.at_epoch_id))
            .await
            .map_err(|error| status_from_query_error(&error))?;
        self.has_later_pages = response.next_cursor.is_some();
        self.request.from_cursor = response.next_cursor;
        if self.expected.is_some() {
            let heights = self.request.start_height..=self.request.end_height;
            if response.chain_epoch.id != self.at_epoch_id
                || response.chain_epoch.visible_tip_height < self.request.end_height
                || response.artifacts.iter().any(|entry| {
                    entry.lock_hash != self.request.lock_hash
                        || entry.block_height.value() == 0
                        || !heights.contains(&entry.block_height)
                })
            {
                return Err(Status::unavailable(
                    "post-quantum history is outside the pinned range",
                ));
            }
        }
        if response.artifacts.is_empty() {
            self.transactions = TransactionsInOrder::empty();
            return Ok(());
        }
        let transaction_ids: Vec<TransactionId> = response
            .artifacts
            .iter()
            .map(|artifact| artifact.transaction_id)
            .collect();
        if let Some(expected) = &mut self.expected {
            *expected = response.artifacts.into_iter();
        }
        self.transactions = self
            .query_api
            .transactions_in_order(transaction_ids, Some(self.at_epoch_id))
            .await
            .map_err(|error| status_from_query_error(&error))?;
        Ok(())
    }

    async fn stream_into(
        &mut self,
        messages: tokio::sync::mpsc::Sender<Result<lightwalletd::RawTransaction, Status>>,
    ) {
        let mut pipeline = HistoryPipeline {
            in_flight: futures_util::stream::FuturesOrdered::new(),
            refill: None,
            permits: Vec::with_capacity(TRANSPARENT_HISTORY_STREAM_CHANNEL_CAPACITY),
        };
        loop {
            let window_cap = self.max_window();
            self.fill_window(&messages, window_cap, &mut pipeline);
            if pipeline.in_flight.is_empty()
                && pipeline.refill.is_none()
                && !self.transactions.has_remaining()
            {
                if !self.has_later_pages {
                    return;
                }
                if !self.advance_page(&messages, &mut pipeline.permits).await {
                    return;
                }
                continue;
            }
            let need_permit = pipeline.in_flight.len() + pipeline.permits.len() < window_cap
                && pipeline.permits.is_empty()
                && (self.transactions.can_take_ready()
                    || (pipeline.refill.is_none() && self.transactions.needs_refill()));
            tokio::select! {
                biased;
                () = messages.closed() => return,
                completed = pipeline.in_flight.next(), if !pipeline.in_flight.is_empty() => {
                    if let Some((permit, message)) = completed {
                        let is_terminal = message.is_err();
                        permit.send(message);
                        if is_terminal {
                            return;
                        }
                    }
                }
                completed_refill = poll_optional_refill(&mut pipeline.refill), if pipeline.refill.is_some() => {
                    self.transactions.apply_refill(completed_refill);
                }
                reserved = messages.clone().reserve_owned(), if need_permit => {
                    let Ok(permit) = reserved else {
                        return;
                    };
                    pipeline.permits.push(permit);
                }
            }
        }
    }

    fn max_window(&self) -> usize {
        if !self.transactions.has_remaining() {
            return 0;
        }
        self.transactions
            .max_in_flight()
            .clamp(1, TRANSPARENT_HISTORY_STREAM_CHANNEL_CAPACITY)
    }

    fn fill_window(
        &mut self,
        messages: &tokio::sync::mpsc::Sender<Result<lightwalletd::RawTransaction, Status>>,
        window_cap: usize,
        pipeline: &mut HistoryPipeline,
    ) {
        while pipeline.in_flight.len() < window_cap && self.transactions.has_remaining() {
            while pipeline.in_flight.len() + pipeline.permits.len() < window_cap {
                let Ok(permit) = messages.clone().try_reserve_owned() else {
                    break;
                };
                pipeline.permits.push(permit);
            }
            if pipeline.permits.is_empty() {
                break;
            }
            let ready = self.transactions.take_ready(pipeline.permits.len());
            if !ready.is_empty() {
                let started = ready.len();
                for (permit, pending) in pipeline.permits.drain(..started).zip(ready) {
                    let expected = self
                        .expected
                        .as_mut()
                        .and_then(Iterator::next)
                        .map(|entry| (self.at_epoch_id, entry));
                    pipeline.in_flight.push_back(PendingHistoryRow {
                        permit: Some(permit),
                        pending,
                        expected,
                    });
                }
                continue;
            }
            if pipeline.refill.is_none() && self.transactions.needs_refill() {
                pipeline.refill = self.transactions.start_refill(pipeline.permits.len());
            }
            break;
        }
        if !self.transactions.has_remaining() {
            pipeline.permits.truncate(usize::from(self.has_later_pages));
        }
    }

    async fn advance_page(
        &mut self,
        messages: &tokio::sync::mpsc::Sender<Result<lightwalletd::RawTransaction, Status>>,
        permits: &mut Vec<HistoryPermit>,
    ) -> bool {
        let permit = if let Some(permit) = permits.pop() {
            permit
        } else {
            let Ok(permit) = messages.clone().reserve_owned().await else {
                return false;
            };
            permit
        };
        let page_outcome = tokio::select! {
            biased;
            () = messages.closed() => return false,
            outcome = self.read_page() => outcome,
        };
        match page_outcome {
            Ok(()) => {
                permits.push(permit);
                true
            }
            Err(status) => {
                self.has_later_pages = false;
                permit.send(Err(status));
                false
            }
        }
    }
}

async fn poll_optional_refill(
    refill: &mut Option<zinder_query::CanonicalRefill>,
) -> zinder_query::CompletedCanonicalRefill {
    let Some(active) = refill.as_mut() else {
        return std::future::pending().await;
    };
    let completed = active.await;
    *refill = None;
    completed
}

trait SubtreeRootReads: Send + Sync + 'static {
    fn read_subtree_roots(
        &self,
        range: SubtreeRootRange,
        epoch: ChainEpoch,
    ) -> impl Future<Output = Result<SubtreeRoots, QueryError>> + Send;
}

impl<Query: WalletQueryApi> SubtreeRootReads for Query {
    async fn read_subtree_roots(
        &self,
        range: SubtreeRootRange,
        epoch: ChainEpoch,
    ) -> Result<SubtreeRoots, QueryError> {
        self.subtree_roots_on_branch(range, epoch).await
    }
}

struct CachedSubtreeRoots {
    network: Network,
    last_epoch_id: ChainEpochId,
    settled_tip: BlockId,
    populated_epoch_id: ChainEpochId,
    populated_pin: VisibleTipPin,
    all_settled_when_cached: bool,
    roots: Arc<[lightwalletd::SubtreeRoot]>,
}

/// Bounded cache of completed subtree roots, keeping at most one entry per
/// shielded protocol.
///
/// When every cached root completed at or below the settled tip, the entry
/// survives forward tip advances on the same settled lineage and invalidates
/// only on lineage or reorg mismatch or when a new subtree completes. Entries
/// containing an unsettled root are served only for their opening epoch and
/// visible tip pin.
#[derive(Clone, Default)]
struct SubtreeRootsCache {
    entries: Arc<parking_lot::Mutex<HashMap<ShieldedProtocol, CachedSubtreeRoots>>>,
}

impl SubtreeRootsCache {
    fn get(
        &self,
        epoch: &ChainEpoch,
        protocol: ShieldedProtocol,
    ) -> Option<Arc<[lightwalletd::SubtreeRoot]>> {
        let total = usize::try_from(epoch.tip_metadata.completed_subtree_count(protocol))
            .unwrap_or(usize::MAX);
        let settled_tip = BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash);
        let mut entries = self.entries.lock();
        let entry = entries.get_mut(&protocol)?;

        let exact_match = (entry.network, entry.populated_epoch_id, entry.populated_pin)
            == (epoch.network, epoch.id, epoch.pin());
        if exact_match {
            let roots = (entry.roots.len() == total).then(|| Arc::clone(&entry.roots));
            drop(entries);
            return roots;
        }

        if entry.network != epoch.network {
            entries.remove(&protocol);
            drop(entries);
            return None;
        }

        if epoch.id < entry.last_epoch_id {
            // Concurrent reader holding an older epoch: never wipe or regress
            // the newer cache entry.
            drop(entries);
            return None;
        }

        let settled_advanced = settled_tip.height > entry.settled_tip.height
            || (settled_tip.height == entry.settled_tip.height
                && settled_tip.hash == entry.settled_tip.hash);
        let same_epoch_different_pin =
            epoch.id == entry.populated_epoch_id && epoch.pin() != entry.populated_pin;
        if !settled_advanced || same_epoch_different_pin {
            entries.remove(&protocol);
            drop(entries);
            return None;
        }

        entry.last_epoch_id = epoch.id;
        entry.settled_tip = settled_tip;

        let roots = (entry.all_settled_when_cached && entry.roots.len() == total)
            .then(|| Arc::clone(&entry.roots));
        drop(entries);
        roots
    }

    fn insert(
        &self,
        epoch: &ChainEpoch,
        protocol: ShieldedProtocol,
        roots: Arc<[lightwalletd::SubtreeRoot]>,
    ) {
        if roots.len() > usize::try_from(EAGER_SUBTREE_ROOT_CACHE_MAX_ENTRIES).unwrap_or(usize::MAX)
        {
            return;
        }
        let settled_tip = BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash);
        let max_completing_height = roots
            .iter()
            .map(|root| root.completing_block_height)
            .max()
            .unwrap_or(0);
        let all_settled_when_cached =
            max_completing_height <= u64::from(epoch.settled_tip_height.value());
        let mut entries = self.entries.lock();
        if let Some(existing) = entries.get(&protocol)
            && existing.network == epoch.network
            && epoch.id < existing.last_epoch_id
            && settled_tip.height <= existing.settled_tip.height
        {
            return;
        }
        entries.insert(
            protocol,
            CachedSubtreeRoots {
                network: epoch.network,
                last_epoch_id: epoch.id,
                settled_tip,
                populated_epoch_id: epoch.id,
                populated_pin: epoch.pin(),
                all_settled_when_cached,
                roots,
            },
        );
    }
}

/// Maximum completed subtree roots retained in [`SubtreeRootsCache`] per
/// shielded protocol, sized above Mainnet Sapling's subtree count.
const EAGER_SUBTREE_ROOT_CACHE_MAX_ENTRIES: u32 = 16_384;

/// Default byte budget for [`SettledTransactionCache`], matching
/// `SETTLED_UNARY_BLOCK_CACHE_MAX_BYTES`.
const SETTLED_TRANSACTION_CACHE_DEFAULT_BYTES: usize = 16 * 1024 * 1024;
const SETTLED_TRANSACTION_CACHE_MAX_ENTRIES: NonZeroUsize =
    NonZeroUsize::MIN.saturating_add(16_383);
const SETTLED_TRANSACTION_CACHE_ENTRY_OVERHEAD: usize =
    size_of::<TransactionId>() + size_of::<(usize, TransactionLocation, Arc<[u8]>)>() + 64;

struct SettledTransactionCacheState {
    lineage: Option<SettledCacheLineage>,
    entries: LruCache<TransactionId, (usize, TransactionLocation, Arc<[u8]>)>,
    max_entries: NonZeroUsize,
    bytes: usize,
}

impl SettledTransactionCacheState {
    fn new(max_entries: NonZeroUsize) -> Self {
        Self {
            lineage: None,
            entries: LruCache::new(max_entries),
            max_entries,
            bytes: 0,
        }
    }

    fn reconcile_lineage(
        &mut self,
        epoch: &ChainEpoch,
        history_bounds: CanonicalHistoryBounds,
    ) -> LineageDisposition {
        let entries = &mut self.entries;
        let bytes = &mut self.bytes;
        SettledCacheLineage::reconcile(&mut self.lineage, epoch, history_bounds, || {
            entries.clear();
            *bytes = 0;
        })
    }
}

/// Entry- and byte-bounded LRU cache mapping settled `TransactionId`s to
/// `(TransactionLocation, Arc<[u8]>)`, shared across both `wallet` and
/// `light-wallet` adapters on [`LightwalletdGrpcAdapter`].
///
/// Only transactions at or below `epoch.settled_tip_height` and within the
/// store's retained history bounds are cached, so unsettled heights remain
/// strictly validated on every request.
#[derive(Clone)]
pub(crate) struct SettledTransactionCache {
    state: Arc<parking_lot::Mutex<SettledTransactionCacheState>>,
    capacity: usize,
}

impl Default for SettledTransactionCache {
    fn default() -> Self {
        Self::new(SETTLED_TRANSACTION_CACHE_DEFAULT_BYTES)
    }
}

impl SettledTransactionCache {
    pub(crate) fn new(capacity: usize) -> Self {
        Self::with_limits(SETTLED_TRANSACTION_CACHE_MAX_ENTRIES, capacity)
    }

    fn with_limits(max_entries: NonZeroUsize, capacity: usize) -> Self {
        Self {
            state: Arc::new(parking_lot::Mutex::new(SettledTransactionCacheState::new(
                max_entries,
            ))),
            capacity,
        }
    }

    pub(crate) fn get(
        &self,
        id: TransactionId,
        epoch: &ChainEpoch,
        history_bounds: CanonicalHistoryBounds,
    ) -> Option<(TransactionLocation, Arc<[u8]>)> {
        if self.capacity == 0 {
            return None;
        }
        let mut state = self.state.lock();
        let readable_through = match state.reconcile_lineage(epoch, history_bounds) {
            LineageDisposition::Current => epoch.settled_tip_height,
            LineageDisposition::StaleReadOnly { readable_through } => readable_through,
            LineageDisposition::Bypass => return None,
        };
        let found = state.entries.get(&id).and_then(|(_, location, bytes)| {
            if location.block_height > readable_through
                || history_bounds.intentionally_excludes(location.block_height)
            {
                return None;
            }
            Some((*location, Arc::clone(bytes)))
        });
        drop(state);
        found
    }

    pub(crate) fn insert(
        &self,
        id: TransactionId,
        location: TransactionLocation,
        bytes: Arc<[u8]>,
        lineage: (&ChainEpoch, CanonicalHistoryBounds),
    ) {
        let (epoch, history_bounds) = lineage;
        let height = location.block_height;
        let entry_bytes = bytes
            .len()
            .saturating_add(SETTLED_TRANSACTION_CACHE_ENTRY_OVERHEAD);
        if self.capacity == 0
            || bytes.is_empty()
            || entry_bytes > self.capacity
            || height > epoch.settled_tip_height
            || history_bounds.intentionally_excludes(height)
        {
            return;
        }
        let mut state = self.state.lock();
        if state.reconcile_lineage(epoch, history_bounds) != LineageDisposition::Current {
            return;
        }
        if let Some((old_bytes, _, _)) = state.entries.pop(&id) {
            state.bytes = state.bytes.saturating_sub(old_bytes);
        }
        let max_entries = state.max_entries.get();
        while state.entries.len() >= max_entries
            || state.bytes.saturating_add(entry_bytes) > self.capacity
        {
            let Some((_, (evicted_bytes, _, _))) = state.entries.pop_lru() else {
                break;
            };
            state.bytes = state.bytes.saturating_sub(evicted_bytes);
        }
        state.bytes = state.bytes.saturating_add(entry_bytes);
        let _ = state.entries.put(id, (entry_bytes, location, bytes));
    }
}

async fn load_all_subtree_roots<QueryApi: SubtreeRootReads>(
    query_api: &QueryApi,
    epoch: ChainEpoch,
    protocol: ShieldedProtocol,
    total: u32,
    page_limit: NonZeroU32,
) -> Result<Arc<[lightwalletd::SubtreeRoot]>, Status> {
    let page_limit = page_limit.min(MAX_SUBTREE_ROOT_PAGE_SIZE);
    let mut collected = Vec::with_capacity(usize::try_from(total).unwrap_or(0));
    let mut next_index = 0_u32;
    let mut remaining = total;
    while let Some(count) = NonZeroU32::new(remaining) {
        let page_entries = count.min(page_limit);
        let response = query_api
            .read_subtree_roots(
                SubtreeRootRange::new(protocol, SubtreeRootIndex::new(next_index), page_entries),
                epoch,
            )
            .await
            .map_err(|error| subtree_roots_status(&error))?;
        let received = u32::try_from(response.subtree_roots.len())
            .map_err(|_| Status::internal("native subtree_roots page length exceeds u32"))?;
        if received == 0 {
            break;
        }
        collected.extend(lightwalletd_subtree_roots(&response));
        remaining = remaining.saturating_sub(received);
        let Some(advanced) = next_index.checked_add(received) else {
            break;
        };
        if received < page_entries.get() {
            break;
        }
        next_index = advanced;
    }
    Ok(Arc::from(collected))
}

fn inline_subtree_roots_stream(
    roots: Arc<[lightwalletd::SubtreeRoot]>,
    start_index: u32,
    max_entries: u32,
) -> GrpcStream<lightwalletd::SubtreeRoot> {
    let start = usize::try_from(start_index)
        .unwrap_or(usize::MAX)
        .min(roots.len());
    let available = roots.len().saturating_sub(start);
    let count = if max_entries == 0 {
        available
    } else {
        usize::try_from(max_entries)
            .unwrap_or(usize::MAX)
            .min(available)
    };
    Box::pin(stream::iter(
        (start..start + count).map(move |index| Ok(roots[index].clone())),
    ))
}

/// One protocol's subtree roots as of the opening tip, read in bounded pages.
///
/// `start` reads the first page, so argument and retained-history-floor
/// failures surface before the response stream opens.
struct SubtreeRootsStream<QueryApi> {
    query_api: QueryApi,
    protocol: ShieldedProtocol,
    epoch: ChainEpoch,
    /// Index of the next root to read, or `None` once the stream is complete.
    next_index: Option<u32>,
    /// Roots still to return, bounded by the opening tip and the request limit.
    remaining: u32,
    page_limit: NonZeroU32,
    page: std::vec::IntoIter<lightwalletd::SubtreeRoot>,
    cache: SubtreeRootsCache,
    /// Accumulates all completed roots when a cold request reads from index 0
    /// through the full completed count, publishing to `cache` only on a clean
    /// completion.
    full_collection: Option<(usize, Vec<lightwalletd::SubtreeRoot>)>,
}

impl<QueryApi> SubtreeRootsStream<QueryApi>
where
    QueryApi: SubtreeRootReads,
{
    async fn start(
        query_api: QueryApi,
        target: (ChainEpoch, ShieldedProtocol),
        request: &lightwalletd::GetSubtreeRootsArg,
        page_limit: NonZeroU32,
        cache: SubtreeRootsCache,
    ) -> Result<Self, Status> {
        let (epoch, protocol) = target;
        let total = epoch.tip_metadata.completed_subtree_count(protocol);
        let available = total.saturating_sub(request.start_index);
        let remaining = if request.max_entries == 0 {
            available
        } else {
            request.max_entries.min(available)
        };
        let full_collection = (request.start_index == 0
            && remaining == total
            && total <= EAGER_SUBTREE_ROOT_CACHE_MAX_ENTRIES)
            .then(|| {
                let expected = usize::try_from(total).unwrap_or(0);
                (expected, Vec::with_capacity(expected))
            });
        let mut stream = Self {
            query_api,
            protocol,
            epoch,
            next_index: Some(request.start_index),
            remaining,
            page_limit: page_limit.min(MAX_SUBTREE_ROOT_PAGE_SIZE),
            page: Vec::new().into_iter(),
            cache,
            full_collection,
        };
        stream.read_next_page().await?;
        Ok(stream)
    }

    async fn read_next_page(&mut self) -> Result<(), Status> {
        let (Some(start_index), Some(remaining)) =
            (self.next_index, NonZeroU32::new(self.remaining))
        else {
            self.next_index = None;
            if let Some((expected, collected)) = self.full_collection.take()
                && collected.len() == expected
            {
                self.cache
                    .insert(&self.epoch, self.protocol, Arc::from(collected));
            }
            return Ok(());
        };
        let page_entries = remaining.min(self.page_limit);
        let subtree_roots = self
            .query_api
            .read_subtree_roots(
                SubtreeRootRange::new(
                    self.protocol,
                    SubtreeRootIndex::new(start_index),
                    page_entries,
                ),
                self.epoch,
            )
            .await
            .map_err(|error| subtree_roots_status(&error))?;
        let received = u32::try_from(subtree_roots.subtree_roots.len())
            .map_err(|_| Status::internal("native subtree_roots page length exceeds u32"))?;

        self.remaining = self.remaining.saturating_sub(received);
        self.next_index = start_index
            .checked_add(received)
            .filter(|_| received >= page_entries.get() && self.remaining > 0);
        let page_roots = lightwalletd_subtree_roots(&subtree_roots);
        if let Some((expected, collected)) = &mut self.full_collection {
            collected.extend(page_roots.iter().cloned());
            if self.next_index.is_none() {
                let completed = std::mem::take(collected);
                if completed.len() == *expected {
                    self.cache
                        .insert(&self.epoch, self.protocol, Arc::from(completed));
                }
                self.full_collection = None;
            }
        }
        self.page = page_roots.into_iter();
        Ok(())
    }
}

impl<QueryApi> ResponseSource for SubtreeRootsStream<QueryApi>
where
    QueryApi: SubtreeRootReads,
{
    type Message = lightwalletd::SubtreeRoot;

    async fn next(&mut self) -> Option<Result<Self::Message, Status>> {
        loop {
            if let Some(root) = self.page.next() {
                return Some(Ok(root));
            }
            self.next_index?;
            if let Err(status) = self.read_next_page().await {
                self.next_index = None;
                return Some(Err(status));
            }
        }
    }
}

fn address_utxo_page_share(distinct_addresses: usize) -> NonZeroU16 {
    let share = ADDRESS_UTXO_STORAGE_PAGE_BUDGET / distinct_addresses.max(1);
    NonZeroU16::new(u16::try_from(share).unwrap_or(u16::MAX))
        .unwrap_or(NonZeroU16::MIN)
        .min(TRANSPARENT_UNSPENT_OUTPUT_PAGE_SIZE)
}

/// The first page size of every address stream of a bounded UTXO request that lists
/// `distinct_addresses` distinct addresses and targets `max_entries` rows.
///
/// Each address gets an even share of [`ADDRESS_UTXO_STORAGE_PAGE_BUDGET`],
/// capped at the 1,024-output page and at `max_entries`, but never fewer than
/// [`ADDRESS_UTXO_MIN_FIRST_PAGE_SIZE`] outputs. A request of up to eight
/// addresses with at most 1,024 outputs each then reads each address in one
/// page, and a request of many addresses keeps small first pages.
fn address_utxo_first_page_size(
    distinct_addresses: usize,
    max_entries: Option<usize>,
) -> NonZeroU16 {
    let share = usize::from(address_utxo_page_share(distinct_addresses).get());
    let wanted = max_entries.map_or(share, |max_entries| share.min(max_entries));
    NonZeroU16::new(u16::try_from(wanted).unwrap_or(u16::MAX))
        .unwrap_or(NonZeroU16::MIN)
        .max(ADDRESS_UTXO_MIN_FIRST_PAGE_SIZE)
}

/// An epoch-bound merge of on-demand address streams.
///
/// The storage index orders by height and outpoint. The merge stages one
/// height at a time and sorts it by transaction position.
struct AddressUtxoMerge {
    hold: ChainEpochHold,
    addresses: Vec<MergedAddress>,
    next_outputs: BinaryHeap<Reverse<NextAddressUtxo>>,
    current_height: std::vec::IntoIter<NextAddressUtxo>,
    page_entry_limit: Option<usize>,
    budget: Option<AddressUtxoResponseBudget>,
    ended: bool,
}

/// One distinct address of an [`AddressUtxoMerge`].
struct MergedAddress {
    address: String,
    outputs: TransparentAddressUnspentOutputs,
}

/// The next output of one address in an [`AddressUtxoMerge`].
struct NextAddressUtxo {
    reply: lightwalletd::GetAddressUtxosReply,
    address_position: usize,
    tx_index: u32,
}

impl NextAddressUtxo {
    const fn merge_key(&self) -> (u64, usize) {
        (self.reply.height, self.address_position)
    }

    fn block_order_key(&self) -> (u32, i32, &[u8]) {
        (self.tx_index, self.reply.index, self.reply.txid.as_slice())
    }
}

impl PartialEq for NextAddressUtxo {
    fn eq(&self, other: &Self) -> bool {
        self.merge_key() == other.merge_key()
    }
}

impl Eq for NextAddressUtxo {}

impl PartialOrd for NextAddressUtxo {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for NextAddressUtxo {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.merge_key().cmp(&other.merge_key())
    }
}

impl AddressUtxoMerge {
    fn new(max_entries: Option<usize>, response_limit: Option<usize>) -> Self {
        Self {
            hold: ChainEpochHold::default(),
            addresses: Vec::new(),
            next_outputs: BinaryHeap::new(),
            current_height: Vec::new().into_iter(),
            page_entry_limit: max_entries
                .zip(response_limit)
                .map(|(requested, hard_limit)| requested.min(hard_limit)),
            budget: response_limit.map(AddressUtxoResponseBudget::new),
            ended: false,
        }
    }

    /// Adds one distinct address. Its outputs are read from
    /// [`Self::read_first_outputs`] on.
    fn add_address(&mut self, address: String, outputs: TransparentAddressUnspentOutputs) {
        self.addresses.push(MergedAddress { address, outputs });
    }

    /// Reads the first output of every added address, up to
    /// [`ADDRESS_UTXO_FIRST_READ_CONCURRENCY`] reads at once, in request
    /// order. The first address in request order whose read or reply fails
    /// fails the request at once, and the reads still in progress stop.
    async fn read_first_outputs(&mut self) -> Result<(), Status> {
        let address_count = self.addresses.len();
        // Collected first, so the stream type names no closure: a closure over
        // the borrowed streams would make the handler future fail the `Send`
        // bound for every lifetime. Each read starts only when polled.
        let reads: Vec<_> = self
            .addresses
            .iter_mut()
            .map(|merged| async move {
                let next = merged.outputs.next_with_tx_index().await;
                next_address_utxo_reply(&merged.address, next)
            })
            .collect();
        let replies = {
            let mut firsts = std::pin::pin!(futures_util::StreamExt::buffered(
                stream::iter(reads),
                ADDRESS_UTXO_FIRST_READ_CONCURRENCY,
            ));
            let mut replies = Vec::with_capacity(address_count);
            while let Some(first) = firsts.next().await {
                replies.push(first?);
            }
            replies
        };
        for (address_position, reply) in replies.into_iter().enumerate() {
            self.queue_next_output(address_position, reply);
        }
        Ok(())
    }

    async fn read_next_output(&mut self, address_position: usize) -> Result<(), Status> {
        let Some(merged) = self.addresses.get_mut(address_position) else {
            return Ok(());
        };
        let next = merged.outputs.next_with_tx_index().await;
        let reply = next_address_utxo_reply(&merged.address, next)?;
        self.queue_next_output(address_position, reply);
        Ok(())
    }

    /// Queues the reply for the output an address's stream yielded next, if
    /// any, for the merge.
    fn queue_next_output(
        &mut self,
        address_position: usize,
        reply: Option<(u32, lightwalletd::GetAddressUtxosReply)>,
    ) {
        if let Some((tx_index, reply)) = reply {
            self.next_outputs.push(Reverse(NextAddressUtxo {
                reply,
                address_position,
                tx_index,
            }));
        }
    }

    async fn read_height(&mut self) -> Result<Vec<NextAddressUtxo>, Status> {
        let Some(Reverse(first)) = self.next_outputs.peek() else {
            return Ok(Vec::new());
        };
        let height = first.reply.height;
        let first_height = self
            .budget
            .as_ref()
            .is_some_and(|budget| budget.entries == 0);
        let mut outputs = Vec::new();
        while let Some(Reverse(next_output)) = self
            .next_outputs
            .peek_mut()
            .filter(|next_output| next_output.0.reply.height == height)
            .map(PeekMut::pop)
        {
            if let Some(budget) = &mut self.budget {
                if !first_height && self.page_entry_limit == Some(budget.entries) {
                    self.ended = true;
                    return Ok(Vec::new());
                }
                if let Err(status) = budget.record(&next_output.reply) {
                    if first_height || self.page_entry_limit.is_none() {
                        return Err(status);
                    }
                    self.ended = true;
                    return Ok(Vec::new());
                }
            } else if outputs.len() == MAX_TRANSPARENT_OUTPUTS_PER_BLOCK {
                return Err(Status::data_loss(
                    "wallet projection exceeds the transparent output limit for one block",
                ));
            }
            self.read_next_output(next_output.address_position).await?;
            outputs.push(next_output);
        }
        if first_height
            && self
                .page_entry_limit
                .is_some_and(|limit| outputs.len() > limit)
        {
            return Err(address_utxo_height_limit_exceeded(height, outputs.len()));
        }
        outputs
            .sort_unstable_by(|left, right| left.block_order_key().cmp(&right.block_order_key()));
        Ok(outputs)
    }
}

/// Converts the output an address's UTXO stream yielded next, if any, into
/// the reply for `address` and the position of its transaction in the block.
fn next_address_utxo_reply(
    address: &str,
    next: Option<Result<(u32, TransparentUnspentOutput), QueryError>>,
) -> Result<Option<(u32, lightwalletd::GetAddressUtxosReply)>, Status> {
    match next {
        Some(Ok((tx_index, utxo))) => {
            Ok(Some((tx_index, lightwalletd_address_utxo(address, utxo)?)))
        }
        Some(Err(error)) => Err(status_from_query_error(&error)),
        None => Ok(None),
    }
}

impl ResponseSource for AddressUtxoMerge {
    type Message = lightwalletd::GetAddressUtxosReply;

    async fn next(&mut self) -> Option<Result<Self::Message, Status>> {
        if let Some(output) = self.current_height.next() {
            return Some(Ok(output.reply));
        }
        self.current_height = std::vec::IntoIter::default();
        if self.ended
            || self
                .budget
                .as_ref()
                .zip(self.page_entry_limit)
                .is_some_and(|(budget, target)| budget.entries >= target)
        {
            return None;
        }
        match self.read_height().await {
            Ok(outputs) => {
                self.current_height = outputs.into_iter();
                self.current_height.next().map(|output| Ok(output.reply))
            }
            Err(status) => {
                self.ended = true;
                Some(Err(status))
            }
        }
    }
}

/// Builds the wallet RPC error for a first matching height that exceeds `maxEntries`.
///
/// The error details include the height and full output count so clients can size a retry.
#[must_use]
pub fn address_utxo_height_limit_exceeded(height: u64, count: usize) -> Status {
    let mut details = ErrorDetails::new();
    details.set_error_info(
        "MAX_ENTRIES_EXCEEDED_AT_HEIGHT",
        "cash.z.wallet.sdk.rpc",
        [
            ("height".to_owned(), height.to_string()),
            ("count".to_owned(), count.to_string()),
        ],
    );
    Status::with_error_details(
        tonic::Code::FailedPrecondition,
        format!("height {height} has {count} unspent outputs, exceeding maxEntries"),
        details,
    )
}

/// Counts each row as a field of the unary reply, including its protobuf
/// tag and length prefix.
struct AddressUtxoResponseBudget {
    entry_limit: usize,
    entries: usize,
    bytes: usize,
}

impl AddressUtxoResponseBudget {
    const fn new(entry_limit: usize) -> Self {
        Self {
            entry_limit,
            entries: 0,
            bytes: 0,
        }
    }

    fn record(&mut self, reply: &lightwalletd::GetAddressUtxosReply) -> Result<(), Status> {
        if self.entries == self.entry_limit {
            return Err(Status::resource_exhausted(format!(
                "more unspent outputs match than the {} one response returns",
                self.entry_limit
            )));
        }
        let bytes = reply.encoded_len();
        self.bytes = self
            .bytes
            .saturating_add(1 + prost::length_delimiter_len(bytes) + bytes);
        if self.bytes > ADDRESS_UTXO_RESPONSE_MAX_BYTES {
            return Err(Status::resource_exhausted(format!(
                "unspent-output response exceeds {ADDRESS_UTXO_RESPONSE_MAX_BYTES} encoded bytes"
            )));
        }
        self.entries += 1;
        Ok(())
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "TxStatus is #[non_exhaustive]; non-mined statuses map to gRPC NOT_FOUND on the lightwalletd wire because lightwalletd's RawTransaction shape is mined-only."
)]
fn mined_transaction_from_status(status: TxStatus) -> Result<MinedTransaction, Status> {
    match status {
        TxStatus::Mined(mined) => Ok(mined),
        TxStatus::NotFound | TxStatus::InMempool(_) => Err(Status::not_found(
            "transaction is not mined in the canonical chain",
        )),
        _ => Err(Status::not_found(
            "transaction status is not representable on the lightwalletd wire",
        )),
    }
}

/// Returns a mined transaction's bytes as lightwalletd sends them, from the
/// read that located it.
fn raw_transaction_from_mined(
    mined: MinedTransaction,
) -> Result<lightwalletd::RawTransaction, Status> {
    let location = mined.location;
    let raw_transaction_bytes = mined.raw_transaction_bytes.ok_or_else(|| {
        status_from_query_error(&QueryError::ArtifactUnavailable {
            family: ArtifactFamily::TransactionBlob,
            key: ArtifactKey::TransactionId(location.transaction_id),
        })
    })?;
    Ok(lightwalletd::RawTransaction {
        data: raw_transaction_bytes,
        height: u64::from(location.block_height.value()),
    })
}

fn reject_future_tree_state_height(
    requested_height: BlockHeight,
    visible_tip_height: BlockHeight,
) -> Result<(), Status> {
    if requested_height > visible_tip_height {
        return Err(Status::invalid_argument(format!(
            "tree state height {} is newer than latest block {}",
            requested_height.value(),
            visible_tip_height.value(),
        )));
    }
    Ok(())
}

/// Convert a [`WireDecodeError`] into a tonic [`Status`] for the
/// lightwalletd-compatibility surface.
///
/// Length and hex-decoding failures map to `INVALID_ARGUMENT` (the caller
/// supplied a malformed byte or string field). Enum and dialect-string
/// failures use the same code: the caller's wire input did not match any
/// known value for the surface they targeted.
fn wire_decode_error_to_status(error: &WireDecodeError) -> Status {
    Status::invalid_argument(error.to_string())
}

fn shielded_protocol_from_request(protocol: i32) -> Result<ShieldedProtocol, Status> {
    match lightwalletd::ShieldedProtocol::try_from(protocol) {
        Ok(lightwalletd::ShieldedProtocol::Sapling) => Ok(ShieldedProtocol::Sapling),
        Ok(lightwalletd::ShieldedProtocol::Orchard) => Ok(ShieldedProtocol::Orchard),
        Ok(lightwalletd::ShieldedProtocol::Ironwood) => Ok(ShieldedProtocol::Ironwood),
        Err(_) => Err(Status::invalid_argument("shieldedProtocol is unknown")),
    }
}

fn history_selectors(
    filter: &lightwalletd::TransparentAddressBlockFilter,
) -> Result<(&lightwalletd::BlockId, Option<&lightwalletd::BlockId>), Status> {
    let range = filter
        .range
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("range is required"))?;
    let start_block = range
        .start
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("range.start is required"))?;
    Ok((start_block, range.end.as_ref()))
}

/// Only script addresses can use lightwalletd's clamped, best-effort history.
fn script_history_bounds(
    filter: &lightwalletd::TransparentAddressBlockFilter,
    receiver: &TransparentReceiver,
    visible_tip_height: BlockHeight,
) -> Result<(BlockHeight, BlockHeight), Status> {
    if receiver.is_post_quantum() {
        return Err(Status::unimplemented(POST_QUANTUM_ADDRESS_UNIMPLEMENTED));
    }
    let (start_block, end_block) = history_selectors(filter)?;
    let start_height = height_clamped_to_tip(start_block.height, visible_tip_height);
    let end_height = match end_block.map(|block| block.height) {
        None | Some(0) => visible_tip_height,
        Some(end_height) => height_clamped_to_tip(end_height, visible_tip_height),
    };
    if start_height > end_height {
        return Err(Status::invalid_argument(
            "range.start.height must not exceed range.end.height",
        ));
    }
    Ok((start_height, end_height))
}

/// An absent start in the result denotes the empty range above a default end.
fn post_quantum_history_bounds(
    filter: &lightwalletd::TransparentAddressBlockFilter,
    tip: BlockHeight,
) -> Result<(Option<BlockHeight>, BlockHeight), Status> {
    let (start, end) = history_selectors(filter)?;
    if !start.hash.is_empty() || end.is_some_and(|block| !block.hash.is_empty()) {
        return Err(Status::invalid_argument(
            "post-quantum history requires heights, not hashes",
        ));
    }
    let tip_height = u64::from(tip.value());
    let end = match end.map(|block| block.height) {
        None | Some(0) if start.height > tip_height => return Ok((None, tip)),
        None | Some(0) => tip_height,
        Some(height) if height < start.height => {
            return Err(Status::invalid_argument(
                "range.start.height must not exceed range.end.height",
            ));
        }
        Some(height) => height,
    };
    if end > tip_height {
        return Err(Status::out_of_range(
            "post-quantum history end exceeds the visible tip",
        ));
    }
    let height = |height| {
        u32::try_from(height)
            .map(BlockHeight::new)
            .map_err(|_| Status::out_of_range("history height exceeds u32"))
    };
    Ok((Some(height(start.height)?), height(end)?))
}

fn height_clamped_to_tip(height: u64, visible_tip_height: BlockHeight) -> BlockHeight {
    u32::try_from(height).map_or(visible_tip_height, |height| {
        BlockHeight::new(height).min(visible_tip_height)
    })
}

fn lightwalletd_address_utxo(
    address: &str,
    utxo: TransparentUnspentOutput,
) -> Result<lightwalletd::GetAddressUtxosReply, Status> {
    lightwalletd_address_utxo_message(
        address.to_owned(),
        utxo.lock,
        utxo.outpoint,
        utxo.value_zat,
        utxo.block_height,
    )
    .map_err(address_utxo_status)
}

fn address_utxo_status(error: LightwalletdAddressUtxoError) -> Status {
    match error {
        LightwalletdAddressUtxoError::Index | LightwalletdAddressUtxoError::Value => {
            Status::data_loss(error.to_string())
        }
        LightwalletdAddressUtxoError::LockKind => Status::internal(error.to_string()),
    }
}

fn standard_fee_response(
    fee: Result<zinder_core::StandardFee, QueryError>,
) -> Result<Response<lightwalletd::StandardFee>, Status> {
    match fee {
        Ok(fee) => Ok(Response::new(lightwalletd::StandardFee {
            fee_zat: fee.fee_zat(),
            estimator_version: fee.estimator_version(),
        })),
        Err(QueryError::Node(
            SourceError::NodeCapabilityMissing {
                capability: NodeCapability::StandardFee,
            }
            | SourceError::TransactionBroadcastDisabled,
        )) => Err(Status::unimplemented(
            "GetStandardFee is not implemented: no configured node implements the getstandardfee RPC",
        )),
        Err(QueryError::Node(error @ SourceError::SourceProtocolMismatch { .. })) => {
            Err(Status::internal(format!(
                "GetStandardFee: the node's getstandardfee reply is unusable: {error}"
            )))
        }
        Err(error) => Err(status_from_query_error(&error)),
    }
}

/// Maps a tree-state read failure to the lightwalletd status.
///
/// A rebuild refused for want of a rebuild slot is `UNAVAILABLE`, as a full
/// block-range limit is, so a wallet retries both admission limits the same
/// way. Native `TreeStateAtHeight` keeps `RESOURCE_EXHAUSTED` with its typed
/// reason.
fn tree_state_status(error: &QueryError) -> Status {
    if matches!(error, QueryError::ChainEpochPinUnavailable { .. }) {
        let status = zinder_proto::status_for_reason(
            zinder_proto::v1::ops::ErrorReason::ServedTipMismatch,
            format!("{error}; retry shortly"),
        );
        return mark_replaced_epoch(error, RetryPushback::Backoff.apply(status));
    }
    if matches!(error, QueryError::TreeStateReplayLimitReached { .. }) {
        return RetryPushback::Backoff
            .apply(Status::unavailable(format!("{error}; retry shortly")));
    }
    status_from_query_error(error)
}

fn canonical_transaction_timeout() -> Status {
    RetryPushback::Backoff.apply(Status::unavailable(
        "canonical transaction lookup timed out",
    ))
}

/// Maps a read that may be forwarded to the node to the lightwalletd status.
///
/// A read refused for want of a forwarded-read slot is `UNAVAILABLE`, as a
/// full block-range or tree-state rebuild limit is, so a wallet retries every
/// admission limit the same way. Native `ChainIndex` keeps
/// `RESOURCE_EXHAUSTED` with its typed reason.
fn forwarded_read_status(error: &QueryError) -> Status {
    if matches!(error, QueryError::ForwardedReadLimitReached { .. }) {
        return RetryPushback::Backoff.apply(Status::unavailable(error.to_string()));
    }
    status_from_query_error(error)
}

/// Maps a subtree-root read failure to the lightwalletd status.
///
/// A page whose opening tip can no longer be served fails with `UNAVAILABLE`.
fn subtree_roots_status(error: &QueryError) -> Status {
    if matches!(error, QueryError::ChainEpochPinUnavailable { .. }) {
        let status = Status::unavailable(format!("{error}; retry shortly"));
        return mark_replaced_epoch(error, RetryPushback::Backoff.apply(status));
    }
    captured_read_status(error)
}

fn pre_sapling_tree_state() -> Status {
    Status::invalid_argument("GetTreeState: z_gettreestate did not return treestate")
}

fn lightwalletd_tree_state_from_hex(
    tree_state: zinder_query::ServedTreeStateHex,
) -> Result<lightwalletd::TreeState, Status> {
    if !tree_state.has_sapling {
        return Err(pre_sapling_tree_state());
    }
    Ok(lightwalletd::TreeState {
        network: encode_bip70_chain_name(tree_state.network).to_owned(),
        height: u64::from(tree_state.height.value()),
        hash: tree_state.hash,
        time: tree_state.block_time_seconds,
        sapling_tree: tree_state.sapling_tree,
        orchard_tree: tree_state.orchard_tree,
        ironwood_tree: tree_state.ironwood_tree,
    })
}

fn lightwalletd_subtree_roots(subtree_roots: &SubtreeRoots) -> Vec<lightwalletd::SubtreeRoot> {
    subtree_roots
        .subtree_roots
        .iter()
        .map(|subtree_root| lightwalletd::SubtreeRoot {
            root_hash: subtree_root.root_hash.as_bytes().to_vec(),
            completing_block_hash: encode_rpc_block_hash_bytes(subtree_root.completing_block_hash)
                .to_vec(),
            completing_block_height: u64::from(subtree_root.completing_block_height.value()),
        })
        .collect()
}

fn send_transaction_status(error: &QueryError) -> Status {
    let status = status_from_query_error(error);
    if matches!(error, QueryError::Node(SourceError::NodeUnavailable { .. })) {
        return RetryPushback::Backoff.apply(status);
    }
    status
}

/// Maps a typed broadcast outcome to the lightwalletd `SendResponse` shape.
///
/// Stable error-code scheme so wallet clients can pattern-match without parsing
/// the message string:
///
/// * `0` accepted; `errorMessage` carries the node-reported transaction id hex.
/// * `-22` invalid encoding (Bitcoin/Zcash convention).
/// * `-26` rejected by node policy.
/// * `-27` already in mempool or chain (duplicate).
/// * `-1` unclassified node response.
///
/// Duplicate outcomes always use `-27`. For other node refusals, the
/// node's reported code takes precedence over the default.
///
/// `SendResponse` carries only a code and a message, so the typed
/// `BroadcastRejectionReason` has no legacy field. Every rejection reason,
/// including `UnsupportedTransactionVersion` and `ExceedsBlockActionLimit`,
/// maps through the rejected arm with the node message forwarded verbatim.
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "non-exhaustive broadcast outcomes from zinder-core must degrade conservatively"
)]
fn send_response_from_broadcast_outcome(
    broadcast_outcome: TransactionBroadcastOutcome,
) -> lightwalletd::SendResponse {
    match broadcast_outcome {
        TransactionBroadcastOutcome::Accepted(BroadcastAccepted { transaction_id }) => {
            lightwalletd::SendResponse {
                error_code: 0,
                error_message: encode_rpc_transaction_id_hex(transaction_id),
            }
        }
        TransactionBroadcastOutcome::InvalidEncoding(BroadcastInvalidEncoding {
            error_code,
            message,
        }) => lightwalletd::SendResponse {
            error_code: classified_send_error_code(error_code, -22),
            error_message: message,
        },
        TransactionBroadcastOutcome::Rejected(BroadcastRejected {
            error_code,
            message,
            kind: _,
        }) => lightwalletd::SendResponse {
            error_code: classified_send_error_code(error_code, -26),
            error_message: message,
        },
        TransactionBroadcastOutcome::Duplicate(BroadcastDuplicate { message, .. }) => {
            lightwalletd::SendResponse {
                error_code: -27,
                error_message: message,
            }
        }
        TransactionBroadcastOutcome::Queued(BroadcastQueued { message }) => {
            // lightwalletd's SendResponse has no queued concept; surface
            // Zebra's underlying -25 Verify code so legacy wallets see the
            // same error code they would have received from zcashd while the
            // download queue drains.
            lightwalletd::SendResponse {
                error_code: -25,
                error_message: message,
            }
        }
        TransactionBroadcastOutcome::Unknown(BroadcastUnknown {
            error_code,
            message,
        }) => lightwalletd::SendResponse {
            error_code: classified_send_error_code(error_code, -1),
            error_message: message,
        },
        _ => lightwalletd::SendResponse {
            error_code: -1,
            error_message: "unclassified transaction broadcast response".to_owned(),
        },
    }
}

fn classified_send_error_code(reported_code: Option<i64>, default_code: i32) -> i32 {
    reported_code
        .and_then(|code| i32::try_from(code).ok())
        .unwrap_or(default_code)
}

#[allow(
    clippy::cast_possible_truncation,
    reason = "zinder-core rejects targets with pointer widths below 32 bits"
)]
pub(crate) const fn u32_to_usize(count: u32) -> usize {
    count as usize
}

fn close_mempool_stream_on_tip_change<S>(
    raw_transaction_stream: S,
    watcher: SharedTipChangeWatcher,
    snapshot_chain_epoch_id: ChainEpochId,
) -> tokio_stream::wrappers::ReceiverStream<Result<lightwalletd::RawTransaction, Status>>
where
    S: tonic::codegen::tokio_stream::Stream<Item = Result<lightwalletd::RawTransaction, Status>>
        + Send
        + 'static,
{
    let (output_sender, output_receiver) =
        tokio::sync::mpsc::channel(MEMPOOL_STREAM_CHANNEL_CAPACITY);
    tokio::spawn(async move {
        let mut raw_transaction_stream = Box::pin(raw_transaction_stream);
        let mut tip_change_signal =
            Box::pin(watcher.await_tip_change_after(snapshot_chain_epoch_id));
        loop {
            let permit = tokio::select! {
                biased;
                () = output_sender.closed() => return,
                tip_change_outcome = &mut tip_change_signal => {
                    drop(raw_transaction_stream);
                    if let Err(error) = record_mempool_stream_tip_signal(tip_change_outcome) {
                        // Ending with OK would tell the client a new block
                        // arrived when no tip change was observed.
                        let _ = output_sender
                            .send(Err(Status::unavailable(error.to_string())))
                            .await;
                    }
                    return;
                }
                permit_outcome = output_sender.reserve() => match permit_outcome {
                    Ok(permit) => permit,
                    Err(_) => return,
                },
            };
            tokio::select! {
                biased;
                () = output_sender.closed() => return,
                tip_change_outcome = &mut tip_change_signal => {
                    drop(raw_transaction_stream);
                    if let Err(error) = record_mempool_stream_tip_signal(tip_change_outcome) {
                        permit.send(Err(Status::unavailable(error.to_string())));
                    }
                    return;
                }
                outcome = tonic::codegen::tokio_stream::StreamExt::next(&mut raw_transaction_stream) => {
                    match outcome {
                        Some(raw_transaction_outcome) => permit.send(raw_transaction_outcome),
                        None => {
                            // Underlying mempool source ended; let the
                            // gRPC stream end naturally.
                            return;
                        }
                    }
                }
            }
        }
    });
    tokio_stream::wrappers::ReceiverStream::new(output_receiver)
}

fn record_mempool_stream_tip_signal(
    tip_change_outcome: Result<(), TipChangeWatcherError>,
) -> Result<(), TipChangeWatcherError> {
    match tip_change_outcome {
        Ok(()) => {
            tracing::debug!(
                target: "zinder::compat_lightwalletd",
                event = "mempool_stream_close_on_tip_change",
                "GetMempoolStream closing on observed best-chain tip change"
            );
            Ok(())
        }
        Err(error @ TipChangeWatcherError::SignalClosed) => {
            tracing::warn!(
                target: "zinder::compat_lightwalletd",
                event = "mempool_stream_tip_signal_closed",
                error = %error,
                "tip-change signal source closed; GetMempoolStream will end"
            );
            Err(error)
        }
    }
}

/// Passes each item whose `key` it has not yielded before, and errors are
/// passed through unchanged.
///
/// After `max_distinct` distinct keys, the next new key ends the stream with
/// `UNAVAILABLE`, which lightwalletd clients retry, instead of letting the
/// seen set grow or letting a repeat through.
fn each_once_up_to<S, KeyFn, K>(
    streamed: S,
    key: KeyFn,
    max_distinct: usize,
) -> EachOnceUpTo<S, KeyFn, K> {
    EachOnceUpTo {
        upstream: Some(Box::pin(streamed)),
        key,
        seen: HashSet::new(),
        max_distinct,
    }
}

/// The stream [`each_once_up_to`] returns.
///
/// On exhaustion it drops its upstream and its seen set before yielding the
/// error, so it ends without polling the upstream again.
struct EachOnceUpTo<S, KeyFn, K> {
    upstream: Option<Pin<Box<S>>>,
    key: KeyFn,
    seen: HashSet<K>,
    max_distinct: usize,
}

impl<S, KeyFn, K, T> tonic::codegen::tokio_stream::Stream for EachOnceUpTo<S, KeyFn, K>
where
    S: tonic::codegen::tokio_stream::Stream<Item = Result<T, Status>>,
    KeyFn: Fn(&T) -> K + Unpin,
    K: Eq + std::hash::Hash + Unpin,
{
    type Item = Result<T, Status>;

    fn poll_next(
        self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            let Some(upstream) = this.upstream.as_mut() else {
                return std::task::Poll::Ready(None);
            };
            let outcome = match upstream.as_mut().poll_next(context) {
                std::task::Poll::Pending => return std::task::Poll::Pending,
                std::task::Poll::Ready(None) => {
                    this.upstream = None;
                    return std::task::Poll::Ready(None);
                }
                std::task::Poll::Ready(Some(outcome)) => outcome,
            };
            let streamed = match outcome {
                Ok(streamed) => streamed,
                Err(status) => return std::task::Poll::Ready(Some(Err(status))),
            };
            let streamed_key = (this.key)(&streamed);
            if this.seen.contains(&streamed_key) {
                continue;
            }
            if this.seen.len() >= this.max_distinct {
                this.upstream = None;
                this.seen = HashSet::new();
                return std::task::Poll::Ready(Some(Err(RetryPushback::Backoff.apply(
                    Status::unavailable(format!(
                        "stream sent {} distinct transactions without a tip change; reconnect",
                        this.max_distinct
                    )),
                ))));
            }
            this.seen.insert(streamed_key);
            return std::task::Poll::Ready(Some(Ok(streamed)));
        }
    }
}

fn stream_mempool_compact_transactions(
    mempool_surface: SharedMempoolSurface,
    first_page: MempoolSnapshotPage,
    shape: CompactBlockShape,
) -> GrpcStream<lightwalletd::CompactTx> {
    if first_page.entries.is_empty() && first_page.next_cursor.is_none() {
        return Box::pin(stream::empty());
    }
    if first_page.next_cursor.is_none() {
        return Box::pin(MempoolCompactTxStream::new(
            stream::iter(first_page.entries.into_iter().map(Ok)),
            shape,
        ));
    }
    Box::pin(MempoolCompactTxStream::new(
        mempool_snapshot_entries(mempool_surface, first_page, None),
        shape,
    ))
}

async fn buffered_mempool_transactions(
    mempool_surface: SharedMempoolSurface,
    first_page: MempoolSnapshotPage,
    shape: CompactBlockShape,
    mut exclusions: MempoolExclusions,
) -> Result<GrpcStream<lightwalletd::CompactTx>, Status> {
    let mut entries = mempool_snapshot_entries(mempool_surface, first_page, None);
    let mut compact_messages = Vec::new();
    while let Some(entry_outcome) = entries.next().await {
        let entry = entry_outcome?;
        exclusions.observe(entry.transaction_id());
        if let Some(message) = encode_mempool_transaction(shape, entry)? {
            compact_messages.push(message);
        }
    }
    let messages = compact_messages
        .into_iter()
        .filter(move |message| !exclusions.uniquely_matches(&message.txid))
        .map(Ok);
    Ok(Box::pin(stream::iter(messages)))
}

fn encode_mempool_transaction(
    shape: CompactBlockShape,
    entry: zinder_core::MempoolEntry,
) -> Result<Option<lightwalletd::CompactTx>, Status> {
    let entry = entry.into_parts();
    // An opaque entry has no compact data to scan, so GetMempoolTx omits it.
    // `CompactTx` has no field for post-quantum inputs and outputs.
    let Some(transaction_data) = entry.transaction_data else {
        return Ok(None);
    };
    shape.encode_transaction(CompactTransaction {
        index: 0,
        transaction_id: entry.transaction_id,
        data: transaction_data.compact_transaction_data,
    })
}

/// Streams `CompactTx` messages encoded lazily from a mempool snapshot walk.
///
/// Entries excluded by `shape` are skipped. On the first upstream or encoding
/// error, the upstream entry stream is dropped before yielding the error so
/// subsequent polls end the stream without reading further pages.
struct MempoolCompactTxStream<S> {
    entries: Option<S>,
    shape: CompactBlockShape,
}

impl<S> MempoolCompactTxStream<S> {
    const fn new(entries: S, shape: CompactBlockShape) -> Self {
        Self {
            entries: Some(entries),
            shape,
        }
    }
}

impl<S> tonic::codegen::tokio_stream::Stream for MempoolCompactTxStream<S>
where
    S: tonic::codegen::tokio_stream::Stream<Item = Result<zinder_core::MempoolEntry, Status>>
        + Unpin,
{
    type Item = Result<lightwalletd::CompactTx, Status>;

    fn poll_next(
        self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            let Some(entries) = this.entries.as_mut() else {
                return std::task::Poll::Ready(None);
            };
            let outcome = match Pin::new(entries).poll_next(context) {
                std::task::Poll::Pending => return std::task::Poll::Pending,
                std::task::Poll::Ready(None) => {
                    this.entries = None;
                    return std::task::Poll::Ready(None);
                }
                std::task::Poll::Ready(Some(outcome)) => outcome,
            };
            let entry = match outcome {
                Ok(entry) => entry,
                Err(status) => {
                    this.entries = None;
                    return std::task::Poll::Ready(Some(Err(status)));
                }
            };
            match encode_mempool_transaction(this.shape, entry) {
                Ok(Some(message)) => return std::task::Poll::Ready(Some(Ok(message))),
                Ok(None) => {}
                Err(status) => {
                    this.entries = None;
                    return std::task::Poll::Ready(Some(Err(status)));
                }
            }
        }
    }
}

async fn take_or_reserve_mempool_entry_slot<'a>(
    reserved_slot: &mut Option<
        tokio::sync::mpsc::Permit<'a, Result<zinder_core::MempoolEntry, Status>>,
    >,
    entry_sender: &'a tokio::sync::mpsc::Sender<Result<zinder_core::MempoolEntry, Status>>,
) -> Option<tokio::sync::mpsc::Permit<'a, Result<zinder_core::MempoolEntry, Status>>> {
    if let Some(slot) = reserved_slot.take() {
        return Some(slot);
    }
    entry_sender.reserve().await.ok()
}

enum MempoolSnapshotEntryStream {
    SinglePage(tokio_stream::Iter<std::vec::IntoIter<zinder_core::MempoolEntry>>),
    Paged(tokio_stream::wrappers::ReceiverStream<Result<zinder_core::MempoolEntry, Status>>),
}

impl tonic::codegen::tokio_stream::Stream for MempoolSnapshotEntryStream {
    type Item = Result<zinder_core::MempoolEntry, Status>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match self.get_mut() {
            Self::SinglePage(stream) => Pin::new(stream).poll_next(cx).map(|opt| opt.map(Ok)),
            Self::Paged(stream) => Pin::new(stream).poll_next(cx),
        }
    }
}

/// Streams live-mempool entries page by page, starting with the
/// already-fetched first page and fetching later pages only as the consumer
/// pulls, so the walk never materializes the whole mempool.
fn mempool_snapshot_entries(
    mempool_surface: SharedMempoolSurface,
    first_page: MempoolSnapshotPage,
    opening_epoch: Option<ChainEpochId>,
) -> MempoolSnapshotEntryStream {
    if first_page.next_cursor.is_none() {
        return MempoolSnapshotEntryStream::SinglePage(tokio_stream::iter(first_page.entries));
    }
    let (entry_sender, entry_receiver) =
        tokio::sync::mpsc::channel(MEMPOOL_SNAPSHOT_ENTRY_CHANNEL_CAPACITY);
    tokio::spawn(async move {
        let mut page = first_page;
        let mut reserved_slot = None;
        loop {
            for entry in page.entries {
                let Some(slot) =
                    take_or_reserve_mempool_entry_slot(&mut reserved_slot, &entry_sender).await
                else {
                    return;
                };
                slot.send(Ok(entry));
            }
            let Some(cursor) = page.next_cursor else {
                return;
            };
            let Some(slot) =
                take_or_reserve_mempool_entry_slot(&mut reserved_slot, &entry_sender).await
            else {
                return;
            };
            if entry_sender.is_closed() {
                return;
            }
            let next_page = tokio::select! {
                biased;
                () = entry_sender.closed() => return,
                outcome = async {
                    match opening_epoch {
                        Some(epoch) => mempool_surface.mempool_stream_snapshot_page(
                            LIGHTWALLETD_MEMPOOL_SNAPSHOT_PAGE_SIZE, cursor, epoch,
                        ).await,
                        None => mempool_surface.mempool_snapshot_page(
                            LIGHTWALLETD_MEMPOOL_SNAPSHOT_PAGE_SIZE, Some(cursor),
                        ).await,
                    }
                } => outcome,
            };
            page = match next_page {
                Ok(next_page) => {
                    reserved_slot = Some(slot);
                    next_page
                }
                Err(error) => {
                    slot.send(Err(status_from_mempool_surface_error(error)));
                    return;
                }
            };
        }
    });
    MempoolSnapshotEntryStream::Paged(tokio_stream::wrappers::ReceiverStream::new(entry_receiver))
}

fn status_from_mempool_surface_error(error: MempoolSurfaceError) -> Status {
    match error {
        MempoolSurfaceError::Unavailable { reason } => {
            RetryPushback::Backoff.apply(Status::unavailable(reason))
        }
        MempoolSurfaceError::UpstreamTipRegressed {
            local_tip_height,
            observed_tip_height,
        } => zinder_runtime::not_ready_status(
            &zinder_runtime::ReadinessCause::UpstreamTipRegressed {
                local_tip_height,
                observed_tip_height,
            },
        ),
        MempoolSurfaceError::UnsupportedEncoding { reason } => zinder_proto::status_for_reason(
            zinder_proto::v1::ops::ErrorReason::UnsupportedWalletEncoding,
            reason,
        ),
        MempoolSurfaceError::CursorInvalid => Status::invalid_argument("mempool cursor is invalid"),
        MempoolSurfaceError::CursorExpired => Status::failed_precondition("mempool cursor expired"),
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "MempoolEvent is #[non_exhaustive]; the lightwalletd compat shim only projects Added events into RawTransaction, so every non-Added variant is filtered out of the GetMempoolStream projection."
)]
fn added_mempool_entry(
    event_outcome: Result<zinder_store::MempoolEventEnvelope, MempoolSurfaceError>,
) -> Option<Result<zinder_core::MempoolEntry, Status>> {
    match event_outcome {
        Ok(envelope) => match envelope.event {
            MempoolEvent::Added { entry } => Some(Ok(entry)),
            _ => None,
        },
        Err(error) => Some(Err(status_from_mempool_surface_error(error))),
    }
}

enum CanonicalTransactionRead {
    Found(lightwalletd::RawTransaction),
    Missing(CanonicalTransactionMiss),
}

enum WalletTransactionLookup {
    Mined {
        location: TransactionLocation,
        transaction: lightwalletd::RawTransaction,
    },
    Mempool(lightwalletd::RawTransaction),
    Missing(CanonicalTransactionMiss),
}

async fn read_wallet_transaction_at_view<QueryApi>(
    adapter: &LightwalletdGrpcAdapter<QueryApi>,
    transaction_id: TransactionId,
    deadline: TokioInstant,
) -> Result<Option<CanonicalTransactionRead>, Status>
where
    QueryApi: WalletQueryApi + Clone + Send + Sync + 'static,
{
    let Ok(epoch) = timeout_at(deadline, adapter.query_api.capture_view()).await else {
        return Ok(None);
    };
    let view = epoch?;
    let at_epoch = view.chain_epoch;
    let at_epoch_id = at_epoch.id;
    let history_bounds = adapter.query_api.canonical_history_bounds();
    let lookup = match adapter
        .query_api
        .transaction(transaction_id, Some(at_epoch_id), Some(deadline))
        .await
    {
        Err(QueryError::CanonicalTransactionReadTimedOut) => return Ok(None),
        other => other,
    };
    // Release the epoch hold before returning to any mempool fallback.
    drop(view);
    match wallet_canonical_transaction(lookup, at_epoch_id)? {
        WalletTransactionLookup::Mined {
            location,
            transaction,
        } => {
            if let Some(history_bounds) = history_bounds
                && location.block_height <= at_epoch.settled_tip_height
            {
                adapter.settled_transactions.insert(
                    transaction_id,
                    location,
                    Arc::from(transaction.data.as_slice()),
                    (&at_epoch, history_bounds),
                );
            }
            Ok(Some(CanonicalTransactionRead::Found(transaction)))
        }
        WalletTransactionLookup::Mempool(transaction) => {
            Ok(Some(CanonicalTransactionRead::Found(transaction)))
        }
        WalletTransactionLookup::Missing(miss) => Ok(Some(CanonicalTransactionRead::Missing(miss))),
    }
}

fn wallet_canonical_transaction(
    lookup: Result<TransactionStatus, QueryError>,
    at_epoch_id: ChainEpochId,
) -> Result<WalletTransactionLookup, Status> {
    #[allow(
        clippy::wildcard_enum_match_arm,
        reason = "TxStatus is non-exhaustive; future statuses fall back to the mempool like NotFound."
    )]
    let miss = match lookup {
        Ok(response) => match response.status {
            TxStatus::Mined(mined) => {
                let location = mined.location;
                return Ok(WalletTransactionLookup::Mined {
                    location,
                    transaction: raw_transaction_from_mined(mined)?,
                });
            }
            TxStatus::InMempool(entry) => {
                return Ok(WalletTransactionLookup::Mempool(mempool_raw_transaction(
                    &entry,
                )));
            }
            _ => CanonicalTransactionMiss::NotInChain { at_epoch_id },
        },
        Err(error @ QueryError::CanonicalHistoryUnavailable { .. }) => {
            CanonicalTransactionMiss::BelowHistoryFloor(status_from_query_error(&error))
        }
        Err(error) => {
            return Err(mark_replaced_epoch(&error, forwarded_read_status(&error)));
        }
    };
    Ok(WalletTransactionLookup::Missing(miss))
}

/// A `GetTransaction` canonical read that did not find the transaction.
enum CanonicalTransactionMiss {
    /// The canonical chain of `at_epoch_id` does not hold the transaction.
    NotInChain {
        /// Chain epoch the canonical read searched.
        at_epoch_id: ChainEpochId,
    },
    /// The store's history starts after a checkpoint, so the transaction may
    /// be mined below the floor this status names.
    BelowHistoryFloor(Status),
}

impl CanonicalTransactionMiss {
    fn after_mempool_miss(self, writer_epoch: ChainEpochId) -> Status {
        if let Self::NotInChain { at_epoch_id } = self
            && at_epoch_id != writer_epoch
        {
            metrics::counter!("zinder_lightwalletd_get_transaction_epoch_miss_total").increment(1);
            return RetryPushback::Backoff.apply(Status::unavailable(format!(
                "the live mempool answered at chain epoch {}, and this reader searched at epoch {}. Please retry with a fresh snapshot",
                writer_epoch.value(),
                at_epoch_id.value(),
            )));
        }
        self.into_status()
    }

    fn into_status(self) -> Status {
        match self {
            Self::NotInChain { .. } => {
                Status::not_found("Transaction not found in mempool or best chain")
            }
            Self::BelowHistoryFloor(history_floor) => history_floor,
        }
    }
}

fn mempool_raw_transaction(entry: &zinder_core::MempoolEntry) -> lightwalletd::RawTransaction {
    lightwalletd::RawTransaction {
        data: entry.raw_transaction_bytes().as_slice().to_vec(),
        // Reference lightwalletd reports pending mempool transactions with
        // height 0. The observed chain epoch stays native-only metadata.
        height: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use zinder_core::BlockHash;
    use zinder_core::{
        ArtifactSchemaVersion, ChainTipMetadata, TransparentAddressBalance, UnixTimestampMillis,
        wire::encode_rpc_block_hash_hex,
    };
    use zinder_query::TreeState;
    use zinder_source::parse_transparent_receiver;

    #[test]
    fn a_forwarded_read_refusal_is_unavailable_and_other_errors_keep_their_status() {
        let refused = forwarded_read_status(&QueryError::ForwardedReadLimitReached {
            kind: "transaction",
            max_concurrent: 24,
        });
        assert_eq!(refused.code(), tonic::Code::Unavailable);
        assert!(refused.message().contains("retry with backoff"));
        let corrupt = forwarded_read_status(&QueryError::ArtifactCorrupt {
            family: zinder_store::ArtifactFamily::TransactionLocation,
            reason: "probe".to_owned(),
        });
        assert_eq!(corrupt.code(), tonic::Code::DataLoss);
    }

    fn reason_and_pushback(status: &Status) -> (Option<String>, Vec<i32>) {
        let reason = tonic_types::StatusExt::get_details_error_info(status)
            .filter(|error_info| error_info.domain == zinder_proto::ZINDER_ERROR_DOMAIN)
            .map(|error_info| error_info.reason);
        let pushback = status
            .metadata()
            .get_all("grpc-retry-pushback-ms")
            .iter()
            .filter_map(|delay| delay.to_str().ok()?.parse().ok())
            .collect();
        (reason, pushback)
    }

    #[test]
    fn send_transaction_refusals_keep_their_reason_and_pushback() {
        let served_view_changed = send_transaction_status(&QueryError::ServedViewChanged);
        assert_eq!(served_view_changed.code(), tonic::Code::Unavailable);
        assert_eq!(
            reason_and_pushback(&served_view_changed),
            (Some("SERVED_VIEW_CHANGED".to_owned()), vec![250])
        );

        // A send that timed out may have reached the node, so it stays a
        // node failure with the randomized backoff.
        let ambiguous_send =
            send_transaction_status(&QueryError::Node(SourceError::NodeUnavailable {
                reason: "sendrawtransaction timed out after 30000ms".to_owned(),
            }));
        let (reason, pushback) = reason_and_pushback(&ambiguous_send);
        assert_eq!(ambiguous_send.code(), tonic::Code::Unavailable);
        assert_eq!(reason.as_deref(), Some("NODE_UNAVAILABLE"));
        assert!(matches!(pushback[..], [delay] if (500..=1_500).contains(&delay)));

        let rate_limited =
            send_transaction_status(&QueryError::Node(SourceError::NodeRateLimited {
                operation: "sendrawtransaction",
            }));
        let (reason, pushback) = reason_and_pushback(&rate_limited);
        assert_eq!(reason.as_deref(), Some("NODE_RATE_LIMITED"));
        assert!(matches!(pushback[..], [delay] if (500..=1_500).contains(&delay)));

        // A node whose best chain holds another block at a served tip that
        // did not move is a node disagreement, not served-view churn.
        let stable_tip_mismatch =
            send_transaction_status(&QueryError::Node(SourceError::SourceProtocolMismatch {
                reason: "node best chain holds another block at the served tip height",
            }));
        assert_eq!(stable_tip_mismatch.code(), tonic::Code::Unavailable);
        assert_eq!(
            reason_and_pushback(&stable_tip_mismatch),
            (Some("NODE_UNAVAILABLE".to_owned()), Vec::new())
        );
    }

    fn test_chain_epoch() -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(1),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(1),
            visible_tip_hash: BlockHash::from_bytes([1; 32]),
            settled_tip_height: BlockHeight::new(1),
            settled_tip_hash: BlockHash::from_bytes([1; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(0),
        }
    }

    fn transparent_address_balance(confirmed_zat: u64) -> TransparentAddressBalance {
        TransparentAddressBalance {
            confirmed_zat,
            address_count: 1,
            chain_epoch: test_chain_epoch(),
        }
    }

    #[tokio::test]
    async fn address_utxo_byte_cap_omits_a_later_height_on_paginated_reads() {
        let reply = lightwalletd::GetAddressUtxosReply {
            height: 2,
            ..Default::default()
        };
        let encoded_bytes = lightwalletd::GetAddressUtxosReplyList {
            address_utxos: vec![reply.clone()],
        }
        .encoded_len();
        for max_entries in [Some(3), None] {
            let mut merge = AddressUtxoMerge::new(max_entries, Some(100_000));
            merge.budget = Some(AddressUtxoResponseBudget {
                entry_limit: 100_000,
                entries: 1,
                bytes: ADDRESS_UTXO_RESPONSE_MAX_BYTES - encoded_bytes,
            });
            for address_position in [0, 1] {
                merge.next_outputs.push(Reverse(NextAddressUtxo {
                    reply: reply.clone(),
                    address_position,
                    tx_index: 0,
                }));
            }
            let next = merge.next().await;
            if max_entries.is_some() {
                assert!(next.is_none());
            } else {
                assert!(matches!(
                    next,
                    Some(Err(status)) if status.code() == tonic::Code::ResourceExhausted
                ));
            }
        }
    }

    #[test]
    fn address_utxo_budget_counts_the_reply_list_encoding() -> Result<(), Status> {
        let reply = lightwalletd::GetAddressUtxosReply {
            script: vec![0; 128],
            height: 1,
            ..Default::default()
        };
        let encoded_bytes = lightwalletd::GetAddressUtxosReplyList {
            address_utxos: vec![reply.clone()],
        }
        .encoded_len();
        let mut budget = AddressUtxoResponseBudget::new(2);
        budget.bytes = ADDRESS_UTXO_RESPONSE_MAX_BYTES - encoded_bytes;
        budget.record(&reply)?;
        assert_eq!(budget.bytes, ADDRESS_UTXO_RESPONSE_MAX_BYTES);
        assert!(matches!(
            budget.record(&reply),
            Err(status) if status.code() == tonic::Code::ResourceExhausted
        ));
        Ok(())
    }

    /// Up to eight addresses read full first pages, more addresses share the
    /// budget down to 16 outputs each, and `maxEntries` caps the share.
    #[test]
    fn address_utxo_first_pages_share_the_request_budget() {
        let cases = [
            (0, None, 1_024),
            (1, None, 1_024),
            (8, None, 1_024),
            (9, None, 910),
            (60, None, 136),
            (60, Some(30), 30),
            (1, Some(3), 16),
            (1, Some(100_000), 1_024),
            (512, None, 16),
            (513, None, 16),
            (10_000, None, 16),
        ];
        for (distinct_addresses, max_entries, expected) in cases {
            assert_eq!(
                address_utxo_first_page_size(distinct_addresses, max_entries).get(),
                expected,
                "{distinct_addresses} addresses, maxEntries {max_entries:?}"
            );
        }
    }

    /// The first pages of one request hold at most 8,192 outputs together,
    /// or 16 for each distinct address past 512, the bound the merge states.
    #[test]
    fn address_utxo_first_pages_stay_within_the_stated_bound() {
        for distinct_addresses in 1..=10_000 {
            let first_page =
                usize::from(address_utxo_first_page_size(distinct_addresses, None).get());
            assert!(
                distinct_addresses * first_page
                    <= ADDRESS_UTXO_STORAGE_PAGE_BUDGET.max(16 * distinct_addresses),
                "{distinct_addresses} addresses read first pages of {first_page} outputs"
            );
        }
    }

    #[test]
    fn zero_limit_utxo_pages_share_the_budget_up_to_the_address_limit() {
        for distinct_addresses in 1..=10_000 {
            let share = usize::from(address_utxo_page_share(distinct_addresses).get());
            assert!(
                distinct_addresses * share
                    <= ADDRESS_UTXO_STORAGE_PAGE_BUDGET.max(distinct_addresses)
            );
        }
        assert_eq!(address_utxo_page_share(10_000), NonZeroU16::MIN);
    }

    /// A response source that counts its reads, can stop answering after a
    /// number of reads, and reports when it is dropped.
    struct ObservedSource {
        reads: Arc<AtomicUsize>,
        answered_reads: usize,
        dropped: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl ObservedSource {
        fn new(
            answered_reads: usize,
        ) -> (Self, Arc<AtomicUsize>, tokio::sync::oneshot::Receiver<()>) {
            let reads = Arc::new(AtomicUsize::new(0));
            let (dropped, on_drop) = tokio::sync::oneshot::channel();
            let source = Self {
                reads: Arc::clone(&reads),
                answered_reads,
                dropped: Some(dropped),
            };
            (source, reads, on_drop)
        }
    }

    impl ResponseSource for ObservedSource {
        type Message = usize;

        async fn next(&mut self) -> Option<Result<usize, Status>> {
            let read = self.reads.fetch_add(1, Ordering::SeqCst);
            if read >= self.answered_reads {
                std::future::pending::<()>().await;
            }
            Some(Ok(read))
        }
    }

    impl Drop for ObservedSource {
        fn drop(&mut self) {
            if let Some(dropped) = self.dropped.take() {
                let _ = dropped.send(());
            }
        }
    }

    #[tokio::test]
    async fn response_stream_reads_no_further_ahead_of_an_unread_client_than_its_capacity() {
        const CAPACITY: usize = 8;
        let (source, reads, _on_drop) = ObservedSource::new(usize::MAX);

        let _response = spawn_response_stream(source, CAPACITY);
        // The source answers at once, so the reader task reaches its bound
        // during this sleep.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert_eq!(reads.load(Ordering::SeqCst), CAPACITY);
    }

    #[tokio::test]
    async fn response_stream_drops_its_source_when_the_client_leaves_during_a_read()
    -> Result<(), Status> {
        let (source, reads, on_drop) = ObservedSource::new(1);
        let mut response = spawn_response_stream(source, 8);
        assert_eq!(response.next().await.transpose()?, Some(0));
        while reads.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }

        drop(response);

        tokio::time::timeout(std::time::Duration::from_secs(5), on_drop)
            .await
            .map_err(|_| Status::deadline_exceeded("the source outlived its client"))?
            .map_err(|_| Status::internal("the source must report its drop"))
    }

    #[tokio::test]
    async fn each_once_up_to_skips_repeats_and_ends_unavailable_past_the_bound()
    -> Result<(), tokio::time::error::Elapsed> {
        // The upstream never ends, so only the bound itself can end the stream.
        let streamed = tokio_stream::iter([1, 2, 1, 2, 3, 4].map(Ok::<u8, Status>))
            .chain(tokio_stream::pending());
        let outcomes: Vec<Result<u8, Status>> = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            each_once_up_to(streamed, |id: &u8| *id, 2).collect(),
        )
        .await?;

        let codes: Vec<Result<u8, tonic::Code>> = outcomes
            .into_iter()
            .map(|outcome| outcome.map_err(|status| status.code()))
            .collect();
        assert_eq!(codes, vec![Ok(1), Ok(2), Err(tonic::Code::Unavailable)]);
        Ok(())
    }

    fn tree_state_with_frontiers(frontiers: zinder_query::TreeStateFrontiers) -> TreeState {
        TreeState {
            chain_epoch: test_chain_epoch(),
            height: BlockHeight::new(1),
            block_hash: BlockHash::from_bytes([1; 32]),
            block_time_seconds: 1_774_668_401,
            frontiers,
        }
    }

    #[test]
    fn tree_state_maps_every_pool_final_state_and_the_typed_identity() -> Result<(), Status> {
        let tree_state =
            lightwalletd_tree_state_from_hex(zinder_query::ServedTreeStateHex::from_tree_state(
                &tree_state_with_frontiers(zinder_query::TreeStateFrontiers {
                    sapling_final_state: Some(vec![0xaa]),
                    orchard_final_state: Some(vec![0xbb]),
                    ironwood_final_state: Some(vec![0xcc]),
                }),
            ))?;

        assert_eq!(
            tree_state.network,
            encode_bip70_chain_name(Network::ZcashRegtest)
        );
        assert_eq!(tree_state.height, 1);
        assert_eq!(
            tree_state.hash,
            encode_rpc_block_hash_hex(BlockHash::from_bytes([1; 32]))
        );
        assert_eq!(tree_state.time, 1_774_668_401);
        assert_eq!(tree_state.sapling_tree, "aa");
        assert_eq!(tree_state.orchard_tree, "bb");
        assert_eq!(tree_state.ironwood_tree, "cc");
        Ok(())
    }

    #[test]
    fn tree_state_reports_an_inactive_pool_as_an_empty_tree() -> Result<(), Status> {
        let tree_state =
            lightwalletd_tree_state_from_hex(zinder_query::ServedTreeStateHex::from_tree_state(
                &tree_state_with_frontiers(zinder_query::TreeStateFrontiers {
                    sapling_final_state: Some(vec![0x00, 0x00, 0x00]),
                    orchard_final_state: None,
                    ironwood_final_state: None,
                }),
            ))?;

        assert_eq!(tree_state.sapling_tree, "000000");
        assert_eq!(tree_state.orchard_tree, "");
        assert_eq!(tree_state.ironwood_tree, "");
        Ok(())
    }

    #[test]
    fn lightwalletd_balance_projection_reports_the_confirmed_total() -> Result<(), Status> {
        let value_zat = lightwalletd_balance_value_zat(transparent_address_balance(100))?;

        assert_eq!(value_zat, 100);
        Ok(())
    }

    #[test]
    fn lightwalletd_balance_projection_rejects_a_total_above_the_int64_field() {
        let outcome = lightwalletd_balance_value_zat(transparent_address_balance(u64::MAX));

        assert!(matches!(
            outcome,
            Err(status) if status.code() == tonic::Code::OutOfRange
        ));
    }

    struct PendingDropStream {
        remaining_messages: u8,
        dropped: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl PendingDropStream {
        fn new(remaining_messages: u8) -> (Self, tokio::sync::oneshot::Receiver<()>) {
            let (dropped, on_drop) = tokio::sync::oneshot::channel();
            (
                Self {
                    remaining_messages,
                    dropped: Some(dropped),
                },
                on_drop,
            )
        }
    }

    impl tonic::codegen::tokio_stream::Stream for PendingDropStream {
        type Item = Result<lightwalletd::RawTransaction, Status>;

        fn poll_next(
            mut self: Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            if self.remaining_messages == 0 {
                return std::task::Poll::Pending;
            }
            let next_byte = self.remaining_messages;
            self.remaining_messages -= 1;
            std::task::Poll::Ready(Some(Ok(lightwalletd::RawTransaction {
                data: vec![next_byte],
                height: 0,
            })))
        }
    }

    impl Drop for PendingDropStream {
        fn drop(&mut self) {
            if let Some(dropped) = self.dropped.take() {
                let _ = dropped.send(());
            }
        }
    }

    #[tokio::test]
    async fn mempool_stream_wrapper_drops_idle_upstream_when_receiver_drops() -> Result<(), Status>
    {
        let (_tip_sender, tip_receiver) = tokio::sync::watch::channel(7_u64);
        let watcher: SharedTipChangeWatcher =
            Arc::new(crate::mempool::WatchTipChangeWatcher::new(tip_receiver));
        let (upstream, on_drop) = PendingDropStream::new(0);
        let response = close_mempool_stream_on_tip_change(upstream, watcher, ChainEpochId::new(7));
        tokio::task::yield_now().await;

        drop(response);

        tokio::time::timeout(Duration::from_millis(500), on_drop)
            .await
            .map_err(|_| Status::deadline_exceeded("idle upstream outlived dropped receiver"))?
            .map_err(|_| Status::internal("upstream drop sender disappeared"))
    }

    #[tokio::test]
    async fn mempool_stream_wrapper_releases_upstream_on_closed_tip_signal_with_full_queue()
    -> Result<(), Status> {
        let (tip_sender, tip_receiver) = tokio::sync::watch::channel(7_u64);
        let watcher: SharedTipChangeWatcher =
            Arc::new(crate::mempool::WatchTipChangeWatcher::new(tip_receiver));
        let (upstream, on_drop) = PendingDropStream::new(17);
        let mut response =
            close_mempool_stream_on_tip_change(upstream, watcher, ChainEpochId::new(7));
        tokio::time::sleep(Duration::from_millis(20)).await;

        drop(tip_sender);

        tokio::time::timeout(Duration::from_millis(500), on_drop)
            .await
            .map_err(|_| Status::deadline_exceeded("upstream stayed open on closed tip signal"))?
            .map_err(|_| Status::internal("upstream drop sender disappeared"))?;
        for _ in 0..16 {
            let buffered = response
                .next()
                .await
                .ok_or_else(|| Status::internal("missing buffered message"))?;
            assert!(buffered.is_ok());
        }
        let terminal = response
            .next()
            .await
            .ok_or_else(|| Status::internal("missing UNAVAILABLE status"))?;
        let Err(status) = terminal else {
            return Err(Status::internal("expected UNAVAILABLE status after queue"));
        };
        assert_eq!(status.code(), tonic::Code::Unavailable);
        Ok(())
    }

    fn unit_mempool_entry(
        txid_byte: u8,
        fee_zat: Option<u64>,
    ) -> Result<zinder_core::MempoolEntry, zinder_core::MempoolEntryBuildError> {
        let compact_transaction_data = zinder_core::CompactTransactionData {
            fee_zat,
            sapling_outputs: vec![zinder_core::CompactSaplingOutput {
                commitment: [txid_byte; 32],
                ephemeral_key: [txid_byte; 32],
                ciphertext: [txid_byte; 52],
            }],
            ..zinder_core::CompactTransactionData::default()
        };
        zinder_core::MempoolEntry::new(
            TransactionId::from_bytes([txid_byte; 32]),
            None,
            RawTransactionBytes::new(vec![txid_byte; 16]),
            compact_transaction_data,
            zinder_core::MempoolObservation {
                first_seen_unix_millis: UnixTimestampMillis::new(1_700_000_000_000),
                first_seen_chain_epoch: test_chain_epoch(),
            },
        )
    }

    struct DelayedUnitMempoolSurface {
        fetched_pages: Arc<AtomicUsize>,
        page_two_reached: Arc<tokio::sync::Notify>,
        page_two_dropped: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    }

    struct UnitDropGuard(Option<tokio::sync::oneshot::Sender<()>>);

    impl Drop for UnitDropGuard {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }

    #[async_trait::async_trait]
    impl crate::mempool::MempoolSurface for DelayedUnitMempoolSurface {
        async fn mempool_snapshot_page(
            &self,
            _max_entries: u32,
            _from_cursor: Option<Vec<u8>>,
        ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
            self.fetched_pages.fetch_add(1, Ordering::SeqCst);
            let _drop_guard = UnitDropGuard(self.page_two_dropped.lock().take());
            self.page_two_reached.notify_waiters();
            std::future::pending::<()>().await;
            Err(MempoolSurfaceError::Unavailable {
                reason: "unreachable".to_owned(),
            })
        }

        async fn mempool_events(
            &self,
            _from_cursor: Option<zinder_store::StreamCursorTokenV1>,
        ) -> Result<crate::mempool::MempoolEventEnvelopeStream, MempoolSurfaceError> {
            Err(MempoolSurfaceError::Unavailable {
                reason: "unused in unit test".to_owned(),
            })
        }

        async fn mempool_transaction(
            &self,
            _transaction_id: TransactionId,
        ) -> Result<MempoolTransactionLookup, MempoolSurfaceError> {
            Err(MempoolSurfaceError::Unavailable {
                reason: "unused in unit test".to_owned(),
            })
        }
    }

    #[tokio::test]
    async fn mempool_snapshot_entries_waits_for_channel_capacity_before_fetching_next_page()
    -> Result<(), Box<dyn std::error::Error>> {
        let fetched_pages = Arc::new(AtomicUsize::new(0));
        let page_two_reached = Arc::new(tokio::sync::Notify::new());
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let surface: SharedMempoolSurface = Arc::new(DelayedUnitMempoolSurface {
            fetched_pages: Arc::clone(&fetched_pages),
            page_two_reached: Arc::clone(&page_two_reached),
            page_two_dropped: parking_lot::Mutex::new(Some(dropped_tx)),
        });
        let first_entries = (0..MEMPOOL_SNAPSHOT_ENTRY_CHANNEL_CAPACITY)
            .map(|idx| unit_mempool_entry(u8::try_from(idx + 1).unwrap_or(u8::MAX), Some(10)))
            .collect::<Result<Vec<_>, _>>()?;
        let first_page = MempoolSnapshotPage {
            chain_epoch_id: ChainEpochId::new(1),
            events_resume_cursor: None,
            entries: first_entries,
            next_cursor: Some(vec![1]),
        };

        let mut entry_stream = mempool_snapshot_entries(surface, first_page, None);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(fetched_pages.load(Ordering::SeqCst), 0);

        let page_two_wait = page_two_reached.notified();
        let first_entry = entry_stream
            .next()
            .await
            .ok_or_else(|| Status::internal("missing first entry"))??;
        assert_eq!(
            first_entry.transaction_id(),
            TransactionId::from_bytes([1; 32])
        );
        tokio::time::timeout(Duration::from_secs(2), page_two_wait).await?;
        assert_eq!(fetched_pages.load(Ordering::SeqCst), 1);

        drop(entry_stream);
        tokio::time::timeout(Duration::from_secs(2), dropped_rx).await??;
        Ok(())
    }

    #[test]
    fn single_page_mempool_snapshot_entries_runs_inline_without_spawning()
    -> Result<(), Box<dyn std::error::Error>> {
        let fetched_pages = Arc::new(AtomicUsize::new(0));
        let surface: SharedMempoolSurface = Arc::new(DelayedUnitMempoolSurface {
            fetched_pages: Arc::clone(&fetched_pages),
            page_two_reached: Arc::new(tokio::sync::Notify::new()),
            page_two_dropped: parking_lot::Mutex::new(None),
        });
        let first_page = MempoolSnapshotPage {
            chain_epoch_id: ChainEpochId::new(1),
            events_resume_cursor: None,
            entries: vec![
                unit_mempool_entry(1, Some(10))?,
                unit_mempool_entry(2, Some(11))?,
            ],
            next_cursor: None,
        };

        // Constructing and draining outside a Tokio runtime proves no
        // tokio::spawn or mpsc channel is used on the single-page path.
        let mut entry_stream = mempool_snapshot_entries(surface, first_page, None);
        assert!(matches!(
            entry_stream,
            MempoolSnapshotEntryStream::SinglePage(_)
        ));
        let mut collected = Vec::new();
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        loop {
            match tonic::codegen::tokio_stream::Stream::poll_next(
                Pin::new(&mut entry_stream),
                &mut cx,
            ) {
                std::task::Poll::Ready(Some(entry)) => collected.push(entry?.transaction_id()),
                std::task::Poll::Ready(None) => break,
                std::task::Poll::Pending => {
                    return Err("single-page mempool snapshot stream yielded Pending".into());
                }
            }
        }
        assert_eq!(
            collected,
            vec![
                TransactionId::from_bytes([1; 32]),
                TransactionId::from_bytes([2; 32]),
            ]
        );
        assert_eq!(fetched_pages.load(Ordering::SeqCst), 0);
        Ok(())
    }

    struct CountingEntryStream {
        entries: std::vec::IntoIter<Result<zinder_core::MempoolEntry, Status>>,
        dropped: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl tonic::codegen::tokio_stream::Stream for CountingEntryStream {
        type Item = Result<zinder_core::MempoolEntry, Status>;

        fn poll_next(
            mut self: Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            std::task::Poll::Ready(self.entries.next())
        }
    }

    impl Drop for CountingEntryStream {
        fn drop(&mut self) {
            if let Some(sender) = self.dropped.take() {
                let _ = sender.send(());
            }
        }
    }

    #[tokio::test]
    async fn mempool_compact_tx_stream_drops_upstream_and_terminates_on_encode_error()
    -> Result<(), Box<dyn std::error::Error>> {
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let upstream = CountingEntryStream {
            entries: vec![
                Ok(unit_mempool_entry(0x11, Some(10))?),
                Ok(unit_mempool_entry(0x22, Some(u64::from(u32::MAX) + 1))?),
                Ok(unit_mempool_entry(0x33, Some(10))?),
            ]
            .into_iter(),
            dropped: Some(dropped_tx),
        };
        let shape = CompactBlockShape::for_mempool(&[])?;
        let mut tx_stream = MempoolCompactTxStream::new(upstream, shape);

        let first = tx_stream
            .next()
            .await
            .ok_or_else(|| Status::internal("missing first compact tx"))??;
        assert_eq!(first.txid, vec![0x11; 32]);

        let second = tx_stream
            .next()
            .await
            .ok_or_else(|| Status::internal("missing encode error"))?;
        let Err(status) = second else {
            return Err("expected DataLoss error on oversized fee".into());
        };
        assert_eq!(status.code(), tonic::Code::DataLoss);
        tokio::time::timeout(Duration::from_secs(2), dropped_rx).await??;
        assert!(tx_stream.next().await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn mempool_compact_tx_stream_omits_opaque_entries()
    -> Result<(), Box<dyn std::error::Error>> {
        let opaque_entry = zinder_core::MempoolEntry::opaque(
            TransactionId::from_bytes([0x22; 32]),
            None,
            RawTransactionBytes::new(vec![0xff; 4]),
            zinder_core::MempoolObservation {
                first_seen_unix_millis: UnixTimestampMillis::new(1_700_000_000_000),
                first_seen_chain_epoch: test_chain_epoch(),
            },
        );
        let upstream = stream::iter(vec![
            Ok(unit_mempool_entry(0x11, Some(10))?),
            Ok(opaque_entry),
            Ok(unit_mempool_entry(0x33, Some(10))?),
        ]);
        let shape = CompactBlockShape::for_mempool(&[])?;

        let txids = MempoolCompactTxStream::new(upstream, shape)
            .map(|message| message.map(|message| message.txid))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, Status>>()?;

        assert_eq!(txids, vec![vec![0x11; 32], vec![0x33; 32]]);
        Ok(())
    }

    /// Buffered messages of a client stream arrive without a wait, so only the
    /// turns let another task run.
    #[tokio::test]
    async fn buffered_streamed_addresses_let_other_tasks_run() {
        let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let other_task = tokio::spawn({
            let runs = Arc::clone(&runs);
            async move {
                loop {
                    runs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tokio::task::yield_now().await;
                }
            }
        });
        let turns = 8;
        let buffered = tokio_stream::iter(
            (0..=turns * super::ADDRESSES_PER_DECODING_TURN)
                .map(|_| Ok(lightwalletd::Address::default())),
        );
        let received = super::streamed_addresses(buffered)
            .collect::<Vec<_>>()
            .await;
        let runs = runs.load(std::sync::atomic::Ordering::Relaxed);
        other_task.abort();
        assert_eq!(
            received.len(),
            turns * super::ADDRESSES_PER_DECODING_TURN + 1
        );
        assert!(runs >= turns, "another task ran {runs} times");
    }

    #[test]
    fn parse_compat_receivable_address_preserves_malformed_and_length_error_details()
    -> Result<(), Box<dyn std::error::Error>> {
        let malformed = "not-a-valid-zcash-address";
        let expected_malformed = parse_transparent_receiver(malformed, Network::ZcashMainnet)
            .err()
            .ok_or("malformed address must fail")?
            .to_string();
        let malformed_status =
            super::parse_compat_receivable_address(malformed, Network::ZcashMainnet)
                .err()
                .ok_or("malformed address must be rejected")?;
        assert_eq!(malformed_status.code(), tonic::Code::InvalidArgument);
        assert_eq!(malformed_status.message(), expected_malformed);

        let overlong = "t".repeat(150);
        let expected_overlong = parse_transparent_receiver(&overlong, Network::ZcashMainnet)
            .err()
            .ok_or("overlong address must fail")?
            .to_string();
        let overlong_status =
            super::parse_compat_receivable_address(&overlong, Network::ZcashMainnet)
                .err()
                .ok_or("overlong address must be rejected")?;
        assert_eq!(overlong_status.code(), tonic::Code::InvalidArgument);
        assert_eq!(overlong_status.message(), expected_overlong);
        assert!(
            overlong_status.message().contains("150"),
            "expected byte count in overlong error detail: {}",
            overlong_status.message()
        );
        Ok(())
    }

    #[derive(Clone)]
    struct PqCoverageTestQuery(WalletServingQuery<()>);

    #[async_trait::async_trait]
    impl WalletQueryApi for PqCoverageTestQuery {
        fn chain_coverage_at(
            &self,
            chain_epoch: &ChainEpoch,
        ) -> Option<zinder_core::ChainCoverage> {
            self.0.chain_coverage_at(chain_epoch)
        }

        fn native_endpoint_capabilities(&self) -> &zinder_query::NativeWalletEndpointCapabilities {
            self.0.native_endpoint_capabilities()
        }

        fn upstream_node_capabilities(&self) -> Option<zinder_query::UpstreamNodeCapabilities> {
            self.0.upstream_node_capabilities()
        }

        async fn network_upgrade_schedule(
            &self,
        ) -> Result<zinder_query::NetworkUpgradeSchedule, QueryError> {
            self.0.network_upgrade_schedule().await
        }

        async fn network_upgrade_activations(
            &self,
        ) -> Result<NetworkUpgradeActivations, QueryError> {
            self.0.network_upgrade_activations().await
        }

        async fn served_network_upgrades(&self) -> Result<ServedNetworkUpgrades, QueryError> {
            let mut upgrades = WalletQueryApi::served_network_upgrades(&self.0).await?;
            upgrades.serves_post_quantum_addresses = true;
            Ok(upgrades)
        }

        async fn visible_tip_block(
            &self,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::VisibleTipBlock, QueryError> {
            self.0.visible_tip_block(at_epoch_id).await
        }

        async fn hold_visible_tip_block(
            &self,
        ) -> Result<(zinder_query::VisibleTipBlock, ChainEpochHold), QueryError> {
            self.0.hold_visible_tip_block().await
        }

        async fn settled_tip_block(
            &self,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::SettledTipBlock, QueryError> {
            self.0.settled_tip_block(at_epoch_id).await
        }

        async fn block_id_by_selector(
            &self,
            selector: BlockSelector,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::BlockIdAtEpoch, QueryError> {
            self.0.block_id_by_selector(selector, at_epoch_id).await
        }

        async fn block_header_by_selector(
            &self,
            selector: BlockSelector,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::BlockHeaderAtEpoch, QueryError> {
            self.0.block_header_by_selector(selector, at_epoch_id).await
        }

        async fn compact_block_at(
            &self,
            height: BlockHeight,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::CompactBlockAtEpoch, QueryError> {
            self.0.compact_block_at(height, at_epoch_id).await
        }

        async fn compact_blocks_in_range_up_to(
            &self,
            block_range: zinder_core::BlockHeightRange,
            order: zinder_store::HeightOrder,
            max_bytes: usize,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::CompactBlockRange, QueryError> {
            self.0
                .compact_blocks_in_range_up_to(block_range, order, max_bytes, at_epoch_id)
                .await
        }

        async fn full_block_at(
            &self,
            height: BlockHeight,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::FullBlock, QueryError> {
            self.0.full_block_at(height, at_epoch_id).await
        }

        async fn full_blocks_in_range(
            &self,
            block_range: zinder_core::BlockHeightRange,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::FullBlockStream, QueryError> {
            self.0.full_blocks_in_range(block_range, at_epoch_id).await
        }

        async fn transaction(
            &self,
            transaction_id: TransactionId,
            at_epoch_id: Option<ChainEpochId>,
            deadline: Option<TokioInstant>,
        ) -> Result<TransactionStatus, QueryError> {
            self.0
                .transaction(transaction_id, at_epoch_id, deadline)
                .await
        }

        async fn transparent_addresses_unspent_outputs(
            &self,
            addresses: Vec<TransparentLockHash>,
            start_height: BlockHeight,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<TransparentAddressUnspentOutputs, QueryError> {
            self.0
                .transparent_addresses_unspent_outputs(addresses, start_height, at_epoch_id)
                .await
        }

        async fn transparent_address_unspent_outputs_on_demand(
            &self,
            request: zinder_query::TransparentAddressUnspentOutputsRequest,
            first_page_size: NonZeroU16,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<TransparentAddressUnspentOutputs, QueryError> {
            self.0
                .transparent_address_unspent_outputs_on_demand(
                    request,
                    first_page_size,
                    at_epoch_id,
                )
                .await
        }

        async fn transparent_addresses_unspent_outputs_on_demand(
            &self,
            request: TransparentAddressesUnspentOutputsBatchRequest,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<Vec<TransparentAddressUnspentOutputs>, QueryError> {
            self.0
                .transparent_addresses_unspent_outputs_on_demand(request, at_epoch_id)
                .await
        }

        async fn transparent_address_tx_ids_in_range(
            &self,
            request: TransparentAddressTxIdsInRangeRequest,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::TransparentAddressTxIds, QueryError> {
            self.0
                .transparent_address_tx_ids_in_range(request, at_epoch_id)
                .await
        }

        async fn transparent_outpoint_spend_status(
            &self,
            outpoints: Vec<zinder_core::TransparentOutPoint>,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::TransparentOutpointSpendStatuses, QueryError> {
            self.0
                .transparent_outpoint_spend_status(outpoints, at_epoch_id)
                .await
        }

        async fn transparent_address_balance(
            &self,
            addresses: Vec<TransparentLockHash>,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_core::TransparentAddressBalance, QueryError> {
            self.0
                .transparent_address_balance(addresses, at_epoch_id)
                .await
        }

        async fn tree_state_at(
            &self,
            height: BlockHeight,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::TreeState, QueryError> {
            self.0.tree_state_at(height, at_epoch_id).await
        }

        async fn tree_state_hex_at(
            &self,
            height: BlockHeight,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::ServedTreeStateHex, QueryError> {
            self.0.tree_state_hex_at(height, at_epoch_id).await
        }

        async fn latest_tree_state_checkpoint(
            &self,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::TreeState, QueryError> {
            self.0.latest_tree_state_checkpoint(at_epoch_id).await
        }

        async fn latest_tree_state_checkpoint_hex(
            &self,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::ServedTreeStateHex, QueryError> {
            self.0.latest_tree_state_checkpoint_hex(at_epoch_id).await
        }

        async fn subtree_roots(
            &self,
            subtree_root_range: SubtreeRootRange,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<SubtreeRoots, QueryError> {
            self.0.subtree_roots(subtree_root_range, at_epoch_id).await
        }

        async fn chain_events(
            &self,
            from_cursor: Option<zinder_store::StreamCursorTokenV1>,
            family: zinder_store::ChainEventStreamFamily,
        ) -> Result<zinder_query::ChainEvents, QueryError> {
            self.0.chain_events(from_cursor, family).await
        }

        async fn resolve_chain_events_start(
            &self,
            start: zinder_store::EventStreamStartPosition,
            requested_family: zinder_store::ChainEventStreamFamily,
        ) -> Result<zinder_store::ChainEventStreamResume, QueryError> {
            self.0
                .resolve_chain_events_start(start, requested_family)
                .await
        }

        async fn broadcast_transaction(
            &self,
            raw_transaction: RawTransactionBytes,
        ) -> Result<TransactionBroadcastOutcome, QueryError> {
            WalletQueryApi::broadcast_transaction(&self.0, raw_transaction).await
        }

        async fn standard_fee(&self) -> Result<zinder_core::StandardFee, QueryError> {
            WalletQueryApi::standard_fee(&self.0).await
        }
    }

    fn pq_coverage_filter(
        address: &str,
        start: u64,
        end: u64,
    ) -> lightwalletd::TransparentAddressBlockFilter {
        lightwalletd::TransparentAddressBlockFilter {
            address: address.to_owned(),
            range: Some(lightwalletd::BlockRange {
                start: Some(lightwalletd::BlockId {
                    height: start,
                    hash: Vec::new(),
                }),
                end: Some(lightwalletd::BlockId {
                    height: end,
                    hash: Vec::new(),
                }),
                pool_types: Vec::new(),
            }),
        }
    }

    fn make_pq_coverage_adapter(
        nu8_height: u32,
    ) -> Result<LightwalletdGrpcAdapter<PqCoverageTestQuery>, Box<dyn std::error::Error>> {
        use zinder_query::{
            RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot,
            WalletServingReadPair,
        };
        use zinder_testkit::{
            CanonicalBaseline, CanonicalWriterFixture, ChainFixture, Nu8RegtestChain,
        };

        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::All)
            .extend_blocks(3);
        let upgrades = Nu8RegtestChain::load()?
            .activations()
            .activations()
            .iter()
            .cloned()
            .map(|upgrade| {
                let activation_height = if upgrade.name == "NU8" {
                    BlockHeight::new(nu8_height)
                } else {
                    BlockHeight::new(1)
                };
                zinder_core::NetworkUpgradeActivation {
                    activation_height,
                    ..upgrade
                }
            })
            .collect();
        let activations = NetworkUpgradeActivations::new(Network::ZcashRegtest, upgrades)?;
        let mut store = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).with_history_floor(BlockHeight::new(1)),
            &activations,
        )?
        .into_serving_store_fixture()?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?;
        let query = PqCoverageTestQuery(WalletServingQuery::from_serving_pair_slot(
            WalletServingPairSlot::new(Arc::new(pair)),
        ));
        Ok(LightwalletdGrpcAdapter {
            wallet_address_index: true,
            ..LightwalletdGrpcAdapter::new(query)
        })
    }

    #[tokio::test]
    async fn post_quantum_history_rejects_nu8_below_retained_floor_and_allows_floor_at_activation()
    -> Result<(), Box<dyn std::error::Error>> {
        use compact_tx_streamer_server::CompactTxStreamer as _;
        use zinder_core::wire::encode_post_quantum_lookup;

        let used = encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0x5b; 32]);
        let unused = encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0x99; 32]);

        // NU8 (1) < retained floor (2) with start >= floor (2), used and unused receivers.
        let below = make_pq_coverage_adapter(1)?;
        for address in [&used, &unused] {
            for status in [
                below
                    .get_taddress_transactions(Request::new(pq_coverage_filter(address, 2, 3)))
                    .await
                    .err()
                    .ok_or("expected FAILED_PRECONDITION for transactions")?,
                below
                    .get_taddress_txids(Request::new(pq_coverage_filter(address, 2, 3)))
                    .await
                    .err()
                    .ok_or("expected FAILED_PRECONDITION for txids")?,
            ] {
                assert_eq!(status.code(), tonic::Code::FailedPrecondition);
                assert_eq!(
                    status
                        .get_error_details()
                        .error_info()
                        .map(|info| info.reason.as_str()),
                    Some("CANONICAL_HISTORY_UNAVAILABLE")
                );
            }
        }

        // floor (2) == activation (2) permits start >= floor on both RPCs.
        let exact = make_pq_coverage_adapter(2)?;
        for address in [&used, &unused] {
            let mut txs = exact
                .get_taddress_transactions(Request::new(pq_coverage_filter(address, 2, 3)))
                .await?
                .into_inner();
            assert!(txs.next().await.is_none());
            let mut txids = exact
                .get_taddress_txids(Request::new(pq_coverage_filter(address, 2, 3)))
                .await?
                .into_inner();
            assert!(txids.next().await.is_none());
        }
        Ok(())
    }

    #[test]
    fn settled_transaction_cache_advances_monotonically_and_evicts_lru_with_overhead() {
        let make_epoch = |id: u64, settled_height: u32, settled_hash_byte: u8| ChainEpoch {
            id: ChainEpochId::new(id),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(settled_height + 5),
            visible_tip_hash: BlockHash::from_bytes([settled_hash_byte.wrapping_add(1); 32]),
            settled_tip_height: BlockHeight::new(settled_height),
            settled_tip_hash: BlockHash::from_bytes([settled_hash_byte; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(0),
        };
        let bounds = CanonicalHistoryBounds::complete();
        let payload = |byte: u8| Arc::<[u8]>::from(vec![byte; 32]);
        let location = |height: u32, byte: u8| TransactionLocation {
            transaction_id: TransactionId::from_bytes([byte; 32]),
            block_height: BlockHeight::new(height),
            block_hash: BlockHash::from_bytes([byte; 32]),
            tx_index_in_block: 0,
            serialized_bytes_sha256: None,
        };

        let entry_cost = 32_usize.saturating_add(SETTLED_TRANSACTION_CACHE_ENTRY_OVERHEAD);
        let cache = SettledTransactionCache::with_limits(
            NonZeroUsize::MIN.saturating_add(1),
            entry_cost * 2,
        );

        let epoch_old = make_epoch(1, 10, 0x10);
        let epoch_new = make_epoch(2, 20, 0x20);
        let epoch_next = make_epoch(3, 25, 0x25);
        let epoch_reorg = make_epoch(4, 25, 0x99);

        let tx_a = TransactionId::from_bytes([1; 32]);
        let tx_b = TransactionId::from_bytes([2; 32]);
        let tx_c = TransactionId::from_bytes([3; 32]);
        let tx_stale = TransactionId::from_bytes([4; 32]);

        cache.insert(tx_a, location(10, 1), payload(1), (&epoch_new, bounds));
        cache.insert(tx_b, location(20, 2), payload(2), (&epoch_new, bounds));

        // Concurrent stale reader reads below min(settled_tip) without wiping
        // or regressing the cache, and its inserts are skipped.
        assert!(cache.get(tx_a, &epoch_old, bounds).is_some());
        assert!(cache.get(tx_b, &epoch_old, bounds).is_none());
        cache.insert(tx_stale, location(5, 4), payload(4), (&epoch_old, bounds));
        assert!(cache.get(tx_stale, &epoch_new, bounds).is_none());
        assert!(cache.get(tx_b, &epoch_new, bounds).is_some());

        // Forward advance preserves entries and LRU evicts tx_a (tx_b was promoted).
        cache.insert(tx_c, location(25, 3), payload(3), (&epoch_next, bounds));
        assert!(cache.get(tx_a, &epoch_next, bounds).is_none());
        assert!(cache.get(tx_b, &epoch_next, bounds).is_some());
        assert!(cache.get(tx_c, &epoch_next, bounds).is_some());

        // Reorg at epoch.id >= last_epoch_id invalidates the cache.
        assert!(cache.get(tx_b, &epoch_reorg, bounds).is_none());
    }

    #[tokio::test]
    async fn lightd_info_and_subtree_epoch_avoid_redundant_captures_and_holds()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_proto::compat::lightwalletd::compact_tx_streamer_server::CompactTxStreamer;

        let inner = make_pq_coverage_adapter(2)?.query_api.0;
        let holds = Arc::new(AtomicUsize::new(0));
        let served_upgrade_calls = Arc::new(AtomicUsize::new(0));
        let query = CountingCaptureQuery {
            inner,
            holds: Arc::clone(&holds),
            served_upgrade_calls: Arc::clone(&served_upgrade_calls),
            postgres: false,
        };
        let adapter = LightwalletdGrpcAdapter::new(query.clone());

        // Cold call reads the tip header (which caches tip_block_time) and
        // resolves upgrades from the post-read pair in case a refresh ran.
        let _cold = adapter
            .get_lightd_info(Request::new(lightwalletd::Empty {}))
            .await?;
        assert_eq!(holds.load(Ordering::SeqCst), 0);
        served_upgrade_calls.store(0, Ordering::SeqCst);

        // Warm call reuses upgrades captured alongside the cached tip snapshot.
        let _warm = adapter
            .get_lightd_info(Request::new(lightwalletd::Empty {}))
            .await?;
        let _epoch = query.capture_subtree_epoch().await?;

        assert_eq!(
            holds.load(Ordering::SeqCst),
            0,
            "single-shot tip and subtree epoch reads must not register epoch holds"
        );
        assert_eq!(
            served_upgrade_calls.load(Ordering::SeqCst),
            0,
            "warm GetLightdInfo must reuse upgrades captured with the tip snapshot"
        );
        Ok(())
    }

    #[derive(Clone)]
    struct CountingCaptureQuery {
        inner: WalletServingQuery<()>,
        holds: Arc<AtomicUsize>,
        served_upgrade_calls: Arc<AtomicUsize>,
        postgres: bool,
    }

    #[async_trait::async_trait]
    impl WalletQueryApi for CountingCaptureQuery {
        fn is_postgres(&self) -> bool {
            self.postgres
        }

        fn current_chain_epoch(&self) -> Option<ChainEpoch> {
            self.inner.current_chain_epoch()
        }

        fn native_endpoint_capabilities(&self) -> &zinder_query::NativeWalletEndpointCapabilities {
            self.inner.native_endpoint_capabilities()
        }

        fn upstream_node_capabilities(&self) -> Option<zinder_query::UpstreamNodeCapabilities> {
            self.inner.upstream_node_capabilities()
        }

        async fn network_upgrade_schedule(
            &self,
        ) -> Result<zinder_query::NetworkUpgradeSchedule, QueryError> {
            self.inner.network_upgrade_schedule().await
        }

        async fn network_upgrade_activations(
            &self,
        ) -> Result<NetworkUpgradeActivations, QueryError> {
            self.inner.network_upgrade_activations().await
        }

        async fn served_network_upgrades(&self) -> Result<ServedNetworkUpgrades, QueryError> {
            self.served_upgrade_calls.fetch_add(1, Ordering::SeqCst);
            WalletQueryApi::served_network_upgrades(&self.inner).await
        }

        async fn served_tip_and_network_upgrades(
            &self,
        ) -> Result<
            (
                zinder_query::ServedTipSnapshot,
                Option<ServedNetworkUpgrades>,
            ),
            QueryError,
        > {
            self.inner.served_tip_and_network_upgrades().await
        }

        async fn visible_tip_block(
            &self,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::VisibleTipBlock, QueryError> {
            self.inner.visible_tip_block(at_epoch_id).await
        }

        async fn hold_visible_tip_block(
            &self,
        ) -> Result<(zinder_query::VisibleTipBlock, ChainEpochHold), QueryError> {
            self.holds.fetch_add(1, Ordering::SeqCst);
            self.inner.hold_visible_tip_block().await
        }

        async fn settled_tip_block(
            &self,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::SettledTipBlock, QueryError> {
            self.inner.settled_tip_block(at_epoch_id).await
        }

        async fn block_id_by_selector(
            &self,
            selector: BlockSelector,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::BlockIdAtEpoch, QueryError> {
            self.inner.block_id_by_selector(selector, at_epoch_id).await
        }

        async fn block_header_by_selector(
            &self,
            selector: BlockSelector,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::BlockHeaderAtEpoch, QueryError> {
            self.inner
                .block_header_by_selector(selector, at_epoch_id)
                .await
        }

        async fn compact_block_at(
            &self,
            height: BlockHeight,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::CompactBlockAtEpoch, QueryError> {
            self.inner.compact_block_at(height, at_epoch_id).await
        }

        async fn compact_blocks_in_range_up_to(
            &self,
            block_range: zinder_core::BlockHeightRange,
            order: zinder_store::HeightOrder,
            max_bytes: usize,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::CompactBlockRange, QueryError> {
            self.inner
                .compact_blocks_in_range_up_to(block_range, order, max_bytes, at_epoch_id)
                .await
        }

        async fn full_block_at(
            &self,
            height: BlockHeight,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::FullBlock, QueryError> {
            self.inner.full_block_at(height, at_epoch_id).await
        }

        async fn full_blocks_in_range(
            &self,
            block_range: zinder_core::BlockHeightRange,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::FullBlockStream, QueryError> {
            self.inner
                .full_blocks_in_range(block_range, at_epoch_id)
                .await
        }

        async fn transaction(
            &self,
            transaction_id: TransactionId,
            at_epoch_id: Option<ChainEpochId>,
            deadline: Option<TokioInstant>,
        ) -> Result<TransactionStatus, QueryError> {
            self.inner
                .transaction(transaction_id, at_epoch_id, deadline)
                .await
        }

        async fn transparent_addresses_unspent_outputs(
            &self,
            addresses: Vec<TransparentLockHash>,
            start_height: BlockHeight,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<TransparentAddressUnspentOutputs, QueryError> {
            self.inner
                .transparent_addresses_unspent_outputs(addresses, start_height, at_epoch_id)
                .await
        }

        async fn transparent_address_unspent_outputs_on_demand(
            &self,
            request: zinder_query::TransparentAddressUnspentOutputsRequest,
            first_page_size: NonZeroU16,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<TransparentAddressUnspentOutputs, QueryError> {
            self.inner
                .transparent_address_unspent_outputs_on_demand(
                    request,
                    first_page_size,
                    at_epoch_id,
                )
                .await
        }

        async fn transparent_addresses_unspent_outputs_on_demand(
            &self,
            request: TransparentAddressesUnspentOutputsBatchRequest,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<Vec<TransparentAddressUnspentOutputs>, QueryError> {
            self.inner
                .transparent_addresses_unspent_outputs_on_demand(request, at_epoch_id)
                .await
        }

        async fn transparent_address_tx_ids_in_range(
            &self,
            request: TransparentAddressTxIdsInRangeRequest,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::TransparentAddressTxIds, QueryError> {
            self.inner
                .transparent_address_tx_ids_in_range(request, at_epoch_id)
                .await
        }

        async fn transparent_outpoint_spend_status(
            &self,
            outpoints: Vec<zinder_core::TransparentOutPoint>,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::TransparentOutpointSpendStatuses, QueryError> {
            self.inner
                .transparent_outpoint_spend_status(outpoints, at_epoch_id)
                .await
        }

        async fn transparent_address_balance(
            &self,
            addresses: Vec<TransparentLockHash>,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_core::TransparentAddressBalance, QueryError> {
            self.inner
                .transparent_address_balance(addresses, at_epoch_id)
                .await
        }

        async fn tree_state_at(
            &self,
            height: BlockHeight,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::TreeState, QueryError> {
            self.inner.tree_state_at(height, at_epoch_id).await
        }

        async fn tree_state_hex_at(
            &self,
            height: BlockHeight,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::ServedTreeStateHex, QueryError> {
            self.inner.tree_state_hex_at(height, at_epoch_id).await
        }

        async fn latest_tree_state_checkpoint(
            &self,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::TreeState, QueryError> {
            self.inner.latest_tree_state_checkpoint(at_epoch_id).await
        }

        async fn latest_tree_state_checkpoint_hex(
            &self,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<zinder_query::ServedTreeStateHex, QueryError> {
            self.inner
                .latest_tree_state_checkpoint_hex(at_epoch_id)
                .await
        }

        async fn subtree_roots(
            &self,
            range: SubtreeRootRange,
            at_epoch_id: Option<ChainEpochId>,
        ) -> Result<SubtreeRoots, QueryError> {
            self.inner.subtree_roots(range, at_epoch_id).await
        }

        async fn chain_events(
            &self,
            from_cursor: Option<zinder_store::StreamCursorTokenV1>,
            family: zinder_store::ChainEventStreamFamily,
        ) -> Result<zinder_query::ChainEvents, QueryError> {
            self.inner.chain_events(from_cursor, family).await
        }

        async fn resolve_chain_events_start(
            &self,
            start: zinder_store::EventStreamStartPosition,
            requested_family: zinder_store::ChainEventStreamFamily,
        ) -> Result<zinder_store::ChainEventStreamResume, QueryError> {
            self.inner
                .resolve_chain_events_start(start, requested_family)
                .await
        }

        async fn broadcast_transaction(
            &self,
            raw_transaction: RawTransactionBytes,
        ) -> Result<TransactionBroadcastOutcome, QueryError> {
            WalletQueryApi::broadcast_transaction(&self.inner, raw_transaction).await
        }

        async fn standard_fee(&self) -> Result<zinder_core::StandardFee, QueryError> {
            WalletQueryApi::standard_fee(&self.inner).await
        }
    }

    #[test]
    fn wallet_query_compact_block_reads_forwards_is_postgres()
    -> Result<(), Box<dyn std::error::Error>> {
        let inner = make_pq_coverage_adapter(2)?.query_api.0;
        assert!(!CompactBlockReads::is_postgres(&inner));

        let pg = CountingCaptureQuery {
            inner: inner.clone(),
            holds: Arc::new(AtomicUsize::new(0)),
            served_upgrade_calls: Arc::new(AtomicUsize::new(0)),
            postgres: true,
        };
        let local = CountingCaptureQuery {
            inner,
            holds: Arc::new(AtomicUsize::new(0)),
            served_upgrade_calls: Arc::new(AtomicUsize::new(0)),
            postgres: false,
        };
        assert!(CompactBlockReads::is_postgres(&pg));
        assert!(!CompactBlockReads::is_postgres(&local));
        Ok(())
    }

    fn epoch_with_tip(visible_tip: u32) -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(1),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(visible_tip),
            visible_tip_hash: zinder_core::BlockHash::from_bytes([1; 32]),
            settled_tip_height: BlockHeight::new(visible_tip),
            settled_tip_hash: zinder_core::BlockHash::from_bytes([1; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(0),
        }
    }

    struct DropProbe(Arc<std::sync::atomic::AtomicUsize>);

    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A clamped answer that is discarded is dropped before the read that
    /// replaces it starts, so a stream holds at most two chunks.
    #[tokio::test]
    async fn a_discarded_clamped_answer_is_dropped_before_its_replacement_is_read() {
        let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let dropped_at_each_read = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let cancel = AtomicBool::new(false);
        let range = BlockHeightRange::inclusive(BlockHeight::new(1_001), BlockHeight::new(1_600));
        let read = |_range: BlockHeightRange| {
            let dropped = Arc::clone(&dropped);
            let dropped_at_each_read = Arc::clone(&dropped_at_each_read);
            async move {
                dropped_at_each_read
                    .lock()
                    .push(dropped.load(Ordering::SeqCst));
                (
                    DropProbe(Arc::clone(&dropped)),
                    dropped_at_each_read.lock().len(),
                )
            }
        };
        let output = read_with_tip_clamp(
            (range, HeightOrder::Ascending),
            &cancel,
            read,
            |(_probe, reads): &(DropProbe, usize)| {
                if *reads == 1 {
                    TipSighting::BelowRange(epoch_with_tip(1_400))
                } else {
                    TipSighting::ReadAt(epoch_with_tip(1_400))
                }
            },
        )
        .await;
        assert!(output.is_some());
        assert_eq!(*dropped_at_each_read.lock(), vec![0, 1]);
    }

    /// A retry budget that never resolves returns no answer, and an answer
    /// that cancellation interrupts is returned for the caller to map.
    #[tokio::test]
    async fn clamped_reads_report_exhaustion_and_stop_when_cancelled() {
        let range = BlockHeightRange::inclusive(BlockHeight::new(1_001), BlockHeight::new(1_600));
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let lowering = |attempts: Arc<std::sync::atomic::AtomicUsize>| {
            move |_range: BlockHeightRange| {
                let attempts = Arc::clone(&attempts);
                async move {
                    u32::try_from(attempts.fetch_add(1, Ordering::SeqCst))
                        .map_or(1_001, |count| 1_590 - count)
                }
            }
        };
        let below = |tip: &u32| TipSighting::BelowRange(epoch_with_tip(*tip));
        let exhausted = read_with_tip_clamp(
            (range, HeightOrder::Ascending),
            &AtomicBool::new(false),
            lowering(Arc::clone(&attempts)),
            below,
        )
        .await;
        assert!(exhausted.is_none());
        assert_eq!(attempts.load(Ordering::SeqCst), MAX_TIP_CLAMP_ATTEMPTS);

        let cancelled_attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let cancelled = read_with_tip_clamp(
            (range, HeightOrder::Ascending),
            &AtomicBool::new(true),
            lowering(Arc::clone(&cancelled_attempts)),
            below,
        )
        .await;
        assert_eq!(cancelled, Some(1_590));
        assert_eq!(cancelled_attempts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn encoded_chunk_outcomes_map_cancellation_before_a_tip_below_the_chunk() {
        let below = || {
            Ok(Some(EncodedCompactBlockRangeRead::TipBelowRange {
                chain_epoch: epoch_with_tip(1_000),
            }))
        };
        let live = AtomicBool::new(false);
        let outcome = encoded_chunk_outcome(below(), ChunkView::Current, &live, Duration::ZERO);
        assert!(matches!(
            outcome,
            EncodedChunkReadOutcome::Failed {
                failure: ChunkReadFailure::TipBelowChunk(_),
                ..
            }
        ));
        let cancelled = AtomicBool::new(true);
        let outcome =
            encoded_chunk_outcome(below(), ChunkView::Current, &cancelled, Duration::ZERO);
        assert!(matches!(
            outcome,
            EncodedChunkReadOutcome::Failed {
                failure: ChunkReadFailure::Failed(ref status),
                ..
            } if status.code() == tonic::Code::Cancelled
        ));
        let outcome = encoded_chunk_outcome(
            Err(QueryError::CanonicalStore(StorageReadError::Cancelled)),
            ChunkView::Current,
            &live,
            Duration::ZERO,
        );
        assert!(matches!(
            outcome,
            EncodedChunkReadOutcome::Failed {
                failure: ChunkReadFailure::Failed(ref status),
                ..
            } if status.code() == tonic::Code::Cancelled
        ));
    }

    #[test]
    fn a_cached_read_is_exact_only_for_the_tip_it_cut_to_or_an_uncut_range() {
        let height = BlockHeight::new;
        // Uncut range: any read tip at or above its end is exact.
        assert!(cached_read_is_exact(
            height(1_500),
            height(1_400),
            height(1_400)
        ));
        // Cut range: the read must have run at the tip that cut it.
        assert!(cached_read_is_exact(
            height(1_400),
            height(1_400),
            height(1_600)
        ));
        assert!(!cached_read_is_exact(
            height(1_450),
            height(1_400),
            height(1_600)
        ));
        // A read below the cut range's end answers none of it.
        assert!(!cached_read_is_exact(
            height(1_399),
            height(1_400),
            height(1_600)
        ));
    }
}
