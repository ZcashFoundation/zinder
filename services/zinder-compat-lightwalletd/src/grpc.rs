//! gRPC implementation for the vendored lightwalletd protocol.

pub(crate) mod light_wallet;

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashSet, binary_heap::PeekMut},
    future::Future,
    num::{NonZeroU16, NonZeroU32},
    pin::Pin,
    time::{Duration, Instant},
};

use prost::Message as _;
use thiserror::Error;
use tokio::time::{Instant as TokioInstant, timeout_at};
use tokio_stream as stream;
use tokio_stream::StreamExt as _;
use tonic::{Request, Response, Status, codec::CompressionEncoding};
use tonic_types::{ErrorDetails, StatusExt as _};
use zinder_core::wire::WireDecodeError;
use zinder_core::{
    BlockHeight, BlockSelector, BroadcastAccepted, BroadcastDuplicate, BroadcastInvalidEncoding,
    BroadcastQueued, BroadcastRejected, BroadcastUnknown, ChainEpoch, ChainEpochId, CompactBlock,
    CompactTransaction, MAX_SUBTREE_ROOTS_PER_REQUEST, MinedTransaction, Network,
    NetworkUpgradeActivations, RawTransactionBytes, ShieldedProtocol, SubtreeRootIndex,
    SubtreeRootRange, TransactionBroadcastOutcome, TransactionId,
    TransparentAddressTxIndexArtifact, TransparentLockHash, TransparentUnspentOutput, TxStatus,
    wire::{
        decode_internal_transaction_id, decode_rpc_block_hash_bytes, encode_bip70_chain_name,
        encode_rpc_block_hash_bytes, encode_rpc_transaction_id_hex, has_post_quantum_lookup_prefix,
    },
};
use zinder_proto::{
    compat::lightwalletd::{self, EncodedBlock, compact_tx_streamer_server},
    wire::{LightwalletdAddressUtxoError, lightwalletd_address_utxo_message},
};
use zinder_query::{
    ArtifactKey, ChainEpochHold, MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES, PendingTransaction,
    QueryError, StorageReadError, SubtreeRoots, TRANSPARENT_UNSPENT_OUTPUT_PAGE_SIZE,
    TransactionStatus, TransactionsInOrder, TransparentAddressTxIdsInRangeRequest,
    TransparentAddressUnspentOutputs, TransparentAddressUnspentOutputsRequest, WalletQueryApi,
    WalletServingQuery, parse_transparent_lock, parse_transparent_lookup, status_from_query_error,
};
use zinder_runtime::{Readiness, RepeatedFieldGuard, ResponseCompression, RetryPushback};
use zinder_source::{NodeCapability, SourceError, TransparentReceiver, parse_transparent_receiver};
use zinder_store::{
    ArtifactFamily, CompactBlockSpliceSelection, EncodedCompactBlockRangeRequest, MempoolEvent,
    RawBlobRetention,
};

use crate::CanonicalReaderSlot;
use crate::block_methods::{
    BlockMethods, ChunkRead, ChunkReadFailure, ChunkReadOutcome, ChunkView, CompactBlockReads,
    EncodedChunkReadOutcome, RequestedBlock, TipCapture, UnaryCompactBlock, requested_block,
    view_reaches,
};
use crate::compact_block_messages::CompactBlockShape;
use crate::mempool::{
    MempoolExclusions, MempoolSnapshotPage, MempoolSurfaceError, MempoolTransactionLookup,
    SharedMempoolSurface, SharedTipChangeWatcher, TipChangeWatcherError,
};
use crate::node_tip_witness::NodeTipWitness;
use crate::ping::LightwalletdPing;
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
    block_methods: BlockMethods,
    // Set only by admission of a local wallet projection and its raw transaction source.
    wallet_address_index: bool,
    mempool_surface: Option<SharedMempoolSurface>,
    tip_change_watcher: Option<SharedTipChangeWatcher>,
    donation_address: Option<Arc<str>>,
    ping: LightwalletdPing,
    response_compression: ResponseCompression,
    /// Canonical-only view the chain-only methods read while its tip is one
    /// block above the serving pair's, when
    /// `compat.chain_view_fast_publication` is on.
    chain_view: Option<ChainView>,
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
            block_methods: BlockMethods::default(),
            wallet_address_index: false,
            mempool_surface: None,
            tip_change_watcher: None,
            donation_address: None,
            ping: LightwalletdPing::default(),
            response_compression: ResponseCompression::DISABLED,
            chain_view: None,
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

    /// Sets how old the served tip may be before `GetLatestBlock` and
    /// `GetLightdInfo` fail with `UNAVAILABLE`.
    ///
    /// The adapter defaults to [`StaleTipLimit::DISABLED`]; the
    /// `zinder-compat-lightwalletd` binary sets the configured limit.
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
    /// It also bounds the wait for a newer writer epoch in `GetTransaction`.
    /// The adapter defaults to [`TipWait::disabled`]; the
    /// `zinder-compat-lightwalletd` binary sets the configured wait.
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

    /// Serves the chain-only methods from `chain_view` while its visible tip
    /// is one block above the serving pair's.
    ///
    /// `chain_view` is published by a canonical-only publisher that admits
    /// each writer commit without waiting for the wallet projection. Only
    /// `GetLatestBlock`, `GetBlock`, `GetBlockNullifiers`, `GetBlockRange`,
    /// `GetBlockRangeNullifiers`, and `GetLightdInfo` read it; every method
    /// that reads wallet state, combines stores, or names a transaction keeps
    /// reading the pair. Each request reads one pinned view, so an answer is
    /// internally consistent, and the chain view is read only while it is one
    /// block above the pair: never behind it, and never further ahead while
    /// the wallet projection is stalled.
    ///
    /// `admission` is the chain view publisher's canonical admission: while
    /// it refuses traffic, for example once the publisher's writer
    /// attestation lapses or the writer reports a halt, the chain view is not
    /// read.
    #[must_use]
    pub fn with_chain_view(
        mut self,
        chain_view: CanonicalReaderSlot,
        admission: zinder_runtime::ComposedReadiness,
    ) -> Self {
        self.chain_view = Some(ChainView {
            slot: chain_view,
            admission,
        });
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
    /// `pqTransparentSupport` also requires the admitted NU8 schedule.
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
    ) -> Result<Response<GrpcStream<lightwalletd::CompactTx>>, Status> {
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
        Ok(Response::new(
            self.block_methods
                .end_chain_tip_stream_on_upgrade_hold(bounded_stream, "GetMempoolStream"),
        ))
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
    _hold: ChainEpochHold,
}

impl WalletView {
    fn unheld(chain_epoch: ChainEpoch) -> Self {
        Self {
            chain_epoch,
            _hold: ChainEpochHold::default(),
        }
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
                _hold: hold,
            })
            .map_err(|error| status_from_query_error(&error))
    }

    async fn capture_tip(&self) -> Result<TipCapture<WalletView>, Status> {
        self.served_tip_snapshot()
            .await
            .map(|snapshot| TipCapture {
                view: WalletView::unheld(snapshot.chain_epoch),
                block_time_unix_seconds: Some(snapshot.block_time_unix_seconds),
            })
            .map_err(|error| status_from_query_error(&error))
    }

    fn view_chain_epoch(view: &WalletView) -> ChainEpoch {
        view.chain_epoch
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
        .map_err(|error| status_from_query_error(&error))
    }

    async fn read_compact_block(
        &self,
        view: &WalletView,
        block: RequestedBlock,
    ) -> Result<CompactBlock, Status> {
        let height = resolve_block_height(self, view, block)
            .await
            .map_err(|error| status_from_query_error(&error))?;
        self.compact_block_at(height, Some(view.id))
            .await
            .map(|compact_block| compact_block.compact_block)
            .map_err(|error| status_from_query_error(&error))
    }

    async fn read_encoded_compact_block(
        &self,
        view: &WalletView,
        block: RequestedBlock,
        selection: CompactBlockSpliceSelection,
    ) -> Result<Option<EncodedBlock>, Status> {
        let height = resolve_block_height(self, view, block)
            .await
            .map_err(|error| status_from_query_error(&error))?;
        self.encoded_compact_block_at(height, selection, Some(view.id))
            .await
            .map(|encoded| encoded.map(|response| response.compact_block))
            .map_err(|error| status_from_query_error(&error))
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
        // until the fallback read ends too.
        let (read_at, at_epoch_id, fallback_view) = match view {
            ChunkView::Captured(view) => {
                (view.chain_epoch, Some(view.id), ChunkView::Captured(view))
            }
            ChunkView::Current => {
                let epoch = match self.capture_ephemeral_view().await {
                    Ok(view) => view.chain_epoch,
                    Err(status) => {
                        return EncodedChunkReadOutcome::Failed {
                            read_duration: None,
                            failure: ChunkReadFailure::Failed(status),
                        };
                    }
                };
                if !view_reaches(&epoch, request.range) {
                    return EncodedChunkReadOutcome::Failed {
                        read_duration: None,
                        failure: ChunkReadFailure::TipBelowChunk(epoch),
                    };
                }
                (epoch, None, ChunkView::Current)
            }
        };
        let started_at = Instant::now();
        let outcome = self
            .encoded_compact_block_range_up_to(request, at_epoch_id, Some(Arc::clone(&cancel)))
            .await;
        let read_duration = started_at.elapsed();
        match outcome {
            Ok(Some(range)) => {
                if cancel.load(Ordering::Acquire) {
                    EncodedChunkReadOutcome::Failed {
                        read_duration: Some(read_duration),
                        failure: ChunkReadFailure::Failed(Status::cancelled(
                            "block-range stream cancelled",
                        )),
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
                    Status::cancelled("block-range stream cancelled")
                } else {
                    status_from_query_error(&error)
                };
                EncodedChunkReadOutcome::Failed {
                    read_duration: Some(read_duration),
                    failure: ChunkReadFailure::Failed(status),
                }
            }
        }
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
        // A captured view holds its epoch until the read below ends.
        let (at_epoch_id, captured) = match read.view {
            ChunkView::Captured(view) => (Some(view.id), Some(view)),
            ChunkView::Current => {
                let view = match self.capture_ephemeral_view().await {
                    Ok(view) => view.chain_epoch,
                    Err(status) => {
                        return ChunkReadOutcome::unread(ChunkReadFailure::Failed(status));
                    }
                };
                if !view_reaches(&view, read.chunk) {
                    return ChunkReadOutcome::unread(ChunkReadFailure::TipBelowChunk(view));
                }
                // The read is unpinned, so it answers at the pair current
                // when it runs.
                (None, None)
            }
        };
        let started_at = Instant::now();
        let compact_block_range = self
            .compact_blocks_in_range_up_to(read.chunk, read.order, read.max_bytes, at_epoch_id)
            .await;
        drop(captured);
        // The read stage ends when the query returns, so it leaves out the
        // conversion's wait for a blocking thread.
        let read_duration = Some(started_at.elapsed());
        let compact_block_range = match compact_block_range {
            Ok(compact_block_range) => compact_block_range,
            Err(error) => {
                return ChunkReadOutcome {
                    read_duration,
                    converted: Err(ChunkReadFailure::Failed(status_from_query_error(&error))),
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
            Err(ChunkReadFailure::Failed(status_from_query_error(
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

impl<QueryApi> LightwalletdGrpcAdapter<QueryApi>
where
    QueryApi: WalletQueryApi + Send + Sync + 'static,
{
    /// Opens the merge of every requested address's unspent outputs at the
    /// visible chain epoch, and reads the first output of each, so a request
    /// that cannot be served fails before any row is sent.
    ///
    /// Each distinct address is read once and its rows are sent once, however
    /// often the request lists it, as lightwalletd drops a repeated address
    /// before it queries the node.
    async fn address_utxo_merge(
        &self,
        request: lightwalletd::GetAddressUtxosArg,
        response_limit: Option<NonZeroU32>,
    ) -> Result<AddressUtxoMerge, Status> {
        let response_limit = response_limit.map(|limit| u32_to_usize(limit.get()));
        let max_entries =
            NonZeroU32::new(request.max_entries).map(|max_entries| u32_to_usize(max_entries.get()));
        let mut merge = AddressUtxoMerge::new(max_entries, response_limit);
        if request.addresses.is_empty() {
            return Ok(merge);
        }

        let start_height = u32::try_from(request.start_height)
            .map_err(|_| Status::invalid_argument("startHeight exceeds u32"))?;
        let (visible_tip_block, hold) = self
            .query_api
            .hold_visible_tip_block()
            .await
            .map_err(|error| status_from_query_error(&error))?;
        merge.hold = hold;
        let mut seen_addresses = HashSet::new();
        let mut distinct_addresses = Vec::new();
        let mut post_quantum = false;
        for address in request.addresses {
            if !seen_addresses.insert(address.clone()) {
                continue;
            }
            let receiver = parse_compat_receivable_address(
                &address,
                visible_tip_block.chain_epoch.network,
                self.wallet_address_index,
            )?;
            post_quantum |= receiver.is_post_quantum();
            distinct_addresses.push((address, receiver.lock_hash()));
        }
        if post_quantum {
            self.require_post_quantum_schedule().await?;
        }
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
        for (address, lock_hash) in distinct_addresses {
            let query_request = TransparentAddressUnspentOutputsRequest {
                lock_hash,
                start_height: BlockHeight::new(start_height),
            };
            let outputs = self
                .query_api
                .transparent_address_unspent_outputs_on_demand(
                    query_request,
                    first_page_size,
                    Some(visible_tip_block.chain_epoch.id),
                )
                .await
                .map_err(|error| status_from_query_error(&error))?
                .with_on_demand_page_limit(page_size_limit);
            merge.add_address(address, outputs).await?;
        }
        Ok(merge)
    }

    /// Starts reading the mined history `filter` selects at the visible
    /// chain epoch, and reads its first page, so a request that cannot be
    /// served fails before any transaction is sent.
    async fn transparent_history(
        &self,
        filter: &lightwalletd::TransparentAddressBlockFilter,
    ) -> Result<TransparentHistory<QueryApi>, Status>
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
            self.wallet_address_index,
        )?;
        if receiver.is_post_quantum() {
            self.require_post_quantum_schedule().await?;
        }
        let request = transparent_address_tx_history_request(
            filter,
            receiver.lock_hash(),
            visible_tip_block.height,
        )?;
        TransparentHistory::start(
            self.query_api.clone(),
            request,
            (visible_tip_block.chain_epoch.id, hold),
        )
        .await
    }

    async fn require_post_quantum_schedule(&self) -> Result<(), Status> {
        let activations = self
            .query_api
            .network_upgrade_activations()
            .await
            .map_err(|error| status_from_query_error(&error))?;
        if crate::block_methods::schedules_post_quantum_transparent(&activations) {
            Ok(())
        } else {
            Err(Status::unimplemented(POST_QUANTUM_ADDRESS_UNIMPLEMENTED))
        }
    }

    /// Sums confirmed coins at the visible epoch after admitting the addresses.
    async fn compat_balance(
        &self,
        mut addresses: impl stream::Stream<Item = Result<String, Status>> + Unpin,
    ) -> Result<lightwalletd::Balance, Status> {
        // The network is fixed for the runtime, so this read pins no epoch
        // for the duration of a client's input stream.
        let network = self.compat_visible_tip_block().await?.chain_epoch.network;
        let mut distinct = DistinctBalanceAddresses::default();
        let mut post_quantum = false;
        while let Some(address) = addresses.next().await {
            let address = address?;
            let lock_hash = if has_post_quantum_lookup_prefix(&address) {
                let receiver =
                    parse_compat_balance_address(&address, network, self.wallet_address_index)?;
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
        let (visible_tip_block, _hold) = self
            .query_api
            .hold_visible_tip_block()
            .await
            .map_err(|error| status_from_query_error(&error))?;
        if post_quantum {
            self.require_post_quantum_schedule().await?;
        }
        let balance = self
            .query_api
            .transparent_address_balance(
                distinct.lock_hashes,
                Some(visible_tip_block.chain_epoch.id),
            )
            .await
            .map_err(|error| status_from_query_error(&error))?;
        let value_zat = lightwalletd_balance_value_zat(balance)?;
        Ok(lightwalletd::Balance { value_zat })
    }

    async fn compat_visible_tip_block(&self) -> Result<zinder_query::VisibleTipBlock, Status> {
        self.query_api
            .visible_tip_block(None)
            .await
            .map_err(|error| status_from_query_error(&error))
    }

    async fn tree_state_hex_for_height(
        &self,
        height: BlockHeight,
    ) -> Result<zinder_query::ServedTreeStateHex, Status>
    where
        QueryApi: Clone,
    {
        self.block_methods
            .await_tip(&self.query_api, "get_tree_state", height)
            .await?;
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

const POST_QUANTUM_ADDRESS_UNIMPLEMENTED: &str = "this lightwalletd endpoint does not serve \
     this post-quantum transparent address; use the native WalletIndex API";

/// Parses a receivable address with the lightwalletd validation messages.
fn parse_compat_receivable_address(
    text: &str,
    network: Network,
    wallet_address_index: bool,
) -> Result<TransparentReceiver, Status> {
    let receiver = parse_transparent_receiver(text, network)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    admit_compat_receiver(receiver, text, wallet_address_index)
}

/// Parses an address for a balance read with native wallet errors.
fn parse_compat_balance_address(
    text: &str,
    network: Network,
    wallet_address_index: bool,
) -> Result<TransparentReceiver, Status> {
    let receiver =
        parse_transparent_lookup(text, network).map_err(|error| status_from_query_error(&error))?;
    admit_compat_receiver(receiver, text, wallet_address_index)
}

fn admit_compat_receiver(
    receiver: TransparentReceiver,
    text: &str,
    wallet_address_index: bool,
) -> Result<TransparentReceiver, Status> {
    if let TransparentReceiver::PostQuantum(lookup) = &receiver
        && (!wallet_address_index || text != lookup.canonical())
    {
        return Err(Status::unimplemented(POST_QUANTUM_ADDRESS_UNIMPLEMENTED));
    }
    Ok(receiver)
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
        addresses: Vec<String>,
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
        request: lightwalletd::GetAddressUtxosArg,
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

    async fn get_transaction(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: Request<lightwalletd::TxFilter>,
    ) -> Result<lightwalletd::RawTransaction, Status> {
        let deadline = UnaryResponseDeadline::work_deadline(&request);
        // The view holds its epoch for the lookups below.
        let view = timeout_at(deadline, adapter.query_api.capture_view())
            .await
            .map_err(|_| canonical_transaction_timeout())??;
        let at_epoch_id = view.id;
        let filter = request.into_inner();

        if filter.hash.is_empty() {
            return Err(Status::invalid_argument("GetTransaction: specify a txid"));
        }
        let transaction_id = decode_internal_transaction_id(&filter.hash)
            .map_err(|error| wire_decode_error_to_status(&error))?;
        let lookup = match adapter
            .query_api
            .transaction(transaction_id, Some(at_epoch_id), Some(deadline))
            .await
        {
            Err(QueryError::CanonicalTransactionReadTimedOut) => {
                return Err(canonical_transaction_timeout());
            }
            other => other,
        };
        let canonical_miss = match wallet_canonical_transaction(lookup, at_epoch_id)? {
            CanonicalTransactionRead::Found(transaction) => return Ok(transaction),
            CanonicalTransactionRead::Missing(miss) => miss,
        };
        // No later read is pinned to this view, so it stops holding the epoch
        // while the mempool answers.
        drop(view);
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
                    |deadline| async move {
                        let Ok(epoch) =
                            timeout_at(deadline, adapter.query_api.capture_view()).await
                        else {
                            return Ok(None);
                        };
                        let view = epoch?;
                        let at_epoch_id = view.id;
                        let lookup = match adapter
                            .query_api
                            .transaction(transaction_id, Some(at_epoch_id), Some(deadline))
                            .await
                        {
                            Err(QueryError::CanonicalTransactionReadTimedOut) => return Ok(None),
                            other => other,
                        };
                        wallet_canonical_transaction(lookup, at_epoch_id).map(Some)
                    },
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
        let history = adapter.transparent_history(&filter).await?;
        Ok(history.into_stream())
    }

    async fn transparent_balance(
        adapter: &LightwalletdGrpcAdapter<Self>,
        addresses: Vec<String>,
    ) -> Result<lightwalletd::Balance, Status> {
        adapter
            .compat_balance(stream::iter(addresses.into_iter().map(Ok)))
            .await
    }

    async fn transparent_balance_stream(
        adapter: &LightwalletdGrpcAdapter<Self>,
        stream: tonic::Streaming<lightwalletd::Address>,
    ) -> Result<lightwalletd::Balance, Status> {
        adapter
            .compat_balance(stream.map(|received| received.map(|address| address.address)))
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
        self.capture_view().await.map(|view| view.chain_epoch)
    }

    async fn address_utxos(
        adapter: &LightwalletdGrpcAdapter<Self>,
        request: lightwalletd::GetAddressUtxosArg,
    ) -> Result<Response<lightwalletd::GetAddressUtxosReplyList>, Status> {
        let mut merge = adapter
            .address_utxo_merge(request, Some(adapter.response_limits.max_address_utxos))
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
        let merge = adapter.address_utxo_merge(request, response_limit).await?;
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
        if let Some(chain_view) = range_chain_view(self, &request).await {
            self.block_methods
                .await_range_tip(chain_view.live, "get_encoded_block_range", &request)
                .await?;
            return self
                .block_methods
                .encoded_block_range(chain_view.live, &request, CompactBlockShape::for_range)
                .await
                .map(Response::new);
        }
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_range_tip(reads, "get_encoded_block_range", &request)
            .await?;
        self.block_methods
            .encoded_block_range(reads, &request, CompactBlockShape::for_range)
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
        if let Some(chain_view) = range_chain_view(self, &request).await {
            self.block_methods
                .await_range_tip(chain_view.live, "get_encoded_block_range", &request)
                .await?;
            return self
                .block_methods
                .encoded_block_range_frames(chain_view.live, &request, CompactBlockShape::for_range)
                .await
                .map(Response::new);
        }
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_range_tip(reads, "get_encoded_block_range", &request)
            .await?;
        self.block_methods
            .encoded_block_range_frames(reads, &request, CompactBlockShape::for_range)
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
        if let Some(chain_view) = range_chain_view(self, &request).await {
            self.block_methods
                .await_range_tip(
                    chain_view.live,
                    "get_encoded_block_range_nullifiers",
                    &request,
                )
                .await?;
            return self
                .block_methods
                .encoded_block_range(
                    chain_view.live,
                    &request,
                    CompactBlockShape::for_nullifier_range,
                )
                .await
                .map(Response::new);
        }
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_range_tip(reads, "get_encoded_block_range_nullifiers", &request)
            .await?;
        self.block_methods
            .encoded_block_range(reads, &request, CompactBlockShape::for_nullifier_range)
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
        if let Some(chain_view) = range_chain_view(self, &request).await {
            self.block_methods
                .await_range_tip(
                    chain_view.live,
                    "get_encoded_block_range_nullifiers",
                    &request,
                )
                .await?;
            return self
                .block_methods
                .encoded_block_range_frames(
                    chain_view.live,
                    &request,
                    CompactBlockShape::for_nullifier_range,
                )
                .await
                .map(Response::new);
        }
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_range_tip(reads, "get_encoded_block_range_nullifiers", &request)
            .await?;
        self.block_methods
            .encoded_block_range_frames(reads, &request, CompactBlockShape::for_nullifier_range)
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
        let block = chain_only_unary_block(
            self,
            "get_block",
            request.get_ref(),
            CompactBlockShape::FULL_BLOCK,
        )
        .await?;
        block.into_encoded().map(Response::new)
    }

    async fn get_encoded_block_nullifiers(
        &self,
        request: Request<lightwalletd::BlockId>,
    ) -> Result<Response<EncodedBlock>, Status> {
        let block = chain_only_unary_block(
            self,
            "get_block_nullifiers",
            request.get_ref(),
            CompactBlockShape::BLOCK_NULLIFIERS,
        )
        .await?;
        block.into_encoded().map(Response::new)
    }
}

/// Most blocks the chain view may be ahead of the serving pair when read.
///
/// This keeps chain-only answers at most one block ahead of the wallet
/// answers, even while the wallet projection is stalled.
const CHAIN_VIEW_MAX_BLOCKS_AHEAD: u32 = 1;

/// The canonical-only view behind `compat.chain_view_fast_publication`, and
/// the admission of the publisher that keeps it.
#[derive(Clone)]
struct ChainView {
    slot: CanonicalReaderSlot,
    admission: zinder_runtime::ComposedReadiness,
}

/// A chain view generation found ahead of the serving pair for one request.
struct EligibleChainView<'a> {
    /// The chain view's live slot. Block-range streams follow it chunk by
    /// chunk, as light-wallet serving does, so a long stream never holds one
    /// generation open.
    live: &'a CanonicalReaderSlot,
    /// The generation found eligible, alone. Tip answers and point reads use
    /// it, so a publication after the check never moves them further ahead.
    pinned: CanonicalReaderSlot,
    /// The highest height a chain-only answer may reach: the pair's tip plus
    /// [`CHAIN_VIEW_MAX_BLOCKS_AHEAD`].
    read_limit: u64,
}

/// What a chain-only request reads from the chain view.
#[derive(Clone, Copy)]
enum ChainViewRead {
    /// The tip itself, for `GetLatestBlock` and the `GetLightdInfo` height.
    Tip,
    /// Blocks through this height.
    Through(u64),
    /// One block named by hash alone, whose height is known only once read.
    ByHash,
}

/// Returns `adapter`'s chain view for a chain-only request that reads `read`,
/// or `None` for the request to read the serving pair.
///
/// The chain view admits a commit before the pair does, so it is a block
/// above the pair right after each block and level with it once the pair
/// converges. It is chosen only when:
///
/// - its publisher's admission permits traffic;
/// - its tip is above the pair's and its chain epoch is newer, so a lagging
///   or same-height chain view is never read, nor, after a reorg to a
///   shorter chain that the pair already admitted, a displaced branch the
///   chain view still holds;
/// - for the tip, its tip is exactly [`CHAIN_VIEW_MAX_BLOCKS_AHEAD`] above
///   the pair's, so a tip answer is never further ahead of the wallet
///   answers, even while the wallet projection is stalled;
/// - for blocks through a height, that height is above the pair's tip, at or
///   below the chain view's, and at most the read limit. A block the chain
///   view advertised then stays readable after the chain view moves further
///   ahead, and a request never waits on the chain view for a later block.
///
/// Otherwise, and while the pair's view cannot be read, the request reads the
/// pair.
async fn eligible_chain_view<Backend: CompatBackend>(
    adapter: &LightwalletdGrpcAdapter<Backend>,
    read: ChainViewRead,
) -> Option<EligibleChainView<'_>> {
    let chain_view = adapter.chain_view.as_ref()?;
    if !chain_view
        .admission
        .admission_state()
        .cause
        .permits_traffic()
    {
        return None;
    }
    let captured = chain_view.slot.capture();
    let chain_epoch = <CanonicalReaderSlot as CompactBlockReads>::view_chain_epoch(&captured);
    let pair_epoch = {
        let reads = adapter.query_api.block_reads();
        let view = reads.capture_view().await.ok()?;
        <Backend::BlockReads as CompactBlockReads>::view_chain_epoch(&view)
    };
    let chain_tip = u64::from(chain_epoch.visible_tip_height.value());
    let pair_tip = u64::from(pair_epoch.visible_tip_height.value());
    let read_limit = pair_tip + u64::from(CHAIN_VIEW_MAX_BLOCKS_AHEAD);
    let ahead = chain_tip > pair_tip && chain_epoch.id > pair_epoch.id;
    let eligible = ahead
        && match read {
            ChainViewRead::Tip => chain_tip <= read_limit,
            ChainViewRead::Through(height) => {
                height > pair_tip && height <= chain_tip.min(read_limit)
            }
            ChainViewRead::ByHash => true,
        };
    eligible.then(|| EligibleChainView {
        live: &chain_view.slot,
        pinned: CanonicalReaderSlot::new(captured),
        read_limit,
    })
}

/// Answers a `GetBlock` or `GetBlockNullifiers` request from the chain view
/// when it is eligible, and otherwise from the serving pair.
///
/// A request by height reads the chain view only for a block above the
/// pair's tip. A request by hash alone reads the chain view first and keeps
/// its block only when it is at most the read limit; any other outcome reads
/// the pair, so a hash the pair knows is still found.
async fn chain_only_unary_block<Backend: CompatBackend>(
    adapter: &LightwalletdGrpcAdapter<Backend>,
    method: &'static str,
    request: &lightwalletd::BlockId,
    shape: CompactBlockShape,
) -> Result<UnaryCompactBlock, Status> {
    if request.height > 0 {
        if let Some(chain_view) =
            eligible_chain_view(adapter, ChainViewRead::Through(request.height)).await
        {
            return adapter
                .block_methods
                .unary_block(&chain_view.pinned, method, request, shape)
                .await;
        }
    } else if let Some(chain_view) = eligible_chain_view(adapter, ChainViewRead::ByHash).await
        && let Ok(block) = adapter
            .block_methods
            .unary_block(&chain_view.pinned, method, request, shape)
            .await
        && block
            .height()
            .is_ok_and(|height| height <= chain_view.read_limit)
    {
        return Ok(block);
    }
    adapter
        .block_methods
        .unary_block(adapter.query_api.block_reads(), method, request, shape)
        .await
}

/// Returns the chain view a block-range request reads, through the higher of
/// its two ends. A range missing either end reads the pair.
async fn range_chain_view<'a, Backend: CompatBackend>(
    adapter: &'a LightwalletdGrpcAdapter<Backend>,
    request: &lightwalletd::BlockRange,
) -> Option<EligibleChainView<'a>> {
    let start = request.start.as_ref()?.height;
    let end = request.end.as_ref()?.height;
    eligible_chain_view(adapter, ChainViewRead::Through(start.max(end))).await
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
        _request: Request<lightwalletd::ChainSpec>,
    ) -> Result<Response<lightwalletd::BlockId>, Status> {
        if let Some(chain_view) = eligible_chain_view(self, ChainViewRead::Tip).await {
            return self
                .block_methods
                .latest_block(&chain_view.pinned)
                .await
                .map(Response::new);
        }
        self.block_methods
            .latest_block(self.query_api.block_reads())
            .await
            .map(Response::new)
    }

    async fn get_block(
        &self,
        request: Request<lightwalletd::BlockId>,
    ) -> Result<Response<lightwalletd::CompactBlock>, Status> {
        let block = chain_only_unary_block(
            self,
            "get_block",
            request.get_ref(),
            CompactBlockShape::FULL_BLOCK,
        )
        .await?;
        block.into_message().map(Response::new)
    }

    async fn get_block_nullifiers(
        &self,
        request: Request<lightwalletd::BlockId>,
    ) -> Result<Response<lightwalletd::CompactBlock>, Status> {
        let block = chain_only_unary_block(
            self,
            "get_block_nullifiers",
            request.get_ref(),
            CompactBlockShape::BLOCK_NULLIFIERS,
        )
        .await?;
        block.into_message().map(Response::new)
    }

    type GetBlockRangeStream = GrpcStream<lightwalletd::CompactBlock>;

    async fn get_block_range(
        &self,
        request: Request<lightwalletd::BlockRange>,
    ) -> Result<Response<Self::GetBlockRangeStream>, Status> {
        let request = request.into_inner();
        if let Some(chain_view) = range_chain_view(self, &request).await {
            self.block_methods
                .await_range_tip(chain_view.live, "get_block_range", &request)
                .await?;
            return self
                .block_methods
                .block_range(chain_view.live, &request, CompactBlockShape::for_range)
                .await
                .map(Response::new);
        }
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_range_tip(reads, "get_block_range", &request)
            .await?;
        self.block_methods
            .block_range(reads, &request, CompactBlockShape::for_range)
            .await
            .map(Response::new)
    }

    type GetBlockRangeNullifiersStream = GrpcStream<lightwalletd::CompactBlock>;

    async fn get_block_range_nullifiers(
        &self,
        request: Request<lightwalletd::BlockRange>,
    ) -> Result<Response<Self::GetBlockRangeNullifiersStream>, Status> {
        let request = request.into_inner();
        if let Some(chain_view) = range_chain_view(self, &request).await {
            self.block_methods
                .await_range_tip(chain_view.live, "get_block_range_nullifiers", &request)
                .await?;
            return self
                .block_methods
                .block_range(
                    chain_view.live,
                    &request,
                    CompactBlockShape::for_nullifier_range,
                )
                .await
                .map(Response::new);
        }
        let reads = self.query_api.block_reads();
        self.block_methods
            .await_range_tip(reads, "get_block_range_nullifiers", &request)
            .await?;
        self.block_methods
            .block_range(reads, &request, CompactBlockShape::for_nullifier_range)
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
        let raw_transaction = RawTransactionBytes::new(request.into_inner().data);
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
        Backend::transparent_balance(self, request.into_inner().addresses)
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
        let block = requested_block(&request.into_inner(), decode_rpc_block_hash_bytes)?;
        Backend::tree_state(self, block).await.map(Response::new)
    }

    async fn get_latest_tree_state(
        &self,
        _request: Request<lightwalletd::Empty>,
    ) -> Result<Response<lightwalletd::TreeState>, Status> {
        self.query_api.latest_tree_state().await.map(Response::new)
    }

    type GetSubtreeRootsStream = GrpcStream<lightwalletd::SubtreeRoot>;

    async fn get_subtree_roots(
        &self,
        request: Request<lightwalletd::GetSubtreeRootsArg>,
    ) -> Result<Response<Self::GetSubtreeRootsStream>, Status> {
        let epoch = self.query_api.capture_subtree_epoch().await?;
        let request = request.into_inner();
        let protocol = shielded_protocol_from_request(request.shielded_protocol)?;
        let source = SubtreeRootsStream::start(
            self.query_api.clone(),
            protocol,
            &request,
            self.response_limits.max_subtree_roots,
            epoch,
        )
        .await?;

        Ok(Response::new(spawn_response_stream(
            source,
            SUBTREE_ROOT_STREAM_CHANNEL_CAPACITY,
        )))
    }

    async fn get_address_utxos(
        &self,
        request: Request<lightwalletd::GetAddressUtxosArg>,
    ) -> Result<Response<lightwalletd::GetAddressUtxosReplyList>, Status> {
        Backend::address_utxos(self, request.into_inner()).await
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
        _request: Request<lightwalletd::Empty>,
    ) -> Result<Response<lightwalletd::LightdInfo>, Status> {
        let taddr_support = self
            .query_api
            .advertises_transparent_address_support(self.wallet_address_index);
        let mut lightd_info =
            if let Some(chain_view) = eligible_chain_view(self, ChainViewRead::Tip).await {
                self.block_methods
                    .lightd_info(&chain_view.pinned, taddr_support, self.wallet_address_index)
                    .await?
            } else {
                self.block_methods
                    .lightd_info(
                        self.query_api.block_reads(),
                        taddr_support,
                        self.wallet_address_index,
                    )
                    .await?
            };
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
}

impl PendingHistoryRow {
    const fn new(permit: HistoryPermit, pending: PendingTransaction) -> Self {
        Self {
            permit: Some(permit),
            pending,
        }
    }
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
                raw_transaction_from_mined(mined_transaction_from_status(response.status)?)
            });
        let Some(permit) = self.permit.take() else {
            return std::task::Poll::Pending;
        };
        std::task::Poll::Ready((permit, message))
    }
}

impl<QueryApi> TransparentHistory<QueryApi>
where
    QueryApi: WalletQueryApi + Clone + Send + Sync + 'static,
{
    async fn start(
        query_api: QueryApi,
        request: TransparentAddressTxIdsInRangeRequest,
        (at_epoch_id, hold): (ChainEpochId, ChainEpochHold),
    ) -> Result<Self, Status> {
        let mut history = Self {
            query_api,
            request,
            at_epoch_id,
            _hold: hold,
            transactions: TransactionsInOrder::empty(),
            has_later_pages: true,
        };
        history.read_page().await?;
        Ok(history)
    }

    async fn read_page(&mut self) -> Result<(), Status> {
        let response = self
            .query_api
            .transparent_address_tx_ids_in_range(self.request.clone(), Some(self.at_epoch_id))
            .await
            .map_err(|error| status_from_query_error(&error))?;
        self.has_later_pages = response.next_cursor.is_some();
        self.request.from_cursor = response.next_cursor;
        if response.artifacts.is_empty() {
            self.transactions = TransactionsInOrder::empty();
            return Ok(());
        }
        let transaction_ids: Vec<TransactionId> = response
            .artifacts
            .into_iter()
            .map(|artifact: TransparentAddressTxIndexArtifact| artifact.transaction_id)
            .collect();
        self.transactions = self
            .query_api
            .transactions_in_order(transaction_ids, Some(self.at_epoch_id))
            .await
            .map_err(|error| status_from_query_error(&error))?;
        Ok(())
    }

    fn into_stream(mut self) -> GrpcStream<lightwalletd::RawTransaction> {
        if !self.transactions.has_remaining() && !self.has_later_pages {
            return Box::pin(stream::empty());
        }
        let (messages, queued_messages) =
            tokio::sync::mpsc::channel(TRANSPARENT_HISTORY_STREAM_CHANNEL_CAPACITY);
        tokio::spawn(async move {
            self.stream_into(messages).await;
        });
        Box::pin(tokio_stream::wrappers::ReceiverStream::new(queued_messages))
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
                    pipeline
                        .in_flight
                        .push_back(PendingHistoryRow::new(permit, pending));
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
}

impl<QueryApi> SubtreeRootsStream<QueryApi>
where
    QueryApi: SubtreeRootReads,
{
    async fn start(
        query_api: QueryApi,
        protocol: ShieldedProtocol,
        request: &lightwalletd::GetSubtreeRootsArg,
        page_limit: NonZeroU32,
        epoch: ChainEpoch,
    ) -> Result<Self, Status> {
        let available = epoch
            .tip_metadata
            .completed_subtree_count(protocol)
            .saturating_sub(request.start_index);
        let mut stream = Self {
            query_api,
            protocol,
            epoch,
            next_index: Some(request.start_index),
            remaining: if request.max_entries == 0 {
                available
            } else {
                request.max_entries.min(available)
            },
            page_limit: page_limit.min(MAX_SUBTREE_ROOT_PAGE_SIZE),
            page: Vec::new().into_iter(),
        };
        stream.read_next_page().await?;
        Ok(stream)
    }

    async fn read_next_page(&mut self) -> Result<(), Status> {
        let (Some(start_index), Some(remaining)) =
            (self.next_index, NonZeroU32::new(self.remaining))
        else {
            self.next_index = None;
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
        self.page = lightwalletd_subtree_roots(&subtree_roots).into_iter();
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

    /// Adds one distinct address and reads its first output.
    async fn add_address(
        &mut self,
        address: String,
        outputs: TransparentAddressUnspentOutputs,
    ) -> Result<(), Status> {
        self.addresses.push(MergedAddress { address, outputs });
        self.read_next_output(self.addresses.len() - 1).await
    }

    async fn read_next_output(&mut self, address_position: usize) -> Result<(), Status> {
        let Some(merged) = self.addresses.get_mut(address_position) else {
            return Ok(());
        };
        match merged.outputs.next_with_tx_index().await {
            Some(Ok((tx_index, utxo))) => {
                let reply = lightwalletd_address_utxo(&merged.address, utxo)?;
                self.next_outputs.push(Reverse(NextAddressUtxo {
                    reply,
                    address_position,
                    tx_index,
                }));
                Ok(())
            }
            Some(Err(error)) => Err(status_from_query_error(&error)),
            None => Ok(()),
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

/// Builds the native history request for a lightwalletd address filter.
///
/// The range resolves as lightwalletd resolves it on Zebra: an absent or zero
/// `range.end` means the visible tip, and both bounds are clamped to the
/// visible tip, so an end above the tip, even above `u32`, reads to the tip.
fn transparent_address_tx_history_request(
    filter: &lightwalletd::TransparentAddressBlockFilter,
    lock_hash: TransparentLockHash,
    visible_tip_height: BlockHeight,
) -> Result<TransparentAddressTxIdsInRangeRequest, Status> {
    let range = filter
        .range
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("range is required"))?;
    let start_block = range
        .start
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("range.start is required"))?;
    let start_height = height_clamped_to_tip(start_block.height, visible_tip_height);
    let end_height = match range.end.as_ref().map(|end_block| end_block.height) {
        None | Some(0) => visible_tip_height,
        Some(end_height) => height_clamped_to_tip(end_height, visible_tip_height),
    };
    if start_height > end_height {
        return Err(Status::invalid_argument(
            "range.start.height must not exceed range.end.height",
        ));
    }
    Ok(TransparentAddressTxIdsInRangeRequest {
        lock_hash,
        start_height,
        end_height,
        max_entries: NonZeroU32::MIN.saturating_add(999),
        from_cursor: None,
    })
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
    lightwalletd_address_utxo_message(address, utxo).map_err(|error| match error {
        LightwalletdAddressUtxoError::Index | LightwalletdAddressUtxoError::Value => {
            Status::data_loss(error.to_string())
        }
        LightwalletdAddressUtxoError::LockKind => Status::internal(error.to_string()),
    })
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
        return RetryPushback::Backoff.apply(zinder_proto::status_for_reason(
            zinder_proto::v1::ops::ErrorReason::ServedTipMismatch,
            format!("{error}; retry shortly"),
        ));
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
        return RetryPushback::Backoff
            .apply(Status::unavailable(format!("{error}; retry shortly")));
    }
    status_from_query_error(error)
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

/// Streams live-mempool entries page by page, starting with the
/// already-fetched first page and fetching later pages only as the consumer
/// pulls, so the walk never materializes the whole mempool.
fn mempool_snapshot_entries(
    mempool_surface: SharedMempoolSurface,
    first_page: MempoolSnapshotPage,
    opening_epoch: Option<ChainEpochId>,
) -> tokio_stream::wrappers::ReceiverStream<Result<zinder_core::MempoolEntry, Status>> {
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
    tokio_stream::wrappers::ReceiverStream::new(entry_receiver)
}

fn status_from_mempool_surface_error(error: MempoolSurfaceError) -> Status {
    match error {
        MempoolSurfaceError::Unavailable { reason } => {
            RetryPushback::Backoff.apply(Status::unavailable(reason))
        }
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

fn wallet_canonical_transaction(
    lookup: Result<TransactionStatus, QueryError>,
    at_epoch_id: ChainEpochId,
) -> Result<CanonicalTransactionRead, Status> {
    #[allow(
        clippy::wildcard_enum_match_arm,
        reason = "TxStatus is non-exhaustive; future statuses fall back to the mempool like NotFound."
    )]
    let miss = match lookup {
        Ok(response) => match response.status {
            TxStatus::Mined(mined) => {
                return Ok(CanonicalTransactionRead::Found(raw_transaction_from_mined(
                    mined,
                )?));
            }
            TxStatus::InMempool(entry) => {
                return Ok(CanonicalTransactionRead::Found(mempool_raw_transaction(
                    &entry,
                )));
            }
            _ => CanonicalTransactionMiss::NotInChain { at_epoch_id },
        },
        Err(error @ QueryError::CanonicalHistoryUnavailable { .. }) => {
            CanonicalTransactionMiss::BelowHistoryFloor(status_from_query_error(&error))
        }
        Err(error) => return Err(forwarded_read_status(&error)),
    };
    Ok(CanonicalTransactionRead::Missing(miss))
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
            metrics::counter!("zinder_compat_get_transaction_epoch_miss_total").increment(1);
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
                Status::not_found("transaction is not in the canonical chain or the live mempool")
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

    #[test]
    fn parse_compat_receivable_address_preserves_malformed_and_length_error_details()
    -> Result<(), Box<dyn std::error::Error>> {
        let malformed = "not-a-valid-zcash-address";
        let expected_malformed = parse_transparent_receiver(malformed, Network::ZcashMainnet)
            .err()
            .ok_or("malformed address must fail")?
            .to_string();
        let malformed_status =
            super::parse_compat_receivable_address(malformed, Network::ZcashMainnet, false)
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
            super::parse_compat_receivable_address(&overlong, Network::ZcashMainnet, false)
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
}
