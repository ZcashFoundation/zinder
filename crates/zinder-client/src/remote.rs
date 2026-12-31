//! Remote gRPC implementation of the chain-index contract.

#[cfg(feature = "history-proofs")]
mod authenticated_scan;

use std::collections::HashSet;
use std::future::Future;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use tokio_stream::StreamExt as _;
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};
use tonic_types::{ErrorDetails, StatusExt as _};
use tracing::warn;
use zinder_core::history::HistoryError;
use zinder_core::wire::{
    decode_rpc_block_hash_hex, decode_rpc_merkle_root_hex, decode_rpc_transaction_id_hex,
    decode_zinder_native_chain_name, encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex,
    encode_transparent_lock_hash, encode_zinder_native_chain_name,
};
use zinder_core::{
    ArtifactSchemaVersion, BlockBlobArtifact, BlockHash, BlockHeader, BlockHeight,
    BlockHeightRange, BlockSelector, ChainEpoch, ChainValuePool, ChainValuePoolsAtTip,
    CompactBlock, CompactBlockNullifiers, CompactPool, ConsensusBranchId, DataClass,
    MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST, MAX_TRANSPARENT_ADDRESSES_PER_BATCH, MempoolEntry,
    MempoolEvictionReason, MinedTransaction, MinedTransactionChainContext, Network,
    NetworkUpgradeActivation, NetworkUpgradeActivations, RawTransactionBytes, ShieldedProtocol,
    StandardFee, SubtreeRootArtifact, SubtreeRootHash, SubtreeRootIndex, SubtreeRootRange,
    TransactionBroadcastOutcome, TransactionId, TransactionLocation, TransparentAddressBalance,
    TransparentAddressTxIndexArtifact, TransparentLockHash, TransparentOutPoint,
    TransparentOutpointSpendStatus, TreeStateArtifact, TxStatus, VisibleTipPin,
};
use zinder_proto::v1::{
    chain::{self, chain_index_client::ChainIndexClient},
    wallet::{self, wallet_index_client::WalletIndexClient},
};
use zinder_proto::wire::{
    CHAIN_EVENT_FAMILY_HEADER, TransactionAbsence, WalletWireDecodeError,
    chain_coverage_from_message, chain_epoch_from_message,
    compact_block_from_message as compact_block_from_wire_message,
    compact_block_nullifiers_from_message, compact_pool_message, decode_data_class,
    decode_history_retention, mempool_entry_from_message, outpoint_message,
    standard_fee_from_message, transparent_outpoint_spend_status_entry_from_message,
    transparent_unspent_output_from_message, visible_tip_pin_message,
};

use crate::error::{ZINDER_ERROR_DOMAIN, contract_revision_refusal};
use crate::proxy::Socks5Proxy;
use crate::retry::{MAX_READ_ATTEMPTS, ReadBackoff, ReadRetry};
use crate::tls::{self, TlsRoots};

mod confirm_current;
mod explorer_index;
mod follow_blocks;
mod preflight;
mod resume_point;

use crate::{
    BlockId, Capability, CapabilityDescriptor, ChainEpochCommitted, ChainEvent, ChainEventCursor,
    ChainEventEnvelope, ChainEventStream, ChainEventStreamFamily, ChainIndex, ChainRangeReverted,
    CompactRangeQuery, DataCoverage, DataCoveragePolicy, EventStreamStart, IndexStream,
    IndexerError, MIN_SUPPORTED_CONTRACT_REVISION, MempoolEvent, MempoolEventCursor,
    MempoolEventEnvelope, MempoolEventStream, MempoolSnapshotCursor, MempoolSnapshotRequest,
    MempoolSnapshotView, MethodOmission, NetworkUpgradeSchedule, NodeServerInfo, RetryPolicy,
    ServerInfo, TransparentAddressTransactionChunk, TransparentAddressTxIdsQuery,
    TransparentAddressTxIdsStream, TransparentAddressUnspentOutputsQuery,
    TransparentAddressUnspentOutputsStream, TransparentHistoryCursor,
    TransparentOutpointSpendStatuses, TransparentUnspentOutputChunk,
};
pub use explorer_index::{
    ExplorerIndex, ExplorerPages, ExplorerResponse, ExplorerServerInfo, ExplorerSnapshot,
    explorer_messages,
};
pub use resume_point::{ChainEventsResumePoint, StoreLineageId};

/// Options for opening a remote handle: [`RemoteChainIndex`] or
/// [`ExplorerIndex`].
#[derive(Clone, Debug)]
pub struct RemoteOpenOptions {
    /// Endpoint URI: the native query endpoint, which serves `ChainIndex` and
    /// `WalletIndex`, or an `ExplorerQuery` endpoint.
    pub endpoint: String,
    /// Expected network served by the endpoint.
    pub network: Network,
}

/// Optional transport and read retry settings for [`RemoteChainIndex`] and
/// [`ExplorerIndex`].
///
/// The default uses system TLS roots, a direct connection, one attempt per
/// RPC, and a 60-second deadline for each read and stream opening.
#[derive(Clone, Default)]
#[must_use]
pub struct RemoteClientOptions {
    tls_roots: Option<TlsRoots>,
    tls_domain_name: Option<String>,
    tls_spki_pin: Option<[u8; 32]>,
    socks5_proxy: Option<String>,
    retry_reads: bool,
    call_deadline: Option<Duration>,
}

impl RemoteClientOptions {
    /// Trust the certificates in a PEM bundle in place of system roots.
    pub fn with_tls_ca_pem(mut self, bundle: impl Into<Vec<u8>>) -> Self {
        self.tls_roots = Some(TlsRoots::Pem(bundle.into()));
        self
    }

    /// Trust a collection of DER-encoded CA certificates in place of system roots.
    pub fn with_tls_ca_der(mut self, certificates: impl IntoIterator<Item = Vec<u8>>) -> Self {
        self.tls_roots = Some(TlsRoots::Der(certificates.into_iter().collect()));
        self
    }

    /// Override the TLS certificate name and HTTP/2 authority host.
    pub fn with_tls_domain_name(mut self, domain_name: impl Into<String>) -> Self {
        self.tls_domain_name = Some(domain_name.into());
        self
    }

    /// Require the SHA-256 digest of the leaf certificate's DER-encoded
    /// `SubjectPublicKeyInfo` in addition to standard TLS certificate verification.
    pub const fn with_tls_spki_pin(mut self, sha256: [u8; 32]) -> Self {
        self.tls_spki_pin = Some(sha256);
        self
    }

    /// Route every connection through an unauthenticated SOCKS5 proxy.
    ///
    /// Both `socks5://host:port` and `socks5h://host:port` send destination
    /// hostnames to the proxy for resolution.
    pub fn with_socks5_proxy(mut self, uri: impl Into<String>) -> Self {
        self.socks5_proxy = Some(uri.into());
        self
    }

    /// Allow up to four attempts per read RPC with bounded backoff.
    ///
    /// Range and history reads may retry before a stream opens. Broadcasts
    /// and event subscriptions always use a single attempt.
    pub const fn with_read_retries(mut self) -> Self {
        self.retry_reads = true;
        self
    }

    /// Bound each read attempt and each stream opening to `deadline`, in
    /// place of the 60-second default.
    ///
    /// An attempt that has no response by the deadline, or a stream whose
    /// server has not started it, fails with
    /// [`IndexerError::DeadlineExceeded`] and
    /// [`RetryPolicy::RetryWithBackoff`]. With
    /// [`with_read_retries`](Self::with_read_retries), the read retries like
    /// any other retryable failure. The deadline does not bound a stream after
    /// it opens, nor a broadcast. A zero deadline fails when the handle is
    /// built.
    pub const fn with_call_deadline(mut self, deadline: Duration) -> Self {
        self.call_deadline = Some(deadline);
        self
    }

    /// Returns the per-call deadline, refusing a zero one.
    fn resolved_call_deadline(&self) -> Result<Duration, IndexerError> {
        match self.call_deadline {
            None => Ok(DEFAULT_CALL_DEADLINE),
            Some(deadline) if deadline.is_zero() => Err(IndexerError::invalid_request(
                "call deadline must be greater than zero",
            )),
            Some(deadline) => Ok(deadline),
        }
    }
}

/// Default deadline for one read attempt or stream opening. It is longer
/// than the server's own bounds on a read, such as a forwarded node call, so
/// a slow server's typed refusal arrives first.
const DEFAULT_CALL_DEADLINE: Duration = Duration::from_mins(1);

/// Runs one read attempt or stream opening, ending it with
/// `DEADLINE_EXCEEDED` when it has no response by `deadline`.
pub(super) async fn within_call_deadline<T>(
    deadline: Duration,
    call: impl Future<Output = Result<T, tonic::Status>>,
) -> Result<T, tonic::Status> {
    tokio::time::timeout(deadline, call)
        .await
        .unwrap_or_else(|_| {
            Err(tonic::Status::deadline_exceeded(format!(
                "no response within the {deadline:?} call deadline"
            )))
        })
}

#[derive(Clone)]
struct CachedDescriptorState {
    invalidation_epoch: u64,
    descriptor: Option<Arc<ServerInfo>>,
}

/// The generated `ChainIndex` and `WalletIndex` clients, which share one
/// channel because one listener serves both services.
#[derive(Clone)]
pub(super) struct IndexClients {
    chain: ChainIndexClient<Channel>,
    wallet: WalletIndexClient<Channel>,
}

impl IndexClients {
    fn new(channel: Channel) -> Self {
        Self {
            chain: ChainIndexClient::new(channel.clone()),
            wallet: WalletIndexClient::new(channel),
        }
    }
}

/// One remote gRPC channel paired with the validated `ServerInfo` cache for
/// that exact connection slot.
pub(super) struct RemoteChannelSlot {
    client: IndexClients,
    server_info: ArcSwap<CachedDescriptorState>,
}

impl RemoteChannelSlot {
    fn new(channel: Channel) -> Self {
        Self {
            client: IndexClients::new(channel),
            server_info: ArcSwap::from_pointee(CachedDescriptorState {
                invalidation_epoch: 0,
                descriptor: None,
            }),
        }
    }

    fn client(&self) -> IndexClients {
        self.client.clone()
    }

    fn cached_descriptor(&self) -> Option<Arc<ServerInfo>> {
        self.server_info.load().descriptor.clone()
    }

    fn invalidation_epoch(&self) -> u64 {
        self.server_info.load().invalidation_epoch
    }

    fn store_descriptor_if_uninvalidated(
        &self,
        observed_invalidation_epoch: u64,
        descriptor: &Arc<ServerInfo>,
    ) -> bool {
        let mut stored = false;
        self.server_info.rcu(|current| {
            if current.invalidation_epoch == observed_invalidation_epoch {
                stored = true;
                Arc::new(CachedDescriptorState {
                    invalidation_epoch: current.invalidation_epoch,
                    descriptor: Some(Arc::clone(descriptor)),
                })
            } else {
                stored = false;
                Arc::clone(current)
            }
        });
        stored
    }

    fn invalidate_descriptor(&self) {
        self.server_info.rcu(|current| {
            Arc::new(CachedDescriptorState {
                invalidation_epoch: current.invalidation_epoch.saturating_add(1),
                descriptor: None,
            })
        });
    }
}

/// Channel slot bound to the validated `ServerInfo` descriptor that admitted
/// it.
#[derive(Clone)]
pub(super) struct AdmittedChannel {
    slot: Arc<RemoteChannelSlot>,
    descriptor: Arc<ServerInfo>,
}

impl AdmittedChannel {
    fn client(&self) -> IndexClients {
        self.slot.client()
    }

    fn slot(&self) -> &Arc<RemoteChannelSlot> {
        &self.slot
    }

    fn descriptor(&self) -> &ServerInfo {
        &self.descriptor
    }
}

enum SlotRpcFailure {
    Status {
        slot: Arc<RemoteChannelSlot>,
        status: tonic::Status,
    },
    Error(IndexerError),
}

struct UnspentOutputStreamFilter {
    addresses: HashSet<TransparentLockHash>,
    start_height: BlockHeight,
    at_epoch: Option<VisibleTipPin>,
}

/// Remote chain index backed by the native wallet gRPC API.
///
/// `RemoteChainIndex` is the recommended baseline for a server-side wallet,
/// as described in
/// [Integration surfaces §Server-side wallets](../../../docs/reference/integration-surfaces.md#server-side-wallets).
/// Zinder services that read storage directly use the service-internal
/// `WalletServingQuery` composition rather than this public client surface.
///
/// The underlying tonic `Channel` is configured with HTTP/2 keepalive and a
/// lazy connect: the connection is established on the first call and
/// re-established automatically after a transport failure. A half-open
/// connection is detected by the keepalive PING within
/// `KEEP_ALIVE_INTERVAL + KEEP_ALIVE_TIMEOUT`, so a stalled call errors out
/// instead of hanging forever. The channel multiplexes concurrent calls over
/// one HTTP/2 connection.
///
/// The channel is held behind an [`ArcSwap`] so the index can self-heal from
/// the tonic 0.14 failure mode where a stream-level h2 error leaves the
/// internal multiplexer in a state where every subsequent call returns an
/// empty `Code::Unavailable` without re-attempting the TCP/h2 handshake.
/// When a call surfaces that exact signature (Unavailable with no
/// `zinder.dev` `ErrorInfo` trailer), the index atomically swaps in a fresh
/// lazy channel built from the saved [`Endpoint`]; the next call dials a new
/// connection. Cloning the type via [`Clone`] is cheap and intentionally
/// shares the swappable channel slot.
#[derive(Clone)]
pub struct RemoteChainIndex {
    channel_slot: Arc<ArcSwap<RemoteChannelSlot>>,
    endpoint: Endpoint,
    proxy: Option<Socks5Proxy>,
    network: Network,
    retry_reads: bool,
    call_deadline: Duration,
    /// Capabilities every channel must advertise before a call uses it, as
    /// [`Self::connect_and_preflight`] records them. `None` for a lazy handle.
    required: Option<Arc<[Capability]>>,
}

/// Cadence at which HTTP/2 PING frames are sent over the channel; with
/// [`KEEP_ALIVE_TIMEOUT`], this is what makes a half-open connection
/// detectable instead of hanging in-flight calls forever.
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(20);

/// Time the channel waits for a PONG to a keepalive PING before deciding the
/// connection is dead and tearing it down so the next call re-dials.
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// Timeout for the TCP connection, TLS handshake, and internal metadata probe.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// OS-level TCP keepalive idle interval. Belt-and-braces alongside the
/// application-level HTTP/2 PING: detects connections dropped silently by
/// intermediaries that don't surface the failure to userspace.
const TCP_KEEPALIVE: Duration = Duration::from_mins(1);

/// HTTP/2 stream-level receive window the client advertises to the server.
///
/// Raised above hyper's unconfigured 2 MiB client stream window so a single
/// `CompactBlocksInRange` stream can fill a WAN bandwidth-delay product.
/// Hyper's client, not the HTTP/2 spec, chooses that 2 MiB default; other
/// stacks start from the 65,535-byte spec window.
const HTTP2_INITIAL_STREAM_WINDOW: u32 = 4 * 1024 * 1024;

/// HTTP/2 connection-level receive window the client advertises to the server.
///
/// Raised above hyper's unconfigured 5 MiB client connection window so every
/// concurrent stream shares the connection window without one stream's window
/// bounding aggregate WAN throughput.
const HTTP2_INITIAL_CONNECTION_WINDOW: u32 = 16 * 1024 * 1024;

/// Maximum DATA frame size the client advertises in `SETTINGS_MAX_FRAME_SIZE`.
///
/// A server caps the frames it sends at the value its peer advertises, so
/// raising this from hyper's 16 KiB default lets the server send 64 KiB frames
/// and reduces per-frame overhead over a WAN round trip.
const HTTP2_MAX_FRAME_SIZE: u32 = 64 * 1024;

/// Builds the tonic [`Endpoint`] for a native query endpoint, with the
/// WAN HTTP/2 flow-control and framing settings the remote index relies on.
///
/// The endpoint advertises fixed initial windows and frame size. It does not
/// enable hyper's adaptive window, because in tonic 0.14.9 and hyper 1.12.0
/// `adaptive_window(true)` resets both initial windows back to the 65,535-byte
/// spec value, discarding these larger sizes.
fn build_endpoint(uri: String) -> Result<Endpoint, IndexerError> {
    let endpoint = Channel::from_shared(uri)
        .map_err(|_| IndexerError::invalid_request("invalid endpoint URI"))?;
    Ok(endpoint
        .keep_alive_while_idle(true)
        .http2_keep_alive_interval(KEEP_ALIVE_INTERVAL)
        .keep_alive_timeout(KEEP_ALIVE_TIMEOUT)
        .connect_timeout(CONNECT_TIMEOUT)
        .tcp_keepalive(Some(TCP_KEEPALIVE))
        .initial_stream_window_size(HTTP2_INITIAL_STREAM_WINDOW)
        .initial_connection_window_size(HTTP2_INITIAL_CONNECTION_WINDOW)
        .max_frame_size(HTTP2_MAX_FRAME_SIZE))
}

impl RemoteChainIndex {
    async fn visible_tip_chain_view(&self) -> Result<Option<chain::ChainView>, IndexerError> {
        let (_slot, response) = self
            .read_rpc(
                chain::VisibleTipBlockRequest::default(),
                async |mut client, request| client.chain.visible_tip_block(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        Ok(response.into_inner().chain_view)
    }

    /// Builds a remote-chain-index handle pointed at a native query endpoint.
    ///
    /// The first RPC establishes the connection.
    pub fn connect(options: RemoteOpenOptions) -> Result<Self, IndexerError> {
        Self::connect_with_options(options, RemoteClientOptions::default())
    }

    /// Builds a lazy connection with explicit TLS, proxy, or read retry settings.
    ///
    /// Invalid settings fail here. Handshake and certificate verification
    /// failures surface when an RPC first uses the connection.
    pub fn connect_with_options(
        options: RemoteOpenOptions,
        client_options: RemoteClientOptions,
    ) -> Result<Self, IndexerError> {
        let call_deadline = client_options.resolved_call_deadline()?;
        let endpoint = tls::configure(
            build_endpoint(options.endpoint)?,
            client_options.tls_roots.as_ref(),
            client_options.tls_domain_name,
            client_options.tls_spki_pin,
            CONNECT_TIMEOUT,
        )?;
        let proxy = client_options
            .socks5_proxy
            .as_deref()
            .map(|uri| Socks5Proxy::new(uri, &endpoint))
            .transpose()?;
        let channel = connect_channel(&endpoint, proxy.as_ref());

        Ok(Self {
            channel_slot: Arc::new(ArcSwap::from_pointee(RemoteChannelSlot::new(channel))),
            endpoint,
            proxy,
            network: options.network,
            retry_reads: client_options.retry_reads,
            call_deadline,
            required: None,
        })
    }

    async fn read_rpc<Req, Resp, Fut>(
        &self,
        request: Req,
        invoke: impl Fn(IndexClients, Req) -> Fut + Send + Sync,
    ) -> Result<(Arc<RemoteChannelSlot>, tonic::Response<Resp>), SlotRpcFailure>
    where
        Req: Clone + Send,
        Fut: Future<Output = Result<tonic::Response<Resp>, tonic::Status>> + Send,
    {
        self.read_rpc_with_retry_policy(request, invoke, |status| {
            Some(IndexerError::from_status(status.clone()).retry_policy())
        })
        .await
    }

    async fn read_rpc_with_retry_policy<Req, Resp, Fut>(
        &self,
        request: Req,
        invoke: impl Fn(IndexClients, Req) -> Fut + Send + Sync,
        retry_policy: impl Fn(&tonic::Status) -> Option<RetryPolicy> + Send + Sync,
    ) -> Result<(Arc<RemoteChannelSlot>, tonic::Response<Resp>), SlotRpcFailure>
    where
        Req: Clone + Send,
        Fut: Future<Output = Result<tonic::Response<Resp>, tonic::Status>> + Send,
    {
        self.read_slot_rpc_with_retry_policy(None, request, invoke, retry_policy)
            .await
    }

    async fn read_rpc_on_admitted<Req, Resp, Fut>(
        &self,
        admitted: &AdmittedChannel,
        required_capabilities: &[Capability],
        request: Req,
        invoke: impl Fn(IndexClients, Req) -> Fut + Send + Sync,
    ) -> Result<(Arc<RemoteChannelSlot>, tonic::Response<Resp>), SlotRpcFailure>
    where
        Req: Clone + Send,
        Fut: Future<Output = Result<tonic::Response<Resp>, tonic::Status>> + Send,
    {
        self.read_slot_rpc_with_retry_policy(
            Some((Arc::clone(admitted.slot()), required_capabilities)),
            request,
            invoke,
            |status| Some(IndexerError::from_status(status.clone()).retry_policy()),
        )
        .await
    }

    async fn read_rpc_on_optional_admitted<Req, Resp, Fut>(
        &self,
        admitted: Option<&AdmittedChannel>,
        required_capabilities: &[Capability],
        request: Req,
        invoke: impl Fn(IndexClients, Req) -> Fut + Send + Sync,
    ) -> Result<(Arc<RemoteChannelSlot>, tonic::Response<Resp>), SlotRpcFailure>
    where
        Req: Clone + Send,
        Fut: Future<Output = Result<tonic::Response<Resp>, tonic::Status>> + Send,
    {
        match admitted {
            Some(admitted) => {
                self.read_rpc_on_admitted(admitted, required_capabilities, request, invoke)
                    .await
            }
            None => self.read_rpc(request, invoke).await,
        }
    }

    /// Reads with the default retry policy, requiring
    /// [`Capability::VisibleTipPin`] when `pinned`.
    async fn read_pinned_rpc<Req, Resp, Fut>(
        &self,
        pinned: bool,
        request: Req,
        invoke: impl Fn(IndexClients, Req) -> Fut + Send + Sync,
    ) -> Result<(Arc<RemoteChannelSlot>, tonic::Response<Resp>), SlotRpcFailure>
    where
        Req: Clone + Send,
        Fut: Future<Output = Result<tonic::Response<Resp>, tonic::Status>> + Send,
    {
        self.read_pinned_rpc_with_retry_policy(pinned, request, invoke, |status| {
            Some(IndexerError::from_status(status.clone()).retry_policy())
        })
        .await
    }

    /// Reads on a channel that advertises [`Capability::VisibleTipPin`] when
    /// `pinned`, including on every retry. A server without it ignores
    /// `at_visible_tip` and answers unpinned, for example with a mempool
    /// match, so a pinned read never reaches one.
    async fn read_pinned_rpc_with_retry_policy<Req, Resp, Fut>(
        &self,
        pinned: bool,
        request: Req,
        invoke: impl Fn(IndexClients, Req) -> Fut + Send + Sync,
        retry_policy: impl Fn(&tonic::Status) -> Option<RetryPolicy> + Send + Sync,
    ) -> Result<(Arc<RemoteChannelSlot>, tonic::Response<Resp>), SlotRpcFailure>
    where
        Req: Clone + Send,
        Fut: Future<Output = Result<tonic::Response<Resp>, tonic::Status>> + Send,
    {
        if !pinned {
            return self
                .read_rpc_with_retry_policy(request, invoke, retry_policy)
                .await;
        }
        let admitted = self
            .require_capabilities_channel(VISIBLE_TIP_PIN)
            .await
            .map_err(SlotRpcFailure::Error)?;
        self.read_slot_rpc_with_retry_policy(
            Some((Arc::clone(admitted.slot()), VISIBLE_TIP_PIN)),
            request,
            invoke,
            retry_policy,
        )
        .await
    }

    async fn read_slot_rpc_with_retry_policy<Req, Resp, Fut>(
        &self,
        target: Option<(Arc<RemoteChannelSlot>, &[Capability])>,
        request: Req,
        invoke: impl Fn(IndexClients, Req) -> Fut + Send + Sync,
        retry_policy: impl Fn(&tonic::Status) -> Option<RetryPolicy> + Send + Sync,
    ) -> Result<(Arc<RemoteChannelSlot>, tonic::Response<Resp>), SlotRpcFailure>
    where
        Req: Clone + Send,
        Fut: Future<Output = Result<tonic::Response<Resp>, tonic::Status>> + Send,
    {
        let (mut slot, retry_capabilities) = match target {
            Some((admitted_slot, required)) => (admitted_slot, Some(required)),
            None => (
                self.serving_slot().await.map_err(SlotRpcFailure::Error)?,
                None,
            ),
        };
        if self.retry_reads {
            let mut backoff = ReadBackoff::new();
            for _ in 1..MAX_READ_ATTEMPTS {
                match within_call_deadline(
                    self.call_deadline,
                    invoke(slot.client(), request.clone()),
                )
                .await
                {
                    Ok(response) => return Ok((slot, response)),
                    Err(status) => {
                        let Some(delay) =
                            self.retry_backoff_delay(&slot, &status, &mut backoff, &retry_policy)
                        else {
                            return Err(SlotRpcFailure::Status { slot, status });
                        };
                        tokio::time::sleep(delay).await;
                        slot = match retry_capabilities {
                            Some(required) => {
                                self.require_capabilities_channel(required)
                                    .await
                                    .map_err(SlotRpcFailure::Error)?
                                    .slot
                            }
                            None => self.serving_slot().await.map_err(SlotRpcFailure::Error)?,
                        };
                    }
                }
            }
        }
        match within_call_deadline(self.call_deadline, invoke(slot.client(), request)).await {
            Ok(response) => Ok((slot, response)),
            Err(status) => Err(SlotRpcFailure::Status { slot, status }),
        }
    }

    fn retry_backoff_delay(
        &self,
        slot: &Arc<RemoteChannelSlot>,
        status: &tonic::Status,
        backoff: &mut ReadBackoff,
        retry_policy: &impl Fn(&tonic::Status) -> Option<RetryPolicy>,
    ) -> Option<Duration> {
        if !self.retry_reads || retry_policy(status) != Some(RetryPolicy::RetryWithBackoff) {
            return None;
        }
        let retry = ReadRetry::from_status(status, has_zinder_error_info(status));
        let delay = backoff.delay(retry, true)?;
        self.recover_channel_for_slot(slot, status);
        Some(delay)
    }

    fn map_slot_rpc_failure(&self, failure: SlotRpcFailure) -> IndexerError {
        match failure {
            SlotRpcFailure::Status { slot, status } => self.map_status_for_slot(&slot, status),
            SlotRpcFailure::Error(error) => error,
        }
    }

    async fn transaction_lookup(
        &self,
        transaction_id: TransactionId,
        at_epoch: Option<VisibleTipPin>,
        status_only: bool,
    ) -> Result<TxStatus, IndexerError> {
        let required = pinned_capabilities(
            if status_only {
                &[Capability::TransactionStatus]
            } else {
                &[]
            },
            at_epoch.is_some(),
        );
        let target = if required.is_empty() {
            None
        } else {
            let admitted = self.require_capabilities_channel(&required).await?;
            Some((Arc::clone(admitted.slot()), required.as_slice()))
        };
        let response = match self
            .read_slot_rpc_with_retry_policy(
                target,
                chain::TransactionRequest {
                    transaction_id: encode_rpc_transaction_id_hex(transaction_id),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                    status_only,
                },
                async |mut client, request| client.chain.transaction(request).await,
                |status| {
                    Self::tx_status_from_lookup_failure(status, at_epoch)
                        .err()
                        .map(|error| error.retry_policy())
                },
            )
            .await
        {
            Ok((_slot, response)) => response.into_inner(),
            Err(SlotRpcFailure::Status { slot, status }) => {
                self.recover_channel_for_slot(&slot, &status);
                return Self::tx_status_from_lookup_failure(&status, at_epoch);
            }
            Err(SlotRpcFailure::Error(error)) => return Err(error),
        };
        tx_status_from_message(
            self.network,
            transaction_id,
            at_epoch,
            status_only,
            response,
        )
    }

    /// Reads `NetworkUpgradeActivations` on a channel, including every retry
    /// channel, whose endpoint advertises `required`, asking for the chain
    /// view only when `include_chain_view` is set.
    async fn read_network_upgrade_activations(
        &self,
        required: &[Capability],
        include_chain_view: bool,
    ) -> Result<chain::NetworkUpgradeActivationsResponse, IndexerError> {
        let admitted = self.require_capabilities_channel(required).await?;

        let (_slot, response) = self
            .read_rpc_on_admitted(
                &admitted,
                required,
                chain::NetworkUpgradeActivationsRequest { include_chain_view },
                async |mut client, request| client.chain.network_upgrade_activations(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        Ok(response.into_inner())
    }

    pub(super) async fn require_capabilities_channel(
        &self,
        required: &[Capability],
    ) -> Result<AdmittedChannel, IndexerError> {
        let slot = self.channel_slot.load_full();
        if let Some(descriptor) = slot.cached_descriptor()
            && ensure_advertised_capabilities(descriptor.as_ref(), required).is_ok()
        {
            return Ok(AdmittedChannel { slot, descriptor });
        }
        let admitted = self.admit_channel(true).await?;
        ensure_advertised_capabilities(admitted.descriptor(), required)?;
        Ok(admitted)
    }

    /// Reads the endpoint's validated descriptor for admission checks, binding
    /// the returned client channel to the slot whose metadata passed
    /// validation.
    pub(super) async fn admitted_channel(&self) -> Result<AdmittedChannel, IndexerError> {
        self.admit_channel(false).await
    }

    /// Returns the channel a call that needs no capability uses. A handle
    /// with preflighted requirements admits each replacement channel first,
    /// so no call reaches a server that no longer meets them.
    async fn serving_slot(&self) -> Result<Arc<RemoteChannelSlot>, IndexerError> {
        if self.required.is_none() {
            return Ok(self.channel_slot.load_full());
        }
        Ok(self.admitted_channel().await?.slot)
    }

    fn is_current_slot(&self, slot: &Arc<RemoteChannelSlot>) -> bool {
        Arc::ptr_eq(slot, &self.channel_slot.load_full())
    }

    async fn admit_channel(&self, force_refresh: bool) -> Result<AdmittedChannel, IndexerError> {
        if !force_refresh {
            let slot = self.channel_slot.load_full();
            if let Some(descriptor) = slot.cached_descriptor() {
                return Ok(AdmittedChannel { slot, descriptor });
            }
        }
        let Ok(outcome) = tokio::time::timeout(CONNECT_TIMEOUT, async {
            loop {
                if !force_refresh {
                    let slot = self.channel_slot.load_full();
                    if let Some(descriptor) = slot.cached_descriptor() {
                        return Ok(AdmittedChannel { slot, descriptor });
                    }
                }
                let (probed_slot, descriptor, stored) =
                    self.fetch_and_cache_live_server_info().await?;
                if stored
                    && self.is_current_slot(&probed_slot)
                    && probed_slot.cached_descriptor().is_some()
                {
                    return Ok(AdmittedChannel {
                        slot: probed_slot,
                        descriptor,
                    });
                }
            }
        })
        .await
        else {
            self.channel_slot.load_full().invalidate_descriptor();
            return Err(IndexerError::ServiceUnavailable {
                reason: "wallet capability lookup timed out".to_owned(),
            });
        };
        outcome
    }

    /// Issues a live `ServerInfo` probe, invalidating the probed slot's
    /// descriptor immediately on failure or validation rejection and storing a
    /// validated descriptor only when that slot stayed uninvalidated across the
    /// RPC.
    async fn fetch_and_cache_live_server_info(
        &self,
    ) -> Result<(Arc<RemoteChannelSlot>, Arc<ServerInfo>, bool), IndexerError> {
        let retry_policy =
            |status: &tonic::Status| Some(IndexerError::from_status(status.clone()).retry_policy());
        let mut backoff = ReadBackoff::new();
        let max_attempts = if self.retry_reads {
            MAX_READ_ATTEMPTS
        } else {
            1
        };
        for attempt in 1..=max_attempts {
            let slot = self.channel_slot.load_full();
            let observed_invalidation = slot.invalidation_epoch();
            // Admission also bounds the whole probe, but a direct
            // `server_info` read has only this deadline.
            match within_call_deadline(
                self.call_deadline,
                slot.client()
                    .chain
                    .server_info(Request::new(chain::ServerInfoRequest {})),
            )
            .await
            {
                Ok(response) => {
                    let descriptor = match self.decode_server_info(response.into_inner()) {
                        Ok(descriptor) => descriptor,
                        Err(error) => {
                            slot.invalidate_descriptor();
                            return Err(error);
                        }
                    };
                    let shared = Arc::new(descriptor);
                    let stored =
                        slot.store_descriptor_if_uninvalidated(observed_invalidation, &shared);
                    return Ok((slot, shared, stored));
                }
                Err(status) => {
                    slot.invalidate_descriptor();
                    if attempt < max_attempts
                        && let Some(delay) =
                            self.retry_backoff_delay(&slot, &status, &mut backoff, &retry_policy)
                    {
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    return Err(self.map_status_for_slot(&slot, status));
                }
            }
        }
        Err(IndexerError::ServiceUnavailable {
            reason: "wallet capability lookup exhausted retry attempts".to_owned(),
        })
    }

    /// Opens one `CompactBlocksInRange` call for `query`.
    async fn compact_block_range_request(
        &self,
        query: CompactRangeQuery,
        admitted: Option<&AdmittedChannel>,
        required_capabilities: &[Capability],
    ) -> Result<IndexStream<CompactBlock>, IndexerError> {
        let blocks = self
            .compact_block_range_call_with_retry_hint(query, None, admitted, required_capabilities)
            .await
            .map_err(|failure| failure.error)?;
        Ok(Box::pin(blocks.map(|block| {
            block
                .map(|(_, block)| block)
                .map_err(|failure| failure.error)
        })))
    }

    /// Opens one `CompactBlocksInRange` call for `query`, yielding each block
    /// with the settled tip its call's header reports.
    ///
    /// With `settled_tip`, a header that reports another block at that height
    /// is malformed: both settled tips are ancestors of the pinned visible
    /// tip. A header at another height comes from a reader with another
    /// reorg window and is accepted.
    pub(super) async fn compact_block_range_call_with_retry_hint(
        &self,
        query: CompactRangeQuery,
        settled_tip: Option<BlockId>,
        admitted: Option<&AdmittedChannel>,
        required_capabilities: &[Capability],
    ) -> Result<CompactRangeStream<(BlockId, CompactBlock)>, CompactRangeFailure> {
        let pinned_admission = if query.at_epoch.is_some() {
            let required = pinned_capabilities(required_capabilities, true);
            let admitted = match admitted {
                Some(admitted)
                    if ensure_advertised_capabilities(admitted.descriptor(), &required).is_ok() =>
                {
                    admitted.clone()
                }
                Some(_) | None => self
                    .require_capabilities_channel(&required)
                    .await
                    .map_err(compact_range_failure_from_error)?,
            };
            Some((admitted, required))
        } else {
            None
        };
        let (admitted, required_capabilities) = match &pinned_admission {
            Some((admitted, required)) => (Some(admitted), required.as_slice()),
            None => (admitted, required_capabilities),
        };
        let (slot, response) = match self
            .read_rpc_on_optional_admitted(
                admitted,
                required_capabilities,
                chain::CompactBlocksInRangeRequest {
                    start_height: query.start_height.value(),
                    end_height: query.end_height.value(),
                    at_epoch_id: None,
                    at_visible_tip: query.at_epoch.map(visible_tip_pin_message),
                    pool_types: encode_compact_pools(&query.pools),
                },
                async |mut client, request| client.chain.compact_blocks_in_range(request).await,
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(SlotRpcFailure::Status { slot, status }) => {
                return Err(self
                    .compact_range_failure_for_slot(&slot, status)
                    .map_error(pre_header_error));
            }
            Err(SlotRpcFailure::Error(error)) => {
                return Err(compact_range_failure_from_error(error));
            }
        };
        let recovery = self.clone();
        let recovery_slot = Arc::clone(&slot);
        let wire_stream =
            tokio_stream::StreamExt::map(response.into_inner(), move |chunk_result| {
                chunk_result.map_err(|status| {
                    recovery.compact_range_failure_for_slot(&recovery_slot, status)
                })
            });
        Ok(compact_range_stream(
            Box::pin(wire_stream),
            CompactBlockRangeStreamState::new(
                self.network,
                query.at_epoch,
                BlockHeightRange::inclusive(query.start_height, query.end_height),
            )
            .with_settled_tip(settled_tip),
            CompactBlockRangeStreamState::accept_with_settled_tip,
        ))
    }

    fn compact_range_failure_for_slot(
        &self,
        slot: &Arc<RemoteChannelSlot>,
        status: tonic::Status,
    ) -> CompactRangeFailure {
        let retry = ReadRetry::from_status(&status, has_zinder_error_info(&status));
        CompactRangeFailure {
            error: self.map_status_for_slot(slot, status),
            retry,
        }
    }

    fn unspent_outputs_stream(
        &self,
        slot: Arc<RemoteChannelSlot>,
        response: tonic::Streaming<wallet::TransparentUnspentOutputsChunk>,
        filter: UnspentOutputStreamFilter,
    ) -> TransparentAddressUnspentOutputsStream {
        let recovery = self.clone();
        let addresses = Arc::new(filter.addresses);
        let start_height = filter.start_height;
        let at_epoch = filter.at_epoch;
        let decoded = futures_util::stream::unfold(Some((response, None, slot)), move |state| {
            let recovery = recovery.clone();
            let addresses = Arc::clone(&addresses);
            async move {
                let (mut response, mut chain_epoch, slot) = state?;
                loop {
                    let message = match response.message().await {
                        Ok(Some(message)) => message,
                        Ok(None) => {
                            return missing_transparent_unspent_header_error(chain_epoch.is_some())
                                .map(|error| (Err(error), None));
                        }
                        Err(status) => {
                            return Some((Err(recovery.map_status_for_slot(&slot, status)), None));
                        }
                    };
                    match transparent_unspent_output_stream_item(
                        recovery.network,
                        at_epoch,
                        &mut chain_epoch,
                        message,
                    ) {
                        Ok(None) => {}
                        Ok(Some(output)) => {
                            if !addresses.contains(&output.output.lock_hash())
                                || output.output.block_height < start_height
                                || output.output.block_height
                                    > output.chain_epoch.visible_tip_height
                            {
                                return Some((
                                    Err(IndexerError::malformed(
                                        "transparent_unspent_output",
                                        "output does not match the requested addresses and height bounds",
                                    )),
                                    None,
                                ));
                            }
                            return Some((Ok(output), Some((response, chain_epoch, slot))));
                        }
                        Err(error) => return Some((Err(error), None)),
                    }
                }
            }
        });
        Box::pin(futures_util::StreamExt::fuse(decoded))
    }

    /// Maps a tonic [`Status`](tonic::Status) into the typed [`IndexerError`]
    /// and rebuilds the underlying gRPC channel when the status carries the
    /// "poisoned multiplexer" signature, i.e. `Code::Unavailable` (or
    /// `Code::Unknown`, which tonic uses for some transport-level failures)
    /// with no `zinder.dev` `ErrorInfo` trailer. Application-level errors
    /// like `Code::InvalidArgument` always preserve the channel even when
    /// the upstream omitted the trailer, since those are caller bugs that
    /// reconnecting would not fix.
    #[cfg_attr(
        not(test),
        allow(
            dead_code,
            reason = "Direct test hook and fallback for slot-agnostic status mapping."
        )
    )]
    fn map_status(&self, status: tonic::Status) -> IndexerError {
        let slot = self.channel_slot.load_full();
        self.map_status_for_slot(&slot, status)
    }

    fn map_status_for_slot(
        &self,
        slot: &Arc<RemoteChannelSlot>,
        status: tonic::Status,
    ) -> IndexerError {
        self.recover_channel_for_slot(slot, &status);
        IndexerError::from_status(status)
    }

    fn recover_channel_for_slot(
        &self,
        observed_slot: &Arc<RemoteChannelSlot>,
        status: &tonic::Status,
    ) {
        if matches!(
            status.code(),
            tonic::Code::Unavailable | tonic::Code::Unknown
        ) && !has_zinder_error_info(status)
        {
            observed_slot.invalidate_descriptor();
            self.rebuild_channel_if_current(observed_slot);
        }
    }

    /// Maps a failed transaction lookup to [`TxStatus::NotFound`] only for the
    /// typed `TRANSACTION_NOT_FOUND` absence signal.
    fn tx_status_from_lookup_failure(
        status: &tonic::Status,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<TxStatus, IndexerError> {
        let details = status.get_error_details();
        match TransactionAbsence::from_error_details(status.code(), &details) {
            Ok(Some(absence)) => {
                verify_transaction_absence(absence, at_epoch).map(|()| TxStatus::NotFound)
            }
            Ok(None) if is_unverified_transaction_absence(status.code(), &details) => {
                Err(IndexerError::TransactionAbsenceUnverified {
                    message: status.message().to_owned(),
                })
            }
            Ok(None) => Err(IndexerError::from_status(status.clone())),
            Err(metadata_error) => Err(IndexerError::malformed(
                "error_info.metadata",
                metadata_error.to_string(),
            )),
        }
    }

    fn decode_server_info(
        &self,
        response: chain::ServerInfoResponse,
    ) -> Result<ServerInfo, IndexerError> {
        let wallet_info = response
            .info
            .ok_or_else(|| IndexerError::malformed("info", "field is missing"))?;
        server_info_from_message(self.network, wallet_info, self.required.as_deref())
    }

    async fn history_proof_with_epoch(
        &self,
        anchor: BlockId,
        heights: &[BlockHeight],
        at_epoch: Option<VisibleTipPin>,
        required: &[Capability],
    ) -> Result<(ChainEpoch, crate::HistoryProof), IndexerError> {
        crate::chain_index::check_history_heights(anchor, heights)?;
        let admitted = self.require_capabilities_channel(required).await?;
        let (_, response) = self
            .read_rpc_on_admitted(
                &admitted,
                required,
                chain::HistoryProofRequest {
                    anchor: Some(chain::BlockId {
                        height: anchor.height.value(),
                        block_hash: encode_rpc_block_hash_hex(anchor.hash),
                    }),
                    leaf_heights: heights.iter().map(|height| height.value()).collect(),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |client, request| {
                    client
                        .chain
                        .max_decoding_message_size(zinder_proto::MAX_HISTORY_PROOF_RESPONSE_BYTES)
                        .history_proof(request)
                        .await
                },
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let response = response.into_inner();
        let epoch =
            chain_epoch_from_chain_view_with_pin(self.network, at_epoch, response.chain_view)?;
        if anchor.height > epoch.visible_tip_height
            || (anchor.height == epoch.visible_tip_height && anchor.hash != epoch.visible_tip_hash)
        {
            return Err(IndexerError::malformed(
                "history_proof.anchor",
                "anchor outside the served chain view",
            ));
        }
        zinder_proto::wire::decode_history_proof(response.epochs)
            .map(|proof| (epoch, proof))
            .map_err(undecodable_history_proof)
    }

    #[cfg(feature = "history-proofs")]
    async fn verified_states_in_view(
        &self,
        heights: &[BlockHeight],
        anchor: &crate::HistoryAnchor,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<Vec<crate::VerifiedTreeState>, IndexerError> {
        const REQUIRED: &[Capability] = &[
            Capability::HistoryProof,
            Capability::TreeState,
            Capability::VisibleTipPin,
        ];
        let (epoch, proof) = self
            .history_proof_with_epoch(anchor.block(), heights, at_epoch, REQUIRED)
            .await?;
        anchor
            .verify_states_in_view(self, epoch.pin(), heights, proof)
            .await
    }

    /// Reads one request-sized batch of outpoint spend statuses.
    async fn transparent_outpoint_spend_status_batch(
        &self,
        outpoints: &[TransparentOutPoint],
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<(ChainEpoch, Vec<TransparentOutpointSpendStatus>), IndexerError> {
        let required = pinned_capabilities(
            &[Capability::TransparentOutpointSpendStatus],
            at_epoch.is_some(),
        );
        let admitted = self.require_capabilities_channel(&required).await?;
        let (_slot, response) = self
            .read_rpc_on_admitted(
                &admitted,
                &required,
                wallet::TransparentOutpointSpendStatusRequest {
                    outpoints: outpoints.iter().map(outpoint_message).collect(),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| {
                    client
                        .wallet
                        .transparent_outpoint_spend_status(request)
                        .await
                },
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let response = response.into_inner();
        let chain_epoch =
            chain_epoch_from_chain_view_with_pin(self.network, at_epoch, response.chain_view)?;
        if response.entries.len() != outpoints.len() {
            return Err(IndexerError::malformed(
                "entries",
                format!(
                    "expected {} spend-status entries, observed {}",
                    outpoints.len(),
                    response.entries.len()
                ),
            ));
        }
        let statuses = outpoints
            .iter()
            .zip(&response.entries)
            .map(|(requested, entry)| {
                let (outpoint, status) =
                    transparent_outpoint_spend_status_entry_from_message(entry)
                        .map_err(wallet_decode_error_to_indexer_error)?;
                if outpoint == *requested {
                    Ok(status)
                } else {
                    Err(IndexerError::malformed(
                        "entries.outpoint",
                        "spend-status entry does not match the requested outpoint at its position",
                    ))
                }
            })
            .collect::<Result<_, _>>()?;
        Ok((chain_epoch, statuses))
    }

    fn rebuild_channel_if_current(&self, expected_slot: &Arc<RemoteChannelSlot>) {
        if !Arc::ptr_eq(&self.channel_slot.load(), expected_slot) {
            return;
        }
        let fresh = connect_channel(&self.endpoint, self.proxy.as_ref());
        let replacement = Arc::new(RemoteChannelSlot::new(fresh));
        let previous = self
            .channel_slot
            .compare_and_swap(expected_slot, replacement);
        if Arc::ptr_eq(&previous, expected_slot) {
            warn!(
                target: "zinder_client",
                event = "remote_channel_rebuilt",
                "rebuilt remote chain index gRPC channel after poisoned-transport failure"
            );
        }
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "The remote implementation mirrors the public ChainIndex trait one method at a time."
)]
#[async_trait]
impl ChainIndex for RemoteChainIndex {
    async fn current_epoch(&self) -> Result<ChainEpoch, IndexerError> {
        let chain_view = self.visible_tip_chain_view().await?;
        chain_epoch_from_chain_view_with_network(self.network, chain_view)
    }

    async fn current_epoch_and_coverage(&self) -> Result<(ChainEpoch, DataCoverage), IndexerError> {
        // Coverage counts only from a channel whose descriptor advertises it.
        // A failed admission leaves coverage unknown and still captures the
        // epoch, unless the handle requires admission for every call.
        let admitted = match self.admitted_channel().await {
            Ok(admitted) => Some(admitted),
            Err(error) if self.required.is_some() => return Err(error),
            Err(_) => None,
        };
        let (slot, response) = self
            .read_rpc_on_optional_admitted(
                admitted.as_ref(),
                &[],
                chain::VisibleTipBlockRequest::default(),
                async |mut client, request| client.chain.visible_tip_block(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let chain_view = response.into_inner().chain_view;
        let states_coverage = slot
            .cached_descriptor()
            .is_some_and(|descriptor| descriptor.supports(Capability::DataCoverage));
        let coverage = chain_view
            .as_ref()
            .filter(|_| states_coverage)
            .and_then(|chain_view| chain_view.coverage.as_ref())
            .and_then(|coverage| chain_coverage_from_message(coverage).ok());
        let chain_epoch = chain_epoch_from_chain_view_with_network(self.network, chain_view)?;
        let coverage = coverage.map_or_else(
            || DataCoverage::unknown(&chain_epoch),
            |coverage| DataCoverage::stated(&chain_epoch, coverage),
        );
        Ok((chain_epoch, coverage))
    }

    async fn network_upgrade_schedule(&self) -> Result<NetworkUpgradeSchedule, IndexerError> {
        // Requiring the field capability on the admitted channel and on every
        // retry channel keeps a server that answers without a view from
        // turning the read into a malformed response.
        const REQUIRED: &[Capability] = &[
            Capability::NetworkUpgradeActivations,
            Capability::NetworkUpgradeSchedule,
        ];
        let response = self
            .read_network_upgrade_activations(REQUIRED, true)
            .await?;
        network_upgrade_schedule_from_message(self.network, response)
    }

    async fn network_upgrade_activations(&self) -> Result<NetworkUpgradeActivations, IndexerError> {
        // The table-only request works on any server with the table, and
        // lets the server read it without keeping its serving pair for pins.
        const REQUIRED: &[Capability] = &[Capability::NetworkUpgradeActivations];
        let response = self
            .read_network_upgrade_activations(REQUIRED, false)
            .await?;
        network_upgrade_activations_from_message(self.network, response)
    }

    async fn visible_tip_block(
        &self,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<BlockId, IndexerError> {
        let (_slot, response) = self
            .read_pinned_rpc(
                at_epoch.is_some(),
                chain::VisibleTipBlockRequest {
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| client.chain.visible_tip_block(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let response = response.into_inner();
        let chain_epoch =
            chain_epoch_from_chain_view_with_pin(self.network, at_epoch, response.chain_view)?;
        let visible_tip_block = response
            .visible_tip_block
            .ok_or_else(|| IndexerError::malformed("visible_tip_block", "field is missing"))?;
        let block = BlockId {
            height: BlockHeight::new(visible_tip_block.height),
            hash: block_hash_from_rpc_hex(
                "visible_tip_block.block_hash",
                &visible_tip_block.block_hash,
            )?,
        };
        if block.height != chain_epoch.visible_tip_height
            || block.hash != chain_epoch.visible_tip_hash
        {
            return Err(IndexerError::malformed(
                "visible_tip_block",
                "block does not match chain_view.chain_epoch.visible_tip",
            ));
        }
        Ok(block)
    }

    async fn settled_tip_block(
        &self,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<BlockId, IndexerError> {
        let (_slot, response) = self
            .read_pinned_rpc(
                at_epoch.is_some(),
                chain::SettledTipBlockRequest {
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| client.chain.settled_tip_block(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let response = response.into_inner();
        let chain_epoch =
            chain_epoch_from_chain_view_with_pin(self.network, at_epoch, response.chain_view)?;
        let settled_tip_block = response
            .settled_tip_block
            .ok_or_else(|| IndexerError::malformed("settled_tip_block", "field is missing"))?;

        let block = BlockId {
            height: BlockHeight::new(settled_tip_block.height),
            hash: block_hash_from_rpc_hex(
                "settled_tip_block.block_hash",
                &settled_tip_block.block_hash,
            )?,
        };
        if block.height != chain_epoch.settled_tip_height
            || block.hash != chain_epoch.settled_tip_hash
        {
            return Err(IndexerError::malformed(
                "settled_tip_block",
                "block does not match chain_view.chain_epoch.settled_tip",
            ));
        }
        Ok(block)
    }

    async fn block_id_by_selector(
        &self,
        selector: BlockSelector,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<BlockId, IndexerError> {
        let (_slot, response) = self
            .read_pinned_rpc(
                at_epoch.is_some(),
                chain::BlockSelectorRequest {
                    include_consensus_header: false,
                    selector: Some(block_selector_to_message(selector)?),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| client.chain.block_id_by_selector(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        block_id_from_selector_response(self.network, at_epoch, selector, response.into_inner())
    }

    async fn block_header_by_selector(
        &self,
        selector: BlockSelector,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<BlockHeader, IndexerError> {
        let (_slot, response) = self
            .read_pinned_rpc(
                at_epoch.is_some(),
                chain::BlockSelectorRequest {
                    include_consensus_header: false,
                    selector: Some(block_selector_to_message(selector)?),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| client.chain.block_header_by_selector(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        block_header_from_selector_response(self.network, at_epoch, selector, response.into_inner())
    }

    async fn consensus_header_by_selector(
        &self,
        selector: BlockSelector,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<Vec<u8>, IndexerError> {
        let required = pinned_capabilities(&[Capability::ConsensusHeader], at_epoch.is_some());
        let admitted = self.require_capabilities_channel(&required).await?;
        let (_, response) = self
            .read_rpc_on_admitted(
                &admitted,
                &required,
                chain::BlockSelectorRequest {
                    selector: Some(block_selector_to_message(selector)?),
                    include_consensus_header: true,
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| client.chain.block_header_by_selector(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let mut response = response.into_inner();
        let field = "block_header.consensus_header";
        let bytes = response
            .block_header
            .as_mut()
            .and_then(|header| header.consensus_header.take())
            .ok_or_else(|| IndexerError::malformed(field, "requested header absent"))?;
        let header =
            block_header_from_selector_response(self.network, at_epoch, selector, response)?;
        let checked = zinder_core::history::consensus_header_from_block(
            &zinder_core::BlockHeaderArtifact::from_header(header),
            &bytes,
        )
        .map_err(|error| IndexerError::malformed(field, error.to_string()))?;
        if checked.len() != bytes.len() {
            return Err(IndexerError::malformed(
                field,
                "trailing bytes in consensus header",
            ));
        }
        Ok(bytes)
    }

    async fn history_proof(
        &self,
        anchor: BlockId,
        heights: &[BlockHeight],
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<crate::HistoryProof, IndexerError> {
        let required = pinned_capabilities(&[Capability::HistoryProof], at_epoch.is_some());
        self.history_proof_with_epoch(anchor, heights, at_epoch, &required)
            .await
            .map(|(_, proof)| proof)
    }

    #[cfg(feature = "history-proofs")]
    async fn authenticated_scan(
        &self,
        range: BlockHeightRange,
        anchor: &crate::HistoryAnchor,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<crate::AuthenticatedScan, IndexerError> {
        let heights = crate::history::scan_boundaries(range)?;
        anchor.check_request(self.network, &heights)?;
        match self.scan_in_view(range, heights, anchor, at_epoch).await {
            Err(IndexerError::ChainEpochPinUnavailable) if at_epoch.is_none() => {
                self.scan_in_view(range, heights, anchor, None).await
            }
            outcome => outcome,
        }
    }

    #[cfg(feature = "history-proofs")]
    async fn verified_tree_states_at(
        &self,
        heights: &[BlockHeight],
        anchor: &crate::HistoryAnchor,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<Vec<crate::VerifiedTreeState>, IndexerError> {
        anchor.check_request(self.network, heights)?;
        // A failed pin invalidates every state in the batch, including any
        // reads that finished before expiry. The anchor stays fixed.
        match self
            .verified_states_in_view(heights, anchor, at_epoch)
            .await
        {
            Err(IndexerError::ChainEpochPinUnavailable) if at_epoch.is_none() => {
                self.verified_states_in_view(heights, anchor, None).await
            }
            outcome => outcome,
        }
    }

    async fn compact_block_at(
        &self,
        height: BlockHeight,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<CompactBlock, IndexerError> {
        let (_slot, response) = self
            .read_pinned_rpc(
                at_epoch.is_some(),
                chain::CompactBlockRequest {
                    height: height.value(),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| client.chain.compact_block(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let response = response.into_inner();
        let chain_epoch =
            chain_epoch_from_chain_view_with_pin(self.network, at_epoch, response.chain_view)?;
        let artifact = compact_block_from_message(
            response
                .compact_block
                .ok_or_else(|| IndexerError::malformed("compact_block", "field is missing"))?,
        )?;
        if artifact.height() != height || artifact.height() > chain_epoch.visible_tip_height {
            return Err(IndexerError::malformed(
                "compact_block.height",
                "compact block identity does not match the request and response chain view",
            ));
        }
        Ok(artifact)
    }

    async fn compact_blocks_in_range(
        &self,
        block_range: BlockHeightRange,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<IndexStream<CompactBlock>, IndexerError> {
        if block_range.start > block_range.end {
            return Err(IndexerError::invalid_request(
                "compact block range start exceeds end",
            ));
        }
        self.scan_compact_blocks(CompactRangeQuery {
            at_epoch,
            ..CompactRangeQuery::new(block_range.start, block_range.end)
        })
        .await
    }

    async fn scan_compact_blocks(
        &self,
        query: CompactRangeQuery,
    ) -> Result<IndexStream<CompactBlock>, IndexerError> {
        let scan = query.start_height > query.end_height || !query.pools.is_empty();
        let wide = compact_range_needs_wide(query.start_height, query.end_height);
        let required: &'static [Capability] = match (scan, wide) {
            (true, true) => &[
                Capability::CompactBlockRange,
                Capability::WideCompactBlockRange,
            ],
            (true, false) => &[Capability::CompactBlockRange],
            (false, true) => &[Capability::WideCompactBlockRange],
            (false, false) => &[],
        };
        let admitted = if required.is_empty() {
            None
        } else {
            Some(self.require_capabilities_channel(required).await?)
        };
        self.compact_block_range_request(query, admitted.as_ref(), required)
            .await
    }

    async fn scan_compact_nullifiers(
        &self,
        query: CompactRangeQuery,
    ) -> Result<IndexStream<CompactBlockNullifiers>, IndexerError> {
        let required = pinned_capabilities(
            &[Capability::CompactNullifierRange],
            query.at_epoch.is_some(),
        );
        if query.pools.contains(&CompactPool::Transparent) {
            return Err(IndexerError::invalid_request(
                "compact nullifier scans accept shielded pools only",
            ));
        }
        let admitted = self.require_capabilities_channel(&required).await?;
        let (slot, response) = self
            .read_rpc_on_admitted(
                &admitted,
                &required,
                chain::CompactNullifiersInRangeRequest {
                    start_height: query.start_height.value(),
                    end_height: query.end_height.value(),
                    at_epoch_id: None,
                    at_visible_tip: query.at_epoch.map(visible_tip_pin_message),
                    pool_types: encode_compact_pools(&query.pools),
                },
                async |mut client, request| client.chain.compact_nullifiers_in_range(request).await,
            )
            .await
            .map_err(|failure| pre_header_error(self.map_slot_rpc_failure(failure)))?;
        let recovery = self.clone();
        let wire_stream = tokio_stream::StreamExt::map(response.into_inner(), move |chunk| {
            chunk.map_err(|status| recovery.compact_range_failure_for_slot(&slot, status))
        });
        let blocks = compact_range_stream(
            Box::pin(wire_stream),
            CompactBlockRangeStreamState::new(
                self.network,
                query.at_epoch,
                BlockHeightRange::inclusive(query.start_height, query.end_height),
            ),
            CompactBlockRangeStreamState::accept_nullifiers,
        );
        Ok(Box::pin(
            blocks.map(|block| block.map_err(|failure| failure.error)),
        ))
    }

    async fn full_block_at(
        &self,
        height: BlockHeight,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<BlockBlobArtifact, IndexerError> {
        let (_slot, response) = self
            .read_pinned_rpc(
                at_epoch.is_some(),
                chain::FullBlockRequest {
                    height: height.value(),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| client.chain.full_block(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let response = response.into_inner();
        let chain_epoch =
            chain_epoch_from_chain_view_with_pin(self.network, at_epoch, response.chain_view)?;
        let artifact = full_block_from_message(
            response
                .full_block
                .ok_or_else(|| IndexerError::malformed("full_block", "field is missing"))?,
        )?;
        if artifact.height != height || artifact.height > chain_epoch.visible_tip_height {
            return Err(IndexerError::malformed(
                "full_block.height",
                "full block identity does not match the request and response chain view",
            ));
        }
        Ok(artifact)
    }

    async fn full_blocks_in_range(
        &self,
        block_range: BlockHeightRange,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<IndexStream<BlockBlobArtifact>, IndexerError> {
        let (slot, response) = self
            .read_pinned_rpc(
                at_epoch.is_some(),
                chain::FullBlocksInRangeRequest {
                    start_height: block_range.start.value(),
                    end_height: block_range.end.value(),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| client.chain.full_blocks_in_range(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let recovery = self.clone();
        let expected_network = self.network;
        let mut streamed_epoch = None;
        let next_height = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(u64::from(
            block_range.start.value(),
        )));
        let next_height_while_decoding = std::sync::Arc::clone(&next_height);
        let stream = response.into_inner().map(move |chunk_result| {
            let chunk =
                chunk_result.map_err(|status| recovery.map_status_for_slot(&slot, status))?;
            let chain_epoch =
                chain_epoch_from_chain_view_with_pin(expected_network, at_epoch, chunk.chain_view)?;
            match streamed_epoch {
                None => streamed_epoch = Some(chain_epoch),
                Some(epoch) if epoch == chain_epoch => {}
                Some(_) => {
                    return Err(IndexerError::malformed(
                        "chain_view.chain_epoch.chain_epoch_id",
                        "full block stream changed chain epoch",
                    ));
                }
            }
            let artifact = full_block_from_message(
                chunk
                    .full_block
                    .ok_or_else(|| IndexerError::malformed("full_block", "field is missing"))?,
            )?;
            let expected_value =
                next_height_while_decoding.load(std::sync::atomic::Ordering::Acquire);
            let expected = u32::try_from(expected_value)
                .map(BlockHeight::new)
                .map_err(|_| {
                    IndexerError::malformed(
                        "full_block.height",
                        "full block stream exceeded requested end height",
                    )
                })?;
            if artifact.height != expected || artifact.height > chain_epoch.visible_tip_height {
                return Err(IndexerError::malformed(
                    "full_block.height",
                    "full block stream identity does not match the request and response chain view",
                ));
            }
            let following_height = if expected == block_range.end {
                u64::from(u32::MAX) + 1
            } else {
                u64::from(expected.value()) + 1
            };
            next_height_while_decoding
                .store(following_height, std::sync::atomic::Ordering::Release);
            Ok(artifact)
        });
        let terminal = futures_util::StreamExt::filter_map(
            futures_util::stream::once(async move {
                incomplete_full_block_stream_error(
                    next_height.load(std::sync::atomic::Ordering::Acquire),
                    block_range.end,
                )
                .map(Err)
            }),
            |terminal_result| async move { terminal_result },
        );

        Ok(Box::pin(futures_util::StreamExt::chain(stream, terminal)))
    }

    async fn tree_state_at(
        &self,
        height: BlockHeight,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<TreeStateArtifact, IndexerError> {
        let (_slot, response) = self
            .read_pinned_rpc(
                at_epoch.is_some(),
                chain::TreeStateAtHeightRequest {
                    height: height.value(),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| client.chain.tree_state_at_height(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let response = response.into_inner();
        let chain_epoch = chain_epoch_from_chain_view_with_pin(
            self.network,
            at_epoch,
            response.chain_view.clone(),
        )?;
        let artifact = tree_state_from_response(response)?;
        if artifact.height != height {
            return Err(IndexerError::malformed(
                "tree_state.height",
                format!(
                    "expected requested height {}, observed {}",
                    height.value(),
                    artifact.height.value()
                ),
            ));
        }
        if artifact.height > chain_epoch.visible_tip_height {
            return Err(IndexerError::malformed(
                "tree_state.height",
                "tree state exceeds chain-view visible tip",
            ));
        }
        Ok(artifact)
    }

    async fn latest_tree_state_checkpoint(
        &self,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<TreeStateArtifact, IndexerError> {
        let (_slot, response) = self
            .read_pinned_rpc(
                at_epoch.is_some(),
                chain::LatestTreeStateCheckpointRequest {
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| {
                    client.chain.latest_tree_state_checkpoint(request).await
                },
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let response = response.into_inner();
        let chain_epoch = chain_epoch_from_chain_view_with_pin(
            self.network,
            at_epoch,
            response.chain_view.clone(),
        )?;
        let artifact = tree_state_from_response(response)?;
        if artifact.height > chain_epoch.visible_tip_height {
            return Err(IndexerError::malformed(
                "tree_state.height",
                "tree-state checkpoint exceeds chain-view visible tip",
            ));
        }
        Ok(artifact)
    }

    async fn subtree_roots_in_range(
        &self,
        subtree_root_range: SubtreeRootRange,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<Vec<SubtreeRootArtifact>, IndexerError> {
        let (_slot, response) = self
            .read_pinned_rpc(
                at_epoch.is_some(),
                chain::SubtreeRootsRequest {
                    shielded_protocol: shielded_protocol_to_message(subtree_root_range.protocol)?
                        as i32,
                    start_index: subtree_root_range.start_index.value(),
                    max_entries: subtree_root_range.max_entries.get(),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| client.chain.subtree_roots(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        subtree_roots_from_response(
            self.network,
            at_epoch,
            subtree_root_range,
            response.into_inner(),
        )
    }

    async fn transaction_by_id(
        &self,
        transaction_id: TransactionId,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<TxStatus, IndexerError> {
        self.transaction_lookup(transaction_id, at_epoch, false)
            .await
    }

    async fn transaction_status(
        &self,
        transaction_id: TransactionId,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<TxStatus, IndexerError> {
        self.transaction_lookup(transaction_id, at_epoch, true)
            .await
    }

    async fn transparent_address_unspent_outputs(
        &self,
        query: TransparentAddressUnspentOutputsQuery,
    ) -> Result<TransparentAddressUnspentOutputsStream, IndexerError> {
        let request = wallet::TransparentAddressUnspentOutputsRequest {
            address: Some(address_lookup_message(query.lock_hash)),
            start_height: query.start_height.value(),
            at_epoch_id: None,
            at_visible_tip: query.at_epoch.map(visible_tip_pin_message),
        };
        let required = pinned_capabilities(
            &[Capability::TransparentAddressUnspentOutputs],
            query.at_epoch.is_some(),
        );
        let admitted = self.require_capabilities_channel(&required).await?;
        let (slot, response) = self
            .read_rpc_on_admitted(
                &admitted,
                &required,
                request,
                async |mut client, request| {
                    client
                        .wallet
                        .transparent_address_unspent_outputs(request)
                        .await
                },
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        Ok(self.unspent_outputs_stream(
            slot,
            response.into_inner(),
            UnspentOutputStreamFilter {
                addresses: HashSet::from([query.lock_hash]),
                start_height: query.start_height,
                at_epoch: query.at_epoch,
            },
        ))
    }

    async fn transparent_address_balances(
        &self,
        addresses: &[TransparentLockHash],
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<TransparentAddressBalance, IndexerError> {
        let required = pinned_capabilities(
            &[Capability::TransparentAddressBalances],
            at_epoch.is_some(),
        );
        validate_address_batch(addresses)?;
        let admitted = self.require_capabilities_channel(&required).await?;
        let (_slot, response) = self
            .read_rpc_on_admitted(
                &admitted,
                &required,
                wallet::TransparentAddressBalancesRequest {
                    addresses: addresses
                        .iter()
                        .copied()
                        .map(address_lookup_message)
                        .collect(),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| {
                    client.wallet.transparent_address_balances(request).await
                },
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let response = response.into_inner();
        let chain_epoch =
            chain_epoch_from_chain_view_with_pin(self.network, at_epoch, response.chain_view)?;
        let distinct_addresses: HashSet<_> = addresses.iter().collect();
        if usize::try_from(response.address_count) != Ok(distinct_addresses.len()) {
            return Err(IndexerError::malformed(
                "transparent_address_balances.address_count",
                "the number of distinct addresses does not match the request",
            ));
        }
        Ok(TransparentAddressBalance {
            confirmed_zat: response.confirmed_zat,
            address_count: response.address_count,
            chain_epoch,
        })
    }

    async fn transparent_addresses_unspent_outputs(
        &self,
        addresses: &[TransparentLockHash],
        start_height: BlockHeight,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<TransparentAddressUnspentOutputsStream, IndexerError> {
        let required = pinned_capabilities(
            &[Capability::TransparentAddressesUnspentOutputs],
            at_epoch.is_some(),
        );
        validate_address_batch(addresses)?;
        let admitted = self.require_capabilities_channel(&required).await?;
        let (slot, response) = self
            .read_rpc_on_admitted(
                &admitted,
                &required,
                wallet::TransparentAddressesUnspentOutputsRequest {
                    addresses: addresses
                        .iter()
                        .copied()
                        .map(address_lookup_message)
                        .collect(),
                    start_height: start_height.value(),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| {
                    client
                        .wallet
                        .transparent_addresses_unspent_outputs(request)
                        .await
                },
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        Ok(self.unspent_outputs_stream(
            slot,
            response.into_inner(),
            UnspentOutputStreamFilter {
                addresses: addresses.iter().copied().collect(),
                start_height,
                at_epoch,
            },
        ))
    }

    async fn transparent_address_tx_ids_in_range(
        &self,
        query: TransparentAddressTxIdsQuery,
    ) -> Result<TransparentAddressTxIdsStream, IndexerError> {
        let lock_hash = query.lock_hash;
        let expected_pin = query.at_epoch;
        let request = wallet::TransparentAddressTxIdsInRangeRequest {
            address: Some(wallet::AddressLookup {
                selector: Some(wallet::address_lookup::Selector::LockHash(
                    encode_transparent_lock_hash(lock_hash).to_vec(),
                )),
            }),
            start_height: query.start_height.value(),
            end_height: query.end_height.value(),
            max_entries: query.max_entries.map_or_default(NonZeroU32::get),
            from_cursor: query
                .from_cursor
                .as_ref()
                .map_or_default(|cursor| cursor.as_bytes().to_vec()),
        };
        let required = [Capability::TransparentAddressHistory];
        let admitted = self.require_capabilities_channel(&required).await?;
        let (slot, response) = self
            .read_rpc_on_admitted(
                &admitted,
                &required,
                request,
                async |mut client, request| {
                    client
                        .wallet
                        .transparent_address_tx_ids_in_range(request)
                        .await
                },
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let expected_network = self.network;
        let recovery = self.clone();
        let header_seen = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream_failed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let history_stream_state = TransparentHistoryStreamState {
            expected_network,
            expected_pin,
            lock_hash,
            pinned_chain_epoch: None,
            header_seen: std::sync::Arc::clone(&header_seen),
            stream_failed: std::sync::Arc::clone(&stream_failed),
        };
        let wire_stream =
            tokio_stream::StreamExt::map(response.into_inner(), move |chunk_result| {
                chunk_result.map_err(|status| recovery.map_status_for_slot(&slot, status))
            });
        Ok(transparent_address_tx_ids_stream(
            Box::pin(wire_stream),
            history_stream_state,
        ))
    }

    async fn transparent_outpoint_spend_status(
        &self,
        outpoints: &[TransparentOutPoint],
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<TransparentOutpointSpendStatuses, IndexerError> {
        let mut batches = outpoints.chunks(MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST);
        let first_batch = batches.next().ok_or_else(|| {
            IndexerError::invalid_request(
                "transparent outpoint spend status requires at least one outpoint",
            )
        })?;
        let (chain_epoch, mut statuses) = self
            .transparent_outpoint_spend_status_batch(first_batch, at_epoch)
            .await?;
        // Every later batch is pinned to the first response's epoch, so a
        // batch either answers at that epoch or fails as an unavailable pin.
        for batch in batches {
            let (_, batch_statuses) = self
                .transparent_outpoint_spend_status_batch(batch, Some(chain_epoch.pin()))
                .await?;
            statuses.extend(batch_statuses);
        }
        Ok(TransparentOutpointSpendStatuses {
            chain_epoch,
            statuses,
        })
    }

    async fn server_info(&self) -> Result<ServerInfo, IndexerError> {
        let (_slot, descriptor, _stored) = self.fetch_and_cache_live_server_info().await?;
        Ok((*descriptor).clone())
    }

    async fn standard_fee(&self) -> Result<StandardFee, IndexerError> {
        const REQUIRED: &[Capability] = &[Capability::StandardFee];
        let admitted = self.require_capabilities_channel(REQUIRED).await?;
        let (_slot, response) = self
            .read_rpc_on_admitted(
                &admitted,
                REQUIRED,
                chain::StandardFeeRequest {},
                async |mut client, request| client.chain.standard_fee(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        standard_fee_from_message(response.into_inner()).ok_or_else(|| {
            IndexerError::malformed("standard_fee.fee_zat", "recommended fee is zero")
        })
    }

    async fn chain_value_pools_at_tip(&self) -> Result<ChainValuePoolsAtTip, IndexerError> {
        let (_slot, response) = self
            .read_rpc(
                chain::ChainValuePoolsAtTipRequest {},
                async |mut client, request| client.chain.chain_value_pools_at_tip(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        chain_value_pools_at_tip_from_message(self.network, response.into_inner())
    }

    async fn broadcast_transaction(
        &self,
        raw_transaction: RawTransactionBytes,
    ) -> Result<TransactionBroadcastOutcome, IndexerError> {
        let slot = self.serving_slot().await?;
        let response = slot
            .client()
            .chain
            .broadcast_transaction(Request::new(chain::BroadcastTransactionRequest {
                raw_transaction: raw_transaction.as_slice().to_vec(),
            }))
            .await
            .map_err(|status| self.map_status_for_slot(&slot, status))?
            .into_inner();
        transaction_broadcast_outcome_from_message(response)
    }

    async fn chain_events_for_family(
        &self,
        start: EventStreamStart<ChainEventCursor>,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventStream, IndexerError> {
        self.chain_events_with_filter(start, family, Vec::new())
            .await
    }

    async fn chain_events_with_filter(
        &self,
        start: EventStreamStart<ChainEventCursor>,
        family: ChainEventStreamFamily,
        address_filter: Vec<String>,
    ) -> Result<ChainEventStream, IndexerError> {
        let address_filtered = !address_filter.is_empty();
        let wire_start = Some(event_stream_start_to_message(&start, |cursor| {
            cursor.as_bytes()
        }));
        let wire_family = chain_event_stream_family_to_message(family) as i32;
        let (admitted, response) = if address_filtered {
            let admitted = self
                .require_capabilities_channel(&[Capability::TransparentAddressChainEvents])
                .await?;
            let response = within_call_deadline(
                self.call_deadline,
                admitted
                    .client()
                    .wallet
                    .transparent_address_chain_events(Request::new(
                        wallet::TransparentAddressChainEventsRequest {
                            start: wire_start,
                            family: wire_family,
                            addresses: address_filter
                                .into_iter()
                                .map(|address| wallet::AddressLookup {
                                    selector: Some(wallet::address_lookup::Selector::Address(
                                        address,
                                    )),
                                })
                                .collect(),
                        },
                    )),
            )
            .await;
            (admitted, response)
        } else {
            let admitted = self.admitted_channel().await?;
            let response = within_call_deadline(
                self.call_deadline,
                admitted
                    .client()
                    .chain
                    .chain_events(Request::new(chain::ChainEventsRequest {
                        start: wire_start,
                        family: wire_family,
                    })),
            )
            .await;
            (admitted, response)
        };
        let response =
            response.map_err(|status| self.map_status_for_slot(admitted.slot(), status))?;
        let family = resolved_chain_event_family(response.metadata(), family, &start)?;
        let state = (
            response.into_inner(),
            ChainEventStreamProgression::new(family, address_filtered),
            self.clone(),
            admitted.slot,
        );
        let stream = futures_util::stream::try_unfold(
            state,
            |(mut wire, mut progression, index, slot)| async move {
                let Some(message) = wire
                    .message()
                    .await
                    .map_err(|status| index.map_status_for_slot(&slot, status))?
                else {
                    return Ok(None);
                };
                let envelope =
                    chain_event_envelope_from_message(index.network, progression.family, message)?;
                progression.validate(&envelope)?;
                if let ChainEvent::ChainReorged { reverted, .. } = &envelope.event {
                    validate_reverted_range_start(reverted)?;
                }
                Ok(Some((envelope, (wire, progression, index, slot))))
            },
        );

        Ok(Box::pin(stream))
    }

    async fn mempool_snapshot(
        &self,
        request: MempoolSnapshotRequest,
    ) -> Result<MempoolSnapshotView, IndexerError> {
        let from_cursor = request
            .from_cursor
            .map_or_default(|cursor| cursor.as_bytes().to_vec());
        let (_slot, response) = self
            .read_rpc(
                chain::MempoolSnapshotRequest {
                    max_entries: request.max_entries,
                    from_cursor,
                },
                async |mut client, request| client.chain.mempool_snapshot(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        mempool_snapshot_view_from_message(self.network, response.into_inner())
    }

    async fn mempool_events(
        &self,
        start: EventStreamStart<MempoolEventCursor>,
    ) -> Result<MempoolEventStream, IndexerError> {
        let slot = self.serving_slot().await?;
        let response = within_call_deadline(
            self.call_deadline,
            slot.client()
                .chain
                .mempool_events(Request::new(chain::MempoolEventsRequest {
                    start: Some(event_stream_start_to_message(&start, |cursor| {
                        cursor.as_bytes()
                    })),
                })),
        )
        .await
        .map_err(|status| self.map_status_for_slot(&slot, status))?;
        let expected_network = self.network;
        let recovery = self.clone();
        let mut progression = EventStreamProgression::new(MEMPOOL_EVENT_STREAM_LABELS);
        let stream = response.into_inner().map(move |event_result| {
            let envelope_message =
                event_result.map_err(|status| recovery.map_status_for_slot(&slot, status))?;
            let envelope = mempool_event_envelope_from_message(expected_network, envelope_message)?;
            progression.validate(envelope.event_sequence, envelope.cursor.as_bytes())?;
            Ok(envelope)
        });
        Ok(Box::pin(stream))
    }

    async fn is_in_mempool(&self, transaction_id: TransactionId) -> Result<bool, IndexerError> {
        // Defers to `transaction_by_id`, which the canonical chain consults
        // first and falls through to the mempool when no mined record
        // exists. This avoids a second round-trip and reuses the writer's
        // typed `TxStatus::InMempool` answer.
        let outcome = self.transaction_by_id(transaction_id, None).await?;
        Ok(matches!(outcome, TxStatus::InMempool(_)))
    }
}

fn encode_compact_pools(pools: &[CompactPool]) -> Vec<i32> {
    pools
        .iter()
        .map(|&pool| compact_pool_message(pool) as i32)
        .collect()
}

fn validate_address_batch(addresses: &[TransparentLockHash]) -> Result<(), IndexerError> {
    if (1..=MAX_TRANSPARENT_ADDRESSES_PER_BATCH).contains(&addresses.len()) {
        return Ok(());
    }
    Err(IndexerError::invalid_request(format!(
        "addresses must contain between 1 and {MAX_TRANSPARENT_ADDRESSES_PER_BATCH} lock hashes",
    )))
}

fn address_lookup_message(address: TransparentLockHash) -> wallet::AddressLookup {
    wallet::AddressLookup {
        selector: Some(wallet::address_lookup::Selector::LockHash(
            encode_transparent_lock_hash(address).to_vec(),
        )),
    }
}

fn missing_transparent_unspent_header_error(header_seen: bool) -> Option<IndexerError> {
    (!header_seen).then(|| {
        IndexerError::malformed(
            "transparent_unspent_outputs.header",
            "stream ended before the required chain-view header",
        )
    })
}

fn missing_transparent_history_header_error(
    header_seen: bool,
    stream_failed: bool,
) -> Option<IndexerError> {
    (!header_seen && !stream_failed).then(|| {
        IndexerError::malformed(
            "transparent_address_tx_ids.header",
            "stream ended before the required chain-view header",
        )
    })
}

fn incomplete_full_block_stream_error(
    next_height: u64,
    end_height: BlockHeight,
) -> Option<IndexerError> {
    u32::try_from(next_height).is_ok().then(|| {
        IndexerError::malformed(
            "full_block.height",
            format!(
                "full block stream ended before requested height {}; next expected height was {next_height}",
                end_height.value()
            ),
        )
    })
}

fn subtree_roots_from_response(
    expected_network: Network,
    expected_pin: Option<VisibleTipPin>,
    subtree_root_range: SubtreeRootRange,
    response: chain::SubtreeRootsResponse,
) -> Result<Vec<SubtreeRootArtifact>, IndexerError> {
    let _chain_epoch = chain_epoch_from_chain_view_with_pin(
        expected_network,
        expected_pin,
        response.chain_view.clone(),
    )?;
    let protocol = shielded_protocol_from_message(response.shielded_protocol)?;
    if protocol != subtree_root_range.protocol {
        return Err(IndexerError::malformed(
            "shielded_protocol",
            "response protocol differs from request",
        ));
    }
    if response.start_index != subtree_root_range.start_index.value() {
        return Err(IndexerError::malformed(
            "start_index",
            "response start index differs from request",
        ));
    }
    if response.subtree_roots.len()
        > usize::try_from(subtree_root_range.max_entries.get()).unwrap_or(usize::MAX)
    {
        return Err(IndexerError::malformed(
            "subtree_roots",
            "response exceeds requested maximum entry count",
        ));
    }
    response
        .subtree_roots
        .into_iter()
        .enumerate()
        .map(|(offset, root)| {
            let offset = u32::try_from(offset).map_err(|_| {
                IndexerError::malformed("subtree_roots", "root offset exceeds u32::MAX")
            })?;
            let expected_index = subtree_root_range
                .start_index
                .value()
                .checked_add(offset)
                .ok_or_else(|| {
                    IndexerError::malformed("subtree_roots", "root index exceeds u32::MAX")
                })?;
            if root.subtree_index != expected_index {
                return Err(IndexerError::malformed(
                    "subtree_roots.subtree_index",
                    format!(
                        "expected subtree index {expected_index}, observed {}",
                        root.subtree_index
                    ),
                ));
            }
            subtree_root_from_message(protocol, root)
        })
        .collect()
}

fn connect_channel(endpoint: &Endpoint, proxy: Option<&Socks5Proxy>) -> Channel {
    proxy.map_or_else(
        || endpoint.connect_lazy(),
        |proxy| proxy.connect_lazy(endpoint),
    )
}

fn has_zinder_error_info(status: &tonic::Status) -> bool {
    status
        .get_error_details()
        .error_info()
        .is_some_and(|error_info| error_info.domain == ZINDER_ERROR_DOMAIN)
}

fn ensure_supported_contract_revision(
    contract_revision: u32,
    service_version: &str,
    network: Network,
) -> Result<(), IndexerError> {
    if contract_revision < MIN_SUPPORTED_CONTRACT_REVISION {
        return Err(IndexerError::FailedPrecondition {
            reason: format!(
                "the server (version {}, network {}) {}",
                if service_version.is_empty() {
                    "unknown"
                } else {
                    service_version
                },
                encode_zinder_native_chain_name(network),
                contract_revision_refusal(contract_revision)
            ),
        });
    }
    Ok(())
}

const VISIBLE_TIP_PIN: &[Capability] = &[Capability::VisibleTipPin];

/// Returns `required`, plus [`Capability::VisibleTipPin`] for a pinned read.
fn pinned_capabilities(required: &[Capability], pinned: bool) -> Vec<Capability> {
    let mut capabilities = required.to_vec();
    if pinned {
        capabilities.push(Capability::VisibleTipPin);
    }
    capabilities
}

fn ensure_advertised_capabilities(
    descriptor: &impl CapabilityDescriptor,
    required_capabilities: &[Capability],
) -> Result<(), IndexerError> {
    for capability in required_capabilities {
        ensure_advertised_capability(descriptor, capability.clone())?;
    }
    Ok(())
}

fn ensure_advertised_capability(
    descriptor: &impl CapabilityDescriptor,
    required_capability: Capability,
) -> Result<(), IndexerError> {
    let required_name = required_capability.as_str().to_owned();
    if descriptor.supports(required_capability) {
        return Ok(());
    }
    Err(IndexerError::FailedPrecondition {
        reason: format!(
            "remote wallet service does not advertise required capability {required_name}"
        ),
    })
}

fn server_info_from_message(
    expected_network: Network,
    wallet_info: chain::IndexServerInfo,
    required: Option<&[Capability]>,
) -> Result<ServerInfo, IndexerError> {
    let common = wallet_info
        .common
        .ok_or_else(|| IndexerError::malformed("info.common", "field is missing"))?;
    ensure_network_name(expected_network, &common.network)?;
    let schema_version = u16::try_from(wallet_info.schema_version).map_err(|_| {
        IndexerError::malformed(
            "info.schema_version",
            "artifact schema version exceeds u16::MAX",
        )
    })?;

    let server_info = ServerInfo {
        network: expected_network,
        service_name: common.service_name,
        service_version: common.service_version,
        capabilities: common
            .capabilities
            .into_iter()
            .map(Capability::from_wire_name)
            .collect(),
        contract_revision: common.contract_revision,
        build_git_commit: common.build_git_commit,
        schema_version: ArtifactSchemaVersion::new(schema_version),
        reorg_window_blocks: wallet_info.reorg_window_blocks,
        node: wallet_info.node.map(|node| NodeServerInfo {
            version: node.version,
            capabilities: node.capabilities,
        }),
        data_coverage: wallet_info
            .data_coverage
            .map(|policy| data_coverage_policy_from_message(&policy)),
    };
    ensure_compatible(&server_info, required)?;
    Ok(server_info)
}

/// Refuses a server older than this client supports and, for a handle with
/// preflighted requirements, one that lacks any of them, naming every unmet
/// requirement in one error.
fn ensure_compatible(
    server_info: &ServerInfo,
    required: Option<&[Capability]>,
) -> Result<(), IndexerError> {
    let Some(required) = required else {
        return ensure_supported_contract_revision(
            server_info.contract_revision,
            &server_info.service_version,
            server_info.network,
        );
    };
    let missing_capabilities: Vec<Capability> = required
        .iter()
        .filter(|capability| !server_info.supports((*capability).clone()))
        .cloned()
        .collect();
    let unsupported_contract_revision = Some(server_info.contract_revision)
        .filter(|revision| *revision < MIN_SUPPORTED_CONTRACT_REVISION);
    if missing_capabilities.is_empty() && unsupported_contract_revision.is_none() {
        return Ok(());
    }
    Err(IndexerError::IncompatibleServer {
        missing_capabilities,
        unsupported_contract_revision,
    })
}

fn data_coverage_policy_from_message(policy: &chain::DataCoveragePolicy) -> DataCoveragePolicy {
    DataCoveragePolicy::new(
        data_classes_from_message(&policy.served_classes),
        decode_history_retention(policy.history_retention),
        policy
            .method_omissions
            .iter()
            .map(|omission| {
                MethodOmission::new(
                    Capability::from_wire_name(omission.capability.clone()),
                    data_classes_from_message(&omission.omitted_classes),
                )
            })
            .collect(),
    )
}

/// Decodes data classes, skipping values this client does not know.
fn data_classes_from_message(classes: &[i32]) -> Vec<DataClass> {
    classes
        .iter()
        .copied()
        .filter_map(decode_data_class)
        .collect()
}

/// Decodes a schedule response, which must state the chain epoch its
/// activations were read from.
fn network_upgrade_schedule_from_message(
    network: Network,
    mut response: chain::NetworkUpgradeActivationsResponse,
) -> Result<NetworkUpgradeSchedule, IndexerError> {
    let freshness = confirm_current::chain_view_freshness(response.chain_view.as_ref())?;
    let chain_epoch =
        chain_epoch_from_chain_view_with_network(network, response.chain_view.take())?;
    Ok(NetworkUpgradeSchedule {
        chain_epoch,
        freshness,
        activations: network_upgrade_activations_from_message(network, response)?,
    })
}

fn network_upgrade_activations_from_message(
    network: Network,
    response: chain::NetworkUpgradeActivationsResponse,
) -> Result<NetworkUpgradeActivations, IndexerError> {
    let activations = response
        .activations
        .into_iter()
        .enumerate()
        .map(|(index, activation)| {
            if activation.name.trim().is_empty() {
                return Err(IndexerError::malformed(
                    "activations.name",
                    format!("activation at index {index} has an empty name"),
                ));
            }
            Ok(NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(activation.consensus_branch_id),
                activation_height: BlockHeight::new(activation.activation_height),
                name: activation.name,
            })
        })
        .collect::<Result<Vec<_>, IndexerError>>()?;

    NetworkUpgradeActivations::new(network, activations)
        .map_err(|error| IndexerError::malformed("activations", error.to_string()))
}

#[cfg(test)]
mod network_upgrade_activation_tests {
    use super::*;

    #[test]
    fn exact_network_upgrade_capability_preflight_accepts_only_advertised_capability() {
        struct StubDescriptor(Vec<String>);
        impl CapabilityDescriptor for StubDescriptor {
            fn has(&self, capability: &str) -> bool {
                self.0.iter().any(|advertised| advertised == capability)
            }
        }

        let advertised = StubDescriptor(vec![
            Capability::NetworkUpgradeActivations.as_str().to_owned(),
        ]);
        assert!(
            ensure_advertised_capability(&advertised, Capability::NetworkUpgradeActivations)
                .is_ok()
        );

        let error = ensure_advertised_capability(
            &StubDescriptor(vec![
                "wallet.read.network_upgrade_activations_v2".to_owned(),
            ]),
            Capability::NetworkUpgradeActivations,
        );
        assert!(matches!(
            error,
            Err(IndexerError::FailedPrecondition { .. })
        ));
    }

    #[test]
    fn duplicate_branch_ids_are_rejected_as_malformed_responses() -> Result<(), &'static str> {
        let response = chain::NetworkUpgradeActivationsResponse {
            chain_view: None,
            activations: vec![
                chain::NetworkUpgradeActivation {
                    consensus_branch_id: 0x5ba8_1b19,
                    name: "Overwinter".to_owned(),
                    activation_height: 1,
                },
                chain::NetworkUpgradeActivation {
                    consensus_branch_id: 0x5ba8_1b19,
                    name: "Duplicate".to_owned(),
                    activation_height: 2,
                },
            ],
        };

        let error = network_upgrade_activations_from_message(Network::ZcashRegtest, response)
            .err()
            .ok_or("duplicate branch id must be rejected")?;

        assert!(matches!(
            error,
            IndexerError::MalformedResponse {
                field: "activations",
                ..
            }
        ));
        Ok(())
    }

    #[test]
    fn a_schedule_without_its_chain_view_is_rejected_as_malformed() -> Result<(), &'static str> {
        let response = chain::NetworkUpgradeActivationsResponse {
            chain_view: None,
            activations: vec![chain::NetworkUpgradeActivation {
                consensus_branch_id: 0x5ba8_1b19,
                name: "Overwinter".to_owned(),
                activation_height: 1,
            }],
        };

        let error = network_upgrade_schedule_from_message(Network::ZcashRegtest, response)
            .err()
            .ok_or("a schedule without a chain view must be rejected")?;

        assert!(matches!(
            error,
            IndexerError::MalformedResponse {
                field: "chain_view",
                ..
            }
        ));
        Ok(())
    }

    #[test]
    fn whitespace_only_names_are_rejected_as_malformed_responses() -> Result<(), &'static str> {
        let response = chain::NetworkUpgradeActivationsResponse {
            chain_view: None,
            activations: vec![chain::NetworkUpgradeActivation {
                consensus_branch_id: 0x5ba8_1b19,
                name: " \t".to_owned(),
                activation_height: 1,
            }],
        };

        let error = network_upgrade_activations_from_message(Network::ZcashRegtest, response)
            .err()
            .ok_or("whitespace-only name must be rejected")?;

        assert!(matches!(
            error,
            IndexerError::MalformedResponse {
                field: "activations.name",
                ..
            }
        ));
        Ok(())
    }
}

#[cfg(test)]
mod server_info_conversion_tests {
    use zinder_proto::v1::ops;

    use super::*;

    #[test]
    fn maximum_domain_schema_version_is_accepted() -> Result<(), IndexerError> {
        let server_info = server_info_from_message(
            Network::ZcashRegtest,
            wallet_server_info(u32::from(u16::MAX)),
            None,
        )?;

        assert_eq!(server_info.schema_version.value(), u16::MAX);
        Ok(())
    }

    #[test]
    fn schema_version_above_domain_range_is_rejected() {
        let error = server_info_from_message(
            Network::ZcashRegtest,
            wallet_server_info(u32::from(u16::MAX) + 1),
            None,
        );

        assert!(matches!(
            error,
            Err(IndexerError::MalformedResponse {
                field: "info.schema_version",
                ..
            })
        ));
    }

    #[test]
    fn an_older_server_is_refused_with_both_versions_and_the_action() -> Result<(), IndexerError> {
        assert_eq!(MIN_SUPPORTED_CONTRACT_REVISION, 1);
        for (service_version, named_version) in [("0.5.0", "0.5.0"), ("", "unknown")] {
            let mut message = wallet_server_info(1);
            let common = message
                .common
                .as_mut()
                .ok_or_else(|| IndexerError::malformed("info.common", "test field is missing"))?;
            common.contract_revision = 0;
            service_version.clone_into(&mut common.service_version);

            let refusal = server_info_from_message(Network::ZcashRegtest, message, None);

            assert!(
                matches!(
                    &refusal,
                    Err(IndexerError::FailedPrecondition { reason })
                        if *reason == format!(
                            "the server (version {named_version}, network zcash-regtest) speaks \
                             native contract revision 0, but zinder-client {} requires revision 1 \
                             or later; upgrade the server, or use the zinder-client release that \
                             matches it",
                            env!("CARGO_PKG_VERSION")
                        )
                ),
                "{refusal:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn a_newer_server_is_accepted() -> Result<(), IndexerError> {
        for required in [None, Some([].as_slice())] {
            let mut message = wallet_server_info(1);
            let common = message
                .common
                .as_mut()
                .ok_or_else(|| IndexerError::malformed("info.common", "test field is missing"))?;
            common.contract_revision = zinder_proto::CONTRACT_REVISION + 1;

            let server_info = server_info_from_message(Network::ZcashRegtest, message, required)?;

            assert_eq!(
                server_info.contract_revision,
                zinder_proto::CONTRACT_REVISION + 1
            );
        }
        Ok(())
    }

    #[test]
    fn unknown_capabilities_survive_server_info_conversion() -> Result<(), IndexerError> {
        let mut message = wallet_server_info(1);
        let common = message
            .common
            .as_mut()
            .ok_or_else(|| IndexerError::malformed("info.common", "test field is missing"))?;
        common.capabilities = vec![
            Capability::FullBlock.as_str().to_owned(),
            Capability::VisibleTipBlock.as_str().to_owned(),
            "wallet.read.future_v7".to_owned(),
        ];

        let server_info = server_info_from_message(Network::ZcashRegtest, message, None)?;

        assert!(server_info.supports(Capability::FullBlock));
        assert!(server_info.supports(Capability::VisibleTipBlock));
        assert!(server_info.has("wallet.read.future_v7"));
        assert!(
            server_info
                .capabilities
                .contains(&Capability::Unknown("wallet.read.future_v7".to_owned()))
        );
        Ok(())
    }

    pub(super) fn wallet_server_info(schema_version: u32) -> chain::IndexServerInfo {
        chain::IndexServerInfo {
            common: Some(ops::ServerInfo {
                network: "zcash-regtest".to_owned(),
                service_name: "query".to_owned(),
                service_version: "0.5.0".to_owned(),
                contract_revision: MIN_SUPPORTED_CONTRACT_REVISION,
                ..ops::ServerInfo::default()
            }),
            schema_version,
            ..chain::IndexServerInfo::default()
        }
    }
}

#[cfg(test)]
mod endpoint_transport_tests {
    use std::{io, time::Duration};

    use tokio::io::AsyncReadExt;

    use super::*;

    /// The 24-byte HTTP/2 connection preface every client sends before its
    /// first frame.
    const CLIENT_PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

    /// The header and payload of one HTTP/2 frame.
    struct Http2Frame {
        kind: u8,
        stream_id: u32,
        payload: Vec<u8>,
    }

    async fn read_frame(stream: &mut (impl AsyncReadExt + Unpin)) -> io::Result<Http2Frame> {
        let mut header = [0u8; 9];
        stream.read_exact(&mut header).await?;
        let length = u32::from(header[0]) << 16 | u32::from(header[1]) << 8 | u32::from(header[2]);
        let kind = header[3];
        let stream_id =
            u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & 0x7fff_ffff;
        let mut payload = vec![
            0u8;
            usize::try_from(length).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "frame length exceeds usize")
            })?
        ];
        stream.read_exact(&mut payload).await?;
        Ok(Http2Frame {
            kind,
            stream_id,
            payload,
        })
    }

    /// The endpoint advertises fixed WAN windows and frame size, not the
    /// 65,535-byte windows hyper's adaptive setting would substitute.
    #[tokio::test]
    async fn the_endpoint_advertises_fixed_wan_http2_windows()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let endpoint = build_endpoint(format!("http://{address}"))?;
        let connect = tokio::spawn(async move { endpoint.connect().await });

        let (initial_window_size, max_frame_size, connection_window_increment) =
            tokio::time::timeout(Duration::from_secs(5), async {
                let (mut stream, _) = listener.accept().await?;
                let mut preface = [0u8; 24];
                stream.read_exact(&mut preface).await?;
                assert_eq!(&preface, CLIENT_PREFACE);

                let mut initial_window_size = None;
                let mut max_frame_size = None;
                let mut connection_window_increment = 0u32;
                loop {
                    let frame = read_frame(&mut stream).await?;
                    match frame.kind {
                        // SETTINGS.
                        0x4 => {
                            for entry in frame.payload.as_chunks::<6>().0 {
                                let id = u16::from_be_bytes([entry[0], entry[1]]);
                                let value =
                                    u32::from_be_bytes([entry[2], entry[3], entry[4], entry[5]]);
                                match id {
                                    // SETTINGS_INITIAL_WINDOW_SIZE.
                                    0x4 => initial_window_size = Some(value),
                                    // SETTINGS_MAX_FRAME_SIZE.
                                    0x5 => max_frame_size = Some(value),
                                    _ => {}
                                }
                            }
                        }
                        // WINDOW_UPDATE on the connection, stream 0.
                        0x8 if frame.stream_id == 0 && frame.payload.len() == 4 => {
                            let increment = u32::from_be_bytes([
                                frame.payload[0],
                                frame.payload[1],
                                frame.payload[2],
                                frame.payload[3],
                            ]) & 0x7fff_ffff;
                            connection_window_increment =
                                connection_window_increment.wrapping_add(increment);
                        }
                        _ => {}
                    }
                    if initial_window_size.is_some()
                        && max_frame_size.is_some()
                        && connection_window_increment > 0
                    {
                        break;
                    }
                }
                Ok::<_, io::Error>((
                    initial_window_size,
                    max_frame_size,
                    connection_window_increment,
                ))
            })
            .await??;

        assert_eq!(initial_window_size, Some(HTTP2_INITIAL_STREAM_WINDOW));
        assert_eq!(max_frame_size, Some(HTTP2_MAX_FRAME_SIZE));
        // The connection window starts at the spec's 65,535 bytes and the
        // client raises it to its advertised size by WINDOW_UPDATE.
        assert_eq!(
            65_535u32 + connection_window_increment,
            HTTP2_INITIAL_CONNECTION_WINDOW
        );

        connect.abort();
        Ok(())
    }
}

fn chain_value_pools_at_tip_from_message(
    expected_network: Network,
    message: chain::ChainValuePoolsAtTipResponse,
) -> Result<ChainValuePoolsAtTip, IndexerError> {
    let chain_epoch =
        chain_epoch_from_chain_view_with_network(expected_network, message.chain_view)?;
    let source_tip = message
        .source_tip
        .ok_or_else(|| IndexerError::malformed("source_tip", "field is missing"))?;
    let source_tip_hash = block_hash_from_rpc_hex("source_tip.hash", &source_tip.hash)?;
    let pools = message
        .pools
        .into_iter()
        .map(|pool| ChainValuePool::new(pool.id, pool.monitored, pool.chain_value_zat))
        .collect();
    Ok(ChainValuePoolsAtTip {
        chain_epoch,
        source_tip: BlockId::new(BlockHeight::new(source_tip.height), source_tip_hash),
        pools,
    })
}

fn ensure_network_name(expected: Network, actual_name: &str) -> Result<(), IndexerError> {
    let Some(actual) = decode_zinder_native_chain_name(actual_name).ok() else {
        return Err(IndexerError::NetworkMismatch {
            expected,
            actual: actual_name.to_owned(),
        });
    };
    if actual != expected {
        return Err(IndexerError::NetworkMismatch {
            expected,
            actual: actual_name.to_owned(),
        });
    }
    Ok(())
}

fn chain_epoch_from_message_with_network(
    expected_network: Network,
    message: chain::ChainEpoch,
) -> Result<ChainEpoch, IndexerError> {
    ensure_network_name(expected_network, &message.network_name)?;
    let chain_epoch =
        chain_epoch_from_message(message).map_err(wallet_decode_error_to_indexer_error)?;
    if chain_epoch.id.value() == 0 {
        return Err(IndexerError::malformed(
            "chain_epoch.chain_epoch_id",
            "epoch id must be greater than zero",
        ));
    }
    if chain_epoch.artifact_schema_version.value() == 0 {
        return Err(IndexerError::malformed(
            "chain_epoch.artifact_schema_version",
            "artifact schema version must be greater than zero",
        ));
    }
    Ok(chain_epoch)
}

/// Decodes the chain epoch from a response's [`chain::ChainView`] envelope,
/// asserting the network matches the endpoint the client opened against.
fn chain_epoch_from_chain_view_with_network(
    expected_network: Network,
    chain_view: Option<chain::ChainView>,
) -> Result<ChainEpoch, IndexerError> {
    let chain_view =
        chain_view.ok_or_else(|| IndexerError::malformed("chain_view", "field is missing"))?;
    let chain_epoch = chain_view
        .chain_epoch
        .ok_or_else(|| IndexerError::malformed("chain_view.chain_epoch", "field is missing"))?;
    chain_epoch_from_message_with_network(expected_network, chain_epoch)
}

fn chain_epoch_from_chain_view_with_pin(
    expected_network: Network,
    expected_epoch: Option<VisibleTipPin>,
    chain_view: Option<chain::ChainView>,
) -> Result<ChainEpoch, IndexerError> {
    let chain_epoch = chain_epoch_from_chain_view_with_network(expected_network, chain_view)?;
    if expected_epoch.is_some_and(|expected| !expected.names(&chain_epoch)) {
        return Err(IndexerError::malformed(
            "chain_view.chain_epoch.visible_tip",
            "response chain epoch differs from request pin",
        ));
    }
    Ok(chain_epoch)
}

#[allow(
    clippy::needless_pass_by_value,
    reason = "Used as a Result::map_err callback so the value-passing signature is required."
)]
fn wallet_decode_error_to_indexer_error(error: WalletWireDecodeError) -> IndexerError {
    IndexerError::malformed(error.field(), error.to_string())
}

fn compact_block_from_message(message: chain::CompactBlock) -> Result<CompactBlock, IndexerError> {
    compact_block_from_wire_message(message).map_err(wallet_decode_error_to_indexer_error)
}

fn full_block_from_message(message: chain::FullBlock) -> Result<BlockBlobArtifact, IndexerError> {
    Ok(BlockBlobArtifact::new(
        BlockHeight::new(message.height),
        block_hash_from_rpc_hex("full_block.block_hash", &message.block_hash)?,
        block_hash_from_rpc_hex("full_block.parent_block_hash", &message.parent_block_hash)?,
        message.payload_bytes,
    ))
}

fn tree_state_from_response(
    response: chain::TreeStateResponse,
) -> Result<TreeStateArtifact, IndexerError> {
    let block_time_seconds = response.block_time_seconds.ok_or_else(|| {
        IndexerError::malformed("tree_state.block_time_seconds", "required field is missing")
    })?;
    Ok(TreeStateArtifact::new(
        BlockHeight::new(response.height),
        block_hash_from_rpc_hex("tree_state.block_hash", &response.block_hash)?,
        block_time_seconds,
        response.payload_bytes,
    ))
}

fn subtree_root_from_message(
    protocol: ShieldedProtocol,
    message: chain::SubtreeRoot,
) -> Result<SubtreeRootArtifact, IndexerError> {
    Ok(SubtreeRootArtifact::new(
        protocol,
        SubtreeRootIndex::new(message.subtree_index),
        subtree_root_hash_from_bytes("subtree_root.root_hash", message.root_hash)?,
        BlockHeight::new(message.completing_block_height),
        block_hash_from_rpc_hex(
            "subtree_root.completing_block_hash",
            &message.completing_block_hash,
        )?,
    ))
}

/// Decodes one message of the `TransparentAddressTxIdsInRange` stream.
///
/// The leading header carries the chain epoch pinned for the whole stream; it
/// is captured in `pinned_chain_epoch` and yields no item (`Ok(None)`). Every
/// later item is bound to that captured epoch. An item before the header, or a
/// second header, is a protocol violation.
struct TransparentHistoryStreamState {
    expected_network: Network,
    expected_pin: Option<VisibleTipPin>,
    lock_hash: TransparentLockHash,
    pinned_chain_epoch: Option<ChainEpoch>,
    header_seen: std::sync::Arc<std::sync::atomic::AtomicBool>,
    stream_failed: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

fn transparent_address_tx_ids_stream(
    wire_stream: IndexStream<wallet::TransparentAddressTxIdsChunk>,
    state: TransparentHistoryStreamState,
) -> TransparentAddressTxIdsStream {
    let header_seen = std::sync::Arc::clone(&state.header_seen);
    let stream_failed = std::sync::Arc::clone(&state.stream_failed);
    let decoded = futures_util::stream::unfold(
        (wire_stream, state, false),
        |(mut wire_stream, mut state, is_terminated)| async move {
            if is_terminated {
                return None;
            }
            let message_result = futures_util::StreamExt::next(&mut wire_stream).await?;
            let decoded = message_result
                .and_then(|message| transparent_address_tx_ids_stream_item(&mut state, message))
                .transpose();
            let is_terminated = decoded.as_ref().is_some_and(Result::is_err);
            if is_terminated {
                state
                    .stream_failed
                    .store(true, std::sync::atomic::Ordering::Release);
            }
            Some((decoded, (wire_stream, state, is_terminated)))
        },
    );
    let items = futures_util::StreamExt::filter_map(decoded, |decoded| async move { decoded });
    let terminal = futures_util::StreamExt::filter_map(
        futures_util::stream::once(async move {
            missing_transparent_history_header_error(
                header_seen.load(std::sync::atomic::Ordering::Acquire),
                stream_failed.load(std::sync::atomic::Ordering::Acquire),
            )
            .map(Err)
        }),
        |terminal_outcome| async move { terminal_outcome },
    );
    Box::pin(futures_util::StreamExt::chain(items, terminal))
}

fn transparent_address_tx_ids_stream_item(
    state: &mut TransparentHistoryStreamState,
    message: wallet::TransparentAddressTxIdsChunk,
) -> Result<Option<TransparentAddressTransactionChunk>, IndexerError> {
    match message.body.ok_or_else(|| {
        IndexerError::malformed("transparent_address_tx_ids_chunk.body", "field is missing")
    })? {
        wallet::transparent_address_tx_ids_chunk::Body::Header(chain_view) => {
            stream_header_chain_epoch(
                state.expected_network,
                &mut state.pinned_chain_epoch,
                Some(chain_view),
            )?;
            if state.expected_pin.is_some_and(|expected| {
                !state
                    .pinned_chain_epoch
                    .as_ref()
                    .is_some_and(|epoch| expected.names(epoch))
            }) {
                return Err(IndexerError::ChainEpochPinUnavailable);
            }
            state
                .header_seen
                .store(true, std::sync::atomic::Ordering::Release);
            Ok(None)
        }
        wallet::transparent_address_tx_ids_chunk::Body::Item(entry) => {
            let chain_epoch = stream_item_chain_epoch(state.pinned_chain_epoch.as_ref())?;
            let transaction_id =
                transaction_id_from_rpc_hex("transaction_id", &entry.transaction_id)?;
            let block_hash = block_hash_from_rpc_hex("block_hash", &entry.block_hash)?;
            let artifact = TransparentAddressTxIndexArtifact::new(
                state.lock_hash,
                BlockHeight::new(entry.block_height),
                entry.tx_index_in_block,
                transaction_id,
                block_hash,
            );
            let cursor = if entry.cursor.is_empty() {
                None
            } else {
                Some(TransparentHistoryCursor::from_bytes(entry.cursor))
            };
            Ok(Some(TransparentAddressTransactionChunk {
                chain_epoch,
                artifact,
                cursor,
            }))
        }
    }
}

/// Decodes one message of the `TransparentAddressUnspentOutputs` stream.
///
/// The leading header carries the chain epoch pinned for the whole stream; it
/// is captured in `pinned_chain_epoch` and yields no item (`Ok(None)`). Every
/// later item is bound to that captured epoch. An item before the header, or a
/// second header, is a protocol violation.
fn transparent_unspent_output_stream_item(
    expected_network: Network,
    expected_pin: Option<VisibleTipPin>,
    pinned_chain_epoch: &mut Option<ChainEpoch>,
    message: wallet::TransparentUnspentOutputsChunk,
) -> Result<Option<TransparentUnspentOutputChunk>, IndexerError> {
    match message.body.ok_or_else(|| {
        IndexerError::malformed("transparent_unspent_outputs_chunk.body", "field is missing")
    })? {
        wallet::transparent_unspent_outputs_chunk::Body::Header(chain_view) => {
            let mut validated_epoch = *pinned_chain_epoch;
            stream_header_chain_epoch(expected_network, &mut validated_epoch, Some(chain_view))?;
            if let Some(expected) = expected_pin
                && !validated_epoch
                    .as_ref()
                    .is_some_and(|epoch| expected.names(epoch))
            {
                return Err(IndexerError::malformed(
                    "transparent_unspent_outputs.header.visible_tip",
                    "response epoch does not match requested epoch pin",
                ));
            }
            *pinned_chain_epoch = validated_epoch;
            Ok(None)
        }
        wallet::transparent_unspent_outputs_chunk::Body::Item(output_message) => {
            let chain_epoch = stream_item_chain_epoch(pinned_chain_epoch.as_ref())?;
            let output = transparent_unspent_output_from_message(output_message)
                .map_err(wallet_decode_error_to_indexer_error)?;
            Ok(Some(TransparentUnspentOutputChunk {
                chain_epoch,
                output,
            }))
        }
    }
}

pub(super) fn compact_range_needs_wide(start: BlockHeight, end: BlockHeight) -> bool {
    start.value().abs_diff(end.value()) >= zinder_proto::BOUNDED_RANGE_MAX_BLOCKS.get()
}

/// Decoding state for one `CompactBlocksInRange` stream.
///
/// The leading header binds the stream to one chain epoch, so it must arrive
/// exactly once and before any block. Each later block must be the next
/// requested height and must not exceed the header epoch's visible tip.
struct CompactBlockRangeStreamState {
    expected_network: Network,
    expected_pin: Option<VisibleTipPin>,
    /// Settled tip of the pinned range, which a header must not contradict.
    expected_settled_tip: Option<BlockId>,
    block_range: BlockHeightRange,
    chain_epoch: Option<ChainEpoch>,
    next_height: Option<BlockHeight>,
}

impl CompactBlockRangeStreamState {
    const fn new(
        expected_network: Network,
        expected_pin: Option<VisibleTipPin>,
        block_range: BlockHeightRange,
    ) -> Self {
        Self {
            expected_network,
            expected_pin,
            expected_settled_tip: None,
            block_range,
            chain_epoch: None,
            next_height: Some(block_range.start),
        }
    }

    /// Rejects a header that reports another block at `settled_tip`'s
    /// height, when given.
    const fn with_settled_tip(mut self, settled_tip: Option<BlockId>) -> Self {
        self.expected_settled_tip = settled_tip;
        self
    }

    /// Decodes one chunk. A header yields no block (`Ok(None)`).
    fn accept(
        &mut self,
        chunk: chain::CompactBlocksInRangeChunk,
    ) -> Result<Option<CompactBlock>, IndexerError> {
        match chunk.body.ok_or_else(|| {
            IndexerError::malformed("compact_blocks_in_range_chunk.body", "field is missing")
        })? {
            chain::compact_blocks_in_range_chunk::Body::Header(chain_view) => {
                self.accept_header(chain_view)?;
                Ok(None)
            }
            chain::compact_blocks_in_range_chunk::Body::Item(compact_block) => {
                let chain_epoch = self.require_header()?;
                let artifact = compact_block_from_message(compact_block)?;
                self.accept_block_height(chain_epoch, artifact.height())?;
                Ok(Some(artifact))
            }
        }
    }

    /// Decodes one chunk, pairing a block with its header's settled tip.
    fn accept_with_settled_tip(
        &mut self,
        chunk: chain::CompactBlocksInRangeChunk,
    ) -> Result<Option<(BlockId, CompactBlock)>, IndexerError> {
        let Some(block) = self.accept(chunk)? else {
            return Ok(None);
        };
        let chain_epoch = self.require_header()?;
        let settled_tip =
            BlockId::new(chain_epoch.settled_tip_height, chain_epoch.settled_tip_hash);
        Ok(Some((settled_tip, block)))
    }

    fn accept_nullifiers(
        &mut self,
        chunk: chain::CompactNullifiersInRangeChunk,
    ) -> Result<Option<CompactBlockNullifiers>, IndexerError> {
        use chain::compact_nullifiers_in_range_chunk::Body;
        match chunk.body.ok_or_else(|| {
            IndexerError::malformed("compact_nullifiers_in_range_chunk.body", "field is missing")
        })? {
            Body::Header(chain_view) => {
                self.accept_header(chain_view)?;
                Ok(None)
            }
            Body::Block(block) => {
                let chain_epoch = self.require_header()?;
                let block = compact_block_nullifiers_from_message(block)
                    .map_err(wallet_decode_error_to_indexer_error)?;
                self.accept_block_height(chain_epoch, block.height)?;
                Ok(Some(block))
            }
        }
    }

    fn accept_header(&mut self, chain_view: chain::ChainView) -> Result<(), IndexerError> {
        if self.chain_epoch.is_some() {
            return Err(IndexerError::malformed(
                "stream.header",
                "stream sent more than one chain-view header",
            ));
        }
        let chain_epoch = chain_epoch_from_chain_view_with_pin(
            self.expected_network,
            self.expected_pin,
            Some(chain_view),
        )?;
        let reported = BlockId::new(chain_epoch.settled_tip_height, chain_epoch.settled_tip_hash);
        if self
            .expected_settled_tip
            .is_some_and(|expected| expected.height == reported.height && expected != reported)
        {
            return Err(IndexerError::malformed(
                "chain_view.chain_epoch.settled_tip",
                "the call reported another block at the pinned range's settled tip height",
            ));
        }
        self.chain_epoch = Some(chain_epoch);
        Ok(())
    }

    fn require_header(&self) -> Result<ChainEpoch, IndexerError> {
        self.chain_epoch.ok_or_else(|| {
            IndexerError::malformed(
                "compact_blocks_in_range.item",
                "stream sent a compact block before its chain-view header",
            )
        })
    }

    fn accept_block_height(
        &mut self,
        chain_epoch: ChainEpoch,
        height: BlockHeight,
    ) -> Result<(), IndexerError> {
        if height > chain_epoch.visible_tip_height {
            return Err(IndexerError::malformed(
                "compact_block.height",
                "compact block exceeds chain-view visible tip",
            ));
        }
        let expected = self.next_height.ok_or_else(|| {
            IndexerError::malformed(
                "compact_block.height",
                "compact block stream exceeded requested end height",
            )
        })?;
        if height != expected {
            return Err(IndexerError::malformed(
                "compact_block.height",
                format!(
                    "expected streamed height {}, observed {}",
                    expected.value(),
                    height.value()
                ),
            ));
        }
        self.next_height = match expected.cmp(&self.block_range.end) {
            std::cmp::Ordering::Less => expected.next(),
            std::cmp::Ordering::Greater => expected.value().checked_sub(1).map(BlockHeight::new),
            std::cmp::Ordering::Equal => None,
        };
        Ok(())
    }

    /// Returns `error` with the header epoch's settled tip named as the
    /// settlement cutoff, when the stream ended after its header.
    fn interrupted(&self, error: IndexerError) -> IndexerError {
        match self.chain_epoch {
            Some(chain_epoch) => settled_tip_error(
                error,
                BlockId::new(chain_epoch.settled_tip_height, chain_epoch.settled_tip_hash),
            ),
            None => pre_header_error(error),
        }
    }

    /// Returns the error a cleanly ended stream deserves, if any.
    fn end_of_stream_error(&self) -> Option<IndexerError> {
        if self.chain_epoch.is_none() {
            return Some(IndexerError::malformed(
                "compact_blocks_in_range.header",
                "stream ended before the required chain-view header",
            ));
        }
        self.next_height.map(|next_height| {
            IndexerError::malformed(
                "compact_block.height",
                format!(
                    "compact block stream ended before requested height {}; next expected height was {}",
                    self.block_range.end.value(),
                    next_height.value()
                ),
            )
        })
    }
}

pub(super) struct CompactRangeFailure {
    pub(super) error: IndexerError,
    pub(super) retry: ReadRetry,
}

impl CompactRangeFailure {
    pub(super) fn map_error(self, map: impl FnOnce(IndexerError) -> IndexerError) -> Self {
        Self {
            error: map(self.error),
            retry: self.retry,
        }
    }
}

impl From<IndexerError> for CompactRangeFailure {
    fn from(error: IndexerError) -> Self {
        Self {
            error,
            retry: ReadRetry::Default,
        }
    }
}

pub(super) type CompactRangeStream<T> =
    Pin<Box<dyn futures_core::Stream<Item = Result<T, CompactRangeFailure>> + Send + 'static>>;

/// Decodes a compact range, ending after its first error.
fn compact_range_stream<Chunk, Block>(
    wire_stream: CompactRangeStream<Chunk>,
    state: CompactBlockRangeStreamState,
    accept: fn(&mut CompactBlockRangeStreamState, Chunk) -> Result<Option<Block>, IndexerError>,
) -> CompactRangeStream<Block>
where
    Chunk: Send + 'static,
    Block: Send + 'static,
{
    Box::pin(futures_util::stream::unfold(
        Some((wire_stream, state)),
        move |stream_state| async move {
            let (mut wire_stream, mut state) = stream_state?;
            loop {
                let Some(chunk_result) = futures_util::StreamExt::next(&mut wire_stream).await
                else {
                    return state
                        .end_of_stream_error()
                        .map(|error| (Err(error.into()), None));
                };
                let chunk = match chunk_result {
                    Ok(chunk) => chunk,
                    Err(failure) => {
                        return Some((
                            Err(failure.map_error(|error| state.interrupted(error))),
                            None,
                        ));
                    }
                };
                match accept(&mut state, chunk) {
                    Ok(None) => {}
                    Ok(Some(artifact)) => return Some((Ok(artifact), Some((wire_stream, state)))),
                    Err(error) => return Some((Err(error.into()), None)),
                }
            }
        },
    ))
}

/// Attaches `settled_tip` to a server or transport failure that ends a
/// compact range after its header, and checks the settled tip a server
/// reports.
///
/// The header epoch's settled tip is the range's settlement cutoff: a server
/// that reports another block breaks the contract. A refusal that reports
/// none ends a pinned range only when its epoch leaves retention, after
/// blocks of that epoch, so the same cutoff applies. Any other failure, such as a dropped connection, keeps
/// its cause inside [`IndexerError::CompactRangeInterrupted`]. A contract
/// violation is left as it is, because the stream it ended is not trusted.
pub(super) fn settled_tip_error(error: IndexerError, settled_tip: BlockId) -> IndexerError {
    if matches!(error, IndexerError::ChainEpochPinUnavailable) {
        return IndexerError::CompactRangeEpochUnavailable { settled_tip };
    }
    if let Some(reported) = error.compact_range_settled_tip()
        && reported != settled_tip
    {
        return IndexerError::malformed(
            "error_info.metadata.settled_tip",
            format!(
                "the reported settled tip at height {} is not the range's settled tip at height {}",
                reported.height.value(),
                settled_tip.height.value()
            ),
        );
    }
    if matches!(
        error,
        IndexerError::CompactRangeEpochUnavailable { .. }
            | IndexerError::CompactRangeInterrupted { .. }
            | IndexerError::MalformedResponse { .. }
    ) {
        return error;
    }
    IndexerError::CompactRangeInterrupted {
        settled_tip,
        cause: Box::new(error),
    }
}

/// Handles a failure that ends a compact range call before its header.
///
/// Such a call sent no blocks, so it reports no cutoff of its own, and a
/// settled tip the server names there is not trusted: the failure becomes a
/// plain unavailable pin.
fn pre_header_error(error: IndexerError) -> IndexerError {
    if matches!(error, IndexerError::CompactRangeEpochUnavailable { .. }) {
        return IndexerError::ChainEpochPinUnavailable;
    }
    error
}

fn compact_range_failure_from_error(error: IndexerError) -> CompactRangeFailure {
    let retry = if error.retry_policy() == RetryPolicy::RetryWithBackoff {
        ReadRetry::Default
    } else {
        ReadRetry::Refused
    };
    CompactRangeFailure {
        error: pre_header_error(error),
        retry,
    }
}

/// Records the pinned chain epoch from a stream's leading header.
///
/// Rejects a second header: the stream-header contract sends exactly one.
fn stream_header_chain_epoch(
    expected_network: Network,
    pinned_chain_epoch: &mut Option<ChainEpoch>,
    chain_view: Option<chain::ChainView>,
) -> Result<(), IndexerError> {
    if pinned_chain_epoch.is_some() {
        return Err(IndexerError::malformed(
            "stream.header",
            "stream sent more than one header",
        ));
    }
    let chain_epoch = chain_epoch_from_chain_view_with_network(expected_network, chain_view)?;
    *pinned_chain_epoch = Some(chain_epoch);
    Ok(())
}

/// Returns the chain epoch a stream item binds to, rejecting an item that
/// arrives before the leading header.
fn stream_item_chain_epoch(
    pinned_chain_epoch: Option<&ChainEpoch>,
) -> Result<ChainEpoch, IndexerError> {
    pinned_chain_epoch.copied().ok_or_else(|| {
        IndexerError::malformed("stream.item", "stream sent an item before its header")
    })
}

#[allow(
    clippy::needless_pass_by_value,
    reason = "MinedBlockLocation is a tiny POD; taking by value matches the symmetric encoder."
)]
fn mined_block_location_from_message(
    message: chain::MinedBlockLocation,
) -> Result<TransactionLocation, IndexerError> {
    Ok(TransactionLocation::new(
        transaction_id_from_rpc_hex("mined.location.transaction_id", &message.transaction_id)?,
        BlockHeight::new(message.block_height),
        block_hash_from_rpc_hex("mined_block_location.block_hash", &message.block_hash)?,
        message.tx_index_in_block,
    ))
}

fn transaction_broadcast_outcome_from_message(
    response: chain::BroadcastTransactionResponse,
) -> Result<TransactionBroadcastOutcome, IndexerError> {
    use chain::broadcast_transaction_response::Outcome;
    use zinder_core::{
        BroadcastAccepted, BroadcastDuplicate, BroadcastInvalidEncoding, BroadcastQueued,
        BroadcastRejected, BroadcastUnknown,
    };

    let outcome = response
        .outcome
        .ok_or_else(|| IndexerError::malformed("outcome", "field is missing"))?;
    match outcome {
        Outcome::Accepted(accepted) => {
            Ok(TransactionBroadcastOutcome::Accepted(BroadcastAccepted {
                transaction_id: transaction_id_from_rpc_hex(
                    "accepted.transaction_id",
                    &accepted.transaction_id,
                )?,
            }))
        }
        Outcome::Duplicate(duplicate) => {
            Ok(TransactionBroadcastOutcome::Duplicate(BroadcastDuplicate {
                error_code: duplicate.error_code,
                message: duplicate.message,
            }))
        }
        Outcome::InvalidEncoding(invalid_encoding) => Ok(
            TransactionBroadcastOutcome::InvalidEncoding(BroadcastInvalidEncoding {
                error_code: invalid_encoding.error_code,
                message: invalid_encoding.message,
            }),
        ),
        Outcome::Queued(queued) => Ok(TransactionBroadcastOutcome::Queued(BroadcastQueued {
            message: queued.message,
        })),
        Outcome::Rejected(rejected) => {
            Ok(TransactionBroadcastOutcome::Rejected(BroadcastRejected {
                kind: broadcast_rejection_reason_from_message(rejected.kind),
                error_code: rejected.error_code,
                message: rejected.message,
            }))
        }
        Outcome::Unknown(unknown) => Ok(TransactionBroadcastOutcome::Unknown(BroadcastUnknown {
            error_code: unknown.error_code,
            message: unknown.message,
        })),
    }
}

/// Decodes the wire reason. An unspecified or unrecognized discriminant, as
/// written by an older or newer server, degrades to `Unknown` so the
/// rejection and its message still reach the caller (ADR-0018).
fn broadcast_rejection_reason_from_message(code: i32) -> zinder_core::BroadcastRejectionReason {
    use zinder_core::BroadcastRejectionReason;

    match chain::BroadcastRejectionReason::try_from(code) {
        Ok(chain::BroadcastRejectionReason::InvalidSignature) => {
            BroadcastRejectionReason::InvalidSignature
        }
        Ok(chain::BroadcastRejectionReason::BadExpiryHeight) => {
            BroadcastRejectionReason::BadExpiryHeight
        }
        Ok(chain::BroadcastRejectionReason::BadConsensusBranch) => {
            BroadcastRejectionReason::BadConsensusBranch
        }
        Ok(chain::BroadcastRejectionReason::MempoolFull) => BroadcastRejectionReason::MempoolFull,
        Ok(chain::BroadcastRejectionReason::UnsupportedTransactionVersion) => {
            BroadcastRejectionReason::UnsupportedTransactionVersion
        }
        Ok(chain::BroadcastRejectionReason::ExceedsBlockActionLimit) => {
            BroadcastRejectionReason::ExceedsBlockActionLimit
        }
        Ok(
            chain::BroadcastRejectionReason::Unknown | chain::BroadcastRejectionReason::Unspecified,
        )
        | Err(_) => BroadcastRejectionReason::Unknown,
    }
}

fn resolved_chain_event_family(
    metadata: &tonic::metadata::MetadataMap,
    requested: ChainEventStreamFamily,
    start: &EventStreamStart<ChainEventCursor>,
) -> Result<ChainEventStreamFamily, IndexerError> {
    match metadata.get(CHAIN_EVENT_FAMILY_HEADER) {
        None if requested == ChainEventStreamFamily::Settled => {
            Err(IndexerError::FailedPrecondition {
                reason: "the server did not report the settled chain-event stream family"
                    .to_owned(),
            })
        }
        None => Ok(ChainEventStreamFamily::Visible),
        Some(header)
            if header == "settled"
                && (requested == ChainEventStreamFamily::Settled
                    || matches!(start, EventStreamStart::AfterCursor(_))) =>
        {
            Ok(ChainEventStreamFamily::Settled)
        }
        Some(_) => Err(IndexerError::malformed(
            CHAIN_EVENT_FAMILY_HEADER,
            "unexpected chain-event stream family",
        )),
    }
}

fn chain_event_envelope_from_message(
    expected_network: Network,
    family: ChainEventStreamFamily,
    message: chain::ChainEventEnvelope,
) -> Result<ChainEventEnvelope, IndexerError> {
    if message.cursor.is_empty() {
        return Err(IndexerError::malformed("cursor", "field is empty"));
    }
    if message.event_sequence == 0 {
        return Err(IndexerError::malformed(
            "event_sequence",
            "sequence must be greater than zero",
        ));
    }
    let chain_epoch =
        chain_epoch_from_chain_view_with_network(expected_network, message.chain_view)?;
    let event = match message
        .event
        .ok_or_else(|| IndexerError::malformed("event", "field is missing"))?
    {
        chain::chain_event_envelope::Event::ChainCommitted(chain_committed) => {
            let committed = chain_epoch_committed_from_message(
                expected_network,
                chain_committed.committed.ok_or_else(|| {
                    IndexerError::malformed("chain_committed.committed", "field is missing")
                })?,
            )?;
            if committed.chain_epoch != chain_epoch {
                return Err(IndexerError::malformed(
                    "chain_committed.committed.chain_epoch",
                    "committed event epoch does not match envelope chain view",
                ));
            }
            validate_committed_range(&committed, family)?;
            ChainEvent::ChainCommitted { committed }
        }
        chain::chain_event_envelope::Event::ChainReorged(chain_reorged) => {
            if family == ChainEventStreamFamily::Settled {
                return Err(IndexerError::malformed(
                    "event",
                    "settled streams cannot deliver a reorg",
                ));
            }
            let reverted = chain_range_reverted_from_message(
                expected_network,
                chain_reorged.reverted.ok_or_else(|| {
                    IndexerError::malformed("chain_reorged.reverted", "field is missing")
                })?,
            )?;
            let committed = chain_epoch_committed_from_message(
                expected_network,
                chain_reorged.committed.ok_or_else(|| {
                    IndexerError::malformed("chain_reorged.committed", "field is missing")
                })?,
            )?;
            if committed.chain_epoch != chain_epoch {
                return Err(IndexerError::malformed(
                    "chain_reorged.committed.chain_epoch",
                    "reorg committed epoch does not match envelope chain view",
                ));
            }
            validate_reorg_relationship(&reverted, &committed)?;
            ChainEvent::ChainReorged {
                reverted,
                committed,
            }
        }
        chain::chain_event_envelope::Event::CursorAdvanced(_) => ChainEvent::CursorAdvanced,
    };

    Ok(ChainEventEnvelope {
        cursor: ChainEventCursor::from_bytes(message.cursor),
        event_sequence: message.event_sequence,
        settled_tip_height: chain_epoch.settled_tip_height,
        chain_epoch,
        event,
    })
}

fn validate_committed_range(
    committed: &ChainEpochCommitted,
    family: ChainEventStreamFamily,
) -> Result<(), IndexerError> {
    let range = committed.block_range;
    if family == ChainEventStreamFamily::Settled {
        if range.start > range.end || range.end != committed.chain_epoch.settled_tip_height {
            return Err(IndexerError::malformed(
                "committed.block_range",
                "settled range must be non-empty and end at its epoch settled tip",
            ));
        }
        return Ok(());
    }
    let visible_tip = committed.chain_epoch.visible_tip_height;
    if range.start <= range.end {
        if range.end != visible_tip {
            return Err(IndexerError::malformed(
                "committed.block_range",
                "non-empty committed range must end at its epoch visible tip",
            ));
        }
    } else if range != BlockHeightRange::empty_at(visible_tip) {
        return Err(IndexerError::malformed(
            "committed.block_range",
            "empty committed range must be the exact marker after the visible tip",
        ));
    }
    Ok(())
}

fn validate_reorg_relationship(
    reverted: &ChainRangeReverted,
    committed: &ChainEpochCommitted,
) -> Result<(), IndexerError> {
    validate_committed_range(committed, ChainEventStreamFamily::Visible)?;
    if reverted.block_range.start > reverted.block_range.end {
        return Err(IndexerError::malformed(
            "chain_reorged.reverted.block_range",
            "reverted range must not be empty or reversed",
        ));
    }
    if committed.block_range.start > committed.block_range.end {
        return Err(IndexerError::malformed(
            "chain_reorged.committed.block_range",
            "reorg committed range must not be empty or reversed",
        ));
    }
    if reverted.block_range.start != committed.block_range.start {
        return Err(IndexerError::malformed(
            "chain_reorged",
            "reverted and committed ranges must start at the same fork height",
        ));
    }
    if reverted.block_range.end != reverted.chain_epoch.visible_tip_height {
        return Err(IndexerError::malformed(
            "chain_reorged.reverted.block_range",
            "reverted range must end at its historical epoch visible tip",
        ));
    }
    if reverted.chain_epoch.network != committed.chain_epoch.network
        || reverted.chain_epoch.artifact_schema_version
            != committed.chain_epoch.artifact_schema_version
    {
        return Err(IndexerError::malformed(
            "chain_reorged.reverted.chain_epoch",
            "reverted and committed epochs must share network and artifact schema",
        ));
    }
    if reverted.chain_epoch.id >= committed.chain_epoch.id {
        return Err(IndexerError::malformed(
            "chain_reorged.reverted.chain_epoch.chain_epoch_id",
            "reverted epoch must precede the committed epoch",
        ));
    }
    if !preserves_settlement(&reverted.chain_epoch, &committed.chain_epoch) {
        return Err(IndexerError::malformed(
            "chain_reorged.reverted.chain_epoch.settled_tip",
            "settlement must preserve or advance the previous settled tip",
        ));
    }
    Ok(())
}

fn validate_reverted_range_start(reverted: &ChainRangeReverted) -> Result<(), IndexerError> {
    if reverted.block_range.start <= reverted.chain_epoch.settled_tip_height {
        return Err(IndexerError::malformed(
            "chain_reorged.reverted.block_range.start",
            "reorg range must begin above the settled tip",
        ));
    }
    Ok(())
}

fn preserves_settlement(previous: &ChainEpoch, next: &ChainEpoch) -> bool {
    next.settled_tip_height > previous.settled_tip_height
        || (next.settled_tip_height == previous.settled_tip_height
            && next.settled_tip_hash == previous.settled_tip_hash)
}

struct ChainEventStreamProgression {
    family: ChainEventStreamFamily,
    address_filtered: bool,
    events: EventStreamProgression,
    previous_epoch: Option<ChainEpoch>,
}

impl ChainEventStreamProgression {
    fn new(family: ChainEventStreamFamily, address_filtered: bool) -> Self {
        Self {
            family,
            address_filtered,
            events: EventStreamProgression::new(CHAIN_EVENT_STREAM_LABELS),
            previous_epoch: None,
        }
    }

    fn validate(&mut self, envelope: &ChainEventEnvelope) -> Result<(), IndexerError> {
        // A visible stream delivers every transition, and an address filter
        // passes through only the steps its source stream sends, so neither
        // has a cursor-only step.
        if matches!(envelope.event, ChainEvent::CursorAdvanced)
            && self.family == ChainEventStreamFamily::Visible
        {
            return Err(IndexerError::malformed(
                "event",
                "visible streams cannot advance the cursor without an event",
            ));
        }
        if let Some(previous) = &self.previous_epoch {
            if envelope.chain_epoch.id <= previous.id {
                return Err(IndexerError::malformed(
                    "chain_view.chain_epoch.chain_epoch_id",
                    "chain event epochs must strictly increase",
                ));
            }
            if !preserves_settlement(previous, &envelope.chain_epoch) {
                return Err(IndexerError::malformed(
                    "chain_view.chain_epoch.settled_tip",
                    "settlement must preserve or advance the previous settled tip",
                ));
            }
            if self.family == ChainEventStreamFamily::Settled
                && let ChainEvent::ChainCommitted { committed } = &envelope.event
            {
                let start = committed.block_range.start;
                if start <= previous.settled_tip_height
                    || (!self.address_filtered && previous.settled_tip_height.next() != Some(start))
                {
                    return Err(IndexerError::malformed(
                        "committed.block_range.start",
                        "settled ranges must advance without gaps unless address-filtered",
                    ));
                }
            }
            // An unfiltered settled stream reports every settled-tip advance
            // as a commit, so a cursor-only step must keep the settled tip.
            if self.family == ChainEventStreamFamily::Settled
                && !self.address_filtered
                && matches!(envelope.event, ChainEvent::CursorAdvanced)
                && envelope.chain_epoch.settled_tip_height != previous.settled_tip_height
            {
                return Err(IndexerError::malformed(
                    "chain_view.chain_epoch.settled_tip",
                    "a cursor-only step cannot move the settled tip",
                ));
            }
            // The cursor's own settlement is checked after detecting a legacy locator below it.
            if let ChainEvent::ChainReorged { reverted, .. } = &envelope.event
                && previous.settled_tip_height > reverted.chain_epoch.settled_tip_height
                && reverted.block_range.start <= previous.settled_tip_height
            {
                return Err(IndexerError::malformed(
                    "chain_reorged.reverted.block_range.start",
                    "reorg would replace a previously reported settled block",
                ));
            }
        }
        self.events
            .validate(envelope.event_sequence, envelope.cursor.as_bytes())?;
        self.previous_epoch = Some(envelope.chain_epoch);
        Ok(())
    }
}

// Retain every accepted cursor for this stream so a server cannot move the
// resume position back to any previously delivered event. Both limits make
// the retention cost explicit and bounded. Reaching either limit fails the
// stream before accepting another event; callers can reconnect from the last
// accepted cursor to start with fresh validation state.
const EVENT_STREAM_CURSOR_COUNT_LIMIT: usize = 65_536;
const EVENT_STREAM_CURSOR_BYTES_LIMIT: usize = 8 * 1024 * 1024;

/// Names a resumable event stream in progression errors.
#[derive(Clone, Copy)]
struct EventStreamLabels {
    description: &'static str,
    sequence_field: &'static str,
    cursor_field: &'static str,
}

const CHAIN_EVENT_STREAM_LABELS: EventStreamLabels = EventStreamLabels {
    description: "chain event",
    sequence_field: "event_sequence",
    cursor_field: "cursor",
};

const MEMPOOL_EVENT_STREAM_LABELS: EventStreamLabels = EventStreamLabels {
    description: "mempool event",
    sequence_field: "mempool_event_envelope.event_sequence",
    cursor_field: "mempool_event_envelope.cursor",
};

/// Per-stream progression state shared by every resumable event stream.
///
/// Sequences may skip values but never repeat or decrease, and a cursor may
/// not be delivered twice. A rejected event leaves the state unchanged.
struct EventStreamProgression {
    labels: EventStreamLabels,
    previous_sequence: Option<u64>,
    seen_cursors: HashSet<Vec<u8>>,
    retained_cursor_bytes: usize,
    cursor_count_limit: usize,
    cursor_bytes_limit: usize,
}

impl EventStreamProgression {
    fn new(labels: EventStreamLabels) -> Self {
        Self {
            labels,
            previous_sequence: None,
            seen_cursors: HashSet::new(),
            retained_cursor_bytes: 0,
            cursor_count_limit: EVENT_STREAM_CURSOR_COUNT_LIMIT,
            cursor_bytes_limit: EVENT_STREAM_CURSOR_BYTES_LIMIT,
        }
    }

    fn validate(&mut self, event_sequence: u64, cursor: &[u8]) -> Result<(), IndexerError> {
        let labels = self.labels;
        if self
            .previous_sequence
            .is_some_and(|previous| event_sequence <= previous)
        {
            return Err(IndexerError::malformed(
                labels.sequence_field,
                format!(
                    "{} stream sequence must increase monotonically",
                    labels.description
                ),
            ));
        }
        if self.seen_cursors.contains(cursor) {
            return Err(IndexerError::malformed(
                labels.cursor_field,
                format!(
                    "{} stream repeated a previously delivered cursor",
                    labels.description
                ),
            ));
        }

        let retention_exhausted = || {
            IndexerError::malformed(
                labels.cursor_field,
                format!(
                    "{} cursor retention capacity is exhausted; reconnect from the last accepted cursor",
                    labels.description
                ),
            )
        };
        let retained_cursor_bytes = self
            .retained_cursor_bytes
            .checked_add(cursor.len())
            .ok_or_else(retention_exhausted)?;
        if self.seen_cursors.len() >= self.cursor_count_limit
            || retained_cursor_bytes > self.cursor_bytes_limit
        {
            return Err(retention_exhausted());
        }

        self.previous_sequence = Some(event_sequence);
        self.seen_cursors.insert(cursor.to_vec());
        self.retained_cursor_bytes = retained_cursor_bytes;
        Ok(())
    }
}

fn chain_epoch_committed_from_message(
    expected_network: Network,
    message: chain::ChainEpochCommitted,
) -> Result<ChainEpochCommitted, IndexerError> {
    Ok(ChainEpochCommitted {
        chain_epoch: chain_epoch_from_message_with_network(
            expected_network,
            message
                .chain_epoch
                .ok_or_else(|| IndexerError::malformed("chain_epoch", "field is missing"))?,
        )?,
        block_range: BlockHeightRange::inclusive(
            BlockHeight::new(message.start_height),
            BlockHeight::new(message.end_height),
        ),
    })
}

fn chain_range_reverted_from_message(
    expected_network: Network,
    message: chain::ChainRangeReverted,
) -> Result<ChainRangeReverted, IndexerError> {
    Ok(ChainRangeReverted {
        chain_epoch: chain_epoch_from_message_with_network(
            expected_network,
            message
                .chain_epoch
                .ok_or_else(|| IndexerError::malformed("chain_epoch", "field is missing"))?,
        )?,
        block_range: BlockHeightRange::inclusive(
            BlockHeight::new(message.start_height),
            BlockHeight::new(message.end_height),
        ),
    })
}

fn shielded_protocol_to_message(
    protocol: ShieldedProtocol,
) -> Result<chain::ShieldedProtocol, IndexerError> {
    match protocol {
        ShieldedProtocol::Sapling => Ok(chain::ShieldedProtocol::Sapling),
        ShieldedProtocol::Orchard => Ok(chain::ShieldedProtocol::Orchard),
        ShieldedProtocol::Ironwood => Ok(chain::ShieldedProtocol::Ironwood),
        _ => Err(IndexerError::invalid_request(
            "shielded protocol is unsupported by the native wallet protocol",
        )),
    }
}

fn shielded_protocol_from_message(protocol: i32) -> Result<ShieldedProtocol, IndexerError> {
    match chain::ShieldedProtocol::try_from(protocol) {
        Ok(chain::ShieldedProtocol::Sapling) => Ok(ShieldedProtocol::Sapling),
        Ok(chain::ShieldedProtocol::Orchard) => Ok(ShieldedProtocol::Orchard),
        Ok(chain::ShieldedProtocol::Ironwood) => Ok(ShieldedProtocol::Ironwood),
        Ok(chain::ShieldedProtocol::Unspecified) => Err(IndexerError::malformed(
            "shielded_protocol",
            "protocol is unspecified",
        )),
        Err(_) => Err(IndexerError::malformed(
            "shielded_protocol",
            "protocol is unknown",
        )),
    }
}

fn chain_event_stream_family_to_message(
    family: ChainEventStreamFamily,
) -> chain::ChainEventStreamFamily {
    match family {
        ChainEventStreamFamily::Visible => chain::ChainEventStreamFamily::Visible,
        ChainEventStreamFamily::Settled => chain::ChainEventStreamFamily::Settled,
    }
}

fn block_hash_from_rpc_hex(field: &'static str, rpc_hex: &str) -> Result<BlockHash, IndexerError> {
    decode_rpc_block_hash_hex(rpc_hex)
        .map_err(|error| IndexerError::malformed(field, error.to_string()))
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "BlockSelector is #[non_exhaustive]; new selector variants need wire opt-in before they can be sent"
)]
fn block_selector_to_message(
    selector: BlockSelector,
) -> Result<chain::BlockSelector, IndexerError> {
    let inner = match selector {
        BlockSelector::Height(height) => chain::block_selector::Selector::Height(height.value()),
        BlockSelector::Hash(hash) => {
            chain::block_selector::Selector::Hash(encode_rpc_block_hash_hex(hash))
        }
        _ => {
            return Err(IndexerError::invalid_request(
                "unsupported block selector variant",
            ));
        }
    };
    Ok(chain::BlockSelector {
        selector: Some(inner),
    })
}

/// Checks that a typed absence answers the lookup the caller made.
///
/// A pinned lookup must be answered at the pinned epoch; an unpinned lookup
/// must also have searched the live mempool; and the covered range must be
/// exactly `1..=visible_tip_height` with a tip of at least 1. A store with a
/// later history floor never yields an absence, and a range that covers no
/// indexed height cannot prove one.
fn verify_transaction_absence(
    absence: TransactionAbsence,
    at_epoch: Option<VisibleTipPin>,
) -> Result<(), IndexerError> {
    let first_indexed_height = BlockHeight::new(1);
    if absence.first_covered_height > first_indexed_height {
        return Err(IndexerError::CanonicalHistoryUnavailable {
            first_available_height: absence.first_covered_height,
        });
    }
    if absence.first_covered_height < first_indexed_height {
        return Err(IndexerError::malformed(
            "error_info.metadata.first_covered_height",
            "an absence must start at height 1 because the genesis block is never indexed",
        ));
    }
    if absence.visible_tip_height < absence.first_covered_height {
        return Err(IndexerError::malformed(
            "error_info.metadata.visible_tip_height",
            "an absence must cover at least one indexed height",
        ));
    }
    match at_epoch {
        Some(pin) if absence.pin() != pin => Err(IndexerError::malformed(
            "error_info.metadata.visible_tip_hash",
            "absence epoch does not match requested epoch pin",
        )),
        None if !absence.covers_mempool => Err(IndexerError::malformed(
            "error_info.metadata.covers_mempool",
            "an unpinned absence must cover the live mempool",
        )),
        Some(_) | None => Ok(()),
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "TransactionLocation oneof is non-exhaustive in the protobuf-generated enum; new variants are a deliberate wire change."
)]
/// Decodes a `ChainIndex.Transaction` answer to the request it answers.
///
/// A status-only request promises an answer without `raw_transaction_bytes`,
/// so a mined answer that carries them is malformed: the server either
/// ignored the selector or read the body it was asked not to read.
fn tx_status_from_message(
    expected_network: Network,
    expected_transaction_id: TransactionId,
    expected_pin: Option<VisibleTipPin>,
    status_only: bool,
    response: chain::TransactionStatusResponse,
) -> Result<TxStatus, IndexerError> {
    let chain_epoch_message = response
        .chain_view
        .and_then(|chain_view| chain_view.chain_epoch)
        .ok_or_else(|| IndexerError::malformed("chain_view.chain_epoch", "field is missing"))?;
    let chain_epoch = chain_epoch_from_message_with_network(expected_network, chain_epoch_message)?;
    if expected_pin.is_some_and(|expected| !expected.names(&chain_epoch)) {
        return Err(IndexerError::malformed(
            "chain_view.chain_epoch.visible_tip",
            "response epoch does not match requested epoch pin",
        ));
    }
    let location = response
        .location
        .and_then(|location| location.location)
        .ok_or_else(|| IndexerError::malformed("location.location", "field is missing"))?;
    match location {
        chain::transaction_location::Location::Mined(mined) => {
            let location =
                mined_block_location_from_message(mined.location.ok_or_else(|| {
                    IndexerError::malformed("mined.location", "field is missing")
                })?)?;
            if location.transaction_id != expected_transaction_id {
                return Err(IndexerError::malformed(
                    "mined.location.transaction_id",
                    "response transaction id does not match requested transaction id",
                ));
            }
            if status_only && mined.raw_transaction_bytes.is_some() {
                return Err(IndexerError::malformed(
                    "mined.raw_transaction_bytes",
                    "a status-only answer must not carry transaction bytes",
                ));
            }
            let chain_context_message = mined.chain_context.ok_or_else(|| {
                IndexerError::malformed("mined.chain_context", "field is missing")
            })?;
            let chain_context = MinedTransactionChainContext {
                consensus_branch_id: ConsensusBranchId::new(
                    chain_context_message.consensus_branch_id,
                ),
                block_time: chain_context_message.block_time,
                confirmations: chain_context_message.confirmations,
            };
            Ok(TxStatus::Mined(MinedTransaction::new(
                location,
                chain_context,
                mined.raw_transaction_bytes,
            )))
        }
        chain::transaction_location::Location::InMempool(in_mempool) => {
            let entry = mempool_entry_from_message(in_mempool)
                .map_err(wallet_decode_error_to_indexer_error)?;
            ensure_mempool_entry_network(expected_network, &entry)?;
            if entry.transaction_id() != expected_transaction_id {
                return Err(IndexerError::malformed(
                    "location.in_mempool.transaction_id",
                    "response transaction id does not match requested transaction id",
                ));
            }
            Ok(TxStatus::InMempool(entry))
        }
    }
}

fn block_id_from_message(block_id: Option<chain::BlockId>) -> Result<BlockId, IndexerError> {
    let block_id_message =
        block_id.ok_or_else(|| IndexerError::malformed("block_id", "field is missing"))?;
    let block_hash = block_hash_from_rpc_hex("block_id.block_hash", &block_id_message.block_hash)?;
    Ok(BlockId::new(
        BlockHeight::new(block_id_message.height),
        block_hash,
    ))
}

fn block_id_from_selector_response(
    expected_network: Network,
    expected_pin: Option<VisibleTipPin>,
    requested_selector: BlockSelector,
    response: chain::BlockIdResponse,
) -> Result<BlockId, IndexerError> {
    let chain_epoch =
        chain_epoch_from_chain_view_with_pin(expected_network, expected_pin, response.chain_view)?;
    let block_id = block_id_from_message(response.block_id)?;
    ensure_block_id_matches_selector_and_visible_tip(
        "block_id",
        requested_selector,
        block_id,
        BlockId::new(chain_epoch.visible_tip_height, chain_epoch.visible_tip_hash),
    )?;
    Ok(block_id)
}

fn block_header_from_selector_response(
    expected_network: Network,
    expected_pin: Option<VisibleTipPin>,
    requested_selector: BlockSelector,
    response: chain::BlockHeaderResponse,
) -> Result<BlockHeader, IndexerError> {
    let chain_epoch =
        chain_epoch_from_chain_view_with_pin(expected_network, expected_pin, response.chain_view)?;
    let header_message = response
        .block_header
        .ok_or_else(|| IndexerError::malformed("block_header", "field is missing"))?;
    let header = block_header_from_message(header_message)?;
    ensure_block_id_matches_selector_and_visible_tip(
        "block_header.block_id",
        requested_selector,
        header.block_id,
        BlockId::new(chain_epoch.visible_tip_height, chain_epoch.visible_tip_hash),
    )?;
    Ok(header)
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "BlockSelector is #[non_exhaustive]; new selector variants require an explicit response-validation contract"
)]
fn ensure_block_id_matches_selector_and_visible_tip(
    field: &'static str,
    requested_selector: BlockSelector,
    block_id: BlockId,
    visible_tip: BlockId,
) -> Result<(), IndexerError> {
    let matches_selector = match requested_selector {
        BlockSelector::Height(requested_height) => block_id.height == requested_height,
        BlockSelector::Hash(requested_hash) => block_id.hash == requested_hash,
        _ => false,
    };
    let is_at_or_below_visible_tip = block_id.height <= visible_tip.height;
    let has_coherent_visible_tip_identity =
        (block_id.height == visible_tip.height) == (block_id.hash == visible_tip.hash);
    if !matches_selector || !is_at_or_below_visible_tip || !has_coherent_visible_tip_identity {
        return Err(IndexerError::malformed(
            field,
            "resolved block identity does not match the requested selector or response visible tip",
        ));
    }
    Ok(())
}

fn block_header_from_message(message: chain::BlockHeader) -> Result<BlockHeader, IndexerError> {
    let block_id = block_id_from_message(message.block_id)?;
    let previous_block_hash = block_hash_from_rpc_hex(
        "block_header.previous_block_hash",
        &message.previous_block_hash,
    )?;
    let merkle_root_hash =
        merkle_root_hash_from_rpc_hex("block_header.merkle_root_hash", &message.merkle_root_hash)?;
    let commitment_bytes =
        fixed_32_bytes("block_header.commitment_bytes", message.commitment_bytes)?;
    let nonce = fixed_32_bytes("block_header.nonce", message.nonce)?;
    Ok(BlockHeader::new(
        block_id,
        previous_block_hash,
        merkle_root_hash,
        commitment_bytes,
        message.block_time,
        message.bits,
        nonce,
        message.version,
    ))
}

fn subtree_root_hash_from_bytes(
    field: &'static str,
    bytes: Vec<u8>,
) -> Result<SubtreeRootHash, IndexerError> {
    let bytes = fixed_32_bytes(field, bytes)?;
    Ok(SubtreeRootHash::from_bytes(bytes))
}

fn is_unverified_transaction_absence(code: tonic::Code, details: &ErrorDetails) -> bool {
    if code != tonic::Code::NotFound {
        return false;
    }
    details
        .error_info()
        .filter(|error_info| error_info.domain == ZINDER_ERROR_DOMAIN)
        .is_none_or(|error_info| {
            error_info.reason == crate::ErrorReason::ArtifactUnavailable.as_str()
                && details.resource_info().is_none()
        })
}

fn transaction_id_from_rpc_hex(
    field: &'static str,
    rpc_hex: &str,
) -> Result<TransactionId, IndexerError> {
    decode_rpc_transaction_id_hex(rpc_hex)
        .map_err(|error| IndexerError::malformed(field, error.to_string()))
}

fn merkle_root_hash_from_rpc_hex(
    field: &'static str,
    rpc_hex: &str,
) -> Result<[u8; 32], IndexerError> {
    decode_rpc_merkle_root_hex(rpc_hex)
        .map_err(|error| IndexerError::malformed(field, error.to_string()))
}

fn fixed_32_bytes(field: &'static str, bytes: Vec<u8>) -> Result<[u8; 32], IndexerError> {
    let len = bytes.len();
    bytes
        .try_into()
        .map_err(|_| IndexerError::malformed(field, format!("expected 32 bytes, got {len} bytes")))
}

fn mempool_snapshot_view_from_message(
    expected_network: Network,
    message: chain::MempoolSnapshotResponse,
) -> Result<MempoolSnapshotView, IndexerError> {
    let chain_epoch_message = message
        .chain_view
        .and_then(|chain_view| chain_view.chain_epoch)
        .ok_or_else(|| IndexerError::malformed("chain_view.chain_epoch", "field is missing"))?;
    let chain_epoch = chain_epoch_from_message_with_network(expected_network, chain_epoch_message)?;
    let source_tip_message = message
        .source_tip
        .ok_or_else(|| IndexerError::malformed("source_tip", "field is missing"))?;
    let source_tip = BlockId::new(
        BlockHeight::new(source_tip_message.height),
        block_hash_from_rpc_hex("source_tip.hash", &source_tip_message.hash)?,
    );
    let visible_tip = BlockId::new(chain_epoch.visible_tip_height, chain_epoch.visible_tip_hash);
    if source_tip != visible_tip {
        return Err(IndexerError::malformed(
            "source_tip",
            "does not match chain_view.chain_epoch.visible_tip",
        ));
    }
    let entries = message
        .entries
        .into_iter()
        .map(|entry| mempool_entry_from_message_with_network(expected_network, entry))
        .collect::<Result<Vec<MempoolEntry>, IndexerError>>()?;
    let next_cursor = if message.next_cursor.is_empty() {
        None
    } else {
        Some(MempoolSnapshotCursor::from_bytes(message.next_cursor))
    };
    let events_resume_cursor = if message.events_resume_cursor.is_empty() {
        None
    } else {
        Some(MempoolEventCursor::from_bytes(message.events_resume_cursor))
    };
    Ok(MempoolSnapshotView {
        chain_epoch,
        source_tip,
        events_resume_cursor,
        snapshot_age_millis: message.snapshot_age_millis,
        entries,
        next_cursor,
    })
}

fn mempool_entry_from_message_with_network(
    expected_network: Network,
    message: chain::MempoolEntry,
) -> Result<MempoolEntry, IndexerError> {
    let entry =
        mempool_entry_from_message(message).map_err(wallet_decode_error_to_indexer_error)?;
    ensure_mempool_entry_network(expected_network, &entry)?;
    Ok(entry)
}

fn ensure_mempool_entry_network(
    expected_network: Network,
    entry: &MempoolEntry,
) -> Result<(), IndexerError> {
    ensure_network_name(
        expected_network,
        encode_zinder_native_chain_name(entry.first_seen_chain_epoch().network),
    )
}

/// Encodes a typed client start position into the wire `EventStreamStart`,
/// extracting the opaque cursor bytes with `cursor_bytes`.
fn event_stream_start_to_message<Cursor>(
    start: &EventStreamStart<Cursor>,
    cursor_bytes: impl for<'cursor> Fn(&'cursor Cursor) -> &'cursor [u8],
) -> chain::EventStreamStart {
    let position = match start {
        EventStreamStart::AfterCursor(cursor) => {
            chain::event_stream_start::Position::AfterCursor(cursor_bytes(cursor).to_vec())
        }
        EventStreamStart::EarliestRetained => {
            chain::event_stream_start::Position::EarliestRetained(chain::EarliestRetained {})
        }
        EventStreamStart::LiveTail => {
            chain::event_stream_start::Position::LiveTail(chain::LiveTail {})
        }
    };
    chain::EventStreamStart {
        position: Some(position),
    }
}

fn mempool_event_envelope_from_message(
    expected_network: Network,
    message: chain::MempoolEventEnvelope,
) -> Result<MempoolEventEnvelope, IndexerError> {
    if message.cursor.is_empty() {
        return Err(IndexerError::malformed(
            "mempool_event_envelope.cursor",
            "field is empty",
        ));
    }
    if message.event_sequence == 0 {
        return Err(IndexerError::malformed(
            "mempool_event_envelope.event_sequence",
            "sequence must be greater than zero",
        ));
    }
    let event = match message.event.ok_or_else(|| {
        IndexerError::malformed("mempool_event_envelope.event", "field is missing")
    })? {
        chain::mempool_event_envelope::Event::Added(added) => {
            let entry = mempool_entry_from_message(added.entry.ok_or_else(|| {
                IndexerError::malformed("mempool_event_envelope.added.entry", "field is missing")
            })?)
            .map_err(wallet_decode_error_to_indexer_error)?;
            ensure_mempool_entry_network(expected_network, &entry)?;
            MempoolEvent::Added { entry }
        }
        chain::mempool_event_envelope::Event::Invalidated(invalidated) => {
            MempoolEvent::Invalidated {
                transaction_id: transaction_id_from_rpc_hex(
                    "mempool_event_envelope.invalidated.transaction_id",
                    &invalidated.transaction_id,
                )?,
                reason: mempool_eviction_reason_from_message(invalidated.reason)?,
            }
        }
        chain::mempool_event_envelope::Event::Mined(mined) => MempoolEvent::Mined {
            transaction_id: transaction_id_from_rpc_hex(
                "mempool_event_envelope.mined.transaction_id",
                &mined.transaction_id,
            )?,
            mined_height: BlockHeight::new(mined.mined_height),
            block_hash: block_hash_from_rpc_hex(
                "mempool_event_envelope.mined.block_hash",
                &mined.block_hash,
            )?,
        },
    };
    Ok(MempoolEventEnvelope {
        cursor: MempoolEventCursor::from_bytes(message.cursor),
        event_sequence: message.event_sequence,
        source_observed_unix_millis: message.source_observed_unix_millis,
        event,
    })
}

fn mempool_eviction_reason_from_message(
    encoded: i32,
) -> Result<MempoolEvictionReason, IndexerError> {
    match chain::MempoolEvictionReason::try_from(encoded) {
        Ok(chain::MempoolEvictionReason::Conflict) => Ok(MempoolEvictionReason::Conflict),
        Ok(chain::MempoolEvictionReason::Expired) => Ok(MempoolEvictionReason::Expired),
        Ok(chain::MempoolEvictionReason::LowFee) => Ok(MempoolEvictionReason::LowFee),
        Ok(chain::MempoolEvictionReason::NodeRejected) => Ok(MempoolEvictionReason::NodeRejected),
        Ok(chain::MempoolEvictionReason::Unknown) => Ok(MempoolEvictionReason::Unknown),
        Ok(chain::MempoolEvictionReason::Unspecified) | Err(_) => Err(IndexerError::malformed(
            "mempool_event_envelope.invalidated.reason",
            format!("unknown mempool eviction reason {encoded}"),
        )),
    }
}

fn undecodable_history_proof(error: HistoryError) -> IndexerError {
    if error == HistoryError::UnsupportedEncoding {
        return IndexerError::UnsupportedProofFormat {
            reason: error.to_string(),
        };
    }
    IndexerError::malformed("history_proof", error.to_string())
}

#[cfg(test)]
mod tests {
    use zinder_core::ChainEpochId;

    use super::*;
    use crate::{ErrorReason, IndexerError};
    use tonic::{Code, Status};

    const EXPECTED_NETWORK: Network = Network::ZcashRegtest;
    const MISMATCHED_NETWORK: Network = Network::ZcashMainnet;

    #[allow(
        clippy::expect_used,
        reason = "syntactically valid URI; connect_lazy cannot fail here"
    )]
    fn build_index() -> RemoteChainIndex {
        RemoteChainIndex::connect(RemoteOpenOptions {
            endpoint: "http://127.0.0.1:1".to_owned(),
            network: Network::ZcashRegtest,
        })
        .expect("connect_lazy never errors for a syntactically valid URI")
    }

    #[test]
    fn a_newer_history_node_version_is_not_blamed_on_the_client() {
        let newer = undecodable_history_proof(HistoryError::UnsupportedEncoding);
        assert!(matches!(newer, IndexerError::UnsupportedProofFormat { .. }));
        assert_eq!(newer.retry_policy(), RetryPolicy::OperatorActionRequired);
        assert_eq!(newer.reason(), None);
        assert_eq!(
            newer.to_string(),
            "cannot verify the server's proof: the history encoding is newer than this \
             release supports. The server may have sent invalid data, or a newer client release \
             may be needed"
        );

        let malformed = undecodable_history_proof(HistoryError::InvalidProof);
        assert!(matches!(malformed, IndexerError::MalformedResponse { .. }));
        assert_eq!(malformed.retry_policy(), RetryPolicy::ClientError);
    }

    #[test]
    fn interrupted_ranges_keep_the_lowest_settled_tip_of_the_pinned_range() {
        let block = |height: u32, byte: u8| {
            BlockId::new(BlockHeight::new(height), BlockHash::from_bytes([byte; 32]))
        };
        let interrupted = |settled_tip: BlockId| IndexerError::CompactRangeInterrupted {
            settled_tip,
            cause: Box::new(IndexerError::ServiceUnavailable {
                reason: "connection reset".to_owned(),
            }),
        };
        let opening = block(90, 1);

        let higher = interrupted(block(95, 2)).with_lowest_compact_range_settled_tip(opening);
        assert_eq!(higher.compact_range_settled_tip(), Some(opening));
        let lower = IndexerError::CompactRangeEpochUnavailable {
            settled_tip: block(85, 3),
        }
        .with_lowest_compact_range_settled_tip(opening);
        assert_eq!(lower.compact_range_settled_tip(), Some(block(85, 3)));
        assert!(matches!(
            interrupted(block(90, 4)).with_lowest_compact_range_settled_tip(opening),
            IndexerError::MalformedResponse {
                field: "error_info.metadata.settled_tip",
                ..
            }
        ));
        let unrelated =
            IndexerError::ChainEpochPinUnavailable.with_lowest_compact_range_settled_tip(opening);
        assert!(matches!(unrelated, IndexerError::ChainEpochPinUnavailable));
    }

    fn current_client_ptr(index: &RemoteChainIndex) -> usize {
        Arc::as_ptr(&index.channel_slot.load_full()) as usize
    }

    #[tokio::test]
    async fn channel_slot_rejects_stale_descriptor_store_after_invalidation()
    -> Result<(), IndexerError> {
        let index = build_index();
        let slot = index.channel_slot.load_full();
        let observed = slot.invalidation_epoch();
        let rev17 = Arc::new(server_info_from_message(
            Network::ZcashRegtest,
            super::server_info_conversion_tests::wallet_server_info(1),
            None,
        )?);

        slot.invalidate_descriptor();
        assert!(!slot.store_descriptor_if_uninvalidated(observed, &rev17));
        assert!(slot.cached_descriptor().is_none());

        let after_invalidation = slot.invalidation_epoch();
        assert!(slot.store_descriptor_if_uninvalidated(after_invalidation, &rev17));
        assert!(slot.cached_descriptor().is_some());

        slot.invalidate_descriptor();
        assert!(slot.cached_descriptor().is_none());
        Ok(())
    }

    fn synthetic_chain_epoch(network: Network) -> chain::ChainEpoch {
        chain::ChainEpoch {
            chain_epoch_id: 7,
            network_name: encode_zinder_native_chain_name(network).to_owned(),
            artifact_schema_version: 1,
            created_at_millis: 1_774_670_400_000,
            visible_tip: Some(chain::BlockTip {
                height: 42,
                hash: "11".repeat(32),
            }),
            settled_tip: Some(chain::BlockTip {
                height: 40,
                hash: "22".repeat(32),
            }),
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        }
    }

    /// Pin of the synthetic epoch.
    fn synthetic_pin() -> VisibleTipPin {
        VisibleTipPin::new(BlockHeight::new(42), BlockHash::from_bytes([0x11; 32]))
    }

    /// Pin of another chain at the synthetic epoch's height.
    fn foreign_pin() -> VisibleTipPin {
        VisibleTipPin::new(BlockHeight::new(42), BlockHash::from_bytes([0x99; 32]))
    }

    fn synthetic_chain_view(network: Network) -> chain::ChainView {
        chain::ChainView {
            coverage: None,
            chain_epoch: Some(synthetic_chain_epoch(network)),
            materialized_tip: None,
            upstream_tip: None,
            materialized_views: None,
            freshness: None,
        }
    }

    fn synthetic_block_id(height: u32, hash_byte: u8) -> chain::BlockId {
        chain::BlockId {
            height,
            block_hash: format!("{hash_byte:02x}").repeat(32),
        }
    }

    fn synthetic_block_id_response(
        chain_view: chain::ChainView,
        block_id: chain::BlockId,
    ) -> chain::BlockIdResponse {
        chain::BlockIdResponse {
            chain_view: Some(chain_view),
            block_id: Some(block_id),
        }
    }

    fn synthetic_block_header_response(
        chain_view: chain::ChainView,
        block_id: chain::BlockId,
    ) -> chain::BlockHeaderResponse {
        chain::BlockHeaderResponse {
            chain_view: Some(chain_view),
            block_header: Some(chain::BlockHeader {
                consensus_header: None,
                block_id: Some(block_id),
                previous_block_hash: "55".repeat(32),
                merkle_root_hash: "66".repeat(32),
                commitment_bytes: vec![0x77; 32],
                block_time: 1_774_670_400,
                bits: 0x1f07_ffff,
                nonce: vec![0x88; 32],
                version: 4,
            }),
        }
    }

    fn synthetic_selector_response_results(
        expected_network: Network,
        expected_pin: Option<VisibleTipPin>,
        requested_selector: BlockSelector,
        chain_view: chain::ChainView,
        block_id: chain::BlockId,
    ) -> (
        Result<BlockId, IndexerError>,
        Result<BlockHeader, IndexerError>,
    ) {
        (
            block_id_from_selector_response(
                expected_network,
                expected_pin,
                requested_selector,
                synthetic_block_id_response(chain_view.clone(), block_id.clone()),
            ),
            block_header_from_selector_response(
                expected_network,
                expected_pin,
                requested_selector,
                synthetic_block_header_response(chain_view, block_id),
            ),
        )
    }

    fn synthetic_mempool_entry(network: Network) -> chain::MempoolEntry {
        chain::MempoolEntry {
            transaction_id: "33".repeat(32),
            auth_digest: String::new(),
            raw_transaction_bytes: vec![0x01, 0x02, 0x03],
            compact_transaction_data: Some(chain::CompactTransactionData::default()),
            first_seen_unix_millis: 1_774_670_400_000,
            first_seen_chain_epoch: Some(synthetic_chain_epoch(network)),
            transparent_outputs: Vec::new(),
            transparent_spends: Vec::new(),
        }
    }

    fn transaction_in_mempool_message(network: Network) -> chain::TransactionStatusResponse {
        chain::TransactionStatusResponse {
            chain_view: Some(synthetic_chain_view(network)),
            location: Some(chain::TransactionLocation {
                location: Some(chain::transaction_location::Location::InMempool(
                    synthetic_mempool_entry(network),
                )),
            }),
        }
    }

    fn mined_transaction_message(network: Network) -> chain::TransactionStatusResponse {
        chain::TransactionStatusResponse {
            chain_view: Some(synthetic_chain_view(network)),
            location: Some(chain::TransactionLocation {
                location: Some(chain::transaction_location::Location::Mined(
                    chain::MinedTransaction {
                        location: Some(chain::MinedBlockLocation {
                            transaction_id: "33".repeat(32),
                            block_height: 40,
                            block_hash: "22".repeat(32),
                            tx_index_in_block: 0,
                        }),
                        chain_context: Some(chain::MinedTransactionChainContext {
                            consensus_branch_id: 1,
                            block_time: 1_774_670_400,
                            confirmations: 3,
                        }),
                        raw_transaction_bytes: None,
                    },
                )),
            }),
        }
    }

    fn mempool_snapshot_message(
        chain_view_network: Network,
        entry_network: Network,
    ) -> chain::MempoolSnapshotResponse {
        chain::MempoolSnapshotResponse {
            chain_view: Some(synthetic_chain_view(chain_view_network)),
            events_resume_cursor: Vec::new(),
            snapshot_age_millis: 0,
            entries: vec![synthetic_mempool_entry(entry_network)],
            next_cursor: Vec::new(),
            source_tip: Some(chain::BlockTip {
                height: 42,
                hash: "11".repeat(32),
            }),
        }
    }

    fn mempool_added_event_message(entry_network: Network) -> chain::MempoolEventEnvelope {
        mempool_added_event_message_at(entry_network, 1, vec![1])
    }

    fn mempool_added_event_message_at(
        entry_network: Network,
        sequence: u64,
        cursor: Vec<u8>,
    ) -> chain::MempoolEventEnvelope {
        chain::MempoolEventEnvelope {
            cursor,
            event_sequence: sequence,
            source_observed_unix_millis: 1_774_670_400_000,
            event: Some(chain::mempool_event_envelope::Event::Added(
                chain::MempoolAddedEvent {
                    entry: Some(synthetic_mempool_entry(entry_network)),
                },
            )),
        }
    }

    fn committed_event_message(sequence: u64, cursor: Vec<u8>) -> chain::ChainEventEnvelope {
        committed_event_at_epoch(synthetic_chain_epoch(EXPECTED_NETWORK), sequence, cursor)
    }

    fn committed_event_at_epoch(
        epoch: chain::ChainEpoch,
        sequence: u64,
        cursor: Vec<u8>,
    ) -> chain::ChainEventEnvelope {
        chain::ChainEventEnvelope {
            cursor,
            event_sequence: sequence,
            chain_view: Some(chain::ChainView {
                coverage: None,
                chain_epoch: Some(epoch.clone()),
                ..Default::default()
            }),
            event: Some(chain::chain_event_envelope::Event::ChainCommitted(
                chain::ChainCommitted {
                    committed: Some(chain::ChainEpochCommitted {
                        chain_epoch: Some(epoch),
                        start_height: 41,
                        end_height: 42,
                    }),
                },
            )),
        }
    }

    fn committed_payload_mut(
        message: &mut chain::ChainEventEnvelope,
    ) -> Option<&mut chain::ChainEpochCommitted> {
        match message.event.as_mut()? {
            chain::chain_event_envelope::Event::ChainCommitted(event) => event.committed.as_mut(),
            chain::chain_event_envelope::Event::ChainReorged(_)
            | chain::chain_event_envelope::Event::CursorAdvanced(_) => None,
        }
    }

    fn reorg_event_message() -> chain::ChainEventEnvelope {
        let mut committed_epoch = synthetic_chain_epoch(EXPECTED_NETWORK);
        committed_epoch.visible_tip = Some(chain::BlockTip {
            height: 43,
            hash: "33".repeat(32),
        });
        let mut reverted_epoch = synthetic_chain_epoch(EXPECTED_NETWORK);
        reverted_epoch.chain_epoch_id = 6;
        chain::ChainEventEnvelope {
            cursor: vec![1],
            event_sequence: 7,
            chain_view: Some(chain::ChainView {
                coverage: None,
                chain_epoch: Some(committed_epoch.clone()),
                materialized_tip: None,
                upstream_tip: None,
                materialized_views: None,
                freshness: None,
            }),
            event: Some(chain::chain_event_envelope::Event::ChainReorged(
                chain::ChainReorged {
                    reverted: Some(chain::ChainRangeReverted {
                        chain_epoch: Some(reverted_epoch),
                        start_height: 41,
                        end_height: 42,
                    }),
                    committed: Some(chain::ChainEpochCommitted {
                        chain_epoch: Some(committed_epoch),
                        start_height: 41,
                        end_height: 43,
                    }),
                },
            )),
        }
    }

    #[test]
    fn a_settled_tip_reported_before_the_header_is_not_kept() {
        let known = BlockId::new(BlockHeight::new(30), BlockHash::from_bytes([0x30; 32]));
        let reported = IndexerError::CompactRangeEpochUnavailable { settled_tip: known };

        assert!(matches!(
            pre_header_error(reported),
            IndexerError::ChainEpochPinUnavailable
        ));
    }

    #[test]
    fn block_selector_responses_reject_the_wrong_network() {
        let (block_id_result, block_header_result) = synthetic_selector_response_results(
            EXPECTED_NETWORK,
            None,
            BlockSelector::Height(BlockHeight::new(41)),
            synthetic_chain_view(MISMATCHED_NETWORK),
            synthetic_block_id(41, 0x33),
        );
        assert!(matches!(
            block_id_result,
            Err(IndexerError::NetworkMismatch { expected, .. })
                if expected == EXPECTED_NETWORK
        ));
        assert!(matches!(
            block_header_result,
            Err(IndexerError::NetworkMismatch { expected, .. })
                if expected == EXPECTED_NETWORK
        ));
    }

    #[test]
    fn block_selector_responses_reject_the_wrong_pinned_epoch() {
        let (block_id_result, block_header_result) = synthetic_selector_response_results(
            EXPECTED_NETWORK,
            Some(foreign_pin()),
            BlockSelector::Height(BlockHeight::new(41)),
            synthetic_chain_view(EXPECTED_NETWORK),
            synthetic_block_id(41, 0x33),
        );
        assert!(matches!(
            block_id_result,
            Err(IndexerError::MalformedResponse {
                field: "chain_view.chain_epoch.visible_tip",
                ..
            })
        ));
        assert!(matches!(
            block_header_result,
            Err(IndexerError::MalformedResponse {
                field: "chain_view.chain_epoch.visible_tip",
                ..
            })
        ));
    }

    #[test]
    fn block_selector_responses_reject_the_wrong_requested_height() {
        let (block_id_result, block_header_result) = synthetic_selector_response_results(
            EXPECTED_NETWORK,
            None,
            BlockSelector::Height(BlockHeight::new(41)),
            synthetic_chain_view(EXPECTED_NETWORK),
            synthetic_block_id(40, 0x33),
        );
        assert!(matches!(
            block_id_result,
            Err(IndexerError::MalformedResponse {
                field: "block_id",
                ..
            })
        ));
        assert!(matches!(
            block_header_result,
            Err(IndexerError::MalformedResponse {
                field: "block_header.block_id",
                ..
            })
        ));
    }

    #[test]
    fn block_selector_responses_reject_the_wrong_requested_hash() {
        let (block_id_result, block_header_result) = synthetic_selector_response_results(
            EXPECTED_NETWORK,
            None,
            BlockSelector::Hash(BlockHash::from_bytes([0x44; 32])),
            synthetic_chain_view(EXPECTED_NETWORK),
            synthetic_block_id(41, 0x33),
        );
        assert!(matches!(
            block_id_result,
            Err(IndexerError::MalformedResponse {
                field: "block_id",
                ..
            })
        ));
        assert!(matches!(
            block_header_result,
            Err(IndexerError::MalformedResponse {
                field: "block_header.block_id",
                ..
            })
        ));
    }

    #[test]
    fn block_selector_responses_reject_an_identity_above_the_visible_tip() {
        let (block_id_result, block_header_result) = synthetic_selector_response_results(
            EXPECTED_NETWORK,
            None,
            BlockSelector::Height(BlockHeight::new(43)),
            synthetic_chain_view(EXPECTED_NETWORK),
            synthetic_block_id(43, 0x33),
        );
        assert!(matches!(
            block_id_result,
            Err(IndexerError::MalformedResponse {
                field: "block_id",
                ..
            })
        ));
        assert!(matches!(
            block_header_result,
            Err(IndexerError::MalformedResponse {
                field: "block_header.block_id",
                ..
            })
        ));
    }

    #[test]
    fn block_selector_responses_reject_a_conflicting_visible_tip_hash() {
        for selector in [
            BlockSelector::Height(BlockHeight::new(42)),
            BlockSelector::Hash(BlockHash::from_bytes([0x33; 32])),
        ] {
            let (block_id_result, block_header_result) = synthetic_selector_response_results(
                EXPECTED_NETWORK,
                None,
                selector,
                synthetic_chain_view(EXPECTED_NETWORK),
                synthetic_block_id(42, 0x33),
            );
            assert!(matches!(
                block_id_result,
                Err(IndexerError::MalformedResponse {
                    field: "block_id",
                    ..
                })
            ));
            assert!(matches!(
                block_header_result,
                Err(IndexerError::MalformedResponse {
                    field: "block_header.block_id",
                    ..
                })
            ));
        }
    }

    #[test]
    fn block_selector_responses_reject_the_visible_tip_hash_at_a_lower_height() {
        for selector in [
            BlockSelector::Height(BlockHeight::new(41)),
            BlockSelector::Hash(BlockHash::from_bytes([0x11; 32])),
        ] {
            let (block_id_result, block_header_result) = synthetic_selector_response_results(
                EXPECTED_NETWORK,
                None,
                selector,
                synthetic_chain_view(EXPECTED_NETWORK),
                synthetic_block_id(41, 0x11),
            );
            assert!(matches!(
                block_id_result,
                Err(IndexerError::MalformedResponse {
                    field: "block_id",
                    ..
                })
            ));
            assert!(matches!(
                block_header_result,
                Err(IndexerError::MalformedResponse {
                    field: "block_header.block_id",
                    ..
                })
            ));
        }
    }

    #[test]
    fn block_selector_responses_accept_matching_height_and_hash_identities()
    -> Result<(), IndexerError> {
        for (selector, wire_block_id, expected_block_id) in [
            (
                BlockSelector::Height(BlockHeight::new(41)),
                synthetic_block_id(41, 0x33),
                BlockId::new(BlockHeight::new(41), BlockHash::from_bytes([0x33; 32])),
            ),
            (
                BlockSelector::Hash(BlockHash::from_bytes([0x11; 32])),
                synthetic_block_id(42, 0x11),
                BlockId::new(BlockHeight::new(42), BlockHash::from_bytes([0x11; 32])),
            ),
        ] {
            let (block_id_result, block_header_result) = synthetic_selector_response_results(
                EXPECTED_NETWORK,
                Some(synthetic_pin()),
                selector,
                synthetic_chain_view(EXPECTED_NETWORK),
                wire_block_id,
            );
            assert_eq!(block_id_result?, expected_block_id);
            assert_eq!(block_header_result?.block_id, expected_block_id);
        }
        Ok(())
    }

    fn decode_visible_event(
        message: chain::ChainEventEnvelope,
    ) -> Result<ChainEventEnvelope, IndexerError> {
        chain_event_envelope_from_message(
            EXPECTED_NETWORK,
            ChainEventStreamFamily::Visible,
            message,
        )
    }

    #[test]
    fn chain_event_decoder_rejects_empty_cursor_and_zero_sequence() {
        assert!(matches!(
            decode_visible_event(committed_event_message(1, Vec::new())),
            Err(IndexerError::MalformedResponse {
                field: "cursor",
                ..
            })
        ));
        assert!(matches!(
            decode_visible_event(committed_event_message(0, vec![1])),
            Err(IndexerError::MalformedResponse {
                field: "event_sequence",
                ..
            })
        ));
    }

    #[test]
    fn chain_event_decoder_rejects_tip_and_empty_range_mismatches() {
        let mut wrong_tip = committed_event_message(1, vec![1]);
        assert!(committed_payload_mut(&mut wrong_tip).is_some());
        if let Some(committed) = committed_payload_mut(&mut wrong_tip) {
            committed.end_height = 41;
        }
        assert!(decode_visible_event(wrong_tip).is_err());

        let mut malformed_empty = committed_event_message(1, vec![1]);
        assert!(committed_payload_mut(&mut malformed_empty).is_some());
        if let Some(committed) = committed_payload_mut(&mut malformed_empty) {
            committed.start_height = 44;
            committed.end_height = 42;
        }
        assert!(decode_visible_event(malformed_empty).is_err());
    }

    #[test]
    fn settled_streams_reject_reorgs_empty_commits_and_wrong_range_ends() -> Result<(), IndexerError>
    {
        let family = ChainEventStreamFamily::Settled;
        assert!(
            chain_event_envelope_from_message(EXPECTED_NETWORK, family, reorg_event_message())
                .is_err()
        );
        for (start, end, accepted) in [
            (39, 40, true),
            (41, 40, false),
            (39, 39, false),
            (40, 42, false),
        ] {
            let mut message = committed_event_message(1, vec![1]);
            let committed = committed_payload_mut(&mut message)
                .ok_or_else(|| IndexerError::malformed("event", "missing commit in fixture"))?;
            committed.start_height = start;
            committed.end_height = end;
            assert_eq!(
                chain_event_envelope_from_message(EXPECTED_NETWORK, family, message).is_ok(),
                accepted
            );
        }
        Ok(())
    }

    #[test]
    fn settled_ranges_cannot_overlap_and_only_address_filtered_ranges_can_skip_heights()
    -> Result<(), IndexerError> {
        let family = ChainEventStreamFamily::Settled;
        let settled_event = |sequence: u8, start: u32, end: u32| {
            let mut epoch = synthetic_chain_epoch(EXPECTED_NETWORK);
            epoch.chain_epoch_id = u64::from(sequence);
            epoch.settled_tip = Some(chain::BlockTip {
                height: end,
                hash: "22".repeat(32),
            });
            let mut message = committed_event_at_epoch(epoch, u64::from(sequence), vec![sequence]);
            let committed = committed_payload_mut(&mut message)
                .ok_or_else(|| IndexerError::malformed("event", "missing commit in fixture"))?;
            committed.start_height = start;
            committed.end_height = end;
            chain_event_envelope_from_message(EXPECTED_NETWORK, family, message)
        };
        for address_filtered in [false, true] {
            let mut progression = ChainEventStreamProgression::new(family, address_filtered);
            progression.validate(&settled_event(1, 36, 38)?)?;
            assert!(progression.validate(&settled_event(2, 38, 39)?).is_err());
            assert_eq!(
                progression.validate(&settled_event(3, 40, 41)?).is_ok(),
                address_filtered
            );
        }
        Ok(())
    }

    #[test]
    fn cursor_only_steps_keep_the_settled_tip_and_never_reach_visible_streams()
    -> Result<(), IndexerError> {
        let event_at = |family, sequence: u8, settled_height: u32, cursor_only: bool| {
            let mut epoch = synthetic_chain_epoch(EXPECTED_NETWORK);
            epoch.chain_epoch_id = u64::from(sequence);
            epoch.settled_tip = Some(chain::BlockTip {
                height: settled_height,
                hash: "22".repeat(32),
            });
            let mut message = committed_event_at_epoch(epoch, u64::from(sequence), vec![sequence]);
            if cursor_only {
                message.event = Some(chain::chain_event_envelope::Event::CursorAdvanced(
                    chain::CursorAdvanced {},
                ));
            } else if let Some(committed) = committed_payload_mut(&mut message) {
                committed.start_height = settled_height;
                committed.end_height = settled_height;
            }
            chain_event_envelope_from_message(EXPECTED_NETWORK, family, message)
        };
        let settled = ChainEventStreamFamily::Settled;

        let step = event_at(settled, 2, 39, true)?;
        assert_eq!(step.event, ChainEvent::CursorAdvanced);
        let mut progression = ChainEventStreamProgression::new(settled, false);
        progression.validate(&event_at(settled, 1, 39, false)?)?;
        progression.validate(&step)?;
        progression.validate(&event_at(settled, 3, 40, false)?)?;
        // A settled-tip advance must arrive as a commit.
        assert!(
            progression
                .validate(&event_at(settled, 4, 41, true)?)
                .is_err()
        );
        // A filtered stream skips commits for other addresses, so its step can.
        let mut filtered = ChainEventStreamProgression::new(settled, true);
        filtered.validate(&event_at(settled, 1, 39, false)?)?;
        filtered.validate(&event_at(settled, 2, 41, true)?)?;

        let visible = ChainEventStreamFamily::Visible;
        for address_filtered in [false, true] {
            assert!(
                ChainEventStreamProgression::new(visible, address_filtered)
                    .validate(&event_at(visible, 1, 40, true)?)
                    .is_err()
            );
        }
        Ok(())
    }

    #[test]
    fn chain_event_decoder_accepts_the_max_height_empty_range_marker() {
        let mut message = committed_event_message(1, vec![1]);
        let max_height = u32::MAX;
        let mut chain_epoch = synthetic_chain_epoch(EXPECTED_NETWORK);
        chain_epoch.visible_tip = Some(chain::BlockTip {
            height: max_height,
            hash: "44".repeat(32),
        });
        message.chain_view = Some(chain::ChainView {
            coverage: None,
            chain_epoch: Some(chain_epoch.clone()),
            materialized_tip: None,
            upstream_tip: None,
            materialized_views: None,
            freshness: None,
        });
        if let Some(committed) = committed_payload_mut(&mut message) {
            committed.chain_epoch = Some(chain_epoch);
            committed.start_height = max_height;
            committed.end_height = max_height - 1;
        }

        assert!(decode_visible_event(message).is_ok());
    }

    #[test]
    fn chain_event_stream_requires_increasing_sequences_and_unique_cursors_but_allows_gaps()
    -> Result<(), IndexerError> {
        let first = decode_visible_event(committed_event_message(1, vec![1]))?;
        let gap = decode_visible_event(committed_event_message(3, vec![3]))?;
        let duplicate_sequence = decode_visible_event(committed_event_message(3, vec![4]))?;
        let nonadjacent_repeated_cursor =
            decode_visible_event(committed_event_message(4, vec![1]))?;
        let event_after_rejections = decode_visible_event(committed_event_message(4, vec![4]))?;
        let mut state = EventStreamProgression::new(CHAIN_EVENT_STREAM_LABELS);
        let mut validate = |envelope: &ChainEventEnvelope| {
            state.validate(envelope.event_sequence, envelope.cursor.as_bytes())
        };

        assert!(validate(&first).is_ok());
        assert!(validate(&gap).is_ok());
        assert!(validate(&duplicate_sequence).is_err());
        assert!(validate(&nonadjacent_repeated_cursor).is_err());
        assert!(validate(&event_after_rejections).is_ok());
        Ok(())
    }

    #[test]
    fn chain_event_stream_fails_closed_before_cursor_retention_capacity_is_exceeded()
    -> Result<(), IndexerError> {
        let first = decode_visible_event(committed_event_message(1, vec![1]))?;
        let over_capacity = decode_visible_event(committed_event_message(2, vec![2]))?;
        let mut state = EventStreamProgression {
            cursor_count_limit: 1,
            cursor_bytes_limit: usize::MAX,
            ..EventStreamProgression::new(CHAIN_EVENT_STREAM_LABELS)
        };

        assert!(
            state
                .validate(first.event_sequence, first.cursor.as_bytes())
                .is_ok()
        );
        assert!(matches!(
            state.validate(
                over_capacity.event_sequence,
                over_capacity.cursor.as_bytes()
            ),
            Err(IndexerError::MalformedResponse {
                field: "cursor",
                ..
            })
        ));
        assert_eq!(state.previous_sequence, Some(1));
        assert_eq!(state.seen_cursors.len(), 1);
        Ok(())
    }

    #[test]
    fn chain_event_decoder_enforces_reorg_range_epoch_and_settlement_relationships() {
        assert!(decode_visible_event(reorg_event_message()).is_ok());

        let mut misaligned = reorg_event_message();
        if let Some(chain::chain_event_envelope::Event::ChainReorged(reorg)) =
            misaligned.event.as_mut()
            && let Some(committed) = reorg.committed.as_mut()
        {
            committed.start_height = 42;
        }
        assert!(decode_visible_event(misaligned).is_err());

        let mut settlement_changed = reorg_event_message();
        if let Some(chain::chain_event_envelope::Event::ChainReorged(reorg)) =
            settlement_changed.event.as_mut()
            && let Some(reverted_epoch) = reorg
                .reverted
                .as_mut()
                .and_then(|reverted| reverted.chain_epoch.as_mut())
        {
            reverted_epoch.settled_tip = Some(chain::BlockTip {
                height: 39,
                hash: "55".repeat(32),
            });
        }
        assert!(decode_visible_event(settlement_changed).is_ok());

        let mut zero_epoch = committed_event_message(1, vec![1]);
        if let Some(chain_epoch) = zero_epoch
            .chain_view
            .as_mut()
            .and_then(|view| view.chain_epoch.as_mut())
        {
            chain_epoch.chain_epoch_id = 0;
        }
        assert!(decode_visible_event(zero_epoch).is_err());
    }

    #[test]
    fn reorg_may_settle_replacements_but_must_preserve_previously_settled_blocks()
    -> Result<(), IndexerError> {
        let envelope = decode_visible_event(reorg_event_message())?;
        let ChainEvent::ChainReorged {
            reverted,
            mut committed,
        } = envelope.event
        else {
            return Err(IndexerError::malformed("event", "expected a reorg"));
        };
        committed.chain_epoch.settled_tip_hash = BlockHash::from_bytes([0x55; 32]);
        for (height, accepted) in [(39, false), (40, false), (41, true), (42, true)] {
            committed.chain_epoch.settled_tip_height = BlockHeight::new(height);
            assert_eq!(
                validate_reorg_relationship(&reverted, &committed).is_ok(),
                accepted
            );
        }
        for start in [39, 40] {
            let mut reverted = reverted;
            reverted.block_range.start = BlockHeight::new(start);
            assert!(validate_reverted_range_start(&reverted).is_err());
        }
        Ok(())
    }

    #[test]
    fn chain_event_stream_requires_increasing_epochs_and_monotonic_settlement()
    -> Result<(), IndexerError> {
        let mut state = ChainEventStreamProgression::new(ChainEventStreamFamily::Visible, false);
        let mut first = decode_visible_event(committed_event_message(1, vec![1]))?;
        state.validate(&first)?;
        first.event_sequence = 2;
        first.cursor = ChainEventCursor::from_bytes([2]);
        for (epoch, height, hash, accepted) in [
            (7, 40, 0x22, false),
            (6, 40, 0x22, false),
            (8, 39, 0x33, false),
            (8, 40, 0x33, false),
            (8, 40, 0x22, true),
        ] {
            first.chain_epoch.id = ChainEpochId::new(epoch);
            first.chain_epoch.settled_tip_height = BlockHeight::new(height);
            first.chain_epoch.settled_tip_hash = BlockHash::from_bytes([hash; 32]);
            assert_eq!(state.validate(&first).is_ok(), accepted);
        }
        first.event_sequence = 5;
        first.cursor = ChainEventCursor::from_bytes([5]);
        first.chain_epoch.id = ChainEpochId::new(11);
        first.chain_epoch.settled_tip_height = BlockHeight::new(41);
        first.chain_epoch.settled_tip_hash = BlockHash::from_bytes([0x33; 32]);
        state.validate(&first)
    }

    #[test]
    fn reorg_cannot_undo_settlement_reported_by_a_previous_event() -> Result<(), IndexerError> {
        let mut previous_epoch = synthetic_chain_epoch(EXPECTED_NETWORK);
        previous_epoch.chain_epoch_id = 5;
        let previous = decode_visible_event(committed_event_at_epoch(previous_epoch, 5, vec![5]))?;
        let mut progression =
            ChainEventStreamProgression::new(ChainEventStreamFamily::Visible, false);
        progression.validate(&previous)?;

        let mut reorg = decode_visible_event(reorg_event_message())?;
        let ChainEvent::ChainReorged {
            reverted,
            committed,
        } = &mut reorg.event
        else {
            return Err(IndexerError::malformed("event", "expected a reorg"));
        };
        reverted.chain_epoch.settled_tip_height = BlockHeight::new(39);
        reverted.block_range.start = BlockHeight::new(40);
        committed.block_range.start = reverted.block_range.start;
        committed.chain_epoch.settled_tip_height = BlockHeight::new(41);
        reorg.chain_epoch = committed.chain_epoch;
        reorg.settled_tip_height = committed.chain_epoch.settled_tip_height;
        validate_reorg_relationship(reverted, committed)?;
        assert!(matches!(
            progression.validate(&reorg),
            Err(IndexerError::MalformedResponse {
                field: "chain_reorged.reverted.block_range.start",
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn transaction_in_mempool_rejects_mismatched_network() {
        let outcome = tx_status_from_message(
            EXPECTED_NETWORK,
            TransactionId::from_bytes([0x33; 32]),
            None,
            false,
            transaction_in_mempool_message(MISMATCHED_NETWORK),
        );

        assert!(matches!(
            outcome,
            Err(IndexerError::NetworkMismatch {
                expected: EXPECTED_NETWORK,
                ref actual,
            }) if actual == encode_zinder_native_chain_name(MISMATCHED_NETWORK)
        ));
    }

    #[test]
    fn transaction_in_mempool_accepts_matching_network() {
        let outcome = tx_status_from_message(
            EXPECTED_NETWORK,
            TransactionId::from_bytes([0x33; 32]),
            None,
            false,
            transaction_in_mempool_message(EXPECTED_NETWORK),
        );

        assert!(matches!(
            outcome,
            Ok(TxStatus::InMempool(entry))
                if entry.first_seen_chain_epoch().network == EXPECTED_NETWORK
        ));
    }

    #[test]
    fn transaction_in_mempool_rejects_a_different_transaction_id() {
        let outcome = tx_status_from_message(
            EXPECTED_NETWORK,
            TransactionId::from_bytes([0x44; 32]),
            None,
            false,
            transaction_in_mempool_message(EXPECTED_NETWORK),
        );

        assert!(matches!(
            outcome,
            Err(IndexerError::MalformedResponse {
                field: "location.in_mempool.transaction_id",
                ..
            })
        ));
    }

    #[test]
    fn mined_transaction_rejects_mismatched_network() {
        let outcome = tx_status_from_message(
            EXPECTED_NETWORK,
            TransactionId::from_bytes([0x33; 32]),
            None,
            false,
            mined_transaction_message(MISMATCHED_NETWORK),
        );

        assert!(matches!(outcome, Err(IndexerError::NetworkMismatch { .. })));
    }

    #[test]
    fn mined_transaction_rejects_a_different_transaction_id() {
        let outcome = tx_status_from_message(
            EXPECTED_NETWORK,
            TransactionId::from_bytes([0x44; 32]),
            None,
            false,
            mined_transaction_message(EXPECTED_NETWORK),
        );

        assert!(matches!(
            outcome,
            Err(IndexerError::MalformedResponse {
                field: "mined.location.transaction_id",
                ..
            })
        ));
    }

    #[test]
    fn transaction_status_rejects_a_response_from_another_epoch() {
        let outcome = tx_status_from_message(
            EXPECTED_NETWORK,
            TransactionId::from_bytes([0x33; 32]),
            Some(foreign_pin()),
            true,
            transaction_in_mempool_message(EXPECTED_NETWORK),
        );

        assert!(matches!(
            outcome,
            Err(IndexerError::MalformedResponse { .. })
        ));
    }

    #[test]
    fn transparent_unspent_header_rejects_a_response_from_another_epoch() {
        let mut pinned_epoch = None;
        let outcome = transparent_unspent_output_stream_item(
            EXPECTED_NETWORK,
            Some(foreign_pin()),
            &mut pinned_epoch,
            wallet::TransparentUnspentOutputsChunk {
                body: Some(wallet::transparent_unspent_outputs_chunk::Body::Header(
                    synthetic_chain_view(EXPECTED_NETWORK),
                )),
            },
        );

        assert!(matches!(
            outcome,
            Err(IndexerError::MalformedResponse { .. })
        ));
        assert!(pinned_epoch.is_none());
    }

    #[test]
    fn transparent_history_header_rejects_a_response_from_another_epoch() {
        let header_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut state = TransparentHistoryStreamState {
            expected_network: EXPECTED_NETWORK,
            expected_pin: Some(foreign_pin()),
            lock_hash: TransparentLockHash::from_bytes([0x51; 32]),
            pinned_chain_epoch: None,
            header_seen: Arc::clone(&header_seen),
            stream_failed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let outcome = transparent_address_tx_ids_stream_item(
            &mut state,
            wallet::TransparentAddressTxIdsChunk {
                body: Some(wallet::transparent_address_tx_ids_chunk::Body::Header(
                    synthetic_chain_view(EXPECTED_NETWORK),
                )),
            },
        );

        assert!(matches!(
            &outcome,
            Err(IndexerError::ChainEpochPinUnavailable)
        ));
        assert_eq!(
            outcome.as_ref().err().map(IndexerError::retry_policy),
            Some(crate::RetryPolicy::RefreshChainEpoch)
        );
        assert!(!header_seen.load(std::sync::atomic::Ordering::Acquire));
    }

    #[tokio::test]
    async fn transparent_history_stream_terminates_after_epoch_mismatch() {
        let state = TransparentHistoryStreamState {
            expected_network: EXPECTED_NETWORK,
            expected_pin: Some(foreign_pin()),
            lock_hash: TransparentLockHash::from_bytes([0x51; 32]),
            pinned_chain_epoch: None,
            header_seen: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stream_failed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let mismatched_header = wallet::TransparentAddressTxIdsChunk {
            body: Some(wallet::transparent_address_tx_ids_chunk::Body::Header(
                synthetic_chain_view(EXPECTED_NETWORK),
            )),
        };
        let later_item = wallet::TransparentAddressTxIdsChunk {
            body: Some(wallet::transparent_address_tx_ids_chunk::Body::Item(
                wallet::TransparentAddressTxId {
                    transaction_id: encode_rpc_transaction_id_hex(TransactionId::from_bytes(
                        [0x31; 32],
                    )),
                    block_height: 42,
                    tx_index_in_block: 0,
                    block_hash: "11".repeat(32),
                    cursor: Vec::new(),
                },
            )),
        };
        let wire_stream = futures_util::stream::iter([Ok(mismatched_header), Ok(later_item)]);
        let mut history_stream = transparent_address_tx_ids_stream(Box::pin(wire_stream), state);

        assert!(matches!(
            history_stream.next().await,
            Some(Err(IndexerError::ChainEpochPinUnavailable))
        ));
        assert!(
            history_stream.next().await.is_none(),
            "an epoch mismatch must terminate before later items or terminal checks"
        );
    }

    #[test]
    fn empty_transparent_history_stream_requires_one_valid_header() {
        assert!(missing_transparent_history_header_error(false, false).is_some());
        assert!(missing_transparent_history_header_error(false, true).is_none());

        let header_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut state = TransparentHistoryStreamState {
            expected_network: EXPECTED_NETWORK,
            expected_pin: Some(synthetic_pin()),
            lock_hash: TransparentLockHash::from_bytes([0x51; 32]),
            pinned_chain_epoch: None,
            header_seen: Arc::clone(&header_seen),
            stream_failed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let outcome = transparent_address_tx_ids_stream_item(
            &mut state,
            wallet::TransparentAddressTxIdsChunk {
                body: Some(wallet::transparent_address_tx_ids_chunk::Body::Header(
                    synthetic_chain_view(EXPECTED_NETWORK),
                )),
            },
        );

        assert!(matches!(outcome, Ok(None)));
        assert!(header_seen.load(std::sync::atomic::Ordering::Acquire));
        assert!(missing_transparent_history_header_error(true, false).is_none());
    }

    #[test]
    fn empty_transparent_unspent_stream_requires_one_valid_header() {
        assert!(missing_transparent_unspent_header_error(false).is_some());

        let mut pinned_epoch = None;
        let outcome = transparent_unspent_output_stream_item(
            EXPECTED_NETWORK,
            Some(synthetic_pin()),
            &mut pinned_epoch,
            wallet::TransparentUnspentOutputsChunk {
                body: Some(wallet::transparent_unspent_outputs_chunk::Body::Header(
                    synthetic_chain_view(EXPECTED_NETWORK),
                )),
            },
        );

        assert!(matches!(outcome, Ok(None)));
        assert!(pinned_epoch.is_some());
        assert!(missing_transparent_unspent_header_error(true).is_none());
    }

    fn compact_block_range_header() -> chain::CompactBlocksInRangeChunk {
        chain::CompactBlocksInRangeChunk {
            body: Some(chain::compact_blocks_in_range_chunk::Body::Header(
                synthetic_chain_view(EXPECTED_NETWORK),
            )),
        }
    }

    fn compact_block_range_item(height: u32) -> chain::CompactBlocksInRangeChunk {
        chain::CompactBlocksInRangeChunk {
            body: Some(chain::compact_blocks_in_range_chunk::Body::Item(
                chain::CompactBlock {
                    height,
                    block_hash: format!("{:02x}", height % 256).repeat(32),
                    previous_block_hash: "00".repeat(32),
                    time: 1_774_670_000,
                    transactions: Vec::new(),
                    chain_metadata: Some(chain::CompactChainMetadata::default()),
                },
            )),
        }
    }

    /// Decodes `chunks` as a `CompactBlocksInRange` stream for heights 40
    /// through 41 under the synthetic epoch, returning each yielded height or
    /// error.
    async fn decode_compact_block_range(
        chunks: Vec<Result<chain::CompactBlocksInRangeChunk, IndexerError>>,
        at_epoch: Option<VisibleTipPin>,
    ) -> Vec<Result<BlockHeight, IndexerError>> {
        decode_compact_block_range_over(
            BlockHeightRange::inclusive(BlockHeight::new(40), BlockHeight::new(41)),
            chunks,
            at_epoch,
        )
        .await
    }

    async fn decode_compact_block_range_over(
        block_range: BlockHeightRange,
        chunks: Vec<Result<chain::CompactBlocksInRangeChunk, IndexerError>>,
        at_epoch: Option<VisibleTipPin>,
    ) -> Vec<Result<BlockHeight, IndexerError>> {
        let compact_blocks = compact_range_stream(
            Box::pin(futures_util::stream::iter(
                chunks.into_iter().map(|chunk| chunk.map_err(Into::into)),
            )),
            CompactBlockRangeStreamState::new(EXPECTED_NETWORK, at_epoch, block_range),
            CompactBlockRangeStreamState::accept,
        );
        futures_util::StreamExt::collect::<Vec<_>>(compact_blocks)
            .await
            .into_iter()
            .map(|decoded| {
                decoded
                    .map(|artifact| artifact.height())
                    .map_err(|failure| failure.error)
            })
            .collect()
    }

    fn is_malformed<T>(decoded: &Result<T, IndexerError>, expected_field: &str) -> bool {
        matches!(
            decoded,
            Err(IndexerError::MalformedResponse { field, .. }) if *field == expected_field
        )
    }

    #[tokio::test]
    async fn compact_block_range_yields_blocks_after_one_header() {
        let decoded = decode_compact_block_range(
            vec![
                Ok(compact_block_range_header()),
                Ok(compact_block_range_item(40)),
                Ok(compact_block_range_item(41)),
            ],
            Some(synthetic_pin()),
        )
        .await;

        assert!(matches!(
            decoded.as_slice(),
            [Ok(first), Ok(second)]
                if *first == BlockHeight::new(40) && *second == BlockHeight::new(41)
        ));
    }

    #[tokio::test]
    async fn compact_block_range_rejects_a_block_before_the_header() {
        let decoded = decode_compact_block_range(
            vec![
                Ok(compact_block_range_item(40)),
                Ok(compact_block_range_header()),
                Ok(compact_block_range_item(41)),
            ],
            None,
        )
        .await;

        assert_eq!(decoded.len(), 1, "the stream ends at its first error");
        assert!(is_malformed(&decoded[0], "compact_blocks_in_range.item"));
    }

    #[tokio::test]
    async fn compact_block_range_rejects_a_second_header() {
        let decoded = decode_compact_block_range(
            vec![
                Ok(compact_block_range_header()),
                Ok(compact_block_range_item(40)),
                Ok(compact_block_range_header()),
                Ok(compact_block_range_item(41)),
            ],
            None,
        )
        .await;

        assert_eq!(decoded.len(), 2, "the stream ends at its first error");
        assert!(matches!(decoded[0], Ok(height) if height == BlockHeight::new(40)));
        assert!(is_malformed(&decoded[1], "stream.header"));
    }

    #[test]
    fn compact_nullifier_range_rejects_a_second_header() {
        use chain::compact_nullifiers_in_range_chunk::Body;

        let mut state = CompactBlockRangeStreamState::new(
            EXPECTED_NETWORK,
            None,
            BlockHeightRange::inclusive(BlockHeight::new(40), BlockHeight::new(41)),
        );
        let header = chain::CompactNullifiersInRangeChunk {
            body: Some(Body::Header(synthetic_chain_view(EXPECTED_NETWORK))),
        };
        assert!(matches!(state.accept_nullifiers(header.clone()), Ok(None)));
        assert!(is_malformed(
            &state.accept_nullifiers(header),
            "stream.header"
        ));
    }

    #[tokio::test]
    async fn compact_block_range_rejects_a_stream_without_a_header() {
        let decoded = decode_compact_block_range(Vec::new(), None).await;

        assert_eq!(decoded.len(), 1);
        assert!(is_malformed(&decoded[0], "compact_blocks_in_range.header"));
    }

    #[tokio::test]
    async fn compact_block_range_rejects_a_chunk_without_a_body() {
        let decoded = decode_compact_block_range(
            vec![Ok(chain::CompactBlocksInRangeChunk { body: None })],
            None,
        )
        .await;

        assert_eq!(decoded.len(), 1);
        assert!(is_malformed(
            &decoded[0],
            "compact_blocks_in_range_chunk.body"
        ));
    }

    #[tokio::test]
    async fn compact_block_range_rejects_a_header_from_another_epoch() {
        let decoded = decode_compact_block_range(
            vec![
                Ok(compact_block_range_header()),
                Ok(compact_block_range_item(40)),
            ],
            Some(foreign_pin()),
        )
        .await;

        assert_eq!(decoded.len(), 1);
        assert!(is_malformed(
            &decoded[0],
            "chain_view.chain_epoch.visible_tip"
        ));
    }

    #[tokio::test]
    async fn compact_block_range_rejects_empty_and_truncated_success() {
        let header_only =
            decode_compact_block_range(vec![Ok(compact_block_range_header())], None).await;
        let truncated = decode_compact_block_range(
            vec![
                Ok(compact_block_range_header()),
                Ok(compact_block_range_item(40)),
            ],
            None,
        )
        .await;

        assert_eq!(header_only.len(), 1, "a header alone still owes height 40");
        assert!(is_malformed(&header_only[0], "compact_block.height"));
        assert_eq!(
            truncated.len(),
            2,
            "a truncated stream still owes height 41"
        );
        assert!(is_malformed(&truncated[1], "compact_block.height"));
    }

    #[tokio::test]
    async fn compact_block_range_rejects_gaps_overruns_and_blocks_above_the_visible_tip() {
        let gap = decode_compact_block_range(
            vec![
                Ok(compact_block_range_header()),
                Ok(compact_block_range_item(41)),
            ],
            None,
        )
        .await;
        let overrun = decode_compact_block_range(
            vec![
                Ok(compact_block_range_header()),
                Ok(compact_block_range_item(40)),
                Ok(compact_block_range_item(41)),
                Ok(compact_block_range_item(42)),
            ],
            None,
        )
        .await;
        // Height 43 is the next contiguous height in the request but lies
        // above the synthetic visible tip of 42, so only the tip guard rejects it.
        let above_tip = decode_compact_block_range_over(
            BlockHeightRange::inclusive(BlockHeight::new(42), BlockHeight::new(43)),
            vec![
                Ok(compact_block_range_header()),
                Ok(compact_block_range_item(42)),
                Ok(compact_block_range_item(43)),
            ],
            None,
        )
        .await;

        assert!(is_malformed(&gap[0], "compact_block.height"));
        assert_eq!(overrun.len(), 3);
        assert!(is_malformed(&overrun[2], "compact_block.height"));
        assert_eq!(above_tip.len(), 2);
        assert!(matches!(above_tip[0], Ok(height) if height == BlockHeight::new(42)));
        assert!(matches!(
            &above_tip[1],
            Err(IndexerError::MalformedResponse { field: "compact_block.height", reason })
                if reason.contains("visible tip")
        ));
    }

    #[tokio::test]
    async fn compact_block_range_reports_a_transport_error_once() {
        let decoded = decode_compact_block_range(
            vec![
                Ok(compact_block_range_header()),
                Err(IndexerError::ServiceUnavailable {
                    reason: "connection reset".to_owned(),
                }),
            ],
            None,
        )
        .await;

        assert_eq!(
            decoded.len(),
            1,
            "a transport error is not followed by a completeness error"
        );
        assert!(
            matches!(
                decoded.first(),
                Some(Err(IndexerError::CompactRangeInterrupted { cause, .. }))
                    if matches!(**cause, IndexerError::ServiceUnavailable { .. })
            ),
            "a transport error after the header carries the range's cutoff: {decoded:?}"
        );
        if let Some(Err(error)) = decoded.first() {
            assert_eq!(error.retry_policy(), RetryPolicy::RefreshChainEpoch);
            assert!(error.compact_range_settled_tip().is_some());
        }
    }

    #[test]
    fn subtree_response_rejects_wrong_echo_and_noncontiguous_indices() {
        let range = SubtreeRootRange::new(
            ShieldedProtocol::Sapling,
            SubtreeRootIndex::new(4),
            std::num::NonZeroU32::new(2).unwrap_or(std::num::NonZeroU32::MIN),
        );
        let response = |protocol, start_index, indices: &[u32]| chain::SubtreeRootsResponse {
            chain_view: Some(synthetic_chain_view(EXPECTED_NETWORK)),
            shielded_protocol: protocol,
            start_index,
            subtree_roots: indices
                .iter()
                .map(|index| chain::SubtreeRoot {
                    subtree_index: *index,
                    root_hash: vec![0; 32],
                    completing_block_hash: "22".repeat(32),
                    completing_block_height: 40,
                })
                .collect(),
        };

        assert!(
            subtree_roots_from_response(
                EXPECTED_NETWORK,
                Some(synthetic_pin()),
                range,
                response(chain::ShieldedProtocol::Orchard as i32, 4, &[4]),
            )
            .is_err()
        );
        assert!(
            subtree_roots_from_response(
                EXPECTED_NETWORK,
                Some(synthetic_pin()),
                range,
                response(chain::ShieldedProtocol::Sapling as i32, 3, &[3]),
            )
            .is_err()
        );
        assert!(
            subtree_roots_from_response(
                EXPECTED_NETWORK,
                Some(synthetic_pin()),
                range,
                response(chain::ShieldedProtocol::Sapling as i32, 4, &[4, 6]),
            )
            .is_err()
        );
        assert!(matches!(
            subtree_roots_from_response(
                EXPECTED_NETWORK,
                Some(synthetic_pin()),
                range,
                response(chain::ShieldedProtocol::Sapling as i32, 4, &[4, 5]),
            ),
            Ok(roots) if roots.len() == 2
        ));
    }

    #[test]
    fn mempool_snapshot_rejects_mismatched_chain_view_network() {
        let outcome = mempool_snapshot_view_from_message(
            EXPECTED_NETWORK,
            mempool_snapshot_message(MISMATCHED_NETWORK, EXPECTED_NETWORK),
        );

        assert!(matches!(
            outcome,
            Err(IndexerError::NetworkMismatch {
                expected: EXPECTED_NETWORK,
                ref actual,
            }) if actual == encode_zinder_native_chain_name(MISMATCHED_NETWORK)
        ));
    }

    #[test]
    fn mempool_snapshot_rejects_mismatched_entry_network() {
        let mut message = mempool_snapshot_message(EXPECTED_NETWORK, MISMATCHED_NETWORK);
        message
            .entries
            .insert(0, synthetic_mempool_entry(EXPECTED_NETWORK));
        let outcome = mempool_snapshot_view_from_message(EXPECTED_NETWORK, message);

        assert!(matches!(
            outcome,
            Err(IndexerError::NetworkMismatch {
                expected: EXPECTED_NETWORK,
                ref actual,
            }) if actual == encode_zinder_native_chain_name(MISMATCHED_NETWORK)
        ));
    }

    #[test]
    fn mempool_snapshot_rejects_a_missing_source_tip() {
        let mut message = mempool_snapshot_message(EXPECTED_NETWORK, EXPECTED_NETWORK);
        message.source_tip = None;

        assert!(mempool_snapshot_view_from_message(EXPECTED_NETWORK, message).is_err());
    }

    #[test]
    fn mempool_snapshot_rejects_a_source_tip_that_differs_from_the_chain_view() {
        let mut message = mempool_snapshot_message(EXPECTED_NETWORK, EXPECTED_NETWORK);
        message.source_tip = Some(chain::BlockTip {
            height: 42,
            hash: "22".repeat(32),
        });

        assert!(mempool_snapshot_view_from_message(EXPECTED_NETWORK, message).is_err());
    }

    #[test]
    fn mempool_snapshot_accepts_matching_networks() {
        let outcome = mempool_snapshot_view_from_message(
            EXPECTED_NETWORK,
            mempool_snapshot_message(EXPECTED_NETWORK, EXPECTED_NETWORK),
        );

        assert!(matches!(
            outcome,
            Ok(snapshot)
                if snapshot.chain_epoch.network == EXPECTED_NETWORK
                    && snapshot.entries.len() == 1
                    && snapshot.entries[0].first_seen_chain_epoch().network == EXPECTED_NETWORK
        ));
    }

    #[test]
    fn mempool_added_event_rejects_mismatched_entry_network() {
        let outcome = mempool_event_envelope_from_message(
            EXPECTED_NETWORK,
            mempool_added_event_message(MISMATCHED_NETWORK),
        );

        assert!(matches!(
            outcome,
            Err(IndexerError::NetworkMismatch {
                expected: EXPECTED_NETWORK,
                ref actual,
            }) if actual == encode_zinder_native_chain_name(MISMATCHED_NETWORK)
        ));
    }

    #[test]
    fn mempool_added_event_accepts_matching_entry_network() {
        let outcome = mempool_event_envelope_from_message(
            EXPECTED_NETWORK,
            mempool_added_event_message(EXPECTED_NETWORK),
        );

        assert!(matches!(
            outcome,
            Ok(MempoolEventEnvelope {
                event: MempoolEvent::Added { entry },
                ..
            }) if entry.first_seen_chain_epoch().network == EXPECTED_NETWORK
        ));
    }

    fn decoded_mempool_event(
        sequence: u64,
        cursor: &[u8],
    ) -> Result<MempoolEventEnvelope, IndexerError> {
        mempool_event_envelope_from_message(
            EXPECTED_NETWORK,
            mempool_added_event_message_at(EXPECTED_NETWORK, sequence, cursor.to_vec()),
        )
    }

    fn validate_mempool_progression(
        progression: &mut EventStreamProgression,
        envelope: &MempoolEventEnvelope,
    ) -> Result<(), IndexerError> {
        progression.validate(envelope.event_sequence, envelope.cursor.as_bytes())
    }

    #[test]
    fn mempool_event_decoder_requires_a_cursor_and_a_positive_sequence() {
        let empty_cursor = mempool_event_envelope_from_message(
            EXPECTED_NETWORK,
            mempool_added_event_message_at(EXPECTED_NETWORK, 1, Vec::new()),
        );
        let zero_sequence = mempool_event_envelope_from_message(
            EXPECTED_NETWORK,
            mempool_added_event_message_at(EXPECTED_NETWORK, 0, vec![1]),
        );

        assert!(matches!(
            empty_cursor,
            Err(IndexerError::MalformedResponse {
                field: "mempool_event_envelope.cursor",
                ..
            })
        ));
        assert!(matches!(
            zero_sequence,
            Err(IndexerError::MalformedResponse {
                field: "mempool_event_envelope.event_sequence",
                ..
            })
        ));
    }

    #[test]
    fn mempool_event_stream_accepts_increasing_sequences_with_gaps() -> Result<(), IndexerError> {
        let mut progression = EventStreamProgression::new(MEMPOOL_EVENT_STREAM_LABELS);

        for (sequence, cursor) in [(1, [1]), (2, [2]), (7, [3])] {
            let envelope = decoded_mempool_event(sequence, &cursor)?;
            validate_mempool_progression(&mut progression, &envelope)?;
        }

        assert_eq!(progression.previous_sequence, Some(7));
        Ok(())
    }

    #[test]
    fn mempool_event_stream_rejects_repeated_and_decreasing_sequences() -> Result<(), IndexerError>
    {
        let mut progression = EventStreamProgression::new(MEMPOOL_EVENT_STREAM_LABELS);
        validate_mempool_progression(&mut progression, &decoded_mempool_event(5, &[1])?)?;

        for rejected_sequence in [5, 4] {
            let outcome = validate_mempool_progression(
                &mut progression,
                &decoded_mempool_event(rejected_sequence, &[9])?,
            );
            assert!(matches!(
                outcome,
                Err(IndexerError::MalformedResponse {
                    field: "mempool_event_envelope.event_sequence",
                    ..
                })
            ));
        }

        validate_mempool_progression(&mut progression, &decoded_mempool_event(6, &[9])?)?;
        Ok(())
    }

    #[test]
    fn mempool_event_stream_rejects_a_repeated_cursor_even_when_not_adjacent()
    -> Result<(), IndexerError> {
        let mut progression = EventStreamProgression::new(MEMPOOL_EVENT_STREAM_LABELS);
        validate_mempool_progression(&mut progression, &decoded_mempool_event(1, &[1])?)?;
        validate_mempool_progression(&mut progression, &decoded_mempool_event(2, &[2])?)?;

        let outcome =
            validate_mempool_progression(&mut progression, &decoded_mempool_event(3, &[1])?);

        assert!(matches!(
            outcome,
            Err(IndexerError::MalformedResponse {
                field: "mempool_event_envelope.cursor",
                ..
            })
        ));
        assert_eq!(progression.previous_sequence, Some(2));
        validate_mempool_progression(&mut progression, &decoded_mempool_event(3, &[3])?)?;
        Ok(())
    }

    #[test]
    fn mempool_event_stream_fails_closed_when_cursor_retention_is_exhausted()
    -> Result<(), IndexerError> {
        let mut count_limited = EventStreamProgression {
            cursor_count_limit: 1,
            ..EventStreamProgression::new(MEMPOOL_EVENT_STREAM_LABELS)
        };
        validate_mempool_progression(&mut count_limited, &decoded_mempool_event(1, &[1])?)?;
        let over_count =
            validate_mempool_progression(&mut count_limited, &decoded_mempool_event(2, &[2])?);

        let mut bytes_limited = EventStreamProgression {
            cursor_bytes_limit: 2,
            ..EventStreamProgression::new(MEMPOOL_EVENT_STREAM_LABELS)
        };
        validate_mempool_progression(&mut bytes_limited, &decoded_mempool_event(1, &[1, 1])?)?;
        let over_bytes =
            validate_mempool_progression(&mut bytes_limited, &decoded_mempool_event(2, &[2])?);

        for outcome in [over_count, over_bytes] {
            assert!(matches!(
                outcome,
                Err(IndexerError::MalformedResponse {
                    field: "mempool_event_envelope.cursor",
                    ref reason,
                }) if reason.contains("retention capacity is exhausted")
            ));
        }
        assert_eq!(count_limited.previous_sequence, Some(1));
        assert_eq!(count_limited.seen_cursors.len(), 1);
        assert_eq!(bytes_limited.retained_cursor_bytes, 2);
        Ok(())
    }

    #[tokio::test]
    async fn map_status_swaps_channel_on_poisoned_unavailable() {
        let index = build_index();
        let before = current_client_ptr(&index);

        let err = index.map_status(Status::new(Code::Unavailable, ""));

        let after = current_client_ptr(&index);
        assert!(
            matches!(
                &err,
                IndexerError::ServiceUnavailable { reason }
                    if reason.starts_with("missing zinder.dev ErrorInfo")
            ),
            "expected ServiceUnavailable with poisoned-transport reason, got {err:?}"
        );
        assert_ne!(
            before, after,
            "empty Code::Unavailable without zinder.dev ErrorInfo must swap the channel"
        );
    }

    #[tokio::test]
    async fn map_status_keeps_channel_on_invalid_argument() {
        let index = build_index();
        let before = current_client_ptr(&index);

        let _ = index.map_status(Status::new(Code::InvalidArgument, "bad cursor"));

        let after = current_client_ptr(&index);
        assert_eq!(
            before, after,
            "application-level errors with InvalidArgument must not rebuild the channel"
        );
    }

    #[tokio::test]
    async fn map_status_keeps_channel_on_typed_readiness_unavailable() {
        let index = build_index();
        let before = current_client_ptr(&index);
        let status = Status::with_error_details(
            Code::Unavailable,
            "service readiness is closed",
            tonic_types::ErrorDetails::with_error_info(
                ErrorReason::ServiceNotReady.as_str(),
                ZINDER_ERROR_DOMAIN,
                std::collections::HashMap::from([(
                    "readiness_cause".to_owned(),
                    "ingest_control_unavailable".to_owned(),
                )]),
            ),
        );

        let error = index.map_status(status);

        let after = current_client_ptr(&index);
        assert_eq!(
            before, after,
            "typed readiness failures must not be mistaken for poisoned transport"
        );
        assert!(matches!(
            error,
            IndexerError::RemoteFailure {
                reason: ErrorReason::ServiceNotReady,
                retry_policy: crate::RetryPolicy::RetryWithBackoff,
                ..
            }
        ));
    }

    fn rejected_response(kind: i32) -> chain::BroadcastTransactionResponse {
        chain::BroadcastTransactionResponse {
            outcome: Some(chain::broadcast_transaction_response::Outcome::Rejected(
                chain::BroadcastRejected {
                    error_code: Some(-25),
                    message: "rejected".to_owned(),
                    kind,
                },
            )),
        }
    }

    #[test]
    fn broadcast_rejection_reason_decodes_every_wire_value() -> Result<(), IndexerError> {
        use zinder_core::{BroadcastRejectionReason, TransactionBroadcastOutcome};

        let cases = [
            (
                chain::BroadcastRejectionReason::InvalidSignature as i32,
                BroadcastRejectionReason::InvalidSignature,
            ),
            (
                chain::BroadcastRejectionReason::BadExpiryHeight as i32,
                BroadcastRejectionReason::BadExpiryHeight,
            ),
            (
                chain::BroadcastRejectionReason::BadConsensusBranch as i32,
                BroadcastRejectionReason::BadConsensusBranch,
            ),
            (
                chain::BroadcastRejectionReason::MempoolFull as i32,
                BroadcastRejectionReason::MempoolFull,
            ),
            (
                chain::BroadcastRejectionReason::UnsupportedTransactionVersion as i32,
                BroadcastRejectionReason::UnsupportedTransactionVersion,
            ),
            (
                chain::BroadcastRejectionReason::ExceedsBlockActionLimit as i32,
                BroadcastRejectionReason::ExceedsBlockActionLimit,
            ),
            (
                chain::BroadcastRejectionReason::Unknown as i32,
                BroadcastRejectionReason::Unknown,
            ),
            (
                chain::BroadcastRejectionReason::Unspecified as i32,
                BroadcastRejectionReason::Unknown,
            ),
            (9_999, BroadcastRejectionReason::Unknown),
        ];

        for (wire_value, expected_kind) in cases {
            let outcome =
                transaction_broadcast_outcome_from_message(rejected_response(wire_value))?;

            assert!(
                matches!(
                    outcome,
                    TransactionBroadcastOutcome::Rejected(ref rejected)
                        if rejected.kind == expected_kind && rejected.message == "rejected"
                ),
                "wire value {wire_value} decoded to {outcome:?}, expected {expected_kind:?}"
            );
        }

        Ok(())
    }
}
