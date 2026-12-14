//! Typed `ExplorerQuery` reads over a remote endpoint.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::{ArcSwap, ArcSwapOption};
use futures_util::stream::try_unfold;
use tokio_stream::StreamExt as _;
use tonic::{
    Request,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint},
};
use tracing::warn;
use zinder_core::{ChainEpoch, ChainEpochId, ChainFreshness, Network};
use zinder_proto::MAX_EXPLORER_TRANSACTION_DETAIL_RESPONSE_BYTES;
use zinder_proto::capabilities::CAPABILITIES;
use zinder_proto::v1::explorer::{self, explorer_query_client::ExplorerQueryClient};
use zinder_proto::wire::{chain_coverage_from_message, decode_chain_freshness};

use super::{
    CONNECT_TIMEOUT, RemoteClientOptions, RemoteOpenOptions, build_endpoint,
    chain_epoch_from_message_with_network, connect_channel, ensure_network_name,
    ensure_supported_contract_revision, has_zinder_error_info, within_call_deadline,
};
use crate::proxy::Socks5Proxy;
use crate::retry::{MAX_READ_ATTEMPTS, ReadBackoff, ReadRetry};
use crate::{CapabilityDescriptor, DataCoverage, IndexStream, IndexerError, RetryPolicy, tls};

/// Full gRPC method name of an `ExplorerQuery` RPC.
macro_rules! rpc_method {
    ($rpc:ident) => {
        concat!("zinder.v1.explorer.ExplorerQuery.", stringify!($rpc))
    };
}

/// Generated `zinder.v1.explorer` messages that [`ExplorerIndex`] reads take
/// and return.
///
/// The module also holds the generated `ExplorerQuery` client, which is
/// low-level access without pinning, paging, or typed freshness.
pub mod explorer_messages {
    pub use zinder_proto::v1::explorer::*;
}

/// Typed reads from a remote `ExplorerQuery` endpoint.
///
/// Each read returns an [`ExplorerResponse`]: the generated response message
/// with its chain epoch and writer-attested [`ChainFreshness`] decoded. A
/// read the endpoint does not advertise fails before it is sent. Pin reads
/// to one chain epoch with [`ExplorerIndex::snapshot_at`], and follow
/// cursors with the `*_pages` streams.
///
/// The handle connects lazily and is cheap to clone; clones share the
/// connection and the cached server descriptor.
///
/// # Examples
///
/// ```no_run
/// use zinder_client::explorer_messages::{BlockDetailRequest, block_detail_request};
/// use zinder_client::{
///     BlockHeight, BlockHeightRange, ChainFreshnessState, DataClass, ExplorerIndex, IndexerError,
///     Network, RemoteOpenOptions,
/// };
///
/// # async fn read() -> Result<(), IndexerError> {
/// let explorer = ExplorerIndex::connect(RemoteOpenOptions {
///     endpoint: "https://explorer.example:9068".to_owned(),
///     network: Network::ZcashMainnet,
/// })?;
/// let block = explorer
///     .block_detail(BlockDetailRequest {
///         selector: Some(block_detail_request::Selector::BlockHeight(3_000_000)),
///         ..BlockDetailRequest::default()
///     })
///     .await?;
/// if block.freshness().state != ChainFreshnessState::Current {
///     // The writer is behind or silent: show the data as possibly stale.
/// }
/// // Fail closed unless the block's raw bytes are retained.
/// let height = BlockHeight::new(3_000_000);
/// block
///     .coverage()
///     .require(&[DataClass::FullBlocks], BlockHeightRange::inclusive(height, height))?;
///
/// // Read the block's transactions at the same chain epoch.
/// if let Some(chain_epoch) = block.chain_epoch() {
///     let snapshot = explorer.snapshot_at(*chain_epoch);
///     let transactions = snapshot
///         .block_transactions(BlockDetailRequest {
///             selector: Some(block_detail_request::Selector::BlockHeight(3_000_000)),
///             ..BlockDetailRequest::default()
///         })
///         .await?;
///     let _ = transactions.into_message();
/// }
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct ExplorerIndex {
    slot: Arc<ArcSwap<ExplorerChannelSlot>>,
    endpoint: Endpoint,
    proxy: Option<Socks5Proxy>,
    network: Network,
    retry_reads: bool,
    call_deadline: Duration,
    bearer_token: Option<MetadataValue<Ascii>>,
}

/// One connection and the descriptor its endpoint returned. Replacing the
/// connection replaces the descriptor with it, so a read is always gated by
/// what the connection serving it advertised.
struct ExplorerChannelSlot {
    channel: Channel,
    descriptor: ArcSwapOption<ExplorerServerInfo>,
}

impl ExplorerChannelSlot {
    fn new(channel: Channel) -> Self {
        Self {
            channel,
            descriptor: ArcSwapOption::empty(),
        }
    }

    fn client(&self) -> ExplorerQueryClient<Channel> {
        ExplorerQueryClient::new(self.channel.clone())
            .max_decoding_message_size(MAX_EXPLORER_TRANSACTION_DETAIL_RESPONSE_BYTES)
    }
}

/// Why one attempt at a read failed.
enum AttemptFailure {
    /// The endpoint answered with a status that a retry may clear.
    Status(tonic::Status),
    /// The client refuses the read, which a retry cannot change.
    Refused(IndexerError),
}

impl From<IndexerError> for AttemptFailure {
    fn from(error: IndexerError) -> Self {
        Self::Refused(error)
    }
}

/// An [`ExplorerIndex`] pinned to one chain epoch.
///
/// Every read sets `at_epoch_id` to the snapshot's epoch, and every response
/// must answer at that epoch. Once the endpoint no longer retains the epoch,
/// reads that resolve the pin through the deployment's `ChainIndex` fail with
/// [`IndexerError::ChainEpochPinUnavailable`]. Reads that resolve it in the
/// Explorer's own canonical store (`block_transactions`,
/// `block_production_series`, and `block_production_in_time_range`) fail
/// with [`IndexerError::RemoteFailure`] and
/// [`ErrorReason::ExplorerPreconditionUnsatisfied`](crate::ErrorReason::ExplorerPreconditionUnsatisfied),
/// which also covers an epoch that store has not caught up to yet. Take a
/// new snapshot to continue.
///
/// Explorer epoch ids number epochs within one canonical store. Pin to the
/// epoch of an earlier response from the same endpoint.
#[derive(Clone)]
pub struct ExplorerSnapshot {
    explorer: ExplorerIndex,
    chain_epoch: ChainEpoch,
}

/// One `ExplorerQuery` response with its chain state decoded.
///
/// The generated message stays intact in [`ExplorerResponse::message`],
/// including its `freshness` envelope with field-level unavailability.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExplorerResponse<M> {
    message: M,
    chain_epoch: Option<ChainEpoch>,
    freshness: ChainFreshness,
    coverage: DataCoverage,
}

/// Responses of a multi-response `ExplorerQuery` read, in server order: the
/// pages a `*_pages` stream follows by cursor, or the chunks of
/// [`ExplorerIndex::recent_transactions`].
pub type ExplorerPages<M> = IndexStream<ExplorerResponse<M>>;

/// `ExplorerQuery` endpoint identity and capabilities.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ExplorerServerInfo {
    /// Network served by the endpoint.
    pub network: Network,
    /// Stable service identifier, such as `zinder-explorer`.
    pub service_name: String,
    /// Service semantic version.
    pub service_version: String,
    /// Exact Explorer capability strings, including unknown additive values.
    pub capabilities: Vec<String>,
    /// Monotonic native contract revision.
    pub contract_revision: u32,
    /// Full source commit embedded by the release build.
    pub build_git_commit: String,
    /// Operator-supplied vendor label.
    pub vendor: String,
}

impl CapabilityDescriptor for ExplorerServerInfo {
    fn has(&self, capability: &str) -> bool {
        self.capabilities
            .iter()
            .any(|advertised| advertised == capability)
    }
}

impl ExplorerServerInfo {
    /// Returns true when the endpoint advertises a capability that serves
    /// `method`, the full gRPC method name.
    fn serves(&self, method: &str) -> bool {
        CAPABILITIES
            .iter()
            .any(|spec| spec.method == Some(method) && self.has(spec.string))
    }
}

impl<M> ExplorerResponse<M> {
    /// Returns the generated response message.
    #[must_use]
    pub const fn message(&self) -> &M {
        &self.message
    }

    /// Returns the generated response message, dropping the decoded state.
    #[must_use]
    pub fn into_message(self) -> M {
        self.message
    }

    /// Returns the chain epoch the response answers at, or `None` for a
    /// read that does not depend on one, such as reorg history.
    #[must_use]
    pub const fn chain_epoch(&self) -> Option<&ChainEpoch> {
        self.chain_epoch.as_ref()
    }

    /// Returns the writer-attested freshness of the response's chain state.
    ///
    /// Freshness is [`zinder_core::ChainFreshnessState::Unknown`] when the
    /// endpoint attested none, so a missing attestation never reads as
    /// current.
    #[must_use]
    pub const fn freshness(&self) -> &ChainFreshness {
        &self.freshness
    }

    /// Returns the data the response's chain epoch covers, as the endpoint
    /// stated it.
    ///
    /// Coverage is unknown when the response names no epoch, the endpoint
    /// stated none, or the statement contradicts the epoch. Unknown coverage
    /// fails every check, so missing metadata never reads as complete data.
    #[must_use]
    pub const fn coverage(&self) -> &DataCoverage {
        &self.coverage
    }
}

impl ExplorerIndex {
    /// Builds a handle pointed at an `ExplorerQuery` endpoint.
    ///
    /// The first read establishes the connection.
    ///
    /// # Errors
    ///
    /// Returns [`IndexerError::InvalidRequest`] for an invalid endpoint URI.
    pub fn connect(options: RemoteOpenOptions) -> Result<Self, IndexerError> {
        Self::connect_with_options(options, RemoteClientOptions::default())
    }

    /// Builds a lazy connection with explicit TLS, proxy, or read retry
    /// settings.
    ///
    /// # Errors
    ///
    /// Invalid settings fail here. Handshake and certificate verification
    /// failures surface when a read first uses the connection.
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
            slot: Arc::new(ArcSwap::from_pointee(ExplorerChannelSlot::new(channel))),
            endpoint,
            proxy,
            network: options.network,
            retry_reads: client_options.retry_reads,
            call_deadline,
            bearer_token: None,
        })
    }

    /// Sends `token` as `authorization: Bearer <token>` on every read, for
    /// an endpoint started with a shared bearer token.
    ///
    /// # Errors
    ///
    /// Returns [`IndexerError::InvalidRequest`] when the token is not
    /// visible ASCII.
    pub fn with_bearer_token(mut self, token: &str) -> Result<Self, IndexerError> {
        let mut header = MetadataValue::try_from(format!("Bearer {token}"))
            .map_err(|_| IndexerError::invalid_request("bearer token is not visible ASCII"))?;
        header.set_sensitive(true);
        self.bearer_token = Some(header);
        Ok(self)
    }

    /// Pins reads to `chain_epoch`.
    #[must_use]
    pub fn snapshot_at(&self, chain_epoch: ChainEpoch) -> ExplorerSnapshot {
        ExplorerSnapshot {
            explorer: self.clone(),
            chain_epoch,
        }
    }

    /// Reads the endpoint's identity and capabilities, and refreshes the
    /// descriptor that gates reads.
    ///
    /// # Errors
    ///
    /// Fails when the endpoint serves another network, speaks an older
    /// native contract revision than this client supports, does not answer
    /// within 10 seconds, or is unreachable.
    pub async fn server_info(&self) -> Result<ExplorerServerInfo, IndexerError> {
        let server_info = self
            .with_retries(|slot| async move { self.discover(&slot).await })
            .await?;
        Ok(ExplorerServerInfo::clone(&server_info))
    }

    /// Opens `ExplorerQuery.RecentTransactions`, a stream of recent
    /// transaction chunks.
    ///
    /// # Errors
    ///
    /// Fails before the stream opens when the endpoint does not advertise the
    /// read. Each chunk fails on its own when it is malformed or the stream
    /// breaks.
    pub async fn recent_transactions(
        &self,
        request: explorer::RecentTransactionsRequest,
    ) -> Result<ExplorerPages<explorer::RecentTransactionsChunk>, IndexerError> {
        let request = &request;
        let (slot, chunks) = self
            .with_retries(|slot| async move {
                self.require_method(&slot, rpc_method!(RecentTransactions))
                    .await?;
                let chunks = within_call_deadline(
                    self.call_deadline,
                    slot.client()
                        .recent_transactions(self.authorized(request.clone())),
                )
                .await
                .map_err(AttemptFailure::Status)?
                .into_inner();
                Ok((slot, chunks))
            })
            .await?;
        let explorer = self.clone();
        Ok(Box::pin(chunks.map(move |chunk| {
            let chunk = chunk.map_err(|status| {
                explorer.recover_channel(&slot, &status);
                IndexerError::from_status(status)
            })?;
            explorer_response(explorer.network, chunk, None)
        })))
    }

    async fn read<Req, Resp, Fut>(
        &self,
        method: &'static str,
        request: Req,
        expected: Option<ExpectedEpoch>,
        invoke: impl Fn(ExplorerQueryClient<Channel>, Request<Req>) -> Fut + Send + Sync,
    ) -> Result<ExplorerResponse<Resp>, IndexerError>
    where
        Req: Clone + Send + Sync,
        Resp: ExplorerEnvelope,
        Fut: Future<Output = Result<tonic::Response<Resp>, tonic::Status>> + Send,
    {
        let (request, invoke) = (&request, &invoke);
        let message = self
            .with_retries(|slot| async move {
                self.require_method(&slot, method).await?;
                within_call_deadline(
                    self.call_deadline,
                    invoke(slot.client(), self.authorized(request.clone())),
                )
                .await
                .map(tonic::Response::into_inner)
                .map_err(AttemptFailure::Status)
            })
            .await?;
        explorer_response(self.network, message, expected)
    }

    /// Runs `attempt` on the current connection, and again with backoff
    /// after a retryable status when retries are on. A connection whose
    /// transport failed is replaced first, so the next attempt checks the new
    /// connection's descriptor before it reads.
    async fn with_retries<T, Fut>(
        &self,
        attempt: impl Fn(Arc<ExplorerChannelSlot>) -> Fut,
    ) -> Result<T, IndexerError>
    where
        Fut: Future<Output = Result<T, AttemptFailure>>,
    {
        let mut backoff = ReadBackoff::new();
        let mut attempts = 1;
        loop {
            let slot = self.slot.load_full();
            let status = match attempt(Arc::clone(&slot)).await {
                Ok(output) => return Ok(output),
                Err(AttemptFailure::Refused(error)) => return Err(error),
                Err(AttemptFailure::Status(status)) => status,
            };
            self.recover_channel(&slot, &status);
            let error = IndexerError::from_status(status.clone());
            if !self.retry_reads
                || attempts >= MAX_READ_ATTEMPTS
                || error.retry_policy() != RetryPolicy::RetryWithBackoff
            {
                return Err(error);
            }
            let retry = ReadRetry::from_status(&status, has_zinder_error_info(&status));
            let Some(delay) = backoff.delay(retry, true) else {
                return Err(error);
            };
            tokio::time::sleep(delay).await;
            attempts += 1;
        }
    }

    /// Admits `method` on `slot`'s connection, refreshing its descriptor when
    /// the cached one does not advertise the read.
    async fn require_method(
        &self,
        slot: &ExplorerChannelSlot,
        method: &'static str,
    ) -> Result<(), AttemptFailure> {
        if slot
            .descriptor
            .load()
            .as_deref()
            .is_some_and(|descriptor| descriptor.serves(method))
        {
            return Ok(());
        }
        if self.discover(slot).await?.serves(method) {
            return Ok(());
        }
        Err(AttemptFailure::Refused(IndexerError::FailedPrecondition {
            reason: format!("remote explorer does not advertise a capability serving {method}"),
        }))
    }

    /// Reads and validates the descriptor `slot`'s endpoint returns, and
    /// caches it on that slot. A failed refresh drops the cached descriptor,
    /// so no read is admitted on an endpoint that could not be checked.
    async fn discover(
        &self,
        slot: &ExplorerChannelSlot,
    ) -> Result<Arc<ExplorerServerInfo>, AttemptFailure> {
        let discovered = self.read_server_info(slot).await;
        slot.descriptor
            .store(discovered.as_ref().ok().map(Arc::clone));
        discovered
    }

    async fn read_server_info(
        &self,
        slot: &ExplorerChannelSlot,
    ) -> Result<Arc<ExplorerServerInfo>, AttemptFailure> {
        let request = self.authorized(explorer::ServerInfoRequest::default());
        let Ok(response) =
            tokio::time::timeout(CONNECT_TIMEOUT, slot.client().server_info(request)).await
        else {
            return Err(AttemptFailure::Refused(IndexerError::ServiceUnavailable {
                reason: "explorer capability lookup timed out".to_owned(),
            }));
        };
        let response = response.map_err(AttemptFailure::Status)?.into_inner();
        Ok(Arc::new(explorer_server_info_from_message(
            self.network,
            response,
        )?))
    }

    fn authorized<Req>(&self, message: Req) -> Request<Req> {
        let mut request = Request::new(message);
        if let Some(token) = &self.bearer_token {
            request
                .metadata_mut()
                .insert("authorization", token.clone());
        }
        request
    }

    /// Replaces a connection whose transport failed without a Zinder error,
    /// together with its descriptor, so the next read re-checks the endpoint.
    fn recover_channel(&self, observed: &Arc<ExplorerChannelSlot>, status: &tonic::Status) {
        if !matches!(
            status.code(),
            tonic::Code::Unavailable | tonic::Code::Unknown
        ) || has_zinder_error_info(status)
        {
            return;
        }
        let fresh = Arc::new(ExplorerChannelSlot::new(connect_channel(
            &self.endpoint,
            self.proxy.as_ref(),
        )));
        let previous = self.slot.compare_and_swap(observed, fresh);
        if Arc::ptr_eq(&previous, observed) {
            warn!(
                target: "zinder_client",
                event = "remote_channel_rebuilt",
                "rebuilt remote explorer gRPC channel after poisoned-transport failure"
            );
        }
    }

    fn pages<Req, Resp, Fut, Invoke>(
        &self,
        method: &'static str,
        request: Req,
        snapshot: Option<ChainEpoch>,
        invoke: Invoke,
    ) -> ExplorerPages<Resp>
    where
        Req: PagedRequest + Clone + Send + Sync + 'static,
        Resp: ExplorerEnvelope + PagedResponse + Send + 'static,
        Invoke:
            Fn(ExplorerQueryClient<Channel>, Request<Req>) -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = Result<tonic::Response<Resp>, tonic::Status>> + Send + 'static,
    {
        let explorer = self.clone();
        let mut request = request;
        let expected = match (snapshot, request.epoch_pin()) {
            (Some(chain_epoch), pin) => {
                if let Some(pin) = pin {
                    *pin = Some(chain_epoch.id.value());
                }
                Some(ExpectedEpoch::epoch(chain_epoch))
            }
            (None, pin) => pin
                .and_then(|pin| *pin)
                .map(|id| ExpectedEpoch::id(ChainEpochId::new(id))),
        };
        Box::pin(try_unfold(Some((request, expected)), move |state| {
            let explorer = explorer.clone();
            let invoke = invoke.clone();
            async move {
                let Some((mut request, expected)) = state else {
                    return Ok(None);
                };
                let page = explorer
                    .read(method, request.clone(), expected, invoke)
                    .await?;
                let Some(cursor) = page.message.next_cursor()? else {
                    return Ok(Some((page, None)));
                };
                if cursor == request.cursor() {
                    return Err(IndexerError::malformed(
                        "next_cursor",
                        "the server returned the cursor it was sent",
                    ));
                }
                request.set_cursor(cursor);
                let expected = match (expected, request.epoch_pin()) {
                    // The page answered at the expected epoch, so naming its
                    // full epoch only tightens an id-only pin.
                    (Some(_), _) => page.chain_epoch.map(ExpectedEpoch::epoch),
                    (None, Some(pin)) => {
                        let chain_epoch = page.chain_epoch.ok_or_else(|| {
                            IndexerError::malformed(
                                "freshness.chain_view.chain_epoch",
                                "a pinnable page with a next cursor names no chain epoch",
                            )
                        })?;
                        *pin = Some(chain_epoch.id.value());
                        Some(ExpectedEpoch::epoch(chain_epoch))
                    }
                    (None, None) => None,
                };
                Ok(Some((page, Some((request, expected)))))
            }
        }))
    }
}

impl ExplorerSnapshot {
    /// Returns the chain epoch every read answers at.
    #[must_use]
    pub const fn chain_epoch(&self) -> &ChainEpoch {
        &self.chain_epoch
    }

    async fn read<Req, Resp, Fut>(
        &self,
        method: &'static str,
        mut request: Req,
        invoke: impl Fn(ExplorerQueryClient<Channel>, Request<Req>) -> Fut + Send + Sync,
    ) -> Result<ExplorerResponse<Resp>, IndexerError>
    where
        Req: PinnableRequest + Clone + Send + Sync,
        Resp: ExplorerEnvelope,
        Fut: Future<Output = Result<tonic::Response<Resp>, tonic::Status>> + Send,
    {
        request.pin_epoch_id(self.chain_epoch.id);
        self.explorer
            .read(
                method,
                request,
                Some(ExpectedEpoch::epoch(self.chain_epoch)),
                invoke,
            )
            .await
    }
}

/// The epoch a response must answer at.
#[derive(Clone, Copy)]
struct ExpectedEpoch {
    id: ChainEpochId,
    chain_epoch: Option<ChainEpoch>,
}

impl ExpectedEpoch {
    const fn id(id: ChainEpochId) -> Self {
        Self {
            id,
            chain_epoch: None,
        }
    }

    const fn epoch(chain_epoch: ChainEpoch) -> Self {
        Self {
            id: chain_epoch.id,
            chain_epoch: Some(chain_epoch),
        }
    }

    /// An epoch id names an epoch only within one canonical store, so a
    /// known epoch must also match by visible tip.
    fn admits(&self, actual: &ChainEpoch) -> bool {
        actual.id == self.id
            && self
                .chain_epoch
                .is_none_or(|expected| expected.pin().names(actual))
    }
}

/// A response message carrying the shared `ExplorerFreshness` envelope.
trait ExplorerEnvelope {
    fn envelope(&self) -> Option<&explorer::ExplorerFreshness>;
}

/// A request that takes an `at_epoch_id` pin.
trait PinnableRequest {
    fn pinned_epoch_id(&self) -> Option<ChainEpochId>;
    fn pin_epoch_id(&mut self, id: ChainEpochId);
}

/// A request that continues from an opaque cursor.
trait PagedRequest {
    fn cursor(&self) -> &[u8];
    fn set_cursor(&mut self, cursor: Vec<u8>);
    /// The request's `at_epoch_id`, for a read that takes a pin.
    fn epoch_pin(&mut self) -> Option<&mut Option<u64>>;
}

/// A response that names the cursor of the next page.
trait PagedResponse {
    fn next_cursor(&self) -> Result<Option<Vec<u8>>, IndexerError>;
}

fn explorer_response<M: ExplorerEnvelope>(
    network: Network,
    message: M,
    expected: Option<ExpectedEpoch>,
) -> Result<ExplorerResponse<M>, IndexerError> {
    let chain_view = message
        .envelope()
        .and_then(|envelope| envelope.chain_view.as_ref());
    let chain_epoch = chain_view
        .and_then(|chain_view| chain_view.chain_epoch.clone())
        .map(|chain_epoch| chain_epoch_from_message_with_network(network, chain_epoch))
        .transpose()?;
    if let Some(expected) = expected
        && !chain_epoch
            .as_ref()
            .is_some_and(|chain_epoch| expected.admits(chain_epoch))
    {
        return Err(IndexerError::malformed(
            "freshness.chain_view.chain_epoch",
            "response chain epoch differs from request pin",
        ));
    }
    let freshness = chain_view
        .and_then(|chain_view| chain_view.freshness.as_ref())
        .map(decode_chain_freshness)
        .transpose()
        .map_err(|error| {
            IndexerError::malformed("freshness.chain_view.freshness", error.to_string())
        })?
        .unwrap_or_else(ChainFreshness::unknown);
    let coverage = chain_epoch
        .as_ref()
        .map_or_else(DataCoverage::without_epoch, |chain_epoch| {
            chain_view
                .and_then(|chain_view| chain_view.coverage.as_ref())
                .and_then(|coverage| chain_coverage_from_message(coverage).ok())
                .map_or_else(
                    || DataCoverage::unknown(chain_epoch),
                    |coverage| DataCoverage::stated(chain_epoch, coverage),
                )
        });
    Ok(ExplorerResponse {
        message,
        chain_epoch,
        freshness,
        coverage,
    })
}

fn explorer_server_info_from_message(
    expected_network: Network,
    response: explorer::ServerInfoResponse,
) -> Result<ExplorerServerInfo, IndexerError> {
    let explorer_info = response
        .info
        .ok_or_else(|| IndexerError::malformed("info", "field is missing"))?;
    let common = explorer_info
        .common
        .ok_or_else(|| IndexerError::malformed("info.common", "field is missing"))?;
    ensure_network_name(expected_network, &common.network)?;
    ensure_supported_contract_revision(common.contract_revision)?;
    Ok(ExplorerServerInfo {
        network: expected_network,
        service_name: common.service_name,
        service_version: common.service_version,
        capabilities: common.capabilities,
        contract_revision: common.contract_revision,
        build_git_commit: common.build_git_commit,
        vendor: explorer_info.vendor,
    })
}

macro_rules! explorer_envelopes {
    ($($response:ident),* $(,)?) => {$(
        impl ExplorerEnvelope for explorer::$response {
            fn envelope(&self) -> Option<&explorer::ExplorerFreshness> {
                self.freshness.as_ref()
            }
        }
    )*};
}

explorer_envelopes!(
    TransactionDetailResponse,
    BlockSummariesInRangeResponse,
    BlockProductionSeriesResponse,
    BlockProductionInTimeRangeResponse,
    BlockActivityDistributionResponse,
    TransactionComponentSummaryResponse,
    TransparentAddressRankingResponse,
    BlockDetailResponse,
    BlockTransactionsResponse,
    SearchResponse,
    CommitmentRootSearchResponse,
    MempoolSummaryResponse,
    MempoolSnapshotResponse,
    MempoolActivityResponse,
    TransparentAddressActivityResponse,
    TransparentAddressDeltasResponse,
    FeeSummaryResponse,
    ConventionalFeeDistributionResponse,
    ValuePoolSummaryResponse,
    NetworkUpgradeStatusResponse,
    ValuePoolFlowHistoryResponse,
    ValuePoolFlowEventsInRangeResponse,
    ValuePoolFlowSummaryResponse,
    ValuePoolFlowAmountThresholdSummaryResponse,
    ValuePoolFlowRoundedAmountSummaryResponse,
    ChainReorgHistoryResponse,
    DisplacedBlockHistoryResponse,
    DisplacedBlockDetailResponse,
    RecentTransactionsChunk,
    TransactionHistoryResponse,
    OverviewSnapshotResponse,
    MigrationOverviewResponse,
    MigrationCohortsResponse,
    MigrationDenominationsResponse,
);

macro_rules! pinnable_requests {
    ($($request:ident),* $(,)?) => {$(
        impl PinnableRequest for explorer::$request {
            fn pinned_epoch_id(&self) -> Option<ChainEpochId> {
                self.at_epoch_id.map(ChainEpochId::new)
            }

            fn pin_epoch_id(&mut self, id: ChainEpochId) {
                self.at_epoch_id = Some(id.value());
            }
        }
    )*};
}

pinnable_requests!(
    TransactionDetailRequest,
    BlockSummariesInRangeRequest,
    BlockProductionSeriesRequest,
    BlockProductionInTimeRangeRequest,
    BlockDetailRequest,
    TransparentAddressActivityRequest,
    TransparentAddressDeltasRequest,
    MigrationCohortsRequest,
    MigrationDenominationsRequest,
);

/// The `at_epoch_id` field of a paged request, or `None` for a read that
/// takes no pin.
macro_rules! epoch_pin_field {
    (pinned, $request:expr) => {
        Some(&mut $request.at_epoch_id)
    };
    (unpinned, $request:expr) => {
        None
    };
}

/// Requests paged by `from_cursor`. A request with a starting offset names
/// it last: a cursor replaces the offset, which the server refuses alongside
/// one.
macro_rules! paged_by_from_cursor {
    ($($request:ident => $response:ident, $pin:ident $(, $offset:ident)?;)*) => {$(
        impl PagedRequest for explorer::$request {
            fn cursor(&self) -> &[u8] {
                &self.from_cursor
            }

            fn set_cursor(&mut self, cursor: Vec<u8>) {
                self.from_cursor = cursor;
                $(self.$offset = 0;)?
            }

            fn epoch_pin(&mut self) -> Option<&mut Option<u64>> {
                epoch_pin_field!($pin, self)
            }
        }

        impl PagedResponse for explorer::$response {
            fn next_cursor(&self) -> Result<Option<Vec<u8>>, IndexerError> {
                Ok((!self.next_cursor.is_empty()).then(|| self.next_cursor.clone()))
            }
        }
    )*};
}

paged_by_from_cursor! {
    BlockProductionInTimeRangeRequest => BlockProductionInTimeRangeResponse, pinned;
    MempoolSnapshotRequest => MempoolSnapshotResponse, unpinned;
    MempoolActivityRequest => MempoolActivityResponse, unpinned;
    TransparentAddressActivityRequest => TransparentAddressActivityResponse, pinned, offset;
    TransparentAddressDeltasRequest => TransparentAddressDeltasResponse, pinned;
    ChainReorgHistoryRequest => ChainReorgHistoryResponse, unpinned;
}

macro_rules! paged_by_has_more {
    ($($request:ident => $response:ident),* $(,)?) => {$(
        impl PagedRequest for explorer::$request {
            fn cursor(&self) -> &[u8] {
                &self.cursor
            }

            fn set_cursor(&mut self, cursor: Vec<u8>) {
                self.cursor = cursor;
            }

            fn epoch_pin(&mut self) -> Option<&mut Option<u64>> {
                None
            }
        }

        impl PagedResponse for explorer::$response {
            fn next_cursor(&self) -> Result<Option<Vec<u8>>, IndexerError> {
                if !self.has_more {
                    return Ok(None);
                }
                if self.next_cursor.is_empty() {
                    return Err(IndexerError::malformed(
                        "next_cursor",
                        "has_more is set without a next cursor",
                    ));
                }
                Ok(Some(self.next_cursor.clone()))
            }
        }
    )*};
}

paged_by_has_more!(
    ValuePoolFlowHistoryRequest => ValuePoolFlowHistoryResponse,
    DisplacedBlockHistoryRequest => DisplacedBlockHistoryResponse,
);

/// Single reads on [`ExplorerIndex`] that take no epoch pin.
macro_rules! explorer_reads {
    ($($method:ident => $rpc:ident($request:ident) -> $response:ident;)*) => {
        impl ExplorerIndex {$(
            #[doc = concat!("Reads `ExplorerQuery.", stringify!($rpc), "`.")]
            ///
            /// # Errors
            ///
            /// Fails before sending when the endpoint does not advertise the
            /// read, and when the response is malformed or names another
            /// network.
            pub async fn $method(
                &self,
                request: explorer::$request,
            ) -> Result<ExplorerResponse<explorer::$response>, IndexerError> {
                self.read(rpc_method!($rpc), request, None, |mut client, request| async move {
                    client.$method(request).await
                })
                .await
            }
        )*}
    };
}

explorer_reads! {
    block_activity_distribution => BlockActivityDistribution(BlockActivityDistributionRequest) -> BlockActivityDistributionResponse;
    transaction_component_summary => TransactionComponentSummary(TransactionComponentSummaryRequest) -> TransactionComponentSummaryResponse;
    transparent_address_ranking => TransparentAddressRanking(TransparentAddressRankingRequest) -> TransparentAddressRankingResponse;
    search => Search(SearchRequest) -> SearchResponse;
    commitment_root_search => CommitmentRootSearch(CommitmentRootSearchRequest) -> CommitmentRootSearchResponse;
    mempool_summary => MempoolSummary(MempoolSummaryRequest) -> MempoolSummaryResponse;
    mempool_snapshot => MempoolSnapshot(MempoolSnapshotRequest) -> MempoolSnapshotResponse;
    mempool_activity => MempoolActivity(MempoolActivityRequest) -> MempoolActivityResponse;
    fee_summary => FeeSummary(FeeSummaryRequest) -> FeeSummaryResponse;
    conventional_fee_distribution => ConventionalFeeDistribution(ConventionalFeeDistributionRequest) -> ConventionalFeeDistributionResponse;
    value_pool_summary => ValuePoolSummary(ValuePoolSummaryRequest) -> ValuePoolSummaryResponse;
    network_upgrade_status => NetworkUpgradeStatus(NetworkUpgradeStatusRequest) -> NetworkUpgradeStatusResponse;
    value_pool_flow_history => ValuePoolFlowHistory(ValuePoolFlowHistoryRequest) -> ValuePoolFlowHistoryResponse;
    value_pool_flow_events_in_range => ValuePoolFlowEventsInRange(ValuePoolFlowEventsInRangeRequest) -> ValuePoolFlowEventsInRangeResponse;
    value_pool_flow_summary => ValuePoolFlowSummary(ValuePoolFlowSummaryRequest) -> ValuePoolFlowSummaryResponse;
    value_pool_flow_amount_threshold_summary => ValuePoolFlowAmountThresholdSummary(ValuePoolFlowAmountThresholdSummaryRequest) -> ValuePoolFlowAmountThresholdSummaryResponse;
    value_pool_flow_rounded_amount_summary => ValuePoolFlowRoundedAmountSummary(ValuePoolFlowRoundedAmountSummaryRequest) -> ValuePoolFlowRoundedAmountSummaryResponse;
    chain_reorg_history => ChainReorgHistory(ChainReorgHistoryRequest) -> ChainReorgHistoryResponse;
    displaced_block_history => DisplacedBlockHistory(DisplacedBlockHistoryRequest) -> DisplacedBlockHistoryResponse;
    displaced_block_detail => DisplacedBlockDetail(DisplacedBlockDetailRequest) -> DisplacedBlockDetailResponse;
    transaction_history => TransactionHistory(TransactionHistoryRequest) -> TransactionHistoryResponse;
    overview_snapshot => OverviewSnapshot(OverviewSnapshotRequest) -> OverviewSnapshotResponse;
    migration_overview => MigrationOverview(MigrationOverviewRequest) -> MigrationOverviewResponse;
}

/// Reads that take an `at_epoch_id` pin, on both [`ExplorerIndex`] and
/// [`ExplorerSnapshot`].
macro_rules! pinnable_reads {
    ($($method:ident => $rpc:ident($request:ident) -> $response:ident;)*) => {
        impl ExplorerIndex {$(
            #[doc = concat!("Reads `ExplorerQuery.", stringify!($rpc), "`.")]
            ///
            /// A request that sets `at_epoch_id` must be answered at that
            /// epoch. Read through [`ExplorerIndex::snapshot_at`] to pin
            /// several reads together.
            ///
            /// # Errors
            ///
            /// Fails before sending when the endpoint does not advertise the
            /// read, and when the response is malformed, names another
            /// network, or answers at another epoch than the request pins.
            pub async fn $method(
                &self,
                request: explorer::$request,
            ) -> Result<ExplorerResponse<explorer::$response>, IndexerError> {
                let expected = request.pinned_epoch_id().map(ExpectedEpoch::id);
                self.read(rpc_method!($rpc), request, expected, |mut client, request| async move {
                    client.$method(request).await
                })
                .await
            }
        )*}

        impl ExplorerSnapshot {$(
            #[doc = concat!("Reads `ExplorerQuery.", stringify!($rpc), "` at the snapshot's epoch.")]
            ///
            /// The snapshot sets the request's `at_epoch_id`.
            ///
            /// # Errors
            ///
            /// Fails once the endpoint no longer retains the epoch, as
            /// [`ExplorerSnapshot`] describes. Fails before sending when the
            /// endpoint does not advertise the read, and when the response is
            /// malformed or answers at another epoch.
            pub async fn $method(
                &self,
                request: explorer::$request,
            ) -> Result<ExplorerResponse<explorer::$response>, IndexerError> {
                self.read(rpc_method!($rpc), request, |mut client, request| async move {
                    client.$method(request).await
                })
                .await
            }
        )*}
    };
}

pinnable_reads! {
    transaction_detail => TransactionDetail(TransactionDetailRequest) -> TransactionDetailResponse;
    block_summaries_in_range => BlockSummariesInRange(BlockSummariesInRangeRequest) -> BlockSummariesInRangeResponse;
    block_production_series => BlockProductionSeries(BlockProductionSeriesRequest) -> BlockProductionSeriesResponse;
    block_production_in_time_range => BlockProductionInTimeRange(BlockProductionInTimeRangeRequest) -> BlockProductionInTimeRangeResponse;
    block_detail => BlockDetail(BlockDetailRequest) -> BlockDetailResponse;
    block_transactions => BlockTransactions(BlockDetailRequest) -> BlockTransactionsResponse;
    transparent_address_activity => TransparentAddressActivity(TransparentAddressActivityRequest) -> TransparentAddressActivityResponse;
    transparent_address_deltas => TransparentAddressDeltas(TransparentAddressDeltasRequest) -> TransparentAddressDeltasResponse;
    migration_cohorts => MigrationCohorts(MigrationCohortsRequest) -> MigrationCohortsResponse;
    migration_denominations => MigrationDenominations(MigrationDenominationsRequest) -> MigrationDenominationsResponse;
}

/// Page streams for cursor-paged reads on [`ExplorerIndex`].
macro_rules! paged_reads {
    ($($pages:ident => $method:ident, $rpc:ident($request:ident) -> $response:ident;)*) => {
        impl ExplorerIndex {$(
            #[doc = concat!("Streams every page of `ExplorerQuery.", stringify!($rpc), "`, starting from the request's cursor.")]
            ///
            /// The stream follows each page's next cursor until the server
            /// reports the last page.
            ///
            /// # Errors
            ///
            /// Each page fails like a single read. The stream also fails
            /// when the server repeats a cursor.
            #[must_use]
            pub fn $pages(&self, request: explorer::$request) -> ExplorerPages<explorer::$response> {
                self.pages(rpc_method!($rpc), request, None, |mut client, request| async move {
                    client.$method(request).await
                })
            }
        )*}
    };
}

paged_reads! {
    block_production_in_time_range_pages => block_production_in_time_range, BlockProductionInTimeRange(BlockProductionInTimeRangeRequest) -> BlockProductionInTimeRangeResponse;
    mempool_snapshot_pages => mempool_snapshot, MempoolSnapshot(MempoolSnapshotRequest) -> MempoolSnapshotResponse;
    mempool_activity_pages => mempool_activity, MempoolActivity(MempoolActivityRequest) -> MempoolActivityResponse;
    transparent_address_activity_pages => transparent_address_activity, TransparentAddressActivity(TransparentAddressActivityRequest) -> TransparentAddressActivityResponse;
    transparent_address_deltas_pages => transparent_address_deltas, TransparentAddressDeltas(TransparentAddressDeltasRequest) -> TransparentAddressDeltasResponse;
    chain_reorg_history_pages => chain_reorg_history, ChainReorgHistory(ChainReorgHistoryRequest) -> ChainReorgHistoryResponse;
    value_pool_flow_history_pages => value_pool_flow_history, ValuePoolFlowHistory(ValuePoolFlowHistoryRequest) -> ValuePoolFlowHistoryResponse;
    displaced_block_history_pages => displaced_block_history, DisplacedBlockHistory(DisplacedBlockHistoryRequest) -> DisplacedBlockHistoryResponse;
}

/// Page streams for pinnable paged reads on [`ExplorerSnapshot`].
macro_rules! snapshot_paged_reads {
    ($($pages:ident => $method:ident, $rpc:ident($request:ident) -> $response:ident;)*) => {
        impl ExplorerSnapshot {$(
            #[doc = concat!("Streams every page of `ExplorerQuery.", stringify!($rpc), "` at the snapshot's epoch.")]
            ///
            /// # Errors
            ///
            /// Each page fails like a single snapshot read. The stream also
            /// fails when the server repeats a cursor.
            #[must_use]
            pub fn $pages(&self, request: explorer::$request) -> ExplorerPages<explorer::$response> {
                self.explorer.pages(
                    rpc_method!($rpc),
                    request,
                    Some(self.chain_epoch),
                    |mut client, request| async move { client.$method(request).await },
                )
            }
        )*}
    };
}

snapshot_paged_reads! {
    block_production_in_time_range_pages => block_production_in_time_range, BlockProductionInTimeRange(BlockProductionInTimeRangeRequest) -> BlockProductionInTimeRangeResponse;
    transparent_address_activity_pages => transparent_address_activity, TransparentAddressActivity(TransparentAddressActivityRequest) -> TransparentAddressActivityResponse;
    transparent_address_deltas_pages => transparent_address_deltas, TransparentAddressDeltas(TransparentAddressDeltasRequest) -> TransparentAddressDeltasResponse;
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use zinder_core::wire::encode_zinder_native_chain_name;
    use zinder_core::{
        BlockHash, BlockHeight, BlockHeightRange, BlockId, ChainCoverage, ChainFreshnessState,
        DataClass, UpstreamHeights,
    };
    use zinder_proto::v1::chain;
    use zinder_proto::wire::{chain_coverage_message, chain_freshness_message};

    use crate::CoverageError;

    use super::*;

    fn epoch_message(id: u64, visible_tip_byte: u8) -> chain::ChainEpoch {
        chain::ChainEpoch {
            chain_epoch_id: id,
            network_name: encode_zinder_native_chain_name(Network::ZcashRegtest).to_owned(),
            artifact_schema_version: 1,
            created_at_millis: 1_774_670_413_000,
            visible_tip: Some(chain::BlockTip {
                height: 42,
                hash: hex_byte(visible_tip_byte),
            }),
            settled_tip: Some(chain::BlockTip {
                height: 40,
                hash: hex_byte(0x22),
            }),
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        }
    }

    fn hex_byte(byte: u8) -> String {
        format!("{byte:02x}").repeat(32)
    }

    fn current_freshness() -> ChainFreshness {
        ChainFreshness::observed(
            ChainFreshnessState::Current,
            UNIX_EPOCH + Duration::from_secs(1_774_670_413),
            Duration::from_millis(250),
            Some(BlockId::new(
                BlockHeight::new(42),
                BlockHash::from_bytes([0x11; 32]),
            )),
            UpstreamHeights::default(),
        )
    }

    fn block_detail(
        chain_epoch: Option<chain::ChainEpoch>,
        freshness: Option<chain::ChainFreshness>,
    ) -> explorer::BlockDetailResponse {
        explorer::BlockDetailResponse {
            freshness: Some(explorer::ExplorerFreshness {
                chain_view: Some(chain::ChainView {
                    chain_epoch,
                    freshness,
                    ..chain::ChainView::default()
                }),
                ..explorer::ExplorerFreshness::default()
            }),
            ..explorer::BlockDetailResponse::default()
        }
    }

    fn with_coverage(
        mut response: explorer::BlockDetailResponse,
        coverage: &ChainCoverage,
    ) -> explorer::BlockDetailResponse {
        if let Some(chain_view) = response
            .freshness
            .as_mut()
            .and_then(|freshness| freshness.chain_view.as_mut())
        {
            chain_view.coverage = Some(chain_coverage_message(coverage));
        }
        response
    }

    fn at_height(height: u32) -> BlockHeightRange {
        BlockHeightRange::inclusive(BlockHeight::new(height), BlockHeight::new(height))
    }

    fn decoded_epoch(id: u64, visible_tip_byte: u8) -> Result<ChainEpoch, IndexerError> {
        chain_epoch_from_message_with_network(
            Network::ZcashRegtest,
            epoch_message(id, visible_tip_byte),
        )
    }

    #[test]
    fn response_decodes_its_epoch_and_writer_attestation() -> Result<(), IndexerError> {
        let freshness = current_freshness();
        let response = explorer_response(
            Network::ZcashRegtest,
            block_detail(
                Some(epoch_message(7, 0x11)),
                Some(chain_freshness_message(&freshness)),
            ),
            None,
        )?;

        assert_eq!(response.chain_epoch(), Some(&decoded_epoch(7, 0x11)?));
        assert_eq!(response.freshness(), &freshness);
        Ok(())
    }

    #[test]
    fn response_without_attestation_reads_as_unknown() -> Result<(), IndexerError> {
        let response = explorer_response(
            Network::ZcashRegtest,
            block_detail(Some(epoch_message(7, 0x11)), None),
            None,
        )?;
        assert_eq!(response.freshness(), &ChainFreshness::unknown());

        let without_view = explorer_response(
            Network::ZcashRegtest,
            explorer::BlockDetailResponse::default(),
            None,
        )?;
        assert_eq!(without_view.chain_epoch(), None);
        assert_eq!(without_view.freshness(), &ChainFreshness::unknown());
        Ok(())
    }

    #[test]
    fn response_coverage_holds_only_what_the_endpoint_stated() -> Result<(), IndexerError> {
        let full_blocks = ChainCoverage::new(BlockHeight::new(10), None)
            .with_class(DataClass::FullBlocks, BlockHeight::new(10));
        let stated = explorer_response(
            Network::ZcashRegtest,
            with_coverage(
                block_detail(Some(epoch_message(7, 0x11)), None),
                &full_blocks,
            ),
            None,
        )?;
        assert_eq!(stated.coverage().chain_coverage(), Some(full_blocks));
        let coverage = stated.coverage();
        assert!(
            coverage
                .require(&[DataClass::FullBlocks], at_height(10))
                .is_ok()
        );
        assert!(matches!(
            coverage.require(&[DataClass::FullBlocks], at_height(9)),
            Err(CoverageError::BelowFirstHeight { .. })
        ));
        assert!(matches!(
            coverage.require(&[DataClass::TreeStates], at_height(10)),
            Err(CoverageError::ClassNotServed { .. })
        ));

        // The epoch settles at height 40, so nothing above it can be sealed.
        let sealed_above_settled = ChainCoverage::new(
            BlockHeight::new(10),
            Some(BlockId::new(
                BlockHeight::new(41),
                BlockHash::from_bytes([0x33; 32]),
            )),
        );
        let unknown = [
            with_coverage(
                block_detail(Some(epoch_message(7, 0x11)), None),
                &sealed_above_settled,
            ),
            block_detail(Some(epoch_message(7, 0x11)), None),
            explorer::BlockDetailResponse::default(),
        ];
        for message in unknown {
            let response = explorer_response(Network::ZcashRegtest, message, None)?;
            assert!(matches!(
                response.coverage().require(&[], at_height(1)),
                Err(CoverageError::Unknown)
            ));
        }
        Ok(())
    }

    #[test]
    fn response_from_another_network_is_rejected() {
        let mut epoch = epoch_message(7, 0x11);
        epoch.network_name = encode_zinder_native_chain_name(Network::ZcashMainnet).to_owned();
        let error = explorer_response(Network::ZcashRegtest, block_detail(Some(epoch), None), None);
        assert!(matches!(error, Err(IndexerError::NetworkMismatch { .. })));
    }

    #[test]
    fn pinned_response_must_answer_at_the_pinned_epoch() -> Result<(), IndexerError> {
        let pinned = decoded_epoch(7, 0x11)?;
        for (id, tip, admitted) in [(7, 0x11, true), (8, 0x11, false), (7, 0x99, false)] {
            let response = explorer_response(
                Network::ZcashRegtest,
                block_detail(Some(epoch_message(id, tip)), None),
                Some(ExpectedEpoch::epoch(pinned)),
            );
            assert_eq!(response.is_ok(), admitted, "epoch {id} with tip {tip:#x}");
        }

        let missing = explorer_response(
            Network::ZcashRegtest,
            block_detail(None, None),
            Some(ExpectedEpoch::id(pinned.id)),
        );
        assert!(matches!(
            missing,
            Err(IndexerError::MalformedResponse {
                field: "freshness.chain_view.chain_epoch",
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn request_pin_by_id_admits_any_tip_at_that_id() -> Result<(), IndexerError> {
        let response = explorer_response(
            Network::ZcashRegtest,
            block_detail(Some(epoch_message(7, 0x99)), None),
            Some(ExpectedEpoch::id(ChainEpochId::new(7))),
        )?;
        assert_eq!(response.chain_epoch(), Some(&decoded_epoch(7, 0x99)?));
        Ok(())
    }

    #[test]
    fn malformed_attestation_is_rejected() {
        let malformed = chain::ChainFreshness {
            confirmed_block: Some(chain::BlockId {
                height: 42,
                block_hash: "not hex".to_owned(),
            }),
            ..chain::ChainFreshness::default()
        };
        let response = explorer_response(
            Network::ZcashRegtest,
            block_detail(Some(epoch_message(7, 0x11)), Some(malformed)),
            None,
        );
        assert!(matches!(
            response,
            Err(IndexerError::MalformedResponse {
                field: "freshness.chain_view.freshness",
                ..
            })
        ));
    }

    #[test]
    fn paged_responses_name_their_next_cursor() -> Result<(), IndexerError> {
        let last = explorer::ChainReorgHistoryResponse::default();
        assert_eq!(last.next_cursor()?, None);
        let more = explorer::ChainReorgHistoryResponse {
            next_cursor: vec![1, 2],
            ..explorer::ChainReorgHistoryResponse::default()
        };
        assert_eq!(more.next_cursor()?, Some(vec![1, 2]));

        let done = explorer::DisplacedBlockHistoryResponse {
            next_cursor: vec![3],
            has_more: false,
            ..explorer::DisplacedBlockHistoryResponse::default()
        };
        assert_eq!(done.next_cursor()?, None);
        let broken = explorer::DisplacedBlockHistoryResponse {
            has_more: true,
            ..explorer::DisplacedBlockHistoryResponse::default()
        };
        assert!(matches!(
            broken.next_cursor(),
            Err(IndexerError::MalformedResponse {
                field: "next_cursor",
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn descriptor_serves_a_method_through_any_of_its_capabilities() {
        let history = rpc_method!(TransactionHistory);
        assert!(
            descriptor(&[zinder_proto::capabilities::EXPLORER_TRANSACTION_HISTORY_V2])
                .serves(history)
        );
        assert!(
            descriptor(&[zinder_proto::capabilities::EXPLORER_TRANSACTION_HISTORY_V1])
                .serves(history)
        );
        assert!(
            !descriptor(&[zinder_proto::capabilities::EXPLORER_BLOCK_DETAIL_V1]).serves(history)
        );
        assert!(!descriptor(&[]).serves(rpc_method!(BlockDetail)));
    }

    #[test]
    fn a_cursor_replaces_a_starting_offset() {
        let mut request = explorer::TransparentAddressActivityRequest {
            offset: 50,
            ..explorer::TransparentAddressActivityRequest::default()
        };
        request.set_cursor(vec![7]);
        assert_eq!(request.from_cursor, vec![7]);
        assert_eq!(request.offset, 0);
    }

    #[tokio::test]
    async fn a_rebuilt_connection_drops_its_predecessors_descriptor() -> Result<(), IndexerError> {
        let explorer = ExplorerIndex::connect(RemoteOpenOptions {
            endpoint: "http://127.0.0.1:9".to_owned(),
            network: Network::ZcashRegtest,
        })?;
        let broken = explorer.slot.load_full();
        broken.descriptor.store(Some(Arc::new(descriptor(&[
            zinder_proto::capabilities::EXPLORER_BLOCK_DETAIL_V1,
        ]))));

        explorer.recover_channel(&broken, &tonic::Status::unavailable("connection reset"));
        let rebuilt = explorer.slot.load_full();
        assert!(!Arc::ptr_eq(&broken, &rebuilt));
        assert!(rebuilt.descriptor.load().is_none());

        // A late failure on the old connection leaves its replacement alone.
        explorer.recover_channel(&broken, &tonic::Status::unavailable("connection reset"));
        assert!(Arc::ptr_eq(&rebuilt, &explorer.slot.load_full()));
        // A status the endpoint answered with keeps the connection.
        explorer.recover_channel(&rebuilt, &tonic::Status::failed_precondition("refused"));
        assert!(Arc::ptr_eq(&rebuilt, &explorer.slot.load_full()));
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_refresh_drops_the_cached_descriptor() -> Result<(), IndexerError> {
        // Nothing listens on the discard port, so the refresh fails.
        let explorer = ExplorerIndex::connect(RemoteOpenOptions {
            endpoint: "http://127.0.0.1:9".to_owned(),
            network: Network::ZcashRegtest,
        })?;
        let slot = explorer.slot.load_full();
        slot.descriptor.store(Some(Arc::new(descriptor(&[
            zinder_proto::capabilities::EXPLORER_BLOCK_DETAIL_V1,
        ]))));

        assert!(explorer.discover(&slot).await.is_err());
        assert!(slot.descriptor.load().is_none());
        Ok(())
    }

    fn descriptor(capabilities: &[&str]) -> ExplorerServerInfo {
        ExplorerServerInfo {
            network: Network::ZcashRegtest,
            service_name: "zinder-explorer".to_owned(),
            service_version: "0.0.0".to_owned(),
            capabilities: capabilities.iter().map(|&name| name.to_owned()).collect(),
            contract_revision: zinder_proto::CONTRACT_REVISION,
            build_git_commit: String::new(),
            vendor: "Zinder".to_owned(),
        }
    }
}
