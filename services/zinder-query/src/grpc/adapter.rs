//! Native gRPC adapter that serves `ChainIndex` and `WalletIndex` from one
//! composed query.

use std::{
    num::NonZeroU32,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use tokio_stream::{self as stream, Stream, StreamExt as _, wrappers::ReceiverStream};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, Response, Status, codec::CompressionEncoding, service::Routes};
use tonic_types::ErrorDetails;
use zinder_core::wire::{
    decode_rpc_block_hash_hex, decode_rpc_transaction_id_hex, decode_zinder_native_chain_name,
};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockSelector, ChainCoverage, ChainEpoch, ChainEpochId,
    ChainEpochPin, CompactPool, MAX_TRANSPARENT_ADDRESSES_PER_BATCH, Network, RawTransactionBytes,
    ShieldedProtocol, SubtreeRootIndex, SubtreeRootRange, TransactionId, TransparentLockHash,
};
use zinder_proto::{
    capabilities, status_for_reason, status_with_reason,
    v1::{
        chain::{self, chain_index_server},
        ops::ErrorReason,
        wallet::{self, wallet_index_server},
    },
    wire::{
        CHAIN_EVENT_FAMILY_HEADER, TransactionAbsence, chain_coverage_message,
        chain_epoch_from_message, chain_epoch_pin_from_message, compact_block_message_for_pools,
        compact_block_nullifiers_message, compact_pool_from_message, outpoint_from_message,
        standard_fee_message,
    },
};
use zinder_runtime::{
    Readiness, RepeatedFieldGuard, ResponseCompression, WalletRpcMetricsLayer, WriterParkWatch,
};

use crate::record_proxy_outcome;
use zinder_store::{
    ChainEventStreamFamily, HeightOrder, StreamCursorTokenV1,
    chain_event_stream_family_from_request, event_stream_start_from_request,
};

use crate::{
    QueryError, TransparentAddressTxIdsInRangeRequest, TransparentAddressUnspentOutputs,
    WalletQueryApi,
};

use super::chain_events::{chain_event_stream, decode_address_filter};
use super::chain_view_freshness::{CarriesChainView, writer_freshness_message};
use super::compact_block_stream_limit::{
    CompactBlockStreamLimit, DEFAULT_MAX_CONCURRENT_COMPACT_BLOCK_STREAMS,
};
use super::encode::{
    WalletEndpointMetadata, address_lookup_to_lock_hash, build_block_header_response,
    build_block_id_response, build_broadcast_transaction_response,
    build_chain_events_resume_point_response, build_compact_block_response,
    build_data_coverage_policy_message, build_full_block_message, build_full_block_response,
    build_network_upgrade_activations_response, build_node_capabilities_descriptor,
    build_settled_tip_block_response, build_subtree_roots_response,
    build_transaction_status_response, build_transparent_address_tx_ids_chunk,
    build_transparent_address_tx_ids_header, build_transparent_outpoint_spend_status_response,
    build_transparent_unspent_output_message, build_transparent_unspent_outputs_header,
    build_tree_state_response, build_visible_tip_block_response, build_wallet_server_info,
    chain_view_message, compact_blocks_in_range_header, compact_blocks_in_range_item,
};
use super::follow_blocks::{
    DEFAULT_FOLLOW_IDLE_INTERVAL, FollowRequest, FollowStart, freshness_max_age, open_follow_blocks,
};
use super::request_limits::MAX_COMPACT_RANGE_POOLS;
use super::shutdown_stream::end_on_shutdown;
use super::status_from_query_error;
use super::writer_reads::WriterReads;

type WalletGrpcStream<Message> = Pin<Box<dyn Stream<Item = Result<Message, Status>> + Send>>;
type ChainEventsStream = WalletGrpcStream<chain::ChainEventEnvelope>;
type MempoolEventsStream = WalletGrpcStream<chain::MempoolEventEnvelope>;
type TransparentUnspentOutputsStream = WalletGrpcStream<wallet::TransparentUnspentOutputsChunk>;
type TransparentAddressTxIdsStream = WalletGrpcStream<wallet::TransparentAddressTxIdsChunk>;
type CompactBlocksInRangeStream = WalletGrpcStream<chain::CompactBlocksInRangeChunk>;
type FullBlocksInRangeStream = WalletGrpcStream<chain::FullBlocksInRangeChunk>;
type FollowBlocksStream = WalletGrpcStream<chain::FollowBlocksStep>;

const TRANSACTION_NOT_FOUND_IN_CHAIN: &str =
    "transaction is not in the canonical chain of the requested epoch";
const TRANSACTION_NOT_FOUND_IN_CHAIN_OR_MEMPOOL: &str =
    "transaction is not in the canonical chain or the live mempool";

/// Completes an unpinned transaction lookup whose canonical read missed at
/// `chain_epoch` with the live mempool's `mempool_answer`.
///
/// The answer is an absence only when the mempool view proves the miss at the
/// same epoch. A mempool view at a different epoch may have dropped the
/// transaction into a block this replica has not caught up to, so that case
/// fails with `CHAIN_EPOCH_MISSING` for the writer's epoch and the caller
/// retries. A writer that answers a miss without the typed absence keeps the
/// legacy ambiguous `ARTIFACT_UNAVAILABLE` shape, never an absence.
fn mempool_transaction_after_canonical_miss(
    mempool_answer: Result<chain::TransactionStatusResponse, Status>,
    chain_epoch: ChainEpoch,
) -> Result<chain::TransactionStatusResponse, Status> {
    let status = match mempool_answer {
        Ok(response) => return Ok(response),
        Err(status) => status,
    };
    match TransactionAbsence::from_status(&status) {
        Ok(Some(mempool_absence)) if mempool_absence.chain_epoch_id == chain_epoch.id => {
            Err(TransactionAbsence::at_epoch(chain_epoch, true)
                .into_status(TRANSACTION_NOT_FOUND_IN_CHAIN_OR_MEMPOOL))
        }
        Ok(Some(mempool_absence)) => Err(status_with_reason(
            ErrorReason::ChainEpochMissing,
            format!(
                "the live mempool answered at chain epoch {} but this replica read chain epoch {}; retry",
                mempool_absence.chain_epoch_id.value(),
                chain_epoch.id.value()
            ),
            ErrorDetails::with_resource_info(
                zinder_core::artifact_family::CHAIN_EPOCH,
                format!("chain_epoch:{}", mempool_absence.chain_epoch_id.value()),
                "zinder-query",
                "the writer's mempool epoch is not visible to this replica",
            ),
        )),
        Ok(None) if status.code() == Code::NotFound => Err(status_for_reason(
            ErrorReason::ArtifactUnavailable,
            "the live mempool answered without a typed absence; transaction absence cannot be proven",
        )),
        Ok(None) => Err(status),
        Err(metadata_error) => Err(status_for_reason(
            ErrorReason::ArtifactCorrupt,
            format!("the live mempool returned a malformed transaction absence: {metadata_error}"),
        )),
    }
}

/// Completes an unpinned transaction lookup whose canonical read missed on a
/// store whose history starts after a checkpoint, with the live mempool's
/// `mempool_answer`.
///
/// A pending transaction needs no proof of absence, so a mempool hit answers
/// the lookup as it would on a store with complete history. A mempool miss
/// leaves `history_floor` standing, because the transaction may be mined below
/// the floor. Any other mempool failure keeps its own status, so a caller that
/// retries a transient one can still learn that the transaction is pending.
fn mempool_transaction_below_history_floor(
    mempool_answer: Result<chain::TransactionStatusResponse, Status>,
    history_floor: Status,
) -> Result<chain::TransactionStatusResponse, Status> {
    match mempool_answer {
        Err(status) if status.code() == Code::NotFound => Err(history_floor),
        outcome => outcome,
    }
}

/// gRPC adapter that serves `ChainIndex` and `WalletIndex` over one
/// [`WalletQueryApi`] implementation.
///
/// The adapter owns no live-provider configuration or connection state. Its
/// query was fully composed before this protocol boundary was constructed.
/// Both services share the adapter, so a pin taken from either one names the
/// same served view.
#[derive(Clone, Debug)]
pub struct NativeIndexGrpcAdapter<QueryApi> {
    query_api: QueryApi,
    server_info: chain::IndexServerInfo,
    traffic_readiness: Option<Readiness>,
    shutdown: Option<CancellationToken>,
    compact_block_streams: CompactBlockStreamLimit,
    response_compression: ResponseCompression,
    follow_idle_interval: Duration,
}

/// The `ChainIndex` and `WalletIndex` servers built from one
/// [`NativeIndexGrpcAdapter`], for a listener that serves them side by side.
#[derive(Clone, Debug)]
pub struct NativeIndexServers<Adapter> {
    /// The `zinder.v1.chain.ChainIndex` server.
    pub chain: RepeatedFieldGuard<chain_index_server::ChainIndexServer<Adapter>>,
    /// The `zinder.v1.wallet.WalletIndex` server.
    pub wallet: RepeatedFieldGuard<wallet_index_server::WalletIndexServer<Adapter>>,
}

impl<Adapter> NativeIndexServers<Adapter>
where
    Adapter: chain_index_server::ChainIndex + wallet_index_server::WalletIndex,
{
    /// Routes both services, for a server that needs no per-service layers.
    #[must_use]
    pub fn into_routes(self) -> Routes {
        Routes::new(self.chain).add_service(self.wallet)
    }
}

impl<QueryApi: WalletQueryApi> NativeIndexGrpcAdapter<QueryApi> {
    /// Creates a gRPC adapter over a wallet query API with the deployment's
    /// `ServerCapabilities` descriptor.
    #[must_use]
    pub fn new(query_api: QueryApi, metadata: WalletEndpointMetadata) -> Self {
        let server_info = build_wallet_server_info(
            metadata,
            query_api.native_endpoint_capabilities(),
            query_api.upstream_node_capabilities().as_ref(),
        );
        Self {
            query_api,
            server_info,
            traffic_readiness: None,
            shutdown: None,
            compact_block_streams: CompactBlockStreamLimit::new(
                DEFAULT_MAX_CONCURRENT_COMPACT_BLOCK_STREAMS,
            ),
            response_compression: ResponseCompression::DISABLED,
            follow_idle_interval: DEFAULT_FOLLOW_IDLE_INTERVAL,
        }
    }

    /// Sends an `Idle` step on a quiet `FollowBlocks` stream every
    /// `idle_interval`, and reports the writer's attestation as `Unknown`
    /// on every chain view once it is older than two intervals.
    ///
    /// The default is ten seconds.
    #[must_use]
    pub const fn with_follow_idle_interval(mut self, idle_interval: Duration) -> Self {
        self.follow_idle_interval = idle_interval;
        self
    }

    /// Admits up to `max_streams` active compact-block and nullifier ranges
    /// and `FollowBlocks` streams that are reading or delivering blocks.
    /// Additional streams fail with `RESOURCE_EXHAUSTED`.
    ///
    /// The default is
    /// [`DEFAULT_MAX_CONCURRENT_COMPACT_BLOCK_STREAMS`](crate::DEFAULT_MAX_CONCURRENT_COMPACT_BLOCK_STREAMS).
    #[must_use]
    pub fn with_max_concurrent_compact_block_streams(mut self, max_streams: NonZeroU32) -> Self {
        self.compact_block_streams = CompactBlockStreamLimit::new(max_streams);
        self
    }

    /// Lets this adapter's server send `response_compression`'s encodings to
    /// clients that accept them.
    ///
    /// The default, [`ResponseCompression::DISABLED`], sends every response
    /// uncompressed. Compression costs server CPU on every response message.
    #[must_use]
    pub const fn with_response_compression(
        mut self,
        response_compression: ResponseCompression,
    ) -> Self {
        self.response_compression = response_compression;
        self
    }

    /// Shares the readiness behind the traffic gate with open event streams.
    ///
    /// The gate only rejects new requests. With this readiness, an open
    /// `ChainEvents` or `FollowBlocks` stream ends with the same typed
    /// `REORG_WINDOW_EXCEEDED` status once the canonical writer halts, instead
    /// of idling on a chain that no longer advances. Both keep following the
    /// last decodable chain through an upgrade hold. An open `MempoolEvents`
    /// stream ends with the same `REORG_WINDOW_EXCEEDED` status, and with the
    /// gate's `upgrade_not_decodable` refusal once the writer holds at an
    /// upgrade, because the mempool builds on a tip the held view no longer
    /// reaches.
    #[must_use]
    pub fn with_traffic_readiness(mut self, readiness: Readiness) -> Self {
        self.traffic_readiness = Some(readiness);
        self
    }

    /// Ends open server streams once `shutdown` is cancelled.
    ///
    /// Graceful server shutdown waits for every open call, and `ChainEvents`
    /// and `MempoolEvents` never end on their own. With this token, every
    /// server stream ends with `UNAVAILABLE` and readiness cause
    /// `shutting_down` when shutdown starts, so the server can drain.
    #[must_use]
    pub fn with_shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.shutdown = Some(shutdown);
        self
    }

    fn watch_writer_park(&self, method: &'static str) -> WriterParkWatch {
        WriterParkWatch::new(
            self.traffic_readiness.as_ref(),
            WalletRpcMetricsLayer::NativeIndex,
            method,
        )
    }

    fn server_stream<Message: Send + 'static>(
        &self,
        stream: WalletGrpcStream<Message>,
    ) -> Response<WalletGrpcStream<Message>> {
        Response::new(end_on_shutdown(stream, self.shutdown.as_ref()))
    }

    /// Refuses a `method` request whose answer depends on the chain tip
    /// while the canonical writer holds below a block it cannot decode.
    fn admit_chain_tip_answer(&self, method: &'static str) -> Result<(), Status> {
        self.traffic_readiness.as_ref().map_or(Ok(()), |readiness| {
            readiness.admit_chain_tip_answer(WalletRpcMetricsLayer::NativeIndex, method)
        })
    }

    /// Wraps this adapter in the generated `ChainIndex` and `WalletIndex`
    /// servers, behind the pre-decode bounds of
    /// [`CHAIN_INDEX_FIELD_LIMITS`](super::CHAIN_INDEX_FIELD_LIMITS) and
    /// [`WALLET_INDEX_FIELD_LIMITS`](super::WALLET_INDEX_FIELD_LIMITS).
    #[must_use]
    pub fn into_servers(self) -> NativeIndexServers<Self>
    where
        Self: chain_index_server::ChainIndex + wallet_index_server::WalletIndex,
    {
        let response_compression = self.response_compression;
        let adapter = Arc::new(self);
        let chain = response_compression.encodings().fold(
            chain_index_server::ChainIndexServer::from_arc(Arc::clone(&adapter))
                .accept_compressed(CompressionEncoding::Gzip)
                .accept_compressed(CompressionEncoding::Zstd)
                .max_decoding_message_size(zinder_runtime::MAX_DECODING_MESSAGE_BYTES),
            chain_index_server::ChainIndexServer::send_compressed,
        );
        let wallet = response_compression.encodings().fold(
            wallet_index_server::WalletIndexServer::from_arc(adapter)
                .accept_compressed(CompressionEncoding::Gzip)
                .accept_compressed(CompressionEncoding::Zstd)
                .max_decoding_message_size(zinder_runtime::MAX_DECODING_MESSAGE_BYTES),
            wallet_index_server::WalletIndexServer::send_compressed,
        );
        NativeIndexServers {
            chain: RepeatedFieldGuard::new(chain, super::CHAIN_INDEX_FIELD_LIMITS)
                .with_limit_status(super::request_limits::chain_limit_status)
                .with_request_compression(),
            wallet: RepeatedFieldGuard::new(wallet, super::WALLET_INDEX_FIELD_LIMITS)
                .with_request_compression(),
        }
    }

    /// Routes both native services, for a server that needs no per-service
    /// layers.
    #[must_use]
    pub fn into_routes(self) -> Routes
    where
        Self: chain_index_server::ChainIndex + wallet_index_server::WalletIndex,
    {
        self.into_servers().into_routes()
    }

    fn decode_address_batch(
        &self,
        addresses: Vec<wallet::AddressLookup>,
    ) -> Result<Vec<TransparentLockHash>, Status> {
        if !(1..=MAX_TRANSPARENT_ADDRESSES_PER_BATCH).contains(&addresses.len()) {
            return Err(Status::invalid_argument(format!(
                "addresses must contain between 1 and {MAX_TRANSPARENT_ADDRESSES_PER_BATCH} selectors",
            )));
        }
        let network = self.server_info_network()?;
        addresses
            .into_iter()
            .map(|address| {
                address_lookup_to_lock_hash(Some(address), network).map_err(query_status)
            })
            .collect()
    }

    async fn unspent_outputs_stream(
        &self,
        response: TransparentAddressUnspentOutputs,
    ) -> Response<TransparentUnspentOutputsStream>
    where
        QueryApi: WriterReads + Sync,
    {
        let header = Ok(self
            .stamped(build_transparent_unspent_outputs_header(
                self.coverage(&response.chain_epoch),
                response.chain_epoch,
            ))
            .await);
        let outputs = response.map(|output| {
            output
                .map(|output| build_transparent_unspent_output_message(&output))
                .map_err(query_status)
        });
        self.server_stream(Box::pin(stream::once(header).chain(outputs)))
    }

    /// Resolves a request's epoch pin to the local epoch id it names.
    ///
    /// `at_visible_tip` names an epoch on any reader and resolves to this
    /// reader's id for it. With `at_epoch_id` as well, both must name the
    /// same epoch.
    fn epoch_pin(
        &self,
        at_epoch_id: Option<u64>,
        at_visible_tip: Option<chain::BlockTip>,
    ) -> Result<Option<ChainEpochId>, Status> {
        let at_epoch_id = at_epoch_id.map(ChainEpochId::new);
        let Some(visible_tip) = at_visible_tip else {
            return Ok(at_epoch_id);
        };
        let pin = chain_epoch_pin_from_message(&visible_tip)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        self.resolve_visible_tip(pin, at_epoch_id).map(Some)
    }

    fn resolve_visible_tip(
        &self,
        pin: ChainEpochPin,
        at_epoch_id: Option<ChainEpochId>,
    ) -> Result<ChainEpochId, Status> {
        self.query_api
            .chain_epoch_id_for_pin(pin, at_epoch_id)
            .ok_or_else(|| query_status(QueryError::VisibleTipPinUnavailable { pin }))
    }

    fn require_endpoint_capability(&self, capability: &'static str) -> Result<(), Status> {
        if self
            .query_api
            .native_endpoint_capabilities()
            .contains(capability)
        {
            Ok(())
        } else {
            Err(query_status(QueryError::EndpointCapabilityUnavailable {
                capability,
            }))
        }
    }
}

#[tonic::async_trait]
impl<QueryApi> chain_index_server::ChainIndex for NativeIndexGrpcAdapter<QueryApi>
where
    QueryApi: Clone + WalletQueryApi + WriterReads + Send + Sync + 'static,
{
    type CompactNullifiersInRangeStream = WalletGrpcStream<chain::CompactNullifiersInRangeChunk>;
    type CompactBlocksInRangeStream = CompactBlocksInRangeStream;
    type FullBlocksInRangeStream = FullBlocksInRangeStream;
    type ChainEventsStream = ChainEventsStream;
    type FollowBlocksStream = FollowBlocksStream;
    type MempoolEventsStream = MempoolEventsStream;

    #[allow(
        clippy::significant_drop_tightening,
        reason = "The stream closure holds its admission slot until the client drops the stream."
    )]
    async fn compact_nullifiers_in_range(
        &self,
        request: Request<chain::CompactNullifiersInRangeRequest>,
    ) -> Result<Response<Self::CompactNullifiersInRangeStream>, Status> {
        use chain::compact_nullifiers_in_range_chunk::Body;

        self.require_endpoint_capability(capabilities::CHAIN_READ_COMPACT_NULLIFIER_RANGE_V1)?;
        let request = request.into_inner();
        let pools = decode_compact_pools(request.pool_types)?;
        if pools.contains(&CompactPool::Transparent) {
            return Err(Status::invalid_argument(
                "nullifier ranges accept shielded pools only",
            ));
        }
        let (range, order) = ordered_block_range(request.start_height, request.end_height);
        crate::validate_block_range(range, crate::DEFAULT_MAX_COMPACT_BLOCK_RANGE)
            .map_err(query_status)?;
        let slot = self
            .compact_block_streams
            .try_open()
            .map_err(query_status)?;
        let open = self.query_api.compact_nullifier_stream(
            range,
            order,
            pools,
            self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?,
        );
        let response = slot.clone().hold_during(open).await.map_err(query_status)?;
        let header = self
            .stamped(chain::CompactNullifiersInRangeChunk {
                body: Some(Body::Header(self.chain_view(response.chain_epoch))),
            })
            .await;
        let header = stream::once(Ok(header));
        let blocks = ReceiverStream::new(response.blocks).map(move |block| {
            let _stream_slot = &slot;
            block
                .map(|block| chain::CompactNullifiersInRangeChunk {
                    body: Some(Body::Block(compact_block_nullifiers_message(&block))),
                })
                .map_err(query_status)
        });
        Ok(self.server_stream(Box::pin(header.chain(blocks))))
    }

    async fn standard_fee(
        &self,
        _: Request<chain::StandardFeeRequest>,
    ) -> Result<Response<chain::StandardFeeResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_STANDARD_FEE_V1)?;
        let fee = self.query_api.standard_fee().await.map_err(query_status)?;
        Ok(Response::new(standard_fee_message(fee)))
    }

    async fn visible_tip_block(
        &self,
        request: Request<chain::VisibleTipBlockRequest>,
    ) -> Result<Response<chain::VisibleTipBlockResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_VISIBLE_TIP_BLOCK_V1)?;
        let request = request.into_inner();
        let at_epoch_id = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        if at_epoch_id.is_none() {
            self.admit_chain_tip_answer("VisibleTipBlock")?;
        }
        self.view_response(
            self.query_api
                .visible_tip_block(at_epoch_id)
                .await
                .map(|response| {
                    build_visible_tip_block_response(self.coverage(&response.chain_epoch), response)
                }),
        )
        .await
    }

    async fn settled_tip_block(
        &self,
        request: Request<chain::SettledTipBlockRequest>,
    ) -> Result<Response<chain::SettledTipBlockResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_SETTLED_TIP_BLOCK_V1)?;
        let request = request.into_inner();
        let at_epoch_id = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        self.view_response(
            self.query_api
                .settled_tip_block(at_epoch_id)
                .await
                .map(|response| {
                    build_settled_tip_block_response(self.coverage(&response.chain_epoch), response)
                }),
        )
        .await
    }

    async fn compact_block(
        &self,
        request: Request<chain::CompactBlockRequest>,
    ) -> Result<Response<chain::CompactBlockResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_COMPACT_BLOCK_AT_V2)?;
        let request = request.into_inner();
        let at_epoch_id = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        self.view_response(
            self.query_api
                .compact_block_at(BlockHeight::new(request.height), at_epoch_id)
                .await
                .map(|compact_block| {
                    build_compact_block_response(
                        self.coverage(&compact_block.chain_epoch),
                        &compact_block,
                    )
                }),
        )
        .await
    }

    async fn full_block(
        &self,
        request: Request<chain::FullBlockRequest>,
    ) -> Result<Response<chain::FullBlockResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_FULL_BLOCK_AT_V1)?;
        let request = request.into_inner();
        let at_epoch_id = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        self.view_response(
            self.query_api
                .full_block_at(BlockHeight::new(request.height), at_epoch_id)
                .await
                .map(|response| {
                    build_full_block_response(self.coverage(&response.chain_epoch), response)
                }),
        )
        .await
    }

    async fn block_id_by_selector(
        &self,
        request: Request<chain::BlockSelectorRequest>,
    ) -> Result<Response<chain::BlockIdResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_BLOCK_ID_BY_SELECTOR_V1)?;
        let request = request.into_inner();
        let selector = block_selector_from_request(request.selector)?;
        let at_epoch = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        self.view_response(
            self.query_api
                .block_id_by_selector(selector, at_epoch)
                .await
                .map(|response| {
                    build_block_id_response(self.coverage(&response.chain_epoch), response)
                }),
        )
        .await
    }

    async fn block_header_by_selector(
        &self,
        request: Request<chain::BlockSelectorRequest>,
    ) -> Result<Response<chain::BlockHeaderResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_BLOCK_HEADER_BY_SELECTOR_V1)?;
        let request = request.into_inner();
        let selector = block_selector_from_request(request.selector)?;
        let at_epoch = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        if request.include_consensus_header {
            self.require_endpoint_capability(capabilities::CHAIN_READ_CONSENSUS_HEADER_V1)?;
            self.view_response(
                self.query_api
                    .consensus_header_by_selector(selector, at_epoch)
                    .await
                    .map(|(header, bytes)| {
                        build_block_header_response(
                            self.coverage(&header.chain_epoch),
                            &header,
                            Some(bytes),
                        )
                    }),
            )
            .await
        } else {
            self.view_response(
                self.query_api
                    .block_header_by_selector(selector, at_epoch)
                    .await
                    .map(|header| {
                        build_block_header_response(
                            self.coverage(&header.chain_epoch),
                            &header,
                            None,
                        )
                    }),
            )
            .await
        }
    }

    async fn compact_block_witnesses(
        &self,
        request: Request<chain::CompactBlockWitnessesRequest>,
    ) -> Result<Response<chain::CompactBlockWitnessesResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_COMPACT_BLOCK_WITNESSES_V1)?;
        let request = request.into_inner();
        let range = BlockHeightRange::inclusive(
            BlockHeight::new(request.start_height),
            BlockHeight::new(request.end_height),
        );
        let invalid_start =
            || invalid_witness_field("start_height", "must be nonzero and at or after Heartwood");
        if !zinder_proto::valid_compact_witness_range(range) {
            return Err(if request.start_height == 0 {
                invalid_start()
            } else if request.end_height < request.start_height {
                invalid_witness_field("end_height", "must be at least start_height")
            } else {
                invalid_witness_field(
                    "end_height",
                    &format!(
                        "must limit the inclusive range to at most {} blocks",
                        zinder_proto::MAX_COMPACT_WITNESS_PAGE_BLOCKS
                    ),
                )
            });
        }
        let pin = request
            .at_visible_tip
            .as_ref()
            .and_then(|tip| chain_epoch_pin_from_message(tip).ok())
            .ok_or_else(|| {
                invalid_witness_field(
                    "at_visible_tip",
                    "must include a height and valid block hash",
                )
            })?;
        let epoch_id = self.resolve_visible_tip(pin, None)?;
        let (epoch, page) = self
            .query_api
            .compact_block_witnesses(range, epoch_id)
            .await
            .map_err(|error| {
                if matches!(error, QueryError::InvalidHistoryProofRequest) {
                    invalid_start()
                } else if matches!(error, QueryError::HistoryProofTooLarge) {
                    witness_page_too_large()
                } else {
                    query_status(error)
                }
            })?;
        let response = self
            .stamped(chain::CompactBlockWitnessesResponse {
                chain_view: Some(self.chain_view(epoch)),
                witnesses: page
                    .into_iter()
                    .map(zinder_proto::wire::encode_compact_witness)
                    .collect(),
            })
            .await;
        if prost::Message::encoded_len(&response) > zinder_proto::MAX_COMPACT_WITNESS_PAGE_BYTES {
            return Err(witness_page_too_large());
        }
        Ok(Response::new(response))
    }

    async fn history_proof(
        &self,
        request: Request<chain::HistoryProofRequest>,
    ) -> Result<Response<chain::HistoryProofResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_HISTORY_PROOF_V1)?;
        let request = request.into_inner();
        if request.leaf_heights.len() > zinder_proto::MAX_HISTORY_PROOF_LEAVES {
            return Err(query_status(QueryError::HistoryProofTooLarge));
        }
        let invalid = || query_status(QueryError::InvalidHistoryProofRequest);
        let anchor = request.anchor.ok_or_else(invalid)?;
        let anchor = zinder_core::BlockId::new(
            BlockHeight::new(anchor.height),
            decode_rpc_block_hash_hex(&anchor.block_hash).map_err(|_| invalid())?,
        );
        let heights = request
            .leaf_heights
            .into_iter()
            .map(BlockHeight::new)
            .collect();
        let at_epoch = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        let (epoch, proof) = self
            .query_api
            .history_proof(anchor, heights, at_epoch)
            .await
            .map_err(query_status)?;
        let response = self
            .stamped(chain::HistoryProofResponse {
                chain_view: Some(self.chain_view(epoch)),
                epochs: zinder_proto::wire::encode_history_proof(proof),
            })
            .await;
        if prost::Message::encoded_len(&response) > zinder_proto::MAX_HISTORY_PROOF_RESPONSE_BYTES {
            return Err(query_status(QueryError::HistoryProofTooLarge));
        }
        Ok(Response::new(response))
    }

    async fn transaction(
        &self,
        request: Request<chain::TransactionRequest>,
    ) -> Result<Response<chain::TransactionStatusResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_TRANSACTION_BY_ID_V3)?;
        let request = request.into_inner();
        let transaction_id = transaction_id_from_request(&request.transaction_id)?;
        let at_epoch_id = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        let canonical_lookup = if request.status_only {
            self.require_endpoint_capability(capabilities::CHAIN_READ_TRANSACTION_STATUS_V1)?;
            self.query_api
                .transaction_status(transaction_id, at_epoch_id)
                .await
        } else {
            self.query_api
                .transaction(transaction_id, at_epoch_id, None)
                .await
        };

        let chain_epoch = match canonical_lookup {
            Ok(status) => {
                let chain_epoch = status.chain_epoch;
                // `None` is a proven canonical absence at `chain_epoch`.
                if let Some(response) =
                    build_transaction_status_response(self.coverage(&chain_epoch), status)
                        .map_err(query_status)?
                {
                    return Ok(Response::new(self.stamped(response).await));
                }
                chain_epoch
            }
            Err(error @ QueryError::CanonicalHistoryUnavailable { .. })
                if at_epoch_id.is_none() =>
            {
                self.admit_chain_tip_answer("Transaction")?;
                let mut response = mempool_transaction_below_history_floor(
                    self.mempool_transaction(transaction_id).await,
                    query_status(error),
                )?;
                self.state_coverage(response.chain_view.as_mut());
                return Ok(Response::new(self.stamped(response).await));
            }
            Err(error) => return Err(query_status(error)),
        };
        if at_epoch_id.is_some() {
            // A pinned lookup is a canonical read; it never consults the
            // mempool, and its absence says so.
            return Err(TransactionAbsence::at_epoch(chain_epoch, false)
                .into_status(TRANSACTION_NOT_FOUND_IN_CHAIN));
        }

        // A transaction the store does not hold may be in the mempool or in
        // a block above the held one, so no answer is current.
        self.admit_chain_tip_answer("Transaction")?;
        let mut response = mempool_transaction_after_canonical_miss(
            self.mempool_transaction(transaction_id).await,
            chain_epoch,
        )?;
        self.state_coverage(response.chain_view.as_mut());
        Ok(Response::new(self.stamped(response).await))
    }

    #[allow(
        clippy::significant_drop_tightening,
        reason = "the item closure keeps the stream slot until the client drops the stream"
    )]
    async fn compact_blocks_in_range(
        &self,
        request: Request<chain::CompactBlocksInRangeRequest>,
    ) -> Result<Response<Self::CompactBlocksInRangeStream>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_COMPACT_BLOCK_RANGE_V2)?;
        let request = request.into_inner();
        let (block_range, order) = ordered_block_range(request.start_height, request.end_height);
        if order == HeightOrder::Descending || !request.pool_types.is_empty() {
            self.require_endpoint_capability(capabilities::CHAIN_READ_COMPACT_BLOCK_RANGE_V3)?;
        }
        let pools = decode_compact_pools(request.pool_types)?;
        let at_epoch = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        let wide = self
            .query_api
            .native_endpoint_capabilities()
            .contains(capabilities::CHAIN_READ_WIDE_COMPACT_BLOCK_RANGE_V1);
        // Only a valid range takes a slot. The query rejects any other range
        // before it reads, and records that rejection with its own error.
        // Endpoint order is already normalized, so every range is valid on an
        // endpoint that serves wide ranges.
        let stream_slot = if wide
            || crate::validate_block_range(block_range, crate::DEFAULT_MAX_COMPACT_BLOCK_RANGE)
                .is_ok()
        {
            Some(
                self.compact_block_streams
                    .try_open()
                    .map_err(query_status)?,
            )
        } else {
            None
        };

        // The query's blocking reads and the task issuing them take clones of
        // the slot, so a cancelled request or a dropped stream keeps it until
        // the read already on the blocking pool ends.
        let open = self
            .query_api
            .ordered_compact_block_stream(block_range, order, at_epoch);
        let compact_block_stream = match stream_slot.clone() {
            Some(slot) => slot.hold_during(open).await,
            None => open.await,
        }
        .map_err(query_status)?;
        let header = self
            .stamped(compact_blocks_in_range_header(
                self.coverage(&compact_block_stream.chain_epoch),
                compact_block_stream.chain_epoch,
            ))
            .await;
        let header = stream::once(Ok(header));
        // The item closure keeps the slot while the client holds the stream,
        // so blocks queued for it count against the limit.
        let items = ReceiverStream::new(compact_block_stream.blocks).map(move |block| {
            let _stream_slot = &stream_slot;
            block
                .map(|compact_block| {
                    if pools.is_empty() {
                        return compact_blocks_in_range_item(&compact_block);
                    }
                    chain::CompactBlocksInRangeChunk {
                        body: Some(chain::compact_blocks_in_range_chunk::Body::Item(
                            compact_block_message_for_pools(&compact_block, &pools),
                        )),
                    }
                })
                .map_err(query_status)
        });

        Ok(self.server_stream(Box::pin(header.chain(items))))
    }

    async fn full_blocks_in_range(
        &self,
        request: Request<chain::FullBlocksInRangeRequest>,
    ) -> Result<Response<Self::FullBlocksInRangeStream>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_FULL_BLOCK_RANGE_V1)?;
        let request = request.into_inner();
        let block_range = BlockHeightRange::inclusive(
            BlockHeight::new(request.start_height),
            BlockHeight::new(request.end_height),
        );
        let at_epoch = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;

        let full_block_stream = self
            .query_api
            .full_blocks_in_range(block_range, at_epoch)
            .await
            .map_err(query_status)?;
        let chain_view = self.chain_view(full_block_stream.chain_epoch);
        let freshness_source = self.query_api.clone();
        let max_age = freshness_max_age(self.follow_idle_interval);
        // Each chunk carries the attestation as of its send, so a long range
        // never repeats one that has since gone stale.
        let full_block_chunks = futures_util::StreamExt::then(
            ReceiverStream::new(full_block_stream.blocks),
            move |block| {
                let freshness_source = freshness_source.clone();
                let chain_view = chain_view.clone();
                async move {
                    let mut chunk = chain::FullBlocksInRangeChunk {
                        chain_view: Some(chain_view),
                        full_block: Some(build_full_block_message(block.map_err(query_status)?)),
                    };
                    chunk.stamp_freshness(
                        &writer_freshness_message(&freshness_source, max_age).await,
                    );
                    Ok(chunk)
                }
            },
        );

        Ok(self.server_stream(Box::pin(full_block_chunks)))
    }

    async fn tree_state_at_height(
        &self,
        request: Request<chain::TreeStateAtHeightRequest>,
    ) -> Result<Response<chain::TreeStateResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_TREE_STATE_AT_HEIGHT_V2)?;
        let request = request.into_inner();
        let at_epoch_id = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        self.view_response(
            self.query_api
                .tree_state_at(BlockHeight::new(request.height), at_epoch_id)
                .await
                .and_then(|tree_state| {
                    build_tree_state_response(self.coverage(&tree_state.chain_epoch), &tree_state)
                }),
        )
        .await
    }

    async fn latest_tree_state_checkpoint(
        &self,
        request: Request<chain::LatestTreeStateCheckpointRequest>,
    ) -> Result<Response<chain::TreeStateResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_LATEST_TREE_STATE_CHECKPOINT_V2)?;
        let request = request.into_inner();
        let at_epoch_id = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        if at_epoch_id.is_none() {
            self.admit_chain_tip_answer("LatestTreeStateCheckpoint")?;
        }
        self.view_response(
            self.query_api
                .latest_tree_state_checkpoint(at_epoch_id)
                .await
                .and_then(|tree_state| {
                    build_tree_state_response(self.coverage(&tree_state.chain_epoch), &tree_state)
                }),
        )
        .await
    }

    async fn subtree_roots(
        &self,
        request: Request<chain::SubtreeRootsRequest>,
    ) -> Result<Response<chain::SubtreeRootsResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_SUBTREE_ROOTS_IN_RANGE_V1)?;
        let request = request.into_inner();
        let protocol = shielded_protocol_from_request(request.shielded_protocol)?;
        if protocol == ShieldedProtocol::Ironwood {
            self.require_endpoint_capability(capabilities::CHAIN_READ_SUBTREE_ROOTS_IRONWOOD_V1)?;
        }
        let max_entries = NonZeroU32::new(request.max_entries)
            .ok_or_else(|| Status::invalid_argument("max_entries must be non-zero"))?;
        let subtree_root_range = SubtreeRootRange::new(
            protocol,
            SubtreeRootIndex::new(request.start_index),
            max_entries,
        );
        let at_epoch = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;

        self.view_response(
            self.query_api
                .subtree_roots(subtree_root_range, at_epoch)
                .await
                .and_then(|subtree_roots| {
                    build_subtree_roots_response(
                        self.coverage(&subtree_roots.chain_epoch),
                        &subtree_roots,
                    )
                }),
        )
        .await
    }

    async fn broadcast_transaction(
        &self,
        request: Request<chain::BroadcastTransactionRequest>,
    ) -> Result<Response<chain::BroadcastTransactionResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_BROADCAST_TRANSACTION_V1)?;
        let raw_transaction = RawTransactionBytes::new(request.into_inner().raw_transaction);

        unary_response(
            self.query_api
                .broadcast_transaction(raw_transaction)
                .await
                .and_then(build_broadcast_transaction_response),
        )
    }

    async fn chain_events(
        &self,
        request: Request<chain::ChainEventsRequest>,
    ) -> Result<Response<Self::ChainEventsStream>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_EVENTS_CHAIN_V1)?;
        let request = request.into_inner();
        self.open_chain_events(request.start, request.family, Vec::new())
            .await
    }

    async fn chain_events_resume_point(
        &self,
        request: Request<chain::ChainEventsResumePointRequest>,
    ) -> Result<Response<chain::ChainEventsResumePointResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_EVENTS_RESUME_POINT_V1)?;
        let family = chain_event_stream_family_from_request(request.into_inner().family)?;
        self.admit_chain_tip_answer("ChainEventsResumePoint")?;
        self.view_response(
            self.query_api
                .chain_events_resume_point(family)
                .await
                .map(|point| {
                    build_chain_events_resume_point_response(
                        self.coverage(&point.chain_epoch),
                        &point,
                    )
                }),
        )
        .await
    }

    async fn follow_blocks(
        &self,
        request: Request<chain::FollowBlocksRequest>,
    ) -> Result<Response<Self::FollowBlocksStream>, Status> {
        use chain::follow_blocks_request::Start;

        self.require_endpoint_capability(capabilities::CHAIN_FOLLOW_BLOCKS_V1)?;
        let request = request.into_inner();
        let start = match request.start {
            Some(Start::FromHeight(height)) => FollowStart::Height(BlockHeight::new(height)),
            Some(Start::Checkpoint(checkpoint)) => FollowStart::Checkpoint(checkpoint),
            None => return Err(Status::invalid_argument("start must be set")),
        };
        let started_at = Instant::now();
        let watch = self.watch_writer_park("FollowBlocks");
        let outcome = open_follow_blocks(
            self.query_api.clone(),
            FollowRequest {
                start,
                family: chain_event_stream_family_from_request(request.family)?,
                network: self.server_info_network()?,
                idle_interval: self.follow_idle_interval,
            },
            self.compact_block_streams.clone(),
        )
        .await
        .map(|steps| self.server_stream(watch.guard(Box::pin(steps))))
        .map_err(query_status);
        record_proxy_outcome("follow_blocks", started_at, &outcome);
        outcome
    }

    async fn mempool_snapshot(
        &self,
        request: Request<chain::MempoolSnapshotRequest>,
    ) -> Result<Response<chain::MempoolSnapshotResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_SNAPSHOT_MEMPOOL_V4)?;
        let started_at = Instant::now();
        let outcome = match self.query_api.mempool_snapshot(request.into_inner()).await {
            Ok(mut response) => {
                self.state_coverage(response.chain_view.as_mut());
                Ok(Response::new(self.stamped(response).await))
            }
            Err(status) => Err(status),
        };
        record_proxy_outcome("mempool_snapshot", started_at, &outcome);
        outcome
    }

    async fn mempool_events(
        &self,
        request: Request<chain::MempoolEventsRequest>,
    ) -> Result<Response<Self::MempoolEventsStream>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_EVENTS_MEMPOOL_V3)?;
        let started_at = Instant::now();
        let outcome: Result<Response<MempoolEventsStream>, Status> = async {
            let watch = self.watch_writer_park("MempoolEvents");
            let events = self.query_api.mempool_events(request.into_inner()).await?;
            Ok(self.server_stream(watch.guard(events)))
        }
        .await;
        record_proxy_outcome("mempool_events", started_at, &outcome);
        outcome
    }

    async fn chain_value_pools_at_tip(
        &self,
        request: Request<chain::ChainValuePoolsAtTipRequest>,
    ) -> Result<Response<chain::ChainValuePoolsAtTipResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1)?;
        let started_at = Instant::now();
        let outcome = match self
            .query_api
            .chain_value_pools_at_tip(request.into_inner())
            .await
        {
            Ok(mut response) => {
                self.state_coverage(response.chain_view.as_mut());
                Ok(Response::new(self.stamped(response).await))
            }
            Err(status) => Err(status),
        };
        record_proxy_outcome("chain_value_pools_at_tip", started_at, &outcome);
        outcome
    }

    async fn server_info(
        &self,
        _request: Request<chain::ServerInfoRequest>,
    ) -> Result<Response<chain::ServerInfoResponse>, Status> {
        let mut server_info = self.server_info.clone();
        // The served reader's window takes precedence over endpoint defaults.
        if let Some(reorg_window_blocks) = self.query_api.served_reorg_window_blocks() {
            server_info.reorg_window_blocks = reorg_window_blocks;
        }
        // The node endpoint is verified after startup, so its capabilities
        // are read per request, and so is transaction-byte support that
        // follows the node's archive standing.
        server_info.node = Some(build_node_capabilities_descriptor(
            self.query_api.upstream_node_capabilities().as_ref(),
        ));
        if let Some(common) = server_info.common.as_mut() {
            common.capabilities = self
                .query_api
                .native_endpoint_capabilities()
                .iter()
                .map(str::to_owned)
                .collect();
        }
        // A replacement store can change retention, so the policy is read
        // from the current serving data too.
        server_info.data_coverage = self
            .query_api
            .data_coverage_policy()
            .as_ref()
            .map(build_data_coverage_policy_message);
        Ok(Response::new(chain::ServerInfoResponse {
            info: Some(server_info),
        }))
    }

    async fn network_upgrade_activations(
        &self,
        request: Request<chain::NetworkUpgradeActivationsRequest>,
    ) -> Result<Response<chain::NetworkUpgradeActivationsResponse>, Status> {
        self.require_endpoint_capability(capabilities::CHAIN_READ_NETWORK_UPGRADE_ACTIVATIONS_V1)?;
        // The table alone names no epoch, so it is read without keeping the
        // serving pair readable for pins. Only a request for the view takes
        // the observing schedule read.
        if !request.into_inner().include_chain_view {
            let activations = self
                .query_api
                .network_upgrade_activations()
                .await
                .map_err(query_status)?;
            return Ok(Response::new(build_network_upgrade_activations_response(
                &activations,
                None,
            )));
        }
        let schedule = self
            .query_api
            .network_upgrade_schedule()
            .await
            .map_err(query_status)?;
        let mut response = build_network_upgrade_activations_response(
            &schedule.activations,
            Some(self.chain_view(schedule.chain_epoch)),
        );
        // The writer can admit a schedule revision without moving its tip, so
        // its attestation speaks for this table only when it was made with
        // the revision the serving pair holds.
        let freshness = self
            .query_api
            .writer_attestation()
            .await
            .for_network_upgrade_schedule(schedule.schedule_revision)
            .expire_after(freshness_max_age(self.follow_idle_interval));
        response.stamp_freshness(&zinder_proto::wire::chain_freshness_message(&freshness));
        Ok(Response::new(response))
    }
}

#[tonic::async_trait]
impl<QueryApi> wallet_index_server::WalletIndex for NativeIndexGrpcAdapter<QueryApi>
where
    QueryApi: Clone + WalletQueryApi + WriterReads + Send + Sync + 'static,
{
    type TransparentAddressChainEventsStream = ChainEventsStream;
    type TransparentAddressesUnspentOutputsStream = Self::TransparentAddressUnspentOutputsStream;
    type TransparentAddressUnspentOutputsStream = TransparentUnspentOutputsStream;
    type TransparentAddressTxIdsInRangeStream = TransparentAddressTxIdsStream;

    async fn transparent_address_balances(
        &self,
        request: Request<wallet::TransparentAddressBalancesRequest>,
    ) -> Result<Response<wallet::TransparentAddressBalancesResponse>, Status> {
        self.require_endpoint_capability(capabilities::WALLET_ADDRESS_TRANSPARENT_BALANCES_V2)?;
        let request = request.into_inner();
        let addresses = self.decode_address_batch(request.addresses)?;
        let balance = self
            .query_api
            .transparent_address_balance(
                addresses,
                self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?,
            )
            .await
            .map_err(query_status)?;
        let response = wallet::TransparentAddressBalancesResponse {
            chain_view: Some(self.chain_view(balance.chain_epoch)),
            confirmed_zat: balance.confirmed_zat,
            address_count: balance.address_count,
        };
        Ok(Response::new(self.stamped(response).await))
    }

    async fn transparent_addresses_unspent_outputs(
        &self,
        request: Request<wallet::TransparentAddressesUnspentOutputsRequest>,
    ) -> Result<Response<Self::TransparentAddressesUnspentOutputsStream>, Status> {
        self.require_endpoint_capability(
            capabilities::WALLET_ADDRESS_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V2,
        )?;
        let request = request.into_inner();
        let addresses = self.decode_address_batch(request.addresses)?;
        let response = self
            .query_api
            .transparent_addresses_unspent_outputs(
                addresses,
                BlockHeight::new(request.start_height),
                self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?,
            )
            .await
            .map_err(query_status)?;
        Ok(self.unspent_outputs_stream(response).await)
    }

    async fn transparent_address_unspent_outputs(
        &self,
        request: Request<wallet::TransparentAddressUnspentOutputsRequest>,
    ) -> Result<Response<Self::TransparentAddressUnspentOutputsStream>, Status> {
        self.require_endpoint_capability(
            capabilities::WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V2,
        )?;
        let request = request.into_inner();
        let at_epoch_id = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        let lock_hash = address_lookup_to_lock_hash(request.address, self.server_info_network()?)
            .map_err(query_status)?;
        let response = self
            .query_api
            .transparent_addresses_unspent_outputs(
                vec![lock_hash],
                BlockHeight::new(request.start_height),
                at_epoch_id,
            )
            .await
            .map_err(query_status)?;
        Ok(self.unspent_outputs_stream(response).await)
    }

    async fn transparent_address_tx_ids_in_range(
        &self,
        request: Request<wallet::TransparentAddressTxIdsInRangeRequest>,
    ) -> Result<Response<Self::TransparentAddressTxIdsInRangeStream>, Status> {
        self.require_endpoint_capability(capabilities::WALLET_ADDRESS_TRANSPARENT_HISTORY_V2)?;
        let request = request.into_inner();
        let typed_request = transparent_address_tx_ids_in_range_request_from_message(
            request,
            self.server_info_network()?,
        )?;
        let response = self
            .query_api
            .transparent_address_tx_ids_in_range(typed_request, None)
            .await
            .map_err(query_status)?;
        let header = Ok(self
            .stamped(build_transparent_address_tx_ids_header(
                self.coverage(&response.chain_epoch),
                response.chain_epoch,
            ))
            .await);
        let next_cursor_bytes = response
            .next_cursor
            .map_or_default(|cursor| cursor.as_bytes().to_vec());
        let last_index = response.artifacts.len().saturating_sub(1);
        let items = response
            .artifacts
            .into_iter()
            .enumerate()
            .map(move |(index, artifact)| {
                let cursor = if index == last_index {
                    next_cursor_bytes.clone()
                } else {
                    Vec::new()
                };
                Ok(build_transparent_address_tx_ids_chunk(&artifact, cursor))
            });
        let chunks = stream::once(header).chain(stream::iter(items));
        Ok(self.server_stream(Box::pin(chunks)))
    }

    async fn transparent_outpoint_spend_status(
        &self,
        request: Request<wallet::TransparentOutpointSpendStatusRequest>,
    ) -> Result<Response<wallet::TransparentOutpointSpendStatusResponse>, Status> {
        self.require_endpoint_capability(
            capabilities::WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V2,
        )?;
        let request = request.into_inner();
        let outpoints = request
            .outpoints
            .iter()
            .map(|outpoint| outpoint_from_message("outpoints.transaction_id", outpoint))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let at_epoch_id = self.epoch_pin(request.at_epoch_id, request.at_visible_tip)?;
        self.view_response(
            self.query_api
                .transparent_outpoint_spend_status(outpoints.clone(), at_epoch_id)
                .await
                .map(|response| {
                    build_transparent_outpoint_spend_status_response(
                        self.coverage(&response.chain_epoch),
                        &outpoints,
                        response,
                    )
                }),
        )
        .await
    }

    async fn transparent_address_chain_events(
        &self,
        request: Request<wallet::TransparentAddressChainEventsRequest>,
    ) -> Result<Response<Self::TransparentAddressChainEventsStream>, Status> {
        self.require_endpoint_capability(capabilities::WALLET_EVENTS_TRANSPARENT_ADDRESS_CHAIN_V1)?;
        let request = request.into_inner();
        let address_filter = decode_address_filter(request.addresses, self.server_info_network()?)
            .map_err(query_status)?;
        self.open_chain_events(request.start, request.family, address_filter)
            .await
    }
}

/// Maps a query error to its canonical gRPC status.
#[allow(
    clippy::needless_pass_by_value,
    reason = "Taking the error by value lets callers write `.map_err(query_status)`."
)]
fn query_status(error: QueryError) -> Status {
    status_from_query_error(&error)
}

fn invalid_witness_field(field: &str, requirement: &str) -> Status {
    status_with_reason(
        ErrorReason::InvalidHistoryProofRequest,
        format!("compact witness {field} {requirement}"),
        ErrorDetails::with_bad_request_violation(field, requirement),
    )
}

fn witness_page_too_large() -> Status {
    status_with_reason(
        ErrorReason::HistoryProofTooLarge,
        "compact witness page exceeds the byte limit",
        ErrorDetails::with_bad_request_violation(
            "end_height",
            "request a shorter range if possible. A single oversized witness cannot be served",
        ),
    )
}

/// Wraps an encoded query answer as a unary gRPC response.
fn unary_response<Message>(
    outcome: Result<Message, QueryError>,
) -> Result<Response<Message>, Status> {
    outcome.map(Response::new).map_err(query_status)
}

fn decode_compact_pools(pools: Vec<i32>) -> Result<Vec<CompactPool>, Status> {
    if pools.len() > MAX_COMPACT_RANGE_POOLS {
        return Err(Status::invalid_argument(
            "pool_types may contain at most four entries",
        ));
    }
    pools
        .into_iter()
        .map(|pool| {
            compact_pool_from_message(pool).ok_or_else(|| {
                Status::invalid_argument("pool_types contains an unknown or unspecified pool")
            })
        })
        .collect()
}

fn ordered_block_range(start: u32, end: u32) -> (BlockHeightRange, HeightOrder) {
    let (first, last, order) = if start > end {
        (end, start, HeightOrder::Descending)
    } else {
        (start, end, HeightOrder::Ascending)
    };
    (
        BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(last)),
        order,
    )
}

fn transparent_address_tx_ids_in_range_request_from_message(
    request: wallet::TransparentAddressTxIdsInRangeRequest,
    network: Network,
) -> Result<TransparentAddressTxIdsInRangeRequest, Status> {
    let lock_hash = address_lookup_to_lock_hash(request.address, network).map_err(query_status)?;
    let max_entries =
        max_entries_from_u32(request.max_entries, DEFAULT_MAX_TRANSPARENT_HISTORY_ENTRIES);
    let from_cursor = if request.from_cursor.is_empty() {
        None
    } else {
        Some(StreamCursorTokenV1::from_bytes(request.from_cursor))
    };

    Ok(TransparentAddressTxIdsInRangeRequest {
        lock_hash,
        start_height: BlockHeight::new(request.start_height),
        end_height: BlockHeight::new(request.end_height),
        max_entries,
        from_cursor,
    })
}

const DEFAULT_MAX_TRANSPARENT_HISTORY_ENTRIES: NonZeroU32 = NonZeroU32::MIN.saturating_add(999);

fn max_entries_from_u32(requested: u32, cap: NonZeroU32) -> NonZeroU32 {
    NonZeroU32::new(requested).map_or(cap, |max_entries| clamp_max_entries(max_entries, cap))
}

fn clamp_max_entries(requested: NonZeroU32, cap: NonZeroU32) -> NonZeroU32 {
    if requested > cap { cap } else { requested }
}

impl<QueryApi> NativeIndexGrpcAdapter<QueryApi>
where
    QueryApi: Clone + WalletQueryApi + Send + Sync + 'static,
{
    /// Opens a chain-event stream that delivers only the envelopes
    /// `address_filter` admits, or every envelope when it is empty.
    async fn open_chain_events(
        &self,
        start: Option<chain::EventStreamStart>,
        family: i32,
        address_filter: Vec<TransparentLockHash>,
    ) -> Result<Response<ChainEventsStream>, Status>
    where
        QueryApi: WriterReads,
    {
        let started_at = Instant::now();
        let (operation, method) = if address_filter.is_empty() {
            ("chain_events", "ChainEvents")
        } else {
            (
                "transparent_address_chain_events",
                "TransparentAddressChainEvents",
            )
        };
        let outcome: Result<Response<ChainEventsStream>, Status> = async {
            let start = event_stream_start_from_request(start)?;
            let requested_family = chain_event_stream_family_from_request(family)?;
            let watch = self.watch_writer_park(method);
            let resume = self
                .query_api
                .resolve_chain_events_start(start, requested_family)
                .await
                .map_err(query_status)?;
            let family = resume.family;
            let freshness_source = self.query_api.clone();
            let max_age = freshness_max_age(self.follow_idle_interval);
            let stream = futures_util::StreamExt::then(
                chain_event_stream(
                    self.query_api.clone(),
                    resume,
                    address_filter,
                    self.traffic_readiness.clone(),
                ),
                move |envelope| {
                    let freshness_source = freshness_source.clone();
                    async move {
                        let mut envelope = envelope?;
                        envelope.stamp_freshness(
                            &writer_freshness_message(&freshness_source, max_age).await,
                        );
                        Ok(envelope)
                    }
                },
            );
            let mut response = self.server_stream(watch.guard(Box::pin(stream)));
            if family == ChainEventStreamFamily::Settled {
                response.metadata_mut().insert(
                    CHAIN_EVENT_FAMILY_HEADER,
                    tonic::metadata::MetadataValue::from_static("settled"),
                );
            }
            Ok(response)
        }
        .await;
        record_proxy_outcome(operation, started_at, &outcome);
        outcome
    }
}

impl<QueryApi: WalletQueryApi> NativeIndexGrpcAdapter<QueryApi> {
    /// Returns the coverage a response at `chain_epoch` states.
    fn coverage(&self, chain_epoch: &ChainEpoch) -> Option<ChainCoverage> {
        self.query_api.chain_coverage_at(chain_epoch)
    }

    /// Builds the chain view of a response at `chain_epoch`, with its coverage.
    fn chain_view(&self, chain_epoch: ChainEpoch) -> chain::ChainView {
        chain_view_message(chain_epoch, self.coverage(&chain_epoch))
    }

    /// States this reader's coverage on a chain view the writer answered with.
    ///
    /// The writer holds no reader state, so its views carry no coverage. The
    /// view keeps none when its epoch is malformed or this reader cannot
    /// vouch for it.
    fn state_coverage(&self, chain_view: Option<&mut chain::ChainView>) {
        if let Some(chain_view) = chain_view {
            chain_view.coverage = chain_view
                .chain_epoch
                .clone()
                .and_then(|chain_epoch| chain_epoch_from_message(chain_epoch).ok())
                .and_then(|chain_epoch| self.coverage(&chain_epoch))
                .as_ref()
                .map(chain_coverage_message);
        }
    }
}

impl<QueryApi> NativeIndexGrpcAdapter<QueryApi> {
    /// Encodes the writer's attestation for a chain view served now.
    async fn chain_freshness(&self) -> chain::ChainFreshness
    where
        QueryApi: WriterReads + Sync,
    {
        writer_freshness_message(
            &self.query_api,
            freshness_max_age(self.follow_idle_interval),
        )
        .await
    }

    /// Stamps the writer's attestation on `message`'s chain view.
    async fn stamped<Message: CarriesChainView>(&self, mut message: Message) -> Message
    where
        QueryApi: WriterReads + Sync,
    {
        message.stamp_freshness(&self.chain_freshness().await);
        message
    }

    /// Wraps an encoded query answer that carries a chain view as a unary
    /// gRPC response, with the writer's attestation stamped on the view.
    async fn view_response<Message: CarriesChainView>(
        &self,
        outcome: Result<Message, QueryError>,
    ) -> Result<Response<Message>, Status>
    where
        QueryApi: WriterReads + Sync,
    {
        let message = outcome.map_err(query_status)?;
        Ok(Response::new(self.stamped(message).await))
    }
}

impl<QueryApi> NativeIndexGrpcAdapter<QueryApi> {
    fn server_info_network(&self) -> Result<Network, Status> {
        let network = self
            .server_info
            .common
            .as_ref()
            .map_or_default(|common| common.network.as_str());
        decode_zinder_native_chain_name(network)
            .ok()
            .ok_or_else(|| {
                Status::internal(format!(
                    "server network identifier {network} is not recognized"
                ))
            })
    }

    /// Looks `transaction_id` up in the composed query's live mempool.
    async fn mempool_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<chain::TransactionStatusResponse, Status>
    where
        QueryApi: WriterReads + Sync,
    {
        let started_at = Instant::now();
        let outcome = self
            .query_api
            .mempool_transaction(transaction_id)
            .await
            .map(Response::new);
        record_proxy_outcome("mempool_transaction", started_at, &outcome);
        outcome.map(Response::into_inner)
    }
}

fn transaction_id_from_request(transaction_id_rpc_hex: &str) -> Result<TransactionId, Status> {
    decode_rpc_transaction_id_hex(transaction_id_rpc_hex)
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

fn block_selector_from_request(
    selector: Option<chain::BlockSelector>,
) -> Result<BlockSelector, Status> {
    let inner = selector
        .and_then(|message| message.selector)
        .ok_or_else(|| Status::invalid_argument("block selector must be specified"))?;
    match inner {
        chain::block_selector::Selector::Height(height) => {
            Ok(BlockSelector::Height(BlockHeight::new(height)))
        }
        chain::block_selector::Selector::Hash(hash_rpc_hex) => {
            let block_hash = decode_rpc_block_hash_hex(&hash_rpc_hex)
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            Ok(BlockSelector::Hash(block_hash))
        }
    }
}

fn shielded_protocol_from_request(protocol: i32) -> Result<ShieldedProtocol, Status> {
    match chain::ShieldedProtocol::try_from(protocol) {
        Ok(chain::ShieldedProtocol::Sapling) => Ok(ShieldedProtocol::Sapling),
        Ok(chain::ShieldedProtocol::Orchard) => Ok(ShieldedProtocol::Orchard),
        Ok(chain::ShieldedProtocol::Ironwood) => Ok(ShieldedProtocol::Ironwood),
        Ok(chain::ShieldedProtocol::Unspecified) => Err(Status::invalid_argument(
            "shielded_protocol must be specified",
        )),
        Err(_) => Err(Status::invalid_argument("shielded_protocol is unknown")),
    }
}
