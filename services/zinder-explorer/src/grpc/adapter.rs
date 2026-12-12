//! `ExplorerQuery` gRPC adapter.
//!
//! Serves [`ExplorerQuery::ServerInfo`] (advertising [`EXPLORER_SERVER_INFO_V1`])
//! and the materialized-view-backed explorer surfaces. Handlers that need canonical
//! wallet-plane reads (transaction detail, block views, search, mempool
//! activity, value pools) compose them through a `WalletQuery` channel.
//!
//! The adapter holds a single cached `WalletQuery` channel and reuses it
//! across requests. The first requests that need the channel share one dial;
//! later requests just clone the cached [`AuthenticatedChannel`] (a `tonic`
//! `Channel` is internally pooled and clone-cheap) so the explorer never
//! opens one HTTP/2 connection per request.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status, codec::CompressionEncoding, service::interceptor::InterceptedService,
};
use zinder_core::{
    BlockHeight, Network, NetworkUpgradeActivations, wire::encode_zinder_native_chain_name,
};
use zinder_proto::MAX_EXPLORER_TRANSACTION_DETAIL_RESPONSE_BYTES;
use zinder_proto::capabilities::{
    CapabilitySurface, EXPLORER_BLOCK_PRODUCTION_TIME_RANGE_V1, EXPLORER_CHAIN_REORG_HISTORY_V1,
    EXPLORER_CONVENTIONAL_FEE_DISTRIBUTION_V1, EXPLORER_MIGRATION_OVERVIEW_V1,
    EXPLORER_SERVER_INFO_V1, EXPLORER_TRANSACTION_COMPONENT_SUMMARY_V2,
    EXPLORER_TRANSACTION_HISTORY_V1, EXPLORER_TRANSACTION_HISTORY_V2,
    EXPLORER_TRANSPARENT_ADDRESS_ACTIVITY_V3, EXPLORER_TRANSPARENT_ADDRESS_RANKING_V2,
    EXPLORER_VALUE_POOL_BALANCE_HISTORY_V1, EXPLORER_VALUE_POOL_FLOW_AMOUNT_THRESHOLD_SUMMARY_V1,
    EXPLORER_VALUE_POOL_FLOW_EVENTS_IN_RANGE_V1, EXPLORER_VALUE_POOL_FLOW_HISTORY_V1,
    EXPLORER_VALUE_POOL_FLOW_ROUNDED_AMOUNT_SUMMARY_V1, EXPLORER_VALUE_POOL_FLOW_SUMMARY_V1,
    ExplorerReadiness, capabilities_for_surface,
};
use zinder_proto::v1::{
    explorer::{
        BlockActivityDistributionRequest, BlockActivityDistributionResponse, BlockDetailRequest,
        BlockDetailResponse, BlockProductionInTimeRangeRequest, BlockProductionInTimeRangeResponse,
        BlockProductionSeriesRequest, BlockProductionSeriesResponse, BlockSummariesInRangeRequest,
        BlockSummariesInRangeResponse, BlockTransactionsResponse, ChainReorgHistoryRequest,
        ChainReorgHistoryResponse, CommitmentRootSearchRequest, CommitmentRootSearchResponse,
        ConventionalFeeDistributionRequest, ConventionalFeeDistributionResponse,
        DisplacedBlockDetailRequest, DisplacedBlockDetailResponse, DisplacedBlockHistoryRequest,
        DisplacedBlockHistoryResponse, ExplorerServerInfo, FeeSummaryRequest, FeeSummaryResponse,
        MempoolActivityRequest, MempoolActivityResponse, MempoolEventCountsRequest,
        MempoolEventCountsResponse, MempoolSnapshotRequest, MempoolSnapshotResponse,
        MempoolSummaryRequest, MempoolSummaryResponse, MigrationCohortsRequest,
        MigrationCohortsResponse, MigrationDenominationsRequest, MigrationDenominationsResponse,
        MigrationOverviewRequest, MigrationOverviewResponse, NetworkUpgradeStatusRequest,
        NetworkUpgradeStatusResponse, OverviewSnapshotRequest, OverviewSnapshotResponse,
        PaidFeeDistributionRequest, PaidFeeDistributionResponse, RecentTransactionsRequest,
        SearchRequest, SearchResponse, ServerInfoRequest, ServerInfoResponse,
        TransactionComponentSummaryRequest, TransactionComponentSummaryResponse,
        TransactionDetailRequest, TransactionDetailResponse, TransactionHistoryRequest,
        TransactionHistoryResponse, TransparentAddressActivityRequest,
        TransparentAddressActivityResponse, TransparentAddressDeltasRequest,
        TransparentAddressDeltasResponse, TransparentAddressRankingRequest,
        TransparentAddressRankingResponse, ValuePoolBalanceHistoryRequest,
        ValuePoolBalanceHistoryResponse, ValuePoolFlowAmountThresholdSummaryRequest,
        ValuePoolFlowAmountThresholdSummaryResponse, ValuePoolFlowEventsInRangeRequest,
        ValuePoolFlowEventsInRangeResponse, ValuePoolFlowHistoryRequest,
        ValuePoolFlowHistoryResponse, ValuePoolFlowRoundedAmountSummaryRequest,
        ValuePoolFlowRoundedAmountSummaryResponse, ValuePoolFlowSummaryRequest,
        ValuePoolFlowSummaryResponse, ValuePoolSummaryRequest, ValuePoolSummaryResponse,
        explorer_query_server::{ExplorerQuery, ExplorerQueryServer},
    },
    ops,
    wallet::{VisibleTipBlockRequest, wallet_query_client::WalletQueryClient},
};
use zinder_runtime::{
    AuthenticatedChannel, BearerToken, BearerTokenServerInterceptor, ComposedReadiness,
    LazyZinderGrpcChannel, RepeatedFieldGuard, ResponseCompression, RpcMetricNames, RpcOutcome,
    WALLET_UPGRADE_HOLD_POLL_INTERVAL, describe_rpc_metrics, follow_wallet_upgrade_hold,
    record_rpc_request,
};
use zinder_source::NodeSource;

/// Metric pair the `ExplorerQuery` adapter emits per request.
const EXPLORER_RPC_METRICS: RpcMetricNames = RpcMetricNames::for_service(
    "zinder_explorer_request_duration_seconds",
    "zinder_explorer_request_total",
);

use super::block_activity::query_block_activity_distribution;
use super::block_production::{
    BlockProductionContext, query_block_production_in_time_range, query_block_production_series,
};
use super::block_transactions::{BlockTransactionsContext, query_block_transactions};
use super::block_view::{query_block_detail, query_block_summaries_in_range};
use super::canonical_read::{ExplorerCanonicalSource, canonical_store_not_configured};
use super::chain_epoch::resolve_chain_epoch;
use super::chain_reorg_history::query_chain_reorg_history;
use super::commitment_root_search::{CommitmentRootSearchContext, query_commitment_root_search};
use super::conventional_fee_distribution::query_conventional_fee_distribution;
use super::displaced_blocks::{
    DisplacedBlocksContext, query_displaced_block_detail, query_displaced_block_history,
};
use super::error::ExplorerError;
use super::fee_summary::query_fee_summary;
use super::freshness::{
    UpstreamObservationCache, ViewAdmission, attach_upstream_observation, build_explorer_freshness,
    read_indexed_tip, read_materialized_view_status, set_view_status,
    spawn_upstream_observation_probe_task, view_admission, vouched_view_status,
    withhold_view_freshness,
};
use super::mempool::{query_mempool_activity, query_mempool_snapshot, query_mempool_summary};
use super::mempool_event_counts::query_mempool_event_counts;
use super::migration::{
    query_migration_cohorts, query_migration_denominations, query_migration_overview,
};
use super::network_upgrade_activations::NetworkUpgradeActivationsCache;
use super::network_upgrade_status::query_network_upgrade_status;
use super::overview_snapshot::query_overview_snapshot;
use super::recent_transactions::{RecentTransactionsStream, query_recent_transactions};
use super::search::query_search;
use super::transaction_component_summary::query_transaction_component_summary;
use super::transaction_detail::{
    TransactionDetailContext, query_transaction_detail, withhold_transaction_detail_view_parts,
};
use super::transaction_history::{
    TransactionHistoryContext, TransactionHistoryMaterializedViewReadApi,
    TransactionHistoryMaterializedViewReadError, TransactionHistoryMaterializedViewReader,
    TransactionHistoryMaterializedViewReadiness, transaction_history,
    transaction_history_epoch_resolves,
};
use super::transparent_address_activity::{
    TransparentAddressActivityContext, query_transparent_address_activity,
};
use super::transparent_address_deltas::query_transparent_address_deltas;
use super::transparent_address_ranking::query_transparent_address_ranking;
use super::value_pool_balance_history::query_value_pool_balance_history;
use super::value_pool_flow::{
    query_value_pool_flow_amount_threshold_summary, query_value_pool_flow_events_in_range,
    query_value_pool_flow_history, query_value_pool_flow_rounded_amount_summary,
    query_value_pool_flow_summary,
};
use super::value_pool_summary::query_value_pool_summary;
use super::wallet_capabilities::{WALLET_CAPABILITY_PROBE_TIMEOUT, WalletCapabilityDiscovery};
use zinder_materialized_views::MaterializedViewRead;
use zinder_materialized_views::{MaterializedViewReplayStopWatch, MaterializedViewStore};
use zinder_query::CanonicalReader;
use zinder_store::RocksDbCanonicalSecondary;

/// Settings the binary populates before constructing the adapter.
#[derive(Clone, Copy, Debug)]
pub struct ExplorerServerInfoSettings {
    /// Network the consumer mirrors.
    pub network: Network,
}

impl Default for ExplorerServerInfoSettings {
    fn default() -> Self {
        Self {
            network: Network::ZcashRegtest,
        }
    }
}

/// Server adapter implementing `ExplorerQuery` for `zinder-explorer`.
///
/// Construct with [`ExplorerQueryGrpcAdapter::new`] and chain
/// [`ExplorerQueryGrpcAdapter::with_wallet_query_endpoint`] to enable the
/// balance compute path. Without the endpoint the balance method returns
/// `UNAVAILABLE` and `ServerInfo` omits the corresponding capability.
#[derive(Clone)]
pub struct ExplorerQueryGrpcAdapter {
    settings: ExplorerServerInfoSettings,
    wallet_query_endpoint: Option<String>,
    wallet_query_bearer_token: Option<BearerToken>,
    bearer_token: Option<BearerToken>,
    canonical_store: Option<ExplorerCanonicalSource>,
    /// Each request pins its attachment without holding the lock across I/O.
    materialized_views: Arc<RwLock<ViewAvailability>>,
    network_upgrade_activations: NetworkUpgradeActivationsCache,
    wallet_channel: Option<LazyZinderGrpcChannel>,
    wallet_capabilities: WalletCapabilityDiscovery,
    prevout_resolution_online: bool,
    upstream_observation_cache: UpstreamObservationCache,
    response_compression: ResponseCompression,
}

#[derive(Default)]
enum ViewAvailability {
    #[default]
    Detached,
    RebuildRequired,
    Rebuilding,
    Attached(Arc<AttachedViews>),
}

/// The admitted view store and the reader built over it, attached together.
struct AttachedViews {
    store: MaterializedViewStore,
    transaction_history: Arc<dyn TransactionHistoryMaterializedViewReadApi>,
}

impl AttachedViews {
    fn new(store: MaterializedViewStore) -> Self {
        Self {
            transaction_history: Arc::new(TransactionHistoryMaterializedViewReader::new(
                store.clone(),
            )),
            store,
        }
    }
}

impl ExplorerQueryGrpcAdapter {
    /// Creates a new explorer-query adapter without a federated balance path.
    #[must_use]
    pub fn new(settings: ExplorerServerInfoSettings) -> Self {
        Self {
            settings,
            wallet_query_endpoint: None,
            wallet_query_bearer_token: None,
            bearer_token: None,
            canonical_store: None,
            materialized_views: Arc::default(),
            network_upgrade_activations: NetworkUpgradeActivationsCache::new(settings.network),
            wallet_channel: None,
            wallet_capabilities: WalletCapabilityDiscovery::default(),
            prevout_resolution_online: false,
            upstream_observation_cache: UpstreamObservationCache::empty(),
            response_compression: ResponseCompression::DISABLED,
        }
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

    /// Attaches an admitted canonical secondary store for canonical explorer reads.
    #[must_use]
    pub fn with_canonical_store(
        mut self,
        canonical_store: Arc<RwLock<RocksDbCanonicalSecondary>>,
    ) -> Self {
        self.canonical_store = Some(ExplorerCanonicalSource::from_rocksdb_secondary(
            canonical_store,
        ));
        self
    }

    /// Attaches an engine-neutral canonical reader for canonical explorer reads.
    #[must_use]
    pub fn with_canonical_reader(mut self, canonical_reader: Arc<dyn CanonicalReader>) -> Self {
        self.canonical_store = Some(ExplorerCanonicalSource::from_reader(canonical_reader));
        self
    }

    /// Attaches an engine-neutral canonical source for canonical explorer reads.
    #[must_use]
    pub fn with_canonical_source(mut self, canonical_source: ExplorerCanonicalSource) -> Self {
        self.canonical_store = Some(canonical_source);
        self
    }

    /// Wires the consumer-side materialized-view store so block-view RPCs can read the
    /// materialized `BlockSummary` records.
    #[must_use]
    pub fn with_materialized_view_store(mut self, store: MaterializedViewStore) -> Self {
        self.materialized_views = Arc::new(RwLock::new(ViewAvailability::Attached(Arc::new(
            AttachedViews::new(store),
        ))));
        self
    }

    /// Attaches the view store to an adapter that may already be serving.
    ///
    /// Every clone of the adapter, including the one inside a running server,
    /// sees the store from its next request. A response that spans the
    /// attachment is refused as retryably unavailable. Returns `false`, and
    /// keeps the attached store, when one is already attached.
    #[must_use]
    pub fn attach_materialized_view_store(&self, store: MaterializedViewStore) -> bool {
        let mut slot = self.materialized_views.write();
        if matches!(*slot, ViewAvailability::Attached(_)) {
            return false;
        }
        *slot = ViewAvailability::Attached(Arc::new(AttachedViews::new(store)));
        true
    }

    pub(crate) fn detach_retired_views(&self) {
        let retired = std::mem::take(&mut *self.materialized_views.write());
        drop(retired);
    }

    pub(crate) fn report_view_rebuild(&self, pending: bool) {
        *self.materialized_views.write() = if pending {
            ViewAvailability::Rebuilding
        } else {
            ViewAvailability::RebuildRequired
        };
    }

    pub(crate) fn detached_view_refusal(
        &self,
        consumer: &'static str,
    ) -> Option<zinder_materialized_views::MaterializedViewStoreError> {
        use zinder_materialized_views::MaterializedViewStoreError;
        match &*self.materialized_views.read() {
            ViewAvailability::Rebuilding => Some(MaterializedViewStoreError::ConsumerRebuilding {
                consumer,
                applied_height: None,
                target_height: None,
            }),
            ViewAvailability::RebuildRequired => Some(MaterializedViewStoreError::Header(
                zinder_store::StoreAdmissionError::RebuildRequired,
            )),
            ViewAvailability::Detached | ViewAvailability::Attached(_) => None,
        }
    }

    fn attachment(&self) -> Option<Arc<AttachedViews>> {
        if let ViewAvailability::Attached(views) = &*self.materialized_views.read() {
            Some(Arc::clone(views))
        } else {
            None
        }
    }

    /// Returns whether a view store is attached.
    #[must_use]
    pub fn has_materialized_view_store(&self) -> bool {
        self.attachment().is_some()
    }

    /// Configures the `WalletQuery` endpoint the balance handler reads from.
    ///
    /// The same endpoint serves canonical transparent outputs and the live
    /// mempool point lookups composed into the balance response.
    #[must_use]
    pub fn with_wallet_query_endpoint(mut self, endpoint: String) -> Self {
        self.wallet_query_endpoint = Some(endpoint);
        self.reset_wallet_channel();
        self
    }

    /// Attaches a shared-secret bearer token to outbound `WalletQuery` calls.
    #[must_use]
    pub fn with_wallet_query_bearer_token(mut self, bearer_token: BearerToken) -> Self {
        self.wallet_query_bearer_token = Some(bearer_token);
        self.reset_wallet_channel();
        self
    }

    fn reset_wallet_channel(&mut self) {
        self.wallet_capabilities = WalletCapabilityDiscovery::default();
        self.wallet_channel = self.wallet_query_endpoint.clone().map(|endpoint| {
            LazyZinderGrpcChannel::new(endpoint, self.wallet_query_bearer_token.clone())
        });
    }

    /// Wires a shared-secret bearer token into the explorer-query adapter.
    ///
    /// When set, every gRPC request must carry an `authorization: Bearer
    /// <token>` metadata header that matches `bearer_token`. When unset,
    /// localhost-only deployments stay open by default.
    #[must_use]
    pub fn with_bearer_token(mut self, bearer_token: BearerToken) -> Self {
        self.bearer_token = Some(bearer_token);
        self
    }

    /// Marks transparent-output resolution as online so the adapter
    /// advertises the per-tx paid-fee capability.
    ///
    /// The binary sets this flag once it opens a materialized-view store with the bundled
    /// `TransactionFeesConsumer` column families. The flag is the single
    /// source of truth for whether paid-fee fields appear in
    /// `TransactionDetail` and `MempoolActivity` responses; downstream
    /// handlers branch on presence of materialized rows rather than re-reading
    /// this flag.
    #[must_use]
    pub const fn with_prevout_resolution_online(mut self, online: bool) -> Self {
        self.prevout_resolution_online = online;
        self
    }

    /// Spawns the background task that refreshes the cached
    /// [`zinder_source::UpstreamHealthSnapshot`] every `poll_interval`
    /// and seeds the shared cache the freshness builders read.
    ///
    /// Returns the spawned [`JoinHandle`]: the caller (binary entry point)
    /// awaits or drops it during shutdown. Without this call the cache
    /// stays empty and every `chain_view.upstream_tip` axis is `None`;
    /// that is the documented "probe has not fired yet" state per
    /// ADR-0019.
    #[must_use]
    pub fn spawn_upstream_observation_probe<Source>(
        &self,
        source: Arc<Source>,
        poll_interval: Duration,
        cancel: CancellationToken,
    ) -> JoinHandle<()>
    where
        Source: NodeSource + 'static,
    {
        spawn_upstream_observation_probe_task(
            source,
            self.upstream_observation_cache.clone(),
            poll_interval,
            cancel,
        )
    }

    /// Spawns the task that records on `readiness` whether the canonical
    /// writer behind the configured `WalletQuery` holds below a block it
    /// cannot decode, as
    /// [`follow_wallet_upgrade_hold`](zinder_runtime::follow_wallet_upgrade_hold)
    /// describes.
    ///
    /// Returns `None` without a `WalletQuery` endpoint.
    #[must_use]
    pub fn spawn_wallet_upgrade_hold_follower(
        &self,
        readiness: ComposedReadiness,
        cancel: CancellationToken,
    ) -> Option<JoinHandle<()>> {
        let channel = self.wallet_channel.clone()?;
        Some(tokio::spawn(follow_wallet_upgrade_hold(
            readiness,
            WALLET_UPGRADE_HOLD_POLL_INTERVAL,
            cancel,
            move || {
                let channel = channel.clone();
                async move {
                    connect_wallet_client(&channel)
                        .await?
                        .visible_tip_block(Request::new(VisibleTipBlockRequest::default()))
                        .await
                        .map(drop)
                }
            },
        )))
    }

    /// Wraps the adapter into a tonic [`ExplorerQueryServer`] ready to be
    /// added to a `tonic::transport::Server` builder.
    ///
    /// The bearer token is checked first; an admitted request is then held to
    /// the pre-decode bounds of
    /// [`EXPLORER_QUERY_FIELD_LIMITS`](super::EXPLORER_QUERY_FIELD_LIMITS).
    #[must_use]
    pub fn into_server(
        self,
    ) -> InterceptedService<
        RepeatedFieldGuard<ExplorerQueryServer<Self>>,
        BearerTokenServerInterceptor,
    > {
        let interceptor = BearerTokenServerInterceptor::new(self.bearer_token.clone());
        let response_compression = self.response_compression;
        let server = response_compression.encodings().fold(
            ExplorerQueryServer::new(self)
                .accept_compressed(CompressionEncoding::Gzip)
                .accept_compressed(CompressionEncoding::Zstd)
                .max_decoding_message_size(zinder_runtime::MAX_DECODING_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_EXPLORER_TRANSACTION_DETAIL_RESPONSE_BYTES),
            ExplorerQueryServer::send_compressed,
        );
        InterceptedService::new(
            RepeatedFieldGuard::new(server, super::EXPLORER_QUERY_FIELD_LIMITS)
                .with_request_compression(),
            interceptor,
        )
    }

    fn advertised_capability_readiness(
        &self,
        views: Option<&MaterializedViewStore>,
        history_admitted: bool,
    ) -> ExplorerReadiness {
        let wallet_query_online = self.wallet_query_endpoint.is_some();
        let transaction_history_readiness = views
            .filter(|_| history_admitted)
            .and_then(|_| self.attachment())
            .and_then(|attached| attached.transaction_history.readiness().ok());
        let transaction_history_complete = transaction_history_readiness.is_some_and(|state| {
            transaction_history_matches_canonical_tip(state, self.canonical_store.as_ref())
        });

        ExplorerReadiness {
            wallet_query_online,
            canonical_store_online: self.canonical_store.is_some(),
            materialized_view_store_online: views
                .is_some_and(MaterializedViewStore::has_explorer_view_manifest),
            // Prevout resolution reads the spend view, so withdrawn views
            // withhold the fee capability too.
            prevout_resolution_online: self.prevout_resolution_online
                && wallet_query_online
                && views.is_some_and(|store| {
                    store.has_consumer(
                        zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME,
                    ) && store
                        .has_consumer(zinder_materialized_views::TRANSACTION_FEES_CONSUMER_NAME)
                }),
            transaction_history_available: transaction_history_readiness
                .is_some_and(TransactionHistoryMaterializedViewReadiness::is_available),
            transaction_history_complete,
        }
    }

    /// Returns capabilities supported by local dependencies and the latest
    /// wallet descriptor observed by `ServerInfo`.
    #[must_use]
    pub fn advertised_capabilities(&self) -> Vec<&'static str> {
        self.capabilities_with_wallet(
            self.wallet_capabilities.cached().as_deref(),
            self.views().as_ref(),
            true,
        )
    }

    /// Returns the capabilities `ServerInfo` advertises.
    ///
    /// Each view capability follows the admission its handler runs: all of
    /// them while the views end on the reported chain, only those of the
    /// handlers that read at or below the reported tip while the views are
    /// ahead of it, and the history capabilities only while the history's own
    /// recorded epoch resolves. Event-derived capabilities, such as the
    /// reorg-incident log, record what was observed rather than serve chain
    /// rows, so they need only current views.
    fn server_info_capabilities(
        &self,
        wallet: Option<&zinder_proto::v1::wallet::WalletServerInfo>,
        views: Option<&MaterializedViewStore>,
        admission: &ServerInfoAdmission,
    ) -> Vec<&'static str> {
        let without_views = self.capabilities_with_wallet(wallet, None, false);
        self.capabilities_with_wallet(wallet, views, admission.history)
            .into_iter()
            .filter(|capability| {
                without_views.contains(capability)
                    || EVENT_DERIVED_VIEW_CAPABILITIES.contains(capability)
                    || match admission.views {
                        ViewAdmission::OnReportedChain => true,
                        ViewAdmission::AheadOfFence => {
                            !UNFENCED_VIEW_CAPABILITIES.contains(capability)
                        }
                        ViewAdmission::NotEstablished => false,
                    }
            })
            .collect()
    }

    /// Returns the capabilities `views` and `wallet` support; `views` is the
    /// view store the caller admitted, or `None` to advertise no view.
    fn capabilities_with_wallet(
        &self,
        wallet: Option<&zinder_proto::v1::wallet::WalletServerInfo>,
        views: Option<&MaterializedViewStore>,
        history_admitted: bool,
    ) -> Vec<&'static str> {
        let readiness = self.advertised_capability_readiness(views, history_admitted);
        let ranking_active = views.is_some_and(|store| {
            zinder_materialized_views::TransparentAddressRankingConsumer::active_metadata(store)
                .ok()
                .flatten()
                .is_some()
        });
        let conventional_fee_distribution_covered = views.is_some_and(|store| {
            zinder_materialized_views::ConventionalFeeDistributionConsumer::coverage(store)
                .ok()
                .flatten()
                .is_some()
        });
        let block_production_time_covered =
            block_production_time_materialized_view_available(views);
        capabilities_for_surface(CapabilitySurface::Explorer)
            .filter(|spec| {
                spec.policy
                    .explorer_satisfied_with_wallet(readiness, wallet)
            })
            .filter(|spec| {
                use zinder_proto::capabilities as caps;
                let method = match spec.string {
                    caps::EXPLORER_BLOCK_FINAL_NOTE_COMMITMENT_ROOTS_V1 => "BlockDetail",
                    caps::EXPLORER_COMMITMENT_ROOT_DISPLACED_MATCHES_V1 => "CommitmentRootSearch",
                    _ => spec
                        .method
                        .and_then(|name| name.rsplit('.').next())
                        .unwrap_or_default(),
                };
                views.is_none_or(|store| require_ready_views(store, method).is_ok())
            })
            .filter(|spec| {
                !matches!(
                    spec.string,
                    EXPLORER_TRANSPARENT_ADDRESS_ACTIVITY_V3
                        | EXPLORER_TRANSPARENT_ADDRESS_RANKING_V2
                ) || ranking_active
            })
            .filter(|spec| {
                spec.string != EXPLORER_CONVENTIONAL_FEE_DISTRIBUTION_V1
                    || conventional_fee_distribution_covered
            })
            .filter(|spec| {
                spec.string != EXPLORER_BLOCK_PRODUCTION_TIME_RANGE_V1
                    || block_production_time_covered
            })
            .map(|spec| spec.string)
            .collect()
    }
}

/// `ServerInfo` and request admission must require the same set of readable views.
fn required_views(
    method: &str,
) -> &'static [zinder_materialized_views::MaterializedViewConsumerName] {
    use zinder_materialized_views as views;
    match method {
        "BlockSummariesInRange"
        | "BlockDetail"
        | "BlockTransactions"
        | "BlockProductionSeries"
        | "BlockActivityDistribution"
        | "FeeSummary" => &[views::BLOCK_SUMMARY_CONSUMER_NAME],
        "BlockProductionInTimeRange" => &[
            views::BLOCK_SUMMARY_CONSUMER_NAME,
            views::BLOCK_PRODUCTION_TIME_CONSUMER_NAME,
        ],
        "TransactionComponentSummary" => &[views::TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME],
        "TransparentAddressRanking" => &[views::TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME],
        "CommitmentRootSearch" => &[views::COMMITMENT_ROOT_SEARCH_CONSUMER_NAME],
        "TransparentAddressActivity" => &[
            views::TRANSPARENT_ADDRESS_ACTIVITY_CONSUMER_NAME,
            views::TRANSPARENT_ADDRESS_RANKING_CONSUMER_NAME,
        ],
        "TransparentAddressDeltas" => &[views::TRANSPARENT_ADDRESS_DELTAS_CONSUMER_NAME],
        "ConventionalFeeDistribution" => &[views::CONVENTIONAL_FEE_DISTRIBUTION_CONSUMER_NAME],
        "ValuePoolFlowHistory"
        | "ValuePoolFlowEventsInRange"
        | "ValuePoolFlowSummary"
        | "ValuePoolFlowAmountThresholdSummary"
        | "ValuePoolFlowRoundedAmountSummary" => &[views::VALUE_POOL_FLOW_HISTORY_CONSUMER_NAME],
        "ValuePoolBalanceHistory" => &[views::VALUE_POOL_BALANCE_HISTORY_CONSUMER_NAME],
        "ChainReorgHistory" => &[views::REORG_INCIDENTS_CONSUMER_NAME],
        "MempoolEventCounts" => &[views::MEMPOOL_EVENT_COUNTS_CONSUMER_NAME],
        "TransactionHistory" => &[
            views::TRANSACTION_HISTORY_CONSUMER_NAME,
            views::TRANSACTION_FEES_CONSUMER_NAME,
        ],
        "RecentTransactions" => &[
            views::RECENT_TRANSACTIONS_CONSUMER_NAME,
            views::TRANSACTION_FEES_CONSUMER_NAME,
        ],
        "OverviewSnapshot" => &[
            views::BLOCK_SUMMARY_CONSUMER_NAME,
            views::TRANSACTION_HISTORY_CONSUMER_NAME,
            views::TRANSACTION_FEES_CONSUMER_NAME,
        ],
        "MigrationOverview" | "MigrationCohorts" | "MigrationDenominations" => {
            &[views::IRONWOOD_MIGRATION_CONSUMER_NAME]
        }
        _ => &[],
    }
}

fn require_ready_views(
    store: &MaterializedViewStore,
    method: &str,
) -> Result<(), zinder_materialized_views::MaterializedViewStoreError> {
    required_views(method)
        .iter()
        .try_for_each(|&name| store.check_consumer_ready(name))
}

/// What `ServerInfo` may vouch for, from the admissions the handlers run.
struct ServerInfoAdmission {
    /// How far the current views are on the chain `WalletQuery` reports.
    views: ViewAdmission,
    /// Whether the transaction history serves, which also needs its recorded
    /// epoch to resolve.
    history: bool,
    /// Whether the views' newest block is the reported tip, by height and
    /// hash, which live health requires.
    at_reported_tip: bool,
}

impl ServerInfoAdmission {
    /// The admission of views that could not be established.
    const fn withheld() -> Self {
        Self {
            views: ViewAdmission::NotEstablished,
            history: false,
            at_reported_tip: false,
        }
    }
}

/// The view-derived parts of a `ServerInfo` response.
struct ServerInfoViews {
    /// Whether the parts were read from the views.
    read: bool,
    /// The current views the parts describe, if any.
    store: Option<MaterializedViewStore>,
    /// The freshness envelope, before the view status is set.
    freshness: zinder_proto::v1::explorer::ExplorerFreshness,
    admission: ServerInfoAdmission,
}

/// Capabilities over event-derived views, which record observed events and
/// make no claim about the current chain.
const EVENT_DERIVED_VIEW_CAPABILITIES: &[&str] = &[EXPLORER_CHAIN_REORG_HISTORY_V1];

/// Capabilities whose handlers refuse views ahead of the reported tip.
///
/// They read aggregates they cannot fence at a height. Every other view
/// handler fences its reads, joins on canonical identity, or reads the views
/// only optionally, and serves such views.
const UNFENCED_VIEW_CAPABILITIES: &[&str] = &[
    EXPLORER_CONVENTIONAL_FEE_DISTRIBUTION_V1,
    EXPLORER_MIGRATION_OVERVIEW_V1,
    EXPLORER_TRANSACTION_COMPONENT_SUMMARY_V2,
    EXPLORER_TRANSACTION_HISTORY_V1,
    EXPLORER_TRANSACTION_HISTORY_V2,
    EXPLORER_TRANSPARENT_ADDRESS_RANKING_V2,
    EXPLORER_VALUE_POOL_BALANCE_HISTORY_V1,
    EXPLORER_VALUE_POOL_FLOW_AMOUNT_THRESHOLD_SUMMARY_V1,
    EXPLORER_VALUE_POOL_FLOW_EVENTS_IN_RANGE_V1,
    EXPLORER_VALUE_POOL_FLOW_HISTORY_V1,
    EXPLORER_VALUE_POOL_FLOW_ROUNDED_AMOUNT_SUMMARY_V1,
    EXPLORER_VALUE_POOL_FLOW_SUMMARY_V1,
];

fn transaction_history_matches_canonical_tip(
    readiness_state: TransactionHistoryMaterializedViewReadiness,
    canonical_store: Option<&ExplorerCanonicalSource>,
) -> bool {
    let TransactionHistoryMaterializedViewReadiness::Available(mv_state) = readiness_state else {
        return false;
    };
    let Some(coverage) = mv_state.coverage else {
        return false;
    };
    if coverage.complete_from_height != BlockHeight::new(1)
        || coverage.complete_through_height != mv_state.tip_height
        || coverage.complete_through_hash != mv_state.tip_hash
    {
        return false;
    }
    let Some(canonical_store) = canonical_store else {
        return false;
    };
    let Some((bounds, epoch)) = canonical_store.try_snapshot_bounds_and_epoch() else {
        return false;
    };
    if bounds.first_available_height() != BlockHeight::new(1) {
        return false;
    }
    epoch.id == mv_state.chain_epoch_id
        && epoch.visible_tip_height == mv_state.tip_height
        && epoch.visible_tip_hash == mv_state.tip_hash
}

fn block_production_time_materialized_view_available(
    materialized_view_store: Option<&MaterializedViewStore>,
) -> bool {
    let Some(store) = materialized_view_store else {
        return false;
    };
    let snapshot = store.read_snapshot();
    if !matches!(snapshot.replay_stop(), Ok(None)) {
        return false;
    }
    let coverage = zinder_materialized_views::BlockProductionTimeConsumer::coverage(&snapshot)
        .ok()
        .flatten();
    let materialized_view_state = snapshot
        .consumer_state(zinder_materialized_views::BLOCK_PRODUCTION_TIME_CONSUMER_NAME)
        .ok()
        .flatten();
    drop(snapshot);
    coverage
        .zip(materialized_view_state)
        .is_some_and(|(coverage, materialized_view_state)| {
            coverage.complete_from_height.value() <= 1
                && coverage.complete_through_height >= materialized_view_state.tip_height
        })
}

/// Pair of operation labels used by every `ExplorerQuery` handler.
///
/// `method` mirrors the proto method name in `Status` text so operators see
/// the same identifier the generated `WalletQueryClient` would use. `metric`
/// is the `snake_case` Prometheus label so the `zinder_explorer_request_*`
/// series follows the recorder's naming convention. Colocating both in a
/// single `const` per handler stops the two forms from drifting apart.
#[derive(Clone, Copy)]
struct OperationNames {
    method: &'static str,
    metric: &'static str,
}

/// Runs a handler body whose required payload is canonical and whose view
/// contribution is optional, such as freshness or enrichment.
///
/// The body runs once, with the current views as `$views`, or without them
/// while they are withdrawn or a catch-up is stalled. When it read views and
/// they changed state while it ran (a view write, a stop, or a catch-up that
/// stalled meanwhile), the response keeps its canonical payload and drops the
/// parts it read from the views. A store attached during a body that read no
/// views changes nothing it served.
macro_rules! with_optional_views {
    ($adapter:expr, $views:ident => $body:expr) => {{
        let watch = $adapter.views_watch();
        let pinned = $adapter.views();
        let $views = pinned.as_ref();
        let read_views = $views.is_some();
        let mut outcome = $body;
        if read_views
            && !$adapter.views_unchanged_since(watch)
            && let Ok(response) = outcome.as_mut()
        {
            ViewDecorated::withhold_view_parts(response.get_mut());
        }
        outcome
    }};
}

/// A response whose canonical payload stands without the parts it read from
/// the views.
trait ViewDecorated {
    /// Removes the parts this response read from the views.
    fn withhold_view_parts(&mut self);
}

/// Implements [`ViewDecorated`] for responses whose only view-derived part is
/// their freshness envelope.
macro_rules! view_decorated_by_freshness {
    ($($response:ty),+ $(,)?) => {$(
        impl ViewDecorated for $response {
            fn withhold_view_parts(&mut self) {
                if let Some(freshness) = self.freshness.as_mut() {
                    withhold_view_freshness(freshness);
                }
            }
        }
    )+};
}

view_decorated_by_freshness!(
    SearchResponse,
    MempoolSummaryResponse,
    MempoolSnapshotResponse,
    MempoolActivityResponse,
    ValuePoolSummaryResponse,
    NetworkUpgradeStatusResponse,
    DisplacedBlockHistoryResponse,
    DisplacedBlockDetailResponse,
);

impl ViewDecorated for TransactionDetailResponse {
    fn withhold_view_parts(&mut self) {
        withhold_transaction_detail_view_parts(self);
    }
}

#[tonic::async_trait]
impl ExplorerQuery for ExplorerQueryGrpcAdapter {
    async fn server_info(
        &self,
        _request: Request<ServerInfoRequest>,
    ) -> Result<Response<ServerInfoResponse>, Status> {
        // ServerInfo answers whatever state the views are in: view reads that
        // fail leave out the view parts.
        let watch = self.views_watch();
        let views = match self.server_info_views(true).await {
            Ok(views) => views,
            Err(_) => self.server_info_views(false).await?,
        };
        let wallet = if self.wallet_channel.is_some() {
            self.wallet_capabilities
                .current(async {
                    self.wallet_client("ServerInfo")
                        .await?
                        .server_info(zinder_proto::v1::wallet::ServerInfoRequest {})
                        .await
                        .map(|response| response.into_inner().info)
                })
                .await
        } else {
            None
        };
        // Nothing below awaits: the status is read and vouched for as of the
        // return, and the view claims stand only for a view state that held
        // through the whole response. A view read that fails withholds them
        // as a view change does.
        let mut freshness = views.freshness;
        let mut capabilities = self.server_info_capabilities(
            wallet.as_deref(),
            views.store.as_ref(),
            &views.admission,
        );
        let status = if views.read {
            self.readable_store().map_or(Ok(None), |store| {
                read_materialized_view_status(Some(&store))
            })
        } else {
            Ok(None)
        };
        let materialized_view_status = match status {
            Ok(status) if self.views_unchanged_since(watch) => status.map(|status| {
                vouched_view_status(
                    status,
                    views.store.is_some(),
                    Some(views.admission.at_reported_tip),
                )
            }),
            Ok(_) | Err(_) => {
                capabilities = self.server_info_capabilities(
                    wallet.as_deref(),
                    None,
                    &ServerInfoAdmission::withheld(),
                );
                withhold_view_freshness(&mut freshness);
                None
            }
        };
        set_view_status(&mut freshness, materialized_view_status);
        Ok(Response::new(ServerInfoResponse {
            freshness: Some(freshness),
            info: Some(ExplorerServerInfo {
                common: Some(ops::ServerInfo {
                    network: encode_zinder_native_chain_name(self.settings.network).to_owned(),
                    service_name: env!("CARGO_PKG_NAME").to_owned(),
                    service_version: env!("CARGO_PKG_VERSION").to_owned(),
                    build_git_commit: zinder_runtime::BUILD_GIT_COMMIT.to_owned(),
                    capabilities: capabilities.into_iter().map(str::to_owned).collect(),
                    contract_revision: zinder_proto::CONTRACT_REVISION,
                }),
                vendor: "Zinder".to_owned(),
                materialized_view_status,
                materialized_view_identities: self.materialized_view_identities(),
            }),
        }))
    }

    async fn transaction_detail(
        &self,
        request: Request<TransactionDetailRequest>,
    ) -> Result<Response<TransactionDetailResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "TransactionDetail",
            metric: "transaction_detail",
        };
        self.serve_canonical_rpc(OP, async {
            with_optional_views!(self, views => async {
                let mut client = self.wallet_client(OP.method).await?;
                let network_upgrade_activations = self
                    .network_upgrade_activations
                    .current(&mut client)
                    .await?;
                query_transaction_detail(
                    &mut client,
                    TransactionDetailContext {
                        include_intrinsic_value_balances: self.canonical_store.is_some(),
                        materialized_view_store: views,
                        network_upgrade_activations: &network_upgrade_activations,
                        upstream_observation_cache: &self.upstream_observation_cache,
                    },
                    request,
                )
                .await
            }
            .await)
        })
        .await
    }

    async fn block_summaries_in_range(
        &self,
        request: Request<BlockSummariesInRangeRequest>,
    ) -> Result<Response<BlockSummariesInRangeResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "BlockSummariesInRange",
            metric: "block_summaries_in_range",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_block_summaries_in_range(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn block_production_series(
        &self,
        request: Request<BlockProductionSeriesRequest>,
    ) -> Result<Response<BlockProductionSeriesResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "BlockProductionSeries",
            metric: "block_production_series",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let canonical_store = self.require_canonical_store(OP.method)?;
            query_block_production_series(
                BlockProductionContext {
                    canonical_store,
                    materialized_view_store,
                    upstream_observation_cache: &self.upstream_observation_cache,
                },
                request,
            )
            .await
        })
        .await
    }

    async fn block_production_in_time_range(
        &self,
        request: Request<BlockProductionInTimeRangeRequest>,
    ) -> Result<Response<BlockProductionInTimeRangeResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "BlockProductionInTimeRange",
            metric: "block_production_in_time_range",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let canonical_store = self.require_canonical_store(OP.method)?;
            query_block_production_in_time_range(
                BlockProductionContext {
                    canonical_store,
                    materialized_view_store,
                    upstream_observation_cache: &self.upstream_observation_cache,
                },
                request,
            )
            .await
        })
        .await
    }

    async fn block_activity_distribution(
        &self,
        request: Request<BlockActivityDistributionRequest>,
    ) -> Result<Response<BlockActivityDistributionResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "BlockActivityDistribution",
            metric: "block_activity_distribution",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_block_activity_distribution(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn transaction_component_summary(
        &self,
        request: Request<TransactionComponentSummaryRequest>,
    ) -> Result<Response<TransactionComponentSummaryResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "TransactionComponentSummary",
            metric: "transaction_component_summary",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_transaction_component_summary(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn transparent_address_ranking(
        &self,
        request: Request<TransparentAddressRankingRequest>,
    ) -> Result<Response<TransparentAddressRankingResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "TransparentAddressRanking",
            metric: "transparent_address_ranking",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_transparent_address_ranking(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn block_detail(
        &self,
        request: Request<BlockDetailRequest>,
    ) -> Result<Response<BlockDetailResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "BlockDetail",
            metric: "block_detail",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_block_detail(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn block_transactions(
        &self,
        request: Request<BlockDetailRequest>,
    ) -> Result<Response<BlockTransactionsResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "BlockTransactions",
            metric: "block_transactions",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let canonical_store = self.require_canonical_store(OP.method)?;
            let fallback_activations = self
                .fallback_activations_if_needed(canonical_store, OP.method)
                .await?;
            query_block_transactions(
                BlockTransactionsContext {
                    canonical_store,
                    materialized_view_store,
                    network_upgrade_activations: fallback_activations.as_deref(),
                    upstream_observation_cache: &self.upstream_observation_cache,
                },
                request,
            )
            .await
        })
        .await
    }

    async fn search(
        &self,
        request: Request<SearchRequest>,
    ) -> Result<Response<SearchResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "Search",
            metric: "search",
        };
        self.serve_canonical_rpc(OP, async {
            with_optional_views!(self, views => async {
                let mut client = self.wallet_client(OP.method).await?;
                query_search(
                    views,
                    &mut client,
                    self.settings.network,
                    &self.upstream_observation_cache,
                    request,
                )
                .await
            }
            .await)
        })
        .await
    }

    async fn commitment_root_search(
        &self,
        request: Request<CommitmentRootSearchRequest>,
    ) -> Result<Response<CommitmentRootSearchResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "CommitmentRootSearch",
            metric: "commitment_root_search",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let canonical_store = self.require_canonical_store(OP.method)?;
            query_commitment_root_search(
                CommitmentRootSearchContext {
                    canonical_store,
                    materialized_view_store,
                    upstream_observation_cache: &self.upstream_observation_cache,
                },
                request,
            )
            .await
        })
        .await
    }

    async fn mempool_summary(
        &self,
        request: Request<MempoolSummaryRequest>,
    ) -> Result<Response<MempoolSummaryResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "MempoolSummary",
            metric: "mempool_summary",
        };
        self.serve_canonical_rpc(OP, async {
            with_optional_views!(self, views => async {
                let mut client = self.wallet_client(OP.method).await?;
                query_mempool_summary(
                    views,
                    &mut client,
                    self.settings.network,
                    &self.upstream_observation_cache,
                    request,
                )
                .await
            }
            .await)
        })
        .await
    }

    async fn mempool_snapshot(
        &self,
        request: Request<MempoolSnapshotRequest>,
    ) -> Result<Response<MempoolSnapshotResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "MempoolSnapshot",
            metric: "mempool_snapshot",
        };
        self.serve_canonical_rpc(OP, async {
            with_optional_views!(self, views => async {
                let mut client = self.wallet_client(OP.method).await?;
                query_mempool_snapshot(
                    views,
                    &mut client,
                    self.settings.network,
                    &self.upstream_observation_cache,
                    request,
                )
                .await
            }
            .await)
        })
        .await
    }

    async fn mempool_activity(
        &self,
        request: Request<MempoolActivityRequest>,
    ) -> Result<Response<MempoolActivityResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "MempoolActivity",
            metric: "mempool_activity",
        };
        self.serve_canonical_rpc(OP, async {
            with_optional_views!(self, views => async {
                let mut client = self.wallet_client(OP.method).await?;
                query_mempool_activity(
                    views,
                    &mut client,
                    self.settings.network,
                    &self.upstream_observation_cache,
                    request,
                )
                .await
            }
            .await)
        })
        .await
    }

    async fn transparent_address_activity(
        &self,
        request: Request<TransparentAddressActivityRequest>,
    ) -> Result<Response<TransparentAddressActivityResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "TransparentAddressActivity",
            metric: "transparent_address_activity",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.views_for(OP.method)?.ok_or_else(|| {
                ExplorerError::dependency_not_configured(
                    "TransparentAddressActivity requires a materialized-view store",
                )
            })?;
            let mut client = self.wallet_client(OP.method).await?;
            query_transparent_address_activity(
                TransparentAddressActivityContext {
                    materialized_view_store,
                    network: self.settings.network,
                    upstream_observation_cache: &self.upstream_observation_cache,
                },
                &mut client,
                request,
            )
            .await
        })
        .await
    }

    async fn transparent_address_deltas(
        &self,
        request: Request<TransparentAddressDeltasRequest>,
    ) -> Result<Response<TransparentAddressDeltasResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "TransparentAddressDeltas",
            metric: "transparent_address_deltas",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.views_for(OP.method)?.ok_or_else(|| {
                ExplorerError::dependency_not_configured(
                    "TransparentAddressDeltas requires a materialized-view store",
                )
            })?;
            let mut client = self.wallet_client(OP.method).await?;
            query_transparent_address_deltas(
                materialized_view_store,
                &mut client,
                self.settings.network,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn fee_summary(
        &self,
        request: Request<FeeSummaryRequest>,
    ) -> Result<Response<FeeSummaryResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "FeeSummary",
            metric: "fee_summary",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_fee_summary(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn conventional_fee_distribution(
        &self,
        request: Request<ConventionalFeeDistributionRequest>,
    ) -> Result<Response<ConventionalFeeDistributionResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "ConventionalFeeDistribution",
            metric: "conventional_fee_distribution",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_conventional_fee_distribution(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn paid_fee_distribution(
        &self,
        _request: Request<PaidFeeDistributionRequest>,
    ) -> Result<Response<PaidFeeDistributionResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "PaidFeeDistribution",
            metric: "paid_fee_distribution",
        };
        self.serve_canonical_rpc(OP, async {
            Err(ExplorerError::dependency_not_configured(
                "PaidFeeDistribution is unavailable because zinder-explorer does not serve the paid-fee distribution view",
            )
            .into())
        })
        .await
    }

    async fn value_pool_summary(
        &self,
        request: Request<ValuePoolSummaryRequest>,
    ) -> Result<Response<ValuePoolSummaryResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "ValuePoolSummary",
            metric: "value_pool_summary",
        };
        self.serve_canonical_rpc(OP, async {
            with_optional_views!(self, views => async {
                let mut client = self.wallet_client(OP.method).await?;
                query_value_pool_summary(
                    views,
                    &mut client,
                    &self.upstream_observation_cache,
                    request,
                )
                .await
            }
            .await)
        })
        .await
    }

    async fn network_upgrade_status(
        &self,
        request: Request<NetworkUpgradeStatusRequest>,
    ) -> Result<Response<NetworkUpgradeStatusResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "NetworkUpgradeStatus",
            metric: "network_upgrade_status",
        };
        self.serve_canonical_rpc(OP, async {
            with_optional_views!(self, views => async {
                let mut client = self.wallet_client(OP.method).await?;
                let network_upgrade_activations = self
                    .network_upgrade_activations
                    .current(&mut client)
                    .await?;
                query_network_upgrade_status(
                    views,
                    &network_upgrade_activations,
                    &mut client,
                    &self.upstream_observation_cache,
                    request,
                )
                .await
            }
            .await)
        })
        .await
    }

    async fn value_pool_flow_history(
        &self,
        request: Request<ValuePoolFlowHistoryRequest>,
    ) -> Result<Response<ValuePoolFlowHistoryResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "ValuePoolFlowHistory",
            metric: "value_pool_flow_history",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_value_pool_flow_history(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn value_pool_flow_events_in_range(
        &self,
        request: Request<ValuePoolFlowEventsInRangeRequest>,
    ) -> Result<Response<ValuePoolFlowEventsInRangeResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "ValuePoolFlowEventsInRange",
            metric: "value_pool_flow_events_in_range",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_value_pool_flow_events_in_range(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn value_pool_flow_summary(
        &self,
        request: Request<ValuePoolFlowSummaryRequest>,
    ) -> Result<Response<ValuePoolFlowSummaryResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "ValuePoolFlowSummary",
            metric: "value_pool_flow_summary",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_value_pool_flow_summary(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn value_pool_flow_amount_threshold_summary(
        &self,
        request: Request<ValuePoolFlowAmountThresholdSummaryRequest>,
    ) -> Result<Response<ValuePoolFlowAmountThresholdSummaryResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "ValuePoolFlowAmountThresholdSummary",
            metric: "value_pool_flow_amount_threshold_summary",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_value_pool_flow_amount_threshold_summary(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn value_pool_flow_rounded_amount_summary(
        &self,
        request: Request<ValuePoolFlowRoundedAmountSummaryRequest>,
    ) -> Result<Response<ValuePoolFlowRoundedAmountSummaryResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "ValuePoolFlowRoundedAmountSummary",
            metric: "value_pool_flow_rounded_amount_summary",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_value_pool_flow_rounded_amount_summary(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn value_pool_balance_history(
        &self,
        request: Request<ValuePoolBalanceHistoryRequest>,
    ) -> Result<Response<ValuePoolBalanceHistoryResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "ValuePoolBalanceHistory",
            metric: "value_pool_balance_history",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_value_pool_balance_history(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn chain_reorg_history(
        &self,
        request: Request<ChainReorgHistoryRequest>,
    ) -> Result<Response<ChainReorgHistoryResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "ChainReorgHistory",
            metric: "chain_reorg_history",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.views_for(OP.method)?.ok_or_else(|| {
                ExplorerError::dependency_not_configured(
                    "ChainReorgHistory requires a materialized-view store",
                )
            })?;
            query_chain_reorg_history(
                materialized_view_store,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn displaced_block_history(
        &self,
        request: Request<DisplacedBlockHistoryRequest>,
    ) -> Result<Response<DisplacedBlockHistoryResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "DisplacedBlockHistory",
            metric: "displaced_block_history",
        };
        self.serve_canonical_rpc(OP, async {
            with_optional_views!(self, views => async {
                let canonical_store = self.require_canonical_store(OP.method)?;
                query_displaced_block_history(
                    DisplacedBlocksContext {
                        canonical_store,
                        materialized_view_store: views,
                        upstream_observation_cache: &self.upstream_observation_cache,
                    },
                    request,
                )
                .await
            }
            .await)
        })
        .await
    }

    async fn displaced_block_detail(
        &self,
        request: Request<DisplacedBlockDetailRequest>,
    ) -> Result<Response<DisplacedBlockDetailResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "DisplacedBlockDetail",
            metric: "displaced_block_detail",
        };
        self.serve_canonical_rpc(OP, async {
            with_optional_views!(self, views => async {
                let canonical_store = self.require_canonical_store(OP.method)?;
                query_displaced_block_detail(
                    DisplacedBlocksContext {
                        canonical_store,
                        materialized_view_store: views,
                        upstream_observation_cache: &self.upstream_observation_cache,
                    },
                    request,
                )
                .await
            }
            .await)
        })
        .await
    }

    async fn mempool_event_counts(
        &self,
        request: Request<MempoolEventCountsRequest>,
    ) -> Result<Response<MempoolEventCountsResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "MempoolEventCounts",
            metric: "mempool_event_counts",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.views_for(OP.method)?.ok_or_else(|| {
                ExplorerError::dependency_not_configured(
                    "MempoolEventCounts requires a materialized-view store",
                )
            })?;
            let wallet_channel = self.require_wallet_channel(OP.method)?;
            query_mempool_event_counts(
                materialized_view_store,
                connect_wallet_client(wallet_channel),
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn transaction_history(
        &self,
        request: Request<TransactionHistoryRequest>,
    ) -> Result<Response<TransactionHistoryResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "TransactionHistory",
            metric: "transaction_history",
        };
        self.serve_view_rpc(OP, async {
            // Withdrawn views refuse here as retryably unavailable before the
            // reader's own catch-up can turn a lasting store fault into an
            // internal error.
            self.views_for(OP.method)?;
            let materialized_view_reader =
                self.require_transaction_history_materialized_view_reader()?;
            materialized_view_reader
                .readiness()
                .and_then(TransactionHistoryMaterializedViewReadiness::require_available)
                .map_err(TransactionHistoryMaterializedViewReadError::into_status)?;
            let mut client = self.wallet_client(OP.method).await?;
            transaction_history(
                TransactionHistoryContext {
                    canonical_store: self.canonical_store.as_ref(),
                    materialized_view_reader,
                    materialized_view_store: self.views().as_ref(),
                    upstream_observation_cache: &self.upstream_observation_cache,
                },
                &mut client,
                request,
            )
            .await
        })
        .await
    }

    type RecentTransactionsStream = RecentTransactionsStream;

    async fn recent_transactions(
        &self,
        request: Request<RecentTransactionsRequest>,
    ) -> Result<Response<Self::RecentTransactionsStream>, Status> {
        const OP: OperationNames = OperationNames {
            method: "RecentTransactions",
            metric: "recent_transactions",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_recent_transactions(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn overview_snapshot(
        &self,
        request: Request<OverviewSnapshotRequest>,
    ) -> Result<Response<OverviewSnapshotResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "OverviewSnapshot",
            metric: "overview_snapshot",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_overview_snapshot(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn migration_overview(
        &self,
        request: Request<MigrationOverviewRequest>,
    ) -> Result<Response<MigrationOverviewResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "MigrationOverview",
            metric: "migration_overview",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_migration_overview(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn migration_cohorts(
        &self,
        request: Request<MigrationCohortsRequest>,
    ) -> Result<Response<MigrationCohortsResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "MigrationCohorts",
            metric: "migration_cohorts",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_migration_cohorts(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }

    async fn migration_denominations(
        &self,
        request: Request<MigrationDenominationsRequest>,
    ) -> Result<Response<MigrationDenominationsResponse>, Status> {
        const OP: OperationNames = OperationNames {
            method: "MigrationDenominations",
            metric: "migration_denominations",
        };
        self.serve_view_rpc(OP, async {
            let materialized_view_store = &self.require_materialized_view_store(OP.method)?;
            let mut client = self.wallet_client(OP.method).await?;
            query_migration_denominations(
                materialized_view_store,
                &mut client,
                &self.upstream_observation_cache,
                request,
            )
            .await
        })
        .await
    }
}

impl ExplorerQueryGrpcAdapter {
    fn require_transaction_history_materialized_view_reader(
        &self,
    ) -> Result<Arc<dyn TransactionHistoryMaterializedViewReadApi>, Status> {
        self.attachment()
            .map(|views| Arc::clone(&views.transaction_history))
            .ok_or_else(|| {
                ExplorerError::dependency_not_configured(
                    "TransactionHistory requires a materialized-view reader",
                )
                .into()
            })
    }

    /// Consumer identities of the attached Explorer view store. Empty unless
    /// the store carries the exact Explorer view manifest, because only that
    /// manifest admits the view-backed readers.
    fn materialized_view_identities(&self) -> Vec<String> {
        self.attached_store()
            .filter(MaterializedViewStore::has_explorer_view_manifest)
            .map_or_else(Vec::new, |store| {
                store
                    .consumer_identities()
                    .filter(|identity| store.has_consumer(*identity))
                    .map(|identity| identity.as_str().to_owned())
                    .collect()
            })
    }

    /// Builds the view-derived parts of `ServerInfo`, from the current views
    /// when `read_views` is set and from none otherwise.
    async fn server_info_views(&self, read_views: bool) -> Result<ServerInfoViews, Status> {
        let (readable, current) = if read_views {
            (self.readable_store(), self.views())
        } else {
            (None, None)
        };
        // ServerInfo carries the standard ExplorerFreshness envelope per
        // ADR-0019 so consumers can read `chain_view.upstream_tip` from the
        // bootstrap call, before any view-backed capability is up. It makes
        // no snapshot-consistency claim, so `chain_epoch` stays unset.
        let freshness = attach_upstream_observation(
            &self.upstream_observation_cache,
            build_explorer_freshness(readable.as_ref(), EXPLORER_SERVER_INFO_V1, None, 0)?,
        )
        .await;
        let admission = match current.as_ref() {
            Some(store) => {
                self.server_info_admission(
                    store,
                    tokio::time::Instant::now() + WALLET_CAPABILITY_PROBE_TIMEOUT,
                )
                .await
            }
            None => ServerInfoAdmission::withheld(),
        };
        Ok(ServerInfoViews {
            read: read_views,
            store: current,
            freshness,
            admission,
        })
    }

    /// Runs, for `ServerInfo`, the admissions the view handlers run: how far
    /// the current views are on the chain `WalletQuery` reports, and whether
    /// the transaction history's recorded epoch resolves. Without a
    /// `WalletQuery` endpoint no chain is reported to admit them against.
    /// Whatever is not established by `deadline` is withheld, so a stalled
    /// history pin withholds only the history.
    async fn server_info_admission(
        &self,
        store: &MaterializedViewStore,
        deadline: tokio::time::Instant,
    ) -> ServerInfoAdmission {
        let Ok(mut client) = self.wallet_client("ServerInfo").await else {
            return ServerInfoAdmission::withheld();
        };
        let Ok(Ok((chain_epoch, admission))) = tokio::time::timeout_at(deadline, async {
            let chain_epoch = resolve_chain_epoch(&mut client, None).await?;
            let admission = view_admission(store, &chain_epoch, &mut client).await?;
            Ok::<_, Status>((chain_epoch, admission))
        })
        .await
        else {
            return ServerInfoAdmission::withheld();
        };
        if admission != ViewAdmission::OnReportedChain {
            return ServerInfoAdmission {
                views: admission,
                ..ServerInfoAdmission::withheld()
            };
        }
        let history = match self.attachment() {
            Some(attached) => tokio::time::timeout_at(
                deadline,
                transaction_history_epoch_resolves(
                    attached.transaction_history.as_ref(),
                    &mut client,
                ),
            )
            .await
            .unwrap_or(false),
            None => false,
        };
        let at_reported_tip = read_indexed_tip(store)
            .ok()
            .flatten()
            .and_then(|indexed| indexed.tip)
            .as_ref()
            == chain_epoch.visible_tip.as_ref();
        ServerInfoAdmission {
            views: admission,
            history,
            at_reported_tip,
        }
    }

    /// Returns the attached view store unless a stalled catch-up could block
    /// a read of it, current or not.
    fn readable_store(&self) -> Option<MaterializedViewStore> {
        self.attached_store()
            .filter(|store| !store.catch_up_stalled())
    }

    /// Returns the attached view store, current or not.
    fn attached_store(&self) -> Option<MaterializedViewStore> {
        self.attachment().map(|views| views.store.clone())
    }

    /// Returns the view store only while its views are current.
    ///
    /// A stopped replay, a marker that cannot be read, or a failed secondary
    /// catch-up serves no view as current, so optional view-backed fields stay
    /// unavailable and view capabilities are withheld.
    fn views(&self) -> Option<MaterializedViewStore> {
        self.attached_store()
            .filter(|store| !store.replay_stop_watch().stopped())
    }

    /// Serves one RPC whose response reads the materialized views.
    ///
    /// The views are admitted before `handler` starts, and the response is
    /// refused when they changed state while it read them, so a degraded or
    /// withdrawn view never leaks into a response. Every outcome is recorded.
    async fn serve_view_rpc<T>(
        &self,
        op: OperationNames,
        handler: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let started = Instant::now();
        let views_watch = self.views_watch();
        let outcome = self.confirm_views(views_watch, op.method, handler.await);
        record_explorer_request(op.metric, started.elapsed(), outcome.as_ref().err());
        outcome
    }

    /// Serves one RPC whose required payload is canonical and records its
    /// outcome. Optional view parts go through `with_optional_views!`.
    async fn serve_canonical_rpc<T>(
        &self,
        op: OperationNames,
        handler: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let started = Instant::now();
        let outcome = handler.await;
        record_explorer_request(op.metric, started.elapsed(), outcome.as_ref().err());
        outcome
    }

    /// Admits the views for one response, before any view read.
    fn views_watch(&self) -> Option<(Arc<AttachedViews>, MaterializedViewReplayStopWatch)> {
        self.attachment().map(|views| {
            let watch = views.store.replay_stop_watch();
            (views, watch)
        })
    }

    /// Refuses a response whose view reads may have spanned a state in which
    /// the views were not current, or the attachment of the view store.
    ///
    /// The secondary moves between states only by catching up, and every
    /// catch-up that observes the replay-stop marker appear or clear, or that
    /// fails or recovers, moves the watch's generation. A response admitted
    /// while the views were current is served only if no catch-up during it
    /// observed such a change, so every view row it read describes states in
    /// which the views were current.
    fn confirm_views<T>(
        &self,
        watch: Option<(Arc<AttachedViews>, MaterializedViewReplayStopWatch)>,
        method: &'static str,
        outcome: Result<T, Status>,
    ) -> Result<T, Status> {
        // The watch must be unchanged whether the request began with the
        // views current or not: a change during the request means its reads
        // may span both states, and a read refused by a stalled catch-up
        // surfaces as this retryable refusal. A store attached during the
        // request means its reads may span its absence and its presence.
        if self.views_unchanged_since(watch) {
            return outcome;
        }
        Err(ExplorerError::upstream_unreachable(format!(
            "{method} is unavailable because the materialized views changed state while the \
             response was read; retry"
        ))
        .into())
    }

    /// Returns whether the views are in the state `watch` recorded: no view
    /// write, attachment, stop, or catch-up fault since.
    fn views_unchanged_since(
        &self,
        watch: Option<(Arc<AttachedViews>, MaterializedViewReplayStopWatch)>,
    ) -> bool {
        match (watch, self.attachment()) {
            (None, None) => true,
            (Some((previous, watch)), Some(current)) => {
                Arc::ptr_eq(&previous, &current) && current.store.replay_stop_watch() == watch
            }
            (None, Some(_)) | (Some(_), None) => false,
        }
    }

    /// Returns the view store for `method`, failing as retryably unavailable
    /// while its views are not current.
    fn views_for(&self, method: &'static str) -> Result<Option<MaterializedViewStore>, Status> {
        let Some(store) = self.attached_store() else {
            if let Some(name) = required_views(method).first()
                && let Some(error) = self.detached_view_refusal(name.as_str())
            {
                if let zinder_materialized_views::MaterializedViewStoreError::Header(refusal) =
                    error
                {
                    return Err(zinder_runtime::not_ready_status(&refusal.into()));
                }
                return Err(ExplorerError::from(error).into());
            }
            return Ok(None);
        };
        if store.replay_stop_watch().stopped() {
            return Err(ExplorerError::upstream_unreachable(format!(
                "{method} is unavailable because the materialized views are not current: \
                 replay stopped, which needs the operator to rebuild the views, or the view \
                 store could not be read; retry"
            ))
            .into());
        }
        if store.repair_pending() {
            require_ready_views(&store, method).map_err(ExplorerError::from)?;
        }
        Ok(Some(store))
    }

    fn require_materialized_view_store(
        &self,
        method: &'static str,
    ) -> Result<MaterializedViewStore, Status> {
        let materialized_view_store = self.views_for(method)?.ok_or_else(|| {
            Status::from(ExplorerError::dependency_not_configured(format!(
                "{method} requires the BlockSummary materialized view; configure \
                 --storage-path and start the explorer with the consumer wired"
            )))
        })?;
        if !materialized_view_store.has_explorer_view_manifest() {
            return Err(ExplorerError::unsupported(format!(
                "{method} is unavailable because the attached materialized-view store lacks \
                 the Explorer view manifest"
            ))
            .into());
        }
        Ok(materialized_view_store)
    }

    fn require_wallet_channel(
        &self,
        method: &'static str,
    ) -> Result<&LazyZinderGrpcChannel, Status> {
        self.wallet_channel.as_ref().ok_or_else(|| {
            ExplorerError::dependency_not_configured(format!(
                "{method} requires a wallet_query_endpoint; configure \
                 --wallet-query-endpoint"
            ))
            .into()
        })
    }

    fn require_canonical_store(
        &self,
        method: &'static str,
    ) -> Result<&ExplorerCanonicalSource, Status> {
        self.canonical_store
            .as_ref()
            .ok_or_else(|| canonical_store_not_configured(method))
    }

    async fn fallback_activations_if_needed(
        &self,
        canonical_store: &ExplorerCanonicalSource,
        method: &'static str,
    ) -> Result<Option<Arc<NetworkUpgradeActivations>>, Status> {
        if self.wallet_channel.is_none() {
            return Ok(None);
        }
        if canonical_store.has_local_network_upgrade_schedule().await? {
            return Ok(None);
        }
        let mut client = self.wallet_client(method).await?;
        let activations = self
            .network_upgrade_activations
            .current(&mut client)
            .await?;
        Ok(Some(activations))
    }

    /// Returns a `WalletQueryClient` that shares one cached HTTP/2 channel
    /// across every request handled by this adapter.
    ///
    /// The first calls share one dial; subsequent calls clone the cached
    /// channel, which is `tonic::transport::Channel` internally (cheap clone,
    /// transparent HTTP/2 reconnect).
    async fn wallet_client(
        &self,
        method: &'static str,
    ) -> Result<WalletQueryClient<AuthenticatedChannel>, Status> {
        connect_wallet_client(self.require_wallet_channel(method)?).await
    }
}

async fn connect_wallet_client(
    channel: &LazyZinderGrpcChannel,
) -> Result<WalletQueryClient<AuthenticatedChannel>, Status> {
    let channel = channel.channel().await.map_err(|error| {
        ExplorerError::upstream_unreachable(format!("WalletQuery endpoint unreachable: {error}"))
    })?;
    Ok(WalletQueryClient::new(channel))
}

/// Registers `# HELP` and `# TYPE` text for every metric this module emits.
///
/// Call once at startup, after `install_metrics_recorder` returns and before
/// the gRPC server records its first request. Delegates to
/// [`describe_rpc_metrics`] so every Zinder service shares one description
/// template.
pub fn describe_request_metrics() {
    describe_rpc_metrics(EXPLORER_RPC_METRICS, "ExplorerQuery");
}

/// Records per-RPC duration + status counters via
/// [`record_rpc_request`].
///
/// Explorer handlers return [`tonic::Status`] directly, so the
/// `error_class` vocabulary is the tonic [`Code`](tonic::Code) name via
/// [`zinder_runtime::status_error_class`].
fn record_explorer_request(operation: &'static str, elapsed: Duration, error: Option<&Status>) {
    let outcome = error.map_or(RpcOutcome::Ok, |status| RpcOutcome::Error {
        class: zinder_runtime::status_error_class(status),
    });
    record_rpc_request(EXPLORER_RPC_METRICS, operation, elapsed, outcome);
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use tempfile::{TempDir, tempdir};
    use tonic::Code;
    use tonic_types::StatusExt as _;
    use zinder_core::{BlockHash, BlockHeight, ChainEpochId};
    use zinder_materialized_views::{
        CONVENTIONAL_FEE_DISTRIBUTION_SCHEMA, MaterializedViewCoverage, MaterializedViewState,
        MaterializedViewStoreOptions, PAID_FEE_DISTRIBUTION_SCHEMA,
        TRANSACTION_HISTORY_CONSUMER_NAME, TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME,
        TRANSPARENT_OUTPOINT_SPEND_SCHEMA,
    };
    use zinder_proto::capabilities::{
        EXPLORER_BLOCK_FINAL_NOTE_COMMITMENT_ROOTS_V1, EXPLORER_BLOCK_PRODUCTION_SERIES_V2,
        EXPLORER_BLOCK_SUMMARY_V1, EXPLORER_BLOCK_TRANSACTIONS_V2,
        EXPLORER_CHAIN_DISPLACED_BLOCK_DETAIL_V1, EXPLORER_CHAIN_DISPLACED_BLOCK_HISTORY_V1,
        EXPLORER_COMMITMENT_ROOT_DISPLACED_MATCHES_V1, EXPLORER_COMMITMENT_ROOT_SEARCH_V1,
        EXPLORER_PAID_FEE_DISTRIBUTION_V1, EXPLORER_TRANSACTION_DETAIL_V5,
        EXPLORER_TRANSACTION_HISTORY_V1, EXPLORER_TRANSACTION_HISTORY_V2,
        EXPLORER_TRANSACTION_INTRINSIC_VALUE_BALANCES_V1,
    };
    use zinder_proto::v1::ops::ErrorReason;
    use zinder_store::RocksDbResourceBudget;

    use super::*;

    /// Concurrent first requests share one `WalletQuery` dial, so a stalled
    /// peer fails all of them within one connect timeout.
    #[tokio::test(start_paused = true)]
    async fn concurrent_first_wallet_requests_share_one_dial()
    -> Result<(), Box<dyn std::error::Error>> {
        // The listener's backlog accepts the TCP connection, but nothing
        // answers the TLS handshake.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings::default())
            .with_wallet_query_endpoint(format!("https://{}", listener.local_addr()?));

        let started_at = tokio::time::Instant::now();
        let (first, second, third) = tokio::join!(
            adapter.wallet_client("TransactionDetail"),
            adapter.wallet_client("TransactionDetail"),
            adapter.wallet_client("TransactionDetail"),
        );
        let elapsed = started_at.elapsed();

        let outcomes: [_; 3] = (first, second, third).into();
        for outcome in outcomes {
            let status = outcome.err().ok_or("a stalled dial must fail")?;
            assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        }
        assert!(
            elapsed < zinder_runtime::DEFAULT_ZINDER_GRPC_CONNECT_TIMEOUT + Duration::from_secs(1),
            "requests waited {elapsed:?}, longer than one dial"
        );
        drop(listener);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn server_info_advertises_wallet_value_pools_until_discovery_fails()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_proto::capabilities::{
            Capability, CapabilityDescriptor as _, EXPLORER_VALUE_POOL_SUMMARY_V1,
        };

        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings::default())
            .with_wallet_query_endpoint(String::from("http://127.0.0.1:1"));
        let wallet = zinder_proto::v1::wallet::WalletServerInfo {
            common: Some(ops::ServerInfo {
                capabilities: vec![Capability::ChainValuePools.as_str().to_owned()],
                ..Default::default()
            }),
            ..Default::default()
        };
        adapter
            .wallet_capabilities
            .current(async { Ok(Some(wallet)) })
            .await;
        let supported = adapter
            .server_info(Request::new(ServerInfoRequest {}))
            .await?
            .into_inner()
            .info
            .ok_or("missing Explorer server info")?;
        assert!(supported.has(EXPLORER_VALUE_POOL_SUMMARY_V1));
        tokio::time::advance(Duration::from_secs(61)).await;
        let offline = adapter
            .server_info(Request::new(ServerInfoRequest {}))
            .await?
            .into_inner()
            .info
            .ok_or("missing Explorer server info")?;
        assert!(!offline.has(EXPLORER_VALUE_POOL_SUMMARY_V1));
        assert!(offline.has(EXPLORER_SERVER_INFO_V1));
        Ok(())
    }

    /// Methods that read canonical-store facts the explorer runtime does not serve.
    async fn canonical_fact_method_outcomes(
        adapter: &ExplorerQueryGrpcAdapter,
    ) -> Vec<(&'static str, Option<Status>)> {
        vec![
            (
                "BlockProductionSeries",
                adapter
                    .block_production_series(Request::new(BlockProductionSeriesRequest::default()))
                    .await
                    .err(),
            ),
            (
                "BlockProductionInTimeRange",
                adapter
                    .block_production_in_time_range(Request::new(
                        BlockProductionInTimeRangeRequest::default(),
                    ))
                    .await
                    .err(),
            ),
            (
                "BlockTransactions",
                adapter
                    .block_transactions(Request::new(BlockDetailRequest::default()))
                    .await
                    .err(),
            ),
            (
                "CommitmentRootSearch",
                adapter
                    .commitment_root_search(Request::new(CommitmentRootSearchRequest::default()))
                    .await
                    .err(),
            ),
            (
                "PaidFeeDistribution",
                adapter
                    .paid_fee_distribution(Request::new(PaidFeeDistributionRequest::default()))
                    .await
                    .err(),
            ),
            (
                "DisplacedBlockHistory",
                adapter
                    .displaced_block_history(Request::new(DisplacedBlockHistoryRequest::default()))
                    .await
                    .err(),
            ),
            (
                "DisplacedBlockDetail",
                adapter
                    .displaced_block_detail(Request::new(DisplacedBlockDetailRequest::default()))
                    .await
                    .err(),
            ),
        ]
    }

    #[tokio::test]
    async fn canonical_fact_methods_fail_as_unconfigured_and_stay_unadvertised()
    -> Result<(), Box<dyn std::error::Error>> {
        let tempdir = tempdir()?;
        let materialized_view_store = MaterializedViewStore::open_explorer_views(
            tempdir.path(),
            MaterializedViewStoreOptions {
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                ..MaterializedViewStoreOptions::default()
            },
        )?;
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings::default())
            .with_materialized_view_store(materialized_view_store)
            .with_wallet_query_endpoint(String::from("http://127.0.0.1:1"));

        for (method, outcome) in canonical_fact_method_outcomes(&adapter).await {
            let status = outcome.ok_or_else(|| format!("{method} unexpectedly succeeded"))?;
            assert_eq!(status.code(), Code::FailedPrecondition, "{method}");
            let reason = status
                .get_error_details()
                .error_info()
                .map(|error_info| error_info.reason.clone());
            assert_eq!(
                reason.as_deref(),
                Some(ErrorReason::DependencyNotConfigured.as_str_name()),
                "{method}"
            );
            assert!(status.message().starts_with(method), "{}", status.message());
            assert!(
                !status.message().contains("--storage-path"),
                "{method} suggests a flag that cannot satisfy it: {}",
                status.message()
            );
        }

        let capabilities = adapter.advertised_capabilities();
        for capability in [
            EXPLORER_BLOCK_PRODUCTION_SERIES_V2,
            EXPLORER_BLOCK_PRODUCTION_TIME_RANGE_V1,
            EXPLORER_BLOCK_TRANSACTIONS_V2,
            EXPLORER_BLOCK_FINAL_NOTE_COMMITMENT_ROOTS_V1,
            EXPLORER_COMMITMENT_ROOT_SEARCH_V1,
            EXPLORER_COMMITMENT_ROOT_DISPLACED_MATCHES_V1,
            EXPLORER_PAID_FEE_DISTRIBUTION_V1,
            EXPLORER_CHAIN_DISPLACED_BLOCK_HISTORY_V1,
            EXPLORER_CHAIN_DISPLACED_BLOCK_DETAIL_V1,
            EXPLORER_TRANSACTION_INTRINSIC_VALUE_BALANCES_V1,
        ] {
            assert!(
                !capabilities.contains(&capability),
                "{capability} is advertised without a canonical read path"
            );
        }
        Ok(())
    }

    fn adapter_with_transaction_history_state(
        state: Option<MaterializedViewState>,
        wallet_query_online: bool,
    ) -> Result<(TempDir, ExplorerQueryGrpcAdapter), Box<dyn std::error::Error>> {
        let tempdir = tempdir()?;
        let materialized_view_store = MaterializedViewStore::open(
            tempdir.path(),
            MaterializedViewStoreOptions {
                consumers: MaterializedViewStore::bundled_consumers(),
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                sync_writes: false,
                reorg_policy: None,
            },
        )?;
        if let Some(state) = state {
            materialized_view_store.put_consumer_state(TRANSACTION_HISTORY_CONSUMER_NAME, state)?;
        }
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings::default())
            .with_materialized_view_store(materialized_view_store);
        let adapter = if wallet_query_online {
            adapter.with_wallet_query_endpoint(String::from("http://127.0.0.1:1"))
        } else {
            adapter
        };
        Ok((tempdir, adapter))
    }

    fn assert_transaction_history_capabilities(
        adapter: &ExplorerQueryGrpcAdapter,
        v1_available: bool,
        v2_available: bool,
    ) {
        let capabilities = adapter.advertised_capabilities();
        assert_eq!(
            capabilities.contains(&EXPLORER_TRANSACTION_HISTORY_V1),
            v1_available
        );
        assert_eq!(
            capabilities.contains(&EXPLORER_TRANSACTION_HISTORY_V2),
            v2_available
        );
    }

    #[test]
    fn transaction_history_capabilities_follow_materialized_view_state_and_dependencies()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_tempdir, adapter) = adapter_with_transaction_history_state(None, true)?;
        assert_transaction_history_capabilities(&adapter, false, false);

        let partial_state = MaterializedViewState {
            chain_epoch_id: ChainEpochId::new(7),
            tip_height: BlockHeight::new(20),
            tip_hash: BlockHash::from_bytes([0x20; 32]),
            revision: 1,
            coverage: None,
        };
        let (_tempdir, adapter) =
            adapter_with_transaction_history_state(Some(partial_state), true)?;
        assert_transaction_history_capabilities(&adapter, true, false);

        // Full coverage alone does not prove completeness: the explorer has no
        // canonical tip to match the materialized-view position against.
        let complete_state = MaterializedViewState {
            revision: 2,
            coverage: Some(MaterializedViewCoverage {
                complete_from_height: BlockHeight::new(1),
                complete_through_height: partial_state.tip_height,
                complete_through_hash: partial_state.tip_hash,
            }),
            ..partial_state
        };
        let (_tempdir, adapter) =
            adapter_with_transaction_history_state(Some(complete_state), true)?;
        assert_transaction_history_capabilities(&adapter, true, false);

        let (_tempdir, adapter) =
            adapter_with_transaction_history_state(Some(complete_state), false)?;
        assert_transaction_history_capabilities(&adapter, false, false);
        Ok(())
    }

    #[test]
    fn transaction_detail_capability_requires_wallet_and_explorer_materialized_views()
    -> Result<(), Box<dyn std::error::Error>> {
        let wallet_only = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings::default())
            .with_wallet_query_endpoint(String::from("http://127.0.0.1:1"));
        assert!(
            !wallet_only
                .advertised_capabilities()
                .contains(&EXPLORER_TRANSACTION_DETAIL_V5)
        );

        let tempdir = tempdir()?;
        let materialized_view_store = MaterializedViewStore::open_explorer_views(
            tempdir.path(),
            MaterializedViewStoreOptions {
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                ..MaterializedViewStoreOptions::default()
            },
        )?;
        let materialized_views_only =
            ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings::default())
                .with_materialized_view_store(materialized_view_store);
        assert!(
            !materialized_views_only
                .advertised_capabilities()
                .contains(&EXPLORER_TRANSACTION_DETAIL_V5)
        );

        let adapter =
            materialized_views_only.with_wallet_query_endpoint(String::from("http://127.0.0.1:1"));
        let capabilities = adapter.advertised_capabilities();
        assert!(capabilities.contains(&EXPLORER_TRANSACTION_DETAIL_V5));
        Ok(())
    }

    #[tokio::test]
    async fn server_info_reports_view_identities_for_the_exact_manifest()
    -> Result<(), Box<dyn std::error::Error>> {
        let tempdir = tempdir()?;
        let materialized_view_store = MaterializedViewStore::open_explorer_views(
            tempdir.path(),
            MaterializedViewStoreOptions {
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                ..MaterializedViewStoreOptions::default()
            },
        )?;
        let expected_identity_count = materialized_view_store.consumer_identities().count();
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings::default())
            .with_materialized_view_store(materialized_view_store);

        let info = adapter
            .server_info(Request::new(ServerInfoRequest {}))
            .await?
            .into_inner()
            .info
            .ok_or("explorer server info missing its descriptor")?;

        assert_eq!(
            info.materialized_view_identities.len(),
            expected_identity_count
        );
        assert!(
            info.materialized_view_identities
                .iter()
                .any(|identity| identity == TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME.as_str())
        );
        Ok(())
    }

    #[tokio::test]
    async fn pending_view_capabilities_and_handlers_follow_individual_repairs()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_proto::CapabilityDescriptor as _;

        let dir = tempdir()?;
        let options = MaterializedViewStoreOptions {
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            ..Default::default()
        };
        drop(MaterializedViewStore::open(
            dir.path(),
            MaterializedViewStoreOptions {
                consumers: &[zinder_materialized_views::REORG_INCIDENTS_SCHEMA],
                ..options
            },
        )?);
        let store = MaterializedViewStore::repair_explorer_views(dir.path(), options)?;
        assert!(store.has_explorer_view_manifest());
        assert!(!store.has_consumer(zinder_materialized_views::BLOCK_SUMMARY_CONSUMER_NAME));
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings::default())
            .with_materialized_view_store(store)
            .with_wallet_query_endpoint(String::from("http://127.0.0.1:1"));
        let caps = adapter.advertised_capabilities();
        assert!(caps.contains(&EXPLORER_CHAIN_REORG_HISTORY_V1));
        assert!(!caps.contains(&EXPLORER_BLOCK_SUMMARY_V1));
        assert!(!caps.contains(&zinder_proto::capabilities::EXPLORER_BLOCK_DETAIL_V1));
        let info = adapter
            .server_info(Request::new(ServerInfoRequest {}))
            .await?
            .into_inner()
            .info
            .ok_or("missing Explorer server info")?;
        assert!(info.has(EXPLORER_CHAIN_REORG_HISTORY_V1));
        assert!(!info.has(EXPLORER_BLOCK_SUMMARY_V1));
        let error = adapter
            .block_summaries_in_range(Request::new(BlockSummariesInRangeRequest::default()))
            .await
            .err()
            .ok_or("pending block view served")?;
        crate::grpc::error::assert_view_rebuilding(&error, "block_summary", None)
    }

    #[tokio::test]
    async fn omitted_transaction_history_disables_capabilities_and_fails_before_wallet_connect()
    -> Result<(), Box<dyn std::error::Error>> {
        let tempdir = tempdir()?;
        let materialized_view_store = MaterializedViewStore::open(
            tempdir.path(),
            MaterializedViewStoreOptions {
                consumers: &[TRANSPARENT_OUTPOINT_SPEND_SCHEMA],
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                ..MaterializedViewStoreOptions::default()
            },
        )?;
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings::default())
            .with_materialized_view_store(materialized_view_store)
            .with_wallet_query_endpoint(String::from("http://127.0.0.1:1"));

        let capabilities = adapter.advertised_capabilities();
        assert!(!capabilities.contains(&EXPLORER_BLOCK_SUMMARY_V1));
        assert!(!capabilities.contains(&EXPLORER_TRANSACTION_HISTORY_V1));
        assert!(!capabilities.contains(&EXPLORER_TRANSACTION_HISTORY_V2));
        let server_info = adapter
            .server_info(Request::new(ServerInfoRequest {}))
            .await?
            .into_inner();
        let info = server_info
            .info
            .ok_or("explorer server info missing its descriptor")?;
        let common = info
            .common
            .ok_or("explorer server info missing common descriptor")?;
        assert_eq!(common.build_git_commit, zinder_runtime::BUILD_GIT_COMMIT);
        assert_eq!(
            info.materialized_view_identities,
            [] as [std::string::String; 0]
        );
        let outcome = adapter
            .transaction_history(Request::new(TransactionHistoryRequest::default()))
            .await;
        let Err(error) = outcome else {
            return Err(
                "omitted materialized view unexpectedly reached the wallet connection".into(),
            );
        };
        assert_eq!(error.code(), Code::Unimplemented);
        let block_summaries = adapter
            .block_summaries_in_range(Request::new(BlockSummariesInRangeRequest::default()))
            .await;
        let Err(error) = block_summaries else {
            return Err("partial view store unexpectedly reached the wallet connection".into());
        };
        assert_eq!(error.code(), Code::Unimplemented);
        Ok(())
    }

    #[tokio::test]
    async fn materializing_transaction_history_fails_before_wallet_connect()
    -> Result<(), Box<dyn std::error::Error>> {
        let tempdir = tempdir()?;
        let materialized_view_store = MaterializedViewStore::open_explorer_views(
            tempdir.path(),
            MaterializedViewStoreOptions {
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                ..MaterializedViewStoreOptions::default()
            },
        )?;
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings::default())
            .with_materialized_view_store(materialized_view_store)
            .with_wallet_query_endpoint(String::from("http://127.0.0.1:1"));

        let outcome = adapter
            .transaction_history(Request::new(TransactionHistoryRequest::default()))
            .await;
        let Err(error) = outcome else {
            return Err("materializing view unexpectedly reached the wallet connection".into());
        };
        assert_eq!(error.code(), Code::FailedPrecondition);
        Ok(())
    }

    #[test]
    fn fee_distribution_capabilities_are_hidden_without_materialized_view_coverage()
    -> Result<(), Box<dyn std::error::Error>> {
        let tempdir = tempdir()?;
        let materialized_view_store = MaterializedViewStore::open(
            tempdir.path(),
            MaterializedViewStoreOptions {
                consumers: &[
                    CONVENTIONAL_FEE_DISTRIBUTION_SCHEMA,
                    PAID_FEE_DISTRIBUTION_SCHEMA,
                ],
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                sync_writes: false,
                reorg_policy: None,
            },
        )?;
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings::default())
            .with_materialized_view_store(materialized_view_store)
            .with_wallet_query_endpoint(String::from("http://127.0.0.1:1"));

        assert!(
            !adapter
                .advertised_capabilities()
                .contains(&EXPLORER_CONVENTIONAL_FEE_DISTRIBUTION_V1)
        );
        assert!(
            !adapter
                .advertised_capabilities()
                .contains(&EXPLORER_PAID_FEE_DISTRIBUTION_V1)
        );
        Ok(())
    }

    #[test]
    fn transparent_address_capabilities_follow_the_active_ranking_generation()
    -> Result<(), Box<dyn std::error::Error>> {
        let tempdir = tempdir()?;
        let materialized_view_store = MaterializedViewStore::open(
            tempdir.path(),
            MaterializedViewStoreOptions {
                consumers: MaterializedViewStore::bundled_consumers(),
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                sync_writes: false,
                reorg_policy: None,
            },
        )?;
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings::default())
            .with_materialized_view_store(materialized_view_store.clone())
            .with_wallet_query_endpoint(String::from("http://127.0.0.1:1"));
        let ranking_capabilities = [
            EXPLORER_TRANSPARENT_ADDRESS_ACTIVITY_V3,
            EXPLORER_TRANSPARENT_ADDRESS_RANKING_V2,
        ];
        for capability in &ranking_capabilities {
            assert!(!adapter.advertised_capabilities().contains(capability));
        }

        zinder_materialized_views::TransparentAddressRankingConsumer::activate_genesis_generation(
            &materialized_view_store,
        )?;

        for capability in &ranking_capabilities {
            assert!(adapter.advertised_capabilities().contains(capability));
        }
        Ok(())
    }

    #[test]
    fn server_info_history_tip_check_skips_blocking_when_canonical_lock_contended()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_core::Network;
        use zinder_testkit::{
            ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations,
        };

        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
        let mut fixture =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical_reader, _wallet_reader) = fixture.take_readers()?;
        let epoch = canonical_reader.chain_epoch()?;
        let readiness_state =
            TransactionHistoryMaterializedViewReadiness::Available(MaterializedViewState {
                chain_epoch_id: epoch.id,
                tip_height: epoch.visible_tip_height,
                tip_hash: epoch.visible_tip_hash,
                revision: 1,
                coverage: Some(MaterializedViewCoverage {
                    complete_from_height: BlockHeight::new(1),
                    complete_through_height: epoch.visible_tip_height,
                    complete_through_hash: epoch.visible_tip_hash,
                }),
            });
        let shared = Arc::new(parking_lot::RwLock::new(canonical_reader));
        let source = ExplorerCanonicalSource::from_rocksdb_secondary(Arc::clone(&shared));
        assert!(transaction_history_matches_canonical_tip(
            readiness_state,
            Some(&source),
        ));

        let _write_guard = shared.write();
        assert!(!transaction_history_matches_canonical_tip(
            readiness_state,
            Some(&source),
        ));
        Ok(())
    }

    #[test]
    fn a_store_attached_while_serving_reaches_every_clone_and_refuses_a_spanning_response()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempdir()?;
        let store =
            MaterializedViewStore::open(directory.path(), MaterializedViewStoreOptions::default())?;
        let serving = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
            network: zinder_core::Network::ZcashRegtest,
        });
        let attacher = serving.clone();

        let watch = serving.views_watch();
        assert!(serving.views().is_none(), "no store is attached yet");
        assert!(attacher.attach_materialized_view_store(store.clone()));

        assert!(
            serving.views().is_some(),
            "the serving clone sees the store from its next request"
        );
        let refused = serving
            .confirm_views(watch, "BlockSummariesInRange", Ok(()))
            .err()
            .ok_or("a response that spanned the attachment must be refused")?;
        assert_eq!(refused.code(), tonic::Code::Unavailable);
        assert!(
            !attacher.attach_materialized_view_store(store),
            "a second attachment keeps the first store"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_server_info_response_that_spans_a_replay_stop_withholds_the_views()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempdir()?;
        let primary_path = directory.path().join("primary");
        let primary =
            MaterializedViewStore::open(&primary_path, MaterializedViewStoreOptions::default())?;
        let secondary = MaterializedViewStore::open_secondary(
            &primary_path,
            directory.path().join("secondary"),
            MaterializedViewStoreOptions::default(),
        )?;
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
            network: zinder_core::Network::ZcashRegtest,
        })
        .with_materialized_view_store(secondary.clone());

        // ServerInfo admits the views, reads their freshness, and then waits
        // on the upstream observation this test holds.
        let held = adapter.upstream_observation_cache.hold().await;
        let request = tokio::spawn({
            let adapter = adapter.clone();
            async move {
                adapter
                    .server_info(Request::new(ServerInfoRequest {}))
                    .await
            }
        });
        tokio::task::yield_now().await;
        primary.record_replay_stop(
            zinder_materialized_views::MaterializedViewReplayStop::TransitionReplaced,
        )?;
        secondary.try_catch_up()?;
        drop(held);

        // ServerInfo still answers, without the view parts it read across
        // the stop.
        let info = request
            .await??
            .into_inner()
            .info
            .ok_or("ServerInfo carries its info")?;
        assert_eq!(info.materialized_view_status, None);
        assert!(
            !info
                .common
                .ok_or("ServerInfo carries its common info")?
                .capabilities
                .iter()
                .any(|capability| capability == EXPLORER_BLOCK_SUMMARY_V1)
        );
        Ok(())
    }

    #[tokio::test]
    async fn transaction_history_over_views_whose_catch_up_failed_is_retryably_unavailable()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempdir()?;
        let primary_path = directory.path().join("primary");
        let options = || MaterializedViewStoreOptions {
            consumers: MaterializedViewStore::bundled_consumers(),
            ..MaterializedViewStoreOptions::default()
        };
        let primary = MaterializedViewStore::open(&primary_path, options())?;
        let secondary = MaterializedViewStore::open_secondary(
            &primary_path,
            directory.path().join("secondary"),
            options(),
        )?;
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
            network: zinder_core::Network::ZcashRegtest,
        })
        .with_materialized_view_store(secondary.clone());
        drop(primary);
        std::fs::remove_dir_all(&primary_path)?;
        assert!(secondary.try_catch_up().is_err(), "the store is gone");

        let refused = adapter
            .transaction_history(Request::new(TransactionHistoryRequest::default()))
            .await
            .err()
            .ok_or("withdrawn views must refuse the history")?;
        assert_eq!(refused.code(), tonic::Code::Unavailable);
        Ok(())
    }

    #[test]
    fn a_response_whose_secondary_caught_up_to_a_replay_stop_is_refused()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempdir()?;
        let primary_path = directory.path().join("primary");
        let primary =
            MaterializedViewStore::open(&primary_path, MaterializedViewStoreOptions::default())?;
        let secondary = MaterializedViewStore::open_secondary(
            &primary_path,
            directory.path().join("secondary"),
            MaterializedViewStoreOptions::default(),
        )?;
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
            network: zinder_core::Network::ZcashRegtest,
        })
        .with_materialized_view_store(secondary.clone());

        let watch = adapter.views_watch();
        assert!(adapter.views().is_some(), "admitted before the stop");
        primary.record_replay_stop(
            zinder_materialized_views::MaterializedViewReplayStop::TransitionReplaced,
        )?;
        secondary.try_catch_up()?;

        let refused = adapter
            .confirm_views(watch, "BlockSummariesInRange", Ok(()))
            .err()
            .ok_or("a response that spanned the stop must be refused")?;
        assert_eq!(refused.code(), tonic::Code::Unavailable);
        assert!(
            adapter.views().is_none(),
            "a stopped view is no longer admitted"
        );
        Ok(())
    }
}
