//! Serving `ChainIndex` (and `WalletIndex` when configured) from a
//! `PostgreSQL` canonical store and optional `PostgreSQL` wallet projection.
//!
//! A `PostgreSQL` deployment uses no `IngestControl`, reading the live mempool
//! from the writer's mempool tables. When a wallet projection is configured, the
//! runtime converges canonical and wallet snapshots at the wallet's `READY`
//! epoch `E_w` via [`crate::open_postgres_wallet_serving_pair`] and
//! [`crate::spawn_postgres_wallet_refresh`], and mounts both `ChainIndex` and
//! `WalletIndex` on the listener.

use std::sync::Arc;

use tokio::{net::TcpListener, task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;
use zinder_core::wire::encode_zinder_native_chain_name;
use zinder_postgres::{
    PostgresCanonicalReader as PgCanonicalReader, PostgresCanonicalSnapshot, PostgresMempoolReader,
    PostgresWalletSnapshot, PostgresWriterFenceStatus,
};
use zinder_runtime::{
    ConfigError, OpsEndpointHandle, OpsServerError, Readiness, RuntimeSupervisionError,
    StartupPhase, SupervisedRuntime, SupervisedTasks, spawn_ops_endpoint_for,
};

use super::{
    QueryConfig, QueryConfigError, SERVICE, build_node_broadcast, endpoint_metadata,
    listener::{QueryListener, bind_before_traffic, serve_listener},
    node_poll_interval, take_first_byte_sample,
};
use crate::{
    ForwardedReadConfigSection, ForwardedReadLimit, NativeIndexGrpcAdapter,
    OpenedPostgresWalletPair, PostgresCanonicalFollowError, PostgresCanonicalReader,
    PostgresCanonicalRefresh, PostgresLiveMempool, PostgresWalletFollowError,
    PostgresWalletFollowPolicy, PostgresWalletRefresh, QueryError, WalletQueryApi as _,
    WalletServingPairSlot, WalletServingPairUpdater, WalletServingQuery, WalletServingReadPair,
    WalletServingReadiness, build_postgres_pool_config, open_postgres_canonical,
    open_postgres_wallet_serving_pair, postgres_reader_config, publish_postgres_storage_readiness,
    spawn_postgres_canonical_refresh, spawn_postgres_wallet_refresh,
};

pub(super) async fn serve_postgres_query(
    query_config: QueryConfig,
    runtime: SupervisedRuntime,
    readiness: Readiness,
    listener: Option<TcpListener>,
) -> Result<(), QueryConfigError> {
    let has_wallet = query_config
        .postgres
        .as_deref()
        .is_some_and(|postgres| postgres.wallet_reader.is_some());
    let serving_readiness = postgres_readiness(has_wallet, &readiness);
    let node_broadcast =
        build_node_broadcast(query_config.node.as_ref(), &query_config.node_fallbacks)?;
    let Some((ops_handle, opened)) =
        open_behind_operations(&query_config, (&readiness, &serving_readiness), &runtime).await?
    else {
        return Ok(());
    };

    let forwarded_reads = ForwardedReadLimit::new(query_config.forwarded_reads);
    let (mempool, mempool_poller) = PostgresLiveMempool::spawn(opened.mempool, runtime.stopping());
    let query = build_postgres_query(
        has_wallet,
        opened.pair_slot,
        mempool,
        &query_config,
        (node_broadcast, forwarded_reads.clone()),
    );
    // `/healthz` keeps the capabilities advertised here, so a store without
    // transaction bodies takes its first archive sample of the byte node
    // before advertising them. `ServerInfo` follows later samples.
    if !take_first_byte_sample(
        query.refresh_transaction_byte_evidence(),
        &runtime.shutdown_requested(),
    )
    .await
    {
        return Ok(());
    }
    let start_api_phase = StartupPhase::StartApi.start();
    if let Some(ops_handle) = &ops_handle {
        ops_handle
            .advertise_capabilities(query.native_endpoint_capabilities().shared_identifiers());
    }
    let cancel = runtime.stopping();
    let (incoming, node_readiness_handle) =
        bind_before_traffic(listener, query_config.listen_addr, || {
            query.spawn_node_readiness_probe(
                serving_readiness.clone(),
                node_poll_interval(&query_config),
                cancel.clone(),
            )
        })
        .await?;
    let server = build_postgres_grpc_server(
        query,
        &query_config,
        &runtime,
        (&readiness, has_wallet),
        incoming,
    )?;
    let (forwarded_read_warnings, _stop_forwarded_read_warnings) = forwarded_reads
        .spawn_refusal_warnings(
            ForwardedReadConfigSection::Query,
            &runtime.serving_drained(),
        );

    log_query_started(&query_config, opened.visible_height, has_wallet);
    start_api_phase.complete();
    StartupPhase::Ready.start().complete();

    let tasks = SupervisedTasks::new()
        .with("node-readiness probe", node_readiness_handle)
        .with("postgres mempool poller", mempool_poller)
        .with("forwarded-read refusal warnings", forwarded_read_warnings)
        .with_operations_endpoint(ops_handle);
    let tasks = opened
        .refresh
        .register_with(tasks, &query_config, &serving_readiness, cancel);
    runtime
        .supervise(server, tasks, || serving_readiness.publish_shutting_down())
        .await?;
    Ok(())
}

fn postgres_readiness(has_wallet: bool, readiness: &Readiness) -> WalletServingReadiness {
    if has_wallet {
        WalletServingReadiness::for_postgres(readiness.clone())
    } else {
        WalletServingReadiness::new(readiness.clone())
    }
}

type PostgresQuery = WalletServingQuery<
    Option<crate::OrderedBroadcaster<zinder_source::ZebraJsonRpcSource>>,
    PostgresLiveMempool,
>;

fn build_postgres_query(
    has_wallet: bool,
    pair_slot: WalletServingPairSlot,
    mempool: PostgresLiveMempool,
    query_config: &QueryConfig,
    (node_broadcast, forwarded_reads): (
        Option<crate::OrderedBroadcaster<zinder_source::ZebraJsonRpcSource>>,
        ForwardedReadLimit,
    ),
) -> PostgresQuery {
    let base_query = if has_wallet {
        WalletServingQuery::postgres_wallet_index(pair_slot, mempool)
    } else {
        WalletServingQuery::postgres_chain_index(pair_slot, mempool)
    };
    base_query
        .with_node_broadcast(node_broadcast)
        .with_verified_cold_transactions(forwarded_reads)
        .with_tree_state_replay_wait(query_config.tree_state_replay_wait)
        .with_tree_state_replay_waiters_per_slot(query_config.tree_state_replay_waiters_per_slot)
}

fn build_postgres_grpc_server(
    query: PostgresQuery,
    query_config: &QueryConfig,
    runtime: &SupervisedRuntime,
    (readiness, has_wallet): (&Readiness, bool),
    incoming: TcpListener,
) -> Result<
    std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<()>> + Send>>,
    QueryConfigError,
> {
    let grpc_adapter = NativeIndexGrpcAdapter::new(query, endpoint_metadata(query_config))
        .with_traffic_readiness(readiness.clone())
        .with_shutdown(runtime.stopping())
        .with_response_compression(query_config.response_compression);
    let servers = grpc_adapter.into_servers();
    serve_listener(
        runtime,
        (servers.chain, has_wallet.then_some(servers.wallet)),
        incoming,
        &QueryListener::new(query_config),
        readiness,
    )
    .map_err(Into::into)
}

/// Binds the operational endpoint, then opens the store.
///
/// The writer can take hours to construct the store, so `/healthz` answers
/// and `/readyz` reports the startup state while the reader waits. The
/// endpoint advertises no capabilities until the first snapshot is served.
async fn open_behind_operations(
    query_config: &QueryConfig,
    (readiness, serving_readiness): (&Readiness, &WalletServingReadiness),
    runtime: &SupervisedRuntime,
) -> Result<Option<(Option<OpsEndpointHandle>, OpenedPostgresPair)>, QueryConfigError> {
    let mut ops_handle = spawn_ops_endpoint_for(
        SERVICE.name,
        query_config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(query_config.network),
        readiness.clone(),
        Arc::from([]),
    )
    .await?;
    let opened = tokio::select! {
        opened = open_postgres_pair(query_config, serving_readiness, runtime) => opened?,
        stopped = operations_stopped(ops_handle.as_mut()) => {
            stopped?;
            return Err(RuntimeSupervisionError::TaskStopped { task: "operations endpoint" }.into());
        }
    };
    Ok(opened.map(|pair| (ops_handle, pair)))
}

async fn operations_stopped(handle: Option<&mut OpsEndpointHandle>) -> Result<(), OpsServerError> {
    match handle {
        Some(handle) => handle.wait().await,
        None => std::future::pending().await,
    }
}

fn log_query_started(query_config: &QueryConfig, visible_height: u32, has_wallet: bool) {
    let services = if has_wallet {
        "native ChainIndex and WalletIndex gRPC server started against PostgreSQL + segment store"
    } else {
        "native ChainIndex gRPC server started against PostgreSQL + segment store"
    };
    tracing::info!(
        target: "zinder::query",
        event = "query_started",
        storage_engine = "postgres",
        has_wallet,
        network = encode_zinder_native_chain_name(query_config.network),
        listen_addr = %query_config.listen_addr,
        visible_height,
        "{services}"
    );
}

/// The first served pair, the writer's mempool tables, and the refresh driver.
struct OpenedPostgresPair {
    pair_slot: WalletServingPairSlot,
    mempool: PostgresMempoolReader,
    visible_height: u32,
    refresh: PostgresPairRefresh,
}

enum PostgresPairRefresh {
    CanonicalOnly(ChainIndexPairRefresh),
    Wallet(WalletPairRefresh),
}

impl PostgresPairRefresh {
    fn register_with(
        self,
        tasks: SupervisedTasks,
        query_config: &QueryConfig,
        serving_readiness: &WalletServingReadiness,
        cancel: CancellationToken,
    ) -> SupervisedTasks {
        match self {
            Self::CanonicalOnly(refresh) => tasks.with_fallible(
                "postgres-canonical publisher",
                refresh.spawn(query_config, serving_readiness, cancel),
            ),
            Self::Wallet(refresh) => tasks.with_fallible(
                "postgres-wallet-pair publisher",
                refresh.spawn(query_config, serving_readiness, cancel),
            ),
        }
    }
}

/// The reader and fence that publish each refreshed canonical-only snapshot as
/// the served pair.
struct ChainIndexPairRefresh {
    pg_reader: PgCanonicalReader,
    fence: PostgresWriterFenceStatus,
    served: PostgresCanonicalSnapshot,
    pair_updater: WalletServingPairUpdater,
}

impl ChainIndexPairRefresh {
    fn spawn(
        self,
        query_config: &QueryConfig,
        serving_readiness: &WalletServingReadiness,
        cancel: CancellationToken,
    ) -> JoinHandle<Result<(), PostgresCanonicalFollowError>> {
        spawn_postgres_canonical_refresh(
            self.pg_reader,
            serving_readiness.clone(),
            PostgresCanonicalRefresh {
                served: self.served,
                last_active_lease_at: self.fence.lease_active.then(Instant::now),
                catchup_interval: query_config.storage.secondary_catchup_interval,
                staleness_ceiling: query_config.storage.serving_pair_staleness_ceiling,
                requires_mempool_heartbeat: false,
                cancel,
                serving_slot: Some(self.pair_updater.clone()),
            },
            publish_to_slot(self.pair_updater),
        )
    }
}

/// The readers and fence that converge and publish canonical+wallet pairs.
struct WalletPairRefresh {
    pg_reader: PgCanonicalReader,
    wallet_snapshot: PostgresWalletSnapshot,
    head_fence: PostgresWriterFenceStatus,
    attestation_deadline: Option<Instant>,
    pair_updater: WalletServingPairUpdater,
}

impl WalletPairRefresh {
    fn spawn(
        self,
        query_config: &QueryConfig,
        serving_readiness: &WalletServingReadiness,
        cancel: CancellationToken,
    ) -> JoinHandle<Result<(), PostgresWalletFollowError>> {
        spawn_postgres_wallet_refresh(
            serving_readiness.clone(),
            PostgresWalletRefresh {
                canonical_reader: self.pg_reader,
                wallet_snapshot: self.wallet_snapshot,
                head_fence: self.head_fence,
                attestation_deadline: self.attestation_deadline,
                policy: wallet_follow_policy(query_config),
                cancel,
                serving_slot: self.pair_updater,
            },
        )
    }
}

const fn wallet_follow_policy(query_config: &QueryConfig) -> PostgresWalletFollowPolicy {
    PostgresWalletFollowPolicy {
        catchup_interval: query_config.storage.secondary_catchup_interval,
        replica_lag_threshold_chain_epochs: query_config
            .storage
            .secondary_replica_lag_threshold_chain_epochs,
        staleness_ceiling: query_config.storage.serving_pair_staleness_ceiling,
    }
}

/// Opens the `PostgreSQL` reader(s) and publishes the first pair and storage
/// readiness, or returns `None` when shutdown is requested first.
async fn open_postgres_pair(
    query_config: &QueryConfig,
    serving_readiness: &WalletServingReadiness,
    runtime: &SupervisedRuntime,
) -> Result<Option<OpenedPostgresPair>, QueryConfigError> {
    let open_storage_phase = StartupPhase::OpenStorage.start();
    let postgres = query_config
        .postgres
        .as_deref()
        .ok_or(ConfigError::MissingField {
            field: "storage.postgres.read_url",
        })?;
    let reader_config = postgres_reader_config(
        query_config.network,
        &postgres.reader,
        &postgres.segment_store,
        &query_config.canonical_requirements(),
    )?;
    let opened = if let Some(wallet_settings) = &postgres.wallet_reader {
        open_wallet_pair(
            query_config,
            &reader_config,
            wallet_settings,
            serving_readiness,
            runtime,
        )
        .await?
    } else {
        open_canonical_pair(query_config, &reader_config, serving_readiness, runtime).await?
    };
    open_storage_phase.complete();
    Ok(opened)
}

async fn open_wallet_pair(
    query_config: &QueryConfig,
    reader_config: &zinder_postgres::PostgresReaderConfig,
    wallet_settings: &zinder_runtime::ResolvedPostgresPoolSettings,
    serving_readiness: &WalletServingReadiness,
    runtime: &SupervisedRuntime,
) -> Result<Option<OpenedPostgresPair>, QueryConfigError> {
    let startup_cancel = runtime.shutdown_requested();
    let wallet_pool = build_postgres_pool_config(wallet_settings);
    let policy = wallet_follow_policy(query_config);
    let OpenedPostgresWalletPair {
        canonical_reader,
        wallet_snapshot,
        pair,
        canonical_head: _,
        head_fence,
        attestation_deadline,
    } = tokio::select! {
        opened = open_postgres_wallet_serving_pair(
            reader_config,
            &wallet_pool,
            query_config.canonical_reorg_policy,
            policy,
            serving_readiness,
        ) => opened?,
        () = startup_cancel.cancelled() => return Ok(None),
    };
    let visible_height = pair.chain_epoch().visible_tip_height.value();
    let mempool = canonical_reader.mempool_reader();
    let (pair_slot, pair_updater) =
        WalletServingPairSlot::with_updater(pair, query_config.epoch_pin_retention);
    Ok(Some(OpenedPostgresPair {
        pair_slot,
        mempool,
        visible_height,
        refresh: PostgresPairRefresh::Wallet(WalletPairRefresh {
            pg_reader: canonical_reader,
            wallet_snapshot,
            head_fence,
            attestation_deadline,
            pair_updater,
        }),
    }))
}

async fn open_canonical_pair(
    query_config: &QueryConfig,
    reader_config: &zinder_postgres::PostgresReaderConfig,
    serving_readiness: &WalletServingReadiness,
    runtime: &SupervisedRuntime,
) -> Result<Option<OpenedPostgresPair>, QueryConfigError> {
    let startup_cancel = runtime.shutdown_requested();
    let (pg_reader, snapshot, fence) = tokio::select! {
        opened = open_postgres_canonical(
            reader_config,
            query_config.canonical_reorg_policy,
            serving_readiness,
        ) => {
            opened.map_err(PostgresCanonicalFollowError::from)?
        }
        () = startup_cancel.cancelled() => return Ok(None),
    };
    let served_epoch = snapshot.chain_epoch();
    let visible_height = served_epoch.visible_tip_height.value();
    let (pair_slot, pair_updater) = WalletServingPairSlot::with_updater(
        canonical_only_pair(snapshot.clone())?,
        query_config.epoch_pin_retention,
    );
    serving_readiness
        .runtime_readiness()
        .set_served_chain_epoch(&served_epoch);
    publish_postgres_storage_readiness(
        serving_readiness,
        &fence,
        query_config.storage.serving_pair_staleness_ceiling,
        None,
    )
    .await;
    Ok(Some(OpenedPostgresPair {
        pair_slot,
        mempool: pg_reader.mempool_reader(),
        visible_height,
        refresh: PostgresPairRefresh::CanonicalOnly(ChainIndexPairRefresh {
            pg_reader,
            fence,
            served: snapshot,
            pair_updater,
        }),
    }))
}

fn canonical_only_pair(
    snapshot: PostgresCanonicalSnapshot,
) -> Result<Arc<WalletServingReadPair>, QueryError> {
    WalletServingReadPair::canonical_only(Arc::new(PostgresCanonicalReader::new(snapshot)))
        .map(Arc::new)
}

/// Serves each refreshed snapshot as the slot's current pair.
fn publish_to_slot(
    updater: WalletServingPairUpdater,
) -> impl FnMut(PostgresCanonicalSnapshot) -> Result<(), PostgresCanonicalFollowError> + Send + 'static
{
    move |snapshot| {
        let pair = canonical_only_pair(snapshot).map_err(PostgresCanonicalFollowError::Publish)?;
        let _released = updater.publish(pair)?;
        Ok(())
    }
}
