//! Serving `ChainIndex` from a `PostgreSQL` canonical store.
//!
//! A `PostgreSQL` deployment has no wallet projection and no ingest control,
//! so the query serves canonical-only pairs and reads the live mempool from
//! the writer's mempool tables: `ChainIndex`, and no `WalletIndex` route.

use std::sync::Arc;

use tokio::{net::TcpListener, task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;
use zinder_core::wire::encode_zinder_native_chain_name;
use zinder_postgres::{
    PostgresCanonicalReader as PgCanonicalReader, PostgresCanonicalSnapshot, PostgresMempoolReader,
    PostgresWriterFenceStatus,
};
use zinder_runtime::{
    ConfigError, OpsEndpointHandle, OpsServerError, Readiness, RuntimeSupervisionError,
    StartupPhase, SupervisedRuntime, SupervisedTasks, spawn_ops_endpoint_for,
};

use super::{
    QueryConfig, QueryConfigError, SERVICE, build_node_broadcast, endpoint_metadata,
    listener::{QueryListener, serve_chain_listener},
    node_poll_interval, take_first_byte_sample,
};
use crate::{
    ForwardedReadConfigSection, ForwardedReadLimit, NativeIndexGrpcAdapter,
    PostgresCanonicalFollowError, PostgresCanonicalReader, PostgresCanonicalRefresh,
    PostgresLiveMempool, QueryError, WalletQueryApi as _, WalletServingPairSlot,
    WalletServingPairUpdater, WalletServingQuery, WalletServingReadPair, WalletServingReadiness,
    open_postgres_canonical, postgres_reader_config, publish_postgres_storage_readiness,
    spawn_postgres_canonical_refresh,
};

pub(super) async fn serve_postgres_chain_index(
    query_config: QueryConfig,
    runtime: SupervisedRuntime,
    readiness: Readiness,
    listener: Option<TcpListener>,
) -> Result<(), QueryConfigError> {
    let serving_readiness = WalletServingReadiness::new(readiness.clone());
    let node_broadcast =
        build_node_broadcast(query_config.node.as_ref(), &query_config.node_fallbacks)?;
    let Some((
        ops_handle,
        OpenedChainIndexPair {
            pair_slot,
            mempool,
            refresh,
        },
    )) = open_behind_operations(&query_config, (&readiness, &serving_readiness), &runtime).await?
    else {
        return Ok(());
    };

    let forwarded_reads = ForwardedReadLimit::new(query_config.forwarded_reads);
    let (mempool, mempool_poller) = PostgresLiveMempool::spawn(mempool, runtime.stopping());
    let query = WalletServingQuery::postgres_chain_index(pair_slot, mempool)
        .with_node_broadcast(node_broadcast)
        .with_verified_cold_transactions(forwarded_reads.clone())
        .with_tree_state_replay_wait(query_config.tree_state_replay_wait)
        .with_tree_state_replay_waiters_per_slot(query_config.tree_state_replay_waiters_per_slot);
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
    let node_readiness_handle = query.spawn_node_readiness_probe(
        serving_readiness.clone(),
        node_poll_interval(&query_config),
        cancel.clone(),
    );
    let visible_height = refresh.served.chain_epoch().visible_tip_height.value();
    let refresh_handle = refresh.spawn(&query_config, &serving_readiness, cancel.clone());
    let grpc_adapter = NativeIndexGrpcAdapter::new(query, endpoint_metadata(&query_config))
        .with_traffic_readiness(readiness.clone())
        .with_shutdown(cancel)
        .with_response_compression(query_config.response_compression);
    let server = serve_chain_listener(
        &runtime,
        grpc_adapter.into_servers().chain,
        listener,
        &QueryListener::new(&query_config),
        &readiness,
    )?;
    let (forwarded_read_warnings, _stop_forwarded_read_warnings) = forwarded_reads
        .spawn_refusal_warnings(
            ForwardedReadConfigSection::Query,
            &runtime.serving_drained(),
        );

    log_query_started(&query_config, visible_height);
    start_api_phase.complete();
    StartupPhase::Ready.start().complete();
    runtime
        .supervise(
            server,
            SupervisedTasks::new()
                .with_fallible("postgres-canonical publisher", refresh_handle)
                .with("node-readiness probe", node_readiness_handle)
                .with("postgres mempool poller", mempool_poller)
                .with("forwarded-read refusal warnings", forwarded_read_warnings)
                .with_operations_endpoint(ops_handle),
            || serving_readiness.publish_shutting_down(),
        )
        .await?;
    Ok(())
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
) -> Result<Option<(Option<OpsEndpointHandle>, OpenedChainIndexPair)>, QueryConfigError> {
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
        opened = open_chain_index_pair(query_config, serving_readiness, runtime) => opened?,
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

fn log_query_started(query_config: &QueryConfig, visible_height: u32) {
    tracing::info!(
        target: "zinder::query",
        event = "query_started",
        storage_engine = "postgres",
        network = encode_zinder_native_chain_name(query_config.network),
        listen_addr = %query_config.listen_addr,
        visible_height,
        "native ChainIndex gRPC server started against PostgreSQL + segment store"
    );
}

/// The first served pair, the writer's mempool tables, and the reader that
/// refreshes the pair.
struct OpenedChainIndexPair {
    pair_slot: WalletServingPairSlot,
    mempool: PostgresMempoolReader,
    refresh: ChainIndexPairRefresh,
}

/// The reader and fence that publish each refreshed snapshot as the served
/// pair.
struct ChainIndexPairRefresh {
    pg_reader: PgCanonicalReader,
    fence: PostgresWriterFenceStatus,
    served: PostgresCanonicalSnapshot,
    pair_updater: WalletServingPairUpdater,
}

impl ChainIndexPairRefresh {
    /// Follows the store. Mempool reads refuse on their own while the writer
    /// has not certified the mempool, so the writer's lease alone decides
    /// the reader's writer dependency.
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

/// Opens the `PostgreSQL` reader and publishes its first pair and storage
/// readiness, or returns `None` when shutdown is requested first.
async fn open_chain_index_pair(
    query_config: &QueryConfig,
    serving_readiness: &WalletServingReadiness,
    runtime: &SupervisedRuntime,
) -> Result<Option<OpenedChainIndexPair>, QueryConfigError> {
    let startup_cancel = runtime.shutdown_requested();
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
    let (pg_reader, snapshot, fence) = tokio::select! {
        opened = open_postgres_canonical(
            &reader_config,
            query_config.canonical_reorg_policy,
            serving_readiness,
        ) => {
            opened.map_err(PostgresCanonicalFollowError::from)?
        }
        () = startup_cancel.cancelled() => {
            open_storage_phase.complete();
            return Ok(None);
        }
    };
    let served_epoch = snapshot.chain_epoch();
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
    open_storage_phase.complete();
    Ok(Some(OpenedChainIndexPair {
        pair_slot,
        mempool: pg_reader.mempool_reader(),
        refresh: ChainIndexPairRefresh {
            pg_reader,
            fence,
            served: snapshot,
            pair_updater,
        },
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
