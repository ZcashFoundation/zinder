//! Serving `ChainIndex` from a `PostgreSQL` canonical store.
//!
//! A `PostgreSQL` deployment has no wallet projection and no ingest control,
//! so the query serves canonical-only pairs: `ChainIndex` without transaction
//! lookup or mempool reads, and no `WalletIndex` route.

use std::sync::Arc;

use tokio::{net::TcpListener, time::Instant};
use tokio_util::sync::CancellationToken;
use zinder_core::wire::encode_zinder_native_chain_name;
use zinder_postgres::{
    PostgresCanonicalReader as PgCanonicalReader, PostgresCanonicalSnapshot,
    PostgresWriterFenceStatus,
};
use zinder_runtime::{
    ConfigError, OpsEndpointHandle, OpsServerError, Readiness, RuntimeSupervisionError,
    StartupPhase, SupervisedRuntime, SupervisedTasks, spawn_ops_endpoint_for,
};

use super::{
    QueryConfig, QueryConfigError, SERVICE, build_node_broadcast, endpoint_metadata,
    listener::{QueryListener, serve_chain_listener},
    node_poll_interval,
};
use crate::{
    NativeIndexGrpcAdapter, PostgresCanonicalFollowError, PostgresCanonicalReader,
    PostgresCanonicalRefresh, QueryError, WalletQueryApi as _, WalletServingPairSlot,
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
            pg_reader,
            fence,
            served,
            pair_slot,
            pair_updater,
        },
    )) = open_behind_operations(&query_config, (&readiness, &serving_readiness), &runtime).await?
    else {
        return Ok(());
    };

    let query = WalletServingQuery::chain_index_only(pair_slot)
        .with_node_broadcast(node_broadcast)
        .with_tree_state_replay_wait(query_config.tree_state_replay_wait)
        .with_tree_state_replay_waiters_per_slot(query_config.tree_state_replay_waiters_per_slot);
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
    let visible_height = served.chain_epoch().visible_tip_height.value();
    let refresh_handle = spawn_postgres_canonical_refresh(
        pg_reader,
        serving_readiness.clone(),
        PostgresCanonicalRefresh {
            serving_slot: Some(pair_updater.clone()),
            ..chain_refresh(&query_config, served, &fence, cancel.clone())
        },
        publish_to_slot(pair_updater),
    );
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

    tracing::info!(
        target: "zinder::query",
        event = "query_started",
        storage_engine = "postgres",
        network = encode_zinder_native_chain_name(query_config.network),
        listen_addr = %query_config.listen_addr,
        visible_height,
        "native ChainIndex gRPC server started against PostgreSQL + segment store"
    );
    start_api_phase.complete();
    StartupPhase::Ready.start().complete();
    runtime
        .supervise(
            server,
            SupervisedTasks::new()
                .with_fallible("postgres-canonical publisher", refresh_handle)
                .with("node-readiness probe", node_readiness_handle)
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

/// How the reader follows the store. It serves no mempool, so the writer's
/// lease alone decides its writer dependency.
fn chain_refresh(
    query_config: &QueryConfig,
    served: PostgresCanonicalSnapshot,
    fence: &PostgresWriterFenceStatus,
    cancel: CancellationToken,
) -> PostgresCanonicalRefresh {
    PostgresCanonicalRefresh {
        served,
        last_active_lease_at: fence.lease_active.then(Instant::now),
        catchup_interval: query_config.storage.secondary_catchup_interval,
        staleness_ceiling: query_config.storage.serving_pair_staleness_ceiling,
        requires_mempool_heartbeat: false,
        cancel,
        serving_slot: None,
    }
}

/// The first served pair, with the reader and fence that refresh it.
struct OpenedChainIndexPair {
    pg_reader: PgCanonicalReader,
    fence: PostgresWriterFenceStatus,
    served: PostgresCanonicalSnapshot,
    pair_slot: WalletServingPairSlot,
    pair_updater: WalletServingPairUpdater,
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
        query_config.canonical_reorg_policy,
        query_config.storage.expected_raw_blob_retention,
    )?;
    let (pg_reader, snapshot, fence) = tokio::select! {
        opened = open_postgres_canonical(&reader_config, serving_readiness) => {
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
        pg_reader,
        fence,
        served: snapshot,
        pair_slot,
        pair_updater,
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
