//! PostgreSQL + object-storage canonical serving composition for lightwalletd.

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use tokio::{net::TcpListener, sync::watch, task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHash, ChainEpochId, wire::encode_zinder_native_chain_name};
use zinder_postgres::{
    PostgresCanonicalReader as PgCanonicalReader, PostgresCanonicalSnapshot, PostgresReaderConfig,
    PostgresStoreError, PostgresWriterFenceStatus,
};
use zinder_query::{
    ForwardedReadLimit, PostgresCanonicalReader, ServedCanonicalReader, build_postgres_pool_config,
    build_segment_blob_store,
};
use zinder_runtime::{
    ConfigError, Readiness, ReadinessCause, ReadinessInput, ReadinessState, RuntimeService,
    StartupPhase, SupervisedRuntime, SupervisedTasks, spawn_ops_endpoint_for,
};
use zinder_source::{DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS, NodeSource as _, ZebraJsonRpcSource};
use zinder_store::RawBlobRetention;

use super::{
    LightwalletdConfig, LightwalletdConfigError, configured_ping, configured_tip_wait,
    light_wallet_serving::{LightWalletServingError, LightWalletServingReadiness},
    listener,
};
use crate::{
    CanonicalReaderSlot, LightwalletdGrpcAdapter, NodeTipWitness, WatchTipChangeWatcher,
    mempool::PostgresMempoolSurface,
};

const OPEN_RETRY_INTERVAL: Duration = Duration::from_millis(250);

type GrpcServer = Pin<Box<dyn Future<Output = Result<(), std::io::Error>> + Send>>;

/// Runs light-wallet compatibility serving against PostgreSQL + object storage.
pub(super) async fn run_postgres_canonical(
    config: LightwalletdConfig,
    runtime: SupervisedRuntime,
    readiness: Readiness,
    handle_signals: bool,
) -> Result<(), LightwalletdConfigError> {
    let source = admit_light_wallet_source(&config)?;
    let serving_readiness = LightWalletServingReadiness::new(readiness.clone());
    let start_api_phase = StartupPhase::StartApi.start();
    let open_storage_phase = StartupPhase::OpenStorage.start();
    let cancel = runtime.stopping();
    let (pg_reader, initial_snapshot, initial_fence) =
        open_initial_postgres_reader(&config, &serving_readiness, &cancel).await?;
    let initial_epoch = initial_snapshot.chain_epoch();
    let pg_reader_view = Arc::new(PostgresCanonicalReader::new(initial_snapshot));
    let slot = CanonicalReaderSlot::new(ServedCanonicalReader::Postgres(pg_reader_view));
    serving_readiness
        .runtime()
        .set_served_chain_epoch(&initial_epoch);
    let mut last_active_lease_at = None;
    publish_pg_storage_readiness(
        &serving_readiness,
        &initial_fence,
        &mut last_active_lease_at,
        config.storage.serving_pair_staleness_ceiling,
    );
    publish_pg_mempool_readiness(&pg_reader.mempool_reader(), &serving_readiness).await;
    open_storage_phase.complete();

    let (incoming, listen_addr) = listener::bind(config.listen_addr)?;
    let ops_handle = spawn_ops_endpoint_for(
        RuntimeService::CompatLightwalletd,
        config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(config.network),
        serving_readiness.runtime(),
        Arc::from([]),
    )
    .await?;
    let _signal_handle = handle_signals.then(|| runtime.request_shutdown_on_terminating_signal());

    let (tip_tx, tip_rx) = watch::channel(initial_epoch.id.value());
    let poll_interval = node_poll_interval(&config);
    let node_tip_witness = NodeTipWitness::for_poll_interval(poll_interval);

    let (server, tasks) = build_server_and_tasks(
        &config,
        (&runtime, &readiness, &serving_readiness, incoming),
        (
            slot,
            pg_reader,
            (initial_epoch.id, initial_epoch.visible_tip_hash),
            last_active_lease_at,
        ),
        (source, poll_interval, tip_tx, tip_rx),
        (node_tip_witness, ops_handle, cancel),
    )?;

    log_postgres_compat_started(
        &config,
        listen_addr,
        initial_epoch.visible_tip_height.value(),
    );
    start_api_phase.complete();
    StartupPhase::Ready.start().complete();
    let outcome = runtime
        .supervise(server, tasks, || serving_readiness.publish_shutting_down())
        .await;
    tracing::info!(
        target: "zinder::compat_lightwalletd",
        event = "compat_stopped",
        serving = config.serving.as_str(),
        storage_engine = "postgres",
        "lightwalletd-compatible gRPC server stopped"
    );
    Ok(outcome?)
}

#[allow(
    clippy::too_many_arguments,
    reason = "server builder wires adapter, publisher task, node witness, and ops handle once"
)]
fn build_server_and_tasks(
    config: &LightwalletdConfig,
    (runtime, readiness, serving_readiness, incoming): (
        &SupervisedRuntime,
        &Readiness,
        &LightWalletServingReadiness,
        TcpListener,
    ),
    (slot, pg_reader, initial_epoch_key, last_active_lease_at): (
        CanonicalReaderSlot,
        PgCanonicalReader,
        (ChainEpochId, BlockHash),
        Option<Instant>,
    ),
    (source, poll_interval, tip_tx, tip_rx): (
        ZebraJsonRpcSource,
        Duration,
        watch::Sender<u64>,
        watch::Receiver<u64>,
    ),
    (node_tip_witness, ops_handle, cancel): (
        NodeTipWitness,
        Option<zinder_runtime::OpsEndpointHandle>,
        CancellationToken,
    ),
) -> Result<(GrpcServer, SupervisedTasks), LightwalletdConfigError> {
    let mempool_reader = pg_reader.mempool_reader();
    let publisher_handle = spawn_postgres_refresh_task(
        pg_reader,
        slot.clone(),
        serving_readiness.clone(),
        tip_tx,
        RefreshTaskParams {
            last_epoch_key: initial_epoch_key,
            last_active_lease_at,
            catchup_interval: config.storage.secondary_catchup_interval,
            staleness_ceiling: config.storage.serving_pair_staleness_ceiling,
            cancel: cancel.clone(),
        },
    );
    let adapter = LightwalletdGrpcAdapter::for_light_wallet(
        slot,
        source.clone(),
        config.tree_state_replay_wait,
        config.tree_state_replay_waiters_per_slot,
        ForwardedReadLimit::new(config.forwarded_reads),
    )
    .with_max_concurrent_block_range_streams(config.max_concurrent_block_range_streams)
    .with_stale_tip_limit(config.stale_tip_limit)
    .with_tip_wait(configured_tip_wait(config, &cancel))
    .with_node_tip_witness(node_tip_witness.clone())
    .with_ping(configured_ping(config, &cancel))
    .with_response_compression(config.response_compression)
    .with_mempool_surface(Arc::new(PostgresMempoolSurface::new(mempool_reader)))
    .with_tip_change_watcher(Arc::new(WatchTipChangeWatcher::new(tip_rx)));
    let node_probe = adapter.spawn_node_readiness_probe(
        serving_readiness.dependencies(),
        poll_interval,
        cancel.clone(),
    );
    let witness_task =
        spawn_direct_node_tip_witness(source, node_tip_witness, poll_interval, cancel);
    let tasks = SupervisedTasks::new()
        .with_fallible("postgres-canonical publisher", publisher_handle)
        .with("light-wallet node probe", node_probe)
        .with("node-tip witness", witness_task)
        .with_operations_endpoint(ops_handle);
    Ok((
        listener::serve(runtime, adapter.into_server(), incoming, config, readiness)?,
        tasks,
    ))
}

fn admit_light_wallet_source(
    config: &LightwalletdConfig,
) -> Result<ZebraJsonRpcSource, LightwalletdConfigError> {
    if config.serving != super::CompatServing::LightWallet {
        return Err(ConfigError::invalid(
            "storage.engine = \"postgres\" requires compat.serving = \"light-wallet\"",
        )
        .into());
    }
    let target = config
        .broadcaster
        .as_ref()
        .ok_or_else(|| ConfigError::invalid("light-wallet serving requires [node]"))?;
    let source = ZebraJsonRpcSource::from_node_target(target)
        .map_err(|error| LightwalletdConfigError::Source(Box::new(error)))?;
    Ok(source)
}

fn node_poll_interval(config: &LightwalletdConfig) -> Duration {
    config
        .broadcaster
        .as_ref()
        .and_then(|target| target.health.as_ref())
        .map_or_else(
            || Duration::from_millis(DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS),
            |health| health.poll_interval,
        )
}

async fn open_initial_postgres_reader(
    config: &LightwalletdConfig,
    serving_readiness: &LightWalletServingReadiness,
    cancel: &CancellationToken,
) -> Result<
    (
        PgCanonicalReader,
        PostgresCanonicalSnapshot,
        PostgresWriterFenceStatus,
    ),
    LightwalletdConfigError,
> {
    let pg_settings = config
        .postgres_reader
        .as_ref()
        .ok_or(ConfigError::MissingField {
            field: "storage.postgres.read_url",
        })?;
    let seg_settings = config
        .segment_store
        .as_ref()
        .ok_or(ConfigError::MissingField {
            field: "storage.segment_store.backend",
        })?;
    let pool_cfg = build_postgres_pool_config(pg_settings);
    let blob_store = build_segment_blob_store(seg_settings)?;
    let mut reader_cfg = PostgresReaderConfig::new(pool_cfg, blob_store, config.network);
    reader_cfg.min_reorg_window_blocks = config.canonical_reorg_policy.reorg_window_blocks();
    reader_cfg.require_raw_blobs =
        config.storage.expected_raw_blob_retention != RawBlobRetention::None;

    let deadline = tokio::time::Instant::now() + config.storage.initial_catchup_timeout;
    loop {
        match cancel
            .run_until_cancelled(PgCanonicalReader::open(reader_cfg.clone()))
            .await
        {
            None => {
                return Err(LightwalletdConfigError::LightWalletServing(
                    LightWalletServingError::Runtime(
                        "cancelled while waiting for READY PostgreSQL canonical store".to_owned(),
                    ),
                ));
            }
            Some(Ok(opened)) => return Ok(opened),
            Some(Err(PostgresStoreError::StoreNotReady { .. }))
                if tokio::time::Instant::now() < deadline =>
            {
                serving_readiness.publish_storage(ReadinessState::syncing(None, None, None));
                if cancel
                    .run_until_cancelled(tokio::time::sleep(OPEN_RETRY_INTERVAL))
                    .await
                    .is_none()
                {
                    return Err(LightwalletdConfigError::LightWalletServing(
                        LightWalletServingError::Runtime(
                            "cancelled while waiting for READY PostgreSQL canonical store"
                                .to_owned(),
                        ),
                    ));
                }
            }
            Some(Err(error)) => return Err(LightwalletdConfigError::PostgresStore(error)),
        }
    }
}

struct RefreshTaskParams {
    last_epoch_key: (ChainEpochId, BlockHash),
    last_active_lease_at: Option<Instant>,
    catchup_interval: Duration,
    staleness_ceiling: Duration,
    cancel: CancellationToken,
}

impl RefreshTaskParams {
    async fn within_attestation<T>(
        &mut self,
        readiness: &LightWalletServingReadiness,
        work: impl Future<Output = T>,
    ) -> Option<T> {
        let deadline = self
            .last_active_lease_at
            .and_then(|last_active| last_active.checked_add(self.staleness_ceiling));
        let Some(deadline) = deadline else {
            return self.cancel.run_until_cancelled(work).await;
        };
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => None,
            () = tokio::time::sleep_until(deadline) => {
                self.last_active_lease_at = None;
                readiness.publish_storage(ReadinessState::not_ready(ReadinessCause::WriterStatusUnavailable));
                None
            }
            outcome = work => Some(outcome),
        }
    }
}

fn spawn_postgres_refresh_task(
    pg_reader: PgCanonicalReader,
    slot: CanonicalReaderSlot,
    serving_readiness: LightWalletServingReadiness,
    tip_tx: watch::Sender<u64>,
    mut params: RefreshTaskParams,
) -> JoinHandle<Result<(), LightwalletdConfigError>> {
    tokio::spawn(async move {
        let mempool_reader = pg_reader.mempool_reader();
        let interval = params.catchup_interval.min(params.staleness_ceiling / 2);
        while !params.cancel.is_cancelled() {
            let refresh = Box::pin(async {
                tokio::time::sleep(interval).await;
                pg_reader.refresh_snapshot().await
            });
            let Some(refreshed) = params.within_attestation(&serving_readiness, refresh).await
            else {
                continue;
            };
            match refreshed {
                Ok((snapshot, fence)) => {
                    let epoch = snapshot.chain_epoch();
                    let epoch_key = (epoch.id, epoch.visible_tip_hash);
                    if epoch_key != params.last_epoch_key {
                        params.last_epoch_key = epoch_key;
                        let pg_reader_view = Arc::new(PostgresCanonicalReader::new(snapshot));
                        let _retired =
                            slot.publish(ServedCanonicalReader::Postgres(pg_reader_view));
                        let _ = tip_tx.send(epoch.id.value());
                        serving_readiness.runtime().set_served_chain_epoch(&epoch);
                    }
                    publish_pg_storage_readiness(
                        &serving_readiness,
                        &fence,
                        &mut params.last_active_lease_at,
                        params.staleness_ceiling,
                    );
                    params
                        .within_attestation(
                            &serving_readiness,
                            publish_pg_mempool_readiness(&mempool_reader, &serving_readiness),
                        )
                        .await;
                }
                Err(error) if error.is_fatal_for_reader() => {
                    serving_readiness
                        .publish_storage(ReadinessState::not_ready(ReadinessCause::SchemaMismatch));
                    return Err(LightwalletdConfigError::PostgresStore(error));
                }
                Err(error) => {
                    tracing::warn!(
                        target: "zinder::compat_lightwalletd",
                        event = "postgres_canonical_refresh_failed",
                        %error,
                        "PostgreSQL canonical snapshot refresh failed"
                    );
                    serving_readiness.publish_storage(ReadinessState::not_ready(
                        ReadinessCause::StorageUnavailable,
                    ));
                }
            }
        }
        Ok(())
    })
}

async fn publish_pg_mempool_readiness(
    mempool_reader: &zinder_postgres::PostgresMempoolReader,
    serving_readiness: &LightWalletServingReadiness,
) {
    let mempool_cause = match mempool_reader.live_heartbeat_age().await {
        Ok(Some(_)) => ReadinessCause::Ready,
        Ok(None) | Err(_) => ReadinessCause::IngestControlUnavailable,
    };
    serving_readiness
        .dependencies()
        .canonical_admission()
        .publish_input(ReadinessInput::IngestControl, mempool_cause);
}

fn publish_pg_storage_readiness(
    serving_readiness: &LightWalletServingReadiness,
    fence: &PostgresWriterFenceStatus,
    last_active_lease_at: &mut Option<Instant>,
    staleness_ceiling: Duration,
) {
    let cause = ReadinessCause::observe_postgres_writer_lease(
        last_active_lease_at,
        fence.lease_active,
        staleness_ceiling,
        Instant::now(),
    );
    let visible_height = cause
        .permits_traffic()
        .then(|| fence.epoch.visible_tip_height.value());
    serving_readiness.publish_storage(ReadinessState {
        cause,
        current_height: visible_height,
        target_height: visible_height,
        phase: None,
    });
}

fn spawn_direct_node_tip_witness(
    source: ZebraJsonRpcSource,
    witness: NodeTipWitness,
    poll_interval: Duration,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let observed = source.tip_id().await.ok().map(|block| block.height);
            witness.observe(observed);
            if cancel
                .run_until_cancelled(tokio::time::sleep(poll_interval))
                .await
                .is_none()
            {
                return;
            }
        }
    })
}

fn log_postgres_compat_started(
    config: &LightwalletdConfig,
    listen_addr: std::net::SocketAddr,
    visible_height: u32,
) {
    tracing::info!(
        target: "zinder::compat_lightwalletd",
        event = "compat_started",
        serving = config.serving.as_str(),
        storage_engine = "postgres",
        network = encode_zinder_native_chain_name(config.network),
        %listen_addr,
        visible_height,
        max_concurrent_block_range_streams = config.max_concurrent_block_range_streams.get(),
        stale_tip_limit_secs = ?config.stale_tip_limit.limit().map(|limit| limit.as_secs()),
        tip_wait_ms = config.tip_wait.as_millis(),
        tip_wait_max_blocks = config.tip_wait_max_blocks.get(),
        tip_wait_max_waiters = config.tip_wait_max_waiters.get(),
        ping_very_insecure = config.ping_very_insecure,
        "lightwalletd-compatible gRPC server started against PostgreSQL + segment store"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn postgres_catchup_sleep_and_stalled_refresh_withdraw_at_attestation_deadline() {
        let storage = Readiness::new(ReadinessState::ready(None));
        let readiness = LightWalletServingReadiness::new(storage);
        for refresh_delay in [Duration::ZERO, Duration::from_secs(60)] {
            readiness.publish_storage(ReadinessState::ready(None));
            let started = Instant::now();
            let mut params = RefreshTaskParams {
                last_epoch_key: (ChainEpochId::new(1), BlockHash::from_bytes([1; 32])),
                last_active_lease_at: Some(started),
                catchup_interval: Duration::from_secs(60),
                staleness_ceiling: Duration::from_secs(10),
                cancel: CancellationToken::new(),
            };
            let refused = params
                .within_attestation(&readiness, async {
                    tokio::time::sleep(refresh_delay).await;
                    std::future::pending::<()>().await;
                })
                .await;
            assert_eq!(refused, None);
            assert_eq!(started.elapsed(), Duration::from_secs(10));
            assert!(params.last_active_lease_at.is_none());
            assert_eq!(
                readiness.runtime().report().cause,
                ReadinessCause::WriterStatusUnavailable
            );
        }
    }
}
