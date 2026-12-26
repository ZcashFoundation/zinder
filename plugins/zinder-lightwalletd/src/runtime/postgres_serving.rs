//! PostgreSQL + object-storage canonical serving composition for lightwalletd.

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use async_trait::async_trait;
use tokio::{net::TcpListener, sync::watch, time::Instant};
use tokio_util::sync::{CancellationToken, DropGuard};
use zinder_core::{ChainEpochId, wire::encode_zinder_native_chain_name};
use zinder_postgres::{
    PostgresCanonicalReader, PostgresCanonicalSnapshot, PostgresWriterFenceStatus,
};
use zinder_query::{
    EpochPinRetention, ForwardedReadConfigSection, ForwardedReadLimit, OpenedPostgresWalletPair,
    OrderedBroadcaster, PostgresCanonicalFollowError, PostgresCanonicalRefresh,
    PostgresSnapshotReader, PostgresWalletFollowPolicy, PostgresWalletRefresh,
    ServedCanonicalReader, WalletServingPairSlot, WalletServingQuery, WalletServingReadiness,
    build_postgres_pool_config, open_postgres_canonical, open_postgres_wallet_serving_pair,
    postgres_reader_config, publish_postgres_storage_readiness, spawn_postgres_canonical_refresh,
    spawn_postgres_wallet_refresh,
};
use zinder_runtime::{
    ConfigError, Readiness, StartupPhase, SupervisedRuntime, SupervisedTasks,
    spawn_ops_endpoint_for,
};
use zinder_source::{DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS, ZebraJsonRpcSource};

use super::{
    CompatServing, LightwalletdConfig, LightwalletdConfigError, build_node_broadcast,
    configured_ping, configured_tip_wait,
    light_wallet_serving::{LightWalletServingError, LightWalletServingReadiness},
    listener,
};
use crate::{
    CanonicalReaderSlot, LightwalletdGrpcAdapter, NodeTipWitness, TipChangeWatcher,
    TipChangeWatcherError, WatchTipChangeWatcher, mempool::PostgresMempoolSurface,
};

type GrpcServer = Pin<Box<dyn Future<Output = Result<(), std::io::Error>> + Send>>;

/// Runs wallet-backed compatibility serving against PostgreSQL + object storage.
pub(super) async fn run_postgres_wallet(
    config: LightwalletdConfig,
    runtime: SupervisedRuntime,
    readiness: Readiness,
    handle_signals: bool,
) -> Result<(), LightwalletdConfigError> {
    if config.serving != CompatServing::Wallet {
        return Err(ConfigError::invalid(
            "PostgreSQL wallet compatibility serving requires lightwalletd.serving = \"wallet\"",
        )
        .into());
    }
    let serving_readiness = WalletServingReadiness::for_postgres(readiness.clone());
    let start_api_phase = StartupPhase::StartApi.start();
    let open_storage_phase = StartupPhase::OpenStorage.start();
    let startup_cancel = runtime.shutdown_requested();
    let cancel = runtime.stopping();
    let mut ops_handle = spawn_ops_endpoint_for(
        crate::runtime::SERVICE.name,
        config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(config.network),
        serving_readiness.runtime_readiness(),
        Arc::from([]),
    )
    .await?;
    let _signal_handle = handle_signals.then(|| runtime.request_shutdown_on_terminating_signal());
    let node_broadcast = build_node_broadcast(config.broadcaster.as_ref(), &config.node_fallbacks)?;
    let opening = open_initial_postgres_wallet_pair(&config, &serving_readiness);
    let opened = tokio::select! {
        () = startup_cancel.cancelled() => return Ok(()),
        opened = opening => opened?,
        stopped = wait_for_ops_endpoint(ops_handle.as_mut()) => {
            stopped?;
            return Err(LightwalletdConfigError::LightWalletServing(
                LightWalletServingError::Runtime("operations endpoint stopped during startup".to_owned()),
            ));
        }
    };
    let visible_height = opened.pair.chain_epoch().visible_tip_height.value();
    open_storage_phase.complete();

    let (incoming, listen_addr) = listener::bind(config.listen_addr)?;
    let (server, tasks, _stop_forwarded_read_warnings) = build_wallet_server_and_tasks(
        &config,
        (&runtime, &readiness, &serving_readiness, incoming),
        opened,
        node_broadcast,
        (ops_handle, cancel),
    )?;
    metrics::gauge!("zinder_lightwalletd_serving_info", "serving" => "wallet").set(1.0);
    log_postgres_compat_started(&config, listen_addr, visible_height);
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

fn build_wallet_server_and_tasks(
    config: &LightwalletdConfig,
    (runtime, readiness, serving_readiness, incoming): (
        &SupervisedRuntime,
        &Readiness,
        &WalletServingReadiness,
        TcpListener,
    ),
    opened: OpenedPostgresWalletPair,
    node_broadcast: Option<OrderedBroadcaster<ZebraJsonRpcSource>>,
    (ops_handle, cancel): (Option<zinder_runtime::OpsEndpointHandle>, CancellationToken),
) -> Result<(GrpcServer, SupervisedTasks, DropGuard), LightwalletdConfigError> {
    let (pair_slot, pair_updater) = WalletServingPairSlot::with_updater(
        opened.pair,
        EpochPinRetention::default().request_scoped(),
    );
    let forwarded_reads = ForwardedReadLimit::new(config.forwarded_reads);
    let (mempool, mempool_poller) =
        PostgresMempoolSurface::spawn(opened.canonical_reader.mempool_reader(), cancel.clone());
    let publisher_handle = spawn_postgres_wallet_refresh(
        serving_readiness.clone(),
        PostgresWalletRefresh {
            canonical_reader: opened.canonical_reader,
            wallet_snapshot: opened.wallet_snapshot,
            head_fence: opened.head_fence,
            attestation_deadline: opened.attestation_deadline,
            policy: postgres_wallet_follow_policy(config),
            cancel: cancel.clone(),
            serving_slot: pair_updater,
        },
    );
    let poll_interval = node_poll_interval(config);
    let node_tip_witness = NodeTipWitness::for_poll_interval(poll_interval);
    let wallet_query = WalletServingQuery::from_serving_pair_slot(pair_slot.clone())
        .with_node_broadcast(node_broadcast)
        .with_verified_cold_transactions(forwarded_reads.clone())
        .with_tree_state_replay_wait(config.tree_state_replay_wait)
        .with_tree_state_replay_waiters_per_slot(config.tree_state_replay_waiters_per_slot);
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(wallet_query.clone())?
        .with_max_concurrent_block_range_streams(config.max_concurrent_block_range_streams)
        .with_stale_tip_limit(config.stale_tip_limit)
        .with_tip_wait(configured_tip_wait(config, &cancel))
        .with_serving_readiness(serving_readiness.runtime_readiness())
        .with_donation_address(config.donation_address.as_deref())
        .with_ping(configured_ping(config, &cancel))
        .with_response_compression(config.response_compression)
        .with_mempool_surface(Arc::new(mempool))
        .with_node_tip_witness(node_tip_witness.clone())
        .with_tip_change_watcher(Arc::new(PairSlotTipChangeWatcher::new(pair_slot)));
    let node_probe = wallet_query.spawn_node_readiness_probe_with_tip(
        serving_readiness.clone(),
        poll_interval,
        cancel,
        move |reading| {
            node_tip_witness.observe(crate::node_tip_witness::node_tip_from_direct_reading(
                reading,
            ));
        },
    );
    drop(wallet_query);
    let server = listener::serve(runtime, adapter.into_server(), incoming, config, readiness)?;
    let (forwarded_read_warnings, stop_forwarded_read_warnings) = forwarded_reads
        .spawn_refusal_warnings(
            ForwardedReadConfigSection::Compat,
            &runtime.serving_drained(),
        );
    let tasks = SupervisedTasks::new()
        .with_fallible("postgres-wallet-pair publisher", publisher_handle)
        .with("postgres mempool poller", mempool_poller)
        .with("node-readiness probe", node_probe)
        .with("forwarded-read refusal warnings", forwarded_read_warnings)
        .with_operations_endpoint(ops_handle);
    Ok((server, tasks, stop_forwarded_read_warnings))
}

async fn open_initial_postgres_wallet_pair(
    config: &LightwalletdConfig,
    serving_readiness: &WalletServingReadiness,
) -> Result<OpenedPostgresWalletPair, LightwalletdConfigError> {
    let pg_settings = config
        .postgres_reader
        .as_ref()
        .ok_or(ConfigError::MissingField {
            field: "storage.postgres.read_url",
        })?;
    let wallet_settings =
        config
            .postgres_wallet_reader
            .as_ref()
            .ok_or(ConfigError::MissingField {
                field: "wallet.postgres.read_url",
            })?;
    let seg_settings = config
        .segment_store
        .as_ref()
        .ok_or(ConfigError::MissingField {
            field: "storage.segment_store.backend",
        })?;
    let reader_cfg = postgres_reader_config(
        config.network,
        pg_settings,
        seg_settings,
        &config.canonical_requirements(),
    )?;
    let wallet_pool = build_postgres_pool_config(wallet_settings);
    let policy = postgres_wallet_follow_policy(config);
    open_postgres_wallet_serving_pair(
        &reader_cfg,
        &wallet_pool,
        config.canonical_reorg_policy,
        policy,
        serving_readiness,
    )
    .await
    .map_err(LightwalletdConfigError::PostgresWallet)
}

const fn postgres_wallet_follow_policy(config: &LightwalletdConfig) -> PostgresWalletFollowPolicy {
    PostgresWalletFollowPolicy {
        catchup_interval: config.storage.secondary_catchup_interval,
        replica_lag_threshold_chain_epochs: config
            .storage
            .secondary_replica_lag_threshold_chain_epochs,
        staleness_ceiling: config.storage.serving_pair_staleness_ceiling,
    }
}

struct PairSlotTipChangeWatcher {
    slot: WalletServingPairSlot,
}

impl PairSlotTipChangeWatcher {
    const fn new(slot: WalletServingPairSlot) -> Self {
        Self { slot }
    }
}

#[async_trait]
impl TipChangeWatcher for PairSlotTipChangeWatcher {
    async fn await_tip_change_after(
        &self,
        chain_epoch_id: ChainEpochId,
    ) -> Result<(), TipChangeWatcherError> {
        let mut publications = self.slot.subscribe_publications();
        loop {
            if self.slot.capture_ephemeral().chain_epoch().id > chain_epoch_id {
                return Ok(());
            }
            publications
                .changed()
                .await
                .map_err(|_| TipChangeWatcherError::SignalClosed)?;
        }
    }
}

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
    let startup_cancel = runtime.shutdown_requested();
    let cancel = runtime.stopping();
    let mut ops_handle = spawn_ops_endpoint_for(
        crate::runtime::SERVICE.name,
        config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(config.network),
        serving_readiness.runtime(),
        Arc::from([]),
    )
    .await?;
    let _signal_handle = handle_signals.then(|| runtime.request_shutdown_on_terminating_signal());
    let opening = open_initial_postgres_reader(&config, &serving_readiness);
    let (pg_reader, initial_snapshot, initial_fence) = tokio::select! {
        () = startup_cancel.cancelled() => return Ok(()),
        opened = opening => opened?,
        stopped = wait_for_ops_endpoint(ops_handle.as_mut()) => {
            stopped?;
            return Err(LightwalletdConfigError::LightWalletServing(
                LightWalletServingError::Runtime("operations endpoint stopped during startup".to_owned()),
            ));
        }
    };
    let last_active_lease_at = initial_fence.lease_active.then(Instant::now);
    let initial_epoch = initial_snapshot.chain_epoch();
    let pg_reader_view = Arc::new(PostgresSnapshotReader::new(initial_snapshot.clone()));
    let slot = CanonicalReaderSlot::new(ServedCanonicalReader::Postgres(pg_reader_view));
    serving_readiness
        .runtime()
        .set_served_chain_epoch(&initial_epoch);
    publish_postgres_storage_readiness(
        &serving_readiness.dependencies(),
        &initial_fence,
        config.storage.serving_pair_staleness_ceiling,
        Some(&pg_reader.mempool_reader()),
    )
    .await;
    open_storage_phase.complete();

    let (incoming, listen_addr) = listener::bind(config.listen_addr)?;

    let (tip_tx, tip_rx) = watch::channel(initial_epoch.id.value());
    let poll_interval = node_poll_interval(&config);
    let node_tip_witness = NodeTipWitness::for_poll_interval(poll_interval);

    let (server, tasks, _stop_forwarded_read_warnings) = build_server_and_tasks(
        &config,
        (&runtime, &readiness, &serving_readiness, incoming),
        (slot, pg_reader, initial_snapshot, last_active_lease_at),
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
    (slot, pg_reader, served_snapshot, last_active_lease_at): (
        CanonicalReaderSlot,
        PostgresCanonicalReader,
        PostgresCanonicalSnapshot,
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
) -> Result<(GrpcServer, SupervisedTasks, DropGuard), LightwalletdConfigError> {
    let forwarded_reads = ForwardedReadLimit::new(config.forwarded_reads);
    let (mempool, mempool_poller) =
        PostgresMempoolSurface::spawn(pg_reader.mempool_reader(), cancel.clone());
    let publisher_handle = spawn_postgres_canonical_refresh(
        pg_reader,
        serving_readiness.dependencies(),
        PostgresCanonicalRefresh {
            served: served_snapshot,
            last_active_lease_at,
            catchup_interval: config.storage.secondary_catchup_interval,
            staleness_ceiling: config.storage.serving_pair_staleness_ceiling,
            requires_mempool_heartbeat: true,
            cancel: cancel.clone(),
            serving_slot: None,
        },
        publish_to_slot(slot.clone(), tip_tx),
    );
    let adapter = LightwalletdGrpcAdapter::for_light_wallet(
        slot,
        source,
        config.tree_state_replay_wait,
        config.tree_state_replay_waiters_per_slot,
        forwarded_reads.clone(),
    )
    .with_max_concurrent_block_range_streams(config.max_concurrent_block_range_streams)
    .with_stale_tip_limit(config.stale_tip_limit)
    .with_tip_wait(configured_tip_wait(config, &cancel))
    .with_node_tip_witness(node_tip_witness.clone())
    .with_serving_readiness(serving_readiness.runtime())
    .with_donation_address(config.donation_address.as_deref())
    .with_ping(configured_ping(config, &cancel))
    .with_response_compression(config.response_compression)
    .with_mempool_surface(Arc::new(mempool))
    .with_tip_change_watcher(Arc::new(WatchTipChangeWatcher::new(tip_rx)));
    let node_probe = adapter.spawn_node_probe_with_tip_witness(
        serving_readiness.dependencies(),
        poll_interval,
        cancel,
        node_tip_witness,
    );
    let server = listener::serve(runtime, adapter.into_server(), incoming, config, readiness)?;
    let (forwarded_read_warnings, stop_forwarded_read_warnings) = forwarded_reads
        .spawn_refusal_warnings(
            ForwardedReadConfigSection::Compat,
            &runtime.serving_drained(),
        );
    let tasks = SupervisedTasks::new()
        .with_fallible("postgres-canonical publisher", publisher_handle)
        .with("postgres mempool poller", mempool_poller)
        .with("light-wallet node probe", node_probe)
        .with("forwarded-read refusal warnings", forwarded_read_warnings)
        .with_operations_endpoint(ops_handle);
    Ok((server, tasks, stop_forwarded_read_warnings))
}

fn admit_light_wallet_source(
    config: &LightwalletdConfig,
) -> Result<ZebraJsonRpcSource, LightwalletdConfigError> {
    if config.serving != super::CompatServing::LightWallet {
        return Err(ConfigError::invalid(
            "storage.engine = \"postgres\" requires lightwalletd.serving = \"light-wallet\"",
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

async fn wait_for_ops_endpoint(
    endpoint: Option<&mut zinder_runtime::OpsEndpointHandle>,
) -> Result<(), zinder_runtime::OpsServerError> {
    match endpoint {
        Some(endpoint) => endpoint.wait().await,
        None => std::future::pending().await,
    }
}

async fn open_initial_postgres_reader(
    config: &LightwalletdConfig,
    serving_readiness: &LightWalletServingReadiness,
) -> Result<
    (
        PostgresCanonicalReader,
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
    let reader_cfg = postgres_reader_config(
        config.network,
        pg_settings,
        seg_settings,
        &config.canonical_requirements(),
    )?;

    open_postgres_canonical(
        &reader_cfg,
        config.canonical_reorg_policy,
        &serving_readiness.dependencies(),
    )
    .await
    .map_err(LightwalletdConfigError::PostgresStore)
}

/// Serves each refreshed snapshot from `slot` and announces its epoch on
/// `tip_tx`.
fn publish_to_slot(
    slot: CanonicalReaderSlot,
    tip_tx: watch::Sender<u64>,
) -> impl FnMut(PostgresCanonicalSnapshot) -> Result<(), PostgresCanonicalFollowError> + Send + 'static
{
    move |snapshot| {
        let epoch_id = snapshot.chain_epoch().id.value();
        let reader = Arc::new(PostgresSnapshotReader::new(snapshot));
        let _retired = slot.publish(ServedCanonicalReader::Postgres(reader));
        // A snapshot republished for a changed setting keeps the tip, so
        // tip watchers wake only for a new epoch.
        tip_tx.send_if_modified(|served_epoch_id| {
            let advanced = *served_epoch_id != epoch_id;
            *served_epoch_id = epoch_id;
            advanced
        });
        Ok(())
    }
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
    use tokio::task::JoinHandle;
    use zinder_core::{
        BlockHash, BlockHeight, BlockId, ChainEpoch, ChainTipMetadata, UnixTimestampMillis,
    };
    use zinder_postgres::{PostgresReaderConfig, PostgresStoreError};
    use zinder_runtime::{ReadinessCause, ReadinessInput, ReadinessState};
    use zinder_store::{CanonicalEventFence, RawBlobRetention};

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database"]
    async fn postgres_serving_refresh_exits_after_an_equal_epoch_rebuild() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_slot_rebuild_{}", std::process::id());
        let pool = zinder_postgres::PostgresPoolConfig::new(url.clone().into(), &schema);
        let segments = tempfile::tempdir()?;
        let blobs: Arc<dyn zinder_segment_store::SegmentBlobStore> = Arc::new(
            zinder_segment_store::FsSegmentBlobStore::open(segments.path())?,
        );
        let config = zinder_postgres::PostgresWriterConfig::new(
            pool.clone(),
            Arc::clone(&blobs),
            "slot-rebuild",
        );
        let schedule = zinder_testkit::sample_regtest_upgrade_activations();
        build_slot_store(config.clone(), &schedule).await?;
        let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(conn);
        client
            .batch_execute(&format!("UPDATE {schema}.store_metadata SET ready = FALSE"))
            .await?;
        let reader_cfg = PostgresReaderConfig::new(pool, blobs, schedule.network());
        let (reader, opening, fence) =
            open_during_construction(&reader_cfg, &client, &schema).await?;
        let epoch = opening.chain_epoch();
        let slot = CanonicalReaderSlot::new(Arc::new(PostgresSnapshotReader::new(opening.clone())));
        let retired = slot.capture();

        client
            .batch_execute(&format!("UPDATE {schema}.store_metadata SET ready = FALSE"))
            .await?;
        build_slot_store(config, &schedule).await?;
        let (tip_tx, _) = watch::channel(epoch.id.value());
        let task = spawn_postgres_canonical_refresh(
            reader,
            LightWalletServingReadiness::with_node_observed(Readiness::default()).dependencies(),
            PostgresCanonicalRefresh {
                served: opening.clone(),
                last_active_lease_at: fence.lease_active.then(Instant::now),
                catchup_interval: Duration::from_millis(5),
                staleness_ceiling: Duration::from_secs(30),
                requires_mempool_heartbeat: true,
                cancel: CancellationToken::new(),
                serving_slot: None,
            },
            publish_to_slot(slot.clone(), tip_tx),
        );
        let stopped = tokio::time::timeout(Duration::from_secs(5), task).await??;
        assert!(matches!(
            stopped,
            Err(PostgresCanonicalFollowError::Store(
                PostgresStoreError::AdmissionRefused { .. }
            ))
        ));
        assert!(slot.is_current(&retired));
        assert!(matches!(
            opening.validate_pin().await,
            Err(PostgresStoreError::AdmissionRefused { .. })
        ));

        client
            .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
            .await?;
        driver.abort();
        Ok(())
    }

    async fn open_during_construction(
        reader_cfg: &PostgresReaderConfig,
        client: &tokio_postgres::Client,
        schema: &str,
    ) -> eyre::Result<zinder_query::OpenedPostgresCanonical> {
        let starting = LightWalletServingReadiness::with_node_observed(Readiness::default());
        let starting_inputs = starting.dependencies();
        let wait = open_postgres_canonical(
            reader_cfg,
            zinder_store::CanonicalReorgPolicy::new(1)?,
            &starting_inputs,
        );
        tokio::pin!(wait);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    opened = &mut wait => return Err(eyre::eyre!("startup completed early: {:?}", opened.err())),
                    () = tokio::time::sleep(Duration::from_millis(5)) => {
                        if matches!(starting.runtime().report().cause, ReadinessCause::Syncing { .. }) {
                            return Ok(());
                        }
                    }
                }
            }
        }).await??;
        client
            .batch_execute(&format!("UPDATE {schema}.store_metadata SET ready = TRUE"))
            .await?;
        Ok(tokio::time::timeout(Duration::from_secs(5), wait).await??)
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database"]
    async fn postgres_mempool_stream_closes_cleanly_during_tip_recertification() -> eyre::Result<()>
    {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_mempool_tip_{}", std::process::id());
        let pool = zinder_postgres::PostgresPoolConfig::new(url.clone().into(), &schema);
        let segments = tempfile::tempdir()?;
        let blobs: Arc<dyn zinder_segment_store::SegmentBlobStore> = Arc::new(
            zinder_segment_store::FsSegmentBlobStore::open(segments.path())?,
        );
        let schedule = zinder_core::NetworkUpgradeActivations::new(
            zinder_core::Network::ZcashRegtest,
            zinder_testkit::sample_regtest_upgrade_activations()
                .activations()
                .iter()
                .zip(1..)
                .map(
                    |(activation, height)| zinder_core::NetworkUpgradeActivation {
                        activation_height: BlockHeight::new(height),
                        ..activation.clone()
                    },
                )
                .collect(),
        )?;
        let reader_cfg =
            PostgresReaderConfig::new(pool.clone(), Arc::clone(&blobs), schedule.network());
        let config = zinder_postgres::PostgresWriterConfig::new(pool, blobs, "mempool-tip");
        let mut writer = open_after_schema_creation(&reader_cfg, config, &schedule).await?;
        let (reader, opening, _) = PostgresCanonicalReader::open(reader_cfg).await?;
        let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(conn);
        verify_stale_mempool_lookup(&writer, &reader, opening.clone(), (&client, &schema)).await?;
        Box::pin(verify_mempool_tip_transition(
            &mut writer,
            &reader,
            opening,
            &schedule,
        ))
        .await?;
        verify_mempool_stream_during_reorg(&mut writer, &reader, &schedule).await?;
        Box::pin(
            verify_mempool_streams_wait_for_the_first_append_after_reorg(
                &mut writer,
                &reader,
                &schedule,
            ),
        )
        .await?;
        verify_mempool_stream_during_pagination(&mut writer, &reader, &schedule).await?;
        client
            .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
            .await?;
        driver.abort();
        Ok(())
    }

    async fn open_after_schema_creation(
        reader_cfg: &PostgresReaderConfig,
        config: zinder_postgres::PostgresWriterConfig,
        schedule: &zinder_core::NetworkUpgradeActivations,
    ) -> eyre::Result<zinder_postgres::PostgresCanonicalWriter> {
        let readiness = LightWalletServingReadiness::with_node_observed(Readiness::default());
        let inputs = readiness.dependencies();
        // Before the writer creates the schema, startup reports syncing and
        // keeps waiting.
        {
            let wait = open_postgres_canonical(
                reader_cfg,
                zinder_store::CanonicalReorgPolicy::new(1)?,
                &inputs,
            );
            tokio::pin!(wait);
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    tokio::select! {
                        opened = &mut wait => return Err(eyre::eyre!("startup completed early: {:?}", opened.err())),
                        () = tokio::time::sleep(Duration::from_millis(5)) => {
                            if matches!(readiness.runtime().report().cause, ReadinessCause::Syncing { .. }) {
                                return Ok(());
                            }
                        }
                    }
                }
            })
            .await??;
        }
        let writer = build_slot_store(config, schedule).await?;
        assert!(matches!(
            open_postgres_canonical(
                reader_cfg,
                zinder_store::CanonicalReorgPolicy::new(zinder_store::DEFAULT_REORG_WINDOW_BLOCKS)?,
                &inputs,
            )
            .await,
            Err(PostgresStoreError::AdmissionRefused { reason })
                if reason.contains("reorg_window_blocks")
        ));
        Ok(writer)
    }

    async fn verify_stale_mempool_lookup(
        writer: &zinder_postgres::PostgresCanonicalWriter,
        reader: &PostgresCanonicalReader,
        opening: PostgresCanonicalSnapshot,
        (client, schema): (&tokio_postgres::Client, &str),
    ) -> eyre::Result<()> {
        let mempool = writer.open_mempool_writer().await?;
        client
            .batch_execute(&format!(
                "UPDATE {schema}.store_metadata SET visible_tip_published_at = '2000-01-01 00:00:00+00';
             UPDATE {schema}.mempool_writer_state SET certification_lost_at = '2000-01-01 00:00:00+00';"
            ))
            .await?;
        mempool.refresh_heartbeat().await?;
        let cancel = CancellationToken::new();
        let (surface, poller) =
            PostgresMempoolSurface::spawn(reader.mempool_reader(), cancel.clone());
        let adapter = transaction_fixture_adapter(opening, surface)?;
        let response = tokio::time::timeout(
            Duration::from_secs(1),
            fixture_transaction(&adapter, [0x99; 32]),
        )
        .await;
        cancel.cancel();
        poller.await?;
        let status = response?
            .err()
            .ok_or_else(|| eyre::eyre!("uncertified mempool answered"))?;
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert!(
            status.message().contains("awaiting certification"),
            "{status}"
        );
        assert!(status.metadata().contains_key("grpc-retry-pushback-ms"));
        Ok(())
    }

    fn transaction_fixture_adapter(
        snapshot: PostgresCanonicalSnapshot,
        surface: PostgresMempoolSurface,
    ) -> eyre::Result<LightwalletdGrpcAdapter<crate::NodeBackedLightWallet>> {
        let (_, tip_rx) = watch::channel(snapshot.chain_epoch().id.value());
        fixture_mempool_adapter(snapshot, surface, tip_rx, "http://127.0.0.1:1")
    }

    async fn fixture_transaction(
        adapter: &LightwalletdGrpcAdapter<crate::NodeBackedLightWallet>,
        hash: [u8; 32],
    ) -> Result<zinder_proto::compat::lightwalletd::RawTransaction, tonic::Status> {
        use zinder_proto::compat::lightwalletd::{
            TxFilter, compact_tx_streamer_server::CompactTxStreamer,
        };
        Ok(adapter
            .get_transaction(tonic::Request::new(TxFilter {
                hash: hash.to_vec(),
                ..TxFilter::default()
            }))
            .await?
            .into_inner())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database"]
    async fn postgres_transaction_waits_for_certification_during_writer_handoff() -> eyre::Result<()>
    {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_mempool_handoff_{}", std::process::id());
        let pool = zinder_postgres::PostgresPoolConfig::new(url.clone().into(), &schema);
        let segments = tempfile::tempdir()?;
        let blobs: Arc<dyn zinder_segment_store::SegmentBlobStore> = Arc::new(
            zinder_segment_store::FsSegmentBlobStore::open(segments.path())?,
        );
        let config = |owner| {
            zinder_postgres::PostgresWriterConfig::new(pool.clone(), Arc::clone(&blobs), owner)
        };
        let schedule = zinder_testkit::sample_regtest_upgrade_activations();
        let writer = build_slot_store(config("first"), &schedule).await?;
        let mut mempool = writer.open_mempool_writer().await?;
        let tip = writer.event_fence().visible_tip();
        mempool
            .replace_snapshot(&[], &[], UnixTimestampMillis::now(), tip)
            .await?;
        let reader_cfg =
            PostgresReaderConfig::new(pool.clone(), Arc::clone(&blobs), schedule.network());
        let (reader, opening, _) = PostgresCanonicalReader::open(reader_cfg).await?;
        writer.release_lease().await?;
        let successor = zinder_postgres::PostgresCanonicalWriter::open_ready(
            config("successor"),
            schedule.network(),
            RawBlobRetention::None,
            zinder_store::CanonicalReorgPolicy::new(1)?,
            &schedule,
        )
        .await?;
        let mut mempool = successor.open_mempool_writer().await?;

        let cancel = CancellationToken::new();
        let (surface, poller) =
            PostgresMempoolSurface::spawn(reader.mempool_reader(), cancel.clone());
        let entry = fixture_mempool_entry(opening.chain_epoch(), 7)?;
        let adapter = transaction_fixture_adapter(opening, surface)?;
        let lookup = fixture_transaction(
            &adapter,
            zinder_core::wire::encode_internal_transaction_id(entry.transaction_id()),
        );
        tokio::pin!(lookup);
        assert!(
            tokio::time::timeout(Duration::from_millis(150), &mut lookup)
                .await
                .is_err()
        );
        mempool
            .replace_snapshot(
                std::slice::from_ref(&entry),
                &[],
                UnixTimestampMillis::now(),
                tip,
            )
            .await?;
        let pending = tokio::time::timeout(Duration::from_secs(1), lookup).await??;
        assert_eq!(pending.height, 0);
        let missing = tokio::time::timeout(
            Duration::from_secs(1),
            fixture_transaction(&adapter, [0x99; 32]),
        )
        .await?
        .err()
        .ok_or_else(|| eyre::eyre!("certified snapshot should prove absence"))?;
        assert_eq!(missing.code(), tonic::Code::NotFound);

        cancel.cancel();
        poller.await?;
        let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(conn);
        client
            .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
            .await?;
        driver.abort();
        Ok(())
    }

    async fn verify_mempool_tip_transition(
        writer: &mut zinder_postgres::PostgresCanonicalWriter,
        reader: &PostgresCanonicalReader,
        opening: PostgresCanonicalSnapshot,
        schedule: &zinder_core::NetworkUpgradeActivations,
    ) -> eyre::Result<()> {
        use tokio_stream::StreamExt as _;

        use crate::{MempoolSurface as _, MempoolTransactionLookup};

        let epoch = opening.chain_epoch();
        let tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
        let mut mempool_writer = writer.open_mempool_writer().await?;
        let entry = fixture_mempool_entry(epoch, 7)?;
        let txid = entry.transaction_id();
        mempool_writer
            .replace_snapshot(
                std::slice::from_ref(&entry),
                &[],
                UnixTimestampMillis::now(),
                tip,
            )
            .await?;

        let cancel = CancellationToken::new();
        let (surface, poller) =
            PostgresMempoolSurface::spawn(reader.mempool_reader(), cancel.clone());
        let (tip_tx, tip_rx) = watch::channel(epoch.id.value());
        let mut stream = open_fixture_mempool_stream(opening, surface.clone(), tip_rx).await?;
        let first = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await?
            .ok_or_else(|| eyre::eyre!("opening snapshot was empty"))??;
        assert_eq!(first.data, 7_u32.to_be_bytes().repeat(4));

        mempool_writer.withdraw_snapshot_certification().await?;
        let mined = fixture_mempool_entry(epoch, 42)?;
        let fence = append_fixture_mempool_tip(writer, schedule, tip, Some(&mined)).await?;
        let (published, _) = reader.refresh_snapshot().await?;
        let adapter = transaction_fixture_adapter(published, surface.clone())?;
        let lookup = fixture_transaction(&adapter, [0x99; 32]);
        tokio::pin!(lookup);
        assert!(
            tokio::time::timeout(Duration::from_millis(150), &mut lookup)
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(750), stream.next())
                .await
                .is_err(),
            "the stream ended before reader refresh"
        );
        let next_entry = fixture_mempool_entry(writer.visible_epoch(), 8)?;
        mempool_writer
            .replace_snapshot(
                &[entry, next_entry],
                &[],
                UnixTimestampMillis::now(),
                fence.visible_tip(),
            )
            .await?;
        assert!(matches!(
            surface.mempool_transaction(txid).await?,
            MempoolTransactionLookup::Pending(_)
        ));
        let missing = tokio::time::timeout(Duration::from_secs(1), lookup)
            .await?
            .err()
            .ok_or_else(|| eyre::eyre!("certified snapshot should prove absence"))?;
        assert_eq!(missing.code(), tonic::Code::NotFound);

        assert!(matches!(
            reader
                .mempool_reader()
                .stream_events_after(Some(0), std::num::NonZeroU32::MIN, epoch.id,)
                .await,
            Err(PostgresStoreError::MempoolStreamEpochChanged)
        ));
        assert_mempool_stream_waits_for_tip(&mut stream, reader, &tip_tx).await?;
        cancel.cancel();
        poller.await?;
        Ok(())
    }

    async fn assert_mempool_stream_waits_for_tip(
        stream: &mut crate::grpc::GrpcStream<zinder_proto::compat::lightwalletd::RawTransaction>,
        reader: &PostgresCanonicalReader,
        tip_tx: &watch::Sender<u64>,
    ) -> eyre::Result<()> {
        use tokio_stream::StreamExt as _;

        assert!(
            tokio::time::timeout(Duration::from_millis(650), stream.next())
                .await
                .is_err(),
            "old stream emitted data or ended before the tip watcher fired",
        );
        let (refreshed, _) = reader.refresh_snapshot().await?;
        tip_tx.send_replace(refreshed.chain_epoch().id.value());
        assert!(
            tokio::time::timeout(Duration::from_secs(2), stream.next())
                .await?
                .is_none()
        );
        Ok(())
    }

    async fn verify_mempool_stream_during_reorg(
        writer: &mut zinder_postgres::PostgresCanonicalWriter,
        reader: &PostgresCanonicalReader,
        schedule: &zinder_core::NetworkUpgradeActivations,
    ) -> eyre::Result<()> {
        use tokio_stream::StreamExt as _;
        let (opening, _) = reader.refresh_snapshot().await?;
        let epoch = opening.chain_epoch();
        let orphan = fixture_mempool_entry(epoch, 42)?;
        let locations = opening
            .transaction_locations(&[orphan.transaction_id()])
            .await?;
        assert!(
            matches!(locations.as_slice(), [Some(location)] if location.block_height == epoch.visible_tip_height)
        );
        let cancel = CancellationToken::new();
        let (surface, poller) =
            PostgresMempoolSurface::spawn(reader.mempool_reader(), cancel.clone());
        let (tip_tx, tip_rx) = watch::channel(epoch.id.value());
        let mut stream = open_fixture_mempool_stream(opening, surface.clone(), tip_rx).await?;
        for _ in 0..2 {
            tokio::time::timeout(Duration::from_secs(2), stream.next())
                .await?
                .ok_or_else(|| eyre::eyre!("opening snapshot ended early"))??;
        }

        let chain = zinder_testkit::ChainFixture::new(schedule.network()).extend_blocks(2);
        let mut replacement = chain
            .block_at(epoch.visible_tip_height)
            .ok_or_else(|| eyre::eyre!("missing fixture block"))?
            .clone();
        replacement.hash = BlockHash::from_bytes([99; 32]);
        writer
            .commit_live_replacement(
                replacement.height,
                vec![(
                    fixture_build_block(&replacement, epoch.settled_tip_hash)?,
                    Vec::new(),
                )],
                schedule,
                UnixTimestampMillis::now(),
            )
            .await?;

        let (replacement_view, _) = reader.refresh_snapshot().await?;
        assert_orphan_waits_for_mempool(writer, replacement_view, surface, orphan).await?;
        assert_mempool_stream_waits_for_tip(&mut stream, reader, &tip_tx).await?;
        cancel.cancel();
        poller.await?;
        Ok(())
    }

    async fn assert_orphan_waits_for_mempool(
        writer: &zinder_postgres::PostgresCanonicalWriter,
        replacement_view: PostgresCanonicalSnapshot,
        surface: PostgresMempoolSurface,
        orphan: zinder_core::MempoolEntry,
    ) -> eyre::Result<()> {
        let adapter = transaction_fixture_adapter(replacement_view, surface)?;
        let hash = zinder_core::wire::encode_internal_transaction_id(orphan.transaction_id());
        let lookup = fixture_transaction(&adapter, hash);
        tokio::pin!(lookup);
        assert!(
            tokio::time::timeout(Duration::from_millis(150), &mut lookup)
                .await
                .is_err()
        );
        let mut mempool = writer.open_mempool_writer().await?;
        mempool
            .replace_snapshot(
                std::slice::from_ref(&orphan),
                &[],
                UnixTimestampMillis::now(),
                writer.event_fence().visible_tip(),
            )
            .await?;
        let pending = tokio::time::timeout(Duration::from_secs(1), lookup).await??;
        assert_eq!(pending.height, 0);
        assert_eq!(pending.data, orphan.raw_transaction_bytes().as_slice());
        Ok(())
    }

    async fn verify_mempool_streams_wait_for_the_first_append_after_reorg(
        writer: &mut zinder_postgres::PostgresCanonicalWriter,
        reader: &PostgresCanonicalReader,
        schedule: &zinder_core::NetworkUpgradeActivations,
    ) -> eyre::Result<()> {
        use tokio_stream::StreamExt as _;
        use zinder_proto::compat::lightwalletd::{
            Empty, compact_tx_streamer_server::CompactTxStreamer,
        };

        let (opening, _) = reader.refresh_snapshot().await?;
        let epoch = opening.chain_epoch();
        let tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
        let mut mempool = writer.open_mempool_writer().await?;
        let entry = fixture_mempool_entry(epoch, 10)?;
        mempool
            .replace_snapshot(&[entry], &[], UnixTimestampMillis::now(), tip)
            .await?;
        let cancel = CancellationToken::new();
        let (surface, poller) =
            PostgresMempoolSurface::spawn(reader.mempool_reader(), cancel.clone());
        let (tip_tx, tip_rx) = watch::channel(epoch.id.value());
        let adapter = fixture_mempool_adapter(opening, surface, tip_rx, "http://127.0.0.1:1")?;
        let open_stream = || adapter.get_mempool_stream(tonic::Request::new(Empty {}));
        let mut stream = open_stream().await?.into_inner();
        let first = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await?
            .ok_or_else(|| eyre::eyre!("opening snapshot was empty"))??;
        assert_eq!(first.data, 10_u32.to_be_bytes().repeat(4));

        // The source can announce the block before the canonical append commits.
        mempool.withdraw_snapshot_certification().await?;
        assert!(
            reader
                .mempool_reader()
                .live_heartbeat_age()
                .await?
                .is_some()
        );
        let next_stream = open_stream();
        tokio::pin!(next_stream);
        let wait = Duration::from_millis(750);
        let (opening_during_append, stream_during_append) = tokio::join!(
            tokio::time::timeout(wait, async { next_stream.as_mut().await.map(|_| ()) }),
            tokio::time::timeout(wait, stream.next()),
        );
        assert!(opening_during_append.is_err(), "{opening_during_append:?}");
        assert!(stream_during_append.is_err(), "{stream_during_append:?}");

        let fence = append_fixture_mempool_tip(writer, schedule, tip, None).await?;
        let (refreshed, _) = reader.refresh_snapshot().await?;
        tip_tx.send_replace(refreshed.chain_epoch().id.value());
        assert!(
            tokio::time::timeout(Duration::from_secs(2), stream.next())
                .await?
                .is_none()
        );
        let entry = fixture_mempool_entry(refreshed.chain_epoch(), 11)?;
        mempool
            .replace_snapshot(
                &[entry],
                &[],
                UnixTimestampMillis::now(),
                fence.visible_tip(),
            )
            .await?;
        let mut next_stream = tokio::time::timeout(Duration::from_secs(2), next_stream)
            .await??
            .into_inner();
        let first = tokio::time::timeout(Duration::from_secs(2), next_stream.next())
            .await?
            .ok_or_else(|| eyre::eyre!("recertified snapshot was empty"))??;
        assert_eq!(first.data, 11_u32.to_be_bytes().repeat(4));
        cancel.cancel();
        poller.await?;
        Ok(())
    }

    async fn verify_mempool_stream_during_pagination(
        writer: &mut zinder_postgres::PostgresCanonicalWriter,
        reader: &PostgresCanonicalReader,
        schedule: &zinder_core::NetworkUpgradeActivations,
    ) -> eyre::Result<()> {
        use tokio_stream::StreamExt as _;

        let (opening, _) = reader.refresh_snapshot().await?;
        let epoch = opening.chain_epoch();
        let tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
        let mut mempool = writer.open_mempool_writer().await?;
        let entries = (0..=1024)
            .map(|number| fixture_mempool_entry(epoch, number))
            .collect::<eyre::Result<Vec<_>>>()?;
        mempool
            .replace_snapshot(&entries, &[], UnixTimestampMillis::now(), tip)
            .await?;
        let cancel = CancellationToken::new();
        let (surface, poller) =
            PostgresMempoolSurface::spawn(reader.mempool_reader(), cancel.clone());
        let (tip_tx, tip_rx) = watch::channel(epoch.id.value());
        let mut stream = open_fixture_mempool_stream(opening, surface, tip_rx).await?;
        tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await?
            .ok_or_else(|| eyre::eyre!("opening snapshot ended early"))??;

        // The first page exceeds both stream buffers, so the second page has
        // not been requested when the append commits.
        append_fixture_mempool_tip(writer, schedule, tip, None).await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            for number in 1_u32..1024 {
                let item = stream
                    .next()
                    .await
                    .ok_or_else(|| eyre::eyre!("opening snapshot ended early"))??;
                assert_eq!(item.data, number.to_be_bytes().repeat(4));
            }
            Ok::<(), eyre::Report>(())
        })
        .await??;
        assert_mempool_stream_waits_for_tip(&mut stream, reader, &tip_tx).await?;
        cancel.cancel();
        poller.await?;
        Ok(())
    }

    async fn append_fixture_mempool_tip(
        writer: &mut zinder_postgres::PostgresCanonicalWriter,
        schedule: &zinder_core::NetworkUpgradeActivations,
        tip: BlockId,
        mined: Option<&zinder_core::MempoolEntry>,
    ) -> eyre::Result<CanonicalEventFence> {
        let height = tip.height.value() + 1;
        let chain = zinder_testkit::ChainFixture::new(schedule.network()).extend_blocks(height);
        let block = chain
            .block_at(BlockHeight::new(height))
            .ok_or_else(|| eyre::eyre!("missing fixture block"))?;
        let mut prepared = fixture_build_block(block, tip.hash)?;
        if let Some(mined) = mined {
            add_fixture_mined_transaction(&mut prepared, mined)?;
        }
        Ok(writer
            .commit_live_append(
                zinder_postgres::LiveAppendCommit {
                    block: prepared,
                    subtree_roots: Vec::new(),
                    settled_tip: tip,
                    created_at: UnixTimestampMillis::now(),
                },
                schedule,
            )
            .await?)
    }

    fn add_fixture_mined_transaction(
        block: &mut zinder_store::CanonicalBuildBlock,
        mined: &zinder_core::MempoolEntry,
    ) -> eyre::Result<()> {
        use zinder_testkit::FixtureTransactionRows;
        let header = &block.facts.block_header;
        let transactions = [
            FixtureTransactionRows::coinbase(
                zinder_core::TransactionId::from_bytes([0xCB; 32]),
                header.height,
                header.block_hash,
                b"coinbase".to_vec(),
            ),
            FixtureTransactionRows::from_raw_transaction(
                mined.transaction_id(),
                header.height,
                header.block_hash,
                1,
                mined.raw_transaction_bytes().as_slice(),
            ),
        ];
        let replay = zinder_testkit::encode_fixture_block_replay(header, &transactions)?;
        block.facts =
            zinder_canonical_facts::decode_canonical_block_replay(replay.as_bytes())?.into_facts();
        block.replay_envelope = replay;
        Ok(())
    }

    fn fixture_mempool_entry(
        epoch: ChainEpoch,
        number: u32,
    ) -> eyre::Result<zinder_core::MempoolEntry> {
        let mut txid = [0; 32];
        txid[..4].copy_from_slice(&number.to_be_bytes());
        Ok(zinder_core::MempoolEntry::new(
            zinder_core::TransactionId::from_bytes(txid),
            None,
            zinder_core::RawTransactionBytes::new(number.to_be_bytes().repeat(4)),
            zinder_core::CompactTransactionData::default(),
            zinder_core::MempoolObservation {
                first_seen_unix_millis: UnixTimestampMillis::now(),
                first_seen_chain_epoch: epoch,
            },
        )?)
    }

    async fn open_fixture_mempool_stream(
        opening: PostgresCanonicalSnapshot,
        surface: PostgresMempoolSurface,
        tip_rx: watch::Receiver<u64>,
    ) -> eyre::Result<crate::grpc::GrpcStream<zinder_proto::compat::lightwalletd::RawTransaction>>
    {
        use zinder_proto::compat::lightwalletd::{
            Empty, compact_tx_streamer_server::CompactTxStreamer,
        };
        Ok(
            fixture_mempool_adapter(opening, surface, tip_rx, "http://127.0.0.1:1")?
                .get_mempool_stream(tonic::Request::new(Empty {}))
                .await?
                .into_inner(),
        )
    }

    fn fixture_mempool_adapter(
        opening: PostgresCanonicalSnapshot,
        surface: PostgresMempoolSurface,
        tip_rx: watch::Receiver<u64>,
        node_endpoint: &str,
    ) -> eyre::Result<LightwalletdGrpcAdapter<crate::NodeBackedLightWallet>> {
        let node = ZebraJsonRpcSource::new(
            opening.chain_epoch().network,
            node_endpoint,
            zinder_source::NodeAuth::None,
            Duration::from_secs(1),
        )?;
        let slot = CanonicalReaderSlot::new(Arc::new(PostgresSnapshotReader::new(opening)));
        Ok(LightwalletdGrpcAdapter::for_light_wallet(
            slot,
            node,
            Duration::from_secs(1),
            std::num::NonZeroU32::MIN,
            ForwardedReadLimit::default(),
        )
        .with_mempool_surface(Arc::new(surface))
        .with_tip_change_watcher(Arc::new(WatchTipChangeWatcher::new(tip_rx))))
    }

    async fn build_slot_store(
        config: zinder_postgres::PostgresWriterConfig,
        schedule: &zinder_core::NetworkUpgradeActivations,
    ) -> eyre::Result<zinder_postgres::PostgresCanonicalWriter> {
        let network = schedule.network();
        let chain = zinder_testkit::ChainFixture::new(network).extend_blocks(1);
        let block = chain
            .blocks()
            .first()
            .ok_or_else(|| eyre::eyre!("missing fixture block"))?;
        let tip = BlockId::new(block.height, block.hash);
        let build_block = fixture_build_block(block, network.genesis_hash())?;
        let plan = zinder_store::CanonicalStoreBuildPlan::complete(
            schedule,
            0,
            tip,
            RawBlobRetention::None,
            zinder_store::CanonicalReorgPolicy::new(1)?,
        )?;
        zinder_postgres::upgrade_canonical_schema(&config.pool, network).await?;
        let mut builder =
            zinder_postgres::PostgresCanonicalBuilder::begin_construction(config, plan, [42; 32])
                .await?;
        builder
            .bulk_load_blocks(vec![build_block], Vec::new())
            .await?;
        let (writer, _) = builder
            .finish_baseline(tip, UnixTimestampMillis::new(1), schedule)
            .await?;
        Ok(writer)
    }

    fn fixture_build_block(
        block: &zinder_testkit::FixtureBlock,
        parent_hash: BlockHash,
    ) -> eyre::Result<zinder_store::CanonicalBuildBlock> {
        let tip = BlockId::new(block.height, block.hash);
        let mut header = block.block_header_artifact();
        header.parent_hash = parent_hash;
        let facts = zinder_canonical_facts::CanonicalBlockFacts {
            block_header: header,
            serialized_bytes_digest:
                zinder_canonical_facts::SerializedBytesDigest::from_serialized_bytes(&[]),
            transactions: Vec::new(),
        };
        Ok(zinder_store::CanonicalBuildBlock {
            proof_input: None,
            replay_envelope: zinder_canonical_facts::encode_canonical_block_replay(
                &facts,
                zinder_canonical_facts::CanonicalBlockReplayFormatVersion::CURRENT,
                zinder_canonical_facts::CanonicalBlockFactsDigestVersion::CURRENT,
            )?,
            compact_block: zinder_core::CompactBlock::empty(
                tip,
                facts.block_header.parent_hash,
                block.block_time_seconds,
                block.compact_block_artifact().chain_metadata(),
            ),
            facts,
            tip_metadata: ChainTipMetadata::empty(),
            tree_state_checkpoint: Some(zinder_core::CommitmentTreeCheckpoint::new(
                tip,
                block.block_time_seconds,
                zinder_core::CommitmentTreeFrontiers::default(),
            )),
            transaction_blobs: Vec::new(),
            block_blob: None,
        })
    }
    /// What the test's `/ready` endpoint answers: Zebra's status and body, or
    /// `None` to close each connection unanswered.
    type ReadyAnswer = Option<(u16, &'static str)>;

    const PEER_HEALTH_POLL_INTERVAL: Duration = Duration::from_millis(100);
    const PEER_HEALTH_WITHDRAWAL_DELAY: Duration = Duration::from_millis(300);

    /// Stale tip calls follow Zebra peer health while stored reads stay available.
    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database"]
    async fn postgres_stale_tip_calls_follow_the_node_peer_health() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_peer_health_{}", std::process::id());
        let pool = zinder_postgres::PostgresPoolConfig::new(url.clone().into(), &schema);
        let segments = tempfile::tempdir()?;
        let blobs: Arc<dyn zinder_segment_store::SegmentBlobStore> = Arc::new(
            zinder_segment_store::FsSegmentBlobStore::open(segments.path())?,
        );
        let schedule = zinder_testkit::sample_regtest_upgrade_activations();
        let config = zinder_postgres::PostgresWriterConfig::new(
            pool.clone(),
            Arc::clone(&blobs),
            "peer-health",
        );
        let _writer = build_slot_store(config, &schedule).await?;
        let (_reader, snapshot, _) = PostgresCanonicalReader::open(PostgresReaderConfig::new(
            pool,
            blobs,
            schedule.network(),
        ))
        .await?;
        let (ready_answer, answer_feed) =
            watch::channel::<ReadyAnswer>(Some((503, "insufficient peers")));
        let (ready_url, ready_server) = serve_ready_endpoint(answer_feed).await?;
        let checked =
            check_tip_calls_follow_peer_health(snapshot, &schedule, &ready_url, &ready_answer)
                .await;
        ready_server.abort();
        let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(conn);
        client
            .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
            .await?;
        driver.abort();
        checked
    }

    async fn check_tip_calls_follow_peer_health(
        snapshot: PostgresCanonicalSnapshot,
        schedule: &zinder_core::NetworkUpgradeActivations,
        ready_url: &str,
        ready_answer: &watch::Sender<ReadyAnswer>,
    ) -> eyre::Result<()> {
        let tip = snapshot.chain_epoch();
        let node = peer_health_node(
            schedule,
            BlockId::new(tip.visible_tip_height, tip.visible_tip_hash),
        )?;
        let target = zinder_source::NodeTarget::new(
            schedule.network(),
            node.url(),
            zinder_source::NodeAuth::None,
            Duration::from_secs(2),
            zinder_source::DEFAULT_MAX_JSON_RPC_RESPONSE_BYTES,
        )
        .with_health(Some(zinder_source::NodeHealthConfig::new(
            ready_url.to_owned(),
            PEER_HEALTH_POLL_INTERVAL,
            0.999,
            10,
        )));
        let witness = NodeTipWitness::for_poll_interval(PEER_HEALTH_POLL_INTERVAL)
            .with_outage_withdrawal_delay(PEER_HEALTH_WITHDRAWAL_DELAY);
        let adapter = LightwalletdGrpcAdapter::for_light_wallet(
            CanonicalReaderSlot::new(Arc::new(PostgresSnapshotReader::new(snapshot))),
            ZebraJsonRpcSource::from_node_target(&target)?,
            Duration::from_secs(1),
            std::num::NonZeroU32::MIN,
            ForwardedReadLimit::default(),
        )
        .with_stale_tip_limit(crate::StaleTipLimit::after(Duration::from_mins(25)))
        .with_node_tip_witness(witness.clone());
        let readiness = LightWalletServingReadiness::new(Readiness::default());
        readiness.publish_storage(ReadinessState::ready(Some(tip.visible_tip_height.value())));
        readiness
            .dependencies()
            .canonical_admission()
            .publish_input(ReadinessInput::IngestControl, ReadinessCause::Ready);
        eyre::ensure!(
            tip_call_answers(&adapter).await? == (false, false),
            "a stale tip without a reading must refuse"
        );
        let cancel = CancellationToken::new();
        let probe = adapter.spawn_node_probe_with_tip_witness(
            readiness.dependencies(),
            PEER_HEALTH_POLL_INTERVAL,
            cancel.clone(),
            witness,
        );
        let checked = check_peer_health_transitions(&adapter, &readiness, ready_answer).await;
        cancel.cancel();
        probe.await?;
        checked
    }

    async fn check_peer_health_transitions(
        adapter: &LightwalletdGrpcAdapter<crate::NodeBackedLightWallet>,
        readiness: &LightWalletServingReadiness,
        ready_answer: &watch::Sender<ReadyAnswer>,
    ) -> eyre::Result<()> {
        wait_for_node_health(readiness, |cause| {
            reports_reason(cause, "insufficient peers")
        })
        .await?;
        eyre::ensure!(
            tip_call_answers(adapter).await? == (false, false),
            "the first peer report must not vouch"
        );
        eyre::ensure!(
            readiness.runtime().report().is_ready,
            "peer health must not close stored reads"
        );
        ready_answer.send_replace(Some((200, "ok")));
        wait_for_tip_calls(adapter, true).await?;
        for reason in ["syncing", "no tip", "insufficient peers"] {
            ready_answer.send_replace(Some((503, reason)));
            wait_for_node_health(readiness, |cause| reports_reason(cause, reason)).await?;
            wait_for_tip_calls(adapter, false).await?;
            ready_answer.send_replace(Some((200, "ok")));
            wait_for_tip_calls(adapter, true).await?;
        }
        // A quiet chain raises Zebra's age-derived reports. An unanswered
        // `/ready` falls back to JSON-RPC, which a Regtest node passes.
        for answer in [
            Some((503, "tip_age=1800s")),
            Some((503, "lag=24 blocks")),
            None,
        ] {
            ready_answer.send_replace(answer);
            wait_for_node_health(readiness, |cause| match answer {
                Some((_, reason)) => reports_reason(cause, reason),
                None => *cause == ReadinessCause::Ready,
            })
            .await?;
            tokio::time::sleep(PEER_HEALTH_WITHDRAWAL_DELAY + 3 * PEER_HEALTH_POLL_INTERVAL).await;
            eyre::ensure!(
                tip_call_answers(adapter).await? == (true, true),
                "{answer:?} must keep vouching"
            );
        }
        Ok(())
    }

    fn reports_reason(cause: &ReadinessCause, reason: &str) -> bool {
        let ReadinessCause::UpstreamNotReady(detail) = cause else {
            return false;
        };
        detail.upstream_health.source == zinder_source::UPSTREAM_HEALTH_SOURCE_ZEBRA_READY_ENDPOINT
            && detail.upstream_health.reason == reason
    }

    async fn wait_for_node_health(
        readiness: &LightWalletServingReadiness,
        reported: impl Fn(&ReadinessCause) -> bool + Send + Sync,
    ) -> eyre::Result<()> {
        let node_health = readiness.dependencies();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !node_health
                .canonical_admission()
                .input_cause(ReadinessInput::NodeSource)
                .is_some_and(|cause| reported(&cause))
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| eyre::eyre!("the node probe never reported the expected health"))
    }

    async fn wait_for_tip_calls(
        adapter: &LightwalletdGrpcAdapter<crate::NodeBackedLightWallet>,
        answer: bool,
    ) -> eyre::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            while tip_call_answers(adapter).await? != (answer, answer) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<_, eyre::Report>(())
        })
        .await
        .map_err(|_| eyre::eyre!("tip calls never settled on answering={answer}"))?
    }

    /// Returns whether `GetLatestBlock` and `GetLightdInfo` answer, after
    /// checking that each refusal is a stale-tip `UNAVAILABLE` and that the
    /// stored tip block still answers.
    async fn tip_call_answers(
        adapter: &LightwalletdGrpcAdapter<crate::NodeBackedLightWallet>,
    ) -> eyre::Result<(bool, bool)> {
        use zinder_proto::compat::lightwalletd::{
            BlockId as WireBlockId, ChainSpec, Empty,
            compact_tx_streamer_server::CompactTxStreamer as _,
        };
        let latest = adapter
            .get_latest_block(tonic::Request::new(ChainSpec::default()))
            .await;
        let info = adapter
            .get_lightd_info(tonic::Request::new(Empty::default()))
            .await;
        for status in [latest.as_ref().err(), info.as_ref().err()]
            .into_iter()
            .flatten()
        {
            eyre::ensure!(status.code() == tonic::Code::Unavailable, "{status}");
        }
        let stored = adapter
            .get_block(tonic::Request::new(WireBlockId {
                height: 1,
                hash: Vec::new(),
            }))
            .await?
            .into_inner();
        eyre::ensure!(stored.height == 1, "stored read returned {}", stored.height);
        Ok((latest.is_ok(), info.is_ok()))
    }

    /// Serves Zebra's `/ready` with the answer `answer_feed` holds when each
    /// request arrives.
    async fn serve_ready_endpoint(
        answer_feed: watch::Receiver<ReadyAnswer>,
    ) -> eyre::Result<(String, JoinHandle<()>)> {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/ready", listener.local_addr()?);
        let server = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                if stream.set_nodelay(true).is_err() {
                    continue;
                }
                let mut request = [0_u8; 1024];
                if stream.read(&mut request).await.is_err() {
                    continue;
                }
                let reply = *answer_feed.borrow();
                let Some((status, body)) = reply else {
                    continue;
                };
                let response = format!(
                    "HTTP/1.1 {status} {}\r\nContent-Length: {}\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n{body}",
                    if status == 200 {
                        "OK"
                    } else {
                        "Service Unavailable"
                    },
                    body.len()
                );
                if stream.write_all(response.as_bytes()).await.is_ok() {
                    stream.shutdown().await.ok();
                }
            }
        });
        Ok((url, server))
    }

    /// Starts a Regtest node that passes light-wallet verification for a
    /// store serving `schedule` at `tip`, and reports `tip` as its own.
    fn peer_health_node(
        schedule: &zinder_core::NetworkUpgradeActivations,
        tip: BlockId,
    ) -> eyre::Result<zinder_testkit::JsonRpcTestServer> {
        use serde_json::json;
        use zinder_testkit::{RpcReply, method};
        let height = tip.height.value();
        let blockchain_info = RpcReply::blockchain_info(
            json!({"blocks": height, "estimatedheight": height, "verificationprogress": 1.0}),
            schedule,
        )?;
        zinder_testkit::JsonRpcTestServer::start([
            method("rpc.discover").reply_with(|_| {
                RpcReply::result(json!({"openrpc": "1.3.2", "methods": [
                    {"name": "rpc.discover"},
                    {"name": "sendrawtransaction"},
                    {"name": "getstandardfee"},
                ]}))
            }),
            method("getblockchaininfo").reply_with(move |_| blockchain_info.clone()),
            method("getblockhash").reply_with(move |_| {
                RpcReply::result(json!(zinder_core::wire::encode_rpc_block_hash_hex(
                    tip.hash
                )))
            }),
            method("getbestblockheightandhash").reply_with(move |_| {
                RpcReply::result(json!({"height": height, "hash": tip.hash.as_bytes()}))
            }),
        ])
    }

    /// The wallet role answers tip calls for an old tip its node still reports.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a disposable PostgreSQL database"]
    async fn postgres_wallet_tip_calls_answer_on_a_quiet_chain() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_quiet_chain_{}", std::process::id());
        let wallet_schema = format!("{schema}_wallet");
        let pool = zinder_postgres::PostgresPoolConfig::new(url.clone().into(), &schema);
        let wallet_pool =
            zinder_postgres::PostgresPoolConfig::new(url.clone().into(), &wallet_schema);
        let segments = tempfile::tempdir()?;
        let blobs: Arc<dyn zinder_segment_store::SegmentBlobStore> = Arc::new(
            zinder_segment_store::FsSegmentBlobStore::open(segments.path())?,
        );
        let schedule = zinder_testkit::sample_regtest_upgrade_activations();
        let writer = build_slot_store(
            zinder_postgres::PostgresWriterConfig::new(
                pool.clone(),
                Arc::clone(&blobs),
                "quiet-chain",
            ),
            &schedule,
        )
        .await?;
        zinder_postgres::upgrade_wallet_schema(&wallet_pool, &schema, schedule.network()).await?;
        zinder_wallet_projector::postgres_build::build_postgres_wallet_from_canonical(
            zinder_wallet_projector::postgres_build::PostgresWalletBuildOptions::new(
                PostgresReaderConfig::new(pool, blobs, schedule.network()),
                wallet_pool,
                "quiet-chain",
                1,
            ),
        )
        .await?;
        let node = peer_health_node(&schedule, writer.event_fence().visible_tip())?;
        let mut config = listener_config(
            &[
                ("ZINDER_DEPLOYMENT__PRESET", "wallet"),
                ("ZINDER_WALLET__POSTGRES__READ_URL", &url),
                ("ZINDER_WALLET__POSTGRES__SCHEMA", &wallet_schema),
            ],
            &url,
            &schema,
            segments.path(),
            &node.url(),
        )?;
        config.canonical_reorg_policy = zinder_store::CanonicalReorgPolicy::new(1)?;
        let checked = check_wallet_tip_calls_answer(&config).await;
        let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(conn);
        client
            .batch_execute(&format!(
                "DROP SCHEMA {wallet_schema} CASCADE; DROP SCHEMA {schema} CASCADE"
            ))
            .await?;
        driver.abort();
        checked
    }

    async fn check_wallet_tip_calls_answer(config: &LightwalletdConfig) -> eyre::Result<()> {
        use zinder_proto::compat::lightwalletd::{ChainSpec, Empty};

        let runtime = SupervisedRuntime::new(crate::runtime::SERVICE.name);
        let readiness = Readiness::default();
        let serving_readiness = WalletServingReadiness::for_postgres(readiness.clone());
        let opened = open_initial_postgres_wallet_pair(config, &serving_readiness).await?;
        let incoming = TcpListener::bind("127.0.0.1:0").await?;
        let address = incoming.local_addr()?;
        let (server, tasks, _forwarded_read_warnings) = build_wallet_server_and_tasks(
            config,
            (&runtime, &readiness, &serving_readiness, incoming),
            opened,
            build_node_broadcast(config.broadcaster.as_ref(), &config.node_fallbacks)?,
            (None, runtime.stopping()),
        )?;
        let shutdown = runtime.shutdown_request();
        let supervised = tokio::spawn(runtime.supervise(server, tasks, move || {
            serving_readiness.publish_shutting_down();
        }));
        let mut client = LightwalletdClient::connect(format!("http://{address}")).await?;
        let mut refusal = None;
        let answered = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let latest = client.get_latest_block(ChainSpec {}).await;
                let info = client.get_lightd_info(Empty {}).await;
                match latest.and(info) {
                    Ok(_) => break,
                    Err(status) => refusal = Some(status),
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        shutdown.request();
        drop(client);
        supervised.await??;
        answered.map_err(|_| eyre::eyre!("tip calls kept refusing: {refusal:?}"))
    }

    /// The halt a writer of the one-block reorg window records.
    const REORG_HALT: zinder_postgres::PostgresWriterReorgHalt =
        zinder_postgres::PostgresWriterReorgHalt {
            required_depth: 2,
            configured_window_blocks: 1,
            covered_depth_blocks: 1,
        };
    /// How long the listener may take to observe a record the writer changed.
    const HALT_REFRESH_DEADLINE: Duration = Duration::from_secs(10);

    type LightwalletdClient =
        zinder_proto::compat::lightwalletd::compact_tx_streamer_client::CompactTxStreamerClient<
            tonic::transport::Channel,
        >;
    type MempoolStream = tonic::Streaming<zinder_proto::compat::lightwalletd::RawTransaction>;

    /// A recorded reorg halt refuses calls at the listener and ends an open
    /// `GetMempoolStream` with `REORG_WINDOW_EXCEEDED` until the writer
    /// clears it.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a disposable PostgreSQL database"]
    async fn postgres_reorg_halt_refuses_the_listener_until_the_writer_clears_it()
    -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_reorg_halt_{}", std::process::id());
        let pool = zinder_postgres::PostgresPoolConfig::new(url.clone().into(), &schema);
        let segments = tempfile::tempdir()?;
        let blobs: Arc<dyn zinder_segment_store::SegmentBlobStore> = Arc::new(
            zinder_segment_store::FsSegmentBlobStore::open(segments.path())?,
        );
        let schedule = zinder_testkit::sample_regtest_upgrade_activations();
        let writer = build_slot_store(
            zinder_postgres::PostgresWriterConfig::new(
                pool.clone(),
                Arc::clone(&blobs),
                "reorg-halt",
            ),
            &schedule,
        )
        .await?;
        let tip = writer.event_fence().visible_tip();
        let mut mempool = writer.open_mempool_writer().await?;
        mempool
            .replace_snapshot(
                &[fixture_mempool_entry(writer.visible_epoch(), 7)?],
                &[],
                UnixTimestampMillis::now(),
                tip,
            )
            .await?;
        let node = peer_health_node(&schedule, tip)?;
        let config = halt_listener_config(&url, &schema, segments.path(), &node.url())?;
        let reader_cfg = PostgresReaderConfig::new(pool, blobs, schedule.network());
        let checked = check_reorg_halt_at_the_listener(&config, &reader_cfg, &writer).await;
        drop(mempool);
        let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(conn);
        client
            .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
            .await?;
        driver.abort();
        checked
    }

    async fn check_reorg_halt_at_the_listener(
        config: &LightwalletdConfig,
        reader_cfg: &PostgresReaderConfig,
        writer: &zinder_postgres::PostgresCanonicalWriter,
    ) -> eyre::Result<()> {
        let mut listener = Box::pin(HaltListener::serve(config, reader_cfg)).await?;
        let checked = listener.check_halt_lifecycle(writer).await;
        let stopped = listener.shut_down().await;
        checked.and(stopped)
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a disposable PostgreSQL database"]
    async fn postgres_upstream_tip_regression_refuses_listener_and_ends_stream_across_restart()
    -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_tip_regressed_{}", std::process::id());
        let pool = zinder_postgres::PostgresPoolConfig::new(url.clone().into(), &schema);
        let segments = tempfile::tempdir()?;
        let blobs: Arc<dyn zinder_segment_store::SegmentBlobStore> = Arc::new(
            zinder_segment_store::FsSegmentBlobStore::open(segments.path())?,
        );
        let schedule = zinder_testkit::sample_regtest_upgrade_activations();
        let writer = build_slot_store(
            zinder_postgres::PostgresWriterConfig::new(
                pool.clone(),
                Arc::clone(&blobs),
                "tip-regressed",
            ),
            &schedule,
        )
        .await?;
        let tip = writer.event_fence().visible_tip();
        let mut mempool = writer.open_mempool_writer().await?;
        mempool
            .replace_snapshot(
                &[fixture_mempool_entry(writer.visible_epoch(), 7)?],
                &[],
                UnixTimestampMillis::now(),
                tip,
            )
            .await?;
        let node = peer_health_node(&schedule, tip)?;
        let config = halt_listener_config(&url, &schema, segments.path(), &node.url())?;
        let reader_cfg = PostgresReaderConfig::new(pool, blobs, schedule.network());
        let checked = check_tip_regression_at_the_listener(&config, &reader_cfg, &writer).await;
        drop(mempool);
        let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(conn);
        client
            .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
            .await?;
        driver.abort();
        checked
    }

    async fn check_tip_regression_at_the_listener(
        config: &LightwalletdConfig,
        reader_cfg: &PostgresReaderConfig,
        writer: &zinder_postgres::PostgresCanonicalWriter,
    ) -> eyre::Result<()> {
        let mut listener = Box::pin(HaltListener::serve(config, reader_cfg)).await?;
        let checked = check_tip_regression_before_restart(&mut listener, writer).await;
        let stopped = listener.shut_down().await;
        checked.and(stopped)?;

        let mut restarted = Box::pin(HaltListener::serve(config, reader_cfg)).await?;
        let restart_check = check_tip_regression_after_restart(&mut restarted, writer).await;
        let stopped_restart = restarted.shut_down().await;
        restart_check.and(stopped_restart)
    }

    async fn check_tip_regression_before_restart(
        listener: &mut HaltListener,
        writer: &zinder_postgres::PostgresCanonicalWriter,
    ) -> eyre::Result<()> {
        let tip = writer.event_fence().visible_tip();
        let observed = zinder_core::BlockHeight::new(tip.height.value().saturating_sub(1));
        let expected = zinder_proto::v1::ops::UpstreamTipRegressedDetail {
            local_tip_height: tip.height.value(),
            observed_tip_height: observed.value(),
        };
        listener.stored_block().await?;
        let mut stream = listener.mempool_stream().await?;

        publish_test_freshness(
            writer,
            zinder_core::ChainFreshnessState::Disconnected,
            None,
            None,
        )
        .await?;
        tokio::time::sleep(Duration::from_millis(150)).await;
        listener.stored_block().await?;

        publish_test_freshness(
            writer,
            zinder_core::ChainFreshnessState::AwaitingReplacement,
            None,
            Some(observed),
        )
        .await?;
        assert_tip_regressed(&listener.await_refusal().await?, expected)?;
        assert_tip_regressed(&mempool_stream_end(&mut stream).await?, expected)?;
        Ok(())
    }

    async fn check_tip_regression_after_restart(
        restarted: &mut HaltListener,
        writer: &zinder_postgres::PostgresCanonicalWriter,
    ) -> eyre::Result<()> {
        let tip = writer.event_fence().visible_tip();
        let observed = tip.height.value().saturating_sub(1);
        let expected = zinder_proto::v1::ops::UpstreamTipRegressedDetail {
            local_tip_height: tip.height.value(),
            observed_tip_height: observed,
        };
        let err = restarted
            .stored_block()
            .await
            .err()
            .ok_or_else(|| eyre::eyre!("restarted listener served stale block"))?;
        assert_tip_regressed(&err, expected)?;

        publish_test_freshness(
            writer,
            zinder_core::ChainFreshnessState::Current,
            Some(tip),
            Some(tip.height),
        )
        .await?;
        restarted.await_admission_any_refusal().await?;
        let _reopened = restarted.mempool_stream().await?;
        Ok(())
    }

    async fn publish_test_freshness(
        writer: &zinder_postgres::PostgresCanonicalWriter,
        state: zinder_core::ChainFreshnessState,
        confirmed_block: Option<BlockId>,
        committed_height: Option<zinder_core::BlockHeight>,
    ) -> eyre::Result<()> {
        writer
            .writer_freshness_publisher()
            .publish(
                &zinder_core::ChainFreshness::observed(
                    state,
                    std::time::SystemTime::now(),
                    Duration::ZERO,
                    confirmed_block,
                    zinder_core::UpstreamHeights {
                        committed_height,
                        estimated_height: None,
                    },
                ),
                Duration::ZERO,
            )
            .await?;
        Ok(())
    }

    fn assert_tip_regressed(
        status: &tonic::Status,
        expected: zinder_proto::v1::ops::UpstreamTipRegressedDetail,
    ) -> eyre::Result<()> {
        eyre::ensure!(
            status.code() == tonic::Code::Unavailable,
            "expected UNAVAILABLE, got {status:?}"
        );
        eyre::ensure!(
            zinder_proto::wire::upstream_tip_regressed_refusal(status) == Some(expected),
            "expected upstream_tip_regressed={expected:?}, got {status:?}"
        );
        Ok(())
    }

    /// Light-wallet serving configuration for a store in `schema`, served
    /// with the node at `node_url`.
    fn halt_listener_config(
        url: &str,
        schema: &str,
        segments: &std::path::Path,
        node_url: &str,
    ) -> eyre::Result<LightwalletdConfig> {
        listener_config(
            &[("ZINDER_DEPLOYMENT__PRESET", "light-wallet")],
            url,
            schema,
            segments,
            node_url,
        )
    }

    /// Serving configuration for the role `role_settings` select.
    fn listener_config(
        role_settings: &[(&str, &str)],
        url: &str,
        schema: &str,
        segments: &std::path::Path,
        node_url: &str,
    ) -> eyre::Result<LightwalletdConfig> {
        let segments = segments
            .to_str()
            .ok_or_else(|| eyre::eyre!("the segment directory path is not UTF-8"))?;
        let environment = [
            ("ZINDER_NETWORK__NAME", "zcash-regtest"),
            ("ZINDER_NODE__JSON_RPC_ADDR", node_url),
            ("ZINDER_STORAGE__ENGINE", "postgres"),
            ("ZINDER_STORAGE__POSTGRES__READ_URL", url),
            ("ZINDER_STORAGE__POSTGRES__SCHEMA", schema),
            ("ZINDER_STORAGE__POSTGRES__SSL_MODE", "disable"),
            ("ZINDER_STORAGE__SEGMENT_STORE__BACKEND", "fs"),
            ("ZINDER_STORAGE__SEGMENT_STORE__PATH", segments),
        ]
        .iter()
        .chain(role_settings)
        .map(|(key, setting)| ((*key).to_owned(), (*setting).to_owned()))
        .collect::<Vec<_>>();
        Ok(super::super::load_lightwalletd_config_with_env(
            None,
            super::super::LightwalletdConfigOverrides::default(),
            environment,
        )?)
    }

    /// The `PostgreSQL` light-wallet listener, its tasks, and its readiness,
    /// as [`run_postgres_canonical`] composes them.
    struct HaltListener {
        client: LightwalletdClient,
        shutdown: zinder_runtime::ShutdownRequest,
        supervised: JoinHandle<Result<(), zinder_runtime::RuntimeSupervisionError>>,
        _forwarded_read_warnings: DropGuard,
    }

    impl HaltListener {
        /// Opens the store and publishes the readiness its first fence
        /// carries before serving, as the runtime does.
        async fn serve(
            config: &LightwalletdConfig,
            reader_cfg: &PostgresReaderConfig,
        ) -> eyre::Result<Self> {
            let runtime = SupervisedRuntime::new(crate::runtime::SERVICE.name);
            let readiness = Readiness::default();
            let serving_readiness =
                LightWalletServingReadiness::with_node_observed(readiness.clone());
            let source = admit_light_wallet_source(config)?;
            let (pg_reader, snapshot, fence) = open_postgres_canonical(
                reader_cfg,
                zinder_store::CanonicalReorgPolicy::new(1)?,
                &serving_readiness.dependencies(),
            )
            .await?;
            let epoch = snapshot.chain_epoch();
            serving_readiness.runtime().set_served_chain_epoch(&epoch);
            publish_postgres_storage_readiness(
                &serving_readiness.dependencies(),
                &fence,
                config.storage.serving_pair_staleness_ceiling,
                Some(&pg_reader.mempool_reader()),
            )
            .await;
            let slot = CanonicalReaderSlot::new(ServedCanonicalReader::Postgres(Arc::new(
                PostgresSnapshotReader::new(snapshot.clone()),
            )));
            let incoming = TcpListener::bind("127.0.0.1:0").await?;
            let address = incoming.local_addr()?;
            let poll_interval = node_poll_interval(config);
            let (tip_tx, tip_rx) = watch::channel(epoch.id.value());
            let (server, tasks, forwarded_read_warnings) = build_server_and_tasks(
                config,
                (&runtime, &readiness, &serving_readiness, incoming),
                (
                    slot,
                    pg_reader,
                    snapshot,
                    fence.lease_active.then(Instant::now),
                ),
                (source, poll_interval, tip_tx, tip_rx),
                (
                    NodeTipWitness::for_poll_interval(poll_interval),
                    None,
                    runtime.stopping(),
                ),
            )?;
            let shutdown = runtime.shutdown_request();
            let supervised = tokio::spawn(runtime.supervise(server, tasks, move || {
                serving_readiness.publish_shutting_down();
            }));
            let client = LightwalletdClient::connect(format!("http://{address}")).await?;
            Ok(Self {
                client,
                shutdown,
                supervised,
                _forwarded_read_warnings: forwarded_read_warnings,
            })
        }

        /// Serves before the halt, refuses calls and ends the stream opened
        /// before it during the halt, and serves again once it clears.
        async fn check_halt_lifecycle(
            &mut self,
            writer: &zinder_postgres::PostgresCanonicalWriter,
        ) -> eyre::Result<()> {
            self.stored_block().await?;
            let mut opened_before_halt = self.mempool_stream().await?;

            writer.record_reorg_halt(REORG_HALT).await?;
            assert_reorg_halt(&self.await_refusal().await?)?;
            assert_reorg_halt(&mempool_stream_end(&mut opened_before_halt).await?)?;

            eyre::ensure!(
                writer.clear_reorg_halt().await?,
                "the store must hold the halt"
            );
            self.await_admission().await?;
            let _reopened = self.mempool_stream().await?;
            Ok(())
        }

        /// Reads a block the store holds, which needs no node.
        async fn stored_block(&mut self) -> Result<(), tonic::Status> {
            self.client
                .get_block(zinder_proto::compat::lightwalletd::BlockId {
                    height: 1,
                    hash: Vec::new(),
                })
                .await?;
            Ok(())
        }

        /// Opens `GetMempoolStream` and waits for the snapshot entry, so the
        /// stream is open before the test goes on.
        async fn mempool_stream(&mut self) -> eyre::Result<MempoolStream> {
            let mut stream = self
                .client
                .get_mempool_stream(zinder_proto::compat::lightwalletd::Empty {})
                .await?
                .into_inner();
            let first = tokio::time::timeout(HALT_REFRESH_DEADLINE, stream.message())
                .await??
                .ok_or_else(|| eyre::eyre!("the mempool stream ended before its snapshot"))?;
            eyre::ensure!(
                first.data == 7_u32.to_be_bytes().repeat(4),
                "the mempool stream sent {first:?}"
            );
            Ok(stream)
        }

        /// Waits for the refresh that reads the halt and returns the refusal.
        async fn await_refusal(&mut self) -> eyre::Result<tonic::Status> {
            let deadline = Instant::now() + HALT_REFRESH_DEADLINE;
            loop {
                if let Err(status) = self.stored_block().await {
                    return Ok(status);
                }
                eyre::ensure!(
                    Instant::now() < deadline,
                    "the listener kept serving after the writer recorded its halt"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }

        /// Waits for the refresh that reads the writer's clear.
        async fn await_admission(&mut self) -> eyre::Result<()> {
            let deadline = Instant::now() + HALT_REFRESH_DEADLINE;
            while let Err(status) = self.stored_block().await {
                assert_reorg_halt(&status)?;
                eyre::ensure!(
                    Instant::now() < deadline,
                    "the listener kept refusing after the writer cleared its halt"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Ok(())
        }

        async fn await_admission_any_refusal(&mut self) -> eyre::Result<()> {
            let deadline = Instant::now() + HALT_REFRESH_DEADLINE;
            while self.stored_block().await.is_err() {
                eyre::ensure!(
                    Instant::now() < deadline,
                    "the listener kept refusing after recovery"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Ok(())
        }

        /// Stops the listener, so it releases its reader before the test
        /// drops the schema.
        async fn shut_down(self) -> eyre::Result<()> {
            let Self {
                client,
                shutdown,
                supervised,
                _forwarded_read_warnings: forwarded_read_warnings,
            } = self;
            shutdown.request();
            drop(client);
            supervised.await??;
            drop(forwarded_read_warnings);
            Ok(())
        }
    }

    /// Returns the status an open mempool stream ends with, which must follow
    /// no further transaction.
    async fn mempool_stream_end(stream: &mut MempoolStream) -> eyre::Result<tonic::Status> {
        match tokio::time::timeout(HALT_REFRESH_DEADLINE, stream.message()).await {
            Ok(Err(status)) => Ok(status),
            Ok(Ok(Some(transaction))) => Err(eyre::eyre!(
                "the halted mempool stream sent {transaction:?}"
            )),
            Ok(Ok(None)) => Err(eyre::eyre!(
                "the halted mempool stream ended without a status"
            )),
            Err(_) => Err(eyre::eyre!(
                "the mempool stream kept running after the writer halted"
            )),
        }
    }

    /// Checks that `status` is the typed refusal of [`REORG_HALT`].
    fn assert_reorg_halt(status: &tonic::Status) -> eyre::Result<()> {
        use tonic_types::StatusExt as _;

        eyre::ensure!(
            status.code() == tonic::Code::FailedPrecondition,
            "expected FAILED_PRECONDITION, got {status:?}"
        );
        let details = status.get_error_details();
        let error_info = details
            .error_info()
            .ok_or_else(|| eyre::eyre!("the halt refusal carries no ErrorInfo: {status:?}"))?;
        eyre::ensure!(
            error_info.reason
                == zinder_proto::v1::ops::ErrorReason::ReorgWindowExceeded.as_str_name(),
            "expected REORG_WINDOW_EXCEEDED, got {status:?}"
        );
        let depths =
            zinder_proto::wire::decode_reorg_window_exceeded_metadata(&error_info.metadata);
        eyre::ensure!(
            depths.replacement_depth_blocks == Some(u64::from(REORG_HALT.required_depth))
                && depths.reorg_window_blocks
                    == Some(u64::from(REORG_HALT.configured_window_blocks))
                && depths.covered_depth_blocks == Some(u64::from(REORG_HALT.covered_depth_blocks)),
            "the refusal must carry the recorded depths, got {status:?}"
        );
        Ok(())
    }
}
