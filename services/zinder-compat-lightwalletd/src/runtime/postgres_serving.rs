//! PostgreSQL + object-storage canonical serving composition for lightwalletd.

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use tokio::{net::TcpListener, sync::watch, task::JoinHandle, time::Instant};
use tokio_util::sync::{CancellationToken, DropGuard};
use zinder_core::{ChainEpoch, wire::encode_zinder_native_chain_name};
use zinder_postgres::{
    PostgresCanonicalReader as PgCanonicalReader, PostgresCanonicalSnapshot, PostgresReaderConfig,
    PostgresStoreError, PostgresWriterFenceStatus, PostgresWriterUpgradePark,
};
use zinder_query::{
    ForwardedReadConfigSection, ForwardedReadLimit, PostgresCanonicalReader, ServedCanonicalReader,
    build_postgres_pool_config, build_segment_blob_store,
};
use zinder_runtime::{
    ConfigError, Readiness, ReadinessCause, ReadinessInput, ReadinessState, RuntimeService,
    StartupPhase, SupervisedRuntime, SupervisedTasks, spawn_ops_endpoint_for,
};
use zinder_source::{DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS, NodeSource as _, ZebraJsonRpcSource};
use zinder_store::RawBlobRetention;

use super::{
    LightwalletdConfig, LightwalletdConfigError, configured_ping, configured_tip_wait,
    light_wallet_serving::LightWalletServingReadiness, listener,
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
    let mut ops_handle = spawn_ops_endpoint_for(
        RuntimeService::CompatLightwalletd,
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
        () = cancel.cancelled() => return Ok(()),
        opened = opening => opened?,
        error = zinder_runtime::OpsEndpointHandle::startup_failure(ops_handle.as_mut()) => return Err(error.into()),
    };
    let last_active_lease_at = initial_fence.lease_active.then(Instant::now);
    let initial_epoch = initial_snapshot.chain_epoch();
    let pg_reader_view = Arc::new(PostgresCanonicalReader::new(initial_snapshot));
    let slot = CanonicalReaderSlot::new(ServedCanonicalReader::Postgres(pg_reader_view));
    serving_readiness
        .runtime()
        .set_served_chain_epoch(&initial_epoch);
    publish_pg_storage_readiness(
        &serving_readiness,
        &initial_fence,
        config.storage.serving_pair_staleness_ceiling,
        &pg_reader.mempool_reader(),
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
        (
            slot,
            pg_reader,
            EpochFloor(initial_epoch),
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
    (slot, pg_reader, epoch_floor, last_active_lease_at): (
        CanonicalReaderSlot,
        PgCanonicalReader,
        EpochFloor,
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
    let publisher_handle = spawn_postgres_refresh_task(
        pg_reader,
        slot.clone(),
        serving_readiness.clone(),
        tip_tx,
        RefreshTaskParams {
            epoch_floor,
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
    let node_probe = adapter.spawn_node_readiness_probe(
        serving_readiness.dependencies(),
        poll_interval,
        cancel.clone(),
    );
    let witness_task =
        spawn_direct_node_tip_witness(source, node_tip_witness, poll_interval, cancel);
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
        .with("node-tip witness", witness_task)
        .with_operations_endpoint(ops_handle);
    Ok((server, tasks, stop_forwarded_read_warnings))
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
    zinder_postgres::wait_for_runtime_role(&pool_cfg, zinder_postgres::PostgresRuntimeRole::Reader)
        .await?;
    let blob_store = build_segment_blob_store(seg_settings)?;
    let mut reader_cfg = PostgresReaderConfig::new(pool_cfg, blob_store, config.network);
    reader_cfg.min_reorg_window_blocks = config.canonical_reorg_policy.reorg_window_blocks();
    reader_cfg.require_raw_blobs =
        config.storage.expected_raw_blob_retention != RawBlobRetention::None;

    wait_for_ready_store(&reader_cfg, serving_readiness).await
}

async fn wait_for_ready_store(
    reader_cfg: &PostgresReaderConfig,
    serving_readiness: &LightWalletServingReadiness,
) -> Result<
    (
        PgCanonicalReader,
        PostgresCanonicalSnapshot,
        PostgresWriterFenceStatus,
    ),
    LightwalletdConfigError,
> {
    let mut first_wait = true;
    loop {
        match PgCanonicalReader::open(reader_cfg.clone()).await {
            Ok(opened) => return Ok(opened),
            Err(PostgresStoreError::StoreNotReady { schema }) => {
                if first_wait {
                    tracing::info!(
                        target: "zinder::compat_lightwalletd",
                        %schema,
                        "waiting for PostgreSQL canonical construction to become ready"
                    );
                    first_wait = false;
                }
                serving_readiness.publish_storage(ReadinessState::syncing(None, None, None));
            }
            Err(PostgresStoreError::Header(refusal)) => {
                serving_readiness
                    .report_header_refusal(refusal)
                    .map_err(PostgresStoreError::Header)?;
            }
            Err(error) => return Err(LightwalletdConfigError::PostgresStore(error)),
        }
        tokio::time::sleep(OPEN_RETRY_INTERVAL).await;
    }
}

struct RefreshTaskParams {
    epoch_floor: EpochFloor,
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
                let dependencies = readiness.dependencies();
                let canonical = dependencies.canonical_admission();
                canonical.publish_input(ReadinessInput::IngestControl, ReadinessCause::WriterStatusUnavailable);
                let mut storage = canonical.admission_state();
                if matches!(storage.cause, ReadinessCause::ServingPairStale { .. }) {
                    storage.cause = ReadinessCause::Ready;
                    canonical.publish_admission(storage);
                }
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
        let staleness_ceiling = params.staleness_ceiling;
        let interval = params.catchup_interval.min(staleness_ceiling / 2);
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
                    match params.epoch_floor.advance(epoch) {
                        Ok(true) => {
                            let pg_reader_view = Arc::new(PostgresCanonicalReader::new(snapshot));
                            let _retired =
                                slot.publish(ServedCanonicalReader::Postgres(pg_reader_view));
                            tip_tx.send_replace(epoch.id.value());
                            serving_readiness.runtime().set_served_chain_epoch(&epoch);
                        }
                        Ok(false) => {}
                        Err(refusal) => {
                            serving_readiness.publish_storage(refusal);
                            continue;
                        }
                    }
                    if fence.lease_active {
                        params.last_active_lease_at = Some(Instant::now());
                    }
                    let probe = Box::pin(publish_pg_storage_readiness(
                        &serving_readiness,
                        &fence,
                        staleness_ceiling,
                        &mempool_reader,
                    ));
                    params.within_attestation(&serving_readiness, probe).await;
                }
                Err(PostgresStoreError::StoreNotReady { .. }) => {
                    serving_readiness.publish_storage(ReadinessState::syncing(None, None, None));
                }
                Err(PostgresStoreError::Header(refusal)) => {
                    serving_readiness
                        .report_header_refusal(refusal)
                        .map_err(PostgresStoreError::Header)?;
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

struct EpochFloor(ChainEpoch);

impl EpochFloor {
    fn advance(&mut self, observed: ChainEpoch) -> Result<bool, ReadinessState> {
        match observed.id.cmp(&self.0.id) {
            std::cmp::Ordering::Less => Err(ReadinessState::replica_lagging(
                self.0.id.value() - observed.id.value(),
                Some(self.0.visible_tip_height.value()),
            )),
            std::cmp::Ordering::Equal if observed != self.0 => {
                Err(ReadinessState::not_ready(ReadinessCause::SchemaMismatch))
            }
            std::cmp::Ordering::Equal => Ok(false),
            std::cmp::Ordering::Greater => {
                self.0 = observed;
                Ok(true)
            }
        }
    }
}

async fn publish_pg_storage_readiness(
    serving_readiness: &LightWalletServingReadiness,
    fence: &PostgresWriterFenceStatus,
    staleness_ceiling: Duration,
    mempool_reader: &zinder_postgres::PostgresMempoolReader,
) {
    publish_pg_readiness(serving_readiness, fence, staleness_ceiling, async {
        matches!(mempool_reader.live_heartbeat_age().await, Ok(Some(_)))
    })
    .await;
}

/// Publishes the admission and the writer's upgrade hold that `fence`
/// carries in one publication, then the ingest-control dependency once
/// `mempool_live` answers whether the mempool heartbeat is live.
///
/// The fence alone decides whether traffic is admitted, so a refusal it
/// carries, such as a hold recorded with an unconfirmed tip, reaches request
/// gates while a slow heartbeat probe is still running. The dependency never
/// closes the traffic gate, so it can follow.
async fn publish_pg_readiness(
    serving_readiness: &LightWalletServingReadiness,
    fence: &PostgresWriterFenceStatus,
    staleness_ceiling: Duration,
    mempool_live: impl Future<Output = bool>,
) {
    let expired_for = Duration::from_millis(fence.lease_expires_in_ms.min(0).unsigned_abs());
    let within_ceiling = fence.owner_id.is_some() && expired_for < staleness_ceiling;
    let dependencies = serving_readiness.dependencies();
    let canonical_admission = dependencies.canonical_admission();
    canonical_admission.publish_admission_and_writer_upgrade_park(
        pg_admission(fence, expired_for, within_ceiling),
        fence
            .upgrade_not_decodable
            .map(PostgresWriterUpgradePark::readiness_detail),
    );
    let dependency = if !fence.lease_active && !within_ceiling {
        ReadinessCause::WriterStatusUnavailable
    } else if mempool_live.await {
        ReadinessCause::Ready
    } else {
        ReadinessCause::IngestControlUnavailable
    };
    canonical_admission.publish_input(ReadinessInput::IngestControl, dependency);
}

fn pg_admission(
    fence: &PostgresWriterFenceStatus,
    expired_for: Duration,
    within_ceiling: bool,
) -> ReadinessState {
    let visible_height = Some(fence.epoch.visible_tip_height.value());
    if let Some(damage) = fence.canonical_store_damaged {
        // Damage refuses traffic first and has no staleness allowance.
        return ReadinessState {
            current_height: visible_height,
            ..ReadinessState::not_ready(ReadinessCause::canonical_store_damaged(
                damage.height(),
                damage.pool,
            ))
        };
    }
    if fence
        .upgrade_not_decodable
        .is_some_and(|park| park.tip_unconfirmed)
    {
        // The node left the visible tip for a branch that forks at or above
        // the upgrade the writer cannot decode, so nothing confirms that tip.
        ReadinessState {
            current_height: visible_height,
            ..ReadinessState::not_ready(ReadinessCause::CanonicalTipUnconfirmed)
        }
    } else if !fence.lease_active && within_ceiling {
        ReadinessState {
            cause: ReadinessCause::ServingPairStale {
                lag_chain_epochs: 0,
                staleness_seconds: expired_for.as_secs(),
            },
            ..ReadinessState::ready(visible_height)
        }
    } else {
        ReadinessState::ready(visible_height)
    }
}

fn spawn_direct_node_tip_witness(
    source: ZebraJsonRpcSource,
    witness: NodeTipWitness,
    poll_interval: Duration,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let Some(observed) = cancel.run_until_cancelled(source.tip_id()).await else {
                return;
            };
            witness.observe(observed.ok().map(|block| block.height));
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
    use zinder_core::{
        BlockHash, BlockHeight, BlockId, CanonicalBlockFactsSequenceDigest,
        CanonicalBlockFactsSequenceDigestVersion, ChainEpochId, ChainTipMetadata, Network,
        UnixTimestampMillis,
    };
    use zinder_store::CanonicalEventFence;

    fn epoch(id: u64, height: u32) -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(id),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(height),
            visible_tip_hash: BlockHash::from_bytes([1; 32]),
            settled_tip_height: BlockHeight::new(0),
            settled_tip_hash: BlockHash::from_bytes([0; 32]),
            artifact_schema_version: zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION,
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(0),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn postgres_catchup_sleep_and_stalled_refresh_degrade_at_attestation_deadline() {
        let readiness = LightWalletServingReadiness::new(Readiness::default());
        let published = epoch(20, 100);
        for (refresh_delay, storage, expected_cause) in [
            (
                Duration::ZERO,
                ReadinessState::serving_pair_stale(0, 2, Some(100)),
                ReadinessCause::Ready,
            ),
            (
                Duration::from_secs(60),
                ReadinessState::ready(Some(100)),
                ReadinessCause::Ready,
            ),
            (
                Duration::ZERO,
                ReadinessState::replica_lagging(2, Some(100)),
                ReadinessCause::ReplicaLagging {
                    lag_chain_epochs: 2,
                },
            ),
        ] {
            let dependencies = readiness.dependencies();
            let canonical = dependencies.canonical_admission();
            canonical.publish_input(ReadinessInput::IngestControl, ReadinessCause::Ready);
            readiness.publish_storage(storage);
            let started = Instant::now();
            let mut params = RefreshTaskParams {
                epoch_floor: EpochFloor(published),
                last_active_lease_at: Some(started),
                catchup_interval: Duration::from_secs(60),
                staleness_ceiling: Duration::from_secs(10),
                cancel: CancellationToken::new(),
            };
            let refreshed = params
                .within_attestation(&readiness, async {
                    tokio::time::sleep(refresh_delay).await;
                    std::future::pending::<()>().await;
                })
                .await;
            assert_eq!(refreshed, None);
            assert_eq!(started.elapsed(), Duration::from_secs(10));
            assert!(params.last_active_lease_at.is_none());
            assert_eq!(params.epoch_floor.0, published);

            let report = readiness.runtime().report();
            assert_eq!(report.is_ready, expected_cause.permits_traffic());
            assert_eq!(report.cause, expected_cause);
            assert_eq!(report.current_height, Some(100));
            assert!(report.degraded.iter().any(|dependency| {
                dependency.input == ReadinessInput::IngestControl
                    && dependency.cause == ReadinessCause::WriterStatusUnavailable
            }));
        }
    }

    #[test]
    fn epoch_floor_rejects_lag_and_same_epoch_conflicts_but_admits_reorgs() {
        let published = epoch(20, 100);
        let mut floor = EpochFloor(published);
        assert!(matches!(floor.advance(published), Ok(false)));
        assert!(matches!(
            floor.advance(epoch(18, 98)),
            Err(ReadinessState {
                cause: ReadinessCause::ReplicaLagging {
                    lag_chain_epochs: 2
                },
                current_height: Some(100),
                ..
            })
        ));
        let conflict = ChainEpoch {
            visible_tip_hash: BlockHash::from_bytes([2; 32]),
            ..published
        };
        assert!(matches!(
            floor.advance(conflict),
            Err(ReadinessState {
                cause: ReadinessCause::SchemaMismatch,
                ..
            })
        ));
        let settled_conflict = ChainEpoch {
            settled_tip_hash: BlockHash::from_bytes([3; 32]),
            ..published
        };
        assert!(matches!(
            floor.advance(settled_conflict),
            Err(ReadinessState {
                cause: ReadinessCause::SchemaMismatch,
                ..
            })
        ));
        assert_eq!(floor.0, published);

        let reorg = epoch(21, 99);
        assert!(matches!(floor.advance(reorg), Ok(true)));
        assert!(floor.advance(published).is_err());
        assert_eq!(floor.0, reorg);
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database"]
    async fn postgres_startup_reports_a_journal_and_retries_until_it_clears() -> eyre::Result<()> {
        let segments = tempfile::tempdir()?;
        let (config, client, driver) = admission_fixture("startup", segments.path()).await?;
        let schema = &config.pool.schema_name;
        client
            .batch_execute(&format!(
                "UPDATE {schema}.store_metadata SET migration_journal = ''::bytea, ready = FALSE"
            ))
            .await?;
        let starting = LightWalletServingReadiness::new(Readiness::default());
        let wait = wait_for_ready_store(&config, &starting);
        tokio::pin!(wait);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    opened = &mut wait => return Err(eyre::eyre!("startup completed early: {:?}", opened.err())),
                    () = tokio::time::sleep(Duration::from_millis(5)) => {
                        let report = starting.runtime().report();
                        if report.cause == ReadinessCause::MigrationInProgress {
                            assert!(!report.is_ready);
                            return Ok(());
                        }
                    }
                }
            }
        }).await??;
        client
            .batch_execute(&format!(
                "UPDATE {schema}.store_metadata SET migration_journal = NULL, ready = TRUE"
            ))
            .await?;
        let (_, snapshot, _) = tokio::time::timeout(Duration::from_secs(5), wait).await??;
        snapshot.validate_pin().await?;
        client
            .batch_execute(&format!(
                "UPDATE {schema}.store_metadata SET schema_version = 2, compat_floor = 2"
            ))
            .await?;
        let refused = tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_ready_store(&config, &starting),
        )
        .await?;
        assert!(matches!(
            refused,
            Err(LightwalletdConfigError::PostgresStore(
                PostgresStoreError::Header(zinder_store::StoreAdmissionError::StoreNewerThanBinary)
            ))
        ));
        assert_eq!(
            starting.runtime().report().cause,
            ReadinessCause::StoreNewerThanBinary
        );
        zinder_testkit::postgres::drop_test_schema(&client, schema).await?;
        driver.abort();
        Ok(())
    }

    async fn admission_fixture(
        name: &str,
        segments: &std::path::Path,
    ) -> eyre::Result<(
        PostgresReaderConfig,
        tokio_postgres::Client,
        JoinHandle<Result<(), tokio_postgres::Error>>,
    )> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_slot_{name}_{}", std::process::id());
        let pool = zinder_postgres::PostgresPoolConfig::new(url.clone().into(), &schema);
        zinder_postgres::apply_migrations(pool.clone(), zinder_core::Network::ZcashRegtest).await?;
        let blobs: Arc<dyn zinder_segment_store::SegmentBlobStore> =
            Arc::new(zinder_segment_store::FsSegmentBlobStore::open(segments)?);
        let writer =
            zinder_postgres::PostgresWriterConfig::new(pool.clone(), Arc::clone(&blobs), name);
        let schedule = zinder_testkit::sample_regtest_upgrade_activations();
        build_slot_store(writer, &schedule).await?;
        let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        Ok((
            PostgresReaderConfig::new(pool, blobs, schedule.network()),
            client,
            tokio::spawn(conn),
        ))
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database"]
    async fn postgres_refresh_retries_a_journal_but_exits_on_an_incompatible_header()
    -> eyre::Result<()> {
        let segments = tempfile::tempdir()?;
        let (config, client, driver) = admission_fixture("refresh", segments.path()).await?;
        let schema = &config.pool.schema_name;
        let readiness = LightWalletServingReadiness::new(Readiness::default());
        let (reader, opening, fence) = wait_for_ready_store(&config, &readiness).await?;
        client
            .batch_execute(&format!(
                "UPDATE {schema}.store_metadata SET migration_journal = ''::bytea"
            ))
            .await?;
        let epoch = opening.chain_epoch();
        let slot = CanonicalReaderSlot::new(Arc::new(PostgresCanonicalReader::new(opening)));
        let (tip_tx, _) = watch::channel(epoch.id.value());
        let mut task = spawn_postgres_refresh_task(
            reader,
            slot,
            readiness.clone(),
            tip_tx,
            RefreshTaskParams {
                epoch_floor: EpochFloor(epoch),
                last_active_lease_at: fence.lease_active.then(Instant::now),
                catchup_interval: Duration::from_millis(5),
                staleness_ceiling: Duration::from_secs(30),
                cancel: CancellationToken::new(),
            },
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while readiness.runtime().report().cause != ReadinessCause::MigrationInProgress {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        assert!(!task.is_finished());
        client.batch_execute(&format!(
            "UPDATE {schema}.store_metadata SET migration_journal = NULL, schema_version = 2, compat_floor = 2"
        )).await?;
        let stopped = tokio::time::timeout(Duration::from_secs(5), &mut task).await??;
        assert!(matches!(
            stopped,
            Err(LightwalletdConfigError::PostgresStore(
                PostgresStoreError::Header(zinder_store::StoreAdmissionError::StoreNewerThanBinary)
            ))
        ));
        assert_eq!(
            readiness.runtime().report().cause,
            ReadinessCause::StoreNewerThanBinary
        );
        zinder_testkit::postgres::drop_test_schema(&client, schema).await?;
        driver.abort();
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database"]
    async fn postgres_serving_refresh_exits_after_an_equal_epoch_rebuild() -> eyre::Result<()> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
        let schema = format!("zpg_slot_rebuild_{}", std::process::id());
        let pool = zinder_postgres::PostgresPoolConfig::new(url.clone().into(), &schema);
        zinder_postgres::apply_migrations(pool.clone(), zinder_core::Network::ZcashRegtest).await?;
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
        let starting = LightWalletServingReadiness::new(Readiness::default());
        let wait = wait_for_ready_store(&reader_cfg, &starting);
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
        let (reader, opening, fence) = tokio::time::timeout(Duration::from_secs(5), wait).await??;
        let epoch = opening.chain_epoch();
        let slot =
            CanonicalReaderSlot::new(Arc::new(PostgresCanonicalReader::new(opening.clone())));
        let retired = slot.capture();

        client
            .batch_execute(&format!("UPDATE {schema}.store_metadata SET ready = FALSE"))
            .await?;
        build_slot_store(config, &schedule).await?;
        let (tip_tx, _) = watch::channel(epoch.id.value());
        let task = spawn_postgres_refresh_task(
            reader,
            slot.clone(),
            LightWalletServingReadiness::new(Readiness::default()),
            tip_tx,
            RefreshTaskParams {
                epoch_floor: EpochFloor(epoch),
                last_active_lease_at: fence.lease_active.then(Instant::now),
                catchup_interval: Duration::from_millis(5),
                staleness_ceiling: Duration::from_secs(30),
                cancel: CancellationToken::new(),
            },
        );
        let stopped = tokio::time::timeout(Duration::from_secs(5), task).await??;
        assert!(matches!(
            stopped,
            Err(LightwalletdConfigError::PostgresStore(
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
        assert!(matches!(
            wait_for_ready_store(&reader_cfg, &LightWalletServingReadiness::new(Readiness::default())).await,
            Err(LightwalletdConfigError::PostgresStore(PostgresStoreError::AdmissionRefused { reason }))
                if reason.contains(&schema)
        ));
        zinder_postgres::apply_migrations(pool.clone(), zinder_core::Network::ZcashRegtest).await?;
        let config = zinder_postgres::PostgresWriterConfig::new(pool, blobs, "mempool-tip");
        let mut writer = build_slot_store(config, &schedule).await?;
        let (reader, opening, _) = PgCanonicalReader::open(reader_cfg).await?;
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

    async fn verify_stale_mempool_lookup(
        writer: &zinder_postgres::PostgresCanonicalWriter,
        reader: &PgCanonicalReader,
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
        zinder_postgres::apply_migrations(pool.clone(), zinder_core::Network::ZcashRegtest).await?;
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
        let (reader, opening, _) = PgCanonicalReader::open(reader_cfg).await?;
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
        reader: &PgCanonicalReader,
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
        reader: &PgCanonicalReader,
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
        reader: &PgCanonicalReader,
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
        reader: &PgCanonicalReader,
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
        reader: &PgCanonicalReader,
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
        block.facts = zinder_core::decode_canonical_block_replay(replay.as_bytes())?.into_facts();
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
        let slot = CanonicalReaderSlot::new(Arc::new(PostgresCanonicalReader::new(opening)));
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
        let facts = zinder_core::CanonicalBlockFacts {
            block_header: header,
            serialized_bytes_digest: zinder_core::SerializedBytesDigest::from_serialized_bytes(&[]),
            transactions: Vec::new(),
        };
        Ok(zinder_store::CanonicalBuildBlock {
            replay_envelope: zinder_core::encode_canonical_block_replay(
                &facts,
                zinder_core::CanonicalBlockReplayFormatVersion::CURRENT,
                zinder_core::CanonicalBlockFactsDigestVersion::CURRENT,
            )?,
            compact_block: zinder_core::CompactBlockArtifact::empty(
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

    #[tokio::test]
    async fn writer_unavailable_past_ceiling_degrades_without_withdrawing_storage() {
        let readiness = LightWalletServingReadiness::new(Readiness::default());
        readiness
            .dependencies()
            .canonical_admission()
            .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        let epoch = epoch(20, 100);
        let mut fence = PostgresWriterFenceStatus {
            epoch,
            fence: CanonicalEventFence::new(
                epoch.id,
                20,
                BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                    100,
                    [0; 32],
                ),
            ),
            owner_id: Some("writer".to_owned()),
            lease_term: Some(1),
            lease_active: false,
            lease_expires_in_ms: -299_999,
            metadata_updated_age_ms: 301_000,
            activation_schedule: None,
            canonical_store_damaged: None,
            upgrade_not_decodable: None,
        };
        let ceiling = Duration::from_secs(300);

        publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
        let pre_ceiling = readiness.runtime().report();
        assert!(pre_ceiling.is_ready);
        assert!(matches!(
            pre_ceiling.cause,
            ReadinessCause::ServingPairStale { .. }
        ));
        assert_eq!(pre_ceiling.degraded, []);

        fence.lease_expires_in_ms = -300_000;
        publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(false)).await;
        let prolonged = readiness.runtime().report();
        assert!(prolonged.is_ready);
        assert_eq!(prolonged.current_height, Some(100));
        assert_eq!(prolonged.cause, ReadinessCause::Ready);
        assert_eq!(
            prolonged.degraded.as_slice(),
            &[zinder_runtime::ReadinessDependency {
                input: ReadinessInput::IngestControl,
                cause: ReadinessCause::WriterStatusUnavailable,
            }]
        );

        fence.lease_expires_in_ms = 301_000;
        publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
        let future_expiry = readiness.runtime().report();
        assert!(matches!(
            future_expiry.cause,
            ReadinessCause::ServingPairStale {
                staleness_seconds: 0,
                ..
            }
        ));
        assert_eq!(future_expiry.degraded, []);

        fence.lease_active = true;
        fence.lease_expires_in_ms = 1_000;
        publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
        assert_eq!(readiness.runtime().report().degraded, []);
    }

    /// A park the writer recorded in the store becomes the reader's cause,
    /// which still admits traffic, and leaves with the row.
    ///
    /// A park recorded with an unconfirmed tip refuses traffic instead.
    #[tokio::test]
    async fn a_recorded_upgrade_park_becomes_the_reader_cause_until_the_writer_clears_it() {
        let readiness = LightWalletServingReadiness::new(Readiness::default());
        readiness
            .dependencies()
            .canonical_admission()
            .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        let epoch = epoch(20, 100);
        let mut fence = PostgresWriterFenceStatus {
            epoch,
            fence: CanonicalEventFence::new(
                epoch.id,
                20,
                BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                    100,
                    [0; 32],
                ),
            ),
            owner_id: Some("writer".to_owned()),
            lease_term: Some(1),
            lease_active: true,
            lease_expires_in_ms: 10_000,
            metadata_updated_age_ms: 0,
            activation_schedule: None,
            canonical_store_damaged: None,
            upgrade_not_decodable: Some(zinder_postgres::PostgresWriterUpgradePark {
                height: zinder_core::BlockHeight::new(101),
                consensus_branch_id: zinder_core::ConsensusBranchId::new(0xFFFF_FFF0),
                transaction_version: None,
                tip_unconfirmed: false,
            }),
        };
        let ceiling = Duration::from_secs(300);

        publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
        let parked = readiness.runtime().report();
        assert!(parked.is_ready);
        assert_eq!(parked.current_height, Some(100));
        assert_eq!(
            parked.cause,
            ReadinessCause::upgrade_not_decodable(
                zinder_proto::v1::ops::UpgradeNotDecodableDetail {
                    height: 101,
                    consensus_branch_id: 0xFFFF_FFF0,
                    transaction_version: None,
                }
            )
        );

        // A writer whose node abandoned the visible tip at or above the
        // upgrade refuses every call, as a RocksDB reader would.
        if let Some(park) = fence.upgrade_not_decodable.as_mut() {
            park.tip_unconfirmed = true;
        }
        publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
        let unconfirmed = readiness.runtime().report();
        assert!(!unconfirmed.is_ready);
        assert_eq!(unconfirmed.cause, ReadinessCause::CanonicalTipUnconfirmed);
        assert_eq!(unconfirmed.current_height, Some(100));

        fence.upgrade_not_decodable = None;
        publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
        assert_eq!(readiness.runtime().report().cause, ReadinessCause::Ready);
    }

    /// Damage the writer recorded in the store refuses traffic, even while
    /// the writer's lease is within its staleness allowance, and leaves when
    /// the writer clears the record.
    #[tokio::test]
    async fn recorded_canonical_store_damage_refuses_traffic_until_the_writer_clears_it() {
        let readiness = LightWalletServingReadiness::new(Readiness::default());
        readiness
            .dependencies()
            .canonical_admission()
            .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        let epoch = epoch(20, 100);
        let damage = zinder_store::CanonicalStoreDamage {
            site: zinder_store::CanonicalStoreDamageSite::Row(zinder_core::BlockHeight::new(42)),
            pool: Some(zinder_core::ShieldedProtocol::Sapling),
        };
        let mut fence = PostgresWriterFenceStatus {
            epoch,
            fence: CanonicalEventFence::new(
                epoch.id,
                20,
                BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                    100,
                    [0; 32],
                ),
            ),
            owner_id: Some("writer".to_owned()),
            lease_term: Some(1),
            lease_active: false,
            lease_expires_in_ms: -1_000,
            metadata_updated_age_ms: 0,
            activation_schedule: None,
            canonical_store_damaged: Some(damage),
            upgrade_not_decodable: None,
        };
        let ceiling = Duration::from_secs(300);

        publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
        let damaged = readiness.runtime().report();
        assert!(!damaged.is_ready);
        assert_eq!(damaged.current_height, Some(100));
        assert_eq!(
            damaged.cause,
            ReadinessCause::canonical_store_damaged(damage.height(), damage.pool)
        );

        fence.canonical_store_damaged = None;
        fence.lease_active = true;
        fence.lease_expires_in_ms = 10_000;
        publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
        let cleared = readiness.runtime().report();
        assert!(cleared.is_ready);
        assert_eq!(cleared.cause, ReadinessCause::Ready);
    }

    /// A hold recorded with an unconfirmed tip refuses traffic before the
    /// mempool heartbeat probe answers, so a stalled probe cannot keep the
    /// previous admitting state in front of requests.
    #[tokio::test(start_paused = true)]
    async fn an_unconfirmed_hold_refuses_while_the_mempool_probe_is_pending() {
        let readiness = LightWalletServingReadiness::new(Readiness::default());
        let epoch = epoch(20, 100);
        let mut fence = PostgresWriterFenceStatus {
            epoch,
            fence: CanonicalEventFence::new(
                epoch.id,
                20,
                BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash),
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                    100,
                    [0; 32],
                ),
            ),
            owner_id: Some("writer".to_owned()),
            lease_term: Some(1),
            lease_active: true,
            lease_expires_in_ms: 10_000,
            metadata_updated_age_ms: 0,
            activation_schedule: None,
            canonical_store_damaged: None,
            upgrade_not_decodable: None,
        };
        let ceiling = Duration::from_secs(300);
        publish_pg_readiness(&readiness, &fence, ceiling, std::future::ready(true)).await;
        assert_eq!(readiness.runtime().report().cause, ReadinessCause::Ready);

        let park = zinder_postgres::PostgresWriterUpgradePark {
            height: zinder_core::BlockHeight::new(101),
            consensus_branch_id: zinder_core::ConsensusBranchId::new(0xFFFF_FFF0),
            transaction_version: None,
            tip_unconfirmed: true,
        };
        fence.upgrade_not_decodable = Some(park);
        let stalled = tokio::time::timeout(
            Duration::from_secs(1),
            publish_pg_readiness(&readiness, &fence, ceiling, std::future::pending()),
        )
        .await;

        assert!(stalled.is_err(), "the heartbeat probe never answers");
        let report = readiness.runtime().report();
        assert!(!report.is_ready);
        assert_eq!(report.cause, ReadinessCause::CanonicalTipUnconfirmed);
        assert_eq!(
            readiness
                .dependencies()
                .canonical_admission()
                .writer_upgrade_park(),
            Some(park.readiness_detail())
        );
    }
}
