//! PostgreSQL + object-storage canonical serving runtime for `zinder-explorer-query`.

use std::{sync::Arc, time::Duration};

use arc_swap::ArcSwapOption;
use tokio::{
    net::TcpListener,
    sync::{Mutex, mpsc},
    task::JoinHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use zinder_core::{BlockHash, ChainEpochId, wire::encode_zinder_native_chain_name};
use zinder_postgres::{
    PostgresCanonicalReader, PostgresCanonicalSnapshot, PostgresReaderConfig, PostgresStoreError,
    PostgresWriterFenceStatus, PostgresWriterUpgradePark,
};
use zinder_proto::v1::explorer::explorer_query_server::SERVICE_NAME;
use zinder_query::{
    CanonicalReader, PostgresSnapshotReader, ServedCanonicalReader, build_postgres_pool_config,
    build_segment_blob_store,
};
use zinder_runtime::{
    ComposedReadiness, ConfigError, OpsServerError, Readiness, ReadinessCause, ReadinessInput,
    ReadinessState, StartupPhase, SupervisedRuntime, SupervisedTasks,
    install_metrics_recorder_for_service, spawn_ops_endpoint_for,
};

use super::{
    ExplorerConfig, ExplorerConfigError, build_grpc_adapter, spawn_upstream_observation_probe,
};
use crate::{
    ExplorerQueryGrpcAdapter, describe_request_metrics,
    grpc::{
        CanonicalCatchupFn, ExplorerCanonicalSource, PostgresWriterFreshnessSlot,
        SharedCanonicalReaderSlot,
    },
};

struct PostgresSlotState {
    config: PostgresReaderConfig,
    reader: Option<PostgresCanonicalReader>,
    writer_freshness: PostgresWriterFreshnessSlot,
    last_epoch_key: Option<(ChainEpochId, BlockHash)>,
    last_active_lease_at: Option<Instant>,
    staleness_ceiling: Duration,
}

impl PostgresSlotState {
    fn serving_deadline(&self) -> Option<Instant> {
        self.last_epoch_key?;
        self.last_active_lease_at?
            .checked_add(self.staleness_ceiling)
    }

    fn observe_writer_lease(
        &mut self,
        slot: &SharedCanonicalReaderSlot,
        active: bool,
        now: Instant,
    ) -> ReadinessCause {
        let cause = ReadinessCause::observe_postgres_writer_lease(
            &mut self.last_active_lease_at,
            active,
            self.staleness_ceiling,
            now,
        );
        if !cause.permits_traffic() {
            self.clear_slot(slot);
        }
        cause
    }

    fn clear_slot(&mut self, slot: &SharedCanonicalReaderSlot) {
        slot.store(None);
        self.last_epoch_key = None;
    }

    fn withdraw(&mut self, slot: &SharedCanonicalReaderSlot, readiness: &ComposedReadiness) {
        self.clear_slot(slot);
        readiness.publish_input_unless_writer_halted(
            ReadinessInput::CanonicalCatchup,
            ReadinessCause::WriterStatusUnavailable,
        );
    }
}

/// Runs the `zinder-explorer-query` gRPC runtime against PostgreSQL + object storage.
pub(super) async fn serve_postgres_explorer(
    explorer_config: ExplorerConfig,
    runtime: SupervisedRuntime,
    readiness: Readiness,
    listener: Option<TcpListener>,
) -> Result<(), ExplorerConfigError> {
    let start_api_phase = StartupPhase::StartApi.start();
    if let Err(error) = prepare_tls_and_metrics(&explorer_config) {
        start_api_phase.fail(&error);
        return Err(error);
    }
    let initial_state = match build_slot_state(&explorer_config) {
        Ok(state) => state,
        Err(error) => {
            start_api_phase.fail(&error);
            return Err(error);
        }
    };
    let writer_freshness = Arc::clone(&initial_state.writer_freshness);
    let slot_state = Arc::new(Mutex::new(initial_state));
    let slot: SharedCanonicalReaderSlot = Arc::new(ArcSwapOption::empty());
    let composed_readiness =
        ComposedReadiness::new(readiness.clone(), &[ReadinessInput::CanonicalCatchup]);

    if let Err(error) = refresh_slot_once(&slot, &slot_state, &composed_readiness).await
        && error.is_fatal_for_reader()
    {
        let wrapped = ExplorerConfigError::PostgresStore(error);
        start_api_phase.fail(&wrapped);
        return Err(wrapped);
    }

    let (fatal_tx, fatal_rx) = mpsc::channel(1);
    let grpc_adapter = build_postgres_adapter(
        &explorer_config,
        (&slot, &slot_state, writer_freshness),
        &composed_readiness,
        fatal_tx,
    );
    let advertised_capabilities = grpc_adapter.advertised_capabilities();
    let ops_handle = spawn_ops_endpoint_for(
        crate::runtime::SERVICE.name,
        explorer_config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(explorer_config.network),
        readiness.clone(),
        Arc::from(advertised_capabilities),
    )
    .await?;
    describe_request_metrics();
    let upstream_observation =
        spawn_upstream_observation_probe(&explorer_config, &grpc_adapter, runtime.stopping())?;
    let refresh_handle = spawn_postgres_refresh_task(
        slot,
        slot_state,
        composed_readiness.clone(),
        explorer_config
            .storage
            .secondary_catchup_interval
            .min(explorer_config.postgres_staleness_ceiling / 2),
        (runtime.stopping(), fatal_rx),
    );
    let mut tasks = SupervisedTasks::new()
        .with_fallible("postgres catch-up", refresh_handle)
        .with_operations_endpoint(ops_handle);
    if let Some(handle) = upstream_observation {
        tasks = tasks.with("upstream-observation probe", handle);
    }

    start_api_phase.complete();
    StartupPhase::Ready.start().complete();
    composed_readiness.publish_admission(ReadinessState::ready(None));
    log_postgres_explorer_started(&explorer_config);

    serve_and_supervise_postgres_explorer(
        runtime,
        &explorer_config,
        grpc_adapter,
        (&readiness, &composed_readiness),
        (tasks, listener),
    )
    .await
}

async fn serve_and_supervise_postgres_explorer(
    runtime: SupervisedRuntime,
    explorer_config: &ExplorerConfig,
    grpc_adapter: ExplorerQueryGrpcAdapter,
    (readiness, composed_readiness): (&Readiness, &ComposedReadiness),
    (tasks, listener): (SupervisedTasks, Option<TcpListener>),
) -> Result<(), ExplorerConfigError> {
    let router = runtime.public_grpc_router_with_transport(
        (
            grpc_adapter.into_server(),
            zinder_proto::ZINDER_V1_FILE_DESCRIPTOR_SET,
        ),
        explorer_config.client_address_source,
        readiness,
        |server| {
            server
                .with_tls(explorer_config.tls.clone())
                .with_grpc_web_transport(
                    explorer_config.grpc_web,
                    &explorer_config.cors_origins,
                    &[SERVICE_NAME],
                )
        },
    )?;
    let shutdown = runtime.grpc_server_shutdown();
    let listen_addr = explorer_config.listen_addr;
    let grpc_server = async move {
        if let Some(bound) = listener {
            router.serve_with_incoming_shutdown(bound, shutdown).await
        } else {
            router.serve_with_shutdown(listen_addr, shutdown).await
        }
    };
    runtime
        .supervise(grpc_server, tasks, || {
            composed_readiness.publish_shutting_down();
        })
        .await?;
    tracing::info!(
        target: "zinder::explorer",
        event = "explorer_stopped",
        storage_engine = "postgres",
        "explorer query gRPC server stopped"
    );
    Ok(())
}

fn prepare_tls_and_metrics(explorer_config: &ExplorerConfig) -> Result<(), ExplorerConfigError> {
    if let Some(tls) = &explorer_config.tls {
        tls.prepare_reload_signal()?;
    }
    if explorer_config.ops_listen_addr.is_some() {
        install_metrics_recorder_for_service(
            crate::runtime::SERVICE.name,
            env!("CARGO_PKG_VERSION"),
            encode_zinder_native_chain_name(explorer_config.network),
        )
        .map_err(OpsServerError::from)?;
    }
    Ok(())
}

fn build_slot_state(
    explorer_config: &ExplorerConfig,
) -> Result<PostgresSlotState, ExplorerConfigError> {
    let pg_settings =
        explorer_config
            .postgres_reader
            .as_ref()
            .ok_or(ConfigError::MissingField {
                field: "storage.postgres.read_url",
            })?;
    let seg_settings = explorer_config
        .segment_store
        .as_ref()
        .ok_or(ConfigError::MissingField {
            field: "storage.segment_store.backend",
        })?;
    let pool_cfg = build_postgres_pool_config(pg_settings);
    let blob_store = build_segment_blob_store(seg_settings)?;
    let reader_cfg = PostgresReaderConfig::new(pool_cfg, blob_store, explorer_config.network);
    PostgresCanonicalReader::validate_config(&reader_cfg)?;
    Ok(PostgresSlotState {
        config: reader_cfg,
        reader: None,
        writer_freshness: Arc::new(ArcSwapOption::empty()),
        last_epoch_key: None,
        last_active_lease_at: None,
        staleness_ceiling: explorer_config.postgres_staleness_ceiling,
    })
}

fn build_postgres_adapter(
    explorer_config: &ExplorerConfig,
    (slot, slot_state, writer_freshness): (
        &SharedCanonicalReaderSlot,
        &Arc<Mutex<PostgresSlotState>>,
        PostgresWriterFreshnessSlot,
    ),
    composed_readiness: &ComposedReadiness,
    fatal_tx: mpsc::Sender<PostgresStoreError>,
) -> ExplorerQueryGrpcAdapter {
    let catchup_slot = Arc::clone(slot);
    let catchup_state = Arc::clone(slot_state);
    let catchup_readiness = composed_readiness.clone();
    let catch_up_fn: CanonicalCatchupFn = Arc::new(move || {
        let slot = Arc::clone(&catchup_slot);
        let state = Arc::clone(&catchup_state);
        let readiness = catchup_readiness.clone();
        let fatal_tx = fatal_tx.clone();
        Box::pin(async move {
            refresh_slot_once(&slot, &state, &readiness)
                .await
                .map_err(|error| {
                    let status = tonic::Status::unavailable(error.to_string());
                    if error.is_fatal_for_reader() {
                        let _ = fatal_tx.try_send(error);
                    }
                    status
                })
        })
    });
    let canonical_source =
        ExplorerCanonicalSource::from_reader_slot(Arc::clone(slot), Some(catch_up_fn));
    build_grpc_adapter(explorer_config, None)
        .with_canonical_source(canonical_source)
        .with_postgres_writer_freshness(writer_freshness)
}

fn spawn_postgres_refresh_task(
    slot: SharedCanonicalReaderSlot,
    slot_state: Arc<Mutex<PostgresSlotState>>,
    composed_readiness: ComposedReadiness,
    interval: Duration,
    (stopping, mut fatal_rx): (CancellationToken, mpsc::Receiver<PostgresStoreError>),
) -> JoinHandle<Result<(), ExplorerConfigError>> {
    tokio::spawn(async move {
        loop {
            let deadline = slot_state.lock().await.serving_deadline();
            let wait = deadline.map_or(interval, |deadline| {
                interval.min(deadline.saturating_duration_since(Instant::now()))
            });
            tokio::select! {
                biased;
                Some(error) = fatal_rx.recv() => return Err(ExplorerConfigError::PostgresStore(error)),
                () = stopping.cancelled() => return Ok(()),
                () = tokio::time::sleep(wait) => {}
            }
            if let Err(error) = refresh_slot_once(&slot, &slot_state, &composed_readiness).await
                && error.is_fatal_for_reader()
            {
                return Err(ExplorerConfigError::PostgresStore(error));
            }
        }
    })
}

async fn refresh_slot_once(
    slot: &SharedCanonicalReaderSlot,
    slot_state: &Arc<Mutex<PostgresSlotState>>,
    composed_readiness: &ComposedReadiness,
) -> Result<(), PostgresStoreError> {
    let mut state = slot_state.lock().await;
    let snapshot = if let Some(deadline) = state.serving_deadline() {
        if deadline <= Instant::now() {
            state.withdraw(slot, composed_readiness);
            read_or_open_snapshot(&mut state).await
        } else if let Ok(snapshot) =
            tokio::time::timeout_at(deadline, read_or_open_snapshot(&mut state)).await
        {
            snapshot
        } else {
            state.withdraw(slot, composed_readiness);
            return Ok(());
        }
    } else {
        read_or_open_snapshot(&mut state).await
    };
    let outcome = match snapshot {
        Ok((snapshot, fence)) => {
            let cause = state.observe_writer_lease(slot, fence.lease_active, Instant::now());
            if fence.reorg_window_exceeded.is_none()
                && fence.upstream_tip_regressed.is_none()
                && cause.permits_traffic()
            {
                publish_snapshot_into_slot(slot, &mut state, composed_readiness, snapshot);
            }
            publish_catch_up(composed_readiness, &fence, cause);
            Ok(())
        }
        Err(error) if error.is_awaiting_store() => {
            composed_readiness.publish_input_unless_writer_halted(
                ReadinessInput::CanonicalCatchup,
                ReadinessCause::Syncing {
                    lag_blocks: None,
                    wait_reason: None,
                },
            );
            Err(error)
        }
        Err(
            error @ (PostgresStoreError::AdmissionRefused { .. }
            | PostgresStoreError::SchemaAdmissionRefused { .. }),
        ) => {
            composed_readiness.publish_input_unless_writer_halted(
                ReadinessInput::CanonicalCatchup,
                ReadinessCause::SchemaMismatch,
            );
            Err(error)
        }
        Err(error) => {
            tracing::warn!(
                target: "zinder::explorer",
                event = "postgres_canonical_catchup_failed",
                %error,
                "PostgreSQL explorer canonical catch-up failed"
            );
            composed_readiness.publish_input_unless_writer_halted(
                ReadinessInput::CanonicalCatchup,
                ReadinessCause::StorageUnavailable,
            );
            Err(error)
        }
    };
    drop(state);
    outcome
}

/// Publishes lease readiness and the recorded hold together.
///
/// A recorded writer reorg halt refuses calls with its typed cause whatever
/// the lease or any other record says. Recorded canonical store damage
/// refuses them whatever the lease says, and an unconfirmed tip refuses them
/// when the writer's lease would otherwise admit them.
fn publish_catch_up(
    composed_readiness: &ComposedReadiness,
    fence: &PostgresWriterFenceStatus,
    lease_cause: ReadinessCause,
) {
    let cause = match (
        fence.reorg_window_exceeded,
        fence.canonical_store_damaged,
        fence.upstream_tip_regressed,
    ) {
        (Some(halt), _, _) => ReadinessCause::from(halt.readiness_detail()),
        (None, Some(damage), _) => {
            ReadinessCause::canonical_store_damaged(damage.height(), damage.pool)
        }
        (None, None, Some(regression)) => {
            ReadinessCause::upstream_tip_regressed(regression.readiness_detail())
        }
        (None, None, None)
            if lease_cause.permits_traffic()
                && fence
                    .upgrade_not_decodable
                    .is_some_and(|park| park.tip_unconfirmed) =>
        {
            ReadinessCause::CanonicalTipUnconfirmed
        }
        (None, None, None) => lease_cause,
    };
    composed_readiness.publish_input_and_writer_upgrade_park(
        ReadinessInput::CanonicalCatchup,
        cause,
        fence
            .upgrade_not_decodable
            .map(PostgresWriterUpgradePark::readiness_detail),
    );
}

async fn read_or_open_snapshot(
    state: &mut PostgresSlotState,
) -> Result<(PostgresCanonicalSnapshot, PostgresWriterFenceStatus), PostgresStoreError> {
    if let Some(reader) = state.reader.as_ref() {
        return reader.refresh_snapshot().await;
    }
    let (reader, snapshot, fence) = PostgresCanonicalReader::open(state.config.clone()).await?;
    state
        .writer_freshness
        .store(Some(Arc::new(reader.mempool_reader())));
    state.reader = Some(reader);
    Ok((snapshot, fence))
}

fn publish_snapshot_into_slot(
    slot: &SharedCanonicalReaderSlot,
    state: &mut PostgresSlotState,
    composed_readiness: &ComposedReadiness,
    snapshot: PostgresCanonicalSnapshot,
) {
    let epoch = snapshot.chain_epoch();
    let epoch_key = (epoch.id, epoch.visible_tip_hash);
    if state.last_epoch_key != Some(epoch_key) {
        state.last_epoch_key = Some(epoch_key);
        let reader_impl: Arc<dyn CanonicalReader> = Arc::new(ServedCanonicalReader::Postgres(
            Arc::new(PostgresSnapshotReader::new(snapshot)),
        ));
        slot.store(Some(Arc::new(reader_impl)));
        composed_readiness
            .runtime_readiness()
            .set_served_chain_epoch(&epoch);
    }
}

fn log_postgres_explorer_started(explorer_config: &ExplorerConfig) {
    tracing::info!(
        target: "zinder::explorer",
        event = "explorer_started",
        storage_engine = "postgres",
        network = encode_zinder_native_chain_name(explorer_config.network),
        listen_addr = %explorer_config.listen_addr,
        "explorer query gRPC server started against PostgreSQL + segment store"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_slot_state(
        path: &std::path::Path,
    ) -> Result<PostgresSlotState, Box<dyn std::error::Error>> {
        Ok(PostgresSlotState {
            config: PostgresReaderConfig::new(
                zinder_postgres::PostgresPoolConfig::new(
                    String::from("postgresql://127.0.0.1:1").into(),
                    "explorer_test",
                ),
                Arc::new(zinder_segment_store::FsSegmentBlobStore::open(path)?),
                zinder_core::Network::ZcashRegtest,
            ),
            reader: None,
            writer_freshness: Arc::new(ArcSwapOption::empty()),
            last_epoch_key: None,
            last_active_lease_at: None,
            staleness_ceiling: Duration::from_secs(30),
        })
    }

    #[test]
    fn postgres_explorer_withdraws_after_writer_lease_staleness_ceiling()
    -> Result<(), Box<dyn std::error::Error>> {
        let segment_dir = tempfile::tempdir()?;
        let mut state = test_slot_state(segment_dir.path())?;
        let slot: SharedCanonicalReaderSlot = Arc::new(ArcSwapOption::empty());
        let start = Instant::now();

        assert_eq!(
            state.observe_writer_lease(&slot, false, start),
            ReadinessCause::WriterStatusUnavailable
        );
        assert_eq!(
            state.observe_writer_lease(&slot, true, start),
            ReadinessCause::Ready
        );
        state.last_epoch_key = Some((ChainEpochId::new(1), BlockHash::from_bytes([1; 32])));
        assert_eq!(
            state.serving_deadline(),
            Some(start + Duration::from_secs(30))
        );
        assert!(
            state
                .observe_writer_lease(&slot, false, start + Duration::from_secs(29))
                .permits_traffic()
        );

        for elapsed in [30, 90] {
            assert_eq!(
                state.observe_writer_lease(&slot, false, start + Duration::from_secs(elapsed)),
                ReadinessCause::WriterStatusUnavailable
            );
        }
        assert!(state.last_epoch_key.is_none());
        assert_eq!(
            state.observe_writer_lease(&slot, true, start + Duration::from_secs(91)),
            ReadinessCause::Ready
        );
        Ok(())
    }

    fn fence_holding_at(park: Option<PostgresWriterUpgradePark>) -> PostgresWriterFenceStatus {
        use zinder_canonical_facts::{
            CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
        };
        use zinder_core::{
            BlockHeight, BlockId, ChainEpoch, ChainTipMetadata, Network, UnixTimestampMillis,
        };
        let epoch = ChainEpoch {
            id: ChainEpochId::new(20),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(100),
            visible_tip_hash: BlockHash::from_bytes([1; 32]),
            settled_tip_height: BlockHeight::new(0),
            settled_tip_hash: BlockHash::from_bytes([0; 32]),
            artifact_schema_version: zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION,
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(0),
        };
        PostgresWriterFenceStatus {
            epoch,
            fence: zinder_store::CanonicalEventFence::new(
                zinder_postgres::CANONICAL_SCHEMA_FORMAT_VERSION_U16,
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
            reorg_window_exceeded: None,
            upgrade_not_decodable: park,
            upstream_tip_regressed: None,
        }
    }

    /// The recorded hold reaches the Explorer's readiness and admits
    /// traffic, an unconfirmed tip refuses every call, and the hold leaves
    /// with the row.
    ///
    /// Each catch-up publishes its cause and the hold together, so the
    /// refusal of an unconfirmed tip is visible as soon as the hold is.
    #[test]
    fn a_recorded_writer_hold_becomes_the_explorer_cause_until_the_writer_clears_it() {
        let readiness = Readiness::default();
        let composed =
            ComposedReadiness::new(readiness.clone(), &[ReadinessInput::CanonicalCatchup]);
        composed.publish_admission(ReadinessState::ready(None));
        let mut park = PostgresWriterUpgradePark {
            height: zinder_core::BlockHeight::new(101),
            consensus_branch_id: zinder_core::ConsensusBranchId::new(0xFFFF_FFF0),
            transaction_version: None,
            tip_unconfirmed: false,
        };
        let held = ReadinessCause::upgrade_not_decodable(park.readiness_detail());

        composed.publish_input(ReadinessInput::CanonicalCatchup, ReadinessCause::Ready);
        for (recorded, expected, is_ready) in [
            (Some(park), held, true),
            (
                Some({
                    park.tip_unconfirmed = true;
                    park
                }),
                ReadinessCause::CanonicalTipUnconfirmed,
                false,
            ),
            (None, ReadinessCause::Ready, true),
        ] {
            publish_catch_up(
                &composed,
                &fence_holding_at(recorded),
                ReadinessCause::Ready,
            );
            let report = readiness.report();
            assert_eq!(report.cause, expected);
            assert_eq!(report.is_ready, is_ready);
            assert_eq!(
                composed.writer_upgrade_park(),
                recorded.map(PostgresWriterUpgradePark::readiness_detail)
            );
        }
    }

    /// Neither a failed catch-up nor lease expiry clears a recorded reorg halt.
    #[test]
    fn a_recorded_reorg_halt_refuses_explorer_calls_until_the_writer_clears_it()
    -> Result<(), Box<dyn std::error::Error>> {
        let readiness = Readiness::default();
        let composed =
            ComposedReadiness::new(readiness.clone(), &[ReadinessInput::CanonicalCatchup]);
        composed.publish_admission(ReadinessState::ready(None));
        let halt = zinder_postgres::PostgresWriterReorgHalt {
            required_depth: 1_001,
            configured_window_blocks: 1_000,
            covered_depth_blocks: 1_000,
        };
        let halted = ReadinessCause::from(halt.readiness_detail());
        let mut fence = fence_holding_at(None);
        fence.reorg_window_exceeded = Some(halt);
        fence.canonical_store_damaged = Some(zinder_store::CanonicalStoreDamage::UNKNOWN);

        for lease_cause in [
            ReadinessCause::Ready,
            ReadinessCause::WriterStatusUnavailable,
        ] {
            publish_catch_up(&composed, &fence, lease_cause);
            let report = readiness.report();
            assert!(!report.is_ready);
            assert_eq!(report.cause, halted);
        }

        let segment_dir = tempfile::tempdir()?;
        let mut state = test_slot_state(segment_dir.path())?;
        state.last_epoch_key = Some((ChainEpochId::new(1), BlockHash::from_bytes([1; 32])));
        state.last_active_lease_at = Some(Instant::now());
        let slot: SharedCanonicalReaderSlot = Arc::new(ArcSwapOption::empty());
        state.withdraw(&slot, &composed);
        assert!(state.last_epoch_key.is_none());
        assert_eq!(readiness.report().cause, halted);
        for cause in [
            ReadinessCause::StorageUnavailable,
            ReadinessCause::Syncing {
                lag_blocks: None,
                wait_reason: None,
            },
            ReadinessCause::SchemaMismatch,
        ] {
            composed.publish_input_unless_writer_halted(ReadinessInput::CanonicalCatchup, cause);
            assert_eq!(readiness.report().cause, halted);
        }

        fence.reorg_window_exceeded = None;
        fence.canonical_store_damaged = None;
        publish_catch_up(&composed, &fence, ReadinessCause::Ready);
        let cleared = readiness.report();
        assert!(cleared.is_ready);
        assert_eq!(cleared.cause, ReadinessCause::Ready);
        Ok(())
    }

    /// Damage recorded in the store refuses every call, whatever the
    /// writer's lease says, until the writer clears the record.
    #[test]
    fn recorded_canonical_store_damage_refuses_explorer_calls_until_cleared() {
        let readiness = Readiness::default();
        let composed =
            ComposedReadiness::new(readiness.clone(), &[ReadinessInput::CanonicalCatchup]);
        composed.publish_admission(ReadinessState::ready(None));
        let damage = zinder_store::CanonicalStoreDamage::UNKNOWN;
        let mut fence = fence_holding_at(None);
        fence.canonical_store_damaged = Some(damage);

        publish_catch_up(&composed, &fence, ReadinessCause::Ready);
        let damaged = readiness.report();
        assert!(!damaged.is_ready);
        assert_eq!(
            damaged.cause,
            ReadinessCause::canonical_store_damaged(None, None)
        );

        fence.canonical_store_damaged = None;
        publish_catch_up(&composed, &fence, ReadinessCause::Ready);
        assert_eq!(readiness.report().cause, ReadinessCause::Ready);
    }

    #[test]
    fn upstream_tip_regression_refuses_explorer_calls_until_cleared() {
        let readiness = Readiness::default();
        let composed =
            ComposedReadiness::new(readiness.clone(), &[ReadinessInput::CanonicalCatchup]);
        composed.publish_admission(ReadinessState::ready(None));
        let regression = zinder_postgres::PostgresWriterTipRegression {
            local_tip_height: zinder_core::BlockHeight::new(255),
            observed_tip_height: zinder_core::BlockHeight::new(252),
        };
        let mut fence = fence_holding_at(None);
        fence.upstream_tip_regressed = Some(regression);

        publish_catch_up(&composed, &fence, ReadinessCause::Ready);
        let refused = readiness.report();
        assert!(!refused.is_ready);
        assert_eq!(
            refused.cause,
            ReadinessCause::upstream_tip_regressed(regression.readiness_detail())
        );
        assert_eq!(refused.target_height, Some(252));

        fence.canonical_store_damaged = Some(zinder_store::CanonicalStoreDamage::UNKNOWN);
        publish_catch_up(&composed, &fence, ReadinessCause::Ready);
        assert_eq!(
            readiness.report().cause,
            ReadinessCause::canonical_store_damaged(None, None)
        );

        fence.canonical_store_damaged = None;
        fence.upstream_tip_regressed = None;
        publish_catch_up(&composed, &fence, ReadinessCause::Ready);
        assert_eq!(readiness.report().cause, ReadinessCause::Ready);
    }
}

#[cfg(test)]
mod expired_lease_tests;
#[cfg(test)]
mod test_store;
#[cfg(test)]
mod writer_freshness_tests;
