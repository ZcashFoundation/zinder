//! PostgreSQL + object-storage canonical writer and live mempool coordinator.

use std::{
    collections::BTreeMap,
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::StreamExt as _;
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant as TokioInstant, Interval, MissedTickBehavior},
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use zinder_core::{
    BlockHash, BlockHeight, BlockId, ChainEpoch, CommitmentTreeCheckpoint, MempoolEntry,
    NetworkUpgradeActivations, TransactionId, UnixTimestampMillis,
    wire::encode_zinder_native_chain_name,
};
use zinder_postgres::{
    LiveAppendCommit, PostgresCanonicalBuilder, PostgresCanonicalReader, PostgresCanonicalWriter,
    PostgresMempoolDelta, PostgresMempoolHeartbeat, PostgresMempoolRemoval, PostgresMempoolWriter,
    PostgresPoolConfig, PostgresReaderConfig, PostgresSslMode, PostgresStandardFeePublisher,
    PostgresStoreError, PostgresWriterConfig, PostgresWriterFreshnessPublisher,
    PostgresWriterReorgHalt, PostgresWriterUpgradePark, probe_ready_store,
};
use zinder_runtime::{
    ComposedReadiness, IngestPhase, PostgresSslModeSetting, ReadinessState,
    ResolvedPostgresPoolSettings, ResolvedSegmentStoreSettings, S3AddressingStyleSetting,
};
use zinder_segment_store::{
    FsSegmentBlobStore, S3AddressingStyle, S3SegmentBlobStore, S3SegmentBlobStoreConfig,
    SegmentBlobStore,
};
use zinder_source::{
    MempoolSource, MempoolSourceEvent, MempoolSourceEventStream, NodeSet, NodeSource, SourceBlock,
    SourceError, TransactionBroadcaster as _,
};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalSubtreeRootLoadCoverage, DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS,
};

use crate::{
    CanonicalFollowError, CanonicalReorgWindowExceeded, CanonicalWriterConfig,
    CanonicalWriterError, HistoricalWorkGate, IngestError, MempoolReadySignal, NodeEndpointMonitor,
    artifact_builder::CanonicalBlockRetention,
    build_mempool_entry, configured_first_available_height,
    mempool::{StagedMempoolRemovals, record_mempool_hydration_failure},
    mempool_ready_channel,
    runtime::{IngestCommandConfig, IngestConfigError, IngestNodeEndpoint},
    source_recovery::{
        SourceOutage, SourceRecoveryDecision, decide_recovery, default_recovery_backoff,
    },
    source_tip_wake::{SourceTipWake, source_tip_announced},
    spawn_node_endpoint_monitor,
    spent_output_recording::{
        PostgresSpentOutputRecordingContext, spawn_postgres_spent_output_recording_task,
    },
    tree_state_verification::{
        CanonicalStoreDamageSignal, PassSettings, record_postgres_construction_verification,
        run_postgres_tree_state_verification,
    },
    writer::{
        construction::{
            ConstructionBatchStreamInput, FreshCanonicalLoadOptions,
            progress::ConstructionProgress, stream_fresh_canonical_block_batches,
            verify_subtree_roots_against_source,
        },
        follow::{
            ReplacementMemory, confirm_live_subtree_roots, follow_readiness, next_settled_height,
            prepare_live_block, prepared_replacement_bytes, publish_follow_readiness,
            reorg_window_exceeded, replacement_window_tip, require_nonempty_replacement,
            source_block_bytes, source_forks_below_settlement, source_request,
        },
        freshness::{WriterAttestation, upstream_heights},
        ingest_control::writer_upstream_tip,
        require_archive_construction_source, resolve_construction_range,
        upgrade_park::{
            DEFAULT_UPGRADE_PARK_RECHECK_INTERVAL, UndecodableActivation, UndecodableUpgrade,
            UpgradePark, UpgradeSchedules, classify_preparation_failure,
        },
        validate_first_available_height,
    },
};

const MAX_POSTGRES_MEMPOOL_RETAINED_EVENTS: u64 = 16_384;
const MEMPOOL_RECONNECT_BACKOFF: Duration = Duration::from_secs(1);
const MEMPOOL_TIP_RESTART_MIN_INTERVAL: Duration = Duration::from_millis(100);
/// Period between the writer's freshness publications. Readers report an
/// attestation older than two follow idle intervals as unknown, so this
/// stays well below that bound.
const POSTGRES_FRESHNESS_CADENCE: Duration = Duration::from_secs(1);
/// Retry delay after a failed or skipped standard-fee refresh before trying
/// again for the same chain epoch.
const POSTGRES_STANDARD_FEE_RETRY_INTERVAL: Duration = Duration::from_secs(5);

pub(crate) fn build_postgres_pool_config(
    settings: &ResolvedPostgresPoolSettings,
) -> PostgresPoolConfig {
    let ssl_mode = match settings.ssl_mode {
        PostgresSslModeSetting::Disable => PostgresSslMode::Disable,
        PostgresSslModeSetting::Require => PostgresSslMode::Require,
        PostgresSslModeSetting::VerifyCa => PostgresSslMode::VerifyCa,
        PostgresSslModeSetting::VerifyFull => PostgresSslMode::VerifyFull,
    };
    PostgresPoolConfig {
        database_url: settings.database_url.clone(),
        schema_name: settings.schema_name.clone(),
        ssl_mode,
        ca_cert_pem: settings.ca_cert_pem.clone(),
        max_connections: settings.max_connections,
        connect_timeout: settings.connect_timeout,
        acquire_timeout: settings.connect_timeout,
        statement_timeout: settings.statement_timeout,
    }
}

pub(crate) fn build_writable_segment_blob_store(
    settings: &ResolvedSegmentStoreSettings,
) -> Result<Arc<dyn SegmentBlobStore>, CanonicalWriterError> {
    match settings {
        ResolvedSegmentStoreSettings::Fs { path } => Ok(Arc::new(
            FsSegmentBlobStore::open(path).map_err(CanonicalWriterError::SegmentStore)?,
        )),
        ResolvedSegmentStoreSettings::S3 {
            endpoint,
            bucket,
            region,
            prefix,
            addressing_style,
            access_key_id,
            secret_access_key,
            request_timeout,
        } => {
            let mut s3_cfg = S3SegmentBlobStoreConfig::cloudflare_r2(
                endpoint.clone(),
                bucket.clone(),
                access_key_id.clone(),
                secret_access_key.clone(),
            );
            s3_cfg.region.clone_from(region);
            s3_cfg.prefix.clone_from(prefix);
            s3_cfg.addressing = match addressing_style {
                S3AddressingStyleSetting::Path => S3AddressingStyle::PathStyle,
                S3AddressingStyleSetting::VirtualHosted => S3AddressingStyle::VirtualHosted,
            };
            s3_cfg.request_timeout = *request_timeout;
            Ok(Arc::new(
                S3SegmentBlobStore::new(s3_cfg).map_err(CanonicalWriterError::SegmentStore)?,
            ))
        }
        ResolvedSegmentStoreSettings::Http { .. } => {
            Err(PostgresStoreError::Config {
                reason: "storage.segment_store.backend = \"http\" is read-only and cannot be used by ingest writers".to_owned(),
            }
            .into())
        }
    }
}

pub(crate) async fn probe_postgres_ready_tip(
    runtime_config: &crate::IngestRuntimeConfig,
) -> Result<Option<u32>, IngestConfigError> {
    let pg_settings = runtime_config.postgres_writer.as_ref().ok_or(
        zinder_runtime::ConfigError::MissingField {
            field: "storage.postgres.write_url",
        },
    )?;
    let seg_settings =
        runtime_config
            .segment_store
            .as_ref()
            .ok_or(zinder_runtime::ConfigError::MissingField {
                field: "storage.segment_store.backend",
            })?;
    let pool_cfg = build_postgres_pool_config(pg_settings);
    let ready = probe_ready_store(&pool_cfg, runtime_config.node.network)
        .await
        .map_err(CanonicalWriterError::from)?;
    if !ready {
        return Ok(None);
    }
    let blob_store = build_writable_segment_blob_store(seg_settings)?;
    let (_reader, snapshot, _fence) = PostgresCanonicalReader::open(PostgresReaderConfig::new(
        pool_cfg,
        blob_store,
        runtime_config.node.network,
    ))
    .await
    .map_err(CanonicalWriterError::from)?;
    crate::runtime::config::require_store_light_client_proofs(
        runtime_config.light_client_proofs,
        snapshot.light_client_proofs(),
    )?;
    Ok(Some(snapshot.chain_epoch().visible_tip_height.value()))
}

pub(crate) struct PostgresRunParams<'a> {
    pub(crate) command_config: &'a IngestCommandConfig,
    pub(crate) nodes: &'a NodeSet<IngestNodeEndpoint>,
    pub(crate) activations: Arc<NetworkUpgradeActivations>,
    pub(crate) writer_config: CanonicalWriterConfig,
    pub(crate) readiness: &'a ComposedReadiness,
    pub(crate) cancel: &'a CancellationToken,
    pub(crate) endpoint_monitor: Option<NodeEndpointMonitor<IngestNodeEndpoint>>,
    /// Gate the tree-state verification pass waits on, and the signal it
    /// reports damage through.
    pub(crate) verification: (HistoricalWorkGate, CanonicalStoreDamageSignal),
}

const INITIAL_FENCE_WAIT_BACKOFF: Duration = Duration::from_millis(100);
const MAX_FENCE_WAIT_BACKOFF: Duration = Duration::from_secs(1);

pub(crate) async fn run_postgres_ingest(
    mut params: PostgresRunParams<'_>,
) -> (Result<(), CanonicalWriterError>, Option<JoinHandle<()>>) {
    let (pg_writer_cfg, owner_id) = match resolve_postgres_writer_config(params.command_config) {
        Ok((cfg, owner_id)) if params.writer_config.light_client_proofs => {
            (cfg.with_light_client_proofs(&params.activations), owner_id)
        }
        Ok(pair) => pair,
        Err(error) => return (Err(error), None),
    };
    let mut monitor_handle = None;
    let mut fence_wait = CanonicalFenceWait::default();
    let outcome = loop {
        let admission = admit_or_construct_postgres_writer(
            params.nodes,
            &params.activations,
            &params.writer_config,
            pg_writer_cfg.clone(),
            (params.readiness, params.cancel),
        )
        .await;
        let error = match admission {
            Ok(mut writer) => {
                fence_wait = CanonicalFenceWait::default();
                if let Some(monitor) = params.endpoint_monitor.take() {
                    monitor_handle = Some(spawn_node_endpoint_monitor(
                        monitor,
                        Arc::new(writer.activation_schedule().activations().clone()),
                        params.cancel.clone(),
                    ));
                }
                // A disconnected commit may already be durable. Reopen from the
                // published epoch before following again, without yielding the slot.
                match Box::pin(run_postgres_live_loop(&mut writer, &params)).await {
                    Err(error) if connection_failed(&error) => error,
                    outcome => {
                        release_postgres_writer(writer).await;
                        break outcome;
                    }
                }
            }
            Err(CanonicalWriterError::Cancelled) => break Ok(()),
            Err(error) if canonical_fence_is_held(&error) => {
                if !fence_wait
                    .pause(&owner_id, params.readiness, params.cancel)
                    .await
                {
                    break Ok(());
                }
                continue;
            }
            Err(error) if admission_can_retry(&error) => error,
            Err(error) => break Err(error),
        };
        if params
            .cancel
            .run_until_cancelled(wait_for_postgres(&error, params.readiness))
            .await
            .is_none()
        {
            break Ok(());
        }
    };
    (outcome, monitor_handle)
}

fn canonical_fence_is_held(error: &CanonicalWriterError) -> bool {
    matches!(
        error,
        CanonicalWriterError::PostgresStore(source) if source.is_active_canonical_fence_held()
    )
}

struct CanonicalFenceWait {
    delay: Duration,
    logged: bool,
}

impl Default for CanonicalFenceWait {
    fn default() -> Self {
        Self {
            delay: INITIAL_FENCE_WAIT_BACKOFF,
            logged: false,
        }
    }
}

impl CanonicalFenceWait {
    async fn pause(
        &mut self,
        owner_id: &str,
        readiness: &ComposedReadiness,
        cancel: &CancellationToken,
    ) -> bool {
        if self.logged {
            tracing::debug!(
                target: "zinder::ingest",
                event = "postgres_canonical_fence_held_retrying",
                owner_id,
                delay_ms = self.delay.as_millis(),
                "canonical_writer_fence still held by another active owner; retrying"
            );
        } else {
            tracing::info!(
                target: "zinder::ingest",
                event = "postgres_canonical_fence_held_waiting",
                owner_id,
                "canonical_writer_fence is held by another active owner; waiting with backoff"
            );
            self.logged = true;
        }
        readiness.publish_admission(ReadinessState::syncing(None, None, None));
        tokio::select! {
            biased;
            () = cancel.cancelled() => return false,
            () = tokio::time::sleep(self.delay) => {}
        }
        self.delay = (self.delay * 2).min(MAX_FENCE_WAIT_BACKOFF);
        true
    }
}

fn connection_failed(error: &CanonicalWriterError) -> bool {
    matches!(error,
        CanonicalWriterError::PostgresStore(source)
        | CanonicalWriterError::Follow(CanonicalFollowError::PostgresStore(source))
        if source.is_connection_failure())
}

/// Whether opening the store can succeed later: the connection failed, its
/// schema owner has an unfinished step, or the store changed while the open
/// checked it.
pub(crate) fn admission_can_retry(error: &CanonicalWriterError) -> bool {
    connection_failed(error)
        || matches!(
            error,
            CanonicalWriterError::PostgresStore(
                PostgresStoreError::SchemaAdmissionWait { .. }
                    | PostgresStoreError::SerializationFailure { .. }
            )
        )
}

pub(crate) async fn wait_for_postgres(error: &CanonicalWriterError, readiness: &ComposedReadiness) {
    readiness.publish_admission(ReadinessState::not_ready(
        zinder_runtime::ReadinessCause::StorageUnavailable,
    ));
    tracing::warn!(
        target: "zinder::ingest",
        event = "postgres_writer_reconnecting",
        %error,
        "PostgreSQL store is unavailable, retrying in one second"
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
}

/// Per-block retention of the store a live block extends.
fn writer_block_retention(writer: &PostgresCanonicalWriter) -> CanonicalBlockRetention {
    CanonicalBlockRetention {
        raw_blobs: writer.raw_blob_retention(),
        light_client_proofs: writer.light_client_proofs(),
    }
}

async fn release_postgres_writer(writer: PostgresCanonicalWriter) {
    if let Err(error) = writer.release_lease().await {
        tracing::warn!(%error, "could not release PostgreSQL writer leases");
    }
}

fn resolve_postgres_writer_config(
    command_config: &IngestCommandConfig,
) -> Result<(PostgresWriterConfig, String), CanonicalWriterError> {
    let (pool_cfg, blob_store) = resolve_postgres_store_settings(command_config)?;
    let owner_id = match &command_config.storage_postgres.writer_id {
        Some(id) => id.clone(),
        None => random_writer_id()?,
    };
    Ok((
        PostgresWriterConfig::new(pool_cfg, blob_store, owner_id.clone()),
        owner_id,
    ))
}

fn random_writer_id() -> Result<String, PostgresStoreError> {
    let mut random_suffix = [0_u8; 16];
    getrandom::fill(&mut random_suffix).map_err(|source| PostgresStoreError::Config {
        reason: format!("failed to generate postgres writer owner_id: {source}"),
    })?;
    Ok(format!(
        "zinder-ingest-{}-{}",
        std::process::id(),
        hex::encode(random_suffix)
    ))
}

/// Resolves the pool and segment store the writer and its background passes
/// open.
fn resolve_postgres_store_settings(
    command_config: &IngestCommandConfig,
) -> Result<(PostgresPoolConfig, Arc<dyn SegmentBlobStore>), CanonicalWriterError> {
    let pg_settings = command_config
        .runtime_config
        .postgres_writer
        .as_ref()
        .ok_or_else(|| PostgresStoreError::Config {
            reason: "missing storage.postgres writer settings".to_owned(),
        })?;
    let seg_settings = command_config
        .runtime_config
        .segment_store
        .as_ref()
        .ok_or_else(|| PostgresStoreError::Config {
            reason: "missing storage.segment_store settings".to_owned(),
        })?;
    let blob_store = build_writable_segment_blob_store(seg_settings)?;
    Ok((build_postgres_pool_config(pg_settings), blob_store))
}

async fn run_postgres_live_loop(
    writer: &mut PostgresCanonicalWriter,
    params: &PostgresRunParams<'_>,
) -> Result<(), CanonicalWriterError> {
    let mempool_writer = writer.open_mempool_writer().await?;
    let commit_fence = params
        .writer_config
        .follow
        .node_failover
        .as_ref()
        .map_or_else(Arc::default, |failover| Arc::clone(failover.fee_commit()));
    let fee_publisher = writer.standard_fee_publisher(commit_fence);
    let (mempool_ready_signal, mempool_ready_gate) = mempool_ready_channel();
    let mempool_ready_signal =
        mempool_ready_signal.following_node_endpoints(params.nodes.subscribe_switches());
    let (epoch_tx, epoch_rx) = watch::channel(writer.visible_epoch());
    let (tip_evidence, tip_confirmation) = PostgresTipEvidence::new(params.nodes);
    let mempool_source = params.nodes.mempool_source(
        params
            .command_config
            .runtime_config
            .mempool
            .source_admission_limits,
    );
    let mempool_cancel = params.cancel.child_token();
    let mempool_handle = AbortOnDropHandle::new(tokio::spawn(run_postgres_mempool_worker(
        mempool_source,
        mempool_writer,
        mempool_ready_signal,
        epoch_rx.clone(),
        mempool_cancel.clone(),
    )));
    let mut passes = PostgresLiveBackgroundPasses {
        verification: Some(spawn_tree_state_verification(writer, params)),
        recording: spawn_spent_output_recording(writer, params)?,
    };
    let mut follow_cfg = params.writer_config.follow.clone();
    follow_cfg.mempool_ready_gate = Some(mempool_ready_gate);
    let freshness_sync = PostgresFreshnessSync::new(
        writer.writer_freshness_publisher(),
        params.readiness.clone(),
        epoch_rx.clone(),
        tip_confirmation,
    );
    let freshness = publish_postgres_freshness(freshness_sync.clone());
    let fees = refresh_postgres_standard_fees(
        fee_publisher,
        params.nodes,
        epoch_rx,
        follow_cfg.request_timeout,
    );
    let follow = follow_postgres_writer(
        writer,
        params.nodes,
        follow_cfg,
        (
            &params.activations,
            params.readiness,
            params.cancel,
            &epoch_tx,
        ),
        (tip_evidence, freshness_sync),
    );
    let follow_outcome = Box::pin(drive_postgres_live_loop(
        (follow, fees, freshness),
        (mempool_handle, mempool_cancel),
        &mut passes,
        params.cancel,
    ))
    .await;
    passes.stop_all().await;
    match follow_outcome? {
        Ok(()) | Err(CanonicalFollowError::Cancelled) => Ok(()),
        Err(error) => Err(CanonicalWriterError::from(error)),
    }
}

struct PostgresLiveBackgroundPasses {
    verification: Option<(AbortOnDropHandle<()>, CancellationToken)>,
    recording: Option<(AbortOnDropHandle<()>, CancellationToken)>,
}

impl PostgresLiveBackgroundPasses {
    async fn stop_all(self) {
        if let Some(verification) = self.verification {
            stop_background_pass(verification, "tree_state_verification").await;
        }
        if let Some(recording) = self.recording {
            stop_background_pass(recording, "spent_output_recording").await;
        }
    }
}

async fn drive_postgres_live_loop(
    (follow, fees, freshness): (
        impl Future<Output = Result<(), CanonicalFollowError>>,
        impl Future<Output = ()>,
        impl Future<Output = ()>,
    ),
    (mut mempool_handle, mempool_cancel): (
        AbortOnDropHandle<Result<(), PostgresStoreError>>,
        CancellationToken,
    ),
    passes: &mut PostgresLiveBackgroundPasses,
    cancel: &CancellationToken,
) -> Result<Result<(), CanonicalFollowError>, CanonicalWriterError> {
    tokio::pin!(follow, fees, freshness);
    loop {
        tokio::select! {
            outcome = &mut follow => {
                mempool_cancel.cancel();
                let _ = mempool_handle.await;
                return Ok(outcome);
            }
            () = &mut fees => {
                mempool_cancel.cancel();
                let _ = mempool_handle.await;
                return finish_early_inline_worker_exit("postgres_standard_fees", cancel);
            }
            () = &mut freshness => {
                mempool_cancel.cancel();
                let _ = mempool_handle.await;
                return finish_early_inline_worker_exit("postgres_freshness", cancel);
            }
            mempool_exit = &mut mempool_handle => {
                return finish_early_mempool_exit(mempool_exit, cancel);
            }
            recording_exit = await_optional_background_pass(&mut passes.recording) => {
                passes.recording = None;
                mempool_cancel.cancel();
                let _ = mempool_handle.await;
                return finish_early_required_worker_exit(
                    "spent_output_recording",
                    recording_exit,
                    cancel,
                );
            }
            verification_exit = await_optional_background_pass(&mut passes.verification) => {
                passes.verification = None;
                if let Err(join_err) = verification_exit
                    && !cancel.is_cancelled()
                {
                    cancel.cancel();
                    mempool_cancel.cancel();
                    let _ = mempool_handle.await;
                    return Err(CanonicalWriterError::BackgroundWorker {
                        worker: "tree_state_verification",
                        reason: format!("panicked or aborted: {join_err}"),
                    });
                }
            }
        }
    }
}

async fn await_optional_background_pass(
    pass: &mut Option<(AbortOnDropHandle<()>, CancellationToken)>,
) -> Result<(), tokio::task::JoinError> {
    match pass {
        Some((handle, _)) => handle.await,
        None => std::future::pending().await,
    }
}

fn finish_early_inline_worker_exit(
    worker: &'static str,
    cancel: &CancellationToken,
) -> Result<Result<(), CanonicalFollowError>, CanonicalWriterError> {
    if cancel.is_cancelled() {
        return Ok(Ok(()));
    }
    cancel.cancel();
    Err(CanonicalWriterError::BackgroundWorker {
        worker,
        reason: "exited unexpectedly".to_owned(),
    })
}

fn finish_early_required_worker_exit(
    worker: &'static str,
    exit: Result<(), tokio::task::JoinError>,
    cancel: &CancellationToken,
) -> Result<Result<(), CanonicalFollowError>, CanonicalWriterError> {
    if cancel.is_cancelled() {
        return Ok(Ok(()));
    }
    cancel.cancel();
    let reason = match exit {
        Ok(()) => "exited unexpectedly".to_owned(),
        Err(join_err) => format!("panicked or aborted: {join_err}"),
    };
    Err(CanonicalWriterError::BackgroundWorker { worker, reason })
}

/// Returns whether PostgreSQL ingest should spawn the background spent-output
/// recording pass for `command_config`.
pub(crate) const fn should_spawn_spent_output_recording(
    command_config: &IngestCommandConfig,
) -> bool {
    command_config.spent_output_recording_enabled
}

/// Starts the background tree-state verification pass for the writer's
/// store, cancelled with the live loop.
fn spawn_tree_state_verification(
    writer: &PostgresCanonicalWriter,
    params: &PostgresRunParams<'_>,
) -> (AbortOnDropHandle<()>, CancellationToken) {
    let (gate, store_damage) = params.verification.clone();
    let cancel = params.cancel.child_token();
    let handle = AbortOnDropHandle::new(tokio::spawn(run_postgres_tree_state_verification(
        writer.tree_state_verifier(),
        PassSettings {
            network_upgrade_activations: Arc::clone(&params.activations),
            gate,
            store_damage,
            config: params.command_config.tree_state_verification,
        },
        cancel.clone(),
    )));
    (handle, cancel)
}

/// Starts recording the outputs each block spends for the writer's store
/// when enabled, cancelled with the live loop.
fn spawn_spent_output_recording(
    writer: &PostgresCanonicalWriter,
    params: &PostgresRunParams<'_>,
) -> Result<Option<(AbortOnDropHandle<()>, CancellationToken)>, CanonicalWriterError> {
    if !should_spawn_spent_output_recording(params.command_config) {
        return Ok(None);
    }
    let (pool, blob_store) = resolve_postgres_store_settings(params.command_config)?;
    let network = params.command_config.runtime_config.node.network;
    let cancel = params.cancel.child_token();
    let handle = AbortOnDropHandle::new(spawn_postgres_spent_output_recording_task(
        PostgresSpentOutputRecordingContext {
            reader_config: PostgresReaderConfig::new(pool, blob_store, network),
            writer: writer.spent_output_writer(),
            gate: params.verification.0.clone(),
            cache_max_outputs: DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS,
        },
        cancel.clone(),
    ));
    Ok(Some((handle, cancel)))
}

async fn stop_background_pass(
    (handle, cancel): (AbortOnDropHandle<()>, CancellationToken),
    worker: &'static str,
) {
    cancel.cancel();
    if let Err(error) = handle.await {
        tracing::warn!(
            target: "zinder::ingest",
            event = "ingest_worker_join_failed",
            worker,
            %error,
            "ingest worker task did not shut down cleanly"
        );
    }
}

/// The follower's evidence that the active node endpoint's best chain holds
/// the visible tip.
pub(crate) struct PostgresTipEvidence {
    confirmed: watch::Sender<Option<watch::Receiver<usize>>>,
    regressed: Arc<parking_lot::Mutex<Option<zinder_proto::v1::ops::UpstreamTipRegressedDetail>>>,
    switches: watch::Receiver<usize>,
}

impl PostgresTipEvidence {
    /// Builds unconfirmed evidence and the freshness publisher's view of it.
    pub(crate) fn new(nodes: &NodeSet<IngestNodeEndpoint>) -> (Self, PostgresTipConfirmation) {
        Self::observing(nodes.subscribe_switches())
    }

    fn observing(switches: watch::Receiver<usize>) -> (Self, PostgresTipConfirmation) {
        let (confirmed, evidence) = watch::channel(None);
        let regressed = Arc::new(parking_lot::Mutex::new(None));
        (
            Self {
                confirmed,
                regressed: Arc::clone(&regressed),
                switches,
            },
            PostgresTipConfirmation {
                evidence,
                regressed,
            },
        )
    }

    /// Starts a node observation that only the endpoint active now can
    /// answer.
    fn observe(&mut self) {
        self.switches.mark_unchanged();
    }

    /// Records that the observed endpoint holds the visible tip, returning
    /// whether a recorded tip regression was cleared.
    ///
    /// The confirmation carries the switch generation the observation
    /// started at, so it lapses once the node set switches endpoints after
    /// that, including a switch before this call.
    fn confirm(&self) -> bool {
        self.confirmed.send_replace(Some(self.switches.clone()));
        self.clear_regression()
    }

    /// Confirms the visible tip when the node reported it as its tip,
    /// returning whether a recorded tip regression was cleared.
    fn confirm_if_at(&self, observed_tip: BlockId, visible_tip: BlockId) -> bool {
        if observed_tip == visible_tip {
            self.confirm()
        } else {
            false
        }
    }

    /// Records a tip regression without a replacement branch and withdraws
    /// confirmation, returning whether the regression was newly entered or
    /// its observed height changed.
    fn record_regression(&self, detail: zinder_proto::v1::ops::UpstreamTipRegressedDetail) -> bool {
        self.withdraw();
        let mut regressed = self.regressed.lock();
        let changed = *regressed != Some(detail);
        *regressed = Some(detail);
        changed
    }

    /// Clears any recorded tip regression, returning whether one was set.
    fn clear_regression(&self) -> bool {
        self.regressed.lock().take().is_some()
    }

    /// Records that the node's best chain may have abandoned the visible tip.
    /// Preserves any recorded tip regression so outages never overwrite it.
    fn withdraw(&self) {
        self.confirmed.send_replace(None);
    }
}

/// The freshness publisher's view of [`PostgresTipEvidence`].
#[derive(Clone)]
pub(crate) struct PostgresTipConfirmation {
    evidence: watch::Receiver<Option<watch::Receiver<usize>>>,
    regressed: Arc<parking_lot::Mutex<Option<zinder_proto::v1::ops::UpstreamTipRegressedDetail>>>,
}

impl PostgresTipConfirmation {
    /// Whether the follower confirmed the visible tip on the endpoint that
    /// is still active.
    pub(crate) fn tip_confirmed(&self) -> bool {
        self.evidence
            .borrow()
            .as_ref()
            .is_some_and(|observed| matches!(observed.has_changed(), Ok(false)))
    }

    /// Active upstream tip regression detail, if any.
    pub(crate) fn upstream_tip_regressed(
        &self,
    ) -> Option<zinder_proto::v1::ops::UpstreamTipRegressedDetail> {
        *self.regressed.lock()
    }
}

/// Serializes cadence ticks and immediate freshness publications so a slow
/// tick never overwrites a newer regression or recovery transition.
#[derive(Clone)]
pub(crate) struct PostgresFreshnessSync {
    publisher: Arc<tokio::sync::Mutex<PostgresWriterFreshnessPublisher>>,
    readiness: ComposedReadiness,
    epochs: watch::Receiver<ChainEpoch>,
    tip_confirmation: Arc<PostgresTipConfirmation>,
    initialized_tx: Arc<watch::Sender<bool>>,
    initialized_rx: watch::Receiver<bool>,
}

impl PostgresFreshnessSync {
    pub(crate) fn new(
        publisher: PostgresWriterFreshnessPublisher,
        readiness: ComposedReadiness,
        epochs: watch::Receiver<ChainEpoch>,
        tip_confirmation: PostgresTipConfirmation,
    ) -> Self {
        let (initialized_tx, initialized_rx) = watch::channel(false);
        Self {
            publisher: Arc::new(tokio::sync::Mutex::new(publisher)),
            readiness,
            epochs,
            tip_confirmation: Arc::new(tip_confirmation),
            initialized_tx: Arc::new(initialized_tx),
            initialized_rx,
        }
    }

    fn mark_initialized(&self) {
        self.initialized_tx.send_replace(true);
    }

    async fn wait_initialized(&self) -> bool {
        let mut rx = self.initialized_rx.clone();
        rx.wait_for(|ready| *ready).await.is_ok()
    }

    async fn publish(&self) -> Result<bool, PostgresStoreError> {
        let publisher = self.publisher.lock().await;
        let chain_epoch = *self.epochs.borrow();
        let upstream_tip = writer_upstream_tip(
            &self.readiness,
            &self.readiness.runtime_readiness().report(),
        );
        let Some(attestation) = WriterAttestation::observe(
            &self.readiness,
            Some(chain_epoch),
            upstream_tip.as_ref().map_or_default(|upstream_tip| {
                upstream_heights(upstream_tip.committed_height, upstream_tip.estimated_height)
            }),
            (
                self.tip_confirmation.tip_confirmed(),
                self.tip_confirmation.upstream_tip_regressed(),
            ),
        ) else {
            return Ok(false);
        };
        publisher
            .publish(&attestation.freshness(), attestation.age())
            .await
    }

    async fn publish_now(&self) {
        match self.publish().await {
            Ok(true) => {}
            Ok(false) => tracing::debug!(
                target: "zinder::ingest",
                event = "postgres_writer_freshness_not_published",
                "no current writer observation to publish under a live lease"
            ),
            Err(error) => tracing::warn!(
                target: "zinder::ingest",
                event = "postgres_writer_freshness_publish_failed",
                %error,
                "could not publish the postgres writer's freshness"
            ),
        }
    }
}

/// Publishes the writer's freshness attestation for its readers once per
/// cadence, so a running writer's attestation never ages past one cadence
/// plus a database round trip.
async fn publish_postgres_freshness(sync: PostgresFreshnessSync) {
    if !sync.wait_initialized().await {
        return;
    }
    let mut cadence = tokio::time::interval(POSTGRES_FRESHNESS_CADENCE);
    cadence.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        cadence.tick().await;
        sync.publish_now().await;
    }
}

async fn refresh_postgres_standard_fees(
    publisher: PostgresStandardFeePublisher,
    nodes: &NodeSet<IngestNodeEndpoint>,
    mut epochs: watch::Receiver<ChainEpoch>,
    request_timeout: Duration,
) {
    let mut switches = nodes.subscribe_switches();
    loop {
        let epoch = *epochs.borrow_and_update();
        let tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
        let deadline = TokioInstant::now() + request_timeout;
        let fee_updated = if let Err(error) = publisher.resolve_unknown_commit(deadline).await {
            tracing::warn!(%error, "could not invalidate an unacknowledged postgres standard fee");
            false
        } else {
            let refreshed = refresh_postgres_standard_fee(
                &publisher,
                nodes,
                &mut switches,
                (tip, epoch),
                deadline,
            )
            .await;
            if let Err(error) = publisher
                .resolve_unknown_commit(TokioInstant::now() + request_timeout)
                .await
            {
                tracing::warn!(%error, "could not invalidate an unacknowledged postgres standard fee");
                false
            } else {
                refreshed
            }
        };
        if fee_updated {
            tokio::select! {
                changed = switches.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                changed = epochs.wait_for(|current| *current != epoch) => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
        } else {
            tokio::select! {
                () = tokio::time::sleep(POSTGRES_STANDARD_FEE_RETRY_INTERVAL) => {}
                changed = switches.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                changed = epochs.wait_for(|current| *current != epoch) => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

async fn refresh_postgres_standard_fee(
    publisher: &PostgresStandardFeePublisher,
    nodes: &NodeSet<IngestNodeEndpoint>,
    switches: &mut watch::Receiver<usize>,
    (tip, epoch): (BlockId, ChainEpoch),
    deadline: TokioInstant,
) -> bool {
    let observation = observe_active_standard_fee(nodes, switches, tip);
    match tokio::time::timeout_at(deadline, observation).await {
        Ok(Ok(Some((fee, observed_at)))) => {
            let mut interrupted = switches.clone();
            let cancelled = async {
                let _ = interrupted.changed().await;
            };
            let source_is_current = || matches!(switches.has_changed(), Ok(false));
            match publisher
                .publish_until(
                    epoch,
                    fee,
                    observed_at,
                    (deadline, cancelled, source_is_current),
                )
                .await
            {
                Err(error) => {
                    tracing::warn!(%error, "could not publish postgres standard fee");
                    false
                }
                Ok(false) if TokioInstant::now() >= deadline => {
                    tracing::warn!("postgres standard fee refresh timed out");
                    false
                }
                Ok(updated) => updated,
            }
        }
        Ok(Ok(None)) => false,
        Ok(Err(error)) => {
            tracing::warn!(%error, "could not observe postgres standard fee");
            false
        }
        Err(error) => {
            tracing::warn!(%error, "postgres standard fee refresh timed out");
            false
        }
    }
}

async fn observe_active_standard_fee(
    nodes: &NodeSet<IngestNodeEndpoint>,
    switches: &mut watch::Receiver<usize>,
    tip: BlockId,
) -> Result<Option<(zinder_core::StandardFee, Instant)>, SourceError> {
    // The watch version advances on every switch, even when the position returns to A.
    let position = *switches.borrow_and_update();
    let Some(node) = nodes.endpoint(position) else {
        return Ok(None);
    };
    let mut interrupted = switches.clone();
    tokio::select! {
        biased;
        _ = interrupted.changed() => Ok(None),
        observation = observe_standard_fee(node, tip) => {
            observation.map(|fee| fee.filter(|_| matches!(switches.has_changed(), Ok(false))))
        }
    }
}

async fn observe_standard_fee(
    node: &IngestNodeEndpoint,
    tip: BlockId,
) -> Result<Option<(zinder_core::StandardFee, Instant)>, SourceError> {
    if node.tip_id().await? != tip {
        return Ok(None);
    }
    let observation_started_at = Instant::now();
    let fee = match node {
        IngestNodeEndpoint::ZebraJsonRpc(source) => source.standard_fee().await?,
        IngestNodeEndpoint::ZebraIndexerGrpc(source) => source.standard_fee().await?,
    };
    Ok((node.tip_id().await? == tip).then_some((fee, observation_started_at)))
}

fn finish_early_mempool_exit(
    mempool_exit: Result<Result<(), PostgresStoreError>, tokio::task::JoinError>,
    cancel: &CancellationToken,
) -> Result<Result<(), CanonicalFollowError>, CanonicalWriterError> {
    match mempool_exit {
        Ok(Ok(())) if cancel.is_cancelled() => Ok(Ok(())),
        Ok(Ok(())) => {
            cancel.cancel();
            Err(CanonicalWriterError::BackgroundWorker {
                worker: "postgres_mempool",
                reason: "exited unexpectedly".to_owned(),
            })
        }
        Ok(Err(error)) => Err(CanonicalWriterError::PostgresStore(error)),
        Err(join_err) => {
            cancel.cancel();
            Err(CanonicalWriterError::BackgroundWorker {
                worker: "postgres_mempool",
                reason: format!("panicked or aborted: {join_err}"),
            })
        }
    }
}

async fn admit_or_construct_postgres_writer(
    nodes: &NodeSet<IngestNodeEndpoint>,
    activations: &NetworkUpgradeActivations,
    writer_config: &CanonicalWriterConfig,
    pg_writer_cfg: PostgresWriterConfig,
    (readiness, cancel): (&ComposedReadiness, &CancellationToken),
) -> Result<PostgresCanonicalWriter, CanonicalWriterError> {
    let network = activations.network();
    let reorg_policy = CanonicalReorgPolicy::new(writer_config.reorg_window_blocks)?;
    let is_ready = cancel
        .run_until_cancelled(probe_ready_store(&pg_writer_cfg.pool, network))
        .await
        .ok_or(CanonicalWriterError::Cancelled)??;
    if !is_ready {
        cancel
            .run_until_cancelled(PostgresCanonicalWriter::admit_writer(
                &pg_writer_cfg.pool,
                network,
            ))
            .await
            .ok_or(CanonicalWriterError::Cancelled)??;
        let constructed = construct_postgres_baseline(
            nodes,
            activations,
            writer_config,
            pg_writer_cfg.clone(),
            (readiness, cancel),
        )
        .await;
        if !matches!(
            &constructed,
            Err(CanonicalWriterError::PostgresStore(
                PostgresStoreError::StoreAlreadyReady { .. }
            ))
        ) {
            return constructed;
        }
    }

    let writer = PostgresCanonicalWriter::open_ready(
        pg_writer_cfg,
        network,
        writer_config.raw_blob_retention,
        reorg_policy,
        activations,
    )
    .await?;
    if let Err(error) = validate_first_available_height(
        writer.history_bounds().first_available_height(),
        configured_first_available_height(writer_config.checkpoint_height),
    ) {
        release_postgres_writer(writer).await;
        return Err(error);
    }
    readiness
        .runtime_readiness()
        .set_served_chain_epoch(&writer.visible_epoch());
    tracing::info!(
        target: "zinder::ingest",
        event = "postgres_canonical_writer_admitted",
        network = encode_zinder_native_chain_name(network),
        visible_tip_height = writer.visible_epoch().visible_tip_height.value(),
        lease_term = writer.lease_term(),
        "admitted existing READY PostgreSQL canonical store"
    );
    Ok(writer)
}

async fn construct_postgres_baseline(
    nodes: &NodeSet<IngestNodeEndpoint>,
    activations: &NetworkUpgradeActivations,
    writer_config: &CanonicalWriterConfig,
    pg_writer_cfg: PostgresWriterConfig,
    (readiness, cancel): (&ComposedReadiness, &CancellationToken),
) -> Result<PostgresCanonicalWriter, CanonicalWriterError> {
    cancel
        .run_until_cancelled(require_archive_construction_source(
            nodes,
            writer_config.construction.request_timeout,
        ))
        .await
        .ok_or(CanonicalWriterError::Cancelled)??;

    readiness.publish_admission(
        ReadinessState::syncing(None, None, None).with_phase(IngestPhase::BulkCatchup),
    );
    let range = cancel
        .run_until_cancelled(resolve_construction_range(
            nodes,
            activations,
            writer_config,
        ))
        .await
        .ok_or(CanonicalWriterError::Cancelled)??;

    let mut cursor_auth_key = [0_u8; 32];
    getrandom::fill(&mut cursor_auth_key).map_err(|source| PostgresStoreError::Config {
        reason: format!("failed to generate cursor auth key: {source}"),
    })?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        pg_writer_cfg,
        range.build_plan.clone(),
        cursor_auth_key,
    )
    .await?;

    let progress = ConstructionProgress::start(&range.build_plan, Some(readiness.clone()));
    let streamed = stream_fresh_canonical_block_batches(
        ConstructionBatchStreamInput {
            build_plan: &range.build_plan,
            source: nodes,
            config: &writer_config.construction,
            options: FreshCanonicalLoadOptions {
                cancel,
                progress: Some(progress),
                known_source_tip_height: Some(range.source_tip.height),
                node_failover: writer_config.follow.node_failover.as_ref(),
            },
            checkpoint_selection: writer_config.tree_state_checkpoint_selection,
        },
        &mut builder,
        |pg_builder, batch| {
            Box::pin(async move {
                pg_builder
                    .bulk_load_blocks(batch, Vec::new())
                    .await
                    .map_err(CanonicalWriterError::from)
            })
        },
    )
    .await;
    let stream_outcome = match streamed {
        Ok(outcome) => outcome,
        Err(error) => {
            if let Err(release_error) = builder.release_lease().await {
                tracing::warn!(%release_error, "could not release PostgreSQL construction lease");
            }
            return Err(error);
        }
    };

    publish_postgres_baseline(
        builder,
        &range,
        stream_outcome,
        nodes,
        writer_config,
        (activations, readiness),
    )
    .await
}

#[allow(
    clippy::too_many_arguments,
    reason = "baseline publication finishes builder verification and readiness update in one linear call"
)]
async fn publish_postgres_baseline(
    mut builder: PostgresCanonicalBuilder,
    range: &crate::writer::ResolvedConstructionRange,
    stream_outcome: crate::writer::construction::ConstructionStreamOutcome,
    nodes: &NodeSet<IngestNodeEndpoint>,
    writer_config: &CanonicalWriterConfig,
    (activations, readiness): (&NetworkUpgradeActivations, &ComposedReadiness),
) -> Result<PostgresCanonicalWriter, CanonicalWriterError> {
    if let Err(error) =
        prepare_postgres_publication(&mut builder, range, stream_outcome, nodes, writer_config)
            .await
    {
        if let Err(release_error) = builder.release_lease().await {
            tracing::warn!(%release_error, "could not release PostgreSQL construction lease");
        }
        return Err(error);
    }
    let (writer, fence) = builder
        .finish_baseline(range.build_tip, UnixTimestampMillis::now(), activations)
        .await?;
    record_postgres_construction_verification(&writer.tree_state_verifier()).await;
    readiness
        .runtime_readiness()
        .set_served_chain_epoch(&writer.visible_epoch());
    tracing::info!(
        target: "zinder::ingest",
        event = "postgres_canonical_fresh_construction_ready",
        visible_tip_height = fence.visible_tip().height.value(),
        chain_epoch = fence.chain_epoch_id().value(),
        "published PostgreSQL + segment-store canonical baseline"
    );
    Ok(writer)
}

async fn prepare_postgres_publication(
    builder: &mut PostgresCanonicalBuilder,
    range: &crate::writer::ResolvedConstructionRange,
    stream_outcome: crate::writer::construction::ConstructionStreamOutcome,
    nodes: &NodeSet<IngestNodeEndpoint>,
    writer_config: &CanonicalWriterConfig,
) -> Result<(), CanonicalWriterError> {
    let ranges = range.build_plan.subtree_root_ranges(
        CanonicalSubtreeRootLoadCoverage::RetainedRange,
        stream_outcome.tip_metadata,
    )?;
    let tip_checkpoint = verify_subtree_roots_against_source(
        nodes,
        &writer_config.construction,
        writer_config.follow.node_failover.as_ref(),
        (
            range.build_tip,
            &ranges,
            &stream_outcome.derived_subtree_roots,
        ),
    )
    .await
    .map_err(CanonicalWriterError::Construction)?;

    builder
        .confirm_source_tip_checkpoint(&tip_checkpoint)
        .await?;
    builder
        .bulk_load_blocks(Vec::new(), stream_outcome.derived_subtree_roots)
        .await?;
    Ok(())
}

struct PostgresFollowState {
    tip_checkpoint: CommitmentTreeCheckpoint,
    source_outage: Option<SourceOutage>,
    lease_renew_interval: Duration,
    last_lease_renewal: TokioInstant,
    next_event_retention_check: TokioInstant,
    upgrade_schedules: UpgradeSchedules,
    upgrade_park: UpgradePark,
    /// The upgrade park row the store holds, as this writer last read or
    /// wrote it.
    stored_park: Option<PostgresWriterUpgradePark>,
    /// Whether this writer's lease term wrote `stored_park`.
    stored_park_is_ours: bool,
    tip_evidence: PostgresTipEvidence,
    freshness_sync: PostgresFreshnessSync,
    /// The reorg halt the store holds, as this writer last read or wrote it.
    stored_reorg_halt: Option<PostgresWriterReorgHalt>,
}

impl PostgresFollowState {
    async fn open(
        writer: &PostgresCanonicalWriter,
        activations: &NetworkUpgradeActivations,
        readiness: &ComposedReadiness,
        (tip_evidence, freshness_sync): (PostgresTipEvidence, PostgresFreshnessSync),
    ) -> Result<Self, CanonicalFollowError> {
        let stored_reorg_halt = writer.reorg_halt().await?;
        let stored_regression = writer.stored_tip_regression().await?;
        let mut state = Self {
            tip_checkpoint: resolve_writer_tip_checkpoint(writer).await?,
            source_outage: None,
            lease_renew_interval: lease_renewal_cadence(writer.lease_ttl()),
            last_lease_renewal: TokioInstant::now(),
            next_event_retention_check: TokioInstant::now(),
            upgrade_schedules: UpgradeSchedules::new(Arc::new(activations.clone())),
            upgrade_park: UpgradePark::default(),
            stored_park: writer.upgrade_park().await?,
            stored_park_is_ours: false,
            tip_evidence,
            freshness_sync,
            stored_reorg_halt,
        };
        if let Some(regression) = stored_regression {
            let detail = regression.readiness_detail();
            state.tip_evidence.record_regression(detail);
            if state.stored_reorg_halt.is_none() {
                readiness.publish_admission(
                    ReadinessState::upstream_tip_regressed(
                        detail,
                        Some(writer.event_fence().visible_tip().height.value()),
                    )
                    .with_phase(IngestPhase::FollowingTip),
                );
            }
            state.freshness_sync.publish_now().await;
        }
        state.freshness_sync.mark_initialized();
        if let Some(halt) = state.stored_reorg_halt {
            // Taking the fence confirms nothing: the halt stays until this
            // writer's node confirms the stored tip.
            tracing::warn!(
                target: "zinder::ingest",
                event = "canonical_reorg_halt_recorded_earlier",
                required_depth = halt.required_depth,
                configured_window_blocks = halt.configured_window_blocks,
                covered_depth_blocks = halt.covered_depth_blocks,
                "an earlier canonical writer halted on a fork deeper than the reorg window; the halt stays until the node confirms the stored tip"
            );
        }
        let Some(park) = state.stored_park else {
            return Ok(state);
        };
        let recorded = recorded_upgrade(park);
        if park.transaction_version.is_none() && !recorded.named_by_schedule() {
            // An earlier build recorded a hold on a consensus branch that this
            // build decodes. Leave it out of the follow bounds, but keep the
            // reader's refusal until a node observation confirms the tip.
            return Ok(state);
        }
        // A hold an earlier writer recorded stays in force until this writer
        // commits past it or finds the block decodable.
        state
            .upgrade_park
            .hold(recorded, readiness, writer.event_fence().visible_tip());
        Ok(state)
    }

    async fn refresh_upgrade_schedule(
        &mut self,
        writer: &PostgresCanonicalWriter,
        nodes: &NodeSet<IngestNodeEndpoint>,
        (request_timeout, cancel): (Duration, &CancellationToken),
    ) -> Result<(), CanonicalFollowError> {
        renew_lease_while(
            async {
                self.upgrade_schedules
                    .read_node_table_if_due(
                        DEFAULT_UPGRADE_PARK_RECHECK_INTERVAL,
                        nodes,
                        (request_timeout, cancel),
                    )
                    .await;
                Ok(())
            },
            || writer.renew_lease(),
            self.lease_renew_interval,
            &mut self.last_lease_renewal,
        )
        .await
    }
}

pub(crate) async fn follow_postgres_writer(
    writer: &mut PostgresCanonicalWriter,
    nodes: &NodeSet<IngestNodeEndpoint>,
    config: crate::CanonicalFollowConfig,
    (activations, readiness, cancel, epoch_tx): (
        &NetworkUpgradeActivations,
        &ComposedReadiness,
        &CancellationToken,
        &watch::Sender<ChainEpoch>,
    ),
    (tip_evidence, freshness_sync): (PostgresTipEvidence, PostgresFreshnessSync),
) -> Result<(), CanonicalFollowError> {
    readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
    if postgres_target_reached(writer, &config, readiness, epoch_tx) {
        return Ok(());
    }
    observe_postgres_failover_fence(writer, config.node_failover.as_ref());
    let mut state = PostgresFollowState::open(
        writer,
        activations,
        readiness,
        (tip_evidence, freshness_sync),
    )
    .await?;
    while !cancel.is_cancelled() {
        if postgres_target_reached(writer, &config, readiness, epoch_tx) {
            return Ok(());
        }
        if let Some(failover) = config.node_failover.as_ref()
            && switch_postgres_unready_node(writer, failover, &mut state, cancel).await?
        {
            continue;
        }
        prepare_postgres_follow_iteration(writer, nodes, &config, &mut state, cancel).await?;
        let tip_read = renew_lease_while(
            source_request(config.request_timeout, cancel, nodes.tip_id()),
            || writer.renew_lease(),
            state.lease_renew_interval,
            &mut state.last_lease_renewal,
        );
        let observed_tip = match tip_read.await {
            Ok(tip) => tip,
            Err(CanonicalFollowError::Cancelled) => return Ok(()),
            Err(CanonicalFollowError::Source(source_err)) => {
                if !recover_postgres_source_failure(
                    writer,
                    source_err,
                    (&mut state.source_outage, &mut state.last_lease_renewal),
                    (readiness, &config, cancel),
                )
                .await?
                {
                    return Ok(());
                }
                continue;
            }
            Err(other) => return Err(other),
        };
        let stepped = step_or_park_postgres_follow_iteration(
            writer,
            nodes,
            &config,
            observed_tip,
            (&mut state, activations, readiness, cancel, epoch_tx),
        )
        .await;
        let keep_following = match stepped {
            // An outage ends only once every read of an iteration answered, so
            // a read that keeps failing after the tip read counts toward
            // failover.
            Ok(keep_following) => {
                state.source_outage = None;
                keep_following
            }
            // A step commits only after every read answered, so a failed read
            // leaves the store as it was and the node is read again.
            Err(CanonicalFollowError::Source(source_err)) => {
                recover_postgres_source_failure(
                    writer,
                    source_err,
                    (&mut state.source_outage, &mut state.last_lease_renewal),
                    (readiness, &config, cancel),
                )
                .await?
            }
            Err(CanonicalFollowError::ReorgWindowExceeded(evidence)) => {
                return Err(record_postgres_reorg_halt(writer, evidence, &state).await);
            }
            Err(error) => return Err(error),
        };
        if !keep_following {
            return Ok(());
        }
    }
    Ok(())
}

/// Leaves a node that has reported not ready for the failover interval, and
/// returns whether another endpoint is now active.
async fn switch_postgres_unready_node(
    writer: &PostgresCanonicalWriter,
    failover: &crate::NodeFailover,
    state: &mut PostgresFollowState,
    cancel: &CancellationToken,
) -> Result<bool, CanonicalFollowError> {
    let switch = renew_lease_while(
        async {
            Ok(tokio::select! {
                () = cancel.cancelled() => None,
                switch = failover.switch_after_unready() => switch,
            })
        },
        || writer.renew_lease(),
        state.lease_renew_interval,
        &mut state.last_lease_renewal,
    )
    .await?;
    if switch.is_some() {
        state.source_outage = None;
    }
    Ok(switch.is_some())
}

/// Runs periodic maintenance, refreshes the upgrade schedule, and begins a new
/// node tip observation on the active endpoint.
async fn prepare_postgres_follow_iteration(
    writer: &mut PostgresCanonicalWriter,
    nodes: &NodeSet<IngestNodeEndpoint>,
    config: &crate::CanonicalFollowConfig,
    state: &mut PostgresFollowState,
    cancel: &CancellationToken,
) -> Result<(), CanonicalFollowError> {
    maybe_prune_postgres_events(writer, config, &mut state.next_event_retention_check).await?;
    renew_postgres_lease_if_due(
        &mut state.last_lease_renewal,
        state.lease_renew_interval,
        writer.renew_lease(),
    )
    .await?;
    state
        .refresh_upgrade_schedule(writer, nodes, (config.request_timeout, cancel))
        .await?;
    state.tip_evidence.observe();
    Ok(())
}

/// Records the halt `evidence` describes under this writer's fence, before
/// the writer stops and releases its lease, so PostgreSQL readers find it
/// after this lease term ends.
///
/// A failed write stops the writer with the storage error instead, so a
/// halt is never reported as recorded when readers cannot see it.
async fn record_postgres_reorg_halt(
    writer: &PostgresCanonicalWriter,
    evidence: Box<CanonicalReorgWindowExceeded>,
    state: &PostgresFollowState,
) -> CanonicalFollowError {
    let halt = PostgresWriterReorgHalt {
        required_depth: evidence.required_depth,
        configured_window_blocks: evidence.configured_window_blocks,
        covered_depth_blocks: evidence.covered_depth_blocks,
    };
    let Err(error) = writer.record_reorg_halt(halt).await else {
        // Keep the refusal visible until the durable halt takes over.
        state
            .freshness_sync
            .readiness
            .park_admission(evidence.parked_readiness());
        state.tip_evidence.clear_regression();
        state.freshness_sync.publish_now().await;
        return CanonicalFollowError::ReorgWindowExceeded(evidence);
    };
    tracing::error!(
        target: "zinder::ingest",
        event = "canonical_reorg_halt_record_failed",
        local_tip_height = evidence.local_tip.height.value(),
        settled_tip_height = evidence.settled_tip.height.value(),
        required_depth = evidence.required_depth,
        %error,
        "could not record the reorg halt for PostgreSQL readers; stopping the writer"
    );
    CanonicalFollowError::PostgresStore(error)
}

/// A new lease alone cannot clear a halt. The node must confirm the visible
/// tip or the writer must commit a chain the node serves.
async fn clear_confirmed_postgres_reorg_halt(
    writer: &PostgresCanonicalWriter,
    state: &mut PostgresFollowState,
) -> Result<(), CanonicalFollowError> {
    let Some(halt) = state.stored_reorg_halt else {
        return Ok(());
    };
    let cleared = writer.clear_reorg_halt().await?;
    state.stored_reorg_halt = None;
    if cleared {
        tracing::info!(
            target: "zinder::ingest",
            event = "canonical_reorg_halt_cleared",
            required_depth = halt.required_depth,
            visible_tip_height = writer.event_fence().visible_tip().height.value(),
            "the node confirmed the stored tip; cleared the reorg halt an earlier writer recorded"
        );
    }
    Ok(())
}

/// The undecodable upgrade an earlier writer recorded in the store.
fn recorded_upgrade(park: PostgresWriterUpgradePark) -> UndecodableUpgrade {
    UndecodableUpgrade {
        height: park.height,
        consensus_branch_id: park.consensus_branch_id,
        transaction_version: park.transaction_version,
        reason: "an earlier canonical writer recorded this hold in the store".to_owned(),
    }
}

fn postgres_target_reached(
    writer: &PostgresCanonicalWriter,
    config: &crate::CanonicalFollowConfig,
    readiness: &ComposedReadiness,
    epoch_tx: &watch::Sender<ChainEpoch>,
) -> bool {
    let visible_tip = writer.event_fence().visible_tip();
    if config.target_height_reached(visible_tip.height) {
        publish_postgres_follow_epoch(writer, None, config, readiness, epoch_tx);
        return true;
    }
    false
}

async fn maybe_prune_postgres_events(
    writer: &mut PostgresCanonicalWriter,
    config: &crate::CanonicalFollowConfig,
    next_check: &mut TokioInstant,
) -> Result<(), CanonicalFollowError> {
    let Some(window) = config.event_retention_window else {
        return Ok(());
    };
    let now_instant = TokioInstant::now();
    if now_instant < *next_check {
        return Ok(());
    }
    let now_ms = UnixTimestampMillis::now().value();
    let window_ms = u64::try_from(window.as_millis()).unwrap_or(u64::MAX);
    let cutoff = UnixTimestampMillis::new(now_ms.saturating_sub(window_ms));
    writer.prune_events_older_than(cutoff).await?;
    *next_check = now_instant + config.event_retention_check_interval;
    Ok(())
}

/// What one PostgreSQL follow iteration did.
enum PostgresStep {
    /// The node confirmed the visible tip, or the writer committed its chain.
    TipConfirmed,
    /// Shutdown began.
    Stopped,
    /// The node's tip regressed below the stored visible tip, or sits on a
    /// canonical block at or below settlement, without a replacement branch.
    UpstreamTipRegressed {
        local_tip_height: BlockHeight,
        observed_tip_height: BlockHeight,
    },
    /// The writer holds below an upgrade this build cannot decode.
    Held {
        upgrade: UndecodableUpgrade,
        /// Whether the node abandoned the visible tip.
        tip_unconfirmed: bool,
        /// Whether the writer checks again at once rather than after its
        /// recheck interval, because a refusal taught it the upgrade or
        /// stopped a replacement that the next iteration bounds below it.
        recheck_now: bool,
    },
}

/// Runs one follow iteration, and holds the writer below the first block at
/// or above which an upgrade table activates a consensus branch this build
/// cannot decode.
///
/// A hold is recorded in the store for PostgreSQL readers and, unless it
/// asks for an immediate recheck, waits one recheck interval. It ends only
/// once the writer commits a block at or above the held height, or no
/// upgrade table reaches it any longer.
async fn step_or_park_postgres_follow_iteration(
    writer: &mut PostgresCanonicalWriter,
    nodes: &NodeSet<IngestNodeEndpoint>,
    config: &crate::CanonicalFollowConfig,
    observed_tip: BlockId,
    (state, activations, readiness, cancel, epoch_tx): (
        &mut PostgresFollowState,
        &NetworkUpgradeActivations,
        &ComposedReadiness,
        &CancellationToken,
        &watch::Sender<ChainEpoch>,
    ),
) -> Result<bool, CanonicalFollowError> {
    state.upgrade_park.release_unless_scheduled(
        &state.upgrade_schedules,
        readiness,
        writer.event_fence().visible_tip(),
    );
    let boundary = state.upgrade_park.bound(state.upgrade_schedules.boundary());
    let stepped = step_postgres_follow_iteration(
        writer,
        nodes,
        config,
        (observed_tip, boundary),
        (state, activations, readiness, cancel, epoch_tx),
    )
    .await;
    let (upgrade, tip_unconfirmed, recheck_now) = match stepped? {
        PostgresStep::TipConfirmed => {
            state
                .upgrade_park
                .release_after_commit(readiness, writer.event_fence().visible_tip());
            sync_stored_postgres_park(writer, state, false).await?;
            clear_confirmed_postgres_reorg_halt(writer, state).await?;
            return Ok(true);
        }
        PostgresStep::Stopped => return Ok(false),
        PostgresStep::UpstreamTipRegressed {
            local_tip_height,
            observed_tip_height,
        } => {
            return record_and_wait_postgres_regression(
                writer,
                state,
                readiness,
                (local_tip_height, observed_tip_height),
                (config.poll_interval, cancel),
            )
            .await;
        }
        PostgresStep::Held {
            upgrade,
            tip_unconfirmed,
            recheck_now,
        } => (upgrade, tip_unconfirmed, recheck_now),
    };
    state
        .upgrade_park
        .hold(upgrade, readiness, writer.event_fence().visible_tip());
    sync_stored_postgres_park(writer, state, tip_unconfirmed).await?;
    if !tip_unconfirmed {
        // A hold with a confirmed tip saw the node's best chain hold the
        // visible tip.
        clear_confirmed_postgres_reorg_halt(writer, state).await?;
    }
    if recheck_now {
        return Ok(true);
    }
    wait_postgres_tip_or_cancel(
        || writer.renew_lease(),
        (DEFAULT_UPGRADE_PARK_RECHECK_INTERVAL, None),
        state.lease_renew_interval,
        &mut state.last_lease_renewal,
        cancel,
    )
    .await
}

async fn record_and_wait_postgres_regression(
    writer: &PostgresCanonicalWriter,
    state: &mut PostgresFollowState,
    readiness: &ComposedReadiness,
    (local_tip_height, observed_tip_height): (BlockHeight, BlockHeight),
    (poll_interval, cancel): (Duration, &CancellationToken),
) -> Result<bool, CanonicalFollowError> {
    let detail = zinder_proto::v1::ops::UpstreamTipRegressedDetail {
        local_tip_height: local_tip_height.value(),
        observed_tip_height: observed_tip_height.value(),
    };
    let changed = state.tip_evidence.record_regression(detail);
    if changed {
        tracing::warn!(
            target: "zinder::ingest",
            event = "canonical_upstream_tip_regressed",
            local_tip_height = detail.local_tip_height,
            observed_tip_height = detail.observed_tip_height,
            "upstream node tip regressed without a replacement branch; keeping canonical fence and refusing readers"
        );
    }
    readiness.publish_admission(
        ReadinessState::upstream_tip_regressed(detail, Some(local_tip_height.value()))
            .with_phase(IngestPhase::FollowingTip),
    );
    // Readers depend on this transition. A periodic retry cannot safely
    // replace a failed write while we continue to renew the lease.
    if changed && !state.freshness_sync.publish().await? {
        return Err(PostgresStoreError::WriterFenceLost {
            expected_term: writer.lease_term(),
            reason: "could not record the upstream tip regression under the writer lease"
                .to_owned(),
        }
        .into());
    }
    wait_postgres_tip_or_cancel(
        || writer.renew_lease(),
        (poll_interval, None),
        state.lease_renew_interval,
        &mut state.last_lease_renewal,
        cancel,
    )
    .await
}

async fn confirm_postgres_at_tip(
    state: &PostgresFollowState,
    observed_tip: BlockId,
    visible_tip: BlockId,
    config: &crate::CanonicalFollowConfig,
    (writer, readiness, epoch_tx): (
        &PostgresCanonicalWriter,
        &ComposedReadiness,
        &watch::Sender<ChainEpoch>,
    ),
) {
    let cleared = state.tip_evidence.confirm_if_at(observed_tip, visible_tip);
    publish_postgres_follow_epoch(writer, Some(observed_tip), config, readiness, epoch_tx);
    if cleared {
        tracing::info!(
            target: "zinder::ingest",
            event = "canonical_upstream_tip_regression_cleared",
            visible_tip_height = visible_tip.height.value(),
            "upstream node confirmed the stored tip again; cleared upstream_tip_regressed"
        );
        state.freshness_sync.publish_now().await;
    }
}

enum PostgresReplacementBounds {
    ForkAtOrAbove(UndecodableActivation),
    UpstreamTipRegressed,
    Replace {
        first: BlockHeight,
        tip: BlockHeight,
    },
}

fn postgres_replacement_bounds(
    writer: &PostgresCanonicalWriter,
    config: &crate::CanonicalFollowConfig,
    (local_tip, observed_tip, common_parent_height): (BlockId, BlockId, BlockHeight),
    (boundary, below_boundary): (Option<UndecodableActivation>, Option<BlockHeight>),
) -> Result<PostgresReplacementBounds, CanonicalFollowError> {
    let first_replaced_height =
        common_parent_height
            .next()
            .ok_or(CanonicalFollowError::ReorgRequired {
                local_tip,
                source_tip: observed_tip,
            })?;
    if let Some(boundary) = boundary.filter(|boundary| first_replaced_height >= boundary.height) {
        return Ok(PostgresReplacementBounds::ForkAtOrAbove(boundary));
    }
    let replacement_tip_height = config
        .target_height
        .map_or(observed_tip.height, |target| {
            target.min(observed_tip.height)
        })
        .min(replacement_window_tip(
            writer.visible_epoch().settled_tip_height,
            writer.reorg_policy().reorg_window_blocks(),
        ))
        .min(below_boundary.unwrap_or(BlockHeight::new(u32::MAX)));
    if observed_tip.height < local_tip.height && common_parent_height == observed_tip.height {
        return Ok(PostgresReplacementBounds::UpstreamTipRegressed);
    }
    require_nonempty_replacement(
        first_replaced_height,
        replacement_tip_height,
        local_tip.height,
        observed_tip.height,
    )?;
    Ok(PostgresReplacementBounds::Replace {
        first: first_replaced_height,
        tip: replacement_tip_height,
    })
}

/// Records the local hold and tip evidence from this follow step together.
/// Only a confirmed tip can reach this function without a local hold.
async fn sync_stored_postgres_park(
    writer: &PostgresCanonicalWriter,
    state: &mut PostgresFollowState,
    tip_unconfirmed: bool,
) -> Result<(), CanonicalFollowError> {
    let Some(held) = state.upgrade_park.holding() else {
        return clear_stored_postgres_park(writer, state).await;
    };
    let park = PostgresWriterUpgradePark {
        height: held.height,
        consensus_branch_id: held.consensus_branch_id,
        transaction_version: held.transaction_version,
        tip_unconfirmed,
    };
    if state.stored_park_is_ours && state.stored_park == Some(park) {
        return Ok(());
    }
    writer.record_upgrade_park(park).await?;
    state.stored_park = Some(park);
    state.stored_park_is_ours = true;
    Ok(())
}

/// Removes the upgrade park row from the store, whatever lease term wrote
/// it. A failure stops the writer rather than leaving readers held.
async fn clear_stored_postgres_park(
    writer: &PostgresCanonicalWriter,
    state: &mut PostgresFollowState,
) -> Result<(), CanonicalFollowError> {
    if state.stored_park.is_none() {
        return Ok(());
    }
    writer.clear_upgrade_park().await?;
    state.stored_park = None;
    state.stored_park_is_ours = false;
    Ok(())
}

async fn step_postgres_follow_iteration(
    writer: &mut PostgresCanonicalWriter,
    nodes: &NodeSet<IngestNodeEndpoint>,
    config: &crate::CanonicalFollowConfig,
    (observed_tip, boundary): (BlockId, Option<UndecodableActivation>),
    (state, activations, readiness, cancel, epoch_tx): (
        &mut PostgresFollowState,
        &NetworkUpgradeActivations,
        &ComposedReadiness,
        &CancellationToken,
        &watch::Sender<ChainEpoch>,
    ),
) -> Result<PostgresStep, CanonicalFollowError> {
    let visible_tip = writer.event_fence().visible_tip();
    let replacement_boundary = state.upgrade_park.replacement_bound(boundary);
    if let Some(boundary) = boundary.filter(|boundary| visible_tip.height >= boundary.height) {
        return hold_postgres_at_upgrade(
            writer,
            nodes,
            config,
            (observed_tip, boundary),
            (state, activations, readiness, cancel, epoch_tx),
        )
        .await;
    }
    if observed_tip.height < visible_tip.height
        || (observed_tip.height == visible_tip.height && observed_tip.hash != visible_tip.hash)
    {
        return follow_postgres_replacement(
            writer,
            nodes,
            config,
            (observed_tip, None, replacement_boundary),
            (state, activations, readiness, cancel, epoch_tx),
        )
        .await;
    }
    let effective_target = config.target_height.unwrap_or(observed_tip.height);
    if effective_target.min(observed_tip.height) <= visible_tip.height {
        let context = (&*writer, readiness, epoch_tx);
        confirm_postgres_at_tip(state, observed_tip, visible_tip, config, context).await;
        return wait_postgres_at_tip(writer, config, state, cancel).await;
    }
    if let Some(boundary) = boundary.filter(|boundary| {
        visible_tip
            .height
            .next()
            .is_some_and(|next_height| next_height >= boundary.height)
    }) {
        return hold_postgres_at_upgrade(
            writer,
            nodes,
            config,
            (observed_tip, boundary),
            (state, activations, readiness, cancel, epoch_tx),
        )
        .await;
    }
    let source_block =
        fetch_next_postgres_block(writer, nodes, visible_tip, config, (state, cancel)).await?;
    if source_block.parent_hash != visible_tip.hash {
        return follow_postgres_replacement(
            writer,
            nodes,
            config,
            (observed_tip, Some(source_block), replacement_boundary),
            (state, activations, readiness, cancel, epoch_tx),
        )
        .await;
    }
    if let Err(error) = commit_postgres_live_append(
        writer,
        nodes,
        source_block,
        observed_tip,
        (state, config, activations, readiness, cancel, epoch_tx),
    )
    .await
    {
        // The refused block's parent is the visible tip, so the node's best
        // chain holds it.
        return hold_on_postgres_refusal(
            error,
            false,
            (writer, state),
            nodes,
            (config.request_timeout, cancel),
        )
        .await;
    }
    Ok(PostgresStep::TipConfirmed)
}

/// Holds below the undecodable upgrade that `error`, a decoder refusal an
/// upgrade table corroborates, names, and returns any other failure, a
/// failed node read included, for the caller to recover from.
///
/// The refusal left the store untouched. `tip_unconfirmed` says whether the
/// refused block lies on a node branch that abandoned the visible tip. The
/// next iteration runs at once when an upgrade table now names the upgrade,
/// or when the refusal came inside a replacement, because that iteration
/// commits the decodable part of the node's branch below the refused block.
/// A refused transaction format on the block appended to the visible tip
/// waits one recheck interval, because the next iteration reads that block
/// again.
async fn hold_on_postgres_refusal(
    error: CanonicalFollowError,
    tip_unconfirmed: bool,
    (writer, state): (&PostgresCanonicalWriter, &mut PostgresFollowState),
    nodes: &NodeSet<IngestNodeEndpoint>,
    (request_timeout, cancel): (Duration, &CancellationToken),
) -> Result<PostgresStep, CanonicalFollowError> {
    let upgrade = renew_lease_while(
        classify_preparation_failure(
            error,
            &state.upgrade_schedules,
            nodes,
            (request_timeout, cancel),
        ),
        || writer.renew_lease(),
        state.lease_renew_interval,
        &mut state.last_lease_renewal,
    )
    .await?;
    let recheck_now = upgrade.named_by_schedule() || tip_unconfirmed;
    Ok(PostgresStep::Held {
        upgrade,
        tip_unconfirmed,
        recheck_now,
    })
}

/// Waits at the node's tip until a source tip wake arrives or the poll
/// interval elapses.
async fn wait_postgres_at_tip(
    writer: &PostgresCanonicalWriter,
    config: &crate::CanonicalFollowConfig,
    state: &mut PostgresFollowState,
    cancel: &CancellationToken,
) -> Result<PostgresStep, CanonicalFollowError> {
    let proceed = wait_postgres_tip_or_cancel(
        || writer.renew_lease(),
        (config.poll_interval, config.source_tip_wake.as_ref()),
        state.lease_renew_interval,
        &mut state.last_lease_renewal,
        cancel,
    )
    .await?;
    Ok(if proceed {
        PostgresStep::TipConfirmed
    } else {
        PostgresStep::Stopped
    })
}

/// Holds below `boundary` without reading any block at or above it, once
/// the node's best chain is known to hold the visible tip.
///
/// Otherwise it follows the node's branch below `boundary`, or below a lower
/// hold on a refused transaction format or bundle.
async fn hold_postgres_at_upgrade(
    writer: &mut PostgresCanonicalWriter,
    nodes: &NodeSet<IngestNodeEndpoint>,
    config: &crate::CanonicalFollowConfig,
    (observed_tip, boundary): (BlockId, UndecodableActivation),
    (state, activations, readiness, cancel, epoch_tx): (
        &mut PostgresFollowState,
        &NetworkUpgradeActivations,
        &ComposedReadiness,
        &CancellationToken,
        &watch::Sender<ChainEpoch>,
    ),
) -> Result<PostgresStep, CanonicalFollowError> {
    let visible_tip = writer.event_fence().visible_tip();
    let holds_visible_tip = match observed_tip.height.cmp(&visible_tip.height) {
        std::cmp::Ordering::Equal => observed_tip.hash == visible_tip.hash,
        std::cmp::Ordering::Greater => {
            renew_lease_while(
                source_request(
                    config.request_timeout,
                    cancel,
                    nodes.fetch_block_at(visible_tip.height),
                ),
                || writer.renew_lease(),
                state.lease_renew_interval,
                &mut state.last_lease_renewal,
            )
            .await?
            .hash
                == visible_tip.hash
        }
        std::cmp::Ordering::Less => false,
    };
    if holds_visible_tip {
        if state.tip_evidence.confirm() {
            state.freshness_sync.publish_now().await;
        }
        return Ok(PostgresStep::Held {
            upgrade: UndecodableUpgrade::scheduled(boundary),
            tip_unconfirmed: false,
            recheck_now: false,
        });
    }
    let replacement_boundary = state.upgrade_park.replacement_bound(Some(boundary));
    follow_postgres_replacement(
        writer,
        nodes,
        config,
        (observed_tip, None, replacement_boundary),
        (state, activations, readiness, cancel, epoch_tx),
    )
    .await
}

/// Replaces the visible tip's branch by the node's below `boundary`, or
/// holds with an unconfirmed tip when the fork lies at or above it.
///
/// The node's branch abandoned the visible tip, so readers see the tip
/// unconfirmed until the replacement commits.
async fn follow_postgres_replacement(
    writer: &mut PostgresCanonicalWriter,
    nodes: &NodeSet<IngestNodeEndpoint>,
    config: &crate::CanonicalFollowConfig,
    (observed_tip, prefetched, boundary): (
        BlockId,
        Option<SourceBlock>,
        Option<UndecodableActivation>,
    ),
    (state, activations, readiness, cancel, epoch_tx): (
        &mut PostgresFollowState,
        &NetworkUpgradeActivations,
        &ComposedReadiness,
        &CancellationToken,
        &watch::Sender<ChainEpoch>,
    ),
) -> Result<PostgresStep, CanonicalFollowError> {
    state.tip_evidence.withdraw();
    let replaced = match apply_postgres_replacement(
        writer,
        nodes,
        config,
        (
            activations,
            cancel,
            (state.lease_renew_interval, &mut state.last_lease_renewal),
        ),
        (observed_tip, prefetched, boundary),
    )
    .await
    {
        Ok(replaced) => replaced,
        // The refused block lies on the node's branch, which abandoned the
        // visible tip.
        Err(error) => {
            return hold_on_postgres_refusal(
                error,
                true,
                (writer, state),
                nodes,
                (config.request_timeout, cancel),
            )
            .await;
        }
    };
    match replaced {
        PostgresReplacement::Committed(tip_checkpoint) => {
            state.tip_checkpoint = tip_checkpoint;
            let cleared = state.tip_evidence.confirm();
            publish_postgres_follow_epoch(writer, Some(observed_tip), config, readiness, epoch_tx);
            if cleared {
                tracing::info!(
                    target: "zinder::ingest",
                    event = "canonical_upstream_tip_regression_cleared",
                    visible_tip_height = writer.event_fence().visible_tip().height.value(),
                    "committed replacement branch; cleared upstream_tip_regressed"
                );
                state.freshness_sync.publish_now().await;
            }
            state.last_lease_renewal = TokioInstant::now();
            Ok(PostgresStep::TipConfirmed)
        }
        PostgresReplacement::UpstreamTipRegressed {
            local_tip_height,
            observed_tip_height,
        } => Ok(PostgresStep::UpstreamTipRegressed {
            local_tip_height,
            observed_tip_height,
        }),
        PostgresReplacement::ForkAtOrAbove(boundary) => Ok(PostgresStep::Held {
            upgrade: UndecodableUpgrade::scheduled(boundary),
            tip_unconfirmed: true,
            recheck_now: false,
        }),
    }
}

fn observe_postgres_failover_fence(
    writer: &PostgresCanonicalWriter,
    failover: Option<&crate::NodeFailover>,
) {
    if let Some(failover) = failover {
        failover.observe_canonical_epoch(
            writer.visible_epoch(),
            writer.reorg_policy(),
            writer.history_bounds().first_available_height(),
        );
    }
}

fn publish_postgres_follow_epoch(
    writer: &PostgresCanonicalWriter,
    observed_tip: Option<BlockId>,
    config: &crate::CanonicalFollowConfig,
    readiness: &ComposedReadiness,
    epoch_tx: &watch::Sender<ChainEpoch>,
) {
    observe_postgres_failover_fence(writer, config.node_failover.as_ref());
    let updated_epoch = writer.visible_epoch();
    readiness
        .runtime_readiness()
        .set_served_chain_epoch(&updated_epoch);
    let _ = epoch_tx.send(updated_epoch);
    let ready_state = follow_readiness(
        writer.event_fence().visible_tip(),
        observed_tip,
        config.lag_threshold_blocks,
        config.mempool_ready_gate.as_ref(),
    );
    publish_follow_readiness(readiness, ready_state);
}

async fn fetch_next_postgres_block(
    writer: &PostgresCanonicalWriter,
    nodes: &NodeSet<IngestNodeEndpoint>,
    visible_tip: BlockId,
    config: &crate::CanonicalFollowConfig,
    (state, cancel): (&mut PostgresFollowState, &CancellationToken),
) -> Result<SourceBlock, CanonicalFollowError> {
    let next_height = visible_tip
        .height
        .next()
        .ok_or(CanonicalFollowError::ReorgRequired {
            local_tip: visible_tip,
            source_tip: visible_tip,
        })?;
    renew_lease_while(
        source_request(
            config.request_timeout,
            cancel,
            nodes.fetch_block_at(next_height),
        ),
        || writer.renew_lease(),
        state.lease_renew_interval,
        &mut state.last_lease_renewal,
    )
    .await
}

#[allow(
    clippy::too_many_arguments,
    reason = "append step updates writer, epoch watch, readiness, and checkpoint together"
)]
async fn commit_postgres_live_append(
    writer: &mut PostgresCanonicalWriter,
    nodes: &NodeSet<IngestNodeEndpoint>,
    source_block: SourceBlock,
    observed_tip: BlockId,
    (state, config, activations, readiness, cancel, epoch_tx): (
        &mut PostgresFollowState,
        &crate::CanonicalFollowConfig,
        &NetworkUpgradeActivations,
        &ComposedReadiness,
        &CancellationToken,
        &watch::Sender<ChainEpoch>,
    ),
) -> Result<(), CanonicalFollowError> {
    let next_height = source_block.height;
    let next_id = BlockId::new(next_height, source_block.hash);
    let source_checkpoint = renew_lease_while(
        source_request(
            config.request_timeout,
            cancel,
            nodes.fetch_chain_checkpoint_for_block(next_id, activations),
        ),
        || writer.renew_lease(),
        state.lease_renew_interval,
        &mut state.last_lease_renewal,
    )
    .await?;
    let prepared = prepare_live_block(
        &source_block,
        &state.tip_checkpoint,
        &source_checkpoint,
        activations,
        writer_block_retention(writer),
    )?;
    let subtree_roots = renew_lease_while(
        confirm_live_subtree_roots(
            nodes,
            config.request_timeout,
            cancel,
            activations,
            &prepared,
        ),
        || writer.renew_lease(),
        state.lease_renew_interval,
        &mut state.last_lease_renewal,
    )
    .await?;
    let settled_tip = resolve_append_settled_tip(writer, next_height, source_block.hash).await?;
    track_postgres_append_renewal(
        &mut state.last_lease_renewal,
        Box::pin(writer.commit_live_append(
            LiveAppendCommit {
                block: prepared.block,
                subtree_roots,
                settled_tip,
                created_at: UnixTimestampMillis::now(),
            },
            activations,
        )),
    )
    .await?;
    state.tip_checkpoint = source_checkpoint;
    // The appended block's parent was the visible tip on the node's branch.
    let cleared = state.tip_evidence.confirm();
    publish_postgres_follow_epoch(writer, Some(observed_tip), config, readiness, epoch_tx);
    if cleared {
        tracing::info!(
            target: "zinder::ingest",
            event = "canonical_upstream_tip_regression_cleared",
            visible_tip_height = writer.event_fence().visible_tip().height.value(),
            "committed live append; cleared upstream_tip_regressed"
        );
        state.freshness_sync.publish_now().await;
    }
    Ok(())
}

async fn track_postgres_append_renewal<T>(
    last_renewal: &mut TokioInstant,
    append: impl Future<Output = Result<T, PostgresStoreError>>,
) -> Result<T, PostgresStoreError> {
    // The append renews the lease before it commits and prunes the live tail.
    let started = TokioInstant::now();
    let appended = append.await?;
    *last_renewal = started;
    Ok(appended)
}

/// Renews a lease three times per `lease_ttl`, and at most once a second.
fn lease_renewal_cadence(lease_ttl: Duration) -> Duration {
    (lease_ttl / 3).max(Duration::from_secs(1))
}

async fn renew_postgres_lease_if_due(
    last_renewal: &mut TokioInstant,
    cadence: Duration,
    renew: impl Future<Output = Result<(), PostgresStoreError>>,
) -> Result<(), PostgresStoreError> {
    if last_renewal.elapsed() >= cadence {
        renew.await?;
        *last_renewal = TokioInstant::now();
    }
    Ok(())
}

async fn resolve_writer_tip_checkpoint(
    writer: &PostgresCanonicalWriter,
) -> Result<CommitmentTreeCheckpoint, CanonicalFollowError> {
    let tip = writer.event_fence().visible_tip();
    let cp = writer
        .tree_state_checkpoint_at_or_before(tip.height)
        .await?;
    if let Some(found) = cp.filter(|found| found.block_id == tip) {
        return Ok(found);
    }
    Ok(CommitmentTreeCheckpoint::new(
        tip,
        0,
        writer.visible_tip_frontiers().clone(),
    ))
}

async fn resolve_append_settled_tip(
    writer: &PostgresCanonicalWriter,
    next_visible_height: BlockHeight,
    next_visible_hash: BlockHash,
) -> Result<BlockId, CanonicalFollowError> {
    let epoch = writer.visible_epoch();
    let selected_h = next_settled_height(
        writer.history_bounds().first_available_height(),
        epoch.settled_tip_height,
        next_visible_height,
        writer.reorg_policy().reorg_window_blocks(),
    );
    if selected_h == epoch.settled_tip_height {
        return Ok(BlockId::new(
            epoch.settled_tip_height,
            epoch.settled_tip_hash,
        ));
    }
    if selected_h == next_visible_height {
        return Ok(BlockId::new(selected_h, next_visible_hash));
    }
    let hash = writer
        .block_hash_at_height(selected_h)
        .await?
        .ok_or_else(|| CanonicalFollowError::ReorgRequired {
            local_tip: writer.event_fence().visible_tip(),
            source_tip: BlockId::new(next_visible_height, next_visible_hash),
        })?;
    Ok(BlockId::new(selected_h, hash))
}

/// The outcome of discovering the fork against a node's branch.
enum PostgresForkDiscovery {
    CommonParent {
        common_parent: BlockId,
        source_blocks: BTreeMap<BlockHeight, SourceBlock>,
    },
    UpstreamTipRegressed,
}

/// The outcome of following a node's branch that abandoned the visible tip.
enum PostgresReplacement {
    /// The replacement committed; the new tip's tree-state checkpoint.
    Committed(CommitmentTreeCheckpoint),
    /// The node's tip regressed below the visible tip, or sits on a canonical
    /// block at or below settlement, with no replacement branch.
    UpstreamTipRegressed {
        local_tip_height: BlockHeight,
        observed_tip_height: BlockHeight,
    },
    /// The fork lies at or above an undecodable activation, so nothing the
    /// node serves can replace the visible tip.
    ForkAtOrAbove(UndecodableActivation),
}

async fn apply_postgres_replacement(
    writer: &mut PostgresCanonicalWriter,
    nodes: &NodeSet<IngestNodeEndpoint>,
    config: &crate::CanonicalFollowConfig,
    (activations, cancel, (renew_cadence, last_renewal)): (
        &NetworkUpgradeActivations,
        &CancellationToken,
        (Duration, &mut TokioInstant),
    ),
    (observed_tip, prefetched, boundary): (
        BlockId,
        Option<SourceBlock>,
        Option<UndecodableActivation>,
    ),
) -> Result<PostgresReplacement, CanonicalFollowError> {
    let mut memory = ReplacementMemory::new(config.max_replacement_bytes);
    let below_boundary =
        boundary.map(|boundary| BlockHeight::new(boundary.height.value().saturating_sub(1)));
    let discovery_args = (cancel, (renew_cadence, &mut *last_renewal));
    let fork_args = (observed_tip, prefetched, below_boundary, &mut memory);
    let PostgresForkDiscovery::CommonParent {
        common_parent,
        mut source_blocks,
    } = discover_postgres_fork(writer, nodes, config, discovery_args, fork_args).await?
    else {
        return Ok(PostgresReplacement::UpstreamTipRegressed {
            local_tip_height: writer.event_fence().visible_tip().height,
            observed_tip_height: observed_tip.height,
        });
    };
    let local_tip = writer.event_fence().visible_tip();
    let (first_replaced_height, replacement_tip_height) = match postgres_replacement_bounds(
        writer,
        config,
        (local_tip, observed_tip, common_parent.height),
        (boundary, below_boundary),
    )? {
        PostgresReplacementBounds::ForkAtOrAbove(boundary) => {
            return Ok(PostgresReplacement::ForkAtOrAbove(boundary));
        }
        PostgresReplacementBounds::UpstreamTipRegressed => {
            return Ok(PostgresReplacement::UpstreamTipRegressed {
                local_tip_height: local_tip.height,
                observed_tip_height: observed_tip.height,
            });
        }
        PostgresReplacementBounds::Replace { first, tip } => (first, tip),
    };
    let mut predecessor_cp = writer
        .tree_state_checkpoint_at_or_before(common_parent.height)
        .await?
        .filter(|cp| cp.block_id == common_parent)
        .ok_or(CanonicalFollowError::ReorgRequired {
            local_tip,
            source_tip: observed_tip,
        })?;
    // Preparing the suffix reads only the node, so the lease renews meanwhile.
    let (pairs, final_cp) = renew_lease_while(
        prepare_postgres_replacement_suffix(
            nodes,
            config,
            activations,
            cancel,
            &mut memory,
            (
                first_replaced_height,
                replacement_tip_height,
                writer_block_retention(writer),
                &mut predecessor_cp,
                &mut source_blocks,
            ),
        ),
        || writer.renew_lease(),
        renew_cadence,
        last_renewal,
    )
    .await?;
    writer
        .commit_live_replacement(
            first_replaced_height,
            pairs,
            activations,
            UnixTimestampMillis::now(),
        )
        .await?;
    Ok(PostgresReplacement::Committed(final_cp))
}

async fn discover_postgres_fork(
    writer: &PostgresCanonicalWriter,
    nodes: &NodeSet<IngestNodeEndpoint>,
    config: &crate::CanonicalFollowConfig,
    (cancel, (renew_cadence, last_renewal)): (&CancellationToken, (Duration, &mut TokioInstant)),
    (observed_tip, prefetched, below_boundary, memory): (
        BlockId,
        Option<SourceBlock>,
        Option<BlockHeight>,
        &mut ReplacementMemory,
    ),
) -> Result<PostgresForkDiscovery, CanonicalFollowError> {
    let epoch = writer.visible_epoch();
    let settled_tip = BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash);
    let local_tip = writer.event_fence().visible_tip();
    let configured_window = writer.reorg_policy().reorg_window_blocks();
    if observed_tip.height <= settled_tip.height
        && writer.block_hash_at_height(observed_tip.height).await? == Some(observed_tip.hash)
    {
        return Ok(PostgresForkDiscovery::UpstreamTipRegressed);
    }
    let mut source_blocks = BTreeMap::new();
    if let Some(block) = prefetched {
        memory.retain_source(&block);
        source_blocks.insert(block.height, block);
        enforce_postgres_discovery_budget(
            writer,
            nodes,
            config,
            (cancel, (renew_cadence, &mut *last_renewal)),
            (observed_tip, &source_blocks, &*memory),
        )
        .await?;
    }

    // No block at or above an undecodable activation is read.
    let mut search_height = Some(
        local_tip
            .height
            .min(observed_tip.height)
            .min(below_boundary.unwrap_or(BlockHeight::new(u32::MAX))),
    );
    let mut common_parent = None;
    while let Some(height) = search_height.filter(|h| *h > settled_tip.height) {
        let src_blk = renew_lease_while(
            source_request(config.request_timeout, cancel, nodes.fetch_block_at(height)),
            || writer.renew_lease(),
            renew_cadence,
            last_renewal,
        )
        .await?;
        let local_hash = writer.block_hash_at_height(height).await?.ok_or(
            CanonicalFollowError::ReorgRequired {
                local_tip,
                source_tip: observed_tip,
            },
        )?;
        if src_blk.hash == local_hash {
            common_parent = Some(BlockId::new(height, src_blk.hash));
            break;
        }
        memory.retain_source(&src_blk);
        let found_settled_parent = height.value() == settled_tip.height.value().saturating_add(1)
            && src_blk.parent_hash == settled_tip.hash;
        source_blocks.insert(height, src_blk);
        enforce_postgres_discovery_budget(
            writer,
            nodes,
            config,
            (cancel, (renew_cadence, &mut *last_renewal)),
            (observed_tip, &source_blocks, &*memory),
        )
        .await?;
        if found_settled_parent {
            common_parent = Some(settled_tip);
            break;
        }
        search_height = height.value().checked_sub(1).map(BlockHeight::new);
    }

    let common_parent = common_parent.ok_or_else(|| {
        reorg_window_exceeded(local_tip, observed_tip, settled_tip, configured_window)
    })?;
    Ok(PostgresForkDiscovery::CommonParent {
        common_parent,
        source_blocks,
    })
}

/// Stops fork discovery once the blocks it holds exceed the replacement
/// budget.
///
/// A source branch that already leaves the settled tip forks below
/// settlement, so the writer halts on the reorg window, as completed
/// discovery would, instead of exiting on the budget and restarting into the
/// same fork without recording a halt.
async fn enforce_postgres_discovery_budget(
    writer: &PostgresCanonicalWriter,
    nodes: &NodeSet<IngestNodeEndpoint>,
    config: &crate::CanonicalFollowConfig,
    (cancel, (renew_cadence, last_renewal)): (&CancellationToken, (Duration, &mut TokioInstant)),
    (observed_tip, source_blocks, memory): (
        BlockId,
        &BTreeMap<BlockHeight, SourceBlock>,
        &ReplacementMemory,
    ),
) -> Result<(), CanonicalFollowError> {
    if !memory.exceeded() {
        return Ok(());
    }
    let epoch = writer.visible_epoch();
    let settled_tip = BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash);
    let forks_below_settlement = renew_lease_while(
        source_forks_below_settlement(
            nodes,
            config.request_timeout,
            cancel,
            settled_tip,
            source_blocks,
        ),
        || writer.renew_lease(),
        renew_cadence,
        last_renewal,
    )
    .await?;
    if forks_below_settlement {
        return Err(reorg_window_exceeded(
            writer.event_fence().visible_tip(),
            observed_tip,
            settled_tip,
            writer.reorg_policy().reorg_window_blocks(),
        ));
    }
    Err(memory.exceeded_error(u32::try_from(source_blocks.len()).unwrap_or(u32::MAX), 0))
}

type ReplacementPair = (
    zinder_store::CanonicalBuildBlock,
    Vec<zinder_store::CanonicalBuildSubtreeRoot>,
);

#[allow(
    clippy::too_many_arguments,
    reason = "reuses shared ReplacementMemory budget across bounded suffix preparation"
)]
async fn prepare_postgres_replacement_suffix(
    nodes: &NodeSet<IngestNodeEndpoint>,
    config: &crate::CanonicalFollowConfig,
    activations: &NetworkUpgradeActivations,
    cancel: &CancellationToken,
    memory: &mut ReplacementMemory,
    (first_h, tip_h, retention, predecessor_cp, source_blocks): (
        BlockHeight,
        BlockHeight,
        CanonicalBlockRetention,
        &mut CommitmentTreeCheckpoint,
        &mut BTreeMap<BlockHeight, SourceBlock>,
    ),
) -> Result<(Vec<ReplacementPair>, CommitmentTreeCheckpoint), CanonicalFollowError> {
    let mut pairs = Vec::new();
    let replacement_depth = tip_h
        .value()
        .saturating_sub(first_h.value())
        .saturating_add(1);
    let mut height = Some(first_h);
    while let Some(current_h) = height.filter(|h| *h <= tip_h) {
        let src_blk = if let Some(blk) = source_blocks.remove(&current_h) {
            memory.release(source_block_bytes(&blk));
            blk
        } else {
            source_request(
                config.request_timeout,
                cancel,
                nodes.fetch_block_at(current_h),
            )
            .await?
        };
        if src_blk.parent_hash != predecessor_cp.block_id.hash {
            return Err(CanonicalFollowError::Source(
                SourceError::BlockReorgDuringFetch {
                    height: current_h,
                    reason: "replacement suffix changed during bounded fork discovery",
                },
            ));
        }
        let src_cp = source_request(
            config.request_timeout,
            cancel,
            nodes.fetch_chain_checkpoint_for_block(
                BlockId::new(current_h, src_blk.hash),
                activations,
            ),
        )
        .await?;
        let prepared =
            prepare_live_block(&src_blk, predecessor_cp, &src_cp, activations, retention)?;
        let roots = confirm_live_subtree_roots(
            nodes,
            config.request_timeout,
            cancel,
            activations,
            &prepared,
        )
        .await?;
        memory.hold(prepared_replacement_bytes(&prepared.block));
        if memory.exceeded() {
            let prepared_blocks = u32::try_from(pairs.len())
                .unwrap_or(u32::MAX)
                .saturating_add(1);
            return Err(memory.exceeded_error(replacement_depth, prepared_blocks));
        }
        pairs.push((prepared.block, roots));
        *predecessor_cp = src_cp;
        height = current_h.next();
    }
    Ok((pairs, predecessor_cp.clone()))
}

async fn recover_postgres_source_failure(
    writer: &PostgresCanonicalWriter,
    source_err: SourceError,
    (source_outage, last_lease_renewal): (&mut Option<SourceOutage>, &mut TokioInstant),
    (readiness, config, cancel): (
        &ComposedReadiness,
        &crate::CanonicalFollowConfig,
        &CancellationToken,
    ),
) -> Result<bool, CanonicalFollowError> {
    let ingest_error = IngestError::from(source_err);
    let SourceRecoveryDecision::Recover {
        failure_class,
        last_reason,
        backoff,
    } = decide_recovery(&ingest_error, default_recovery_backoff())
    else {
        return Err(CanonicalFollowError::SourceRecoveryRejected);
    };
    let outage = SourceOutage::record(source_outage.take(), failure_class, last_reason);
    let detail = outage.detail.clone();
    let same_class = outage.consecutive_same_class;
    let visible_height = writer.event_fence().visible_tip().height.value();
    *source_outage = Some(outage);
    readiness.publish_admission(ReadinessState::node_unavailable_with_detail(
        detail,
        Some(visible_height),
    ));
    if let Some(failover) = config.node_failover.as_ref() {
        let switched = tokio::select! {
            () = cancel.cancelled() => return Ok(false),
            switch = failover.switch_after_failures(failure_class, same_class) => switch,
        };
        if switched.is_some() {
            *source_outage = None;
            return Ok(true);
        }
    }
    wait_postgres_tip_or_cancel(
        || writer.renew_lease(),
        (backoff, None),
        lease_renewal_cadence(writer.lease_ttl()),
        last_lease_renewal,
        cancel,
    )
    .await
}

async fn wait_postgres_tip_or_cancel<Renew, Renewed>(
    renew: Renew,
    (wait_duration, source_tip_wake): (Duration, Option<&SourceTipWake>),
    renew_cadence: Duration,
    last_renewal: &mut TokioInstant,
    cancel: &CancellationToken,
) -> Result<bool, CanonicalFollowError>
where
    Renew: FnMut() -> Renewed,
    Renewed: Future<Output = Result<(), PostgresStoreError>>,
{
    let deadline = TokioInstant::now() + wait_duration;
    let wait = async {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Ok(false),
            () = tokio::time::sleep_until(deadline) => Ok(true),
            () = source_tip_announced(source_tip_wake) => Ok(true),
        }
    };
    renew_lease_while(wait, renew, renew_cadence, last_renewal).await
}

/// Awaits `wait`, renewing the lease each time `renew_cadence` passes after
/// `last_renewal`.
///
/// A renewal pauses `wait`, so `wait` must not use the database: a paused
/// commit would hold the fence row the renewal locks, and a paused read could
/// hold the pool connection the renewal needs.
async fn renew_lease_while<T, Renew, Renewed>(
    wait: impl Future<Output = Result<T, CanonicalFollowError>>,
    mut renew: Renew,
    renew_cadence: Duration,
    last_renewal: &mut TokioInstant,
) -> Result<T, CanonicalFollowError>
where
    Renew: FnMut() -> Renewed,
    Renewed: Future<Output = Result<(), PostgresStoreError>>,
{
    tokio::pin!(wait);
    loop {
        tokio::select! {
            outcome = &mut wait => return outcome,
            () = tokio::time::sleep_until(*last_renewal + renew_cadence) => {
                renew().await?;
                *last_renewal = TokioInstant::now();
            }
        }
    }
}

pub(crate) async fn run_postgres_mempool_worker(
    source: Arc<dyn MempoolSource>,
    mut mempool_writer: PostgresMempoolWriter,
    ready_signal: MempoolReadySignal,
    epoch_rx: watch::Receiver<ChainEpoch>,
    cancel: CancellationToken,
) -> Result<(), PostgresStoreError> {
    // One heartbeat outlives every source generation, so the lease stays
    // renewed while the node is unavailable between them.
    let lease = mempool_writer.heartbeat();
    let mut heartbeat = tokio::time::interval(lease_renewal_cadence(mempool_writer.lease_ttl()));
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last_tip_restart = None;
    let mut tip_transition = None;
    while !cancel.is_cancelled() {
        let observed_endpoint = ready_signal.observe_node_endpoint();
        let Some(subscription) = renew_mempool_lease_while(
            source.events_with_tip_updates(epoch_rx.clone()),
            &lease,
            &mut heartbeat,
            &cancel,
        )
        .await?
        else {
            return Ok(());
        };
        let mut stream = match subscription {
            Ok(stream) => stream,
            Err(error) => {
                ready_signal.withdraw_certification();
                tracing::warn!(target: "zinder::ingest", event = "postgres_mempool_subscribe_failed", %error, "mempool subscribe failed");
                let backoff = tokio::time::sleep(MEMPOOL_RECONNECT_BACKOFF);
                if renew_mempool_lease_while(backoff, &lease, &mut heartbeat, &cancel)
                    .await?
                    .is_none()
                {
                    return Ok(());
                }
                continue;
            }
        };
        let generation = drive_postgres_mempool_generation(
            &mut stream,
            (&mut mempool_writer, &lease),
            (&ready_signal, observed_endpoint),
            &mut heartbeat,
            (&epoch_rx, &cancel, &mut tip_transition),
        )
        .await;
        drop(stream);
        if matches!(generation, Ok(MempoolGenerationEnd::TipChanged(_))) || cancel.is_cancelled() {
            ready_signal.withdraw_certification();
        } else {
            ready_signal.withdraw_for_rebuild();
        }
        mempool_writer.withdraw_snapshot_certification().await?;
        let delay = match generation? {
            MempoolGenerationEnd::TipChanged(observed_at) => {
                tip_transition = Some(observed_at);
                let now = TokioInstant::now();
                let restart_at = last_tip_restart.map_or(now, |previous| {
                    now.max(previous + MEMPOOL_TIP_RESTART_MIN_INTERVAL)
                });
                last_tip_restart = Some(restart_at);
                restart_at.saturating_duration_since(now)
            }
            MempoolGenerationEnd::Reconnect => MEMPOOL_RECONNECT_BACKOFF,
            MempoolGenerationEnd::HydrationFailed { retry_after } => retry_after,
        };
        if !delay.is_zero()
            && renew_mempool_lease_while(tokio::time::sleep(delay), &lease, &mut heartbeat, &cancel)
                .await?
                .is_none()
        {
            return Ok(());
        }
    }
    Ok(())
}

// A fresh source snapshot alone cannot recover a lost database connection.
// Let the canonical writer reopen both leases and read back any unacknowledged commit.
fn stop_mempool_worker(error: &PostgresStoreError) -> bool {
    error.is_fatal_for_writer() || error.is_connection_failure()
}

/// Awaits `wait` while renewing the mempool lease on each `heartbeat` tick.
///
/// The worker waits here between source generations, when the node may be
/// unavailable, and while it writes a source event. A renewal runs beside
/// `wait` rather than pausing it, because a write locks the lease row in its
/// final statement and a renewal waits for that write to commit. A renewal
/// that has started finishes even when `wait` completes first, so every tick
/// renews the lease and a lost lease is never missed. A renewal that fails
/// without losing the lease only waits for the next tick: between generations
/// certification is already withdrawn, and a write checks the lease itself.
/// Returns `None` once `cancel` fires.
async fn renew_mempool_lease_while<T>(
    wait: impl Future<Output = T>,
    lease: &PostgresMempoolHeartbeat,
    heartbeat: &mut Interval,
    cancel: &CancellationToken,
) -> Result<Option<T>, PostgresStoreError> {
    tokio::pin!(wait);
    let mut finished = None;
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(None),
            _ = heartbeat.tick() => {}
            output = &mut wait => return Ok(Some(output)),
        }
        let refresh = lease.refresh();
        tokio::pin!(refresh);
        let renewed = loop {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(None),
                renewed = &mut refresh => break renewed,
                output = &mut wait, if finished.is_none() => finished = Some(output),
            }
        };
        if let Err(error) = renewed {
            tracing::warn!(target: "zinder::ingest", event = "postgres_mempool_heartbeat_failed", %error, "mempool heartbeat failed");
            if stop_mempool_worker(&error) {
                return Err(error);
            }
        }
        if let Some(output) = finished {
            return Ok(Some(output));
        }
    }
}

enum MempoolGenerationEnd {
    TipChanged(TokioInstant),
    Reconnect,
    /// A node transaction failed hydration, so the generation is abandoned
    /// and the node's mempool reopens after `retry_after`.
    HydrationFailed {
        retry_after: Duration,
    },
}

/// A source generation's snapshot, staged until its completion marker.
///
/// As in the `rocksdb` live index, a removal the source reports while the
/// snapshot loads takes the transaction out of the snapshot, and the snapshot
/// records that removal instead of an `Invalidated` event with an unknown reason.
/// Entries are keyed by transaction, so the snapshot lists them in transaction
/// order and keeps the first copy of a repeated one, as that index does. The
/// source admission limits bound the entries, and `StagedMempoolRemovals`
/// bounds the removals, as in that index.
#[derive(Default)]
struct StagedPostgresMempool {
    entries: BTreeMap<TransactionId, MempoolEntry>,
    removals: StagedMempoolRemovals<(PostgresMempoolRemoval, UnixTimestampMillis)>,
}

impl StagedPostgresMempool {
    fn add(&mut self, entry: MempoolEntry) {
        let transaction_id = entry.transaction_id();
        self.removals.take(&transaction_id);
        self.entries.entry(transaction_id).or_insert(entry);
    }

    /// Stages an `Invalidated` or `Mined` source event and ignores any other.
    #[allow(
        clippy::wildcard_enum_match_arm,
        reason = "MempoolSourceEvent is #[non_exhaustive]"
    )]
    fn stage_removal(&mut self, source_event: &MempoolSourceEvent) {
        let (transaction_id, removal) = match *source_event {
            MempoolSourceEvent::Invalidated {
                transaction_id,
                reason,
            } => (
                transaction_id,
                PostgresMempoolRemoval::Invalidated {
                    transaction_id,
                    reason,
                },
            ),
            MempoolSourceEvent::Mined {
                transaction_id,
                mined_height,
                block_hash,
            } => (
                transaction_id,
                PostgresMempoolRemoval::Mined {
                    transaction_id,
                    block: BlockId::new(mined_height, block_hash),
                },
            ),
            _ => return,
        };
        self.entries.remove(&transaction_id);
        self.removals
            .stage(transaction_id, (removal, UnixTimestampMillis::now()));
    }

    /// Returns the snapshot entries and the removals reported while it loaded.
    fn into_snapshot(
        self,
    ) -> (
        Vec<MempoolEntry>,
        Vec<(PostgresMempoolRemoval, UnixTimestampMillis)>,
    ) {
        (
            self.entries.into_values().collect(),
            self.removals.into_removals().collect(),
        )
    }
}

async fn drive_postgres_mempool_generation(
    stream: &mut MempoolSourceEventStream,
    (mempool_writer, lease): (&mut PostgresMempoolWriter, &PostgresMempoolHeartbeat),
    (ready_signal, observed_endpoint): (&MempoolReadySignal, crate::ObservedNodeEndpoint),
    heartbeat: &mut Interval,
    (epoch_rx, cancel, tip_transition): (
        &watch::Receiver<ChainEpoch>,
        &CancellationToken,
        &mut Option<TokioInstant>,
    ),
) -> Result<MempoolGenerationEnd, PostgresStoreError> {
    let mut hydrated = false;
    let mut staged = StagedPostgresMempool::default();
    let deactivated = observed_endpoint.clone().deactivated();
    tokio::pin!(deactivated);
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(MempoolGenerationEnd::Reconnect),
            () = &mut deactivated => return Ok(MempoolGenerationEnd::Reconnect),
            _ = heartbeat.tick() => {
                if let Err(error) = lease.refresh().await {
                    tracing::warn!(target: "zinder::ingest", event = "postgres_mempool_heartbeat_failed", %error, "mempool heartbeat failed");
                    ready_signal.withdraw_for_rebuild();
                    if stop_mempool_worker(&error) {
                        return Err(error);
                    }
                    return Ok(MempoolGenerationEnd::Reconnect);
                }
            }
            next_ev = stream.next() => {
                if matches!(next_ev, Some(Ok(MempoolSourceEvent::SourceTipChanged { .. }))) {
                    return Ok(MempoolGenerationEnd::TipChanged(TokioInstant::now()));
                }
                let completes_snapshot = matches!(
                    next_ev,
                    Some(Ok(MempoolSourceEvent::InitialSnapshotComplete { .. }))
                );
                let current_epoch = *epoch_rx.borrow();
                let handled = renew_mempool_lease_while(
                    Box::pin(handle_postgres_mempool_event(
                        next_ev,
                        mempool_writer,
                        ready_signal,
                        &observed_endpoint,
                        (current_epoch, &mut hydrated, &mut staged),
                    )),
                    lease,
                    heartbeat,
                    cancel,
                )
                .await?;
                let Some(handled) = handled else {
                    return Ok(MempoolGenerationEnd::Reconnect);
                };
                if let Some(end) = handled? {
                    return Ok(end);
                }
                if completes_snapshot && let Some(started) = tip_transition.take() {
                    tracing::info!(
                        target: "zinder::ingest",
                        event = "postgres_mempool_tip_certified",
                        certification_turnaround_ms = started.elapsed().as_secs_f64() * 1_000.0,
                        "committed mempool snapshot certification after source tip change"
                    );
                }
            }
        }
    }
}

/// Applies one source event, or returns how the generation ends.
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "MempoolSourceEvent is #[non_exhaustive]"
)]
async fn handle_postgres_mempool_event(
    next_ev: Option<Result<MempoolSourceEvent, SourceError>>,
    mempool_writer: &mut PostgresMempoolWriter,
    ready_signal: &MempoolReadySignal,
    observed_endpoint: &crate::ObservedNodeEndpoint,
    (visible_epoch, hydrated, staged): (ChainEpoch, &mut bool, &mut StagedPostgresMempool),
) -> Result<Option<MempoolGenerationEnd>, PostgresStoreError> {
    match next_ev {
        None => {
            ready_signal.withdraw_for_rebuild();
            Ok(Some(MempoolGenerationEnd::Reconnect))
        }
        Some(Err(error)) => {
            tracing::warn!(target: "zinder::ingest", event = "postgres_mempool_stream_failed", %error, "mempool stream failed");
            ready_signal.withdraw_for_rebuild();
            Ok(Some(MempoolGenerationEnd::Reconnect))
        }
        Some(Ok(MempoolSourceEvent::InitialSnapshotComplete { source_tip })) => {
            complete_postgres_mempool_snapshot(
                mempool_writer,
                ready_signal,
                observed_endpoint,
                (source_tip, hydrated, staged),
            )
            .await
        }
        Some(Ok(MempoolSourceEvent::Added(src_entry))) => {
            add_postgres_mempool_entry(
                src_entry,
                visible_epoch,
                (*hydrated, staged),
                mempool_writer,
                ready_signal,
            )
            .await
        }
        Some(Ok(MempoolSourceEvent::Invalidated {
            transaction_id,
            reason,
        })) if *hydrated => {
            apply_pg_mempool_delta(
                mempool_writer,
                ready_signal,
                PostgresMempoolDelta {
                    added: Vec::new(),
                    invalidated: vec![(transaction_id, reason, UnixTimestampMillis::now())],
                    mined: Vec::new(),
                },
            )
            .await
        }
        Some(Ok(MempoolSourceEvent::Mined {
            transaction_id,
            mined_height,
            block_hash,
        })) if *hydrated => {
            apply_pg_mempool_delta(
                mempool_writer,
                ready_signal,
                PostgresMempoolDelta {
                    added: Vec::new(),
                    invalidated: Vec::new(),
                    mined: vec![(
                        transaction_id,
                        BlockId::new(mined_height, block_hash),
                        UnixTimestampMillis::now(),
                    )],
                },
            )
            .await
        }
        Some(Ok(source_event)) if !*hydrated => {
            staged.stage_removal(&source_event);
            Ok(None)
        }
        Some(Ok(_)) => Ok(None),
    }
}

async fn complete_postgres_mempool_snapshot(
    mempool_writer: &mut PostgresMempoolWriter,
    ready_signal: &MempoolReadySignal,
    observed_endpoint: &crate::ObservedNodeEndpoint,
    (source_tip, hydrated, staged): (BlockId, &mut bool, &mut StagedPostgresMempool),
) -> Result<Option<MempoolGenerationEnd>, PostgresStoreError> {
    if !observed_endpoint.is_active() {
        return Ok(Some(MempoolGenerationEnd::Reconnect));
    }
    let (entries, reported_removals) = std::mem::take(staged).into_snapshot();
    if let Err(error) = mempool_writer
        .replace_snapshot(
            &entries,
            &reported_removals,
            UnixTimestampMillis::now(),
            source_tip,
        )
        .await
    {
        tracing::warn!(target: "zinder::ingest", event = "postgres_mempool_snapshot_failed", %error, "mempool snapshot persist failed");
        ready_signal.withdraw_for_rebuild();
        if stop_mempool_worker(&error) {
            return Err(error);
        }
        return Ok(Some(MempoolGenerationEnd::Reconnect));
    }
    *hydrated = true;
    ready_signal.certify_source_tip(source_tip, observed_endpoint.clone());
    Ok(None)
}

async fn add_postgres_mempool_entry(
    src_entry: zinder_source::MempoolSourceEntry,
    visible_epoch: ChainEpoch,
    (hydrated, staged): (bool, &mut StagedPostgresMempool),
    mempool_writer: &mut PostgresMempoolWriter,
    ready_signal: &MempoolReadySignal,
) -> Result<Option<MempoolGenerationEnd>, PostgresStoreError> {
    let transaction_id = src_entry.transaction_id;
    match build_mempool_entry(src_entry, visible_epoch) {
        Ok(entry) if !hydrated => {
            staged.add(entry);
            Ok(None)
        }
        Ok(entry) => {
            apply_pg_mempool_delta(
                mempool_writer,
                ready_signal,
                PostgresMempoolDelta {
                    added: vec![(entry, UnixTimestampMillis::now())],
                    invalidated: Vec::new(),
                    mined: Vec::new(),
                },
            )
            .await
        }
        Err(error) => Ok(Some(MempoolGenerationEnd::HydrationFailed {
            retry_after: record_mempool_hydration_failure(transaction_id, &error),
        })),
    }
}

async fn apply_pg_mempool_delta(
    mempool_writer: &mut PostgresMempoolWriter,
    ready_signal: &MempoolReadySignal,
    delta: PostgresMempoolDelta,
) -> Result<Option<MempoolGenerationEnd>, PostgresStoreError> {
    if let Err(error) = mempool_writer
        .apply_delta(&delta, MAX_POSTGRES_MEMPOOL_RETAINED_EVENTS)
        .await
    {
        tracing::warn!(target: "zinder::ingest", event = "postgres_mempool_delta_failed", %error, "mempool delta persist failed");
        ready_signal.withdraw_for_rebuild();
        if stop_mempool_worker(&error) {
            return Err(error);
        }
        return Ok(Some(MempoolGenerationEnd::Reconnect));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use zinder_core::Network;
    use zinder_source::{NodeAuth, ZebraJsonRpcSource};
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    use super::*;
    use crate::mempool::MAX_STAGED_MEMPOOL_REMOVALS;

    #[test]
    fn admission_retries_waits_but_not_refusals() {
        let can_retry = |source| admission_can_retry(&CanonicalWriterError::PostgresStore(source));
        assert!(can_retry(PostgresStoreError::SchemaAdmissionWait {
            code: zinder_store::schema_admission::ReasonCode::MigrationInProgress,
        }));
        assert!(can_retry(PostgresStoreError::SerializationFailure {
            operation: "acquiring writer fence",
            detail: "40001".to_owned(),
        }));
        assert!(can_retry(PostgresStoreError::Connect {
            operation: "acquiring writer fence",
            detail: "connection closed".to_owned(),
        }));
        assert!(!can_retry(PostgresStoreError::AdmissionRefused {
            reason: "raised floor".to_owned(),
        }));
        assert!(!can_retry(PostgresStoreError::WriterFenceLost {
            expected_term: 1,
            reason: "preempted".to_owned(),
        }));
    }

    #[tokio::test(start_paused = true)]
    async fn follow_schedules_renewal_from_the_start_of_a_slow_postgres_append() -> eyre::Result<()>
    {
        let mut last_renewal = TokioInstant::now();
        let cadence = Duration::from_secs(10);
        track_postgres_append_renewal(&mut last_renewal, async {
            tokio::time::sleep(Duration::from_secs(11)).await;
            Ok(())
        })
        .await?;

        let mut renewed = false;
        renew_postgres_lease_if_due(&mut last_renewal, cadence, async {
            renewed = true;
            Ok(())
        })
        .await?;
        assert!(
            renewed,
            "a slow append must not postpone the follow loop's renewal"
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn source_recovery_wait_renews_from_the_last_real_renewal() -> eyre::Result<()> {
        let cadence = Duration::from_secs(10);
        let mut last_renewal = TokioInstant::now();
        tokio::time::advance(Duration::from_secs(9)).await;
        let mut renewals = 0_u32;
        let waited = wait_postgres_tip_or_cancel(
            || {
                renewals += 1;
                std::future::ready(Ok(()))
            },
            (Duration::from_secs(2), None),
            cadence,
            &mut last_renewal,
            &CancellationToken::new(),
        )
        .await?;
        assert!(waited);
        assert_eq!(
            renewals, 1,
            "a short recovery backoff must renew a lease that falls due during it"
        );
        assert_eq!(last_renewal.elapsed(), Duration::from_secs(1));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn source_tip_wake_ends_postgres_tip_wait_immediately() -> eyre::Result<()> {
        let wake = SourceTipWake::new();
        let started = TokioInstant::now();
        let mut last_renewal = started;
        let cancel = CancellationToken::new();
        let mut renewals = 0_u32;

        let announcer = {
            let wake = wake.clone();
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                wake.announce();
            })
        };

        let waited = wait_postgres_tip_or_cancel(
            || {
                renewals += 1;
                std::future::ready(Ok(()))
            },
            (Duration::from_hours(1), Some(&wake)),
            Duration::from_secs(10),
            &mut last_renewal,
            &cancel,
        )
        .await?;
        announcer.await?;

        assert!(waited);
        assert_eq!(
            started.elapsed(),
            Duration::ZERO,
            "an announced tip must end the Postgres tip wait before poll_interval elapses"
        );
        assert_eq!(renewals, 0);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn postgres_tip_wait_falls_back_to_poll_interval_without_announcement() -> eyre::Result<()>
    {
        let wake = SourceTipWake::new();
        let started = TokioInstant::now();
        let mut last_renewal = started;
        let cancel = CancellationToken::new();
        let mut renewals = 0_u32;

        let waited = wait_postgres_tip_or_cancel(
            || {
                renewals += 1;
                std::future::ready(Ok(()))
            },
            (Duration::from_secs(25), Some(&wake)),
            Duration::from_secs(10),
            &mut last_renewal,
            &cancel,
        )
        .await?;

        assert!(waited);
        assert_eq!(started.elapsed(), Duration::from_secs(25));
        assert_eq!(
            renewals, 2,
            "waiting for the poll_interval fallback must still renew the lease on cadence"
        );
        Ok(())
    }

    #[tokio::test]
    async fn standard_fee_observation_is_discarded_after_switching_away_and_back()
    -> eyre::Result<()> {
        let tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]));
        let switch = Arc::new(std::sync::OnceLock::<
            zinder_source::NodeSetSwitch<IngestNodeEndpoint>,
        >::new());
        let rpc_switch = Arc::clone(&switch);
        let fee_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let rpc_fee_calls = Arc::clone(&fee_calls);
        let server = JsonRpcTestServer::start([
            method("getbestblockheightandhash").reply_with(move |_| {
                RpcReply::result(json!({"height": 1, "hash": tip.hash.as_bytes()}))
            }),
            method("getstandardfee").reply_with(move |_| {
                rpc_fee_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Some(switch) = rpc_switch.get() {
                    let _out = switch.switch_to(1);
                    let _back = switch.switch_to(0);
                }
                RpcReply::result(json!({"standard_fee": 1000, "version": 1}))
            }),
        ])?;
        let endpoint = IngestNodeEndpoint::ZebraJsonRpc(ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            server.url(),
            NodeAuth::None,
            Duration::from_secs(2),
        )?);
        let (nodes, switch_handle) = NodeSet::new(endpoint.clone(), [endpoint]);
        switch
            .set(switch_handle)
            .map_err(|_| eyre::eyre!("duplicate switch handle"))?;
        let mut switches = nodes.subscribe_switches();
        let mut positions = nodes.subscribe_switches();
        assert!(
            observe_active_standard_fee(&nodes, &mut switches, tip)
                .await?
                .is_none()
        );
        assert!(switches.has_changed()?);
        // The observation ends at the first switch, while the server thread
        // can still be about to switch back.
        tokio::time::timeout(
            Duration::from_secs(5),
            positions.wait_for(|position| *position == 0),
        )
        .await??;
        assert_eq!(nodes.active_position(), 0);
        assert_eq!(fee_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn standard_fee_observation_requires_the_same_tip_before_and_after() -> eyre::Result<()> {
        let tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]));
        for (tips, expected, fee_calls) in [
            ([1_u8, 1], Some(1000), 1),
            ([1, 2], None, 1),
            ([2, 1], None, 0),
        ] {
            let probes = std::sync::atomic::AtomicUsize::new(0);
            let server = JsonRpcTestServer::start([
                method("getbestblockheightandhash").reply_with(move |_| {
                    let probe = probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    RpcReply::result(json!({"height": 1, "hash": ([tips[probe.min(1)]; 32])}))
                }),
                method("getstandardfee")
                    .reply_with(|_| RpcReply::result(json!({"standard_fee": 1000, "version": 1}))),
            ])?;
            let endpoint = IngestNodeEndpoint::ZebraJsonRpc(ZebraJsonRpcSource::new(
                Network::ZcashRegtest,
                server.url(),
                NodeAuth::None,
                Duration::from_secs(2),
            )?);
            let observed = observe_standard_fee(&endpoint, tip).await?;
            assert_eq!(observed.map(|(fee, _)| fee.fee_zat()), expected);
            assert_eq!(server.requests_for("getstandardfee")?.len(), fee_calls);
        }
        Ok(())
    }

    /// A loading snapshot keeps at most the cap of reported removals.
    ///
    /// The cap holds whether the source churns transactions through the
    /// snapshot or names transactions it never listed, and a removal past the
    /// cap still takes its transaction out of the snapshot.
    #[test]
    fn staged_removals_stop_at_the_cap_under_churn_and_unknown_bursts() -> eyre::Result<()> {
        let past_cap = u32::try_from(MAX_STAGED_MEMPOOL_REMOVALS)? + 1_000;
        let mined = BlockId::new(BlockHeight::new(7), BlockHash::from_bytes([7; 32]));
        for churned in [true, false] {
            let mut staged = StagedPostgresMempool::default();
            for nonce in 0..past_cap {
                if churned {
                    staged.add(staged_entry(nonce)?);
                }
                staged.stage_removal(&invalidated(nonce));
            }
            staged.add(staged_entry(past_cap)?);
            staged.stage_removal(&invalidated(past_cap));
            staged.stage_removal(&MempoolSourceEvent::Mined {
                transaction_id: staged_transaction(0),
                mined_height: mined.height,
                block_hash: mined.hash,
            });

            let (entries, removals) = staged.into_snapshot();
            assert_eq!(entries, []);
            assert_eq!(removals.len(), MAX_STAGED_MEMPOOL_REMOVALS);
            let updated = PostgresMempoolRemoval::Mined {
                transaction_id: staged_transaction(0),
                block: mined,
            };
            assert!(removals.iter().any(|(removal, _)| *removal == updated));
        }
        Ok(())
    }

    fn staged_transaction(nonce: u32) -> TransactionId {
        let mut transaction_id = [0; 32];
        transaction_id[..4].copy_from_slice(&nonce.to_be_bytes());
        TransactionId::from_bytes(transaction_id)
    }

    fn invalidated(nonce: u32) -> MempoolSourceEvent {
        MempoolSourceEvent::Invalidated {
            transaction_id: staged_transaction(nonce),
            reason: zinder_core::MempoolEvictionReason::LowFee,
        }
    }

    fn staged_entry(nonce: u32) -> eyre::Result<MempoolEntry> {
        let epoch = ChainEpoch {
            id: zinder_core::ChainEpochId::new(7),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(7),
            visible_tip_hash: BlockHash::from_bytes([7; 32]),
            settled_tip_height: BlockHeight::new(7),
            settled_tip_hash: BlockHash::from_bytes([7; 32]),
            artifact_schema_version: zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION,
            tip_metadata: zinder_core::ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(1_700_000_000_000),
        };
        Ok(MempoolEntry::new(
            staged_transaction(nonce),
            None,
            zinder_core::RawTransactionBytes::new(vec![1; 64]),
            zinder_core::CompactTransactionData::default(),
            zinder_core::MempoolObservation {
                first_seen_unix_millis: UnixTimestampMillis::new(1_700_000_000_000),
                first_seen_chain_epoch: epoch,
            },
        )?)
    }

    #[test]
    fn a_tip_confirmation_counts_until_the_next_endpoint_switch() {
        let (switch_tx, switches) = watch::channel(0_usize);
        let (mut evidence, confirmation) = PostgresTipEvidence::observing(switches);
        assert!(
            !confirmation.tip_confirmed(),
            "nothing is confirmed at start"
        );
        evidence.observe();
        evidence.confirm();
        assert!(confirmation.tip_confirmed());

        switch_tx.send_replace(1);
        assert!(
            !confirmation.tip_confirmed(),
            "a switch after the confirmation voids it"
        );

        evidence.observe();
        evidence.confirm();
        assert!(
            confirmation.tip_confirmed(),
            "the new endpoint's confirmation counts"
        );

        switch_tx.send_replace(0);
        switch_tx.send_replace(1);
        assert!(
            !confirmation.tip_confirmed(),
            "switching away and back voids the confirmation"
        );
    }

    #[test]
    fn a_switch_during_an_observation_voids_its_confirmation() {
        let (switch_tx, switches) = watch::channel(0_usize);
        let (mut evidence, confirmation) = PostgresTipEvidence::observing(switches);
        evidence.observe();
        switch_tx.send_replace(1);
        evidence.confirm();
        assert!(!confirmation.tip_confirmed());
    }

    #[test]
    fn a_withdrawn_tip_confirmation_reads_unconfirmed() {
        let (_switch_tx, switches) = watch::channel(0_usize);
        let (mut evidence, confirmation) = PostgresTipEvidence::observing(switches);
        evidence.observe();
        evidence.confirm();
        evidence.withdraw();
        assert!(!confirmation.tip_confirmed());
    }

    #[test]
    fn early_postgres_worker_exit_fails_loudly_and_names_the_task() -> eyre::Result<()> {
        let cancel = CancellationToken::new();
        let err = finish_early_inline_worker_exit("postgres_standard_fees", &cancel)
            .err()
            .ok_or_else(|| eyre::eyre!("uncancelled inline worker exit must fail"))?;
        assert!(matches!(
            err,
            CanonicalWriterError::BackgroundWorker {
                worker: "postgres_standard_fees",
                ..
            }
        ));
        assert!(cancel.is_cancelled());

        let cancel = CancellationToken::new();
        let err = finish_early_required_worker_exit("spent_output_recording", Ok(()), &cancel)
            .err()
            .ok_or_else(|| eyre::eyre!("uncancelled required worker exit must fail"))?;
        assert!(matches!(
            err,
            CanonicalWriterError::BackgroundWorker {
                worker: "spent_output_recording",
                ..
            }
        ));
        assert!(cancel.is_cancelled());

        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(finish_early_inline_worker_exit("postgres_freshness", &cancel).is_ok());
        assert!(
            finish_early_required_worker_exit("spent_output_recording", Ok(()), &cancel).is_ok()
        );
        Ok(())
    }
}
