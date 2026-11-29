//! Reusable runtime entrypoints and CLI parsing for `zinder-ingest`.

mod cli;
pub mod config;
pub mod edge_snapshot;

use std::{
    ffi::OsString,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use clap::{Parser, Subcommand};
use parking_lot::RwLock;
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use zinder_core::wire::encode_zinder_native_chain_name;
use zinder_core::{BlockHeight, NetworkUpgradeActivations};
use zinder_materialized_views::MaterializedViewStore;
use zinder_runtime::{
    ComposedReadiness, ConfigError, OpsEndpointHandle, OpsHealthcheckArgs, OpsServerError,
    Readiness, ReadinessInput, ReadinessState, RuntimeService, StartupPhase,
    TracingSubscriberError, cancel_on_terminating_signal, host_cpu_meets_compiled_baseline,
    host_cpu_meets_pasta_backend_baseline, install_tracing_subscriber,
    section_defaults::default_ops_listen_addr, spawn_ops_endpoint_for,
};
use zinder_source::{
    MempoolSource, MempoolSourceAdmissionLimits, MempoolSourceFactory, NodeCapabilities,
    NodeCapability, NodeHealthConfig, NodeSet, NodeSetSwitch, NodeSource, NodeStorageMode,
    NodeTarget, SourceBlock, SourceChainSegment, SourceChainSegmentLimits, SourceError,
    SourceSubtreeRoots, UpstreamHealthSnapshot, ZebraIndexerBlockSource, ZebraIndexerSourceTarget,
    ZebraJsonRpcSource, validate_zebra_indexer_endpoint,
};
use zinder_store::{
    CanonicalReorgPolicy, MempoolEventRetentionConfig, RocksDbCanonicalSecondary,
    RocksDbResourceBudget,
};

use crate::{
    CanonicalCheckpointStagingRoot, CanonicalConstructionConfig, CanonicalControlCommand,
    CanonicalControlGrpcAdapter, CanonicalControlHandle, CanonicalFollowConfig,
    CanonicalIngestControlGrpcAdapter, CanonicalRunOverrides, CanonicalStoreDamageSignal,
    CanonicalWriterConfig, ConventionalFeeDistributionBackfillConfig,
    ConventionalFeeDistributionBackfillContext, DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL,
    DEFAULT_RUNTIME_MEMORY_METRICS_INTERVAL, EndpointAdmission, FailoverReadiness,
    HistoricalWorkGate, IngestError, LiveMempoolOwner, MaterializedViewReplayConfig,
    MaterializedViewTailer, MempoolReadySignal, MempoolRetentionSettings, NoNodeEndpointAdmitted,
    NodeEndpointAdmissions, NodeEndpointMonitor, NodeFailover, NodeFailoverPolicy, NodeSourceKind,
    ReplayPrevoutCaches, TransactionComponentBackfillConfig, TransactionComponentBackfillContext,
    TreeStateDensificationContext, TreeStateVerificationContext, VolumeSpaceGuard,
    admit_canonical_store, canonical_control_channel, check_single_endpoint_genesis,
    classify_phase, follow_admitted_canonical_store, mempool_ready_channel,
    missing_required_capability, open_primary_materialized_view_store, run_live_mempool_owner,
    run_mempool_retention, seed_backfill_owned_consumer_cursors,
    spawn_conventional_fee_distribution_backfill_task,
    spawn_materialized_view_replay_budget_metrics_task, spawn_materialized_view_tailer_task,
    spawn_node_endpoint_monitor, spawn_runtime_memory_metrics_task,
    spawn_transaction_component_backfill_task, spawn_undo_index_pruning_task,
    spawn_upstream_health_probe_task,
};

pub use config::{
    IngestCommandConfig, IngestConfigError, IngestConfigOverrides, IngestCoverage,
    load_ingest_config, load_ingest_config_with_env, redacted_ingest_config_toml,
    resolve_ingest_config_from_raw,
};

/// Suffix of the reader-local metadata directory the in-process canonical
/// secondary owns, as ADR-0003 requires of every reader.
const MATERIALIZED_VIEW_SECONDARY_PATH_SUFFIX: &str = ".materialized-view-secondary";

/// Delay between attempts to open the canonical secondary while the writer is
/// still constructing or publishing its primary.
const CANONICAL_SECONDARY_OPEN_RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// Cadence at which the replay budget sampler refreshes its gauges.
const MATERIALIZED_VIEW_REPLAY_BUDGET_SAMPLE_INTERVAL: Duration = Duration::from_secs(5);

/// Command-line interface for the `zinder-ingest` runtime.
#[derive(Parser)]
#[command(name = "zinder-ingest")]
#[command(about = "Zinder canonical chain ingestion")]
#[command(version)]
pub struct Cli {
    /// TOML configuration file loaded before environment variables and CLI overrides.
    #[arg(long = "config", global = true)]
    pub config_path: Option<PathBuf>,
    /// Print the resolved command configuration without opening storage or connecting.
    #[arg(long = "print-config", global = true)]
    pub print_config: bool,
    /// Operational HTTP endpoint listen address for /healthz, /readyz, /metrics.
    #[arg(long = "ops-listen-addr", global = true)]
    pub ops_listen_addr: Option<SocketAddr>,
    /// Network name, such as zcash-regtest.
    #[arg(long, global = true)]
    pub network: Option<String>,
    /// Upstream node source, `zebra-json-rpc` or `zebra-indexer-grpc`.
    #[arg(long = "node-source", global = true)]
    pub node_source: Option<String>,
    /// Zebra JSON-RPC address.
    #[arg(long = "json-rpc-addr", global = true)]
    pub json_rpc_addr: Option<String>,
    /// Node auth method, such as none, basic, or cookie.
    #[arg(long = "node-auth-method", global = true)]
    pub node_auth_method: Option<String>,
    /// Node auth username when the method is basic.
    #[arg(long = "node-auth-username", global = true)]
    pub node_auth_username: Option<String>,
    /// Node auth cookie path when the method is cookie.
    #[arg(long = "node-auth-path", global = true)]
    pub node_auth_path: Option<PathBuf>,
    /// Canonical Zinder store path.
    #[arg(long = "storage-path", global = true)]
    pub storage_path: Option<PathBuf>,
    /// Node request timeout in seconds.
    #[arg(long = "request-timeout-secs", global = true)]
    pub request_timeout_secs: Option<u64>,
    /// Maximum JSON-RPC response body size in bytes.
    #[arg(long = "max-response-bytes", global = true)]
    pub max_response_bytes: Option<u64>,
    /// Number of near-tip blocks that may be replaced by a reorg.
    #[arg(long = "reorg-window-blocks", global = true)]
    pub reorg_window_blocks: Option<u32>,
    /// Gap at which `probe` reports `BulkCatchup` instead of `FollowingTip`.
    #[arg(long = "catchup-threshold-blocks", global = true)]
    pub catchup_threshold_blocks: Option<u32>,
    /// Maximum connected blocks requested from the source in one construction segment.
    #[arg(long = "source-segment-max-blocks", global = true)]
    pub source_segment_max_blocks: Option<u32>,
    /// Target response bytes for adaptive source segment sizing.
    #[arg(long = "source-segment-target-response-bytes", global = true)]
    pub source_segment_target_response_bytes: Option<u64>,
    /// Maximum concurrent source segment fetch requests.
    #[arg(long = "source-fetch-max-in-flight-requests", global = true)]
    pub source_fetch_max_in_flight_requests: Option<u32>,
    /// Maximum reserved response bytes across source segment fetches.
    #[arg(long = "source-fetch-max-in-flight-bytes", global = true)]
    pub source_fetch_max_in_flight_bytes: Option<u64>,
    /// Number of parallel `prepare_canonical_block` invocations on the blocking pool.
    #[arg(long = "block-prepare-concurrency", global = true)]
    pub block_prepare_concurrency: Option<u32>,
    /// Delay between upstream node tip polls, in milliseconds.
    #[arg(long = "poll-interval-ms", global = true)]
    pub poll_interval_ms: Option<u64>,
    /// Lag threshold (in blocks) below which the canonical follower reports `Ready`.
    #[arg(long = "lag-threshold-blocks", global = true)]
    pub lag_threshold_blocks: Option<u64>,
    /// Stop committing after reaching this height.
    #[arg(long = "target-height", global = true)]
    pub target_height: Option<u32>,
    /// Construct an empty store from the upstream node's chain state at
    /// this height (construction begins at `checkpoint_height + 1`).
    #[arg(long = "checkpoint-height", global = true)]
    pub checkpoint_height: Option<u32>,
    /// Construct the complete history native wallets need.
    #[arg(long = "wallet-serving", action = clap::ArgAction::SetTrue, global = true)]
    pub wallet_serving: bool,
    /// Private ingest-control gRPC listen address.
    #[arg(long = "ingest-control-listen-addr", global = true)]
    pub ingest_control_listen_addr: Option<SocketAddr>,
    /// Path to a file containing the shared-secret bearer token enforced
    /// by the ingest-control endpoint.
    #[arg(long = "ingest-control-token-path", global = true)]
    pub ingest_control_token_path: Option<PathBuf>,
    /// Optional operational or snapshot subcommand.
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// Subcommands supported by `zinder-ingest`.
#[derive(Subcommand)]
pub enum Command {
    /// Print store + upstream state, the phase the loop would run, and the
    /// upstream-health snapshot, then exit. Diagnostic only; does not ingest
    /// or commit chain data.
    Probe,
    /// Probe the operational endpoint once and exit 0 only when it answers
    /// HTTP 200. Reads only `[ops] listen_addr` from the `--config` file.
    Healthcheck(OpsHealthcheckArgs),
    /// Export or bootstrap signed canonical edge snapshots.
    #[command(flatten)]
    Snapshot(edge_snapshot::SnapshotCommand),
}

/// Runs the standalone `zinder-ingest` CLI from process arguments.
pub async fn main_from_env(binary_name: &str) -> ExitCode {
    dispatch_cli(binary_name, Cli::try_parse(), true).await
}

/// Runs this role as the process entry point, owning its tracing subscriber.
pub async fn run_process_from_args<I, T>(binary_name: &str, args: I) -> ExitCode
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    dispatch_cli(binary_name, Cli::try_parse_from(args), true).await
}

/// Runs this role from explicit arguments using the caller's tracing subscriber.
pub async fn run_from_args<I, T>(binary_name: &str, args: I) -> ExitCode
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    dispatch_cli(binary_name, Cli::try_parse_from(args), false).await
}

async fn dispatch_cli(
    binary_name: &str,
    parsed: Result<Cli, clap::Error>,
    owns_process_tracing: bool,
) -> ExitCode {
    let cli = match parsed {
        Ok(cli) => cli,
        Err(error) => return print_clap_error(&error),
    };
    if let Some(Command::Healthcheck(healthcheck)) = &cli.command {
        return run_healthcheck(binary_name, healthcheck, cli.config_path.as_deref());
    }
    if owns_process_tracing {
        run_with_process_tracing(binary_name, cli).await
    } else {
        run_parsed_cli(cli).await
    }
}

/// Supervises canonical ingest inside a parent runtime such as `zinder serve`.
///
/// The caller owns the operational HTTP endpoint, metrics recorder, CPU checks,
/// and terminating-signal handling. `readiness` receives canonical writer
/// readiness transitions and `termination` triggers bounded shutdown.
pub async fn run_supervised(
    mut command_config: IngestCommandConfig,
    readiness: Readiness,
    termination: CancellationToken,
) -> Result<(), IngestConfigError> {
    command_config.ops_listen_addr = None;
    Box::pin(execute_ingest(command_config, readiness, termination, None)).await
}

async fn run_with_process_tracing(binary_name: &str, cli: Cli) -> ExitCode {
    if cli.print_config || cli.command.is_some() {
        if let Err(error) = install_tracing_subscriber() {
            return emit_tracing_subscriber_error(binary_name, &error);
        }
        return run_parsed_cli(cli).await;
    }
    let tracing = match zinder_runtime::install_runtime_tracing_subscriber(
        RuntimeService::Ingest,
        cli.config_path.as_deref(),
    ) {
        Ok(tracing) => tracing,
        Err(error) => return emit_tracing_subscriber_error(binary_name, &error),
    };
    let exit = run_parsed_cli(cli).await;
    tracing.shutdown().await;
    exit
}

async fn run_parsed_cli(cli: Cli) -> ExitCode {
    if !host_cpu_meets_compiled_baseline() {
        return ExitCode::FAILURE;
    }

    if !host_cpu_meets_pasta_backend_baseline() {
        return ExitCode::FAILURE;
    }

    if cli.print_config {
        return run_print_config(&cli);
    }

    Box::pin(run_runtime(cli)).await
}

#[allow(
    clippy::print_stdout,
    reason = "probe is a CLI diagnostic; the structured snapshot is what operators read."
)]
async fn run_probe(
    config_path: Option<PathBuf>,
    overrides: IngestConfigOverrides,
) -> Result<(), IngestConfigError> {
    let command_config = config::load_ingest_config(config_path, overrides)?;
    let runtime_config = command_config.runtime_config;
    validate_indexer_endpoint(runtime_config.node_source, "node", &runtime_config.node)?;
    let source = ingest_node_endpoint_for_target(runtime_config.node_source, &runtime_config.node)?;
    let activations =
        zinder_source::discover_network_upgrade_activations(&source, "zinder-ingest-probe")
            .await
            .map_err(IngestError::from)?;
    let upstream_tip = source
        .tip_id()
        .await
        .map_err(IngestError::from)?
        .height
        .value();
    let store = zinder_store::RocksDbCanonicalStore::open_ready(
        &runtime_config.storage_path,
        &activations,
        runtime_config.raw_blob_policy.to_retention(),
        zinder_store::CanonicalReorgPolicy::new(runtime_config.reorg_window_blocks)
            .map_err(crate::CanonicalWriterError::from)?,
        runtime_config.canonical_rocksdb_budget,
    )
    .map_err(crate::CanonicalWriterError::from)
    .map_err(IngestConfigError::from)?;
    let store_tip_height = store.event_fence().visible_tip().height.value();
    let store_tip = Some(store_tip_height);
    let phase = classify_phase(
        store_tip,
        upstream_tip,
        runtime_config.phase_classification.catchup_threshold_blocks,
    );
    let gap_blocks = i64::from(upstream_tip).saturating_sub(i64::from(store_tip_height));
    let upstream_health = match source.poll_upstream_health().await {
        Ok(snapshot) => format!("{}/{}", snapshot.source, snapshot.reason),
        Err(error) => format!("unavailable ({error})"),
    };

    println!(
        "{{\"store_tip\": {store_tip:?}, \"upstream_tip\": {upstream_tip}, \
         \"gap_blocks\": {gap_blocks}, \"phase_that_would_run\": \"{phase}\", \
         \"upstream_health\": \"{upstream_health}\"}}",
        phase = phase.wire_label(),
    );
    Ok(())
}

async fn run_ingest(
    config_path: Option<PathBuf>,
    overrides: IngestConfigOverrides,
) -> Result<(), IngestConfigError> {
    tracing::info!(
        target: "zinder::ingest",
        event = "ingest_started",
        "starting ingest"
    );
    let load_config_phase = StartupPhase::LoadConfig.start();
    let command_config = config::load_ingest_config(config_path, overrides)?;
    load_config_phase.complete();
    let readiness = Readiness::default();
    let termination = CancellationToken::new();
    let _signal_handle = cancel_on_terminating_signal(termination.clone());
    let start_api_phase = StartupPhase::StartApi.start();
    let ops_handle = spawn_ops_endpoint_for(
        RuntimeService::Ingest,
        command_config.ops_listen_addr,
        env!("CARGO_PKG_VERSION"),
        encode_zinder_native_chain_name(command_config.runtime_config.node.network),
        readiness.clone(),
        Arc::from(zinder_proto::capabilities::always_on_capability_strings(
            zinder_proto::capabilities::CapabilitySurface::Ingest,
        )),
    )
    .await?;
    start_api_phase.complete();
    Box::pin(execute_ingest(
        command_config,
        readiness,
        termination,
        ops_handle,
    ))
    .await
}

#[allow(
    clippy::too_many_lines,
    reason = "ingest startup and lifecycle shutdown remain together so worker drain, reorg parking, and ops shutdown order stays auditable"
)]
async fn execute_ingest(
    mut command_config: IngestCommandConfig,
    readiness: Readiness,
    termination: CancellationToken,
    ops_handle: Option<OpsEndpointHandle>,
) -> Result<(), IngestConfigError> {
    let writer_readiness = writer_readiness_for(
        readiness.clone(),
        command_config.runtime_config.node.health.as_ref(),
        &termination,
    );

    let connect_node_phase = StartupPhase::ConnectNode.start();
    let (nodes, node_switch) = connect_node_set(&command_config.runtime_config)?;
    connect_node_phase.complete();
    let check_schema_phase = StartupPhase::CheckSchema.start();
    let (network_upgrade_activations, node_failover) = admit_node_endpoints(
        &command_config,
        nodes.clone(),
        node_switch,
        &writer_readiness,
    )
    .await?;
    check_schema_phase.complete();
    let (node_failover, node_endpoint_monitor) = node_failover.unzip();

    let recover_state_phase = StartupPhase::RecoverState.start();
    resolve_wallet_serving_modifiers(&mut command_config);
    recover_state_phase.complete();
    let worker_cancel = termination.child_token();
    // The control listener outlives the worker drain so a parked writer can
    // still report its typed halt to readers until termination.
    let control_server_cancel = termination.child_token();
    record_explorer_views_admitted(false);
    let materialized_view_plane =
        materialized_view_plane_spec(&command_config, Arc::clone(&network_upgrade_activations))?;
    tracing::info!(
        target: "zinder::ingest",
        event = "explorer_views_config_resolved",
        coverage = command_config.coverage.as_kebab_case(),
        explorer_views = command_config.explorer_views,
        explorer_views_min_free_bytes = command_config.explorer_views_min_free_bytes,
        "resolved Explorer views configuration"
    );
    let volume_space_guard = materialized_view_plane.volume_space_guard.clone();
    let canonical_reorg_policy = materialized_view_plane.reorg_policy;
    // Without views no replay ever reports catching up, so historical work
    // waits only for the writer to follow the tip.
    let historical_work_gate = if command_config.explorer_views {
        HistoricalWorkGate::new(writer_readiness.clone())
    } else {
        HistoricalWorkGate::without_materialized_views(writer_readiness.clone())
    };
    // Created before the control plane answers, so a restart over a store
    // ingest found damaged reports that damage from its first writer status.
    let store_damage =
        CanonicalStoreDamageSignal::recorded_in(&command_config.runtime_config.storage_path);
    let mut worker_tasks = IngestWorkerTaskHandles {
        upstream_health_probe: spawn_upstream_health_probe_for(
            &command_config,
            &nodes,
            writer_readiness.clone(),
            worker_cancel.clone(),
        ),
        node_endpoint_monitor: None,
        memory_metrics: spawn_runtime_memory_metrics_task(
            DEFAULT_RUNTIME_MEMORY_METRICS_INTERVAL,
            worker_cancel.clone(),
        ),
        materialized_view_plane: tokio::spawn(run_materialized_view_plane(
            materialized_view_plane,
            readiness.clone(),
            historical_work_gate.clone(),
            worker_cancel.clone(),
        )),
        replay_budget_metrics: command_config.explorer_views.then(|| {
            spawn_materialized_view_replay_budget_metrics_task(
                MaterializedViewReplayConfig::DEFAULT,
                volume_space_guard,
                MATERIALIZED_VIEW_REPLAY_BUDGET_SAMPLE_INTERVAL,
                readiness.clone(),
                worker_cancel.clone(),
            )
        }),
        tree_state_densification: None,
        tree_state_verification: crate::spawn_tree_state_verification_task(
            tree_state_verification_context(
                &command_config,
                Arc::clone(&network_upgrade_activations),
                canonical_reorg_policy,
                historical_work_gate.clone(),
                store_damage.clone(),
            ),
            worker_cancel.clone(),
        ),
    };
    StartupPhase::Ready.start().complete();

    let mut writer_config =
        canonical_writer_config(&command_config, Arc::clone(&network_upgrade_activations));
    writer_config.follow.node_failover = node_failover;
    let mut canonical_control_tasks = spawn_canonical_control_tasks(
        &command_config,
        &nodes,
        (&writer_readiness, &store_damage),
        &control_server_cancel,
        &mut writer_config,
    );
    worker_tasks.tree_state_densification = canonical_control_tasks
        .densification_writer
        .take()
        .map(|writer| {
            crate::spawn_tree_state_densification_task(
                tree_state_densification_context(
                    &command_config,
                    Arc::clone(&network_upgrade_activations),
                    canonical_reorg_policy,
                    (writer, historical_work_gate),
                ),
                worker_cancel.clone(),
            )
        });
    log_canonical_writer_start(&command_config, &writer_config);
    let admission = Box::pin(supervise_canonical_writer(
        admit_canonical_store(
            &nodes,
            network_upgrade_activations,
            &writer_config,
            &writer_readiness,
            &worker_cancel,
        ),
        &worker_cancel,
        &mut canonical_control_tasks,
    ))
    .await;
    let writer_outcome = match admission {
        Ok(store) => {
            canonical_control_tasks.start_mempool_tasks(&worker_cancel);
            worker_tasks.node_endpoint_monitor = node_endpoint_monitor.and_then(|monitor| {
                store.network_upgrade_activations().map(|admitted| {
                    spawn_node_endpoint_monitor(
                        monitor,
                        Arc::new(admitted.clone()),
                        worker_cancel.clone(),
                    )
                })
            });
            let control_commands = canonical_control_tasks.commands.take();
            let writer = follow_admitted_canonical_store(
                store,
                &nodes,
                writer_config.follow,
                &writer_readiness,
                &worker_cancel,
                control_commands,
            );
            Box::pin(supervise_canonical_writer(
                writer,
                &worker_cancel,
                &mut canonical_control_tasks,
            ))
            .await
            .map(drop)
        }
        Err(crate::CanonicalWriterError::Cancelled) => Ok(()),
        Err(error) => Err(error),
    };
    let control_server = canonical_control_tasks
        .server
        .take()
        .filter(|_| !canonical_control_tasks.server_completed);
    coordinate_canonical_writer_lifecycle(
        writer_outcome,
        &termination,
        &writer_readiness,
        shutdown_ingest_worker_tasks(&worker_cancel, canonical_control_tasks, worker_tasks),
        async move {
            control_server_cancel.cancel();
            await_canonical_control_server_shutdown(control_server).await;
            shutdown_ops_endpoint(ops_handle).await
        },
    )
    .await
}

type CanonicalControlServer = JoinHandle<Result<(), tonic::transport::Error>>;

struct CanonicalControlTasks {
    server: Option<CanonicalControlServer>,
    commands: Option<mpsc::Receiver<CanonicalControlCommand>>,
    /// Command handle the tree-state densification pass commits through.
    densification_writer: Option<CanonicalControlHandle>,
    pending_mempool: Option<PendingMempoolTasks>,
    mempool_owner: Option<JoinHandle<()>>,
    mempool_retention: Option<JoinHandle<()>>,
    server_completed: bool,
}

/// Mempool owner and retention inputs held until the writer admits a READY
/// store.
///
/// During fresh construction the writer does not service its command queue,
/// so durable mempool replay and retention would only time out against it.
struct PendingMempoolTasks {
    source: Arc<dyn MempoolSource>,
    canonical: CanonicalControlHandle,
    owner: LiveMempoolOwner,
    ready_signal: MempoolReadySignal,
    retention: MempoolRetentionSettings,
}

impl CanonicalControlTasks {
    /// Starts the mempool owner and retention tasks under the writer's
    /// supervision.
    fn start_mempool_tasks(&mut self, cancel: &CancellationToken) {
        let Some(pending) = self.pending_mempool.take() else {
            return;
        };
        self.mempool_owner = Some(tokio::spawn(run_live_mempool_owner(
            pending.source,
            pending.canonical.clone(),
            pending.owner.clone(),
            pending.ready_signal,
            cancel.clone(),
        )));
        self.mempool_retention = Some(tokio::spawn(run_mempool_retention(
            pending.canonical,
            pending.owner,
            pending.retention,
            cancel.clone(),
        )));
    }
}

fn spawn_canonical_control_tasks(
    command_config: &IngestCommandConfig,
    nodes: &NodeSet<IngestNodeEndpoint>,
    (writer_readiness, store_damage): (&ComposedReadiness, &CanonicalStoreDamageSignal),
    server_cancel: &CancellationToken,
    writer_config: &mut CanonicalWriterConfig,
) -> CanonicalControlTasks {
    let densification_enabled = command_config.tree_state_densification.enabled;
    if let Some(listen_addr) = command_config.ingest_control_listen_addr {
        let (canonical_control_handle, canonical_control_commands) = canonical_control_channel();
        let densification_writer = densification_enabled.then(|| canonical_control_handle.clone());
        let mempool = command_config.runtime_config.mempool;
        let mempool_owner =
            LiveMempoolOwner::with_reconciliation_batch_target_raw_transaction_bytes(
                mempool.reconciliation_batch_target_raw_transaction_bytes,
            );
        let (mempool_ready_signal, mempool_ready_gate) = mempool_ready_channel();
        let mempool_ready_signal =
            mempool_ready_signal.following_node_endpoints(nodes.subscribe_switches());
        writer_config.follow.mempool_ready_gate = Some(mempool_ready_gate);
        let mempool_source = nodes.mempool_source(mempool.source_admission_limits);
        let mempool_retention = MempoolEventRetentionConfig::new(
            command_config.retention.mempool_mined_window(),
            command_config.retention.mempool_invalidated_window(),
        );
        let pending_mempool = PendingMempoolTasks {
            source: mempool_source,
            canonical: canonical_control_handle.clone(),
            owner: mempool_owner.clone(),
            ready_signal: mempool_ready_signal,
            retention: MempoolRetentionSettings {
                retention: mempool_retention,
                budget: command_config.retention.mempool_step_budget(),
                check_interval: command_config.retention.mempool_check_interval(),
            },
        };
        let canonical_adapter = CanonicalControlGrpcAdapter::new(
            canonical_control_handle.clone(),
            CanonicalCheckpointStagingRoot::new(
                command_config
                    .ingest_control_checkpoint_staging_root
                    .clone(),
            ),
            command_config.runtime_config.canonical_rocksdb_budget,
            store_damage.clone(),
        )
        .with_bearer_token(command_config.ingest_control_bearer_token.clone())
        .with_checkpoint_bearer_token(
            command_config
                .ingest_control_checkpoint_bearer_token
                .clone(),
        );
        let node_source: Arc<dyn NodeSource> = Arc::new(nodes.clone());
        let ingest_adapter = CanonicalIngestControlGrpcAdapter::new(
            command_config.runtime_config.node.network,
            canonical_control_handle,
            mempool_owner,
            node_source,
            writer_readiness.clone(),
        )
        .with_bearer_token(command_config.ingest_control_bearer_token.clone());
        let server_cancel = server_cancel.clone();
        let canonical_control_server = tokio::spawn(async move {
            zinder_runtime::trace_ingest_control(tonic::transport::Server::builder())
                .add_service(canonical_adapter.into_server())
                .add_service(ingest_adapter.into_server())
                .serve_with_shutdown(listen_addr, server_cancel.cancelled_owned())
                .await
        });
        CanonicalControlTasks {
            server: Some(canonical_control_server),
            commands: Some(canonical_control_commands),
            densification_writer,
            pending_mempool: Some(pending_mempool),
            mempool_owner: None,
            mempool_retention: None,
            server_completed: false,
        }
    } else {
        control_tasks_without_listener(densification_enabled)
    }
}

/// Control tasks for a writer no other process reaches.
///
/// The background tree-state densification pass commits through the writer's
/// command queue, which exists only with a control listener, so it does not
/// run here. Fresh construction still writes per-block checkpoints directly
/// when every-block construction is explicitly enabled.
fn control_tasks_without_listener(densification_enabled: bool) -> CanonicalControlTasks {
    if densification_enabled {
        tracing::info!(
            target: "zinder::ingest",
            event = "tree_state_densification_unavailable",
            "tree-state densification needs ingest_control.listen_addr, so it does not run"
        );
    }
    CanonicalControlTasks {
        server: None,
        commands: None,
        densification_writer: None,
        pending_mempool: None,
        mempool_owner: None,
        mempool_retention: None,
        server_completed: false,
    }
}

async fn supervise_canonical_writer<WriterOutput>(
    writer: impl std::future::Future<Output = Result<WriterOutput, crate::CanonicalWriterError>>,
    cancel: &CancellationToken,
    control_tasks: &mut CanonicalControlTasks,
) -> Result<WriterOutput, crate::CanonicalWriterError> {
    tokio::pin!(writer);
    if let Some(canonical_control_server) = control_tasks.server.as_mut() {
        tokio::select! {
            biased;
            () = cancel.cancelled() => writer.await,
            writer_outcome = &mut writer => writer_outcome,
            server_outcome = canonical_control_server => {
                control_tasks.server_completed = true;
                if cancel.is_cancelled() {
                    return writer.await;
                }
                cancel.cancel();
                let reason = match server_outcome {
                    Ok(Ok(())) => "canonical control server stopped unexpectedly".to_owned(),
                    Ok(Err(error)) => error.to_string(),
                    Err(error) => error.to_string(),
                };
                Err(crate::CanonicalWriterError::ControlServer { reason })
            }
            mempool_owner_outcome = await_mempool_owner_exit(&mut control_tasks.mempool_owner) => {
                let _completed_owner_task = control_tasks.mempool_owner.take();
                if cancel.is_cancelled() {
                    return writer.await;
                }
                cancel.cancel();
                let reason = match mempool_owner_outcome {
                    Ok(()) => "live mempool owner stopped unexpectedly".to_owned(),
                    Err(join_error) => join_error.to_string(),
                };
                Err(crate::CanonicalWriterError::MempoolOwner { reason })
            }
            mempool_retention_outcome = await_mempool_retention_exit(
                &mut control_tasks.mempool_retention,
            ) => {
                let _completed_retention_task = control_tasks.mempool_retention.take();
                if cancel.is_cancelled() {
                    return writer.await;
                }
                cancel.cancel();
                let reason = match mempool_retention_outcome {
                    Ok(()) => "mempool retention task stopped unexpectedly".to_owned(),
                    Err(join_error) => join_error.to_string(),
                };
                Err(crate::CanonicalWriterError::MempoolRetention { reason })
            }
        }
    } else {
        writer.await
    }
}

async fn await_mempool_owner_exit(
    mempool_owner: &mut Option<JoinHandle<()>>,
) -> Result<(), tokio::task::JoinError> {
    match mempool_owner {
        Some(mempool_owner) => mempool_owner.await,
        None => std::future::pending().await,
    }
}

async fn await_mempool_retention_exit(
    mempool_retention: &mut Option<JoinHandle<()>>,
) -> Result<(), tokio::task::JoinError> {
    match mempool_retention {
        Some(mempool_retention) => mempool_retention.await,
        None => std::future::pending().await,
    }
}

async fn coordinate_canonical_writer_lifecycle<DrainWorkers, ShutdownOps>(
    writer_outcome: Result<(), crate::CanonicalWriterError>,
    termination: &CancellationToken,
    readiness: &ComposedReadiness,
    drain_workers: DrainWorkers,
    shutdown_ops: ShutdownOps,
) -> Result<(), IngestConfigError>
where
    DrainWorkers: std::future::Future<Output = ()>,
    ShutdownOps: std::future::Future<Output = Result<(), OpsServerError>>,
{
    drain_workers.await;
    match writer_outcome {
        Err(crate::CanonicalWriterError::Follow(
            crate::CanonicalFollowError::ReorgWindowExceeded(evidence),
        )) => {
            readiness.park_admission(evidence.parked_readiness());
            tracing::warn!(
                target: "zinder::ingest",
                event = "canonical_writer_reorg_window_exceeded",
                local_tip_height = evidence.local_tip.height.value(),
                source_tip_height = evidence.source_tip.height.value(),
                settled_tip_height = evidence.settled_tip.height.value(),
                required_depth = evidence.required_depth,
                configured_window_blocks = evidence.configured_window_blocks,
                covered_depth_blocks = evidence.covered_depth_blocks,
                "canonical writer parked with readiness drained for operator review"
            );
            termination.cancelled().await;
            shutdown_ops.await?;
            Ok(())
        }
        outcome => {
            let ops_outcome = shutdown_ops.await;
            match outcome {
                Err(error) => {
                    if let Err(ops_error) = ops_outcome {
                        tracing::warn!(
                            target: "zinder::ingest",
                            event = "ops_endpoint_shutdown_failed",
                            error = %ops_error,
                            "operational endpoint shutdown also failed"
                        );
                    }
                    Err(IngestConfigError::from(error))
                }
                Ok(()) => ops_outcome.map_err(IngestConfigError::from),
            }
        }
    }
}

/// Composes the writer's readiness and drains it to `shutting_down` as soon as
/// `termination` is requested.
///
/// A configured `[node.health].addr` gates readiness from startup, so ingest
/// stays `starting` until the probe's first successful observation.
fn writer_readiness_for(
    readiness: Readiness,
    upstream_health: Option<&NodeHealthConfig>,
    termination: &CancellationToken,
) -> ComposedReadiness {
    let required_inputs: &[ReadinessInput] = if writer_probe_config(upstream_health).is_some() {
        &[ReadinessInput::NodeSource]
    } else {
        &[]
    };
    let writer_readiness = ComposedReadiness::new(readiness, required_inputs);
    tokio::spawn(drain_readiness_on_termination(
        termination.clone(),
        writer_readiness.clone(),
    ));
    writer_readiness
}

/// Lowers readiness to `shutting_down` as soon as termination is requested,
/// before the writer and its workers drain.
async fn drain_readiness_on_termination(
    termination: CancellationToken,
    readiness: ComposedReadiness,
) {
    termination.cancelled().await;
    readiness.publish_shutting_down();
}

/// Background tasks the ingest runtime drains before the ops endpoint closes.
struct IngestWorkerTaskHandles {
    memory_metrics: JoinHandle<()>,
    upstream_health_probe: Option<JoinHandle<()>>,
    node_endpoint_monitor: Option<JoinHandle<()>>,
    materialized_view_plane: JoinHandle<()>,
    replay_budget_metrics: Option<JoinHandle<()>>,
    tree_state_densification: Option<JoinHandle<()>>,
    tree_state_verification: JoinHandle<()>,
}

async fn shutdown_ingest_worker_tasks(
    cancel: &CancellationToken,
    mut control_tasks: CanonicalControlTasks,
    worker_tasks: IngestWorkerTaskHandles,
) {
    cancel.cancel();
    if let Some(mempool_owner_task) = control_tasks.mempool_owner.take() {
        await_worker_task("mempool_owner", mempool_owner_task).await;
    }
    if let Some(mempool_retention_task) = control_tasks.mempool_retention.take() {
        await_worker_task("mempool_retention", mempool_retention_task).await;
    }
    await_worker_task("runtime_memory_metrics", worker_tasks.memory_metrics).await;
    if let Some(upstream_health_probe) = worker_tasks.upstream_health_probe {
        await_worker_task("upstream_health_probe", upstream_health_probe).await;
    }
    if let Some(node_endpoint_monitor) = worker_tasks.node_endpoint_monitor {
        await_worker_task("node_endpoint_monitor", node_endpoint_monitor).await;
    }
    await_worker_task(
        "materialized_view_plane",
        worker_tasks.materialized_view_plane,
    )
    .await;
    if let Some(replay_budget_metrics) = worker_tasks.replay_budget_metrics {
        await_worker_task(
            "materialized_view_replay_budget_metrics",
            replay_budget_metrics,
        )
        .await;
    }
    if let Some(tree_state_densification) = worker_tasks.tree_state_densification {
        await_worker_task("tree_state_densification", tree_state_densification).await;
    }
    await_worker_task(
        "tree_state_verification",
        worker_tasks.tree_state_verification,
    )
    .await;
}

const TREE_STATE_DENSIFICATION_SECONDARY_PATH_SUFFIX: &str = ".tree-state-densification-secondary";
const TREE_STATE_VERIFICATION_SECONDARY_PATH_SUFFIX: &str = ".tree-state-verification-secondary";
/// Each tree-state pass reads a stride or row once, so its secondary needs
/// only a small block cache beside the writer's own. Open files stay at the
/// canonical budget, as for the other ingest secondaries.
const TREE_STATE_PASS_BLOCK_CACHE_BYTES: u64 = 64 * 1024 * 1024;

fn tree_state_pass_secondary_budget(canonical: RocksDbResourceBudget) -> RocksDbResourceBudget {
    let mut budget = canonical;
    budget.block_cache_bytes = canonical
        .block_cache_bytes
        .min(TREE_STATE_PASS_BLOCK_CACHE_BYTES);
    budget
}

/// Returns the canonical store path with `suffix` appended, the path of a
/// background pass's own secondary.
fn sibling_secondary_path(command_config: &IngestCommandConfig, suffix: &str) -> PathBuf {
    let mut secondary_path = OsString::from(command_config.runtime_config.storage_path.as_os_str());
    secondary_path.push(suffix);
    PathBuf::from(secondary_path)
}

fn tree_state_densification_context(
    command_config: &IngestCommandConfig,
    network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    reorg_policy: CanonicalReorgPolicy,
    (writer, gate): (CanonicalControlHandle, HistoricalWorkGate),
) -> TreeStateDensificationContext<CanonicalControlHandle> {
    let runtime_config = &command_config.runtime_config;
    TreeStateDensificationContext {
        canonical_primary_path: runtime_config.storage_path.clone(),
        secondary_path: sibling_secondary_path(
            command_config,
            TREE_STATE_DENSIFICATION_SECONDARY_PATH_SUFFIX,
        ),
        network_upgrade_activations,
        raw_blob_retention: runtime_config.raw_blob_policy.to_retention(),
        reorg_policy,
        resource_budget: tree_state_pass_secondary_budget(runtime_config.canonical_rocksdb_budget),
        writer,
        gate,
        config: command_config.tree_state_densification,
    }
}

fn tree_state_verification_context(
    command_config: &IngestCommandConfig,
    network_upgrade_activations: Arc<NetworkUpgradeActivations>,
    reorg_policy: CanonicalReorgPolicy,
    gate: HistoricalWorkGate,
    store_damage: CanonicalStoreDamageSignal,
) -> TreeStateVerificationContext {
    let runtime_config = &command_config.runtime_config;
    TreeStateVerificationContext {
        canonical_primary_path: runtime_config.storage_path.clone(),
        secondary_path: sibling_secondary_path(
            command_config,
            TREE_STATE_VERIFICATION_SECONDARY_PATH_SUFFIX,
        ),
        network_upgrade_activations,
        raw_blob_retention: runtime_config.raw_blob_policy.to_retention(),
        reorg_policy,
        resource_budget: tree_state_pass_secondary_budget(runtime_config.canonical_rocksdb_budget),
        gate,
        store_damage,
        config: command_config.tree_state_verification,
    }
}

async fn await_worker_task(worker: &'static str, handle: JoinHandle<()>) {
    if let Err(join_error) = handle.await {
        tracing::warn!(
            target: "zinder::ingest",
            event = "ingest_worker_join_failed",
            worker,
            error = %join_error,
            "ingest worker task did not shut down cleanly"
        );
    }
}

async fn shutdown_ops_endpoint(
    ops_handle: Option<OpsEndpointHandle>,
) -> Result<(), OpsServerError> {
    match ops_handle {
        Some(handle) => handle.shutdown().await,
        None => Ok(()),
    }
}

async fn await_canonical_control_server_shutdown(server: Option<CanonicalControlServer>) {
    let Some(server) = server else {
        return;
    };
    if let Err(join_error) = server.await {
        tracing::warn!(
            target: "zinder::ingest",
            event = "canonical_control_server_join_failed",
            error = %join_error,
            "canonical control server did not shut down cleanly"
        );
    }
}

/// Everything the in-process materialized-view plane needs to open its own
/// storage handles once the canonical writer has published a READY primary.
struct MaterializedViewPlaneSpec {
    explorer_views: bool,
    storage_path: PathBuf,
    secondary_path: PathBuf,
    canonical_rocksdb_budget: RocksDbResourceBudget,
    materialized_view_rocksdb_budget: RocksDbResourceBudget,
    activations: Arc<NetworkUpgradeActivations>,
    raw_blob_retention: zinder_store::RawBlobRetention,
    reorg_policy: CanonicalReorgPolicy,
    chain_event_retention_window: Option<Duration>,
    cursor_at_risk_warning: Duration,
    volume_space_guard: Option<Arc<VolumeSpaceGuard>>,
}

fn materialized_view_plane_spec(
    command_config: &IngestCommandConfig,
    activations: Arc<NetworkUpgradeActivations>,
) -> Result<MaterializedViewPlaneSpec, IngestConfigError> {
    let runtime_config = &command_config.runtime_config;
    Ok(MaterializedViewPlaneSpec {
        explorer_views: command_config.explorer_views,
        secondary_path: materialized_view_secondary_path(&runtime_config.storage_path),
        storage_path: runtime_config.storage_path.clone(),
        canonical_rocksdb_budget: runtime_config.canonical_rocksdb_budget,
        materialized_view_rocksdb_budget: runtime_config.materialized_view_rocksdb_budget,
        activations,
        raw_blob_retention: runtime_config.raw_blob_policy.to_retention(),
        reorg_policy: CanonicalReorgPolicy::new(runtime_config.reorg_window_blocks)
            .map_err(crate::CanonicalWriterError::from)?,
        chain_event_retention_window: command_config.retention.chain_event_window(),
        cursor_at_risk_warning: command_config.retention.cursor_at_risk_warning(),
        volume_space_guard: command_config
            .explorer_views
            .then(|| {
                VolumeSpaceGuard::new(
                    &runtime_config.storage_path,
                    command_config.explorer_views_min_free_bytes,
                )
            })
            .flatten()
            .map(Arc::new),
    })
}

fn materialized_view_secondary_path(storage_path: &std::path::Path) -> PathBuf {
    let mut secondary_path = OsString::from(storage_path.as_os_str());
    secondary_path.push(MATERIALIZED_VIEW_SECONDARY_PATH_SUFFIX);
    PathBuf::from(secondary_path)
}

/// Builds and follows the selected materialized views from canonical storage.
///
/// The canonical primary may not exist yet: a fresh deployment publishes it
/// only after the writer finishes construction. The view store nests inside the
/// canonical directory, so it is opened strictly after a successful secondary
/// open; creating it earlier would make the canonical path exist and route the
/// writer's fresh construction into a reopen it cannot satisfy.
async fn run_materialized_view_plane(
    spec: MaterializedViewPlaneSpec,
    readiness: Readiness,
    historical_work_gate: HistoricalWorkGate,
    cancel: CancellationToken,
) {
    if !spec.explorer_views {
        tracing::info!(
            target: "zinder::ingest",
            event = "explorer_views_disabled",
            explorer_views = false,
            "Explorer views are disabled by resolved configuration"
        );
        return;
    }
    let Some(canonical) = open_canonical_secondary_when_published(&spec, &cancel).await else {
        return;
    };
    let Some(materialized_view_store) = open_and_admit_materialized_view_store(&spec, &readiness)
    else {
        return;
    };
    record_explorer_views_admitted(true);
    tracing::info!(
        target: "zinder::ingest",
        event = "explorer_views_admitted",
        explorer_views = true,
        "Explorer views admitted after store open"
    );
    // Pruning frees space, so it starts before the free-space wait below.
    let undo_index_pruning =
        spawn_undo_index_pruning_task(materialized_view_store.clone(), cancel.clone());
    // Cursor seeding writes view rows before the tailer applies the guard.
    if let Some(guard) = &spec.volume_space_guard
        && !guard
            .wait_for_room(DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL, &cancel)
            .await
    {
        await_worker_task(UNDO_INDEX_PRUNING_WORKER, undo_index_pruning).await;
        return;
    }
    if let Err(error) = seed_backfill_owned_consumer_cursors(
        &canonical,
        &spec.activations,
        &materialized_view_store,
    ) {
        tracing::warn!(
            target: "zinder::ingest",
            event = "materialized_view_backfill_cursor_seed_failed",
            error = %error,
            "failed to seed backfill-owned consumer cursors; those consumers replay retained history instead"
        );
    }
    let canonical = Arc::new(RwLock::new(canonical));
    let tailer = spawn_materialized_view_tailer_task(
        MaterializedViewTailer {
            canonical: Arc::clone(&canonical),
            materialized_view_store: materialized_view_store.clone(),
            config: MaterializedViewReplayConfig::DEFAULT,
            activations: Arc::clone(&spec.activations),
            reorg_window_blocks: spec.reorg_policy.reorg_window_blocks(),
            chain_event_retention_window: spec.chain_event_retention_window,
            cursor_at_risk_warning: spec.cursor_at_risk_warning,
            prevout_caches: ReplayPrevoutCaches::default(),
            volume_space_guard: spec.volume_space_guard,
        },
        DEFAULT_MATERIALIZED_VIEW_TAILER_POLL_INTERVAL,
        historical_work_gate.clone(),
        cancel.clone(),
    );
    await_materialized_view_workers(
        MaterializedViewWorkerContext {
            explorer_views: spec.explorer_views,
            canonical,
            activations: spec.activations,
            materialized_view_store,
            undo_index_pruning,
        },
        tailer,
        historical_work_gate,
        cancel,
    )
    .await;
}

fn open_and_admit_materialized_view_store(
    spec: &MaterializedViewPlaneSpec,
    readiness: &Readiness,
) -> Option<MaterializedViewStore> {
    let materialized_view_store = match open_primary_materialized_view_store(
        &spec.storage_path,
        spec.materialized_view_rocksdb_budget,
        spec.reorg_policy,
    ) {
        Ok(materialized_view_store) => materialized_view_store,
        Err(error) => {
            tracing::error!(
                target: "zinder::ingest",
                event = "materialized_view_store_open_failed",
                error = %error,
                explorer_views = spec.explorer_views,
                "failed to open the materialized-view store; selected views stay unavailable"
            );
            return None;
        }
    };
    readiness.set_materialized_view_identities(
        materialized_view_store
            .consumer_identities()
            .map(|identity| identity.as_str().to_owned())
            .collect(),
    );
    Some(materialized_view_store)
}

struct MaterializedViewWorkerContext {
    explorer_views: bool,
    canonical: Arc<RwLock<RocksDbCanonicalSecondary>>,
    activations: Arc<NetworkUpgradeActivations>,
    materialized_view_store: MaterializedViewStore,
    undo_index_pruning: JoinHandle<()>,
}

const UNDO_INDEX_PRUNING_WORKER: &str = "materialized_view_undo_index_pruning";

async fn await_materialized_view_workers(
    context: MaterializedViewWorkerContext,
    tailer: JoinHandle<()>,
    historical_work_gate: HistoricalWorkGate,
    cancel: CancellationToken,
) {
    let MaterializedViewWorkerContext {
        explorer_views,
        canonical,
        activations,
        materialized_view_store,
        undo_index_pruning,
    } = context;
    let (conventional_fee_distribution_backfill, transaction_component_backfill) =
        if explorer_views_start_backfills(explorer_views) {
            (
                Some(spawn_conventional_fee_distribution_backfill_task(
                    ConventionalFeeDistributionBackfillConfig::DEFAULT,
                    ConventionalFeeDistributionBackfillContext::new(
                        Arc::clone(&canonical),
                        Arc::clone(&activations),
                        materialized_view_store.clone(),
                    ),
                    historical_work_gate.clone(),
                    cancel.clone(),
                )),
                Some(spawn_transaction_component_backfill_task(
                    TransactionComponentBackfillConfig::DEFAULT,
                    TransactionComponentBackfillContext::new(
                        canonical,
                        activations,
                        materialized_view_store,
                    ),
                    historical_work_gate,
                    cancel,
                )),
            )
        } else {
            (None, None)
        };
    await_worker_task("materialized_view_tailer", tailer).await;
    await_worker_task(UNDO_INDEX_PRUNING_WORKER, undo_index_pruning).await;
    if let Some(conventional_fee_distribution_backfill) = conventional_fee_distribution_backfill {
        await_worker_task(
            "conventional_fee_distribution_backfill",
            conventional_fee_distribution_backfill,
        )
        .await;
    }
    if let Some(transaction_component_backfill) = transaction_component_backfill {
        await_worker_task(
            "transaction_component_backfill",
            transaction_component_backfill,
        )
        .await;
    }
}

const fn explorer_views_start_backfills(explorer_views: bool) -> bool {
    explorer_views
}

fn record_explorer_views_admitted(admitted: bool) {
    metrics::gauge!("zinder_explorer_views_admitted").set(if admitted { 1.0 } else { 0.0 });
}

/// Retries the canonical secondary open until the writer publishes a READY
/// primary or the runtime is cancelled.
async fn open_canonical_secondary_when_published(
    spec: &MaterializedViewPlaneSpec,
    cancel: &CancellationToken,
) -> Option<RocksDbCanonicalSecondary> {
    let mut waiting_logged = false;
    loop {
        match RocksDbCanonicalSecondary::open_ready(
            &spec.storage_path,
            &spec.secondary_path,
            &spec.activations,
            zinder_store::CanonicalStoreRequirements::for_blob_retention(spec.raw_blob_retention),
            spec.reorg_policy,
            spec.canonical_rocksdb_budget,
        ) {
            Ok(canonical) => {
                tracing::info!(
                    target: "zinder::ingest",
                    event = "materialized_view_canonical_secondary_opened",
                    storage_path = %spec.storage_path.display(),
                    secondary_path = %spec.secondary_path.display(),
                    "materialized-view plane opened its canonical secondary"
                );
                return Some(canonical);
            }
            Err(error) if !waiting_logged => {
                waiting_logged = true;
                tracing::info!(
                    target: "zinder::ingest",
                    event = "materialized_view_canonical_secondary_unavailable",
                    error = %error,
                    retry_interval_seconds = CANONICAL_SECONDARY_OPEN_RETRY_INTERVAL.as_secs(),
                    "waiting for the canonical writer to publish a ready store before building materialized views"
                );
            }
            Err(_) => {}
        }
        tokio::select! {
            () = cancel.cancelled() => return None,
            () = tokio::time::sleep(CANONICAL_SECONDARY_OPEN_RETRY_INTERVAL) => {}
        }
    }
}

fn canonical_writer_config(
    command_config: &IngestCommandConfig,
    network_upgrade_activations: Arc<NetworkUpgradeActivations>,
) -> CanonicalWriterConfig {
    CanonicalWriterConfig {
        storage_path: command_config.runtime_config.storage_path.clone(),
        resource_budget: command_config.runtime_config.canonical_rocksdb_budget,
        construction: CanonicalConstructionConfig {
            request_timeout: command_config.runtime_config.longest_node_request_timeout(),
            pipeline_limits: command_config.runtime_config.construction.pipeline_limits,
            network_upgrade_activations,
        },
        checkpoint_height: command_config
            .runtime_config
            .run_overrides
            .checkpoint_height,
        raw_blob_retention: command_config.runtime_config.raw_blob_policy.to_retention(),
        reorg_window_blocks: command_config.runtime_config.reorg_window_blocks,
        tree_state_checkpoint_selection: command_config
            .tree_state_densification
            .construction_selection(),
        follow: CanonicalFollowConfig {
            request_timeout: command_config.runtime_config.longest_node_request_timeout(),
            poll_interval: command_config.runtime_config.follow.poll_interval,
            lag_threshold_blocks: command_config.runtime_config.follow.lag_threshold_blocks,
            max_replacement_bytes: command_config.runtime_config.follow.max_replacement_bytes,
            target_height: command_config.runtime_config.run_overrides.target_height,
            event_retention_window: command_config.retention.chain_event_window(),
            event_retention_check_interval: command_config.retention.chain_event_check_interval(),
            mempool_ready_gate: None,
            node_failover: None,
            retained_history_check_interval: Some(
                command_config.runtime_config.node.health.as_ref().map_or(
                    Duration::from_millis(zinder_source::DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS),
                    |health| health.poll_interval,
                ),
            ),
        },
    }
}

fn log_canonical_writer_start(
    command_config: &IngestCommandConfig,
    writer_config: &CanonicalWriterConfig,
) {
    let active_node_position = writer_config
        .follow
        .node_failover
        .as_ref()
        .map_or(0, crate::NodeFailover::active_position);
    tracing::info!(
        target: "zinder::ingest",
        event = "canonical_writer_started",
        network = encode_zinder_native_chain_name(command_config.runtime_config.node.network),
        storage_path = %writer_config.storage_path.display(),
        json_rpc_addr = %zinder_source::redact_endpoint_url(
            &node_target_at(command_config, active_node_position).json_rpc_addr
        ),
        node_endpoints = command_config
            .runtime_config
            .node_fallbacks
            .len()
            .saturating_add(1),
        active_node_position,
        schema_version = zinder_store::CANONICAL_STORE_SCHEMA_VERSION,
        raw_blob_retention = %writer_config.raw_blob_retention,
        reorg_window_blocks = writer_config.reorg_window_blocks,
        tree_state_checkpoint_selection = ?writer_config.tree_state_checkpoint_selection,
        checkpoint_height = ?writer_config.checkpoint_height.map(BlockHeight::value),
        target_height = ?writer_config.follow.target_height.map(BlockHeight::value),
        historical_prevout_reads = 0_u64,
        cross_block_wallet_reads = 0_u64,
        "canonical writer started"
    );
}

fn resolve_wallet_serving_modifiers(command_config: &mut IngestCommandConfig) {
    if !matches!(command_config.coverage, IngestCoverage::WalletServing) {
        return;
    }

    let checkpoint_height = BlockHeight::new(0);
    command_config.runtime_config.run_overrides = CanonicalRunOverrides {
        target_height: command_config.runtime_config.run_overrides.target_height,
        checkpoint_height: Some(checkpoint_height),
    };
    tracing::info!(
        target: "zinder::ingest",
        event = "wallet_serving_modifiers_resolved",
        from_height = 1_u32,
        checkpoint_height = checkpoint_height.value(),
        "resolved complete wallet-serving history"
    );
}

async fn ensure_node_capabilities(
    source: &impl NodeSource,
    retained_history: crate::RetainedHistoryRequirement,
    readiness: &ComposedReadiness,
) -> Result<NodeCapabilities, IngestConfigError> {
    let probed_capabilities = match source.probe_capabilities().await {
        Ok(capabilities) => capabilities,
        Err(probe_error) => {
            let detail = zinder_runtime::NodeUnavailableDetail::first_iteration(
                probe_error.upstream_classification().label(),
                probe_error.to_string(),
            );
            readiness.publish_admission(ReadinessState::node_unavailable_with_detail(detail, None));
            tracing::warn!(
                target: "zinder::ingest",
                event = "node_capability_probe_failed",
                error = %probe_error,
                "node capability probe failed"
            );
            return Err(IngestError::from(probe_error).into());
        }
    };

    let advertised: Vec<&'static str> = probed_capabilities
        .iter()
        .map(zinder_source::NodeCapability::name)
        .collect();
    if probed_capabilities.supports(NodeCapability::OpenRpcDiscovery) {
        tracing::info!(
            target: "zinder::ingest",
            event = "node_capabilities_probed",
            advertised = ?advertised,
            "node advertised capabilities discovered via rpc.discover"
        );
    } else {
        tracing::warn!(
            target: "zinder::ingest",
            event = "node_capability_probe_fallback",
            advertised = ?advertised,
            "node capability probe used baseline capabilities because rpc.discover was unavailable"
        );
    }

    if let Err(error) = require_ingest_node_capabilities(probed_capabilities) {
        if matches!(
            &error,
            zinder_source::SourceError::NodeCapabilityMissing {
                capability: NodeCapability::HistoricalBlockBodies,
            }
        ) && admits_pruned_following(source, retained_history, readiness).await?
        {
            return Ok(probed_capabilities);
        }
        if let zinder_source::SourceError::NodeCapabilityMissing { capability } = &error {
            readiness.publish_admission(ReadinessState::node_capability_missing(capability.name()));
            tracing::error!(
                target: "zinder::ingest",
                event = "node_capability_missing",
                capability = capability.name(),
                "upstream node is missing a capability required by ingestion: {}{}",
                capability.name(),
                missing_capability_remediation(*capability),
            );
        }
        return Err(IngestError::from(error).into());
    }

    Ok(probed_capabilities)
}

/// Returns whether a node whose discovery withheld historical block bodies
/// can still follow the READY store under `retained_history`.
///
/// A pruned node short of the store's recovery floor is refused here with
/// its own readiness. Any other verdict returns `false`, so the caller
/// reports the missing capability as before.
async fn admits_pruned_following(
    source: &impl NodeSource,
    retained_history: crate::RetainedHistoryRequirement,
    readiness: &ComposedReadiness,
) -> Result<bool, IngestConfigError> {
    match crate::check_single_endpoint_retained_history(source, retained_history).await {
        Ok(()) => {
            tracing::info!(
                target: "zinder::ingest",
                event = "pruned_node_admitted_for_following",
                "pruned node admitted: its retained block bodies reach the READY store's recovery floor"
            );
            Ok(true)
        }
        Err(refusal)
            if matches!(
                refusal.primary(),
                Some(EndpointAdmission::Excluded(
                    crate::EndpointExclusion::RetainedHistory(_)
                ))
            ) =>
        {
            publish_endpoint_refusal(&refusal, readiness);
            Err(refusal.into())
        }
        Err(_) => Ok(false),
    }
}

/// Operator guidance appended to the missing-capability log line.
fn missing_capability_remediation(capability: NodeCapability) -> &'static str {
    if capability == NodeCapability::HistoricalBlockBodies {
        ". The node reports pruned storage or did not report its storage mode. \
         Constructing a store needs an archive node; a pruned node can follow only an \
         existing READY store whose recovery floor its retained block bodies reach."
    } else {
        ""
    }
}

fn require_ingest_node_capabilities(
    capabilities: NodeCapabilities,
) -> Result<(), zinder_source::SourceError> {
    missing_required_capability(capabilities).map_or(Ok(()), |capability| {
        Err(zinder_source::SourceError::NodeCapabilityMissing { capability })
    })
}

/// Builds the ordered node list, `[node]` then `[node_fallbacks.N]`, and
/// fails startup when an endpoint's indexer settings are unusable.
fn connect_node_set(
    runtime_config: &crate::IngestRuntimeConfig,
) -> Result<
    (
        NodeSet<IngestNodeEndpoint>,
        NodeSetSwitch<IngestNodeEndpoint>,
    ),
    IngestConfigError,
> {
    validate_indexer_endpoint(runtime_config.node_source, "node", &runtime_config.node)?;
    let primary =
        ingest_node_endpoint_for_target(runtime_config.node_source, &runtime_config.node)?;
    let mut fallbacks = Vec::with_capacity(runtime_config.node_fallbacks.len());
    for (index, fallback) in runtime_config.node_fallbacks.iter().enumerate() {
        let section = format!("node_fallbacks.{}", index + 1);
        validate_indexer_endpoint(runtime_config.node_source, &section, fallback)?;
        fallbacks.push(ingest_node_endpoint_for_target(
            runtime_config.node_source,
            fallback,
        )?);
    }
    Ok(NodeSet::new(primary, fallbacks))
}

/// Endpoint failover handles, present only with `[node_fallbacks.N]`.
type AdmittedNodeFailover = Option<(NodeFailover, NodeEndpointMonitor<IngestNodeEndpoint>)>;

/// Admits the endpoint ingest reads from first and returns the activation
/// table the writer opens the store with.
///
/// Every endpoint's genesis block is checked, so a node serving another
/// chain never starts ingest. Without `[node_fallbacks.N]`, `[node]` keeps
/// its own capability and activation reads. With them, every endpoint is checked
/// and the first admitted endpoint in position order becomes active; the
/// returned failover switches between them while ingest follows the chain.
/// The table is then the one admission compared with the store, never a
/// later read.
async fn admit_node_endpoints(
    command_config: &IngestCommandConfig,
    nodes: NodeSet<IngestNodeEndpoint>,
    node_switch: NodeSetSwitch<IngestNodeEndpoint>,
    readiness: &ComposedReadiness,
) -> Result<(Arc<NetworkUpgradeActivations>, AdmittedNodeFailover), IngestConfigError> {
    let node = &command_config.runtime_config.node;
    let configured_reorg_policy =
        zinder_store::CanonicalReorgPolicy::new(command_config.runtime_config.reorg_window_blocks)
            .map_err(crate::CanonicalWriterError::from)?;
    let storage_path = &command_config.runtime_config.storage_path;
    let store = crate::read_ready_store_summary(storage_path)?
        .map(|store| store.opened_with_reorg_policy(storage_path, configured_reorg_policy))
        .transpose()
        .map_err(crate::CanonicalWriterError::from)?;
    if !nodes.has_fallbacks() {
        ensure_node_capabilities(
            &nodes,
            crate::RetainedHistoryRequirement::for_store(store.as_ref()),
            readiness,
        )
        .await?;
        let activations = nodes
            .fetch_network_upgrade_activations()
            .await
            .map_err(IngestError::from)?;
        if let Err(refusal) = check_single_endpoint_genesis(&nodes, node.network).await {
            publish_endpoint_refusal(&refusal, readiness);
            return Err(refusal.into());
        }
        zinder_source::record_network_upgrade_activations_discovered(&activations, "zinder-ingest");
        return Ok((Arc::new(activations), None));
    }
    let admissions = match NodeEndpointAdmissions::admit(&nodes, node.network, store.as_ref()).await
    {
        Ok(admissions) => admissions,
        Err(refusal) => {
            publish_endpoint_refusal(&refusal, readiness);
            return Err(refusal.into());
        }
    };
    log_endpoint_admissions(&admissions);
    let activations = admissions.active_activations();
    zinder_source::record_network_upgrade_activations_discovered(&activations, "zinder-ingest");
    let policy = NodeFailoverPolicy {
        standby_evaluation_interval: node.health.as_ref().map_or_else(
            || NodeFailoverPolicy::default().standby_evaluation_interval,
            |health| health.poll_interval,
        ),
        ..NodeFailoverPolicy::default()
    };
    let failover_readiness = FailoverReadiness {
        readiness: readiness.clone(),
        gates_node_source_input: writer_probe_config(node.health.as_ref()).is_some(),
    };
    Ok((
        activations,
        Some(NodeFailover::new(
            nodes,
            node_switch,
            &admissions,
            policy,
            failover_readiness,
        )),
    ))
}

/// Publishes the readiness a single-endpoint startup would publish for the
/// `[node]` verdict when no endpoint was admitted.
fn publish_endpoint_refusal(refusal: &NoNodeEndpointAdmitted, readiness: &ComposedReadiness) {
    let state = match refusal.primary() {
        Some(EndpointAdmission::Unreachable(error)) => {
            ReadinessState::node_unavailable_with_detail(
                zinder_runtime::NodeUnavailableDetail::first_iteration(
                    error.upstream_classification().label(),
                    error.to_string(),
                ),
                None,
            )
        }
        Some(EndpointAdmission::Excluded(crate::EndpointExclusion::CapabilityMissing(
            capability,
        ))) => ReadinessState::node_capability_missing(capability.name()),
        Some(EndpointAdmission::Excluded(crate::EndpointExclusion::Pruned)) => {
            ReadinessState::node_capability_missing(NodeCapability::HistoricalBlockBodies.name())
        }
        Some(EndpointAdmission::Excluded(crate::EndpointExclusion::RetainedHistory(shortfall))) => {
            shortfall.readiness_state()
        }
        Some(EndpointAdmission::Excluded(exclusion)) => {
            ReadinessState::node_unavailable_with_detail(
                zinder_runtime::NodeUnavailableDetail::first_iteration(
                    zinder_source::SourceFailureClass::Configuration.label(),
                    exclusion.to_string(),
                ),
                None,
            )
        }
        Some(EndpointAdmission::Admitted(_) | _) | None => return,
    };
    readiness.publish_admission(state);
    tracing::error!(
        target: "zinder::ingest",
        event = "node_endpoints_unavailable",
        error = %refusal,
        "no configured node endpoint was admitted"
    );
}

fn log_endpoint_admissions(admissions: &NodeEndpointAdmissions) {
    for (position, verdict) in admissions.verdicts() {
        match verdict {
            EndpointAdmission::Admitted(_) => tracing::info!(
                target: "zinder::ingest",
                event = "node_endpoint_admitted",
                position,
                active = position == admissions.active_position(),
                "node endpoint passed its startup checks"
            ),
            EndpointAdmission::Unreachable(error) => tracing::warn!(
                target: "zinder::ingest",
                event = "node_endpoint_unreachable",
                position,
                %error,
                "node endpoint did not answer its startup checks; it is evaluated again while ingest runs"
            ),
            EndpointAdmission::Excluded(exclusion) => tracing::warn!(
                target: "zinder::ingest",
                event = "node_endpoint_excluded",
                position,
                reason = exclusion.label(),
                detail = %exclusion,
                "node endpoint is excluded until ingest restarts"
            ),
            EndpointAdmission::Ineligible(reason) => tracing::warn!(
                target: "zinder::ingest",
                event = "node_endpoint_skipped",
                position,
                reason = reason.label(),
                "node endpoint cannot start ingest on the store now; it is evaluated again while ingest runs"
            ),
            EndpointAdmission::Deferred => tracing::info!(
                target: "zinder::ingest",
                event = "node_endpoint_deferred",
                position,
                "node endpoint was still being checked when a lower position was admitted; the standby monitor checks it"
            ),
        }
    }
}

#[derive(Clone)]
enum IngestNodeEndpoint {
    ZebraJsonRpc(ZebraJsonRpcSource),
    ZebraIndexerGrpc(ZebraIndexerBlockSource),
}

impl MempoolSourceFactory for IngestNodeEndpoint {
    fn mempool_source(
        &self,
        admission_limits: MempoolSourceAdmissionLimits,
    ) -> Arc<dyn MempoolSource> {
        match self {
            Self::ZebraJsonRpc(source) => source.mempool_source(admission_limits),
            Self::ZebraIndexerGrpc(source) => source.mempool_source(admission_limits),
        }
    }
}

#[async_trait::async_trait]
impl NodeSource for IngestNodeEndpoint {
    fn capabilities(&self) -> NodeCapabilities {
        match self {
            Self::ZebraJsonRpc(source) => source.capabilities(),
            Self::ZebraIndexerGrpc(source) => source.capabilities(),
        }
    }

    async fn probe_capabilities(&self) -> Result<NodeCapabilities, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => source.probe_capabilities().await,
            Self::ZebraIndexerGrpc(source) => source.probe_capabilities().await,
        }
    }

    async fn fetch_network_upgrade_activations(
        &self,
    ) -> Result<NetworkUpgradeActivations, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => source.fetch_network_upgrade_activations().await,
            Self::ZebraIndexerGrpc(source) => source.fetch_network_upgrade_activations().await,
        }
    }

    async fn fetch_storage_mode(&self) -> Result<NodeStorageMode, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => source.fetch_storage_mode().await,
            Self::ZebraIndexerGrpc(source) => source.fetch_storage_mode().await,
        }
    }

    async fn fetch_block_at(&self, height: BlockHeight) -> Result<SourceBlock, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => source.fetch_block_at(height).await,
            Self::ZebraIndexerGrpc(source) => source.fetch_block_at(height).await,
        }
    }

    async fn fetch_chain_segment(
        &self,
        limits: SourceChainSegmentLimits,
    ) -> Result<SourceChainSegment, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => source.fetch_chain_segment(limits).await,
            Self::ZebraIndexerGrpc(source) => source.fetch_chain_segment(limits).await,
        }
    }

    async fn fetch_chain_checkpoint(
        &self,
        height: BlockHeight,
        activations: &NetworkUpgradeActivations,
    ) -> Result<zinder_core::CommitmentTreeCheckpoint, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => source.fetch_chain_checkpoint(height, activations).await,
            Self::ZebraIndexerGrpc(source) => {
                source.fetch_chain_checkpoint(height, activations).await
            }
        }
    }

    async fn fetch_chain_checkpoint_for_block(
        &self,
        block_id: zinder_core::BlockId,
        activations: &NetworkUpgradeActivations,
    ) -> Result<zinder_core::CommitmentTreeCheckpoint, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => {
                source
                    .fetch_chain_checkpoint_for_block(block_id, activations)
                    .await
            }
            Self::ZebraIndexerGrpc(source) => {
                source
                    .fetch_chain_checkpoint_for_block(block_id, activations)
                    .await
            }
        }
    }

    async fn tip_id(&self) -> Result<zinder_core::BlockId, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => source.tip_id().await,
            Self::ZebraIndexerGrpc(source) => source.tip_id().await,
        }
    }

    async fn probe_tip_id(&self) -> Result<zinder_core::BlockId, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => source.probe_tip_id().await,
            Self::ZebraIndexerGrpc(source) => source.probe_tip_id().await,
        }
    }

    async fn fetch_subtree_roots(
        &self,
        protocol: zinder_core::ShieldedProtocol,
        start_index: zinder_core::SubtreeRootIndex,
        max_entries: std::num::NonZeroU32,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => {
                source
                    .fetch_subtree_roots(protocol, start_index, max_entries)
                    .await
            }
            Self::ZebraIndexerGrpc(source) => {
                source
                    .fetch_subtree_roots(protocol, start_index, max_entries)
                    .await
            }
        }
    }

    async fn fetch_subtree_root_range(
        &self,
        range: zinder_core::SubtreeRootRange,
    ) -> Result<SourceSubtreeRoots, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => source.fetch_subtree_root_range(range).await,
            Self::ZebraIndexerGrpc(source) => source.fetch_subtree_root_range(range).await,
        }
    }

    async fn fetch_chain_value_pools_at_tip(
        &self,
    ) -> Result<zinder_core::ChainValuePools, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => source.fetch_chain_value_pools_at_tip().await,
            Self::ZebraIndexerGrpc(source) => source.fetch_chain_value_pools_at_tip().await,
        }
    }

    async fn fetch_block_value_pool_balances(
        &self,
        block_id: zinder_core::BlockId,
    ) -> Result<zinder_core::BlockValuePoolBalances, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => source.fetch_block_value_pool_balances(block_id).await,
            Self::ZebraIndexerGrpc(source) => {
                source.fetch_block_value_pool_balances(block_id).await
            }
        }
    }

    async fn poll_upstream_health(&self) -> Result<UpstreamHealthSnapshot, SourceError> {
        match self {
            Self::ZebraJsonRpc(source) => source.poll_upstream_health().await,
            Self::ZebraIndexerGrpc(source) => source.poll_upstream_health().await,
        }
    }
}

fn ingest_node_endpoint_for_target(
    node_source: NodeSourceKind,
    target: &NodeTarget,
) -> Result<IngestNodeEndpoint, IngestConfigError> {
    match node_source {
        NodeSourceKind::ZebraJsonRpc => ZebraJsonRpcSource::from_node_target(target)
            .map(IngestNodeEndpoint::ZebraJsonRpc)
            .map_err(IngestError::from)
            .map_err(IngestConfigError::from),
        NodeSourceKind::ZebraIndexerGrpc => ZebraIndexerBlockSource::from_node_target_lazy(target)
            .map(IngestNodeEndpoint::ZebraIndexerGrpc)
            .map_err(IngestError::from)
            .map_err(IngestConfigError::from),
    }
}

/// Fails startup when the configured indexer endpoint or its TLS files are
/// unusable, or when `zebra-indexer-grpc` is selected without `indexer_grpc_addr`.
fn validate_indexer_endpoint(
    node_source: NodeSourceKind,
    section: &str,
    node_target: &NodeTarget,
) -> Result<(), IngestConfigError> {
    if let Some(indexer_target) = ZebraIndexerSourceTarget::from_node_target(node_target) {
        return validate_zebra_indexer_endpoint(&indexer_target).map_err(|error| {
            IngestConfigError::from(ConfigError::invalid(format!(
                "{section}.indexer_grpc_addr or {section}.indexer_tls: {error}"
            )))
        });
    }
    match node_source {
        NodeSourceKind::ZebraJsonRpc => Ok(()),
        NodeSourceKind::ZebraIndexerGrpc => Err(IngestConfigError::from(ConfigError::invalid(
            format!("ingest.source = \"zebra-indexer-grpc\" requires {section}.indexer_grpc_addr"),
        ))),
    }
}

/// The configured target at `position` of the ordered node list: `[node]`
/// at 0, then each `[node_fallbacks.N]`.
fn node_target_at(command_config: &IngestCommandConfig, position: usize) -> &NodeTarget {
    position
        .checked_sub(1)
        .and_then(|fallback| command_config.runtime_config.node_fallbacks.get(fallback))
        .unwrap_or(&command_config.runtime_config.node)
}

fn writer_probe_config(health: Option<&NodeHealthConfig>) -> Option<&NodeHealthConfig> {
    health.filter(|health| health.addr.is_some())
}

fn spawn_upstream_health_probe_for(
    command_config: &IngestCommandConfig,
    nodes: &NodeSet<IngestNodeEndpoint>,
    readiness: ComposedReadiness,
    cancel: CancellationToken,
) -> Option<JoinHandle<()>> {
    let health_config = writer_probe_config(command_config.runtime_config.node.health.as_ref())?;
    // The probe polls whichever endpoint is active, through that endpoint's
    // own health address or its JSON-RPC sync progress when it has none.
    let active_node_position = nodes.active_position();
    let active_health_addr = node_target_at(command_config, active_node_position)
        .health
        .as_ref()
        .and_then(|health| health.addr.as_deref())
        .map(zinder_source::redact_endpoint_url);
    tracing::info!(
        target: "zinder::ingest",
        event = "upstream_health_probe_started",
        active_node_position,
        addr = active_health_addr
            .as_deref()
            .unwrap_or("json_rpc_verification_progress"),
        follows_active_endpoint = nodes.has_fallbacks(),
        poll_interval_ms = u64::try_from(health_config.poll_interval.as_millis())
            .unwrap_or(u64::MAX),
        "upstream health probe started"
    );
    Some(spawn_upstream_health_probe_task(
        Arc::new(nodes.clone()),
        readiness,
        health_config.poll_interval,
        nodes.has_fallbacks().then(|| nodes.subscribe_switches()),
        cancel,
    ))
}

#[allow(
    clippy::print_stdout,
    reason = "--print-config is a structured TOML data dump, not a log event"
)]
fn run_print_config(cli: &Cli) -> ExitCode {
    let overrides = ingest_overrides_with_ops(cli, cli.ops_listen_addr);
    let render_outcome = print_ingest_config(cli.config_path.clone(), overrides);

    match render_outcome {
        Ok(rendered_toml) => {
            println!("{rendered_toml}");
            ExitCode::SUCCESS
        }
        Err(error) => emit_runtime_error(&error),
    }
}

async fn run_runtime(cli: Cli) -> ExitCode {
    let ops_listen_addr_override = cli.ops_listen_addr;
    let overrides = ingest_overrides_with_ops(&cli, ops_listen_addr_override);
    let config_path = cli.config_path.clone();
    let runtime_outcome = match cli.command {
        Some(Command::Probe) => run_probe(config_path, overrides).await,
        Some(Command::Healthcheck(healthcheck)) => {
            return run_healthcheck("zinder-ingest", &healthcheck, config_path.as_deref());
        }
        Some(Command::Snapshot(command)) => {
            return match Box::pin(edge_snapshot::run(command, config_path, overrides)).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    tracing::error!(%error, "edge snapshot command failed");
                    ExitCode::FAILURE
                }
            };
        }
        None => Box::pin(run_ingest(config_path, overrides)).await,
    };

    match runtime_outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => emit_runtime_error(&error),
    }
}

#[allow(
    clippy::print_stderr,
    reason = "the container runtime records the healthcheck's stderr as its failure reason"
)]
fn run_healthcheck(
    binary_name: &str,
    healthcheck: &OpsHealthcheckArgs,
    config_path: Option<&Path>,
) -> ExitCode {
    match healthcheck.run(config_path, default_ops_listen_addr(RuntimeService::Ingest)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{binary_name}: healthcheck failed: {error}");
            ExitCode::FAILURE
        }
    }
}

#[allow(
    clippy::print_stderr,
    reason = "no tracing subscriber is installed, so stderr is the only channel left"
)]
fn emit_tracing_subscriber_error(binary_name: &str, error: &TracingSubscriberError) -> ExitCode {
    eprintln!("{binary_name}: {error}");
    ExitCode::FAILURE
}

fn print_clap_error(error: &clap::Error) -> ExitCode {
    let exit_code = if error.exit_code() == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(u8::try_from(error.exit_code()).unwrap_or(2))
    };
    let _ = error.print();
    exit_code
}

fn emit_runtime_error(error: &IngestConfigError) -> ExitCode {
    tracing::error!(
        target: "zinder::ingest",
        event = "ingest_run_failed",
        error = %error,
        "ingest run failed"
    );
    ExitCode::FAILURE
}

fn ingest_overrides_with_ops(
    cli: &Cli,
    ops_listen_addr_override: Option<SocketAddr>,
) -> IngestConfigOverrides {
    IngestConfigOverrides {
        network: cli.network.clone(),
        node_source: cli.node_source.clone(),
        json_rpc_addr: cli.json_rpc_addr.clone(),
        node_auth_method: cli.node_auth_method.clone(),
        node_auth_username: cli.node_auth_username.clone(),
        node_auth_path: cli.node_auth_path.clone(),
        storage_path: cli.storage_path.clone(),
        request_timeout_secs: cli.request_timeout_secs,
        max_response_bytes: cli.max_response_bytes,
        reorg_window_blocks: cli.reorg_window_blocks,
        catchup_threshold_blocks: cli.catchup_threshold_blocks,
        source_segment_max_blocks: cli.source_segment_max_blocks,
        source_segment_target_response_bytes: cli.source_segment_target_response_bytes,
        source_fetch_max_in_flight_requests: cli.source_fetch_max_in_flight_requests,
        source_fetch_max_in_flight_bytes: cli.source_fetch_max_in_flight_bytes,
        block_prepare_concurrency: cli.block_prepare_concurrency,
        poll_interval_ms: cli.poll_interval_ms,
        lag_threshold_blocks: cli.lag_threshold_blocks,
        target_height: cli.target_height,
        checkpoint_height: cli.checkpoint_height,
        wallet_serving: cli.wallet_serving.then_some(true),
        ingest_control_listen_addr: cli.ingest_control_listen_addr,
        ingest_control_bearer_token_path: cli.ingest_control_token_path.clone(),
        ingest_control_checkpoint_bearer_token_path: None,
        ops_listen_addr: ops_listen_addr_override,
    }
}

fn print_ingest_config(
    config_path: Option<PathBuf>,
    overrides: IngestConfigOverrides,
) -> Result<String, IngestConfigError> {
    let command_config = config::load_ingest_config(config_path, overrides)?;
    config::redacted_ingest_config_toml(&command_config)
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    use tempfile::tempdir;
    use tokio::task::JoinHandle;
    use tokio_util::sync::CancellationToken;

    use crate::{
        CanonicalFollowError, CanonicalReorgWindowExceeded, CanonicalWriterError,
        HistoricalWorkGate,
    };
    use zinder_source::NodeCapability;

    use super::{
        CanonicalControlTasks, MaterializedViewPlaneSpec, NodeCapabilities, ZebraJsonRpcSource,
        coordinate_canonical_writer_lifecycle, explorer_views_start_backfills,
        materialized_view_secondary_path, require_ingest_node_capabilities,
        run_materialized_view_plane, supervise_canonical_writer, writer_readiness_for,
    };

    fn writer_readiness() -> (zinder_runtime::Readiness, zinder_runtime::ComposedReadiness) {
        let readiness = zinder_runtime::Readiness::default();
        let composed = zinder_runtime::ComposedReadiness::new(readiness.clone(), &[]);
        (readiness, composed)
    }

    #[tokio::test]
    async fn termination_drains_readiness_before_the_writer_stops()
    -> Result<(), tokio::time::error::Elapsed> {
        let readiness = zinder_runtime::Readiness::default();
        let termination = CancellationToken::new();
        let composed = writer_readiness_for(readiness.clone(), None, &termination);
        composed.publish_admission(zinder_runtime::ReadinessState::ready(Some(7)));
        assert!(readiness.report().is_ready);

        termination.cancel();
        tokio::time::timeout(Duration::from_secs(5), async {
            while readiness.report().cause != zinder_runtime::ReadinessCause::ShuttingDown {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        composed.publish_admission(zinder_runtime::ReadinessState::ready(Some(8)));

        let report = readiness.report();
        assert_eq!(report.cause, zinder_runtime::ReadinessCause::ShuttingDown);
        assert!(!report.is_ready);
        Ok(())
    }

    #[tokio::test]
    async fn configured_upstream_health_gates_readiness_until_the_first_probe() {
        let mut health = zinder_source::NodeHealthConfig::new(
            "http://127.0.0.1:1/ready".to_owned(),
            Duration::from_secs(1),
            0.999,
            10,
        );
        let readiness = zinder_runtime::Readiness::default();
        let termination = CancellationToken::new();
        let composed = writer_readiness_for(readiness.clone(), Some(&health), &termination);
        composed.publish_admission(zinder_runtime::ReadinessState::ready(Some(7)));
        assert_eq!(
            readiness.report().cause,
            zinder_runtime::ReadinessCause::Starting
        );
        composed.publish_input(
            zinder_runtime::ReadinessInput::NodeSource,
            zinder_runtime::ReadinessCause::Ready,
        );
        assert!(readiness.report().is_ready);

        health.addr = None;
        let readiness = zinder_runtime::Readiness::default();
        let composed = writer_readiness_for(readiness.clone(), Some(&health), &termination);
        composed.publish_admission(zinder_runtime::ReadinessState::ready(Some(7)));
        assert!(readiness.report().is_ready);
    }

    /// A fallback slower than `[node]` keeps its own request timeout after a
    /// switch: the writer bounds node calls by the longest one in the list.
    #[test]
    fn writer_bounds_node_calls_by_the_longest_endpoint_request_timeout()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempdir()?;
        let config_path = temporary.path().join("zinder-ingest.toml");
        fs::write(
            &config_path,
            format!(
                r#"[network]
name = "zcash-regtest"

[node]
json_rpc_addr = "http://127.0.0.1:39232"
request_timeout_secs = 1

[node_fallbacks.1]
json_rpc_addr = "http://127.0.0.1:39233"
request_timeout_secs = 30

[storage]
path = "{}"

[ingest]
source = "zebra-json-rpc"
"#,
                temporary.path().join("store").display()
            ),
        )?;
        let command_config = super::config::load_ingest_config(
            Some(config_path),
            super::IngestConfigOverrides::default(),
        )?;

        let writer_config = super::canonical_writer_config(
            &command_config,
            Arc::new(zinder_testkit::sample_regtest_upgrade_activations()),
        );

        assert_eq!(
            writer_config.follow.request_timeout,
            Duration::from_secs(30)
        );
        assert_eq!(
            writer_config.construction.request_timeout,
            Duration::from_secs(30)
        );
        assert_eq!(writer_config.tree_state_checkpoint_selection, None);
        Ok(())
    }

    #[test]
    fn canonical_writer_config_resolves_construction_tree_state_checkpoints_from_coverage_and_densification_config()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_store::TreeStateCheckpointSelection::{CommitmentBudget, EveryBlock};

        let budget = |commitments| std::num::NonZeroU32::new(commitments).map(CommitmentBudget);
        // Each case lists [ingest] settings, [ingest.tree_state_densification]
        // settings, and the expected selection under explicit and
        // wallet-serving coverage.
        let cases = [
            ("", "", None, Some(EveryBlock)),
            (
                "",
                "during_construction = true",
                Some(EveryBlock),
                Some(EveryBlock),
            ),
            ("", "during_construction = false", None, None),
            (
                "",
                "during_construction = true\nenabled = false",
                None,
                None,
            ),
            ("", "enabled = false", None, None),
            ("", "selection = \"commitment-budget\"", None, budget(1_024)),
            (
                "",
                "during_construction = true\ncommitment_budget = 256",
                budget(256),
                budget(256),
            ),
            ("explorer_views = true", "", None, None),
        ];
        let core_bounded_workers = std::num::NonZeroU32::new(
            std::thread::available_parallelism()
                .map_or(1, std::num::NonZeroUsize::get)
                .min(8)
                .try_into()?,
        )
        .ok_or("no logical cores")?;
        for (ingest, densification, explicit, wallet_serving_selection) in cases {
            for (wallet_serving, expected) in [(false, explicit), (true, wallet_serving_selection)]
            {
                let (selection, tree_hashing_workers) =
                    resolve_construction_checkpoints(ingest, densification, wallet_serving)?;
                let context = format!(
                    "wallet_serving={wallet_serving}, ingest={ingest:?}, densification={densification:?}"
                );
                assert_eq!(selection, expected, "{context}");
                let expected_workers = if expected.is_some() {
                    core_bounded_workers
                } else {
                    std::num::NonZeroU32::MIN
                };
                assert_eq!(tree_hashing_workers, expected_workers, "{context}");
            }
        }

        let (selection, tree_hashing_workers) = resolve_construction_checkpoints(
            "",
            "\n[ingest.construction]\ntree_hashing_workers = 2",
            true,
        )?;
        assert_eq!(selection, Some(EveryBlock));
        assert_eq!(tree_hashing_workers.get(), 2);
        Ok(())
    }

    /// Resolves the construction checkpoint selection and tree-hashing
    /// workers for a regtest config with the given `[ingest]` and
    /// `[ingest.tree_state_densification]` settings.
    fn resolve_construction_checkpoints(
        ingest: &str,
        densification: &str,
        wallet_serving: bool,
    ) -> Result<
        (
            Option<zinder_store::TreeStateCheckpointSelection>,
            std::num::NonZeroU32,
        ),
        Box<dyn std::error::Error>,
    > {
        let temporary = tempdir()?;
        let config_path = temporary.path().join("zinder-ingest.toml");
        fs::write(
            &config_path,
            format!(
                r#"[network]
name = "zcash-regtest"

[node]
json_rpc_addr = "http://127.0.0.1:39232"

[storage]
path = "{}"

[ingest]
source = "zebra-json-rpc"
{ingest}

[ingest.tree_state_densification]
{densification}"#,
                temporary.path().join("store").display()
            ),
        )?;
        let command_config = super::config::load_ingest_config(
            Some(config_path),
            super::IngestConfigOverrides {
                wallet_serving: Some(wallet_serving),
                ..Default::default()
            },
        )?;
        let writer_config = super::canonical_writer_config(
            &command_config,
            Arc::new(zinder_testkit::sample_regtest_upgrade_activations()),
        );
        Ok((
            writer_config.tree_state_checkpoint_selection,
            writer_config
                .construction
                .pipeline_limits
                .tree_hashing_workers,
        ))
    }

    /// Loads an ingest config whose `[node]` accepts 16 MiB responses and
    /// whose fallback accepts 256 MiB, with `construction` appended to its
    /// `[ingest]` table.
    fn load_config_with_unequal_response_limits(
        construction: &str,
    ) -> Result<super::config::IngestCommandConfig, Box<dyn std::error::Error>> {
        let temporary = tempdir()?;
        let config_path = temporary.path().join("zinder-ingest.toml");
        fs::write(
            &config_path,
            format!(
                r#"[network]
name = "zcash-regtest"

[node]
json_rpc_addr = "http://127.0.0.1:39232"
max_response_bytes = 16777216

[node_fallbacks.1]
json_rpc_addr = "http://127.0.0.1:39233"
max_response_bytes = 268435456

[storage]
path = "{}"

[ingest]
source = "zebra-json-rpc"
{construction}
"#,
                temporary.path().join("store").display()
            ),
        )?;
        Ok(super::config::load_ingest_config(
            Some(config_path),
            super::IngestConfigOverrides::default(),
        )?)
    }

    /// Startup can make a fallback with a larger response limit than
    /// `[node]` active, so source fetch reserves and admits responses
    /// against the largest limit in the list, and aims them at the smallest.
    #[test]
    fn construction_sizes_source_responses_by_every_endpoint_limit()
    -> Result<(), Box<dyn std::error::Error>> {
        let command_config = load_config_with_unequal_response_limits("")?;

        let limits = command_config.runtime_config.construction.pipeline_limits;
        assert_eq!(limits.max_response_bytes.get(), 268_435_456);
        assert!(limits.source_fetch_max_in_flight_bytes.get() >= 268_435_456);
        assert_eq!(
            limits.source_segment_target_response_bytes.get(),
            16_777_216
        );
        Ok(())
    }

    /// A source watermark that cannot admit one response from the endpoint
    /// with the largest limit is refused, even when `[node]`'s fits.
    #[test]
    fn construction_refuses_a_watermark_below_a_fallback_response_limit() {
        let loaded = load_config_with_unequal_response_limits(
            "\n[ingest.construction]\nsource_fetch_max_in_flight_bytes = 134217728\n",
        );

        let refusal = loaded.err().map_or_default(|error| error.to_string());
        assert!(
            refusal
                .contains("source fetch watermark 134217728 is below maximum response 268435456"),
            "{refusal}"
        );
    }

    #[test]
    fn explorer_views_task_composition_matches_admission() {
        assert!(!explorer_views_start_backfills(false));
        assert!(explorer_views_start_backfills(true));
    }

    #[tokio::test]
    async fn disabled_explorer_views_leaves_storage_and_readiness_untouched()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempdir()?;
        let storage_path = temporary.path().join("canonical");
        let materialized_view_path =
            zinder_materialized_views::MaterializedViewStore::path_for_canonical(&storage_path);
        fs::create_dir_all(&materialized_view_path)?;
        let sentinel_path = materialized_view_path.join("disabled-sentinel");
        fs::write(&sentinel_path, b"leave this store untouched")?;
        let (readiness, composed) = writer_readiness();
        let spec = MaterializedViewPlaneSpec {
            explorer_views: false,
            secondary_path: materialized_view_secondary_path(&storage_path),
            storage_path,
            canonical_rocksdb_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
            materialized_view_rocksdb_budget: zinder_store::RocksDbResourceBudget::for_local_tests(
            ),
            activations: Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                zinder_core::Network::ZcashRegtest,
            )),
            raw_blob_retention: zinder_store::RawBlobRetention::None,
            reorg_policy: zinder_store::CanonicalReorgPolicy::new(100)?,
            chain_event_retention_window: None,
            cursor_at_risk_warning: std::time::Duration::from_mins(1),
            volume_space_guard: None,
        };

        run_materialized_view_plane(
            spec,
            readiness.clone(),
            HistoricalWorkGate::new(composed),
            CancellationToken::new(),
        )
        .await;

        let report = readiness.report();
        assert_eq!(
            report.materialized_view_identities,
            [] as [std::string::String; 0]
        );
        assert!(materialized_view_path.is_dir());
        assert_eq!(fs::read(&sentinel_path)?, b"leave this store untouched");
        assert!(
            !temporary
                .path()
                .join("canonical.materialized-view-secondary")
                .exists()
        );
        Ok(())
    }

    fn reorg_window_exceeded_writer_outcome() -> Result<(), CanonicalWriterError> {
        Err(CanonicalWriterError::Follow(
            CanonicalFollowError::ReorgWindowExceeded(Box::new(CanonicalReorgWindowExceeded {
                local_tip: zinder_core::BlockId::new(
                    zinder_core::BlockHeight::new(4),
                    zinder_core::BlockHash::from_bytes([4; 32]),
                ),
                source_tip: zinder_core::BlockId::new(
                    zinder_core::BlockHeight::new(4),
                    zinder_core::BlockHash::from_bytes([5; 32]),
                ),
                settled_tip: zinder_core::BlockId::new(
                    zinder_core::BlockHeight::new(2),
                    zinder_core::BlockHash::from_bytes([2; 32]),
                ),
                required_depth: 3,
                configured_window_blocks: 2,
                covered_depth_blocks: 2,
            })),
        ))
    }

    #[tokio::test]
    async fn writer_reorg_window_exceeded_drains_workers_then_parks_ops_until_termination()
    -> Result<(), Box<dyn std::error::Error>> {
        let (readiness, composed) = writer_readiness();
        let termination = tokio_util::sync::CancellationToken::new();
        let workers_drained = Arc::new(AtomicBool::new(false));
        let ops_shutdown = Arc::new(AtomicBool::new(false));
        let drain_workers = {
            let workers_drained = Arc::clone(&workers_drained);
            let composed = composed.clone();
            async move {
                composed.publish_admission(zinder_runtime::ReadinessState::starting());
                workers_drained.store(true, Ordering::SeqCst);
            }
        };
        let shutdown_ops = {
            let ops_shutdown = Arc::clone(&ops_shutdown);
            async move {
                ops_shutdown.store(true, Ordering::SeqCst);
                Ok(())
            }
        };
        let writer_outcome = reorg_window_exceeded_writer_outcome();
        let mut lifecycle = Box::pin(coordinate_canonical_writer_lifecycle(
            writer_outcome,
            &termination,
            &composed,
            drain_workers,
            shutdown_ops,
        ));

        tokio::select! {
            outcome = &mut lifecycle => {
                return Err(std::io::Error::other(format!(
                    "reorg-window lifecycle returned before termination: {outcome:?}"
                )).into());
            }
            () = async {
                while !workers_drained.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
            } => {}
        }

        let readiness_report = readiness.report();
        assert!(matches!(
            readiness_report.cause,
            zinder_runtime::ReadinessCause::ReorgWindowExceeded {
                depth: 3,
                configured: 2,
                covered: Some(2),
            }
        ));
        assert_eq!(readiness_report.current_height, Some(4));
        assert_eq!(
            readiness_report.phase,
            Some(zinder_runtime::IngestPhase::FollowingTip)
        );
        assert!(!ops_shutdown.load(Ordering::SeqCst));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut lifecycle)
                .await
                .is_err(),
            "reorg-window lifecycle must keep the ops endpoint alive until termination"
        );

        termination.cancel();
        lifecycle.await?;
        assert!(ops_shutdown.load(Ordering::SeqCst));
        Ok(())
    }

    #[tokio::test]
    async fn non_reorg_writer_error_drains_workers_shuts_ops_and_returns_without_termination()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_readiness, composed) = writer_readiness();
        let termination = tokio_util::sync::CancellationToken::new();
        let workers_drained = Arc::new(AtomicBool::new(false));
        let ops_shutdown = Arc::new(AtomicBool::new(false));
        let drain_workers = {
            let workers_drained = Arc::clone(&workers_drained);
            async move {
                workers_drained.store(true, Ordering::SeqCst);
            }
        };
        let shutdown_ops = {
            let ops_shutdown = Arc::clone(&ops_shutdown);
            async move {
                ops_shutdown.store(true, Ordering::SeqCst);
                Ok(())
            }
        };
        let writer_outcome = Err(CanonicalWriterError::ControlServer {
            reason: "test control server stopped".to_owned(),
        });

        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            coordinate_canonical_writer_lifecycle(
                writer_outcome,
                &termination,
                &composed,
                drain_workers,
                shutdown_ops,
            ),
        )
        .await?;
        let error = outcome
            .err()
            .ok_or("non-reorg writer error must propagate")?;

        assert!(matches!(
            error,
            super::config::IngestConfigError::CanonicalWriter(
                CanonicalWriterError::ControlServer { reason }
            )
                if reason == "test control server stopped"
        ));
        assert!(workers_drained.load(Ordering::SeqCst));
        assert!(ops_shutdown.load(Ordering::SeqCst));
        assert!(!termination.is_cancelled());
        Ok(())
    }

    #[tokio::test]
    async fn successful_writer_propagates_ops_shutdown_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_readiness, composed) = writer_readiness();
        let termination = CancellationToken::new();
        let shutdown_ops = async {
            Err(zinder_runtime::OpsServerError::Transport {
                source: std::io::Error::other("synthetic ops shutdown failure"),
            })
        };

        let error = coordinate_canonical_writer_lifecycle(
            Ok(()),
            &termination,
            &composed,
            async {},
            shutdown_ops,
        )
        .await
        .err()
        .ok_or("operational endpoint shutdown failure must propagate")?;

        assert!(matches!(
            error,
            super::config::IngestConfigError::OpsServer(
                zinder_runtime::OpsServerError::Transport { .. }
            )
        ));
        Ok(())
    }

    fn test_control_tasks(mempool_retention: JoinHandle<()>) -> CanonicalControlTasks {
        CanonicalControlTasks {
            server: Some(tokio::spawn(std::future::pending::<
                Result<(), tonic::transport::Error>,
            >())),
            commands: None,
            densification_writer: None,
            pending_mempool: None,
            mempool_owner: Some(tokio::spawn(std::future::pending())),
            mempool_retention: Some(mempool_retention),
            server_completed: false,
        }
    }

    async fn stop_test_control_tasks(control_tasks: &mut CanonicalControlTasks) {
        if let Some(server) = control_tasks.server.take() {
            server.abort();
            let _join_outcome = server.await;
        }
        if let Some(mempool_owner) = control_tasks.mempool_owner.take() {
            mempool_owner.abort();
            let _join_outcome = mempool_owner.await;
        }
        if let Some(mempool_retention) = control_tasks.mempool_retention.take() {
            mempool_retention.abort();
            let _join_outcome = mempool_retention.await;
        }
    }

    #[test]
    fn ingest_capability_validation_accepts_zebra_baseline()
    -> Result<(), Box<dyn std::error::Error>> {
        let capabilities = ZebraJsonRpcSource::baseline_capabilities();

        require_ingest_node_capabilities(capabilities)?;

        Ok(())
    }

    #[test]
    fn ingest_capability_validation_rejects_missing_tree_state()
    -> Result<(), Box<dyn std::error::Error>> {
        let capabilities = NodeCapabilities::new([
            NodeCapability::JsonRpc,
            NodeCapability::BestChainBlocks,
            NodeCapability::TipId,
            NodeCapability::SubtreeRoots,
        ])?;

        let error = require_ingest_node_capabilities(capabilities)
            .err()
            .ok_or("missing tree-state capability must be rejected")?;
        assert!(matches!(
            error,
            zinder_source::SourceError::NodeCapabilityMissing {
                capability: NodeCapability::TreeState
            }
        ));

        Ok(())
    }

    #[test]
    fn ingest_capability_validation_rejects_pruned_node() -> Result<(), Box<dyn std::error::Error>>
    {
        let capabilities = NodeCapabilities::new(
            ZebraJsonRpcSource::baseline_capabilities()
                .iter()
                .filter(|capability| *capability != NodeCapability::HistoricalBlockBodies),
        )?;

        let error = require_ingest_node_capabilities(capabilities)
            .err()
            .ok_or("a node without historical block bodies must be rejected")?;
        assert!(matches!(
            error,
            zinder_source::SourceError::NodeCapabilityMissing {
                capability: NodeCapability::HistoricalBlockBodies
            }
        ));

        Ok(())
    }

    #[tokio::test]
    async fn supervisor_fails_closed_when_mempool_retention_stops()
    -> Result<(), Box<dyn std::error::Error>> {
        let cancel = CancellationToken::new();
        let mut control_tasks = test_control_tasks(tokio::spawn(async {}));

        let error = supervise_canonical_writer(
            std::future::pending::<Result<(), CanonicalWriterError>>(),
            &cancel,
            &mut control_tasks,
        )
        .await
        .err()
        .ok_or("retention exit must fail the canonical writer")?;

        assert!(matches!(
            error,
            CanonicalWriterError::MempoolRetention { ref reason }
                if reason == "mempool retention task stopped unexpectedly"
        ));
        assert!(cancel.is_cancelled());
        assert!(control_tasks.mempool_retention.is_none());
        stop_test_control_tasks(&mut control_tasks).await;

        Ok(())
    }

    #[tokio::test]
    #[expect(
        clippy::panic,
        reason = "the supervisor test must inject a panicked retention task"
    )]
    async fn supervisor_reports_mempool_retention_join_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        let cancel = CancellationToken::new();
        let mempool_retention = tokio::spawn(async {
            std::panic::panic_any("mempool retention test fault");
        });
        let mut control_tasks = test_control_tasks(mempool_retention);

        let error = supervise_canonical_writer(
            std::future::pending::<Result<(), CanonicalWriterError>>(),
            &cancel,
            &mut control_tasks,
        )
        .await
        .err()
        .ok_or("retention join failure must fail the canonical writer")?;

        assert!(matches!(
            error,
            CanonicalWriterError::MempoolRetention { ref reason }
                if reason.contains("panicked")
        ));
        assert!(cancel.is_cancelled());
        assert!(control_tasks.mempool_retention.is_none());
        stop_test_control_tasks(&mut control_tasks).await;

        Ok(())
    }

    #[tokio::test]
    async fn supervisor_prioritizes_cancellation_over_completed_retention()
    -> Result<(), Box<dyn std::error::Error>> {
        let cancel = CancellationToken::new();
        let retention_cancel = cancel.clone();
        let mut control_tasks = test_control_tasks(tokio::spawn(async move {
            retention_cancel.cancelled().await;
        }));
        let writer_cancel = cancel.clone();
        let cancellation_trigger = cancel.clone();
        let cancellation_task = tokio::spawn(async move {
            tokio::task::yield_now().await;
            cancellation_trigger.cancel();
        });

        supervise_canonical_writer(
            async move {
                writer_cancel.cancelled().await;
                Ok::<(), CanonicalWriterError>(())
            },
            &cancel,
            &mut control_tasks,
        )
        .await?;

        cancellation_task.await?;
        assert!(control_tasks.mempool_retention.is_some());
        stop_test_control_tasks(&mut control_tasks).await;

        Ok(())
    }

    #[tokio::test]
    async fn ingest_node_endpoint_builds_zebra_indexer_grpc_lazily_and_requires_indexer_addr()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::NodeSourceKind;
        use zinder_source::{NodeSet, NodeTarget};

        use super::{
            IngestNodeEndpoint, ingest_node_endpoint_for_target, validate_indexer_endpoint,
        };

        let rpc_only_section: zinder_source::NodeSection =
            toml::from_str("json_rpc_addr = \"http://127.0.0.1:8232\"")?;
        let rpc_only_target =
            NodeTarget::resolve(zinder_core::Network::ZcashRegtest, rpc_only_section)?;
        assert!(
            validate_indexer_endpoint(NodeSourceKind::ZebraJsonRpc, "node", &rpc_only_target)
                .is_ok()
        );
        let missing_error = validate_indexer_endpoint(
            NodeSourceKind::ZebraIndexerGrpc,
            "node_fallbacks.1",
            &rpc_only_target,
        )
        .err()
        .map_or_default(|error| error.to_string());
        assert!(
            missing_error.contains("node_fallbacks.1.indexer_grpc_addr"),
            "{missing_error}"
        );

        let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let dead_addr = closed_listener.local_addr()?;
        drop(closed_listener);
        let indexer_section: zinder_source::NodeSection = toml::from_str(&format!(
            "json_rpc_addr = \"http://127.0.0.1:8232\"\n\
             indexer_grpc_addr = \"http://{dead_addr}\""
        ))?;
        let indexer_target =
            NodeTarget::resolve(zinder_core::Network::ZcashRegtest, indexer_section)?;
        validate_indexer_endpoint(NodeSourceKind::ZebraIndexerGrpc, "node", &indexer_target)?;

        let primary =
            ingest_node_endpoint_for_target(NodeSourceKind::ZebraIndexerGrpc, &indexer_target)?;
        let fallback =
            ingest_node_endpoint_for_target(NodeSourceKind::ZebraIndexerGrpc, &indexer_target)?;
        let (nodes, _switch) = NodeSet::new(primary, vec![fallback]);
        assert_eq!(nodes.endpoint_count(), 2);
        assert!(matches!(
            nodes.active(),
            IngestNodeEndpoint::ZebraIndexerGrpc(_)
        ));
        Ok(())
    }
}
