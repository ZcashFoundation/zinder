//! Reusable runtime entrypoints and CLI parsing for `zinder-wallet-projector`.

mod canonical_writer_control;
pub mod config;
pub(crate) mod following_readiness;
mod parked_following;
mod postgres;
mod projector_control;
pub mod recovery;
mod wallet_stall;

use std::{
    ffi::OsString,
    net::SocketAddr,
    num::NonZeroU32,
    path::PathBuf,
    process::ExitCode,
    sync::Arc,
    time::{Duration, Instant},
};

use clap::{Parser, Subcommand};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use zinder_canonical_facts::CanonicalBlockFactsSequenceDigest;
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, UnixTimestampMillis,
    wire::encode_zinder_native_chain_name,
};
use zinder_proto::v1::ingest::{CreateStateBundleCaptureRequest, CreateStateBundleCaptureResponse};
use zinder_runtime::{
    CanonicalFenceConvergence, CanonicalFenceConvergenceError, CanonicalFenceConvergencePolicy,
    CanonicalFenceLag, CanonicalFenceProbe, CanonicalFenceRelation, ChainEventWake,
    ChainTipVisibilityStage, ErrorChain, MergedConfig, OpsHealthcheckArgs, OpsServer,
    OpsServerError, Readiness, ReadinessState, RoleCommand, RoleProcess, ServiceIdentity,
    StartupPhase, StartupPhaseGuard, cancel_on_terminating_signal, classify_canonical_writer_fence,
    compare_canonical_writer_fences, converge_on_canonical_writer_fence, expected_writer_fence,
    install_metrics_recorder, run_role_process, spawn_ops_endpoint,
    writer_attests_network_upgrade_schedule,
};
use zinder_store::{
    CanonicalActivationSchedule, CanonicalEventCursor, CanonicalEventFence,
    CanonicalEventHistoryRequest, CanonicalReorgPolicy, CanonicalReplayRangeScan,
    CanonicalRetainedEvent, CanonicalStoreError, CanonicalStoreReadyEvidence,
    RocksDbCanonicalSecondary, SharedSecondaryResources,
};
use zinder_wallet_projection::{WalletCanonicalSourceIdentity, WalletProjectionSourcePosition};
use zinder_wallet_rocksdb::{
    ResumableWallet, RocksDbWalletBuildOptions, RocksDbWalletError, RocksDbWalletFollowingStore,
    RocksDbWalletStore, build_wallet_from_canonical_secondary,
};

use crate::PROJECTOR_SERVICE_NAME;
use crate::state_bundle::{
    CanonicalCheckpointAdmissionEvidence, StateBundleError, complete_state_bundle_capture,
    prepare_state_bundle_capture,
};

pub use canonical_writer_control::CanonicalWriterControlError;
use canonical_writer_control::{
    CanonicalRetentionLease, CanonicalWriterControlClient, ParkedRetentionLeaseState,
    parked_following_lease_id,
};
use following_readiness::FollowingReadiness;
use parked_following::{ParkedFollowing, RefusedTransition, park_on_refused_transition};
use projector_control::{
    ProjectorControlCommand, ProjectorControlGrpcAdapter, projector_control_channel,
};
use wallet_stall::{StalledPath, WalletStall};

pub use config::{
    ProjectorBuildConfig, ProjectorConfig, ProjectorConfigOverrides, ProjectorError,
    ProjectorFollowConfig, ProjectorPostgresConfig, load_projector_config,
    load_projector_config_with_env, projector_config_toml, resolve_projector_config_from_raw,
};

const CANONICAL_FENCE_CONVERGENCE_INITIAL_DELAY: Duration = Duration::from_millis(50);
const CANONICAL_FENCE_CONVERGENCE_SYNCING_AFTER: Duration = Duration::from_secs(1);
const CANONICAL_FENCE_CONVERGENCE_MAX_DELAY: Duration = Duration::from_secs(1);
/// The writer deliberately limits each control RPC; the projector composes at
/// one authenticated page at a time and commits durable progress before it
/// asks for the next page.
const CANONICAL_CONTROL_EVENT_PAGE_EVENTS: u32 = 1_024;
const CANONICAL_CONTROL_EVENT_PAGE_EVENTS_USIZE: usize =
    CANONICAL_CONTROL_EVENT_PAGE_EVENTS as usize;
const FOLLOW_POLL_INTERVAL: Duration = Duration::from_millis(250);
/// How long the projector waits before it opens its canonical secondary
/// again while the writer has yet to raise the store's reorg window.
const REORG_WINDOW_RAISE_RETRY_INTERVAL: Duration = Duration::from_millis(250);

/// Command-line interface for the `zinder-wallet-projector` runtime.
#[derive(Debug, Parser)]
#[command(name = "zinder-wallet-projector")]
#[command(about = "Zinder wallet projection construction service")]
#[command(version)]
pub struct Cli {
    /// TOML configuration file loaded before environment and CLI overrides.
    #[arg(long = "config", global = true)]
    pub config_path: Option<PathBuf>,
    /// Print resolved configuration without opening stores or binding sockets.
    #[arg(long = "print-config", global = true)]
    pub print_config: bool,
    /// Zinder-native network name.
    #[arg(long)]
    pub network: Option<String>,
    /// Canonical primary path consumed only through a `RocksDB` secondary.
    #[arg(long = "canonical-path")]
    pub canonical_path: Option<PathBuf>,
    /// Process-owned canonical secondary metadata path.
    #[arg(long = "canonical-secondary-path")]
    pub canonical_secondary_path: Option<PathBuf>,
    /// Wallet projection primary path owned by this process.
    #[arg(long = "wallet-path")]
    pub wallet_path: Option<PathBuf>,
    /// Canonical and wallet replacement window.
    #[arg(long = "reorg-window-blocks")]
    pub reorg_window_blocks: Option<u32>,
    /// Private ingest-control endpoint for writer status and retained events.
    #[arg(long = "ingest-control-addr")]
    pub ingest_control_addr: Option<String>,
    /// File containing the ingest-control bearer token.
    #[arg(long = "ingest-control-token-path")]
    pub ingest_control_bearer_token_path: Option<PathBuf>,
    /// Loopback-only owner control endpoint for coherent checkpoint capture.
    #[arg(long = "projector-control-listen-addr")]
    pub projector_control_listen_addr: Option<SocketAddr>,
    /// File containing the bearer token required by projector owner control.
    #[arg(long = "projector-control-token-path")]
    pub projector_control_bearer_token_path: Option<PathBuf>,
    /// Shared state-bundle candidate root, matching ingest checkpoint staging.
    #[arg(long = "projector-control-checkpoint-staging-root")]
    pub projector_control_checkpoint_staging_root: Option<PathBuf>,
    /// Operational HTTP endpoint for health, readiness, and metrics.
    #[arg(long = "ops-listen-addr")]
    pub ops_listen_addr: Option<SocketAddr>,
    /// Optional operational or backup subcommand.
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// Subcommands supported by `zinder-wallet-projector`.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Probe the operational endpoint once and exit 0 only when it answers
    /// HTTP 200. Reads only `[ops] listen_addr` from the `--config` file.
    Healthcheck(OpsHealthcheckArgs),
    /// Coherent wallet backup, verification, and restore operations.
    #[command(flatten)]
    Recovery(recovery::RecoveryCommand),
}

impl From<Cli> for ProjectorConfigOverrides {
    fn from(cli: Cli) -> Self {
        Self {
            network: cli.network,
            canonical_path: cli.canonical_path,
            canonical_secondary_path: cli.canonical_secondary_path,
            wallet_path: cli.wallet_path,
            reorg_window_blocks: cli.reorg_window_blocks,
            ingest_control_addr: cli.ingest_control_addr,
            ingest_control_bearer_token_path: cli.ingest_control_bearer_token_path,
            projector_control_listen_addr: cli.projector_control_listen_addr,
            projector_control_bearer_token_path: cli.projector_control_bearer_token_path,
            projector_control_checkpoint_staging_root: cli
                .projector_control_checkpoint_staging_root,
            ops_listen_addr: cli.ops_listen_addr,
        }
    }
}

/// How the shared runtime names this service and reports its fatal failure.
pub const SERVICE: ServiceIdentity = ServiceIdentity {
    name: "wallet-projector",
    default_ops_listen_addr: "127.0.0.1:9110",
    log_run_failure,
};

fn log_run_failure(error: &ErrorChain<'_>) {
    tracing::error!(
        target: "zinder::projector",
        event = "projector_run_failed",
        error = %error,
        "projector failed"
    );
}

struct ProjectorRole;

impl RoleProcess for ProjectorRole {
    type Cli = Cli;
    type Subcommand = recovery::RecoveryCommand;
    type Error = ProjectorError;

    const SERVICE: ServiceIdentity = SERVICE;

    fn classify(mut cli: Cli) -> RoleCommand<Cli, recovery::RecoveryCommand> {
        match cli.command.take() {
            Some(Command::Healthcheck(args)) => RoleCommand::Healthcheck {
                args,
                config_path: cli.config_path,
            },
            Some(Command::Recovery(subcommand)) if !cli.print_config => {
                RoleCommand::Subcommand { cli, subcommand }
            }
            _ if cli.print_config => RoleCommand::PrintConfig(cli),
            None => {
                let config_path = cli.config_path.clone();
                RoleCommand::Serve { cli, config_path }
            }
            Some(Command::Recovery(_)) => RoleCommand::PrintConfig(cli),
        }
    }

    fn render_config(cli: Cli) -> Result<String, ProjectorError> {
        let config_path = cli.config_path.clone();
        config::load_projector_config(config_path, cli.into())
            .and_then(|resolved| config::projector_config_toml(&resolved))
    }

    async fn run_subcommand(
        binary_name: &str,
        cli: Cli,
        subcommand: recovery::RecoveryCommand,
    ) -> ExitCode {
        subcommand.run(binary_name, cli).await
    }

    async fn serve(cli: Cli, merged: MergedConfig) -> Result<(), ProjectorError> {
        Box::pin(run_projector(cli, merged)).await
    }
}

/// Runs this role as the process entry point, owning its tracing subscriber.
pub async fn run_process_from_args<I, T>(binary_name: &str, args: I) -> ExitCode
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    run_role_process::<ProjectorRole, _, _>(binary_name, args).await
}

async fn run_projector(cli: Cli, merged: MergedConfig) -> Result<(), ProjectorError> {
    tracing::info!(
        target: "zinder::projector",
        event = "wallet_projector_started",
        "starting wallet projector"
    );
    let load_config = StartupPhase::LoadConfig.start();
    let config = match config::load_projector_config_from_merged(merged, cli.into()) {
        Ok(config) => config,
        Err(error) => {
            load_config.fail(&error);
            return Err(error);
        }
    };
    let ops_server = OpsServer {
        service_name: PROJECTOR_SERVICE_NAME,
        service_version: env!("CARGO_PKG_VERSION"),
        network_name: encode_zinder_native_chain_name(config.network),
        advertised_capabilities: Arc::from([]),
    };
    if config.ops_listen_addr.is_some()
        && let Err(error) = install_metrics_recorder(&ops_server).map_err(OpsServerError::from)
    {
        load_config.fail(&error);
        return Err(error.into());
    }
    load_config.complete();

    let readiness = Readiness::default();
    let ops_handle = if let Some(address) = config.ops_listen_addr {
        let start_api = StartupPhase::StartApi.start();
        let listener = spawn_ops_endpoint(address, ops_server, readiness.clone()).await;
        Some(finish_startup_phase(start_api, listener)?)
    } else {
        None
    };
    let cancel = CancellationToken::new();
    let _signal = cancel_on_terminating_signal(cancel.clone());

    let projector_outcome =
        Box::pin(run_owned_projector(&config, &readiness, cancel.clone())).await;
    readiness.set(ReadinessState::not_ready(
        zinder_runtime::ReadinessCause::ShuttingDown,
    ));
    cancel.cancel();
    let ops_outcome = match ops_handle {
        Some(ops_handle) => ops_handle.shutdown().await,
        None => Ok(()),
    };
    match projector_outcome {
        Err(error) => {
            if let Err(ops_error) = ops_outcome {
                tracing::warn!(
                    target: "zinder::projector",
                    event = "ops_endpoint_shutdown_failed",
                    error = %ops_error,
                    "operational endpoint shutdown also failed"
                );
            }
            Err(error)
        }
        Ok(()) => ops_outcome.map_err(ProjectorError::from),
    }
}

fn finish_startup_phase<T, E: std::fmt::Display>(
    phase: StartupPhaseGuard,
    outcome: Result<T, E>,
) -> Result<T, E> {
    match &outcome {
        Ok(_) => phase.complete(),
        Err(error) => phase.fail(error),
    }
    outcome
}

fn complete_pending_phase(phase: &mut Option<StartupPhaseGuard>) {
    if let Some(phase) = phase.take() {
        phase.complete();
    }
}

/// Executes the projector build/follow lifecycle against an already-loaded
/// [`ProjectorConfig`] and caller-owned [`Readiness`] and [`CancellationToken`].
pub async fn run_owned_projector(
    config: &config::ProjectorConfig,
    readiness: &Readiness,
    cancel: CancellationToken,
) -> Result<(), ProjectorError> {
    let mut active_phase = None;
    let outcome = Box::pin(project_wallet(config, readiness, cancel, &mut active_phase)).await;
    if let (Err(error), Some(phase)) = (&outcome, active_phase) {
        phase.fail(error);
    }
    outcome
}

async fn project_wallet(
    config: &config::ProjectorConfig,
    readiness: &Readiness,
    cancel: CancellationToken,
    active_phase: &mut Option<StartupPhaseGuard>,
) -> Result<(), ProjectorError> {
    if config.storage_engine == zinder_runtime::StorageEngine::Postgres {
        let pg = config.postgres.as_deref().ok_or_else(|| {
            zinder_runtime::ConfigError::invalid("missing PostgreSQL projector configuration")
        })?;
        return Box::pin(postgres::project_postgres_wallet(
            config,
            pg,
            readiness,
            cancel,
            active_phase,
        ))
        .await;
    }
    Box::pin(project_rocksdb_wallet(
        config,
        readiness,
        cancel,
        active_phase,
    ))
    .await
}

async fn project_rocksdb_wallet(
    config: &config::ProjectorConfig,
    readiness: &Readiness,
    cancel: CancellationToken,
    active_phase: &mut Option<StartupPhaseGuard>,
) -> Result<(), ProjectorError> {
    let reorg_policy = CanonicalReorgPolicy::new(config.reorg_window_blocks).map_err(|error| {
        zinder_runtime::ConfigError::invalid(format!(
            "wallet_projector.reorg_window_blocks is invalid: {error}"
        ))
    })?;
    *active_phase = Some(StartupPhase::OpenStorage.start());
    let Some(canonical) = open_storage(config, reorg_policy, &cancel).await? else {
        return Ok(());
    };
    complete_pending_phase(active_phase);
    *active_phase = Some(StartupPhase::AdmitIngestControl.start());
    let Some(mut canonical_control) = CanonicalWriterControlClient::connect_at_startup(
        &config.ingest_control_addr,
        config.ingest_control_bearer_token.as_ref(),
        config.projector_control.bearer_token.as_ref(),
        &cancel,
    )
    .await?
    else {
        return Ok(());
    };
    // Admission needs the wallet cursor to choose a fence. Only the phase
    // performing the current operation owns its failure.
    let admission = active_phase.replace(StartupPhase::RecoverState.start());
    let resumable_wallet = open_resumable_wallet(config, canonical.reorg_policy())?;
    let recovery = std::mem::replace(active_phase, admission);
    let resumable_source = resumable_wallet
        .as_ref()
        .map(|wallet| WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence()));
    let resumable_height =
        resumable_source.map(|wallet_source| wallet_source.source_position().tip.height.value());
    let mut startup_readiness = resumable_height.map_or_else(
        || FollowingReadiness::new(readiness),
        |wallet_height| FollowingReadiness::for_wallet(readiness, wallet_height),
    );
    // Following authenticates every event past a resumed wallet against the
    // writer's page, so only a fresh build needs the writer's exact fence.
    let mut canonical = CanonicalSecondarySlot(Some(canonical));
    let mut startup_stall = resumable_height.map(WalletStall::at);
    let Some(writer_fence) = converge_on_writer_fence(
        &mut canonical,
        &mut canonical_control,
        &mut startup_readiness,
        resumable_source.map(|wallet_source| wallet_source.source_position().event_sequence),
        startup_stall.as_mut(),
        &cancel,
        config.fence_convergence_timeout,
    )
    .await?
    else {
        return Ok(());
    };

    let canonical = canonical.take()?;
    complete_pending_phase(active_phase);
    *active_phase = recovery;
    let (canonical, wallet) = if let Some(wallet) = resumable_wallet {
        (canonical, wallet)
    } else {
        let canonical_ready = writer_fence.secondary();
        readiness.set(ReadinessState::syncing(
            Some(canonical_ready.visible_block_count),
            None,
            Some(canonical_ready.visible_tip.height.value()),
        ));
        let Some(built) = construct_wallet(config, canonical, &cancel).await? else {
            return Ok(());
        };
        built
    };
    complete_pending_phase(active_phase);
    let control = ProjectorControlTasks::start(&config.projector_control, &cancel).await?;
    run_continuous_wallet_following(
        config,
        readiness,
        cancel,
        canonical,
        canonical_control,
        wallet,
        control,
    )
    .await
}

async fn construct_wallet(
    config: &ProjectorConfig,
    mut canonical: RocksDbCanonicalSecondary,
    cancel: &CancellationToken,
) -> Result<Option<(RocksDbCanonicalSecondary, RocksDbWalletFollowingStore)>, ProjectorError> {
    let build_options = RocksDbWalletBuildOptions {
        resource_budget: config.wallet_rocksdb_budget,
        max_outpoint_sort_memory_bytes: config.build.max_outpoint_sort_memory_bytes,
        max_secondary_sort_memory_bytes_per_sorter: config
            .build
            .max_secondary_sort_memory_bytes_per_sorter,
        max_temporary_file_bytes_per_sorter: config.build.max_temporary_file_bytes_per_sorter,
        sst_target_logical_bytes: config.build.sst_target_logical_bytes,
        max_accounted_reorg_undo_bytes: config.build.max_accounted_reorg_undo_bytes,
        supported_reorg_depth: config.reorg_window_blocks,
        accumulator_hashing_workers: config.build.accumulator_hashing_workers,
    };
    let wallet_path = config.wallet_path.clone();
    let build_cancel = cancel.clone();
    let (canonical, built) = tokio::task::spawn_blocking(move || {
        let built = build_wallet_from_canonical_secondary(
            &mut canonical,
            wallet_path,
            build_options,
            || build_cancel.is_cancelled(),
        );
        (canonical, built)
    })
    .await?;
    let outcome = match built {
        Err(RocksDbWalletError::ProjectionBuildCancelled) if cancel.is_cancelled() => {
            return Ok(None);
        }
        outcome => outcome?,
    };
    let report = outcome.report;
    drop(outcome.store);
    let wallet = RocksDbWalletStore::open_ready_for_following(
        &config.wallet_path,
        config.network,
        config.wallet_rocksdb_budget,
    )?;
    tracing::info!(
        target: "zinder::projector",
        event = "wallet_projection_construction_complete",
        height = report.source_position.tip.height.value(),
        chain_epoch = report.source_position.chain_epoch_id.value(),
        event_sequence = report.source_position.event_sequence,
        row_count = wallet_row_count(report.row_counts),
        projection_digest = %display_digest(&report.projection_digest.as_bytes()),
        build_seconds = report.phase_durations.total.as_secs_f64(),
        outpoint_sort_peak_temporary_file_bytes = report.outpoint_sort.peak_temporary_file_bytes,
        address_index_sort_peak_temporary_file_bytes =
            report.address_index_sort.peak_temporary_file_bytes,
        address_transaction_sort_peak_temporary_file_bytes =
            report.address_transaction_sort.peak_temporary_file_bytes,
        peak_temporary_file_bytes = report.peak_temporary_file_bytes(),
        "wallet projection constructed, cold-validated, and entering continuous following"
    );
    Ok(Some((canonical, wallet)))
}

/// Owns one wallet primary while it continuously reconciles to the canonical writer.
///
/// The handle remains following-only for its whole lifetime. A query process
/// must independently reopen the wallet at an exact admitted fence.
#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "the live projector keeps its fence, replay, and READY ordering visible in one ownership loop"
)]
async fn run_continuous_wallet_following(
    config: &config::ProjectorConfig,
    readiness: &Readiness,
    cancel: CancellationToken,
    canonical: RocksDbCanonicalSecondary,
    mut canonical_control: CanonicalWriterControlClient,
    mut wallet: RocksDbWalletFollowingStore,
    control: ProjectorControlTasks,
) -> Result<(), ProjectorError> {
    let mut canonical = CanonicalSecondarySlot(Some(canonical));
    let mut control = control.with_commit_wake(canonical_control.spawn_commit_wake(&cancel));
    let mut parked_lease = ParkedRetentionLeaseState::new(parked_following_lease_id(
        &wallet.database_identity()?,
        &config.wallet_path,
    ));
    wallet.record_resource_gauges();
    let wallet_height = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence())
        .source_position()
        .tip
        .height
        .value();
    let mut following_readiness = FollowingReadiness::for_wallet(readiness, wallet_height);
    let mut stall = WalletStall::at(wallet_height);
    let visibility = ChainTipVisibilityStage::ProjectorApplied.observe_from_now();
    loop {
        control.require_running(&cancel)?;
        if cancel.is_cancelled() {
            tracing::info!(
                target: "zinder::projector",
                event = "wallet_projection_following_cancelled",
                "stopping wallet following"
            );
            return Ok(());
        }

        let wallet_source =
            WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        let wallet_event_sequence = wallet_source.source_position().event_sequence;
        let Some(writer_fence) = timed_following_stage(
            FollowingStage::Converge,
            converge_on_writer_fence(
                &mut canonical,
                &mut canonical_control,
                &mut following_readiness,
                Some(wallet_event_sequence),
                Some(&mut stall),
                &cancel,
                config.fence_convergence_timeout,
            ),
        )
        .await?
        else {
            return Ok(());
        };
        let target_source = canonical_source_identity(writer_fence.secondary());
        let target_fence = canonical.get()?.event_fence();
        // A trailing secondary always holds events past the wallet, so only
        // an attested fence can equal the wallet's.
        if wallet_source == target_source {
            wallet.record_resource_gauges();
            let wallet_height = wallet_source.source_position().tip.height.value();
            following_readiness.caught_up(wallet_height);
            stall = WalletStall::at(wallet_height);
            if let Some(command) = control.next_command_or_poll(&cancel).await? {
                apply_projector_control_command(
                    config,
                    readiness,
                    target_fence,
                    &mut canonical_control,
                    &mut wallet,
                    command,
                )
                .await;
            } else if cancel.is_cancelled() {
                return Ok(());
            }
            continue;
        }
        if wallet_source.source_position().event_sequence
            >= target_source.source_position().event_sequence
        {
            return Err(ProjectorError::CanonicalEventPageInvalid {
                reason: "wallet and canonical event cursors diverged without a forward retained transition",
            });
        }

        following_readiness.trailing(
            wallet_source.source_position().tip.height.value(),
            writer_fence.writer_tip_height(),
        );
        let retained_events = match timed_following_stage(
            FollowingStage::EventPage,
            fetch_retained_event_page_to_target(
                &mut canonical_control,
                canonical.get()?,
                wallet_source,
                target_fence,
            ),
        )
        .await
        {
            Ok(RetainedEventPageValidation::Reconverge) => {
                if stall.outlasts_limit() {
                    stall
                        .reopen_secondary(
                            &mut canonical,
                            StalledPath::EventPage,
                            writer_fence.writer_tip_height(),
                        )
                        .await?;
                }
                if wait_for_follow_poll(&cancel).await {
                    return Ok(());
                }
                continue;
            }
            Ok(RetainedEventPageValidation::Events(events)) => events,
            Err(error) => return Err(rebuild_required_for_expired_cursor(error)),
        };
        let transition = timed_following_step(FollowingStage::Plan, || {
            plan_next_wallet_transition(canonical.get()?, &retained_events)
        })?;
        let reconciled_source = match timed_following_stage(
            FollowingStage::Apply,
            apply_wallet_transition_with_recovery(
                &mut wallet,
                &mut canonical,
                &mut canonical_control,
                wallet_source,
                transition,
                config,
                &cancel,
            ),
        )
        .await?
        {
            WalletTransitionOutcome::Applied(applied) => {
                let source = applied.source;
                visibility.observe_commit(
                    source.source_position().chain_epoch_id,
                    applied.committed_at,
                );
                // Readers can already see the transition; its log sync waits
                // until it is recorded, and before the retention lease that
                // protects its events is released.
                wallet.sync_published_transitions()?;
                clear_parked_retention_lease_after_advance(
                    &mut canonical_control,
                    &mut parked_lease,
                    source,
                    config.follow.parked_retention_lease_duration,
                )
                .await;
                source
            }
            WalletTransitionOutcome::Cancelled => return Ok(()),
            WalletTransitionOutcome::Reconverge => {
                if stall.outlasts_limit() {
                    stall
                        .reopen_secondary(
                            &mut canonical,
                            StalledPath::Apply,
                            writer_fence.writer_tip_height(),
                        )
                        .await?;
                }
                if wait_for_follow_poll(&cancel).await {
                    return Ok(());
                }
                continue;
            }
            WalletTransitionOutcome::Refused(refused) => {
                match Box::pin(park_on_refused_transition(
                    config,
                    readiness,
                    &cancel,
                    &mut canonical,
                    &mut canonical_control,
                    &mut control,
                    &mut parked_lease,
                    wallet_source,
                    &refused,
                    writer_fence.writer_tip_height(),
                ))
                .await?
                {
                    ParkedFollowing::Cancelled => return Ok(()),
                    ParkedFollowing::TransitionChanged => {
                        stall = WalletStall::at(wallet_source.source_position().tip.height.value());
                        continue;
                    }
                }
            }
        };
        let wallet_height = reconciled_source.source_position().tip.height.value();
        following_readiness.wallet_advanced(wallet_height);
        stall = WalletStall::at(wallet_height);
    }
}

fn lease_expiry(now: UnixTimestampMillis, duration: Duration) -> UnixTimestampMillis {
    let duration_millis = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
    UnixTimestampMillis::new(now.value().saturating_add(duration_millis))
}

async fn clear_parked_retention_lease_after_advance(
    canonical_control: &mut CanonicalWriterControlClient,
    parked_lease: &mut ParkedRetentionLeaseState,
    reconciled_source: WalletCanonicalSourceIdentity,
    lease_duration: Duration,
) {
    if let Some(held_lease) = parked_lease.held.take() {
        parked_lease.clear_persisted_on_advance = false;
        if let Err(error) = canonical_control.release_retention_lease(&held_lease).await {
            tracing::warn!(
                target: "zinder::projector",
                %error,
                "best-effort release of parked retention lease failed after wallet advanced"
            );
        }
        return;
    }
    if !parked_lease.clear_persisted_on_advance {
        return;
    }
    parked_lease.clear_persisted_on_advance = false;
    let position = reconciled_source.source_position();
    let ephemeral_lease = CanonicalRetentionLease::new(
        parked_lease.lease_id,
        position.chain_epoch_id.value(),
        position.event_cursor.as_bytes().to_vec(),
        lease_expiry(UnixTimestampMillis::now(), lease_duration),
    );
    match canonical_control
        .acquire_retention_lease(ephemeral_lease)
        .await
    {
        Ok(reclaimed) => {
            if let Err(error) = canonical_control.release_retention_lease(&reclaimed).await {
                tracing::warn!(
                    target: "zinder::projector",
                    %error,
                    "best-effort release of reclaimed parked retention lease failed after wallet advanced"
                );
            }
        }
        Err(CanonicalWriterControlError::Status(status))
            if status.code() == tonic::Code::Unimplemented => {}
        Err(error) => {
            tracing::warn!(
                target: "zinder::projector",
                %error,
                "best-effort cleanup of any persisted parked retention lease failed after wallet advanced"
            );
        }
    }
}

/// Private capture-control task state owned for the same lifetime as the
/// following wallet primary. The adapter cannot mutate storage directly; it
/// can only submit one command to this owner loop.
struct ProjectorControlTasks {
    commands: Option<mpsc::Receiver<ProjectorControlCommand>>,
    server: Option<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
    /// Ends the wait for the next poll when the writer announces a commit.
    commit_wake: ChainEventWake,
}

impl ProjectorControlTasks {
    async fn start(
        config: &zinder_runtime::ResolvedProjectorControl,
        cancel: &CancellationToken,
    ) -> Result<Self, ProjectorError> {
        let Some(listen_addr) = config.listen_addr else {
            return Ok(Self::disabled());
        };
        let start_api = StartupPhase::StartApi.start();
        let bound = Self::bind(config, listen_addr, cancel).await;
        finish_startup_phase(start_api, bound)
    }

    async fn bind(
        config: &zinder_runtime::ResolvedProjectorControl,
        listen_addr: std::net::SocketAddr,
        cancel: &CancellationToken,
    ) -> Result<Self, ProjectorError> {
        let Some(bearer_token) = config.bearer_token.clone() else {
            return Err(ProjectorError::ProjectorControlTokenMissing);
        };
        let listener = tokio::net::TcpListener::bind(listen_addr)
            .await
            .map_err(|source| ProjectorError::ProjectorControlBind {
                address: listen_addr,
                source,
            })?;
        let (handle, commands) = projector_control_channel();
        let adapter = ProjectorControlGrpcAdapter::new(handle, bearer_token);
        let server_cancel = cancel.clone();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(adapter.into_server())
                .serve_with_incoming_shutdown(
                    tonic::transport::server::TcpIncoming::from(listener).with_nodelay(Some(true)),
                    server_cancel.cancelled_owned(),
                )
                .await
        });
        Ok(Self {
            commands: Some(commands),
            server: Some(server),
            commit_wake: ChainEventWake::none(),
        })
    }

    /// Returns tasks without an owner-control listener, which only pace the
    /// follow loop's polling.
    const fn disabled() -> Self {
        Self {
            commands: None,
            server: None,
            commit_wake: ChainEventWake::none(),
        }
    }

    /// Ends each wait for the next follow poll as soon as `commit_wake`
    /// announces a writer commit. The poll interval stays the fallback.
    #[must_use]
    fn with_commit_wake(mut self, commit_wake: ChainEventWake) -> Self {
        self.commit_wake = commit_wake;
        self
    }

    fn require_running(&self, cancel: &CancellationToken) -> Result<(), ProjectorError> {
        if !cancel.is_cancelled()
            && self
                .server
                .as_ref()
                .is_some_and(tokio::task::JoinHandle::is_finished)
        {
            return Err(ProjectorError::ProjectorControlStopped);
        }
        Ok(())
    }

    async fn next_command_or_poll(
        &mut self,
        cancel: &CancellationToken,
    ) -> Result<Option<ProjectorControlCommand>, ProjectorError> {
        let (Some(commands), Some(server)) = (self.commands.as_mut(), self.server.as_mut()) else {
            tokio::select! {
                _cancelled = wait_for_follow_poll(cancel) => {}
                () = self.commit_wake.announced() => {}
            }
            return Ok(None);
        };
        tokio::select! {
            () = cancel.cancelled() => Ok(None),
            command = commands.recv() => Ok(command),
            server_outcome = server => {
                let server_outcome = server_outcome?;
                if cancel.is_cancelled() {
                    return Ok(None);
                }
                match server_outcome {
                    Ok(()) => Err(ProjectorError::ProjectorControlStopped),
                    Err(error) => Err(ProjectorError::ProjectorControlServer(error)),
                }
            },
            () = tokio::time::sleep(FOLLOW_POLL_INTERVAL) => Ok(None),
            () = self.commit_wake.announced() => Ok(None),
        }
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "the wallet-owner command boundary keeps capture state and its sole mutable owners explicit"
)]
async fn apply_projector_control_command(
    config: &config::ProjectorConfig,
    readiness: &Readiness,
    expected_fence: CanonicalEventFence,
    canonical_control: &mut CanonicalWriterControlClient,
    wallet: &mut RocksDbWalletFollowingStore,
    command: ProjectorControlCommand,
) {
    match command {
        ProjectorControlCommand::CreateStateBundleCapture { request, reply } => {
            readiness.set(ReadinessState::syncing(
                None,
                None,
                Some(wallet.ready_evidence().source_position.tip.height.value()),
            ));
            let capture_outcome =
                capture_state_bundle(config, canonical_control, wallet, request, expected_fence)
                    .await;
            let _reply_sent = reply.send(capture_outcome);
        }
    }
}

async fn capture_state_bundle(
    config: &config::ProjectorConfig,
    canonical_control: &mut CanonicalWriterControlClient,
    wallet: &mut RocksDbWalletFollowingStore,
    request: CreateStateBundleCaptureRequest,
    expected_fence: CanonicalEventFence,
) -> Result<CreateStateBundleCaptureResponse, tonic::Status> {
    let paths = match prepare_state_bundle_capture(
        &config.projector_control.checkpoint_staging_root,
        &request.candidate_id,
    ) {
        Ok(paths) => paths,
        Err(StateBundleError::TargetExists { path }) if request.reuse_completed => {
            return projector_control::read_capture_receipt(
                &path,
                &request.candidate_id,
                config.network,
                None,
            )
            .map(|(receipt, _)| receipt)
            .map_err(|error| tonic::Status::failed_precondition(error.to_string()));
        }
        Err(error) => return Err(state_bundle_status(&error)),
    };
    let response = canonical_control
        .create_owner_checkpoint(
            request.candidate_id,
            paths.staging_root_binding().to_vec(),
            expected_writer_fence(expected_fence),
        )
        .await
        .map_err(|error| tonic::Status::failed_precondition(error.to_string()))?;
    let evidence = CanonicalCheckpointAdmissionEvidence::try_from(response)
        .map_err(|error| state_bundle_status(&error))?;
    let re_admitted_response = canonical_control
        .readmit_owner_checkpoint(
            evidence.candidate_id().to_owned(),
            paths.staging_root_binding().to_vec(),
            evidence.visible_fence(),
            evidence.database_identity().to_vec(),
        )
        .await
        .map_err(|error| tonic::Status::failed_precondition(error.to_string()))?;
    let re_admitted = CanonicalCheckpointAdmissionEvidence::try_from(re_admitted_response)
        .map_err(|error| state_bundle_status(&error))?;
    evidence
        .verify_exact_readmission(&re_admitted)
        .map_err(|error| state_bundle_status(&error))?;
    let manifest =
        complete_state_bundle_capture(&paths, &evidence, wallet, config.wallet_rocksdb_budget)
            .map_err(|error| state_bundle_status(&error))?;
    projector_control::read_capture_receipt(
        paths.root(),
        paths.candidate_id(),
        config.network,
        Some(&manifest),
    )
    .map(|(receipt, _)| receipt)
    .map_err(|error| tonic::Status::failed_precondition(error.to_string()))
}

fn state_bundle_status(error: &StateBundleError) -> tonic::Status {
    tracing::warn!(
        target: "zinder::projector",
        %error,
        "state-bundle capture refused"
    );
    tonic::Status::failed_precondition(error.to_string())
}

/// Brings the wallet store to this binary's schema, then opens the canonical
/// secondary. Returns `None` when cancellation ended either.
///
/// The wallet's steps need only the wallet itself, so they run before the
/// projector waits for the canonical writer.
async fn open_storage(
    config: &config::ProjectorConfig,
    reorg_policy: CanonicalReorgPolicy,
    cancel: &CancellationToken,
) -> Result<Option<RocksDbCanonicalSecondary>, ProjectorError> {
    if !upgrade_rocksdb_wallet(config, cancel).await? {
        return Ok(None);
    }
    open_raised_canonical(config, reorg_policy, cancel).await
}

/// Runs the wallet store's pending schema steps before anything opens it.
///
/// The steps run on a blocking thread, so the operational endpoint keeps
/// answering. Cancellation stops them at the next batch and returns `false`,
/// and the next start continues from the journal. A wallet without a pending
/// step is left as it is.
async fn upgrade_rocksdb_wallet(
    config: &config::ProjectorConfig,
    cancel: &CancellationToken,
) -> Result<bool, ProjectorError> {
    let stop = cancel.child_token();
    let _stop_on_drop = stop.clone().drop_guard();
    let wallet_path = config.wallet_path.clone();
    let (network, resource_budget) = (config.network, config.wallet_rocksdb_budget);
    let upgrade = tokio::task::spawn_blocking(move || {
        RocksDbWalletStore::upgrade_schema(&wallet_path, network, resource_budget, || {
            stop.is_cancelled()
        })
    })
    .await??;
    Ok(!matches!(upgrade, zinder_store::SchemaUpgrade::Stopped))
}

/// Opens the wallet this projector left READY, or removes the build it left
/// unfinished.
///
/// [`RocksDbWalletStore::open_resumable`] decides which. It removes only a
/// wallet whose header records an unfinished build. A finished wallet that
/// awaits a schema step ends startup with the wallet untouched.
fn open_resumable_wallet(
    config: &config::ProjectorConfig,
    canonical_reorg_policy: CanonicalReorgPolicy,
) -> Result<Option<RocksDbWalletFollowingStore>, ProjectorError> {
    let resumable = RocksDbWalletStore::open_resumable(
        &config.wallet_path,
        config.network,
        config.wallet_rocksdb_budget,
    )?;
    match resumable {
        ResumableWallet::Ready(wallet) => {
            let mut wallet = *wallet;
            raise_wallet_reorg_depth(&mut wallet, canonical_reorg_policy)?;
            Ok(Some(wallet))
        }
        ResumableWallet::Absent => Ok(None),
        ResumableWallet::UnfinishedBuildDiscarded => {
            tracing::info!(
                target: "zinder::projector",
                event = "wallet_projection_unpublished_build_discarded",
                "discarded an unpublished wallet build; constructing again from the current canonical fence"
            );
            Ok(None)
        }
    }
}

/// Binds a resumed wallet's undo depth to the canonical effective window,
/// which canonical admission already matched against this projector's
/// configured window.
fn raise_wallet_reorg_depth(
    wallet: &mut RocksDbWalletFollowingStore,
    canonical_reorg_policy: CanonicalReorgPolicy,
) -> Result<(), ProjectorError> {
    let previous_depth = wallet.supported_reorg_depth();
    let reorg_window_blocks = canonical_reorg_policy.reorg_window_blocks();
    wallet.raise_supported_reorg_depth(reorg_window_blocks)?;
    if previous_depth != reorg_window_blocks {
        wallet.record_resource_gauges();
        tracing::info!(
            target: "zinder::projector",
            event = "wallet_projection_reorg_depth_raised",
            previous_supported_reorg_depth = previous_depth,
            supported_reorg_depth = reorg_window_blocks,
            "raised the wallet's supported reorg depth to the canonical window; retained undo rows grow with new blocks"
        );
    }
    Ok(())
}

#[derive(Debug)]
enum WalletTransitionOutcome {
    Applied(AppliedWalletTransition),
    Cancelled,
    Reconverge,
    Refused(Box<RefusedTransition>),
}

fn wallet_transition_outcome(
    transition: &NextWalletTransition,
    outcome: Result<Option<AppliedWalletTransition>, ProjectorError>,
) -> Result<WalletTransitionOutcome, ProjectorError> {
    match outcome {
        Ok(Some(applied)) => Ok(WalletTransitionOutcome::Applied(applied)),
        Ok(None) => Ok(WalletTransitionOutcome::Cancelled),
        Err(ProjectorError::WalletTransitionLogicalByteLimit {
            limit_bytes,
            required_bytes,
        }) => Ok(WalletTransitionOutcome::Refused(Box::new(
            RefusedTransition {
                resulting_fence: transition.resulting_fence(),
                first_event: transition.first_event()?,
                limit_bytes,
                required_bytes,
            },
        ))),
        Err(error) => Err(error),
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "the retry reuses the wallet cursor and writer control client"
)]
async fn apply_wallet_transition_with_recovery(
    wallet: &mut RocksDbWalletFollowingStore,
    canonical: &mut CanonicalSecondarySlot,
    control: &mut CanonicalWriterControlClient,
    wallet_source: WalletCanonicalSourceIdentity,
    transition: NextWalletTransition,
    config: &config::ProjectorConfig,
    cancel: &CancellationToken,
) -> Result<WalletTransitionOutcome, ProjectorError> {
    let mut apply = |canonical: &RocksDbCanonicalSecondary, transition: &NextWalletTransition| {
        wallet_transition_outcome(
            transition,
            apply_next_wallet_transition(
                wallet,
                canonical,
                wallet_source,
                transition,
                config.reorg_window_blocks,
                config.follow.max_transition_logical_bytes,
                cancel,
            ),
        )
    };
    let initial_attempt = apply(canonical.get()?, &transition);
    let Err(
        ProjectorError::CanonicalStore(CanonicalStoreError::MissingLiveTailReplay { height })
        | ProjectorError::WalletStore(RocksDbWalletError::CanonicalReplay {
            source: CanonicalStoreError::MissingLiveTailReplay { height },
        }),
    ) = &initial_attempt
    else {
        return initial_attempt;
    };
    recover_wallet_transition(
        canonical,
        control,
        wallet_source,
        config,
        cancel,
        *height,
        apply,
    )
    .await
}

#[allow(
    clippy::too_many_arguments,
    reason = "recovery needs the unchanged wallet cursor and the single retry"
)]
async fn recover_wallet_transition(
    canonical: &mut CanonicalSecondarySlot,
    control: &mut CanonicalWriterControlClient,
    wallet_source: WalletCanonicalSourceIdentity,
    config: &config::ProjectorConfig,
    cancel: &CancellationToken,
    height: BlockHeight,
    apply: impl FnOnce(
        &RocksDbCanonicalSecondary,
        &NextWalletTransition,
    ) -> Result<WalletTransitionOutcome, ProjectorError>,
) -> Result<WalletTransitionOutcome, ProjectorError> {
    let deadline = tokio::time::Instant::now() + config.fence_convergence_timeout;
    if !reopen_secondary_until(canonical, config, cancel, deadline, move |secondary| {
        secondary.reopen_after_missing_live_tail(height)
    })
    .await?
    {
        return Ok(WalletTransitionOutcome::Cancelled);
    }
    let canonical = canonical.get()?;
    let transition = tokio::select! {
        biased;
        () = cancel.cancelled() => return Ok(WalletTransitionOutcome::Cancelled),
        () = tokio::time::sleep_until(deadline) => return Err(secondary_recovery_timed_out(config)),
        prepared = prepare_reopened_transition(control, canonical, wallet_source) => prepared?,
    };
    let Some(transition) = transition else {
        return Ok(WalletTransitionOutcome::Reconverge);
    };
    apply(canonical, &transition)
}

async fn prepare_reopened_transition(
    control: &mut CanonicalWriterControlClient,
    canonical: &RocksDbCanonicalSecondary,
    wallet_source: WalletCanonicalSourceIdentity,
) -> Result<Option<NextWalletTransition>, ProjectorError> {
    attest_reopened_secondary(control, canonical).await?;
    let page = fetch_retained_event_page_to_target(
        control,
        canonical,
        wallet_source,
        canonical.event_fence(),
    )
    .await
    .map_err(rebuild_required_for_expired_cursor)?;
    let RetainedEventPageValidation::Events(events) = page else {
        return Ok(None);
    };
    plan_next_wallet_transition(canonical, &events).map(Some)
}

fn secondary_slot_empty() -> ProjectorError {
    ProjectorError::CanonicalEventPageInvalid {
        reason: "the canonical secondary ownership slot is empty",
    }
}

struct CanonicalSecondarySlot(Option<RocksDbCanonicalSecondary>);

/// A wallet transition the projector applied and verified.
#[derive(Clone, Copy, Debug)]
struct AppliedWalletTransition {
    /// The canonical source the wallet reached.
    source: WalletCanonicalSourceIdentity,
    /// When the writer created the epoch the wallet reached, as the apply
    /// already read it to find the resulting settled tip.
    committed_at: UnixTimestampMillis,
}

impl CanonicalSecondarySlot {
    fn get(&self) -> Result<&RocksDbCanonicalSecondary, ProjectorError> {
        self.0.as_ref().ok_or_else(secondary_slot_empty)
    }

    fn take(&mut self) -> Result<RocksDbCanonicalSecondary, ProjectorError> {
        self.0.take().ok_or_else(secondary_slot_empty)
    }

    fn restore(&mut self, canonical: RocksDbCanonicalSecondary) {
        self.0 = Some(canonical);
    }
}

fn secondary_recovery_timed_out(config: &config::ProjectorConfig) -> ProjectorError {
    CanonicalStoreError::AdmissionRefused {
        path: config.canonical_path.clone(),
        reason: "canonical secondary recovery timed out".to_owned(),
    }
    .into()
}

enum ReopenWait {
    Completed,
    Cancelled,
    TimedOut,
}

async fn reopen_secondary_until(
    canonical: &mut CanonicalSecondarySlot,
    config: &config::ProjectorConfig,
    cancel: &CancellationToken,
    deadline: tokio::time::Instant,
    reopen: impl FnOnce(&mut RocksDbCanonicalSecondary) -> Result<(), CanonicalStoreError>
    + Send
    + 'static,
) -> Result<bool, ProjectorError> {
    if cancel.is_cancelled() {
        return Ok(false);
    }
    let mut secondary = canonical.take()?;
    let mut reopen_handle = tokio::task::spawn_blocking(move || {
        let opened = reopen(&mut secondary);
        (secondary, opened)
    });
    let (wait, joined) = tokio::select! {
        biased;
        () = cancel.cancelled() => (ReopenWait::Cancelled, reopen_handle.await),
        () = tokio::time::sleep_until(deadline) => (ReopenWait::TimedOut, reopen_handle.await),
        joined = &mut reopen_handle => (ReopenWait::Completed, joined),
    };
    let (secondary, opened) = joined?;
    canonical.restore(secondary);
    match wait {
        ReopenWait::Completed => {
            opened?;
            Ok(true)
        }
        ReopenWait::Cancelled => Ok(false),
        ReopenWait::TimedOut => Err(secondary_recovery_timed_out(config)),
    }
}

async fn attest_reopened_secondary(
    control: &mut CanonicalWriterControlClient,
    canonical: &RocksDbCanonicalSecondary,
) -> Result<(), ProjectorError> {
    let fence = expected_writer_fence(canonical.event_fence());
    let status = control.writer_status().await?;
    match classify_reopened_writer_status(
        &status,
        canonical.network(),
        &fence,
        canonical.network_upgrade_schedule(),
    )? {
        CanonicalFenceRelation::Matches => Ok(()),
        CanonicalFenceRelation::Diverged(error) => {
            Err(ProjectorError::CanonicalFenceDiverged(error))
        }
        CanonicalFenceRelation::SecondaryBehind(_) => {
            // WriterStatus proves ordering. A retained event proves the exact
            // reopened fence when the writer has already moved past it.
            let cursor = CanonicalEventCursor::at(fence.event_sequence.saturating_sub(1))?;
            let page = control.event_page(&cursor.as_bytes(), 1).await?;
            let continues_status = page
                .writer_fence
                .as_ref()
                .zip(status.fence.as_ref())
                .is_some_and(|(page_fence, status_fence)| {
                    !matches!(
                        compare_canonical_writer_fences(page_fence, status_fence),
                        CanonicalFenceRelation::Diverged(_)
                    )
                });
            if !continues_status
                || !matches!(
                    page.events.as_slice(),
                    [event] if event.resulting_fence.as_ref() == Some(&fence)
                )
            {
                return Err(ProjectorError::CanonicalEventPageInvalid {
                    reason: "writer did not attest the reopened secondary fence",
                });
            }
            Ok(())
        }
    }
}

fn classify_reopened_writer_status(
    status: &zinder_proto::v1::ingest::CanonicalWriterStatusResponse,
    network: zinder_core::Network,
    fence: &zinder_proto::v1::ingest::CanonicalWriterFence,
    schedule: Option<&CanonicalActivationSchedule>,
) -> Result<CanonicalFenceRelation, ProjectorError> {
    if !writer_attests_network_upgrade_schedule(status, schedule) {
        return Err(ProjectorError::CanonicalEventPageInvalid {
            reason: "writer did not attest the reopened secondary's network upgrade schedule",
        });
    }
    Ok(classify_canonical_writer_fence(status, network, fence))
}

/// Executes one next retained-event transition.
///
/// Append-only lag progresses one event at a time. Only a run whose
/// intermediate results were overwritten by a later reorg becomes one direct
/// rollback-and-replay publication.
#[allow(
    clippy::too_many_arguments,
    reason = "the transition execution keeps its source, replay, byte budget, and cancellation fence explicit"
)]
fn apply_next_wallet_transition(
    wallet: &mut RocksDbWalletFollowingStore,
    canonical: &RocksDbCanonicalSecondary,
    wallet_source: WalletCanonicalSourceIdentity,
    transition: &NextWalletTransition,
    supported_reorg_depth: u32,
    max_logical_bytes: std::num::NonZeroU64,
    cancel: &CancellationToken,
) -> Result<Option<AppliedWalletTransition>, ProjectorError> {
    let transition_fence = transition.resulting_fence();
    let (resulting_settled_tip, committed_at) =
        resulting_epoch_for_transition(canonical, transition)?;
    let expected_result =
        wallet_source_identity_from_fence(transition_fence, resulting_settled_tip);
    let (transition_result, replay_open) = match transition {
        NextWalletTransition::ApplyOne(event) => {
            let replay_range = event.committed_range();
            require_bounded_reconciliation_replay(replay_range)?;
            let (replay_rows, replay_open) = open_timed_replay_scan(canonical, replay_range)?;
            let applied = wallet.apply_canonical_event_range_cancellable(
                wallet_source,
                *event,
                transition_fence,
                resulting_settled_tip,
                max_logical_bytes,
                replay_rows,
                || cancel.is_cancelled(),
            );
            (applied, replay_open)
        }
        NextWalletTransition::ReconcileOverwritten { events, .. } => {
            let common_ancestor = discover_common_ancestor(
                wallet,
                canonical,
                transition_fence,
                supported_reorg_depth,
            )?;
            let (rollback_range, replay_range) = reconciliation_ranges(
                wallet_source.source_position().tip,
                common_ancestor,
                transition_fence.visible_tip(),
            )?;
            require_bounded_reconciliation_replay(replay_range)?;
            let (replay_rows, replay_open) = open_timed_replay_scan(canonical, replay_range)?;
            let reconciled = wallet.reconcile_canonical_event_sequence_cancellable(
                wallet_source,
                events,
                transition_fence,
                resulting_settled_tip,
                rollback_range,
                replay_range,
                max_logical_bytes,
                replay_rows,
                || cancel.is_cancelled(),
            );
            (reconciled, replay_open)
        }
    };
    match transition_result {
        Ok(()) => record_applied_transition(wallet, replay_open),
        Err(zinder_wallet_rocksdb::RocksDbWalletError::ProjectionTransitionCancelled)
            if cancel.is_cancelled() =>
        {
            return Ok(None);
        }
        Err(error) => return Err(error.into()),
    }
    let observed = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
    if observed != expected_result {
        return Err(ProjectorError::CanonicalEventPageInvalid {
            reason: "wallet transition returned a source fence different from the authenticated retained-event result",
        });
    }
    let position = observed.source_position();
    tracing::info!(
        target: "zinder::projector",
        event = "wallet_projection_following_applied",
        process_id = std::process::id(),
        chain_epoch = position.chain_epoch_id.value(),
        event_sequence = position.event_sequence,
        visible_height = position.tip.height.value(),
        visible_tip_hash = ?position.tip.hash,
        sequence_digest = ?observed.source_sequence_digest().as_bytes(),
        "applied and verified the following wallet fence"
    );
    Ok(Some(AppliedWalletTransition {
        source: observed,
        committed_at,
    }))
}

/// Histogram of the wall time of each step of continuous wallet following.
const FOLLOWING_STAGE_DURATION_METRIC: &str =
    "zinder_wallet_projector_following_stage_duration_seconds";

/// One step of a continuous-following iteration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FollowingStage {
    /// Converging the canonical secondary on the writer's fence, including
    /// its writer status read and catch-up rounds.
    Converge,
    /// Reading and validating the retained event page past the wallet.
    EventPage,
    /// Planning the next wallet transition from the page.
    Plan,
    /// Applying and verifying a planned transition.
    Apply,
}

impl FollowingStage {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Converge => "converge",
            Self::EventPage => "event_page",
            Self::Plan => "plan",
            Self::Apply => "apply",
        }
    }
}

fn record_following_stage(stage: FollowingStage, started: Instant) {
    metrics::histogram!(FOLLOWING_STAGE_DURATION_METRIC, "stage" => stage.as_str())
        .record(started.elapsed());
}

/// Runs `step` and records its wall time as `stage`, whatever it returns,
/// like [`timed_following_stage`] for a step that does not wait.
fn timed_following_step<T>(stage: FollowingStage, step: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let output = step();
    record_following_stage(stage, started);
    output
}

/// Awaits `step` and records its wall time as `stage`, whatever it returns,
/// so retries, refusals, and errors count toward the stage too.
async fn timed_following_stage<F: std::future::Future>(
    stage: FollowingStage,
    step: F,
) -> F::Output {
    let started = Instant::now();
    let output = step.await;
    record_following_stage(stage, started);
    output
}

/// Histogram of the wall time of each step of one applied wallet transition.
const TRANSITION_STEP_DURATION_METRIC: &str =
    "zinder_wallet_projector_wallet_transition_step_duration_seconds";

/// Histogram of the durable point reads one applied wallet transition made.
const TRANSITION_POINT_READS_METRIC: &str = "zinder_wallet_projector_wallet_transition_point_reads";

/// One step inside an applied wallet transition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TransitionStep {
    /// Opening the canonical replay scan for the transition's range.
    ReplayOpen,
    /// Planning the transition, from its start until its write batch is
    /// built, waiting on replay rows included.
    Plan,
    /// The part of planning spent waiting on canonical replay rows.
    ReplayRead,
    /// Re-reading the wallet control right before the write.
    Admission,
    /// The synchronous write of the batch.
    Write,
    /// Reading the published control back after the write.
    Readback,
    /// Sampling the wallet store's resource gauges after the transition.
    ResourceGauges,
}

impl TransitionStep {
    const fn as_str(self) -> &'static str {
        match self {
            Self::ReplayOpen => "replay_open",
            Self::Plan => "plan",
            Self::ReplayRead => "replay_read",
            Self::Admission => "admission",
            Self::Write => "write",
            Self::Readback => "readback",
            Self::ResourceGauges => "resource_gauges",
        }
    }
}

/// Opens the canonical replay scan of `range` and returns how long the open
/// took, which is recorded only once the transition is applied.
fn open_timed_replay_scan(
    canonical: &RocksDbCanonicalSecondary,
    range: BlockHeightRange,
) -> Result<(CanonicalReplayRangeScan<'_>, Duration), CanonicalStoreError> {
    let started = Instant::now();
    let rows = canonical.scan_canonical_replay_range(range)?;
    Ok((rows, started.elapsed()))
}

/// Records the steps of the transition `wallet` just applied, its replay
/// open included, then samples its resource gauges, timing that too.
fn record_applied_transition(wallet: &RocksDbWalletFollowingStore, replay_open: Duration) {
    record_transition_step(TransitionStep::ReplayOpen, replay_open);
    if let Some(footprint) = wallet.last_transition_footprint() {
        record_transition_footprint(&footprint);
    }
    let started = Instant::now();
    wallet.record_resource_gauges();
    record_transition_step(TransitionStep::ResourceGauges, started.elapsed());
}

fn record_transition_step(step: TransitionStep, elapsed: Duration) {
    metrics::histogram!(TRANSITION_STEP_DURATION_METRIC, "step" => step.as_str()).record(elapsed);
}

fn record_transition_footprint(footprint: &zinder_wallet_rocksdb::WalletTransitionFootprint) {
    record_transition_step(TransitionStep::Plan, footprint.plan_duration);
    record_transition_step(TransitionStep::ReplayRead, footprint.replay_read_duration);
    record_transition_step(TransitionStep::Admission, footprint.admission_duration);
    record_transition_step(TransitionStep::Write, footprint.write_duration);
    record_transition_step(TransitionStep::Readback, footprint.readback_duration);
    #[allow(
        clippy::cast_precision_loss,
        reason = "a histogram of point reads needs no precision beyond 2^53"
    )]
    metrics::histogram!(TRANSITION_POINT_READS_METRIC).record(footprint.durable_point_reads as f64);
}

/// The settled tip and creation time of the epoch a transition results in.
fn resulting_epoch_for_transition(
    canonical: &RocksDbCanonicalSecondary,
    transition: &NextWalletTransition,
) -> Result<(BlockId, UnixTimestampMillis), ProjectorError> {
    let event =
        match transition {
            NextWalletTransition::ApplyOne(event) => *event,
            NextWalletTransition::ReconcileOverwritten { events, .. } => events
                .last()
                .copied()
                .ok_or(ProjectorError::CanonicalEventPageInvalid {
                    reason: "collapsed reconciliation has no final retained event",
                })?,
        };
    let epoch = canonical.chain_epoch_at(event.resulting_epoch_id())?;
    Ok((
        BlockId::new(epoch.settled_tip_height, epoch.settled_tip_hash),
        epoch.created_at,
    ))
}

async fn wait_for_follow_poll(cancel: &CancellationToken) -> bool {
    tokio::select! {
        () = cancel.cancelled() => true,
        () = tokio::time::sleep(FOLLOW_POLL_INTERVAL) => false,
    }
}

/// Where the canonical secondary stands against the writer after
/// convergence.
#[derive(Clone, Copy, Debug)]
enum WriterFence {
    /// The writer attests the secondary's exact fence.
    Attested(CanonicalStoreReadyEvidence),
    /// The writer has moved past the secondary, which still holds retained
    /// events past the wallet. Each of them is authenticated against the
    /// writer's retained-event page before the wallet applies it.
    Trailing {
        secondary: CanonicalStoreReadyEvidence,
        writer_tip_height: u32,
    },
}

impl WriterFence {
    const fn secondary(&self) -> &CanonicalStoreReadyEvidence {
        match self {
            Self::Attested(secondary) | Self::Trailing { secondary, .. } => secondary,
        }
    }

    const fn writer_tip_height(&self) -> u32 {
        match self {
            Self::Attested(secondary) => secondary.visible_tip.height.value(),
            Self::Trailing {
                writer_tip_height, ..
            } => *writer_tip_height,
        }
    }
}

/// Opens the canonical secondary, waiting out a writer that has yet to raise
/// the store's reorg window.
///
/// `zinder serve` starts the projector once the writer's control port
/// accepts connections, which is before the writer has reopened its store. A
/// writer restarted with a larger window raises the store's window at the end
/// of that reopen and answers writer status only afterwards. A refusal that
/// the raise resolves therefore retries until the writer first answers, and a
/// refusal after that answer is final, like every other failure. Returns
/// `None` when `cancel` fires first.
async fn open_raised_canonical(
    config: &config::ProjectorConfig,
    reorg_policy: CanonicalReorgPolicy,
    cancel: &CancellationToken,
) -> Result<Option<RocksDbCanonicalSecondary>, ProjectorError> {
    let mut writer_control = None;
    let mut writer_answered = false;
    loop {
        let refusal = match open_canonical_secondary(config, reorg_policy, cancel) {
            Err(error)
                if !writer_answered
                    && matches!(
                        &error,
                        ProjectorError::CanonicalSecondaryOpen { source, .. }
                            if source.awaits_reorg_window_raise()
                    ) =>
            {
                error
            }
            outcome => return outcome,
        };
        let control = if let Some(control) = &mut writer_control {
            control
        } else {
            tracing::info!(
                target: "zinder::projector",
                event = "projector_waiting_for_reorg_window_raise",
                error = %refusal,
                "canonical store has not been raised to the configured reorg window; waiting for the writer to answer"
            );
            let Some(control) = CanonicalWriterControlClient::connect_at_startup(
                &config.ingest_control_addr,
                config.ingest_control_bearer_token.as_ref(),
                config.projector_control.bearer_token.as_ref(),
                cancel,
            )
            .await?
            else {
                return Ok(None);
            };
            writer_control.insert(control)
        };
        // A writer that answers has finished revising store control, so the
        // next open is final.
        writer_answered = tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(None),
            status = control.writer_status() => status.is_ok(),
        };
        if !writer_answered {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(None),
                () = tokio::time::sleep(REORG_WINDOW_RAISE_RETRY_INTERVAL) => {}
            }
        }
    }
}

/// Opens a canonical secondary that adopts the schedule bound to READY.
fn open_canonical_secondary(
    config: &config::ProjectorConfig,
    reorg_policy: CanonicalReorgPolicy,
    cancel: &CancellationToken,
) -> Result<Option<RocksDbCanonicalSecondary>, ProjectorError> {
    if cancel.is_cancelled() {
        return Ok(None);
    }
    zinder_store::store_directory::create_directory_all_durably(&config.canonical_secondary_path)
        .map_err(|error| ProjectorError::CanonicalSecondaryDirectoryCreate {
        path: error.path,
        source: error.source,
    })?;
    let resources = SharedSecondaryResources::new(config.canonical_rocksdb_budget);
    let canonical = RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
        &config.canonical_path,
        &config.canonical_secondary_path,
        config.network,
        config.canonical_requirements(),
        reorg_policy,
        &resources,
    )
    .map_err(|source| ProjectorError::CanonicalSecondaryOpen {
        primary_path: config.canonical_path.clone(),
        secondary_path: config.canonical_secondary_path.clone(),
        source,
    })?;
    Ok(Some(canonical))
}

/// Converges the canonical secondary on the writer, returning `None` when
/// `cancel` fires first.
///
/// With `wallet_event_sequence`, a round whose caught-up secondary holds
/// events past the wallet ends convergence even while the writer is ahead,
/// so a burst of blocks cannot keep the wallet from advancing. Without it the
/// writer must attest the secondary's exact fence. A deadline that passes
/// reports the secondary as stale and starts another attempt.
///
/// With `stall`, a secondary that keeps trailing a writer that answers is
/// opened again once the stall outlasts its limit.
#[allow(
    clippy::too_many_arguments,
    reason = "convergence keeps the secondary, writer client, readiness owner, wallet position, stall, cancellation, and deadline explicit"
)]
async fn converge_on_writer_fence(
    canonical: &mut CanonicalSecondarySlot,
    control: &mut CanonicalWriterControlClient,
    readiness: &mut FollowingReadiness,
    wallet_event_sequence: Option<u64>,
    stall: Option<&mut WalletStall>,
    cancel: &CancellationToken,
    timeout: Duration,
) -> Result<Option<WriterFence>, ProjectorError> {
    let network = canonical.get()?.network();
    let mut probe = LiveWriterFenceProbe {
        canonical,
        control,
        readiness,
        wallet_event_sequence,
        stall,
        timeout,
        last_lag: None,
        last_round_lag: None,
    };
    let outcome = converge_without_deadline_exit(
        &mut probe,
        network,
        CanonicalFenceConvergencePolicy {
            timeout,
            max_attempts: None,
            initial_delay: CANONICAL_FENCE_CONVERGENCE_INITIAL_DELAY,
            max_delay: CANONICAL_FENCE_CONVERGENCE_MAX_DELAY,
        },
        cancel,
    )
    .await?;
    let secondary = canonical.get()?.ready_evidence();
    Ok(outcome.map(|outcome| match outcome {
        FollowingConvergence::Attested => WriterFence::Attested(secondary),
        FollowingConvergence::Trailing(lag) => WriterFence::Trailing {
            secondary,
            writer_tip_height: lag.writer_visible_tip_height,
        },
    }))
}

/// How [`converge_without_deadline_exit`] ended a convergence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FollowingConvergence {
    /// The writer attested the secondary's exact fence.
    Attested,
    /// The probe accepted a round in which the secondary trailed the writer.
    Trailing(CanonicalFenceLag),
}

/// Runs [`converge_on_canonical_writer_fence`] until the writer attests the
/// secondary or the probe accepts a trailing round, or returns `None` when
/// `cancel` fires first.
///
/// A secondary that trails the writer is ordinary replication lag, never a
/// reason to stop following: each deadline that passes calls
/// [`FollowingFenceProbe::deadline_passed`] and starts a new attempt.
/// Divergence and probe failures still end it.
async fn converge_without_deadline_exit<Probe>(
    probe: &mut Probe,
    network: zinder_core::Network,
    policy: CanonicalFenceConvergencePolicy,
    cancel: &CancellationToken,
) -> Result<Option<FollowingConvergence>, ProjectorError>
where
    Probe: FollowingFenceProbe,
{
    loop {
        match converge_on_canonical_writer_fence(probe, network, policy, cancel).await {
            Ok(CanonicalFenceConvergence::Converged(_)) => {
                return Ok(Some(FollowingConvergence::Attested));
            }
            Ok(CanonicalFenceConvergence::Trailing(lag)) => {
                return Ok(Some(FollowingConvergence::Trailing(lag)));
            }
            Ok(CanonicalFenceConvergence::Cancelled) => return Ok(None),
            Err(CanonicalFenceConvergenceError::DidNotConverge) => probe.deadline_passed()?,
            Err(CanonicalFenceConvergenceError::Probe(error)) => return Err(error),
            Err(CanonicalFenceConvergenceError::Diverged(divergence)) => {
                return Err(ProjectorError::CanonicalFenceDiverged(divergence));
            }
        }
    }
}

/// A probe that keeps converging after a convergence deadline passes.
trait FollowingFenceProbe: CanonicalFenceProbe<Error = ProjectorError> {
    /// Handles an attempt whose deadline passed before the secondary reached
    /// the writer, before the next attempt starts.
    fn deadline_passed(&mut self) -> Result<(), ProjectorError>;
}

struct LiveWriterFenceProbe<'a> {
    canonical: &'a mut CanonicalSecondarySlot,
    control: &'a mut CanonicalWriterControlClient,
    readiness: &'a mut FollowingReadiness,
    /// Event sequence of the wallet the secondary feeds, when convergence may
    /// end on a secondary that trails the writer.
    wallet_event_sequence: Option<u64>,
    /// Stall of that wallet, when convergence may open the secondary again.
    stall: Option<&'a mut WalletStall>,
    timeout: Duration,
    /// Lag of the last round in this attempt whose secondary trailed the
    /// writer.
    last_lag: Option<CanonicalFenceLag>,
    /// Lag of the latest round, or `None` when the writer did not answer it.
    last_round_lag: Option<CanonicalFenceLag>,
}

impl FollowingFenceProbe for LiveWriterFenceProbe<'_> {
    fn deadline_passed(&mut self) -> Result<(), ProjectorError> {
        self.report_unreached_writer()
    }
}

impl LiveWriterFenceProbe<'_> {
    fn report_unreached_writer(&mut self) -> Result<(), ProjectorError> {
        tracing::warn!(
            target: "zinder::projector",
            event = "canonical_secondary_behind_writer",
            secondary_height = self.canonical.get()?.event_fence().visible_tip().height.value(),
            writer_height = ?self.last_lag.map(|lag| lag.writer_visible_tip_height),
            lag_chain_epochs = ?self.last_lag.map(|lag| lag.lag_chain_epochs),
            writer_answered_last_round = self.last_round_lag.is_some(),
            timeout_seconds = self.timeout.as_secs(),
            "canonical secondary did not reach the writer fence within the convergence timeout; retrying"
        );
        self.readiness.writer_unreached(self.last_lag.take());
        Ok(())
    }
}

impl CanonicalFenceProbe for LiveWriterFenceProbe<'_> {
    type Error = ProjectorError;

    async fn catch_up(
        &mut self,
    ) -> Result<Option<zinder_proto::v1::ingest::CanonicalWriterFence>, ProjectorError> {
        if let Some(lag) = self.last_round_lag.take()
            && let Some(stall) = self.stall.as_deref_mut()
            && stall.outlasts_limit()
        {
            stall
                .reopen_secondary(
                    self.canonical,
                    StalledPath::Converge,
                    lag.writer_visible_tip_height,
                )
                .await?;
            return Ok(Some(expected_writer_fence(
                self.canonical.get()?.event_fence(),
            )));
        }
        let mut secondary = self.canonical.take()?;
        let (secondary, caught_up) = tokio::task::spawn_blocking(move || {
            let caught_up = secondary.try_catch_up_following();
            (secondary, caught_up)
        })
        .await?;
        self.canonical.restore(secondary);
        Ok(Some(expected_writer_fence(caught_up?.after())))
    }

    async fn writer_status(
        &mut self,
    ) -> Result<zinder_proto::v1::ingest::CanonicalWriterStatusResponse, ProjectorError> {
        Ok(self.control.writer_status().await?)
    }

    fn writer_busy(&self, error: &ProjectorError) -> bool {
        writer_status_refusal_is_busy(error)
    }

    /// The projector waits for the writer-admitted schedule revision, but
    /// converges on the fence of a parked or unconfirmed writer, or of one
    /// that reports damage in its store: only serving readers refuse that
    /// fence, so the projector keeps following instead of failing.
    fn attests_writer_schedule(
        &self,
        status: &zinder_proto::v1::ingest::CanonicalWriterStatusResponse,
    ) -> bool {
        self.canonical.get().is_ok_and(|canonical| {
            writer_attests_network_upgrade_schedule(status, canonical.network_upgrade_schedule())
        })
    }

    fn secondary_behind(&mut self, lag: CanonicalFenceLag, elapsed: Duration) {
        self.last_lag = Some(lag);
        self.last_round_lag = Some(lag);
        report_writer_fence_lag(self.readiness, lag, elapsed);
    }

    fn accepts_trailing(&self, _lag: CanonicalFenceLag) -> bool {
        self.canonical.get().is_ok_and(|canonical| {
            secondary_holds_unapplied_events(
                canonical.event_fence().chain_event_sequence(),
                self.wallet_event_sequence,
            )
        })
    }
}

/// Whether a failed writer-status read only says the writer cannot take the
/// read yet.
///
/// The writer refuses a request with `RESOURCE_EXHAUSTED` when its command
/// queue stays full, as it does while it admits a large store before it
/// services commands. Following retries that like a writer that has not
/// answered, so a long admission delays the projector instead of ending it.
fn writer_status_refusal_is_busy(error: &ProjectorError) -> bool {
    matches!(
        error,
        ProjectorError::CanonicalControl(CanonicalWriterControlError::Status(status))
            if status.code() == tonic::Code::ResourceExhausted
    )
}

/// Whether a secondary at `secondary_event_sequence` holds events that the
/// wallet at `wallet_event_sequence`, if one is open, has not applied.
fn secondary_holds_unapplied_events(
    secondary_event_sequence: u64,
    wallet_event_sequence: Option<u64>,
) -> bool {
    wallet_event_sequence
        .is_some_and(|wallet_event_sequence| secondary_event_sequence > wallet_event_sequence)
}

/// Reports lag that outlasts `CANONICAL_FENCE_CONVERGENCE_SYNCING_AFTER` as
/// trailing the writer; shorter races leave readiness untouched.
fn report_writer_fence_lag(
    readiness: &mut FollowingReadiness,
    lag: CanonicalFenceLag,
    elapsed: Duration,
) {
    if elapsed < CANONICAL_FENCE_CONVERGENCE_SYNCING_AFTER {
        return;
    }
    readiness.writer_ahead(
        lag.secondary_visible_tip_height,
        lag.writer_visible_tip_height,
    );
}

fn canonical_source_identity(ready: &CanonicalStoreReadyEvidence) -> WalletCanonicalSourceIdentity {
    WalletCanonicalSourceIdentity::new(
        WalletProjectionSourcePosition::new(
            ready.visible_epoch,
            ready.visible_tip,
            ready.visible_event_sequence,
        ),
        CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            ready.sequence_digest_version,
            ready.visible_block_count,
            ready.visible_sequence_digest,
        ),
        ready.sequence_checkpoint.through(),
    )
}

fn wallet_source_identity_from_fence(
    fence: CanonicalEventFence,
    settled_tip: BlockId,
) -> WalletCanonicalSourceIdentity {
    WalletCanonicalSourceIdentity::new(
        WalletProjectionSourcePosition::new(
            fence.chain_epoch_id(),
            fence.visible_tip(),
            fence.chain_event_sequence(),
        ),
        fence.sequence_digest(),
        settled_tip,
    )
}

/// One authenticated `EventPage` covers the local secondary fence.
///
/// Otherwise, the caller must classify the writer again.
enum RetainedEventPageValidation {
    /// The page's writer fence neither matches nor extends the local
    /// secondary fence.
    Reconverge,
    /// Local retained events verified against the authenticated remote page.
    Events(Vec<CanonicalRetainedEvent>),
}

/// Reads one writer-bounded `EventPage` from the persisted wallet cursor.
///
/// The projector never accumulates a multi-page catch-up in memory. After a
/// durable transition it starts a new page at the newly persisted cursor,
/// which naturally lets arbitrary retained lag drain through bounded commits.
async fn fetch_retained_event_page_to_target(
    control: &mut CanonicalWriterControlClient,
    canonical: &RocksDbCanonicalSecondary,
    wallet_source: WalletCanonicalSourceIdentity,
    target_fence: CanonicalEventFence,
) -> Result<RetainedEventPageValidation, ProjectorError> {
    let page_limit = NonZeroU32::new(CANONICAL_CONTROL_EVENT_PAGE_EVENTS).ok_or(
        ProjectorError::CanonicalEventPageInvalid {
            reason: "configured canonical-control page limit must be nonzero",
        },
    )?;
    let cursor = wallet_source.source_position().event_cursor.as_bytes();
    let local_events = match canonical.canonical_event_history(CanonicalEventHistoryRequest::new(
        Some(cursor.as_slice()),
        page_limit,
    )) {
        Err(CanonicalStoreError::CanonicalEventCursorExpired {
            event_sequence,
            oldest_retained_sequence,
        }) => {
            return Err(ProjectorError::CanonicalEventCursorExpired {
                wallet_event_sequence: event_sequence,
                oldest_retained_event_sequence: oldest_retained_sequence,
            });
        }
        outcome => outcome?,
    };
    let page = match control
        .event_page(cursor.as_slice(), page_limit.get())
        .await
    {
        Err(CanonicalWriterControlError::Status(status))
            if status.code() == tonic::Code::FailedPrecondition =>
        {
            let floor = control
                .writer_status()
                .await?
                .oldest_retained_event_sequence;
            let wallet_event_sequence = wallet_source.source_position().event_sequence;
            if floor > wallet_event_sequence.saturating_add(1) {
                return Err(ProjectorError::CanonicalEventCursorExpired {
                    wallet_event_sequence,
                    oldest_retained_event_sequence: floor,
                });
            }
            return Err(CanonicalWriterControlError::Status(status).into());
        }
        outcome => outcome?,
    };
    validate_one_retained_event_page(&page, local_events, wallet_source, target_fence)
}

/// Reports a wallet cursor the writer no longer retains as a side-by-side
/// rebuild requirement, and passes every other page failure through.
fn rebuild_required_for_expired_cursor(error: ProjectorError) -> ProjectorError {
    if let ProjectorError::CanonicalEventCursorExpired {
        wallet_event_sequence,
        oldest_retained_event_sequence,
    } = error
    {
        return ProjectorError::WalletRebuildRequired {
            wallet_event_sequence,
            oldest_retained_event_sequence,
        };
    }
    error
}

/// Validates one remote `EventPage` against retained local-secondary rows.
///
/// This deliberately does not require the page to end at the current writer
/// fence because a bounded reconciliation may span several writer pages. A
/// writer that has committed past the secondary also returns those later
/// events, so the secondary's events must then be an exact prefix of the
/// page; the wallet only ever applies events the writer's page attests.
fn validate_one_retained_event_page(
    page: &zinder_proto::v1::ingest::CanonicalEventPageResponse,
    local_events: Vec<CanonicalRetainedEvent>,
    wallet_source: WalletCanonicalSourceIdentity,
    target_fence: CanonicalEventFence,
) -> Result<RetainedEventPageValidation, ProjectorError> {
    let wallet_position = wallet_source.source_position();
    let next_wallet_event_sequence = wallet_position.event_sequence.checked_add(1).ok_or(
        ProjectorError::CanonicalEventPageInvalid {
            reason: "wallet event sequence cannot advance",
        },
    )?;
    if page.oldest_retained_event_sequence == 0 {
        return Err(ProjectorError::CanonicalEventPageInvalid {
            reason: "writer omitted a nonzero retained-event floor",
        });
    }
    if page.oldest_retained_event_sequence > next_wallet_event_sequence {
        return Err(ProjectorError::CanonicalEventCursorExpired {
            wallet_event_sequence: wallet_position.event_sequence,
            oldest_retained_event_sequence: page.oldest_retained_event_sequence,
        });
    }
    let Some(page_writer_fence) = page.writer_fence.as_ref() else {
        return Err(ProjectorError::CanonicalEventPageInvalid {
            reason: "writer EventPage omitted its bounding fence",
        });
    };
    let writer_extends_secondary = match compare_canonical_writer_fences(
        page_writer_fence,
        &expected_writer_fence(target_fence),
    ) {
        CanonicalFenceRelation::Matches => false,
        CanonicalFenceRelation::SecondaryBehind(_) => true,
        CanonicalFenceRelation::Diverged(_) => {
            return Ok(RetainedEventPageValidation::Reconverge);
        }
    };
    if page.events.len() > CANONICAL_CONTROL_EVENT_PAGE_EVENTS_USIZE {
        return Err(ProjectorError::CanonicalEventPageInvalid {
            reason: "writer returned more events than the canonical-control page ceiling",
        });
    }
    let lengths_agree = if writer_extends_secondary {
        page.events.len() >= local_events.len()
    } else {
        page.events.len() == local_events.len()
    };
    if !lengths_agree {
        return Err(ProjectorError::CanonicalEventPageInvalid {
            reason: "writer and secondary retained-event page lengths differ",
        });
    }
    if local_events.is_empty() {
        return Err(ProjectorError::CanonicalEventPageInvalid {
            reason: "writer fence advanced but retained-event page is empty",
        });
    }

    for (wire_event, local_event) in page.events.iter().zip(&local_events) {
        if !wire_event_matches_local(wire_event, *local_event) {
            return Err(ProjectorError::CanonicalEventPageInvalid {
                reason: "writer and secondary retained-event bytes differ",
            });
        }
    }
    Ok(RetainedEventPageValidation::Events(local_events))
}

/// The smallest durable unit that can advance a following wallet.
///
/// When the next event already ends on the current canonical branch it is
/// applied alone. A later reorg can overwrite one or more retained events;
/// only that overwritten run is collapsed, ending at the first event whose
/// resulting tip is again present on the current branch.
enum NextWalletTransition {
    ApplyOne(CanonicalRetainedEvent),
    ReconcileOverwritten {
        events: Vec<CanonicalRetainedEvent>,
        resulting_fence: CanonicalEventFence,
    },
}

impl NextWalletTransition {
    fn resulting_fence(&self) -> CanonicalEventFence {
        match self {
            Self::ApplyOne(event) => event.resulting_fence(),
            Self::ReconcileOverwritten {
                resulting_fence, ..
            } => *resulting_fence,
        }
    }

    fn first_event(&self) -> Result<CanonicalRetainedEvent, ProjectorError> {
        match self {
            Self::ApplyOne(event) => Ok(*event),
            Self::ReconcileOverwritten { events, .. } => {
                events
                    .first()
                    .copied()
                    .ok_or(ProjectorError::CanonicalEventPageInvalid {
                        reason: "reconciliation transition contains no retained events",
                    })
            }
        }
    }
}

/// Selects the earliest current-canonical retained-event boundary.
///
/// A page without a return to the current branch cannot be safely collapsed:
/// accepting a larger in-memory sequence would turn the control-page limit
/// into an unbounded write batch. The writer's bounded reorg policy keeps a
/// valid overwritten run inside this page.
fn plan_next_wallet_transition(
    canonical: &RocksDbCanonicalSecondary,
    retained_events: &[CanonicalRetainedEvent],
) -> Result<NextWalletTransition, ProjectorError> {
    let Some(first_event) = retained_events.first().copied() else {
        return Err(ProjectorError::CanonicalEventPageInvalid {
            reason: "retained-event page is empty while the wallet is behind",
        });
    };
    if retained_event_result_is_current_canonical(canonical, first_event)? {
        return Ok(NextWalletTransition::ApplyOne(first_event));
    }

    for (index, event) in retained_events.iter().copied().enumerate().skip(1) {
        if retained_event_result_is_current_canonical(canonical, event)? {
            return Ok(NextWalletTransition::ReconcileOverwritten {
                events: retained_events[..=index].to_vec(),
                resulting_fence: event.resulting_fence(),
            });
        }
    }

    Err(ProjectorError::CanonicalReconciliationEventPageTooLarge {
        maximum_events: CANONICAL_CONTROL_EVENT_PAGE_EVENTS,
    })
}

/// Returns whether an event's resulting tip is still a prefix of the current
/// canonical secondary. A matching block hash commits to the entire ancestor
/// chain, so no historical scan is needed.
fn retained_event_result_is_current_canonical(
    canonical: &RocksDbCanonicalSecondary,
    event: CanonicalRetainedEvent,
) -> Result<bool, ProjectorError> {
    let resulting_tip = event.resulting_fence().visible_tip();
    let ready = canonical.ready_evidence();
    if resulting_tip.height < ready.first_retained_block.height
        || resulting_tip.height > ready.visible_tip.height
    {
        return Ok(false);
    }
    Ok(canonical_block_at(canonical, resulting_tip.height)? == resulting_tip)
}

/// Compares a remote event envelope with the locally admitted event.
///
/// The remote control plane authenticates the page boundary; the secondary
/// authenticates every event against its durable event and epoch rows.
fn wire_event_matches_local(
    wire: &zinder_proto::v1::ingest::CanonicalRetainedEvent,
    local: CanonicalRetainedEvent,
) -> bool {
    let expected_kind = match local.kind() {
        zinder_store::CanonicalEventKind::Committed => {
            zinder_proto::v1::ingest::CanonicalRetainedEventKind::Committed as i32
        }
        zinder_store::CanonicalEventKind::Reorged => {
            zinder_proto::v1::ingest::CanonicalRetainedEventKind::Reorged as i32
        }
    };
    wire.cursor == local.cursor().as_bytes()
        && wire.resulting_epoch_id == local.resulting_epoch_id().value()
        && wire.previous_epoch_id
            == local
                .previous_epoch_id()
                .map(zinder_core::ChainEpochId::value)
        && wire.kind == expected_kind
        && wire_range_matches_local(wire.reverted_range.as_ref(), local.reverted_range())
        && wire_range_matches_local(wire.committed_range.as_ref(), Some(local.committed_range()))
        && wire
            .resulting_fence
            .as_ref()
            .is_some_and(|fence| writer_fence_matches(fence, local.resulting_fence()))
}

fn wire_range_matches_local(
    wire: Option<&zinder_proto::v1::ingest::CanonicalEventBlockRange>,
    local: Option<BlockHeightRange>,
) -> bool {
    match (wire, local) {
        (Some(wire), Some(local)) => {
            wire.start_height == local.start.value() && wire.end_height == local.end.value()
        }
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

fn writer_fence_matches(
    wire: &zinder_proto::v1::ingest::CanonicalWriterFence,
    local: CanonicalEventFence,
) -> bool {
    *wire == expected_writer_fence(local)
}

/// Finds the current canonical block shared by the persisted wallet and the
/// current canonical branch without scanning either full history.
///
/// The wallet can establish old branch identities only from its durable undo
/// suffix, so failing to find an equal block within that bounded suffix is a
/// hard reconciliation failure rather than a request to replay arbitrary
/// historical state.
fn discover_common_ancestor(
    wallet: &RocksDbWalletFollowingStore,
    canonical: &RocksDbCanonicalSecondary,
    target_fence: CanonicalEventFence,
    supported_reorg_depth: u32,
) -> Result<BlockId, ProjectorError> {
    let wallet_source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
    let wallet_tip = wallet_source.source_position().tip;
    let wallet_settled_tip = wallet_source.settled_tip();
    let target_tip = target_fence.visible_tip();
    let upper_height = BlockHeight::new(wallet_tip.height.value().min(target_tip.height.value()));
    let canonical_floor = canonical.ready_evidence().first_retained_block.height;
    if upper_height < canonical_floor {
        return Err(ProjectorError::CanonicalCommonAncestorUnavailable);
    }
    let minimum_height = BlockHeight::new(
        wallet_tip
            .height
            .value()
            .saturating_sub(supported_reorg_depth)
            .max(canonical_floor.value())
            .max(wallet_settled_tip.height.value()),
    );
    if upper_height < minimum_height {
        return Err(ProjectorError::CanonicalCommonAncestorUnavailable);
    }

    let mut height = upper_height.value();
    let mut expected_parent_hash = None;
    loop {
        let block = if height == wallet_tip.height.value() {
            wallet_tip
        } else if height == wallet_settled_tip.height.value() {
            wallet_settled_tip
        } else {
            let Some(undo) = wallet.find_reorg_undo(BlockHeight::new(height))? else {
                return Err(ProjectorError::CanonicalCommonAncestorUnavailable);
            };
            undo.block
        };
        if block.height.value() != height {
            return Err(ProjectorError::CanonicalCommonAncestorUnavailable);
        }
        if let Some(expected_parent_hash) = expected_parent_hash
            && block.hash != expected_parent_hash
        {
            return Err(ProjectorError::CanonicalCommonAncestorUnavailable);
        }
        let canonical_block = canonical_block_at(canonical, block.height)?;
        if canonical_block == block {
            return Ok(block);
        }
        let Some(undo) = wallet.find_reorg_undo(block.height)? else {
            return Err(ProjectorError::CanonicalCommonAncestorUnavailable);
        };
        if undo.block != block {
            return Err(ProjectorError::CanonicalCommonAncestorUnavailable);
        }
        expected_parent_hash = Some(undo.parent_hash);
        if height == minimum_height.value() {
            return Err(ProjectorError::CanonicalCommonAncestorUnavailable);
        }
        height = height
            .checked_sub(1)
            .ok_or(ProjectorError::CanonicalCommonAncestorUnavailable)?;
    }
}

fn canonical_block_at(
    canonical: &RocksDbCanonicalSecondary,
    height: BlockHeight,
) -> Result<BlockId, ProjectorError> {
    canonical
        .block_header_at(height)?
        .map(|header| BlockId::new(header.height, header.block_hash))
        .ok_or(ProjectorError::CanonicalCommonAncestorUnavailable)
}

fn reconciliation_ranges(
    wallet_tip: BlockId,
    common_ancestor: BlockId,
    target_tip: BlockId,
) -> Result<(Option<BlockHeightRange>, BlockHeightRange), ProjectorError> {
    if common_ancestor.height > wallet_tip.height || common_ancestor.height > target_tip.height {
        return Err(ProjectorError::CanonicalCommonAncestorUnavailable);
    }
    let rollback_range = if common_ancestor.height < wallet_tip.height {
        let start = common_ancestor
            .height
            .next()
            .ok_or(ProjectorError::CanonicalCommonAncestorUnavailable)?;
        Some(BlockHeightRange::inclusive(start, wallet_tip.height))
    } else {
        None
    };
    let replay_range = if common_ancestor.height < target_tip.height {
        let start = common_ancestor
            .height
            .next()
            .ok_or(ProjectorError::CanonicalCommonAncestorUnavailable)?;
        BlockHeightRange::inclusive(start, target_tip.height)
    } else {
        BlockHeightRange::empty_at(target_tip.height)
    };
    Ok((rollback_range, replay_range))
}

fn require_bounded_reconciliation_replay(
    replay_range: BlockHeightRange,
) -> Result<(), ProjectorError> {
    let block_count = replay_range
        .end
        .value()
        .checked_sub(replay_range.start.value())
        .and_then(|distance| distance.checked_add(1))
        .unwrap_or(0);
    if block_count > zinder_store::MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS {
        return Err(ProjectorError::CanonicalReconciliationReplayTooLarge {
            requested_blocks: block_count,
            maximum_blocks: zinder_store::MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS,
        });
    }
    Ok(())
}

fn display_digest(bytes: &[u8; 32]) -> String {
    use std::fmt::Write as _;
    let mut encoded = String::with_capacity(64);
    for byte in bytes {
        let _ = write!(encoded, "{byte:02x}");
    }
    encoded
}

fn wallet_row_count(counts: zinder_wallet_projection::WalletProjectionFamilyRowCounts) -> u64 {
    counts
        .transparent_unspent_output_count
        .saturating_add(counts.transparent_unspent_output_by_address_count)
        .saturating_add(counts.transparent_spent_output_count)
        .saturating_add(counts.transparent_address_transaction_count)
        .saturating_add(counts.transparent_address_balance_count)
        .saturating_add(counts.reorg_undo_count)
        .saturating_add(counts.block_hash_by_height_count)
}

#[cfg(test)]
mod tests {
    use std::{
        num::NonZeroU32,
        path::{Path, PathBuf},
        str::FromStr as _,
        time::Duration,
    };

    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;
    use zinder_runtime::{BearerToken, ResolvedProjectorControl};

    use zinder_canonical_facts::{
        CanonicalBlockFacts, CanonicalBlockFactsDigestVersion,
        CanonicalBlockFactsSequenceDigestVersion, CanonicalBlockReplayFormatVersion,
        CanonicalTransactionFacts, SerializedBytesDigest, encode_canonical_block_replay,
    };
    use zinder_core::{
        BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId, ChainEpochId,
        ChainTipMetadata, CommitmentTreeCheckpoint, CommitmentTreeFrontier,
        CommitmentTreeFrontiers, CompactBlock, CompactChainMetadata, LockTime, Network,
        PrivacyShape, ShieldedProtocol, TransactionBlobArtifact, TransactionComponentCounts,
        TransactionId, TransactionIntrinsicValueBalances, TransactionLocation,
        TransactionPublicFacts, TransactionVersion, UnixTimestampMillis, UnsupportedSection,
    };

    use super::{
        CANONICAL_CONTROL_EVENT_PAGE_EVENTS, CanonicalBlockFactsSequenceDigest,
        CanonicalFenceConvergencePolicy, CanonicalFenceLag, CanonicalFenceProbe, ChainEventWake,
        FollowingConvergence, FollowingFenceProbe, FollowingReadiness, FollowingStage,
        NextWalletTransition, ProjectorControlTasks, ProjectorError, RetainedEventPageValidation,
        TransitionStep, WalletCanonicalSourceIdentity, WalletProjectionSourcePosition,
        converge_without_deadline_exit, encode_zinder_native_chain_name, expected_writer_fence,
        plan_next_wallet_transition, reconciliation_ranges, record_following_stage,
        record_transition_step, report_writer_fence_lag, require_bounded_reconciliation_replay,
        resulting_epoch_for_transition, secondary_holds_unapplied_events, timed_following_stage,
        timed_following_step, validate_one_retained_event_page, wallet_source_identity_from_fence,
    };
    use zinder_proto::v1::ingest::{
        CanonicalEventBlockRange, CanonicalEventPageResponse, CanonicalRetainedEventKind,
        CanonicalWriterFence, CanonicalWriterStatusResponse,
    };
    use zinder_store::{
        CanonicalBaselinePublication, CanonicalBuildBlock, CanonicalEventFence,
        CanonicalEventHistoryRequest, CanonicalEventKind, CanonicalLiveAppend,
        CanonicalLiveReplacement, CanonicalReorgPolicy, CanonicalReplacementBlock,
        CanonicalRetainedEvent, CanonicalStoreBuildPlan, RawBlobRetention, RocksDbCanonicalBuilder,
        RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbResourceBudget,
    };

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one end-to-end regression must construct a retained overwritten event, advance settlement beyond it, and compare both settlement sources"
    )]
    fn collapsed_transition_uses_target_event_settlement_not_current_checkpoint()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let canonical_path = temporary.path().join("canonical");
        let reorg_policy = CanonicalReorgPolicy::new(3)?;
        let block_one = empty_canonical_block(
            1,
            zinder_core::Network::ZcashRegtest.genesis_hash().as_bytes(),
            [0x11; 32],
        )?;
        let block_one_id = BlockId::new(
            block_one.facts.block_header.height,
            block_one.facts.block_header.block_hash,
        );
        let build_plan = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            block_one_id,
            RawBlobRetention::None,
            reorg_policy,
        )?;
        let mut builder = RocksDbCanonicalBuilder::create_fresh(
            &canonical_path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        builder.bulk_load_blocks(&activations, [Ok::<_, std::convert::Infallible>(block_one)])?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&CommitmentTreeCheckpoint::new(
            block_one_id,
            1,
            regtest_checkpoint_frontiers_at(BlockHeight::new(1))?,
        ))?;
        let validated = builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            block_one_id,
            UnixTimestampMillis::new(1),
        ))?;
        let canonical = validated.publish_baseline(publication)?;
        let baseline_fence = canonical.event_fence();

        let old_block_two = empty_canonical_block(2, [0x11; 32], [0x22; 32])?;
        let (canonical, old_append_fence) = canonical.commit_live_append(
            CanonicalLiveAppend::new(
                baseline_fence,
                old_block_two,
                Vec::new(),
                block_one_id,
                UnixTimestampMillis::new(2),
            ),
            &activations,
        )?;
        let replacement_block_two = empty_canonical_block(2, [0x11; 32], [0x32; 32])?;
        let replacement_block_two_id = BlockId::new(
            replacement_block_two.facts.block_header.height,
            replacement_block_two.facts.block_header.block_hash,
        );
        let (canonical, replacement_fence) = canonical.commit_live_replacement(
            CanonicalLiveReplacement::new(
                old_append_fence,
                vec![CanonicalReplacementBlock::new(
                    replacement_block_two,
                    Vec::new(),
                )],
                UnixTimestampMillis::new(3),
            ),
            &activations,
        )?;

        let mut current_fence = replacement_fence;
        let mut canonical = canonical;
        for (height, parent_hash, block_hash, settled_tip) in [
            (3, [0x32; 32], [0x33; 32], block_one_id),
            (4, [0x33; 32], [0x34; 32], block_one_id),
            (5, [0x34; 32], [0x35; 32], replacement_block_two_id),
        ] {
            let (next, fence) = canonical.commit_live_append(
                CanonicalLiveAppend::new(
                    current_fence,
                    empty_canonical_block(height, parent_hash, block_hash)?,
                    Vec::new(),
                    settled_tip,
                    UnixTimestampMillis::new(u64::from(height).saturating_add(3)),
                ),
                &activations,
            )?;
            canonical = next;
            current_fence = fence;
        }

        let secondary = RocksDbCanonicalSecondary::open_ready(
            &canonical_path,
            temporary.path().join("canonical-secondary"),
            &activations,
            zinder_store::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
            reorg_policy,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let events = secondary.canonical_event_history(CanonicalEventHistoryRequest::new(
            None,
            NonZeroU32::new(16).ok_or("zero event page limit")?,
        ))?;
        let overwritten_append = events
            .iter()
            .copied()
            .find(|event| event.resulting_fence() == old_append_fence)
            .ok_or("overwritten append event missing")?;
        let replacement = events
            .iter()
            .copied()
            .find(|event| event.resulting_fence() == replacement_fence)
            .ok_or("replacement event missing")?;
        let transition = NextWalletTransition::ReconcileOverwritten {
            events: vec![overwritten_append, replacement],
            resulting_fence: replacement_fence,
        };

        assert_eq!(
            secondary.sequence_checkpoint().through(),
            replacement_block_two_id,
            "the current checkpoint must be ahead of the historical event settlement",
        );
        assert_eq!(
            resulting_epoch_for_transition(&secondary, &transition)?.0,
            block_one_id,
        );
        Ok(())
    }

    /// Each following step records its wall time under its own `stage`.
    #[test]
    fn following_stages_record_their_wall_time_by_stage() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            for stage in [
                FollowingStage::Converge,
                FollowingStage::EventPage,
                FollowingStage::Plan,
                FollowingStage::Apply,
            ] {
                record_following_stage(stage, std::time::Instant::now());
            }
        });
        let rendered = handle.render();
        for stage in ["converge", "event_page", "plan", "apply"] {
            assert!(
                rendered.contains(&format!(
                    "zinder_wallet_projector_following_stage_duration_seconds_count{{stage=\"{stage}\"}} 1"
                )),
                "missing {stage} in {rendered}"
            );
        }
    }

    #[tokio::test]
    async fn a_timed_following_stage_records_a_step_that_fails() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let output: Result<(), &str> =
            timed_following_stage(FollowingStage::EventPage, async { Err("reconverge") }).await;
        assert_eq!(output, Err("reconverge"));
        let rendered = handle.render();
        assert!(
            rendered.contains(
                "zinder_wallet_projector_following_stage_duration_seconds_count{stage=\"event_page\"} 1"
            ),
            "missing the failed step in {rendered}"
        );
    }

    #[test]
    fn a_timed_following_step_records_a_plan_that_fails() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let output: Result<(), &str> = metrics::with_local_recorder(&recorder, || {
            timed_following_step(FollowingStage::Plan, || Err("invalid event page"))
        });
        assert_eq!(output, Err("invalid event page"));
        let rendered = handle.render();
        assert!(
            rendered.contains(
                "zinder_wallet_projector_following_stage_duration_seconds_count{stage=\"plan\"} 1"
            ),
            "missing the failed plan in {rendered}"
        );
    }

    #[test]
    fn transition_steps_record_their_wall_time_by_step() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let steps = [
            TransitionStep::ReplayOpen,
            TransitionStep::Plan,
            TransitionStep::ReplayRead,
            TransitionStep::Admission,
            TransitionStep::Write,
            TransitionStep::Readback,
            TransitionStep::ResourceGauges,
        ];
        metrics::with_local_recorder(&recorder, || {
            for step in steps {
                record_transition_step(step, std::time::Duration::from_millis(1));
            }
        });
        let rendered = handle.render();
        for step in steps {
            assert!(
                rendered.contains(&format!(
                    "zinder_wallet_projector_wallet_transition_step_duration_seconds_count{{step=\"{}\"}} 1",
                    step.as_str()
                )),
                "missing {} in {rendered}",
                step.as_str()
            );
        }
    }

    /// A writer commit announced on the commit wake ends the wait for the
    /// next follow poll at once.
    #[tokio::test(start_paused = true)]
    async fn an_announced_writer_commit_ends_the_follow_poll_wait_at_once()
    -> Result<(), Box<dyn std::error::Error>> {
        let (event_sequences, receiver) = tokio::sync::watch::channel(0_u64);
        let mut control = ProjectorControlTasks::disabled()
            .with_commit_wake(ChainEventWake::from_event_sequences(receiver));
        let cancel = CancellationToken::new();
        event_sequences.send_replace(1);

        let started = tokio::time::Instant::now();
        assert!(control.next_command_or_poll(&cancel).await?.is_none());
        assert_eq!(started.elapsed(), std::time::Duration::ZERO);

        let started = tokio::time::Instant::now();
        assert!(control.next_command_or_poll(&cancel).await?.is_none());
        assert_eq!(
            started.elapsed(),
            super::FOLLOW_POLL_INTERVAL,
            "without a newer commit the wait lasts the poll interval"
        );
        Ok(())
    }

    #[tokio::test]
    async fn enabled_projector_control_refuses_an_occupied_listener()
    -> Result<(), Box<dyn std::error::Error>> {
        let occupied = match tokio::net::TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
                // Some sandboxed host runners deny every socket operation.
                // The unrestricted Linux CI profile exercises this boundary.
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
        let address = occupied.local_addr()?;
        let config = ResolvedProjectorControl {
            listen_addr: Some(address),
            bearer_token_path: Some(PathBuf::from("projector-control.token")),
            bearer_token: Some(BearerToken::from_str("projector-control-test-token")?),
            checkpoint_staging_root: PathBuf::from("checkpoint-staging"),
        };

        let capture = zinder_testkit::LogCapture::install_for_target("zinder::startup");
        let error = ProjectorControlTasks::start(&config, &CancellationToken::new())
            .await
            .err()
            .ok_or("projector control unexpectedly shared an occupied listener")?;
        assert!(matches!(
            error,
            ProjectorError::ProjectorControlBind {
                address: observed,
                ..
            } if observed == address
        ));
        let reason = error.to_string();
        assert!(
            capture.any(|event| event.field("phase") == Some("start_api")
                && event.field("phase_state") == Some("exit")
                && event.field("outcome") == Some("failed")
                && event.field("reason") == Some(reason.as_str()))
        );
        Ok(())
    }

    #[test]
    fn writer_fence_lag_reports_syncing_only_after_the_grace_period() {
        let readiness =
            zinder_runtime::Readiness::new(zinder_runtime::ReadinessState::ready(Some(1)));
        let lag = CanonicalFenceLag {
            lag_chain_epochs: 2,
            secondary_visible_tip_height: 1,
            writer_visible_tip_height: 3,
        };

        let mut following_readiness = FollowingReadiness::new(&readiness);
        report_writer_fence_lag(&mut following_readiness, lag, Duration::from_millis(10));
        assert!(readiness.report().is_ready);

        report_writer_fence_lag(&mut following_readiness, lag, Duration::from_secs(1));
        let report = readiness.report();
        assert!(!report.is_ready);
        assert!(matches!(
            report.cause,
            zinder_runtime::ReadinessCause::Syncing {
                lag_blocks: Some(2),
                wait_reason: None,
            }
        ));
        assert_eq!(report.current_height, Some(1));
        assert_eq!(report.target_height, Some(3));
    }

    #[tokio::test]
    async fn writer_fence_lag_of_one_block_keeps_a_ready_projector_ready() {
        let readiness =
            zinder_runtime::Readiness::new(zinder_runtime::ReadinessState::ready(Some(1)));
        let lag = CanonicalFenceLag {
            lag_chain_epochs: 1,
            secondary_visible_tip_height: 1,
            writer_visible_tip_height: 2,
        };

        let mut following_readiness = FollowingReadiness::for_wallet(&readiness, 1);
        report_writer_fence_lag(&mut following_readiness, lag, Duration::from_secs(1));
        let report = readiness.report();
        assert!(report.is_ready);
        assert_eq!(report.current_height, Some(1));
        assert_eq!(report.target_height, Some(2));
    }

    #[tokio::test]
    async fn writer_fence_lag_keeps_a_ready_wallet_behind_the_secondary_ready_at_its_height() {
        let readiness =
            zinder_runtime::Readiness::new(zinder_runtime::ReadinessState::ready(Some(10)));
        let lag = CanonicalFenceLag {
            lag_chain_epochs: 1,
            secondary_visible_tip_height: 11,
            writer_visible_tip_height: 12,
        };

        let mut following_readiness = FollowingReadiness::for_wallet(&readiness, 10);
        report_writer_fence_lag(&mut following_readiness, lag, Duration::from_secs(1));
        let report = readiness.report();
        assert!(report.is_ready);
        assert_eq!(report.current_height, Some(10));
        assert_eq!(report.target_height, Some(12));
    }

    #[tokio::test]
    async fn a_convergence_deadline_reports_the_lagging_secondary_and_keeps_converging()
    -> Result<(), Box<dyn std::error::Error>> {
        // The writer commits on each of its first 64 status reads, as during
        // a long burst, so several attempts pass their deadline first.
        let mut probe = BurstProbe::new(64, None);

        let outcome = converge_without_deadline_exit(
            &mut probe,
            test_network(),
            short_convergence_policy(),
            &CancellationToken::new(),
        )
        .await?;

        assert_eq!(outcome, Some(FollowingConvergence::Attested));
        assert!(
            probe.deadlines >= 1,
            "expected at least one passed deadline"
        );
        assert_eq!(probe.secondary_sequence, probe.writer_sequence);
        Ok(())
    }

    /// The projector converges on a writer that reports store damage.
    ///
    /// That writer keeps attesting its fence while it commits, so the
    /// projector treats it as it treats a parked writer's fence instead of
    /// failing, and the deployment does not restart into the same damage.
    #[tokio::test]
    async fn a_writer_reporting_store_damage_is_converged_on_like_a_parked_one()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut probe = BurstProbe::new(2, None);
        probe.store_damage = Some(zinder_proto::wire::canonical_store_damaged_detail(
            Some(BlockHeight::new(1)),
            None,
        ));

        let outcome = converge_without_deadline_exit(
            &mut probe,
            test_network(),
            short_convergence_policy(),
            &CancellationToken::new(),
        )
        .await?;

        assert_eq!(outcome, Some(FollowingConvergence::Attested));
        assert_eq!(probe.secondary_sequence, probe.writer_sequence);
        Ok(())
    }

    #[tokio::test]
    async fn a_secondary_past_the_wallet_ends_convergence_during_a_burst()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut probe = BurstProbe::new(u32::MAX, Some(4));

        let outcome = converge_without_deadline_exit(
            &mut probe,
            test_network(),
            short_convergence_policy(),
            &CancellationToken::new(),
        )
        .await?;

        assert!(matches!(
            outcome,
            Some(FollowingConvergence::Trailing(CanonicalFenceLag {
                lag_chain_epochs: 1,
                ..
            }))
        ));
        assert_eq!(probe.deadlines, 0);
        assert_eq!(probe.catch_ups, 1);
        Ok(())
    }

    #[tokio::test]
    async fn a_resumed_wallet_at_the_secondary_follows_the_next_catch_up_during_a_burst()
    -> Result<(), Box<dyn std::error::Error>> {
        // A projector that restarts during a burst resumes a wallet that
        // already holds every event its secondary holds.
        let mut probe = BurstProbe::new(u32::MAX, Some(5));

        let outcome = converge_without_deadline_exit(
            &mut probe,
            test_network(),
            short_convergence_policy(),
            &CancellationToken::new(),
        )
        .await?;

        assert!(matches!(outcome, Some(FollowingConvergence::Trailing(_))));
        assert_eq!(probe.deadlines, 0);
        assert_eq!(probe.catch_ups, 2);
        assert!(probe.secondary_sequence > 5);
        Ok(())
    }

    #[tokio::test]
    async fn a_fresh_build_waits_for_the_writer_to_attest_its_fence_after_a_burst()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut probe = BurstProbe::new(3, None);

        let outcome = converge_without_deadline_exit(
            &mut probe,
            test_network(),
            short_convergence_policy(),
            &CancellationToken::new(),
        )
        .await?;

        assert_eq!(outcome, Some(FollowingConvergence::Attested));
        assert_eq!(probe.secondary_sequence, 8);
        assert_eq!(probe.writer_sequence, 8);
        Ok(())
    }

    #[tokio::test]
    async fn a_diverged_writer_still_ends_following() {
        let mut probe = BurstProbe::new(0, Some(4));
        probe.writer_sequence_override = Some(0);

        let outcome = converge_without_deadline_exit(
            &mut probe,
            test_network(),
            short_convergence_policy(),
            &CancellationToken::new(),
        )
        .await;

        assert!(matches!(
            outcome,
            Err(ProjectorError::CanonicalFenceDiverged(
                zinder_runtime::CanonicalFenceDivergence::FenceMismatch { .. }
            ))
        ));
    }

    #[test]
    fn a_page_from_a_writer_past_the_secondary_authenticates_the_secondary_events()
    -> Result<(), Box<dyn std::error::Error>> {
        let burst = BurstFixture::build(3, 3)?;
        let page = burst.writer_page(burst.writer.event_fence(), |_| {})?;

        let RetainedEventPageValidation::Events(events) = validate_one_retained_event_page(
            &page,
            burst.secondary_events()?,
            burst.wallet_source,
            burst.secondary.event_fence(),
        )?
        else {
            return Err("a page from an advanced writer asked to reconverge".into());
        };

        assert_eq!(page.events.len(), 6);
        assert_eq!(events.len(), 3);
        assert_eq!(
            events.last().map(|event| event.resulting_fence()),
            Some(burst.secondary.event_fence())
        );
        let NextWalletTransition::ApplyOne(next) =
            plan_next_wallet_transition(&burst.secondary, &events)?
        else {
            return Err("an append-only burst planned a reconciliation".into());
        };
        assert_eq!(next.committed_range().start, BlockHeight::new(2));
        Ok(())
    }

    #[test]
    fn a_page_from_a_writer_past_the_secondary_refuses_a_different_prefix()
    -> Result<(), Box<dyn std::error::Error>> {
        let burst = BurstFixture::build(3, 3)?;
        let page = burst.writer_page(burst.writer.event_fence(), |events| {
            if let Some(fence) = events
                .first_mut()
                .and_then(|event| event.resulting_fence.as_mut())
            {
                fence.visible_tip_hash = vec![0xee; 32];
            }
        })?;

        assert!(matches!(
            validate_one_retained_event_page(
                &page,
                burst.secondary_events()?,
                burst.wallet_source,
                burst.secondary.event_fence(),
            ),
            Err(ProjectorError::CanonicalEventPageInvalid {
                reason: "writer and secondary retained-event bytes differ"
            })
        ));
        Ok(())
    }

    #[test]
    fn a_page_at_the_secondary_fence_must_hold_exactly_its_events()
    -> Result<(), Box<dyn std::error::Error>> {
        let burst = BurstFixture::build(3, 3)?;
        let page = burst.writer_page(burst.secondary.event_fence(), |_| {})?;

        assert!(matches!(
            validate_one_retained_event_page(
                &page,
                burst.secondary_events()?,
                burst.wallet_source,
                burst.secondary.event_fence(),
            ),
            Err(ProjectorError::CanonicalEventPageInvalid {
                reason: "writer and secondary retained-event page lengths differ"
            })
        ));
        Ok(())
    }

    #[test]
    fn a_page_from_a_writer_behind_the_secondary_reconverges()
    -> Result<(), Box<dyn std::error::Error>> {
        let burst = BurstFixture::build(3, 3)?;
        let page = burst.writer_page(burst.baseline_fence, |_| {})?;

        assert!(matches!(
            validate_one_retained_event_page(
                &page,
                burst.secondary_events()?,
                burst.wallet_source,
                burst.secondary.event_fence(),
            )?,
            RetainedEventPageValidation::Reconverge
        ));
        Ok(())
    }

    #[test]
    fn reconciliation_ranges_replay_only_the_append_suffix() -> Result<(), ProjectorError> {
        let common_ancestor = block_id(100, 0x10);
        let target_tip = block_id(102, 0x12);

        let (rollback, replay) =
            reconciliation_ranges(common_ancestor, common_ancestor, target_tip)?;

        assert_eq!(rollback, None);
        assert_eq!(
            replay,
            BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(102))
        );
        Ok(())
    }

    #[test]
    fn reconciliation_ranges_roll_back_only_the_divergent_wallet_suffix()
    -> Result<(), ProjectorError> {
        let common_ancestor = block_id(100, 0x10);
        let wallet_tip = block_id(105, 0x15);
        let target_tip = block_id(103, 0x23);

        let (rollback, replay) = reconciliation_ranges(wallet_tip, common_ancestor, target_tip)?;

        assert_eq!(
            rollback,
            Some(BlockHeightRange::inclusive(
                BlockHeight::new(101),
                BlockHeight::new(105),
            ))
        );
        assert_eq!(
            replay,
            BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(103))
        );
        Ok(())
    }

    #[test]
    fn reconciliation_replay_cap_accepts_the_exact_limit_and_refuses_one_more()
    -> Result<(), ProjectorError> {
        let limit = zinder_store::MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS;
        require_bounded_reconciliation_replay(BlockHeightRange::inclusive(
            BlockHeight::new(1),
            BlockHeight::new(limit),
        ))?;

        assert!(matches!(
            require_bounded_reconciliation_replay(BlockHeightRange::inclusive(
                BlockHeight::new(1),
                BlockHeight::new(limit.saturating_add(1)),
            )),
            Err(ProjectorError::CanonicalReconciliationReplayTooLarge {
                requested_blocks,
                maximum_blocks,
            }) if requested_blocks == limit.saturating_add(1) && maximum_blocks == limit
        ));
        Ok(())
    }

    fn short_convergence_policy() -> CanonicalFenceConvergencePolicy {
        CanonicalFenceConvergencePolicy {
            timeout: Duration::from_millis(30),
            max_attempts: None,
            initial_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(4),
        }
    }

    fn scripted_writer_fence(event_sequence: u64) -> CanonicalWriterFence {
        let height = u32::try_from(event_sequence).unwrap_or(u32::MAX);
        zinder_proto::wire::canonical_writer_fence_message(
            ChainEpochId::new(event_sequence),
            event_sequence,
            block_id(height, 0x44),
            [0x44; 32],
            event_sequence,
        )
    }

    /// A writer that commits once on each status read while its burst lasts,
    /// so the secondary it feeds trails it after every catch-up.
    struct BurstProbe {
        secondary_sequence: u64,
        writer_sequence: u64,
        burst_commits_remaining: u32,
        /// Event sequence of the open wallet; `None` for a fresh build.
        wallet_sequence: Option<u64>,
        writer_sequence_override: Option<u64>,
        /// Store damage every status reports.
        store_damage: Option<zinder_proto::v1::ops::CanonicalStoreDamagedDetail>,
        catch_ups: u32,
        deadlines: u32,
    }

    impl BurstProbe {
        fn new(burst_commits: u32, wallet_sequence: Option<u64>) -> Self {
            Self {
                secondary_sequence: 5,
                writer_sequence: 5,
                burst_commits_remaining: burst_commits,
                wallet_sequence,
                writer_sequence_override: None,
                store_damage: None,
                catch_ups: 0,
                deadlines: 0,
            }
        }
    }

    impl CanonicalFenceProbe for BurstProbe {
        type Error = ProjectorError;

        fn catch_up(
            &mut self,
        ) -> impl std::future::Future<Output = Result<Option<CanonicalWriterFence>, ProjectorError>> + Send
        {
            self.catch_ups += 1;
            self.secondary_sequence = self.writer_sequence;
            std::future::ready(Ok(Some(scripted_writer_fence(self.secondary_sequence))))
        }

        fn writer_status(
            &mut self,
        ) -> impl std::future::Future<
            Output = Result<CanonicalWriterStatusResponse, ProjectorError>,
        > + Send {
            if self.burst_commits_remaining > 0 {
                self.burst_commits_remaining -= 1;
                self.writer_sequence += 1;
            }
            let writer_sequence = self
                .writer_sequence_override
                .unwrap_or(self.writer_sequence);
            std::future::ready(Ok(CanonicalWriterStatusResponse {
                network_name: encode_zinder_native_chain_name(test_network()).to_owned(),
                fence: Some(scripted_writer_fence(writer_sequence)),
                oldest_retained_event_sequence: 1,
                canonical_store_damaged: self.store_damage.clone(),
                ..CanonicalWriterStatusResponse::default()
            }))
        }

        fn accepts_trailing(&self, _lag: CanonicalFenceLag) -> bool {
            secondary_holds_unapplied_events(self.secondary_sequence, self.wallet_sequence)
        }
    }

    impl FollowingFenceProbe for BurstProbe {
        fn deadline_passed(&mut self) -> Result<(), ProjectorError> {
            self.deadlines += 1;
            Ok(())
        }
    }

    /// A writer that admits its store before it services its command queue.
    ///
    /// Each status read it does not answer stays queued, and once the bounded
    /// queue is full every further read is refused as busy. It attests the
    /// secondary's fence after `admission_reads` status reads.
    struct AdmittingWriterProbe {
        admission_reads: u32,
        status_reads: u32,
        queued_reads: usize,
        busy_refusals: u32,
        deadlines: u32,
    }

    /// Command capacity of the simulated writer, as in `zinder-ingest`.
    const ADMITTING_WRITER_QUEUE_CAPACITY: usize = 64;

    impl CanonicalFenceProbe for AdmittingWriterProbe {
        type Error = ProjectorError;

        fn catch_up(
            &mut self,
        ) -> impl std::future::Future<Output = Result<Option<CanonicalWriterFence>, ProjectorError>> + Send
        {
            std::future::ready(Ok(Some(scripted_writer_fence(5))))
        }

        async fn writer_status(&mut self) -> Result<CanonicalWriterStatusResponse, ProjectorError> {
            self.status_reads += 1;
            if self.status_reads > self.admission_reads {
                return Ok(CanonicalWriterStatusResponse {
                    network_name: encode_zinder_native_chain_name(test_network()).to_owned(),
                    fence: Some(scripted_writer_fence(5)),
                    oldest_retained_event_sequence: 1,
                    ..CanonicalWriterStatusResponse::default()
                });
            }
            if self.queued_reads < ADMITTING_WRITER_QUEUE_CAPACITY {
                // The read waits in the queue until convergence drops it at
                // its deadline, and its slot stays taken.
                self.queued_reads += 1;
                return std::future::pending().await;
            }
            self.busy_refusals += 1;
            Err(ProjectorError::CanonicalControl(
                super::CanonicalWriterControlError::Status(tonic::Status::resource_exhausted(
                    "canonical writer command queue is full",
                )),
            ))
        }

        fn writer_busy(&self, error: &ProjectorError) -> bool {
            super::writer_status_refusal_is_busy(error)
        }
    }

    impl FollowingFenceProbe for AdmittingWriterProbe {
        fn deadline_passed(&mut self) -> Result<(), ProjectorError> {
            self.deadlines += 1;
            Ok(())
        }
    }

    /// A writer that admits its store for longer than its command queue can
    /// hold unanswered status reads delays following, and does not end it.
    #[tokio::test]
    async fn following_survives_a_writer_that_admits_past_a_full_command_queue()
    -> Result<(), Box<dyn std::error::Error>> {
        let queue_capacity = u32::try_from(ADMITTING_WRITER_QUEUE_CAPACITY)?;
        let mut probe = AdmittingWriterProbe {
            admission_reads: queue_capacity + 40,
            status_reads: 0,
            queued_reads: 0,
            busy_refusals: 0,
            deadlines: 0,
        };

        let outcome = converge_without_deadline_exit(
            &mut probe,
            test_network(),
            short_convergence_policy(),
            &CancellationToken::new(),
        )
        .await?;

        assert_eq!(outcome, Some(FollowingConvergence::Attested));
        assert!(probe.deadlines >= queue_capacity);
        assert!(probe.busy_refusals >= 1, "the queue never filled");
        assert_eq!(probe.queued_reads, ADMITTING_WRITER_QUEUE_CAPACITY);
        Ok(())
    }

    #[test]
    fn only_a_resource_exhausted_writer_status_refusal_is_busy() {
        let refusal = |status| {
            ProjectorError::CanonicalControl(super::CanonicalWriterControlError::Status(status))
        };
        assert!(super::writer_status_refusal_is_busy(&refusal(
            tonic::Status::resource_exhausted("canonical writer command queue is full")
        )));
        assert!(!super::writer_status_refusal_is_busy(&refusal(
            tonic::Status::unavailable("canonical writer is unavailable")
        )));
        assert!(!super::writer_status_refusal_is_busy(&refusal(
            tonic::Status::failed_precondition("fence mismatch")
        )));
    }

    /// A canonical writer that committed a burst of blocks after its
    /// secondary last caught up, with a wallet still at the baseline block.
    struct BurstFixture {
        _temporary: TempDir,
        writer: RocksDbCanonicalStore,
        secondary: RocksDbCanonicalSecondary,
        baseline_fence: CanonicalEventFence,
        wallet_source: WalletCanonicalSourceIdentity,
    }

    impl BurstFixture {
        /// Appends `caught_up_blocks` blocks before the secondary catches up
        /// and `burst_blocks` more after it.
        fn build(
            caught_up_blocks: u32,
            burst_blocks: u32,
        ) -> Result<Self, Box<dyn std::error::Error>> {
            let temporary = TempDir::new()?;
            let activations = zinder_testkit::sample_regtest_upgrade_activations();
            let canonical_path = temporary.path().join("canonical");
            // Wide enough to keep the baseline block settled across the burst.
            let reorg_policy = CanonicalReorgPolicy::new(16)?;
            let (mut writer, block_one_id) = baseline_writer(&canonical_path, reorg_policy)?;
            let baseline_fence = writer.event_fence();
            let mut next_height = 2;
            writer = append_empty_blocks(writer, &mut next_height, caught_up_blocks, block_one_id)?;
            let secondary = RocksDbCanonicalSecondary::open_ready(
                &canonical_path,
                temporary.path().join("canonical-secondary"),
                &activations,
                zinder_store::CanonicalStoreRequirements::for_blob_retention(
                    RawBlobRetention::None,
                ),
                reorg_policy,
                RocksDbResourceBudget::for_local_tests(),
            )?;
            writer = append_empty_blocks(writer, &mut next_height, burst_blocks, block_one_id)?;
            Ok(Self {
                _temporary: temporary,
                writer,
                secondary,
                baseline_fence,
                wallet_source: wallet_source_identity_from_fence(baseline_fence, block_one_id),
            })
        }

        fn secondary_events(
            &self,
        ) -> Result<Vec<CanonicalRetainedEvent>, Box<dyn std::error::Error>> {
            let cursor = self.wallet_source.source_position().event_cursor.as_bytes();
            Ok(self
                .secondary
                .canonical_event_history(CanonicalEventHistoryRequest::new(
                    Some(cursor.as_slice()),
                    NonZeroU32::new(CANONICAL_CONTROL_EVENT_PAGE_EVENTS)
                        .ok_or("zero event page limit")?,
                ))?)
        }

        /// Returns the writer's page from the wallet cursor, bounded by
        /// `writer_fence`, after `tamper` edits its events.
        fn writer_page(
            &self,
            writer_fence: CanonicalEventFence,
            tamper: impl FnOnce(&mut Vec<zinder_proto::v1::ingest::CanonicalRetainedEvent>),
        ) -> Result<CanonicalEventPageResponse, Box<dyn std::error::Error>> {
            let cursor = self.wallet_source.source_position().event_cursor.as_bytes();
            let mut events = self
                .writer
                .canonical_event_history(CanonicalEventHistoryRequest::new(
                    Some(cursor.as_slice()),
                    NonZeroU32::new(CANONICAL_CONTROL_EVENT_PAGE_EVENTS)
                        .ok_or("zero event page limit")?,
                ))?
                .into_iter()
                .map(writer_retained_event)
                .collect();
            tamper(&mut events);
            Ok(CanonicalEventPageResponse {
                events,
                writer_fence: Some(expected_writer_fence(writer_fence)),
                oldest_retained_event_sequence: self.writer.canonical_event_retention_floor()?,
            })
        }
    }

    /// Publishes a Regtest canonical writer whose only block is an empty
    /// block one, and returns it with that block's identity.
    pub(super) fn baseline_writer(
        canonical_path: &Path,
        reorg_policy: CanonicalReorgPolicy,
    ) -> Result<(RocksDbCanonicalStore, BlockId), Box<dyn std::error::Error>> {
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let block_one = empty_canonical_block(
            1,
            Network::ZcashRegtest.genesis_hash().as_bytes(),
            [0x11; 32],
        )?;
        let block_one_id = BlockId::new(
            block_one.facts.block_header.height,
            block_one.facts.block_header.block_hash,
        );
        let mut builder = RocksDbCanonicalBuilder::create_fresh(
            canonical_path,
            CanonicalStoreBuildPlan::complete(
                &activations,
                0,
                block_one_id,
                RawBlobRetention::None,
                reorg_policy,
            )?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        builder.bulk_load_blocks(&activations, [Ok::<_, std::convert::Infallible>(block_one)])?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&CommitmentTreeCheckpoint::new(
            block_one_id,
            1,
            regtest_checkpoint_frontiers_at(BlockHeight::new(1))?,
        ))?;
        let validated = builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            block_one_id,
            UnixTimestampMillis::new(1),
        ))?;
        Ok((validated.publish_baseline(publication)?, block_one_id))
    }

    fn append_empty_blocks(
        mut writer: RocksDbCanonicalStore,
        next_height: &mut u32,
        count: u32,
        settled_tip: BlockId,
    ) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        for _ in 0..count {
            let height = *next_height;
            let parent_byte = u8::try_from(0x10 + height - 1)?;
            let block_byte = u8::try_from(0x10 + height)?;
            let parent_hash = if height == 2 {
                [0x11; 32]
            } else {
                [parent_byte; 32]
            };
            let fence = writer.event_fence();
            let (next, _) = writer.commit_live_append(
                CanonicalLiveAppend::new(
                    fence,
                    empty_canonical_block(height, parent_hash, [block_byte; 32])?,
                    Vec::new(),
                    settled_tip,
                    UnixTimestampMillis::new(u64::from(height)),
                ),
                &activations,
            )?;
            writer = next;
            *next_height += 1;
        }
        Ok(writer)
    }

    /// Encodes a retained event the way the writer's `EventPage` does.
    pub(super) fn writer_retained_event(
        event: CanonicalRetainedEvent,
    ) -> zinder_proto::v1::ingest::CanonicalRetainedEvent {
        let range = |range: BlockHeightRange| CanonicalEventBlockRange {
            start_height: range.start.value(),
            end_height: range.end.value(),
        };
        zinder_proto::v1::ingest::CanonicalRetainedEvent {
            cursor: event.cursor().as_bytes().to_vec(),
            resulting_epoch_id: event.resulting_epoch_id().value(),
            previous_epoch_id: event.previous_epoch_id().map(ChainEpochId::value),
            kind: match event.kind() {
                CanonicalEventKind::Committed => CanonicalRetainedEventKind::Committed as i32,
                CanonicalEventKind::Reorged => CanonicalRetainedEventKind::Reorged as i32,
            },
            reverted_range: event.reverted_range().map(range),
            committed_range: Some(range(event.committed_range())),
            resulting_fence: Some(expected_writer_fence(event.resulting_fence())),
        }
    }

    pub(super) fn empty_canonical_block(
        height: u32,
        parent_hash: [u8; 32],
        block_hash: [u8; 32],
    ) -> Result<CanonicalBuildBlock, Box<dyn std::error::Error>> {
        let height = BlockHeight::new(height);
        let block_hash = BlockHash::from_bytes(block_hash);
        let parent_hash = BlockHash::from_bytes(parent_hash);
        let (transaction, _transaction_blob) = empty_coinbase(height, block_hash);
        let facts = CanonicalBlockFacts {
            block_header: BlockHeaderArtifact::new(
                height,
                block_hash,
                parent_hash,
                [0; 32],
                [0; 32],
                i64::from(height.value()),
                0,
                [0; 32],
                0,
                0,
            ),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
                &block_hash.as_bytes(),
            ),
            transactions: vec![transaction],
        };
        let replay_envelope = encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
        Ok(CanonicalBuildBlock {
            proof_input: None,
            facts,
            replay_envelope,
            compact_block: CompactBlock::empty(
                BlockId::new(height, block_hash),
                parent_hash,
                height.value(),
                CompactChainMetadata {
                    sapling_commitment_tree_size: 0,
                    orchard_commitment_tree_size: 0,
                    ironwood_commitment_tree_size: 0,
                },
            ),
            tip_metadata: ChainTipMetadata::empty(),
            tree_state_checkpoint: Some(CommitmentTreeCheckpoint::new(
                BlockId::new(height, block_hash),
                height.value(),
                regtest_checkpoint_frontiers_at(height)?,
            )),
            transaction_blobs: Vec::new(),
            block_blob: None,
        })
    }

    fn empty_coinbase(
        height: BlockHeight,
        block_hash: BlockHash,
    ) -> (CanonicalTransactionFacts, TransactionBlobArtifact) {
        let transaction_tag = block_hash.as_bytes()[0];
        let raw_transaction_bytes = vec![transaction_tag];
        let transaction_id = TransactionId::from_bytes([transaction_tag; 32]);
        let facts = CanonicalTransactionFacts {
            public_facts: TransactionPublicFacts {
                transaction_id,
                auth_digest: None,
                wtxid: None,
                version: TransactionVersion::Unsupported {
                    effective_version: 0,
                    version_group_id: None,
                },
                consensus_branch_id: None,
                lock_time: LockTime::Unlocked,
                expiry_height: None,
                size_bytes: 1,
                counts: TransactionComponentCounts::EMPTY,
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                privacy_shape: PrivacyShape::Unclassified,
                is_coinbase: true,
                unsupported_sections: vec![UnsupportedSection::FutureVersionHeader],
                explicit_fee_zat: None,
                zip233_amount_zat: None,
            },
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
                &raw_transaction_bytes,
            ),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
            transparent_inputs: Vec::new(),
            transparent_outputs: Vec::new(),
            lockbox_deposits: Vec::new(),
            post_quantum_inputs: Vec::new(),
        };
        let blob = TransactionBlobArtifact::new(
            TransactionLocation::new(transaction_id, height, block_hash, 0),
            raw_transaction_bytes,
        );
        (facts, blob)
    }

    fn regtest_checkpoint_frontiers_at(
        height: BlockHeight,
    ) -> Result<CommitmentTreeFrontiers, zinder_core::CommitmentTreeFrontiersError> {
        CommitmentTreeFrontiers::from_validated_parts(
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Sapling)),
            (height.value() >= 2).then(|| CommitmentTreeFrontier::empty(ShieldedProtocol::Orchard)),
            (height.value() >= 603)
                .then(|| CommitmentTreeFrontier::empty(ShieldedProtocol::Ironwood)),
        )
    }

    fn writer_status(identity: WalletCanonicalSourceIdentity) -> CanonicalWriterStatusResponse {
        let position = identity.source_position();
        CanonicalWriterStatusResponse {
            network_name: encode_zinder_native_chain_name(test_network()).to_owned(),
            fence: Some(CanonicalWriterFence {
                chain_epoch_id: position.chain_epoch_id.value(),
                event_sequence: position.event_sequence,
                visible_tip_height: position.tip.height.value(),
                visible_tip_hash: position.tip.hash.as_bytes().to_vec(),
                visible_block_count: identity.source_sequence_digest().block_count(),
                canonical_sequence_digest: identity.source_sequence_digest().as_bytes().to_vec(),
            }),
            oldest_retained_event_sequence: 1,
            network_upgrade_schedule: None,
            reorg_window_exceeded: None,
            tip_unconfirmed: false,
            canonical_store_damaged: None,
            upgrade_not_decodable: None,
            upstream_tip_regressed: None,
        }
    }

    #[test]
    fn reopened_secondary_requires_an_attested_schedule_for_both_fence_relations()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let construction_fingerprint = activations
            .fingerprint(zinder_core::NetworkUpgradeActivationsFingerprintVersion::CURRENT);
        let schedule = super::CanonicalActivationSchedule::first_revision(
            activations,
            construction_fingerprint,
            block_id(2, 0x44),
        )?;
        let attested_schedule = zinder_proto::wire::encode_canonical_network_upgrade_schedule(
            schedule.activations(),
            schedule.revision(),
        );
        let mut other_revision = attested_schedule.clone();
        other_revision.revision += 1;
        let fence = scripted_writer_fence(2);
        for writer_sequence in [2, 3] {
            let mut status = writer_status(source_identity(writer_sequence, 2));
            status.fence = Some(scripted_writer_fence(writer_sequence));
            status.network_upgrade_schedule = Some(attested_schedule.clone());
            assert!(matches!(
                super::classify_reopened_writer_status(
                    &status,
                    test_network(),
                    &fence,
                    Some(&schedule)
                )?,
                super::CanonicalFenceRelation::Matches
                    | super::CanonicalFenceRelation::SecondaryBehind(_)
            ));
            status.network_upgrade_schedule = Some(other_revision.clone());
            assert!(matches!(
                super::classify_reopened_writer_status(
                    &status,
                    test_network(),
                    &fence,
                    Some(&schedule)
                ),
                Err(ProjectorError::CanonicalEventPageInvalid {
                    reason: "writer did not attest the reopened secondary's network upgrade schedule"
                })
            ));
        }
        Ok(())
    }

    fn test_network() -> Network {
        Network::ZcashRegtest
    }

    fn source_identity(
        event_sequence: u64,
        sequence_digest_byte: u8,
    ) -> WalletCanonicalSourceIdentity {
        WalletCanonicalSourceIdentity::new(
            WalletProjectionSourcePosition::new(
                ChainEpochId::new(1),
                BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x33; 32])),
                event_sequence,
            ),
            CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                CanonicalBlockFactsSequenceDigestVersion::V1,
                1,
                [sequence_digest_byte; 32],
            ),
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x33; 32])),
        )
    }

    fn block_id(height: u32, hash_byte: u8) -> BlockId {
        BlockId::new(
            BlockHeight::new(height),
            BlockHash::from_bytes([hash_byte; 32]),
        )
    }

    fn publish_test_canonical_store(
        canonical_path: &Path,
        reorg_policy: CanonicalReorgPolicy,
    ) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let block_one =
            empty_canonical_block(1, test_network().genesis_hash().as_bytes(), [0x11; 32])?;
        let block_one_id = BlockId::new(
            block_one.facts.block_header.height,
            block_one.facts.block_header.block_hash,
        );
        let build_plan = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            block_one_id,
            RawBlobRetention::None,
            reorg_policy,
        )?;
        let mut builder = RocksDbCanonicalBuilder::create_fresh(
            canonical_path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        builder.bulk_load_blocks(&activations, [Ok::<_, std::convert::Infallible>(block_one)])?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&CommitmentTreeCheckpoint::new(
            block_one_id,
            1,
            regtest_checkpoint_frontiers_at(BlockHeight::new(1))?,
        ))?;
        let validated = builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            block_one_id,
            UnixTimestampMillis::new(1),
        ))?;
        Ok(validated.publish_baseline(publication)?)
    }

    fn test_projector_config(
        canonical_path: PathBuf,
        canonical_secondary_path: PathBuf,
        wallet_path: PathBuf,
    ) -> Result<super::config::ProjectorConfig, Box<dyn std::error::Error>> {
        Ok(super::config::load_projector_config_with_env(
            None,
            super::config::ProjectorConfigOverrides {
                network: Some("zcash-regtest".to_owned()),
                canonical_path: Some(canonical_path),
                canonical_secondary_path: Some(canonical_secondary_path),
                wallet_path: Some(wallet_path),
                reorg_window_blocks: Some(3),
                ..Default::default()
            },
            std::iter::empty(),
        )?)
    }

    /// Every file under `directory` with its bytes.
    fn files_under(
        directory: &Path,
    ) -> std::io::Result<std::collections::BTreeMap<PathBuf, Vec<u8>>> {
        let mut files = std::collections::BTreeMap::new();
        for entry in std::fs::read_dir(directory)? {
            let path = entry?.path();
            if path.is_dir() {
                files.extend(files_under(&path)?);
            } else {
                let bytes = std::fs::read(&path)?;
                files.insert(path, bytes);
            }
        }
        Ok(files)
    }

    /// A finished wallet whose header records a schema step in progress is
    /// not an unfinished build. Starting the projector on it must fail and
    /// leave every file in place, where an unfinished build is removed.
    #[tokio::test]
    async fn a_wallet_inside_a_schema_step_keeps_its_files_when_the_projector_starts()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_store::{
            schema_admission::{MigrationJournal, SchemaVersion, StoreHeader, StoreIdentity},
            store_header_file::{Rebuild, replace},
        };

        let temporary = TempDir::new()?;
        let wallet_path = temporary.path().join("wallet");
        std::fs::create_dir_all(&wallet_path)?;
        std::fs::write(wallet_path.join("000001.sst"), b"wallet rows")?;
        let next = SchemaVersion::new(2).ok_or("schema 2")?;
        let header = StoreHeader::new(
            StoreIdentity::Wallet,
            test_network(),
            SchemaVersion::BASELINE,
            SchemaVersion::BASELINE,
        )
        .ok_or("wallet header")?;
        let journal =
            MigrationJournal::new(SchemaVersion::BASELINE, next, next, [7; 32]).ok_or("journal")?;
        replace(&wallet_path, header, Rebuild::Finished, Some(journal))?;
        let before = files_under(&wallet_path)?;
        let cfg = test_projector_config(
            temporary.path().join("canonical"),
            temporary.path().join("canonical-secondary"),
            wallet_path.clone(),
        )?;
        let reorg_policy = CanonicalReorgPolicy::new(3)?;

        // This binary declares no step, so it has none to run or finish.
        assert!(super::upgrade_rocksdb_wallet(&cfg, &CancellationToken::new()).await?);
        let resumed = super::open_resumable_wallet(&cfg, reorg_policy);
        assert!(
            matches!(resumed, Err(ProjectorError::WalletStore(_))),
            "{:?}",
            resumed.map(|wallet| wallet.is_some())
        );
        assert_eq!(files_under(&wallet_path)?, before);

        // The same directory recorded as an unfinished build is removed, so
        // the comparison above would catch a discard.
        replace(&wallet_path, header, Rebuild::Unfinished, None)?;
        assert!(super::open_resumable_wallet(&cfg, reorg_policy)?.is_none());
        assert!(!wallet_path.join("000001.sst").exists());
        Ok(())
    }

    #[test]
    fn open_canonical_secondary_creates_missing_nested_parent_directories()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let canonical_path = temporary.path().join("canonical");
        let reorg_policy = CanonicalReorgPolicy::new(3)?;
        let _canonical = publish_test_canonical_store(&canonical_path, reorg_policy)?;
        let secondary_path = temporary.path().join("missing/nested/canonical-secondary");
        let cfg = test_projector_config(
            canonical_path,
            secondary_path.clone(),
            temporary.path().join("wallet"),
        )?;

        let opened =
            super::open_canonical_secondary(&cfg, reorg_policy, &CancellationToken::new())?;
        assert!(opened.is_some());
        assert!(secondary_path.is_dir());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn open_canonical_secondary_syncs_newly_created_ancestor_directories()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;

        struct RestorePermissions(PathBuf);
        impl Drop for RestorePermissions {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
            }
        }

        let temporary = TempDir::new()?;
        let shared = temporary.path().join("shared");
        std::fs::create_dir(&shared)?;
        let _restore = RestorePermissions(shared.clone());
        // Write and search without read lets `create_dir_all` create nested
        // directories while denying the open needed to fsync `shared`.
        std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o300))?;
        if std::fs::File::open(&shared).is_ok() {
            // A privileged user ignores the mode, so EACCES cannot be triggered.
            return Ok(());
        }

        let secondary_path = shared.join("nested").join("canonical-secondary");
        let cfg = test_projector_config(
            temporary.path().join("canonical"),
            secondary_path,
            shared.join("nested").join("wallet"),
        )?;
        let Err(error) = super::open_canonical_secondary(
            &cfg,
            CanonicalReorgPolicy::new(3)?,
            &CancellationToken::new(),
        ) else {
            return Err("creating nested ancestors under an unsyncable parent must fail".into());
        };
        assert!(
            matches!(
                error,
                ProjectorError::CanonicalSecondaryDirectoryCreate { ref path, ref source }
                    if *path == shared && source.kind() == std::io::ErrorKind::PermissionDenied
            ),
            "{error}"
        );
        Ok(())
    }

    #[test]
    fn open_canonical_secondary_reports_exact_paths_on_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let reorg_policy = CanonicalReorgPolicy::new(3)?;
        let blocker = temporary.path().join("blocker");
        std::fs::write(&blocker, b"not-a-directory")?;
        let blocked_secondary = blocker.join("canonical-secondary");
        let blocked_cfg = test_projector_config(
            temporary.path().join("canonical"),
            blocked_secondary.clone(),
            temporary.path().join("wallet"),
        )?;
        let Err(blocked_err) =
            super::open_canonical_secondary(&blocked_cfg, reorg_policy, &CancellationToken::new())
        else {
            return Err("blocked secondary path should fail".into());
        };
        assert!(matches!(
            blocked_err,
            ProjectorError::CanonicalSecondaryDirectoryCreate { .. }
        ));
        assert!(
            blocked_err
                .to_string()
                .contains(&blocked_secondary.display().to_string()),
            "{blocked_err}"
        );

        let missing_primary = temporary.path().join("missing/canonical");
        let created_secondary = temporary.path().join("created/nested/canonical-secondary");
        let missing_cfg = test_projector_config(
            missing_primary.clone(),
            created_secondary.clone(),
            temporary.path().join("wallet-missing"),
        )?;
        let Err(open_err) =
            super::open_canonical_secondary(&missing_cfg, reorg_policy, &CancellationToken::new())
        else {
            return Err("missing primary path should fail".into());
        };
        assert!(matches!(
            open_err,
            ProjectorError::CanonicalSecondaryOpen { .. }
        ));
        let message = open_err.to_string();
        assert!(
            message.contains(&created_secondary.display().to_string()),
            "{message}"
        );
        assert!(
            message.contains(&missing_primary.display().to_string()),
            "{message}"
        );
        Ok(())
    }

    #[test]
    fn full_blocks_profiles_reject_canonical_store_without_block_blobs()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let canonical_path = temporary.path().join("canonical");
        let reorg_policy = CanonicalReorgPolicy::new(3)?;
        let _canonical = publish_test_canonical_store(&canonical_path, reorg_policy)?;

        for profile in ["wallet", "explorer"] {
            let secondary_path = temporary.path().join(format!("secondary-{profile}"));
            let wallet_path = temporary.path().join(format!("wallet-{profile}"));
            let cfg = super::config::load_projector_config_with_env(
                None,
                super::config::ProjectorConfigOverrides {
                    network: Some("zcash-regtest".to_owned()),
                    canonical_path: Some(canonical_path.clone()),
                    canonical_secondary_path: Some(secondary_path),
                    wallet_path: Some(wallet_path),
                    reorg_window_blocks: Some(3),
                    ..Default::default()
                },
                [
                    ("ZINDER_DEPLOYMENT__PRESET".to_owned(), profile.to_owned()),
                    ("ZINDER_STORAGE__FULL_BLOCKS".to_owned(), "true".to_owned()),
                ],
            )?;
            assert_eq!(
                cfg.expected_canonical_raw_blob_retention,
                zinder_store::RawBlobRetention::All
            );
            let Err(open_err) =
                super::open_canonical_secondary(&cfg, reorg_policy, &CancellationToken::new())
            else {
                return Err(format!(
                    "profile {profile} with full_blocks = true must reject store without block blobs"
                )
                .into());
            };
            assert!(matches!(
                open_err,
                ProjectorError::CanonicalSecondaryOpen { .. }
            ));
        }
        Ok(())
    }
}
