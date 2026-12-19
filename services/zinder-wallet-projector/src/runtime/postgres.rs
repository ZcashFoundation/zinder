//! PostgreSQL wallet projection runtime orchestration for `zinder-wallet-projector`.

use std::{sync::Arc, time::Duration};

use tokio_util::sync::CancellationToken;
use zinder_core::Network;
use zinder_postgres::{
    PostgresPoolConfig, PostgresProbePool, PostgresReaderConfig, PostgresSslMode,
    PostgresStoreError,
};
use zinder_runtime::{
    PostgresSslModeSetting, Readiness, ReadinessCause, ReadinessState,
    ResolvedPostgresPoolSettings, ResolvedSegmentStoreSettings, S3AddressingStyleSetting,
    StartupPhase, StartupPhaseGuard,
};
use zinder_segment_store::{
    FsSegmentBlobStore, HttpRangeSegmentBlobStore, HttpRangeSegmentBlobStoreConfig,
    S3AddressingStyle, S3SegmentBlobStore, S3SegmentBlobStoreConfig, SegmentBlobError,
    SegmentBlobStore,
};
use zinder_store::{RawBlobRetention, schema_admission::ReasonCode};
use zinder_wallet_projection::WalletProjectionBuildState;

use super::{
    complete_pending_phase,
    config::{ProjectorConfig, ProjectorError, ProjectorPostgresConfig},
    display_digest, wallet_row_count,
};
use crate::postgres_build::{
    PostgresWalletBuildError, PostgresWalletBuildOptions,
    build_postgres_wallet_from_canonical_with_cancellation,
};
use crate::postgres_follow::{
    PostgresWalletFollowError, PostgresWalletFollowOptions, PostgresWalletFollowSession,
};

const INITIAL_FENCE_WAIT_BACKOFF: Duration = Duration::from_millis(100);
const MAX_FENCE_WAIT_BACKOFF: Duration = Duration::from_secs(1);
/// How often the projector looks again at a wallet schema whose owner has a
/// schema step to run or to finish.
const WALLET_SCHEMA_WAIT_POLL: Duration = Duration::from_secs(1);

pub(super) async fn project_postgres_wallet(
    config: &ProjectorConfig,
    pg: &ProjectorPostgresConfig,
    readiness: &Readiness,
    cancel: CancellationToken,
    active_phase: &mut Option<StartupPhaseGuard>,
) -> Result<(), ProjectorError> {
    let canonical_pool = build_postgres_pool_config(&pg.canonical_reader);
    let wallet_pool = build_postgres_pool_config(&pg.wallet_writer);
    if wallet_pool.schema_name == canonical_pool.schema_name {
        return Err(PostgresStoreError::Config {
            reason: format!(
                "wallet schema '{}' must not match canonical schema '{}'",
                wallet_pool.schema_name, canonical_pool.schema_name
            ),
        }
        .into());
    }
    let blob_store = build_segment_blob_store(&pg.segment_store)?;
    let mut canonical_reader_config =
        PostgresReaderConfig::new(canonical_pool.clone(), blob_store, config.network);
    canonical_reader_config.require_raw_blobs =
        config.expected_canonical_raw_blob_retention == RawBlobRetention::All;
    let owner_id = match &pg.writer_id {
        Some(id) => id.clone(),
        None => random_postgres_writer_id()?,
    };

    *active_phase = Some(StartupPhase::OpenStorage.start());
    let canonical_probe = PostgresProbePool::new_async(canonical_pool.clone()).await?;
    let wallet_probe = PostgresProbePool::new_async(wallet_pool.clone()).await?;
    if !wait_for_postgres_canonical_ready(
        &canonical_probe,
        config.network,
        pg.secondary_catchup_interval,
        readiness,
        &cancel,
    )
    .await?
    {
        return Ok(());
    }

    let mut schema_wait = WalletSchemaWait::default();
    loop {
        match wallet_probe
            .ensure_wallet_schema_initialized(&canonical_pool.schema_name, config.network)
            .await
        {
            Ok(()) => break,
            Err(error) => {
                let error = ProjectorError::from(error);
                if !schema_wait.pause_for(error, readiness, &cancel).await? {
                    return Ok(());
                }
            }
        }
    }
    complete_pending_phase(active_phase);
    *active_phase = Some(StartupPhase::RecoverState.start());

    let loop_ctx = PostgresProjectorContext {
        config,
        pg,
        canonical_reader_config: &canonical_reader_config,
        wallet_pool: &wallet_pool,
        wallet_probe: &wallet_probe,
        owner_id: &owner_id,
    };
    run_postgres_projector_loop(&loop_ctx, readiness, cancel, active_phase).await
}

struct PostgresProjectorContext<'a> {
    config: &'a ProjectorConfig,
    pg: &'a ProjectorPostgresConfig,
    canonical_reader_config: &'a PostgresReaderConfig,
    wallet_pool: &'a PostgresPoolConfig,
    wallet_probe: &'a PostgresProbePool,
    owner_id: &'a str,
}

impl PostgresProjectorContext<'_> {
    fn build_options(&self) -> PostgresWalletBuildOptions {
        let mut opts = PostgresWalletBuildOptions::new(
            self.canonical_reader_config.clone(),
            self.wallet_pool.clone(),
            self.owner_id,
            self.config.reorg_window_blocks,
        );
        // The cold build plans the same wallet transitions as following, so
        // it uses the same logical-byte budget; a dense chunk that exceeds a
        // smaller default aborts the whole build.
        opts.max_transition_logical_bytes = build_transition_logical_bytes(self.config);
        opts.max_accounted_reorg_undo_bytes =
            Some(self.config.build.max_accounted_reorg_undo_bytes);
        opts
    }

    fn follow_options(&self) -> PostgresWalletFollowOptions {
        let mut opts = PostgresWalletFollowOptions::new(
            self.canonical_reader_config.clone(),
            self.wallet_pool.clone(),
            self.owner_id,
        );
        opts.secondary_catchup_interval = self.pg.secondary_catchup_interval;
        opts.max_transition_logical_bytes = self.config.follow.max_transition_logical_bytes;
        opts.max_accounted_reorg_undo_bytes =
            Some(self.config.build.max_accounted_reorg_undo_bytes);
        opts
    }
}

async fn run_postgres_projector_loop(
    ctx: &PostgresProjectorContext<'_>,
    readiness: &Readiness,
    cancel: CancellationToken,
    active_phase: &mut Option<StartupPhaseGuard>,
) -> Result<(), ProjectorError> {
    let mut fence_wait = WalletFenceWait::default();
    let mut schema_wait = WalletSchemaWait::default();
    loop {
        if cancel.is_cancelled() {
            return Ok(());
        }
        let error =
            match build_and_follow(ctx, readiness, &cancel, active_phase, &mut fence_wait).await {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
        let keeps_running = if wallet_fence_is_held(&error) {
            fence_wait.pause(ctx.owner_id, readiness, &cancel).await
        } else {
            schema_wait.pause_for(error, readiness, &cancel).await?
        };
        if !keeps_running {
            return Ok(());
        }
    }
}

/// Builds the wallet when it is not READY, then follows the canonical store
/// until shutdown. Returns the error that ended either.
async fn build_and_follow(
    ctx: &PostgresProjectorContext<'_>,
    readiness: &Readiness,
    cancel: &CancellationToken,
    active_phase: &mut Option<StartupPhaseGuard>,
    fence_wait: &mut WalletFenceWait,
) -> Result<(), ProjectorError> {
    let existing_control = ctx
        .wallet_probe
        .inspect_wallet_control_state(ctx.config.network)
        .await?;
    let needs_cold_build = match existing_control {
        None => true,
        Some(control) => !matches!(control.build_state, WalletProjectionBuildState::Ready(_)),
    };
    if needs_cold_build {
        if !build_postgres_wallet(ctx.build_options(), readiness, cancel).await? {
            return Ok(());
        }
        *fence_wait = WalletFenceWait::default();
    }
    if cancel.is_cancelled() {
        return Ok(());
    }
    follow_postgres_wallet(
        ctx.follow_options(),
        readiness,
        cancel.clone(),
        active_phase,
    )
    .await
}

/// Whether another projector's active term in `wallet_writer_fence` stopped
/// the build or the follow.
fn wallet_fence_is_held(error: &ProjectorError) -> bool {
    matches!(
        error,
        ProjectorError::PostgresBuild(PostgresWalletBuildError::WalletStore { source })
        | ProjectorError::PostgresFollow(PostgresWalletFollowError::WalletStore { source })
            if source.is_active_wallet_fence_held()
    )
}

/// Backoff while another projector holds the wallet's writer fence.
struct WalletFenceWait {
    delay: Duration,
    logged: bool,
}

impl Default for WalletFenceWait {
    fn default() -> Self {
        Self {
            delay: INITIAL_FENCE_WAIT_BACKOFF,
            logged: false,
        }
    }
}

impl WalletFenceWait {
    /// Sleeps once and returns whether the projector keeps running.
    async fn pause(
        &mut self,
        owner_id: &str,
        readiness: &Readiness,
        cancel: &CancellationToken,
    ) -> bool {
        if self.logged {
            tracing::debug!(
                target: "zinder::projector",
                event = "postgres_wallet_fence_held_retrying",
                owner_id,
                delay_ms = self.delay.as_millis(),
                "wallet_writer_fence still held by another active owner; retrying"
            );
        } else {
            tracing::info!(
                target: "zinder::projector",
                event = "postgres_wallet_fence_held_waiting",
                owner_id,
                "wallet_writer_fence is held by another active owner; waiting with backoff"
            );
            self.logged = true;
        }
        readiness.set(ReadinessState::syncing(None, None, None));
        tokio::select! {
            biased;
            () = cancel.cancelled() => return false,
            () = tokio::time::sleep(self.delay) => {}
        }
        self.delay = (self.delay * 2).min(MAX_FENCE_WAIT_BACKOFF);
        true
    }
}

/// The reason the wallet schema's owner has work to do before this projector
/// can open it, when `error` is that wait.
///
/// Only the wallet schema's own admission counts. Every other error, a
/// refused wallet included, is returned to the caller unchanged.
fn wallet_schema_wait_code(error: &ProjectorError) -> Option<ReasonCode> {
    let (ProjectorError::PostgresStore(source)
    | ProjectorError::PostgresBuild(PostgresWalletBuildError::WalletStore { source })
    | ProjectorError::PostgresFollow(PostgresWalletFollowError::WalletStore { source })) = error
    else {
        return None;
    };
    if let PostgresStoreError::SchemaAdmissionWait { code } = source {
        Some(*code)
    } else {
        None
    }
}

/// Waits while the wallet schema's owner runs a schema step.
///
/// `zinder migrate apply` fences this projector out, changes the schema and
/// raises its version. Until it finishes, the projector reports not ready and
/// looks again; it opens the wallet once the header names this binary's
/// schema.
#[derive(Default)]
struct WalletSchemaWait {
    logged: Option<ReasonCode>,
}

impl WalletSchemaWait {
    /// Sleeps once when `error` is a wallet schema wait and returns whether
    /// the projector keeps running. Returns any other error.
    async fn pause_for(
        &mut self,
        error: ProjectorError,
        readiness: &Readiness,
        cancel: &CancellationToken,
    ) -> Result<bool, ProjectorError> {
        let Some(code) = wallet_schema_wait_code(&error) else {
            return Err(error);
        };
        if self.logged != Some(code) {
            tracing::info!(
                target: "zinder::projector",
                event = "postgres_wallet_schema_waiting",
                code = %code,
                "the wallet schema needs `zinder migrate apply` to finish; waiting"
            );
            self.logged = Some(code);
        }
        readiness.set(ReadinessState::not_ready(
            ReadinessCause::StorageUnavailable,
        ));
        tokio::select! {
            biased;
            () = cancel.cancelled() => Ok(false),
            () = tokio::time::sleep(WALLET_SCHEMA_WAIT_POLL) => Ok(true),
        }
    }
}

async fn follow_postgres_wallet(
    follow_options: PostgresWalletFollowOptions,
    readiness: &Readiness,
    cancel: CancellationToken,
    active_phase: &mut Option<StartupPhaseGuard>,
) -> Result<(), ProjectorError> {
    let mut session = match Box::pin(PostgresWalletFollowSession::open_with_controls(
        follow_options,
        readiness.clone(),
        cancel.clone(),
    ))
    .await
    {
        Ok(session) => session,
        Err(PostgresWalletFollowError::Cancelled) if cancel.is_cancelled() => return Ok(()),
        Err(error) => {
            if !matches!(
                &error,
                PostgresWalletFollowError::WalletStore { source } if source.is_active_wallet_fence_held()
            ) {
                readiness.set(ReadinessState::not_ready(
                    ReadinessCause::StorageUnavailable,
                ));
            }
            return Err(error.into());
        }
    };
    complete_pending_phase(active_phase);

    let run_outcome = Box::pin(session.run()).await;
    if let Err(close_error) = session.close().await {
        tracing::warn!(
            target: "zinder::projector",
            event = "postgres_wallet_follow_close_failed",
            error = %close_error,
            "failed to release postgres wallet writer fence on exit"
        );
    }
    match run_outcome {
        Ok(()) => Ok(()),
        Err(PostgresWalletFollowError::Cancelled) if cancel.is_cancelled() => Ok(()),
        Err(error) => Err(error.into()),
    }
}

async fn build_postgres_wallet(
    build_options: PostgresWalletBuildOptions,
    readiness: &Readiness,
    cancel: &CancellationToken,
) -> Result<bool, ProjectorError> {
    readiness.set(ReadinessState::syncing(None, None, None));
    let build_cancel = cancel.clone();
    match Box::pin(build_postgres_wallet_from_canonical_with_cancellation(
        build_options,
        move || build_cancel.is_cancelled(),
    ))
    .await
    {
        Ok(outcome) => {
            let report = &outcome.report;
            tracing::info!(
                target: "zinder::projector",
                event = "wallet_projection_construction_complete",
                height = report.source_position.tip.height.value(),
                chain_epoch = report.source_position.chain_epoch_id.value(),
                event_sequence = report.source_position.event_sequence,
                row_count = wallet_row_count(report.row_counts),
                projection_digest = %display_digest(&report.projection_digest.as_bytes()),
                build_seconds = report.total_duration.as_secs_f64(),
                "postgres wallet projection constructed and entering continuous following"
            );
            Ok(true)
        }
        Err(PostgresWalletBuildError::Cancelled) if cancel.is_cancelled() => Ok(false),
        Err(error) => {
            let fence_held = matches!(
                &error,
                PostgresWalletBuildError::WalletStore { source } if source.is_active_wallet_fence_held()
            );
            if !fence_held
                && (matches!(
                    &error,
                    PostgresWalletBuildError::WalletStore { source } if source.is_fatal_for_writer()
                ) || matches!(
                    &error,
                    PostgresWalletBuildError::CanonicalFenceMismatch { .. }
                ))
            {
                readiness.set(ReadinessState::not_ready(
                    ReadinessCause::StorageUnavailable,
                ));
            }
            Err(error.into())
        }
    }
}

async fn wait_for_postgres_canonical_ready(
    canonical_probe: &PostgresProbePool,
    network: Network,
    poll_interval: Duration,
    readiness: &Readiness,
    cancel: &CancellationToken,
) -> Result<bool, ProjectorError> {
    let mut logged_wait = false;
    loop {
        if cancel.is_cancelled() {
            return Ok(false);
        }
        let probe = tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(false),
            probe = canonical_probe.probe_ready_store(network) => probe,
        };
        match probe {
            Ok(true) => return Ok(true),
            Ok(false) => {
                if !logged_wait {
                    tracing::info!(
                        target: "zinder::projector",
                        schema = %canonical_probe.schema_name(),
                        "waiting for PostgreSQL canonical store to become ready"
                    );
                    logged_wait = true;
                }
                readiness.set(ReadinessState::syncing(None, None, None));
            }
            Err(error) if is_recoverable_canonical_probe_error(&error) => {
                tracing::debug!(
                    target: "zinder::projector",
                    %error,
                    "transient PostgreSQL canonical readiness probe failure; retrying"
                );
                readiness.set(ReadinessState::not_ready(
                    ReadinessCause::StorageUnavailable,
                ));
            }
            Err(error) => return Err(error.into()),
        }
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(false),
            () = tokio::time::sleep(poll_interval) => {}
        }
    }
}

fn is_recoverable_canonical_probe_error(error: &PostgresStoreError) -> bool {
    (error.is_connection_failure()
        || error.is_awaiting_store()
        || matches!(error, PostgresStoreError::ReadDeadlineElapsed { .. }))
        && !error.is_fatal_for_writer()
}

fn build_postgres_pool_config(settings: &ResolvedPostgresPoolSettings) -> PostgresPoolConfig {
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

fn build_segment_blob_store(
    settings: &ResolvedSegmentStoreSettings,
) -> Result<Arc<dyn SegmentBlobStore>, SegmentBlobError> {
    match settings {
        ResolvedSegmentStoreSettings::Fs { path } => Ok(Arc::new(FsSegmentBlobStore::open(path)?)),
        ResolvedSegmentStoreSettings::Http {
            public_base_url,
            prefix,
            request_timeout,
        } => {
            let mut config = HttpRangeSegmentBlobStoreConfig::new(public_base_url.clone());
            config.prefix.clone_from(prefix);
            config.request_timeout = *request_timeout;
            Ok(Arc::new(HttpRangeSegmentBlobStore::new(config)?))
        }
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
            let mut config = S3SegmentBlobStoreConfig::cloudflare_r2(
                endpoint.clone(),
                bucket.clone(),
                access_key_id.clone(),
                secret_access_key.clone(),
            );
            config.region.clone_from(region);
            config.prefix.clone_from(prefix);
            config.addressing = match addressing_style {
                S3AddressingStyleSetting::Path => S3AddressingStyle::PathStyle,
                S3AddressingStyleSetting::VirtualHosted => S3AddressingStyle::VirtualHosted,
            };
            config.request_timeout = *request_timeout;
            Ok(Arc::new(S3SegmentBlobStore::new(config)?))
        }
    }
}

fn random_postgres_writer_id() -> Result<String, PostgresStoreError> {
    let mut random_suffix = [0_u8; 16];
    getrandom::fill(&mut random_suffix).map_err(|source| PostgresStoreError::Config {
        reason: format!("failed to generate postgres wallet writer owner_id: {source}"),
    })?;
    Ok(format!(
        "zinder-wallet-projector-{}",
        hex::encode(random_suffix)
    ))
}

/// Logical-byte budget one cold-build transition may plan.
///
/// The build uses the same configured budget as following, because it plans
/// the same wallet transitions; a chunk that exceeds it aborts the build.
fn build_transition_logical_bytes(config: &ProjectorConfig) -> std::num::NonZeroU64 {
    config.follow.max_transition_logical_bytes
}

#[cfg(test)]
mod tests {
    use zinder_runtime::ZinderConfig;

    use tokio_util::sync::CancellationToken;
    use zinder_postgres::PostgresStoreError;
    use zinder_runtime::{Readiness, ReadinessCause, ReadinessState};
    use zinder_store::schema_admission::ReasonCode;

    use super::{
        super::config::{ProjectorError, resolve_projector_config_from_raw},
        PostgresWalletBuildError, PostgresWalletFollowError, WalletSchemaWait,
        build_transition_logical_bytes, wallet_schema_wait_code,
    };

    /// The projector waits for a wallet schema step wherever it meets one,
    /// and for nothing else: any other wallet error and a canonical store's
    /// own wait keep their existing handling.
    #[test]
    fn only_a_wallet_schema_step_is_awaited() {
        let waiting = || PostgresStoreError::SchemaAdmissionWait {
            code: ReasonCode::MigrationInProgress,
        };
        for awaited in [
            ProjectorError::PostgresStore(PostgresStoreError::SchemaAdmissionWait {
                code: ReasonCode::MigrationRequired,
            }),
            ProjectorError::PostgresBuild(PostgresWalletBuildError::WalletStore {
                source: waiting(),
            }),
            ProjectorError::PostgresFollow(PostgresWalletFollowError::WalletStore {
                source: waiting(),
            }),
        ] {
            assert!(wallet_schema_wait_code(&awaited).is_some(), "{awaited}");
        }
        for returned in [
            ProjectorError::PostgresStore(PostgresStoreError::Config {
                reason: "refused".to_owned(),
            }),
            ProjectorError::PostgresStore(PostgresStoreError::StoreNotReady {
                schema: "wallet".to_owned(),
            }),
            ProjectorError::PostgresFollow(PostgresWalletFollowError::CanonicalStore {
                source: waiting(),
            }),
        ] {
            assert!(wallet_schema_wait_code(&returned).is_none(), "{returned}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_wallet_schema_wait_reports_not_ready_and_stops_on_shutdown()
    -> Result<(), Box<dyn std::error::Error>> {
        let readiness = Readiness::new(ReadinessState::syncing(None, None, None));
        let cancel = CancellationToken::new();
        let waiting = || {
            ProjectorError::PostgresStore(PostgresStoreError::SchemaAdmissionWait {
                code: ReasonCode::MigrationRequired,
            })
        };
        let mut wait = WalletSchemaWait::default();
        assert!(wait.pause_for(waiting(), &readiness, &cancel).await?);
        assert_eq!(readiness.report().cause, ReadinessCause::StorageUnavailable);

        cancel.cancel();
        assert!(!wait.pause_for(waiting(), &readiness, &cancel).await?);

        let refused = ProjectorError::PostgresStore(PostgresStoreError::Config {
            reason: "refused".to_owned(),
        });
        assert!(matches!(
            wait.pause_for(refused, &readiness, &cancel).await,
            Err(ProjectorError::PostgresStore(
                PostgresStoreError::Config { .. }
            ))
        ));
        Ok(())
    }

    #[test]
    fn the_cold_build_uses_the_configured_transition_limit()
    -> Result<(), Box<dyn std::error::Error>> {
        let raw: ZinderConfig = toml::from_str(
            "[network]\nname = \"zcash-regtest\"\n[wallet_projector.follow]\nmax_transition_logical_bytes = 268435456\n",
        )?;
        let config = resolve_projector_config_from_raw(raw)?;
        assert_eq!(
            build_transition_logical_bytes(&config).get(),
            268_435_456,
            "a raised limit must also apply to the cold build"
        );
        Ok(())
    }
}
