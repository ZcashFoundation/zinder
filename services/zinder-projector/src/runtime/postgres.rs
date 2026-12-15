//! PostgreSQL wallet projection runtime orchestration for `zinder-projector`.

use std::{sync::Arc, time::Duration};

use tokio_util::sync::CancellationToken;
use zinder_core::Network;
use zinder_postgres::{
    PostgresPoolConfig, PostgresReaderConfig, PostgresSslMode, PostgresStoreError,
    PostgresWalletStore, probe_ready_store,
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
use zinder_store::RawBlobRetention;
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

pub(super) async fn project_postgres_wallet(
    config: &ProjectorConfig,
    pg: &ProjectorPostgresConfig,
    readiness: &Readiness,
    cancel: CancellationToken,
    active_phase: &mut Option<StartupPhaseGuard>,
) -> Result<(), ProjectorError> {
    let canonical_pool = build_postgres_pool_config(&pg.canonical_reader);
    let wallet_pool = build_postgres_pool_config(&pg.wallet_writer);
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
    if !wait_for_postgres_canonical_ready(
        &canonical_pool,
        config.network,
        pg.secondary_catchup_interval,
        readiness,
        &cancel,
    )
    .await?
    {
        return Ok(());
    }

    PostgresWalletStore::ensure_schema_initialized(&wallet_pool, &canonical_pool.schema_name)
        .await?;
    let existing_control =
        PostgresWalletStore::inspect_control_state(&wallet_pool, config.network).await?;
    complete_pending_phase(active_phase);
    *active_phase = Some(StartupPhase::RecoverState.start());

    let needs_cold_build = match existing_control {
        None => true,
        Some(control) => !matches!(control.build_state, WalletProjectionBuildState::Ready(_)),
    };
    if needs_cold_build {
        let mut build_options = PostgresWalletBuildOptions::new(
            canonical_reader_config.clone(),
            wallet_pool.clone(),
            owner_id.clone(),
            config.reorg_window_blocks,
        );
        build_options.max_accounted_reorg_undo_bytes =
            Some(config.build.max_accounted_reorg_undo_bytes);
        let built = build_postgres_wallet(build_options, readiness, &cancel).await?;
        if !built {
            return Ok(());
        }
    }

    if cancel.is_cancelled() {
        return Ok(());
    }

    let mut follow_options =
        PostgresWalletFollowOptions::new(canonical_reader_config, wallet_pool, owner_id);
    follow_options.secondary_catchup_interval = pg.secondary_catchup_interval;
    follow_options.max_transition_logical_bytes = config.follow.max_transition_logical_bytes;
    follow_options.max_accounted_reorg_undo_bytes =
        Some(config.build.max_accounted_reorg_undo_bytes);

    follow_postgres_wallet(follow_options, readiness, cancel, active_phase).await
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
            readiness.set(ReadinessState::not_ready(
                ReadinessCause::StorageUnavailable,
            ));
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
            if matches!(
                &error,
                PostgresWalletBuildError::WalletStore { source } if source.is_fatal_for_writer()
            ) || matches!(
                &error,
                PostgresWalletBuildError::CanonicalFenceMismatch { .. }
            ) {
                readiness.set(ReadinessState::not_ready(
                    ReadinessCause::StorageUnavailable,
                ));
            }
            Err(error.into())
        }
    }
}

async fn wait_for_postgres_canonical_ready(
    canonical_pool: &PostgresPoolConfig,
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
            probe = probe_ready_store(canonical_pool, network) => probe,
        };
        match probe {
            Ok(true) => return Ok(true),
            Ok(false) => {
                if !logged_wait {
                    tracing::info!(
                        target: "zinder::projector",
                        schema = %canonical_pool.schema_name,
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
        || matches!(
            error,
            PostgresStoreError::ReadDeadlineElapsed { .. }
                | PostgresStoreError::StoreNotReady { .. }
        ))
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
    Ok(format!("zinder-projector-{}", hex::encode(random_suffix)))
}
