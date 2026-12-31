//! Following that parks on a refused transition and resumes once
//! a reorg changes it, against a real canonical writer, secondary, and wallet
//! store.

use std::{
    net::SocketAddr,
    num::{NonZeroU32, NonZeroU64},
    path::{Path, PathBuf},
    str::FromStr as _,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use parking_lot::Mutex;
use tempfile::TempDir;
use tokio::sync::Notify;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, Response, Status};
use zinder_canonical_facts::{
    CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
    encode_canonical_block_replay,
};
use zinder_core::{
    BlockHash, BlockId, Network, TransactionComponentCounts, TransactionVersion,
    TransparentInputFact, TransparentOutPoint, TransparentOutputFact, UnixTimestampMillis,
};
use zinder_proto::v1::ingest::{
    AcquireCanonicalProjectionBuildLeaseRequest, CanonicalEventPageRequest,
    CanonicalEventPageResponse, CanonicalProjectionBuildLease,
    CanonicalProjectionBuildLeaseResponse, CanonicalWriterStatusRequest,
    CanonicalWriterStatusResponse, CreateCanonicalOwnerCheckpointRequest,
    CreateCanonicalOwnerCheckpointResponse, CreateStateBundleCaptureRequest,
    ReadmitCanonicalOwnerCheckpointRequest, ReleaseCanonicalProjectionBuildLeaseRequest,
    ReleaseCanonicalProjectionBuildLeaseResponse, RenewCanonicalProjectionBuildLeaseRequest,
    canonical_control_server::{CanonicalControl, CanonicalControlServer},
    projector_control_client::ProjectorControlClient,
};
use zinder_runtime::{
    AuthenticatedChannel, BearerToken, Readiness, ReadinessCause, ReadinessReport,
    ResolvedProjectorControl, connect_zinder_grpc, expected_writer_fence,
};
use zinder_store::{
    CanonicalBuildBlock, CanonicalEventCursor, CanonicalEventFence, CanonicalEventHistoryRequest,
    CanonicalLiveAppend, CanonicalLiveReplacement, CanonicalReorgPolicy, CanonicalReplacementBlock,
    CanonicalStoreError, ProjectionBuildAnchor, ProjectionBuildLease, ProjectionBuildLeaseId,
    RawBlobRetention, RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbResourceBudget,
};
use zinder_wallet_projection::WalletCanonicalSourceIdentity;
use zinder_wallet_rocksdb::{
    RocksDbWalletBuildOptions, RocksDbWalletStore, build_wallet_from_canonical,
};

use super::super::{
    CanonicalSecondarySlot, NextWalletTransition, ProjectorControlTasks,
    RetainedEventPageValidation, WalletTransitionOutcome, apply_next_wallet_transition,
    canonical_writer_control::{CanonicalWriterControlClient, CanonicalWriterControlError},
    config::{
        DEFAULT_PARKED_RETENTION_LEASE_DURATION, ProjectorBuildConfig, ProjectorConfig,
        ProjectorError, ProjectorFollowConfig,
    },
    fetch_retained_event_page_to_target, plan_next_wallet_transition, recover_wallet_transition,
    reopen_secondary_until, run_continuous_wallet_following,
    tests::{baseline_writer, empty_canonical_block, writer_retained_event},
    wallet_transition_outcome,
};

mod stalled_following;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const REORG_WINDOW_BLOCKS: u32 = 16;
/// Admits a transition over empty blocks and refuses one that creates
/// [`DENSE_BLOCK_OUTPUTS`] transparent outputs.
const TRANSITION_LIMIT_BYTES: u64 = 64 * 1024;
const DENSE_BLOCK_OUTPUTS: u32 = 1_024;
const WAIT_TIMEOUT: Duration = Duration::from_mins(1);
const PROJECTOR_CONTROL_TOKEN: &str = "parked-following-test-token";
const CAPTURE_RETRIES: u32 = 8;
const CAPTURE_RETRY_INTERVAL: Duration = Duration::from_millis(10);

#[tokio::test]
async fn recovery_replans_an_append_overwritten_by_a_reorg() -> TestResult {
    recover_after_reorg(false, false).await
}

#[tokio::test]
async fn recovery_replans_an_overwritten_reconciliation_after_another_reorg() -> TestResult {
    recover_after_reorg(true, false).await
}

#[tokio::test]
async fn recovery_fails_closed_if_the_replanned_transition_is_also_missing_replay() -> TestResult {
    recover_after_reorg(false, true).await
}

#[tokio::test]
async fn recovery_times_out_while_the_event_page_is_stalled() -> TestResult {
    interrupted_recovery_rpc(StalledRecoveryRpc::EventPage, false).await
}

#[tokio::test]
async fn recovery_cancels_while_the_event_page_is_stalled() -> TestResult {
    interrupted_recovery_rpc(StalledRecoveryRpc::EventPage, true).await
}

async fn interrupted_recovery_rpc(rpc: StalledRecoveryRpc, cancelled: bool) -> TestResult {
    let Some(listener) = bind_loopback().await? else {
        return Ok(());
    };
    let root = TempDir::new()?;
    let ParkFixture {
        writer,
        secondary,
        wallet,
    } = ParkFixture::build(root.path())?;
    let wallet_source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
    let fence = secondary.event_fence();
    let mut slot = CanonicalSecondarySlot(Some(secondary));
    let started = Arc::new(Notify::new());
    let mut writer = RecordingCanonicalControl::new(writer);
    writer.stalled_recovery_rpc = Some((rpc, Arc::clone(&started)));
    let server_cancel = CancellationToken::new();
    let _server_guard = server_cancel.clone().drop_guard();
    let endpoint = spawn_canonical_control(listener, writer.clone(), server_cancel)?;
    let mut control = CanonicalWriterControlClient::connect(&endpoint, None, None).await?;
    let mut config = park_config(root.path(), &endpoint, "127.0.0.1:0".parse()?)?;
    config.fence_convergence_timeout = if cancelled {
        Duration::from_secs(30)
    } else {
        Duration::from_secs(2)
    };
    let cancel = CancellationToken::new();
    let mut pending = Box::pin(recover_wallet_transition(
        &mut slot,
        &mut control,
        wallet_source,
        &config,
        &cancel,
        fence.visible_tip().height,
        |_, _| {
            Err(ProjectorError::CanonicalEventPageInvalid {
                reason: "the fixture RPC must stall before application",
            })
        },
    ));
    tokio::select! {
        outcome = &mut pending => return Err(format!("recovery ended before the stalled RPC started: {outcome:?}").into()),
        started = tokio::time::timeout(Duration::from_secs(5), started.notified()) => started?,
    }
    if cancelled {
        cancel.cancel();
    }
    let outcome = tokio::time::timeout(Duration::from_secs(5), pending).await?;
    if cancelled {
        assert!(matches!(outcome?, WalletTransitionOutcome::Cancelled));
    } else {
        assert!(matches!(
            outcome,
            Err(ProjectorError::CanonicalStore(zinder_store::CanonicalStoreError::AdmissionRefused { path, reason }))
                if path == config.canonical_path && reason == "canonical secondary recovery timed out"
        ));
    }
    let calls = writer.calls.snapshot();
    assert_eq!(calls.writer_statuses, 1);
    assert_eq!(calls.event_pages, 1);
    assert_eq!(calls.renews, 0);
    assert_eq!(slot.get()?.event_fence(), fence);
    Ok(())
}

#[allow(
    clippy::too_many_lines,
    reason = "the regression verifies planning, real writer attestation, retained-event replacement, and wallet publication in order"
)]
async fn recover_after_reorg(initial_reconciliation: bool, retry_missing: bool) -> TestResult {
    let Some(listener) = bind_loopback().await? else {
        return Ok(());
    };
    let root = TempDir::new()?;
    let ParkFixture {
        writer,
        mut secondary,
        mut wallet,
    } = ParkFixture::build(root.path())?;
    let cancel = CancellationToken::new();
    let budget = NonZeroU64::new(16 * 1024 * 1024).ok_or("missing test replay budget")?;
    let baseline = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
    let cursor = baseline.source_position().event_cursor.as_bytes();
    let events = secondary.canonical_event_history(CanonicalEventHistoryRequest::new(
        Some(&cursor),
        NonZeroU32::MIN,
    ))?;
    let transition = plan_next_wallet_transition(&secondary, &events)?;
    let wallet_source = apply_next_wallet_transition(
        &mut wallet,
        &secondary,
        baseline,
        &transition,
        REORG_WINDOW_BLOCKS,
        budget,
        &cancel,
    )?
    .ok_or("fixture wallet must advance to height two")?
    .source;

    let writer = RecordingCanonicalControl::new(writer);
    writer.append(empty_canonical_block(3, [0x22; 32], [0x33; 32])?)?;
    if initial_reconciliation {
        writer.replace_from_height_two(vec![
            empty_canonical_block(2, [0x11; 32], [0x42; 32])?,
            empty_canonical_block(3, [0x42; 32], [0x43; 32])?,
        ])?;
    }
    secondary.try_catch_up_following()?;
    let server_cancel = CancellationToken::new();
    let _server_guard = server_cancel.clone().drop_guard();
    let endpoint = spawn_canonical_control(listener, writer.clone(), server_cancel)?;
    let mut control = CanonicalWriterControlClient::connect(&endpoint, None, None).await?;
    let config = park_config(root.path(), &endpoint, "127.0.0.1:0".parse()?)?;
    let RetainedEventPageValidation::Events(events) = fetch_retained_event_page_to_target(
        &mut control,
        &secondary,
        wallet_source,
        secondary.event_fence(),
    )
    .await?
    else {
        return Err("the initial page must match the secondary".into());
    };
    let initial = plan_next_wallet_transition(&secondary, &events)?;
    assert_eq!(
        matches!(initial, NextWalletTransition::ReconcileOverwritten { .. }),
        initial_reconciliation,
    );
    let replanned_created_at = UnixTimestampMillis::new(30);
    writer.replace_from_height_two_created_at(
        vec![
            empty_canonical_block(2, [0x11; 32], [0x52; 32])?,
            empty_canonical_block(3, [0x52; 32], [0x53; 32])?,
        ],
        replanned_created_at,
    )?;
    let expected = writer.with_writer(|writer| Ok(writer.event_fence()))?;
    let height = initial.resulting_fence().visible_tip().height;
    let mut canonical = CanonicalSecondarySlot(Some(secondary));
    let outcome = recover_wallet_transition(
        &mut canonical,
        &mut control,
        wallet_source,
        &config,
        &cancel,
        height,
        |canonical, transition| {
            assert!(matches!(
                transition,
                NextWalletTransition::ReconcileOverwritten { .. }
            ));
            assert_eq!(transition.resulting_fence(), expected);
            if retry_missing {
                return Err(
                    zinder_store::CanonicalStoreError::MissingLiveTailReplay { height }.into(),
                );
            }
            wallet_transition_outcome(
                transition,
                apply_next_wallet_transition(
                    &mut wallet,
                    canonical,
                    wallet_source,
                    transition,
                    REORG_WINDOW_BLOCKS,
                    budget,
                    &cancel,
                ),
            )
        },
    )
    .await;
    let calls = writer.calls.snapshot();
    assert_eq!(calls.writer_statuses, 1);
    assert_eq!(calls.event_pages, 2);
    assert_eq!(canonical.get()?.event_fence(), expected);
    if retry_missing {
        assert!(matches!(
            outcome,
            Err(ProjectorError::CanonicalStore(zinder_store::CanonicalStoreError::MissingLiveTailReplay { height: missing }))
                if missing == height
        ));
        assert_eq!(
            WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence()),
            wallet_source
        );
    } else {
        let WalletTransitionOutcome::Applied(applied) = outcome? else {
            return Err("the replacement branch must be applied".into());
        };
        assert_eq!(
            applied.committed_at, replanned_created_at,
            "the visibility delay uses the replanned commit, not the first plan"
        );
        let applied = applied.source;
        assert_eq!(applied.source_position().tip, expected.visible_tip());
        assert_eq!(
            applied.source_position().event_sequence,
            expected.chain_event_sequence()
        );
        assert_eq!(applied.source_sequence_digest(), expected.sequence_digest());
    }
    Ok(())
}

#[tokio::test]
async fn cancelled_secondary_reopen_drains_and_restores_the_slot() -> TestResult {
    interrupted_secondary_reopen_restores_slot(true).await
}

#[tokio::test]
async fn timed_out_secondary_reopen_drains_and_restores_the_slot() -> TestResult {
    interrupted_secondary_reopen_restores_slot(false).await
}

async fn interrupted_secondary_reopen_restores_slot(cancelled: bool) -> TestResult {
    let root = TempDir::new()?;
    let ParkFixture { secondary, .. } = ParkFixture::build(root.path())?;
    let fence = secondary.event_fence();
    let height = fence.visible_tip().height;
    let mut canonical = CanonicalSecondarySlot(Some(secondary));
    let config = park_config(root.path(), "http://127.0.0.1:1", "127.0.0.1:0".parse()?)?;
    let cancel = CancellationToken::new();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(100);
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let mut pending = Box::pin(reopen_secondary_until(
        &mut canonical,
        &config,
        &cancel,
        deadline,
        move |_| {
            let _ = entered.send(());
            let _ = released.recv();
            Err(zinder_store::CanonicalStoreError::MissingLiveTailReplay { height })
        },
    ));
    tokio::select! {
        outcome = &mut pending => return Err(format!("reopen completed before the worker was released: {outcome:?}").into()),
        started = started => started?,
    }
    if cancelled {
        cancel.cancel();
    }
    tokio::select! {
        biased;
        outcome = &mut pending => return Err(format!("interrupted reopen returned before the worker was drained: {outcome:?}").into()),
        () = tokio::time::sleep_until(deadline + Duration::from_millis(10)) => {}
    }
    release.send(())?;
    let outcome = pending.await;
    if cancelled {
        assert!(!outcome?);
    } else {
        assert!(matches!(outcome, Err(ProjectorError::CanonicalStore(
            zinder_store::CanonicalStoreError::AdmissionRefused { path, .. }
        )) if path == config.canonical_path));
    }
    assert_eq!(canonical.get()?.event_fence(), fence);
    Ok(())
}

#[tokio::test]
async fn fresh_and_resumed_wallets_complete_startup_at_the_writer_fence() -> TestResult {
    let Some(listener) = bind_loopback().await? else {
        return Ok(());
    };
    let root = TempDir::new()?;
    let policy = CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?;
    let (mut writer, _) = baseline_writer(&root.path().join("canonical"), policy)?;
    writer.admit_network_upgrade_schedule(&zinder_testkit::sample_regtest_upgrade_activations())?;
    let server_cancel = CancellationToken::new();
    let endpoint = spawn_canonical_control(
        listener,
        RecordingCanonicalControl::new(writer),
        server_cancel.clone(),
    )?;
    let config = park_config(root.path(), &endpoint, "127.0.0.1:0".parse()?)?;

    for resume in [false, true] {
        assert_eq!(config.wallet_path.exists(), resume);
        let capture = zinder_testkit::LogCapture::install_for_target("zinder::startup");
        let readiness = Readiness::default();
        let cancel = CancellationToken::new();
        let mut owner = Box::pin(super::super::run_owned_projector(
            &config,
            &readiness,
            cancel.clone(),
        ));
        tokio::select! {
            outcome = &mut owner => return Err(format!("projector exited during startup: {outcome:?}").into()),
            report = wait_for_report(&readiness, "initial wallet catch-up", |state| state.is_ready) => {
                assert_eq!(report?.current_height, Some(1));
            }
        }
        cancel.cancel();
        owner.await?;

        let events = capture.events();
        let completed: Vec<_> = events
            .iter()
            .filter(|event| event.field("outcome") == Some("ok"))
            .filter_map(|event| event.field("phase"))
            .collect();
        assert_eq!(
            completed,
            [
                "open_storage",
                "admit_ingest_control",
                "recover_state",
                "start_api",
                "ready"
            ]
        );
    }
    server_cancel.cancel();
    Ok(())
}

#[tokio::test]
async fn startup_attributes_wallet_open_and_writer_fence_errors_to_their_own_phases() -> TestResult
{
    let Some(listener) = bind_loopback().await? else {
        return Ok(());
    };
    let root = TempDir::new()?;
    let policy = CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?;
    let (mut writer, _) = baseline_writer(&root.path().join("canonical"), policy)?;
    writer.admit_network_upgrade_schedule(&zinder_testkit::sample_regtest_upgrade_activations())?;
    let control = RecordingCanonicalControl::new(writer);
    let server_cancel = CancellationToken::new();
    let endpoint = spawn_canonical_control(listener, control.clone(), server_cancel.clone())?;
    let config = park_config(root.path(), &endpoint, "127.0.0.1:0".parse()?)?;
    std::fs::write(&config.wallet_path, b"not a wallet directory")?;

    let error = startup_failure(&config, "recover_state", Some("admit_ingest_control")).await?;
    assert!(matches!(error, ProjectorError::WalletStore(_)));
    assert_eq!(control.calls.snapshot().writer_statuses, 0);

    std::fs::remove_file(&config.wallet_path)?;
    let _committing_writer = control
        .writer
        .lock()
        .take()
        .ok_or("missing fixture writer")?;
    let error = startup_failure(&config, "admit_ingest_control", Some("recover_state")).await?;
    assert!(matches!(error, ProjectorError::CanonicalControl(
        CanonicalWriterControlError::Status(status)
    ) if status.code() == Code::Unavailable));
    assert_eq!(control.calls.snapshot().writer_statuses, 1);
    server_cancel.cancel();
    Ok(())
}

/// A projector restarted with a larger reorg window waits for the writer to
/// raise the store's window instead of exiting.
///
/// `zinder serve` starts the projector once the writer's control port
/// accepts connections, before the writer has reopened its store and raised
/// the window, and the writer answers writer status only after that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restarted_projector_waits_for_the_writer_to_raise_the_reorg_window() -> TestResult {
    let Some(listener) = bind_loopback().await? else {
        return Ok(());
    };
    let root = TempDir::new()?;
    let canonical_path = root.path().join("canonical");
    let (mut writer, _) = baseline_writer(
        &canonical_path,
        CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?,
    )?;
    writer.admit_network_upgrade_schedule(&zinder_testkit::sample_regtest_upgrade_activations())?;
    let control = RecordingCanonicalControl::new(writer);
    let server_cancel = CancellationToken::new();
    let endpoint = spawn_canonical_control(listener, control.clone(), server_cancel.clone())?;
    let raised = CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS * 2)?;
    let config = ProjectorConfig {
        reorg_window_blocks: raised.reorg_window_blocks(),
        ..park_config(root.path(), &endpoint, "127.0.0.1:0".parse()?)?
    };
    // The writer is reopening: its store still records the old window, and
    // it does not answer writer status yet.
    drop(
        control
            .writer
            .lock()
            .take()
            .ok_or("missing fixture writer")?,
    );

    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let mut owner = Box::pin(super::super::run_owned_projector(
        &config,
        &readiness,
        cancel.clone(),
    ));
    tokio::select! {
        outcome = &mut owner => {
            return Err(format!("projector exited before the writer raised its reorg window: {outcome:?}").into());
        }
        () = tokio::time::sleep(Duration::from_millis(750)) => {}
    }
    assert!(control.calls.snapshot().writer_statuses > 0);

    *control.writer.lock() = Some(
        RocksDbCanonicalStore::open_ready_with_network_upgrade_schedule(
            &canonical_path,
            &zinder_testkit::sample_regtest_upgrade_activations(),
            RawBlobRetention::None,
            raised,
            RocksDbResourceBudget::for_local_tests(),
        )?,
    );
    tokio::select! {
        outcome = &mut owner => {
            return Err(format!("projector exited after the writer raised its reorg window: {outcome:?}").into());
        }
        report = wait_for_report(&readiness, "initial wallet catch-up", |state| state.is_ready) => {
            report?;
        }
    }
    cancel.cancel();
    owner.await?;
    server_cancel.cancel();
    Ok(())
}

/// Once the writer has answered, it has finished revising store control, so
/// a reorg window it never raised refuses the projector.
#[tokio::test]
async fn a_reorg_window_the_answering_writer_never_raised_refuses_the_projector() -> TestResult {
    let Some(listener) = bind_loopback().await? else {
        return Ok(());
    };
    let root = TempDir::new()?;
    let (mut writer, _) = baseline_writer(
        &root.path().join("canonical"),
        CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?,
    )?;
    writer.admit_network_upgrade_schedule(&zinder_testkit::sample_regtest_upgrade_activations())?;
    let control = RecordingCanonicalControl::new(writer);
    let server_cancel = CancellationToken::new();
    let endpoint = spawn_canonical_control(listener, control.clone(), server_cancel.clone())?;
    let config = ProjectorConfig {
        reorg_window_blocks: REORG_WINDOW_BLOCKS * 2,
        ..park_config(root.path(), &endpoint, "127.0.0.1:0".parse()?)?
    };

    let error = startup_failure(&config, "open_storage", None).await?;
    assert!(
        matches!(
            &error,
            ProjectorError::CanonicalSecondaryOpen {
                source: CanonicalStoreError::ReorgWindowMismatch { .. },
                ..
            }
        ),
        "{error}"
    );
    assert_eq!(control.calls.snapshot().writer_statuses, 1);
    server_cancel.cancel();
    Ok(())
}

#[tokio::test]
async fn owner_control_bind_failure_prevents_resumed_wallet_readiness() -> TestResult {
    let Some(listener) = bind_loopback().await? else {
        return Ok(());
    };
    let control_addr = listener.local_addr()?;
    let root = TempDir::new()?;
    let ParkFixture {
        mut writer,
        secondary,
        wallet,
    } = ParkFixture::build(root.path())?;
    writer.admit_network_upgrade_schedule(&zinder_testkit::sample_regtest_upgrade_activations())?;
    let successor = writer.event_fence().chain_event_sequence();
    writer.prune_canonical_events_before(successor, UnixTimestampMillis::now())?;
    drop((wallet, secondary));

    let server_cancel = CancellationToken::new();
    let endpoint = spawn_canonical_control(
        listener,
        RecordingCanonicalControl::new(writer),
        server_cancel.clone(),
    )?;
    let config = park_config(root.path(), &endpoint, control_addr)?;
    let error = startup_failure(&config, "start_api", None).await?;
    assert!(
        matches!(error, ProjectorError::ProjectorControlBind { source, .. }
        if source.kind() == std::io::ErrorKind::AddrInUse)
    );
    server_cancel.cancel();
    Ok(())
}

async fn startup_failure(
    config: &ProjectorConfig,
    failed: &str,
    aborted: Option<&str>,
) -> TestResult<ProjectorError> {
    let capture = zinder_testkit::LogCapture::install_for_target("zinder::startup");
    let readiness = Readiness::default();
    let error = tokio::time::timeout(
        WAIT_TIMEOUT,
        Box::pin(super::super::run_owned_projector(
            config,
            &readiness,
            CancellationToken::new(),
        )),
    )
    .await?
    .err()
    .ok_or("expected startup to fail")?;
    let reason = error.to_string();
    let events = capture.events();
    let failures: Vec<_> = events
        .iter()
        .filter(|event| event.field("outcome") == Some("failed"))
        .map(|event| (event.field("phase"), event.field("reason")))
        .collect();
    assert_eq!(failures, [(Some(failed), Some(reason.as_str()))]);
    if let Some(aborted) = aborted {
        assert!(capture.any(|event| event.field("phase") == Some(aborted)
            && event.field("outcome") == Some("aborted")
            && event.field("reason").is_none()));
    }
    assert!(!readiness.report().is_ready);
    Ok(error)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_transition_parks_following_until_a_reorg_changes_it() -> TestResult {
    let Some(canonical_control_listener) = bind_loopback().await? else {
        return Ok(());
    };
    let Some(projector_control_addr) = free_loopback_addr().await? else {
        return Ok(());
    };
    let temporary = TempDir::new()?;
    let chain = ParkFixture::build(temporary.path())?;
    let successor = chain.writer.event_fence().chain_event_sequence();
    chain
        .writer
        .prune_canonical_events_before(successor, UnixTimestampMillis::now())?;
    let control = RecordingCanonicalControl::new(chain.writer);
    let server_cancel = CancellationToken::new();
    let endpoint = spawn_canonical_control(
        canonical_control_listener,
        control.clone(),
        server_cancel.clone(),
    )?;

    let canonical_control = CanonicalWriterControlClient::connect(&endpoint, None, None).await?;
    let config = park_config(temporary.path(), &endpoint, projector_control_addr)?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let owner_control = ProjectorControlTasks::start(&config.projector_control, &cancel).await?;

    let following = run_continuous_wallet_following(
        &config,
        &readiness,
        cancel.clone(),
        chain.secondary,
        canonical_control,
        chain.wallet,
        owner_control,
    );
    tokio::pin!(following);
    let script = drive_park_and_resume(&control, &readiness, projector_control_addr, &cancel);
    tokio::pin!(script);
    tokio::select! {
        outcome = &mut following => {
            return Err(format!("wallet following ended while it should have stayed parked: {outcome:?}").into());
        }
        outcome = &mut script => outcome?,
    }
    following.await?;
    server_cancel.cancel();
    Ok(())
}

/// Drives the parked follower through the scenario, then cancels it.
async fn drive_park_and_resume(
    control: &RecordingCanonicalControl,
    readiness: &Readiness,
    projector_control_addr: SocketAddr,
    cancel: &CancellationToken,
) -> TestResult {
    let parked = wait_for_report(readiness, "the transition-limit park", |report| {
        matches!(
            report.cause,
            ReadinessCause::WalletTransitionLimitExceeded { .. }
        )
    })
    .await?;
    let ReadinessCause::WalletTransitionLimitExceeded {
        required_bytes,
        configured_bytes,
    } = parked.cause
    else {
        return Err("the park reported another cause".into());
    };
    assert!(!parked.is_ready);
    assert_eq!(configured_bytes, TRANSITION_LIMIT_BYTES);
    assert!(required_bytes > TRANSITION_LIMIT_BYTES);
    assert_eq!(parked.current_height, Some(1));
    assert_eq!(parked.target_height, Some(2));
    assert_eq!(control.calls.snapshot().acquires, 1);

    let mut owner_control = connect_projector_control(projector_control_addr).await?;
    let refused_capture = capture_state_bundle(&mut owner_control).await?;
    assert_eq!(refused_capture.code(), tonic::Code::FailedPrecondition);
    assert!(refused_capture.message().contains("parked"));

    // Captures retried far more often than the poll interval still let the
    // follower poll the writer after each refusal.
    let before_retries = control.calls.snapshot();
    for _ in 0..CAPTURE_RETRIES {
        tokio::time::sleep(CAPTURE_RETRY_INTERVAL).await;
        let refused_retry = capture_state_bundle(&mut owner_control).await?;
        assert_eq!(refused_retry.code(), tonic::Code::FailedPrecondition);
    }
    let after_retries = control.calls.snapshot();
    assert_eq!(after_retries.renews, 0);
    assert!(after_retries.writer_statuses >= before_retries.writer_statuses + CAPTURE_RETRIES - 1);
    assert_eq!(after_retries.event_pages, before_retries.event_pages);

    // The parked follower polls the unchanged writer without planning again.
    let before_idle = control.calls.snapshot();
    for _ in 0..8 {
        tokio::time::sleep(Duration::from_millis(125)).await;
        assert_eq!(readiness.report().cause, parked.cause);
    }
    let after_idle = control.calls.snapshot();
    assert_eq!(after_idle.acquires, before_idle.acquires);
    assert_eq!(after_idle.releases, 0);
    assert_eq!(after_idle.renews, 0);
    assert!(after_idle.writer_statuses > before_idle.writer_statuses);
    assert_eq!(after_idle.event_pages, before_idle.event_pages);

    // A block on top of the refused one moves the writer but leaves the same
    // transition first: the follower plans once, stays parked, and reports
    // the new target.
    control.append(empty_canonical_block(3, [0x22; 32], [0x23; 32])?)?;
    let still_parked = wait_for_report(readiness, "the park at the new target", |report| {
        report.target_height == Some(3)
    })
    .await?;
    assert_eq!(still_parked.cause, parked.cause);
    assert_eq!(still_parked.current_height, Some(1));
    let after_append = control.calls.snapshot();
    assert_eq!(after_append.event_pages, after_idle.event_pages + 1);
    assert_eq!(after_append.acquires, after_idle.acquires);
    assert_eq!(after_append.releases, 0);

    // A reorg that replaces the dense block changes the next transition, so
    // following resumes, applies it, and releases the parked lease.
    control.replace_from_height_two(vec![
        empty_canonical_block(2, [0x11; 32], [0x32; 32])?,
        empty_canonical_block(3, [0x32; 32], [0x33; 32])?,
    ])?;
    let resumed = wait_for_report(
        readiness,
        "following to catch up after the reorg",
        |report| report.is_ready && report.current_height == Some(3),
    )
    .await?;
    assert_eq!(resumed.cause, ReadinessCause::Ready);
    let after_resume = control.calls.snapshot();
    assert_eq!(after_resume.acquires, after_append.acquires);
    assert_eq!(after_resume.releases, 1);
    let following_capture = capture_state_bundle(&mut owner_control).await?;
    assert_eq!(following_capture.code(), tonic::Code::FailedPrecondition);
    assert!(!following_capture.message().contains("parked"));

    cancel.cancel();
    Ok(())
}

async fn connect_projector_control(
    projector_control_addr: SocketAddr,
) -> TestResult<ProjectorControlClient<AuthenticatedChannel>> {
    let token = BearerToken::from_str(PROJECTOR_CONTROL_TOKEN)?;
    let channel =
        connect_zinder_grpc(&format!("http://{projector_control_addr}"), Some(&token)).await?;
    Ok(ProjectorControlClient::new(channel))
}

async fn capture_state_bundle(
    owner_control: &mut ProjectorControlClient<AuthenticatedChannel>,
) -> TestResult<Status> {
    match owner_control
        .create_state_bundle_capture(CreateStateBundleCaptureRequest {
            candidate_id: "parked-capture".to_owned(),
            reuse_completed: false,
        })
        .await
    {
        Ok(_) => Err("a parked projector captured a state bundle".into()),
        Err(status) => Ok(status),
    }
}

async fn wait_for_report(
    readiness: &Readiness,
    description: &str,
    accept: impl Fn(&ReadinessReport) -> bool,
) -> TestResult<ReadinessReport> {
    let deadline = tokio::time::Instant::now() + WAIT_TIMEOUT;
    loop {
        let report = readiness.report();
        if accept(&report) {
            return Ok(report);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for {description}; readiness is {:?}",
                report.cause
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A wallet built at block one behind a writer that appended one dense block.
struct ParkFixture {
    writer: RocksDbCanonicalStore,
    secondary: RocksDbCanonicalSecondary,
    wallet: zinder_wallet_rocksdb::RocksDbWalletFollowingStore,
}

impl ParkFixture {
    fn build(root: &Path) -> TestResult<Self> {
        let canonical_path = root.join("canonical");
        let reorg_policy = CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?;
        let (writer, block_one_id) = baseline_writer(&canonical_path, reorg_policy)?;
        let wallet_path = root.join("wallet");
        drop(build_wallet_from_canonical(
            &writer,
            &wallet_path,
            RocksDbWalletBuildOptions {
                supported_reorg_depth: REORG_WINDOW_BLOCKS,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
        )?);
        let wallet = RocksDbWalletStore::open_ready_for_following(
            &wallet_path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let fence = writer.event_fence();
        let (writer, _) = writer.commit_live_append(
            CanonicalLiveAppend::new(
                fence,
                dense_canonical_block(2, [0x11; 32], [0x22; 32])?,
                Vec::new(),
                block_one_id,
                UnixTimestampMillis::new(2),
            ),
            &zinder_testkit::sample_regtest_upgrade_activations(),
        )?;
        let secondary = RocksDbCanonicalSecondary::open_ready(
            &canonical_path,
            root.join("canonical-secondary"),
            &zinder_testkit::sample_regtest_upgrade_activations(),
            zinder_store::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
            reorg_policy,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        Ok(Self {
            writer,
            secondary,
            wallet,
        })
    }
}

/// An otherwise empty block whose coinbase pays [`DENSE_BLOCK_OUTPUTS`]
/// distinct transparent addresses.
fn dense_canonical_block(
    height: u32,
    parent_hash: [u8; 32],
    block_hash: [u8; 32],
) -> Result<CanonicalBuildBlock, Box<dyn std::error::Error>> {
    let mut block = empty_canonical_block(height, parent_hash, block_hash)?;
    let outputs: Vec<TransparentOutputFact> = (0..DENSE_BLOCK_OUTPUTS)
        .map(|output_index| {
            TransparentOutputFact::script(output_index, 1_000, output_index.to_le_bytes())
        })
        .collect();
    if let Some(coinbase) = block.facts.transactions.first_mut() {
        coinbase.public_facts.version = TransactionVersion::V4;
        coinbase.public_facts.unsupported_sections = Vec::new();
        coinbase.public_facts.counts =
            zinder_testkit::with_fixture_transparent_sizes(TransactionComponentCounts {
                transparent_input_count: 1,
                transparent_output_count: DENSE_BLOCK_OUTPUTS,
                ..TransactionComponentCounts::EMPTY
            });
        coinbase.transparent_inputs = vec![TransparentInputFact::new(
            0,
            TransparentOutPoint::COINBASE_SENTINEL,
        )];
        coinbase.transparent_outputs = outputs;
    }
    block.replay_envelope = encode_canonical_block_replay(
        &block.facts,
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    )?;
    Ok(block)
}

pub(in crate::runtime) fn park_config(
    root: &Path,
    canonical_control_endpoint: &str,
    projector_control_addr: SocketAddr,
) -> TestResult<ProjectorConfig> {
    Ok(ProjectorConfig {
        storage_engine: zinder_runtime::StorageEngine::Rocksdb,
        postgres: None,
        profile: None,
        network: Network::ZcashRegtest,
        storage_data_dir: None,
        canonical_path: root.join("canonical"),
        canonical_secondary_path: root.join("canonical-secondary"),
        storage_full_blocks: None,
        expected_canonical_raw_blob_retention: RawBlobRetention::None,
        wallet_path: root.join("wallet"),
        canonical_rocksdb_budget: RocksDbResourceBudget::for_local_tests(),
        wallet_rocksdb_budget: RocksDbResourceBudget::for_local_tests(),
        reorg_window_blocks: REORG_WINDOW_BLOCKS,
        fence_convergence_timeout: Duration::from_secs(5),
        build: ProjectorBuildConfig {
            max_outpoint_sort_memory_bytes: 16 * 1024 * 1024,
            max_secondary_sort_memory_bytes_per_sorter: 16 * 1024 * 1024,
            max_temporary_file_bytes_per_sorter: 256 * 1024 * 1024,
            sst_target_logical_bytes: 1024 * 1024,
            max_accounted_reorg_undo_bytes: 16 * 1024 * 1024,
            accumulator_hashing_workers: std::num::NonZeroU32::new(2)
                .ok_or("the test hashing worker count must be nonzero")?,
        },
        follow: ProjectorFollowConfig {
            max_transition_logical_bytes: NonZeroU64::new(TRANSITION_LIMIT_BYTES)
                .ok_or("the test transition limit must be nonzero")?,
            parked_retention_lease_duration: DEFAULT_PARKED_RETENTION_LEASE_DURATION,
        },
        ingest_control_addr: canonical_control_endpoint.to_owned(),
        ingest_control_bearer_token_path: None,
        ingest_control_bearer_token: None,
        projector_control: ResolvedProjectorControl {
            listen_addr: Some(projector_control_addr),
            bearer_token_path: Some(PathBuf::from("projector-control.token")),
            bearer_token: Some(BearerToken::from_str(PROJECTOR_CONTROL_TOKEN)?),
            checkpoint_staging_root: root.join("checkpoint-staging"),
        },
        ops_listen_addr: None,
        observability: zinder_runtime::ObservabilityConfig::default(),
        allow_public_bind: false,
    })
}

#[test]
fn the_projector_adopts_the_schedule_from_canonical_ready_publication() -> TestResult {
    let root = TempDir::new()?;
    let reorg_policy = CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?;
    let (_writer, _) = baseline_writer(&root.path().join("canonical"), reorg_policy)?;
    let config = park_config(root.path(), "http://127.0.0.1:1", "127.0.0.1:1".parse()?)?;
    let cancel = CancellationToken::new();
    let secondary = super::super::open_canonical_secondary(&config, reorg_policy, &cancel)?
        .ok_or("the open must not report cancellation")?;
    assert_eq!(
        secondary.network_upgrade_activations(),
        Some(&zinder_testkit::sample_regtest_upgrade_activations())
    );
    Ok(())
}

/// A fresh build that spills every sorter logs each sorter's peak
/// temporary-run bytes, and their sum, once on its completion event.
#[tokio::test]
async fn construction_logs_each_sorters_peak_temporary_file_bytes() -> TestResult {
    const SPILLING_SORT_MEMORY_BYTES: u64 = 4 * 1024;
    let root = TempDir::new()?;
    let reorg_policy = CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?;
    let (writer, _) = baseline_writer(&root.path().join("canonical"), reorg_policy)?;
    let dense_block = dense_canonical_block(2, [0x11; 32], [0x22; 32])?;
    let dense_block_id = BlockId::new(
        dense_block.facts.block_header.height,
        dense_block.facts.block_header.block_hash,
    );
    let fence = writer.event_fence();
    let (_writer, _) = writer.commit_live_append(
        CanonicalLiveAppend::new(
            fence,
            dense_block,
            Vec::new(),
            dense_block_id,
            UnixTimestampMillis::new(2),
        ),
        &zinder_testkit::sample_regtest_upgrade_activations(),
    )?;
    let mut config = park_config(root.path(), "http://127.0.0.1:1", "127.0.0.1:1".parse()?)?;
    config.build.max_outpoint_sort_memory_bytes = SPILLING_SORT_MEMORY_BYTES;
    config.build.max_secondary_sort_memory_bytes_per_sorter = SPILLING_SORT_MEMORY_BYTES;
    let cancel = CancellationToken::new();
    let secondary = super::super::open_canonical_secondary(&config, reorg_policy, &cancel)?
        .ok_or("the open must not report cancellation")?;

    let capture = zinder_testkit::LogCapture::install_for_target("zinder::projector");
    super::super::construct_wallet(&config, secondary, &cancel)
        .await?
        .ok_or("the build must not report cancellation")?;
    let completions: Vec<_> = capture
        .events()
        .into_iter()
        .filter(|event| event.field("event") == Some("wallet_projection_construction_complete"))
        .collect();
    let [completion] = completions.as_slice() else {
        return Err(format!("expected one completion event, got {completions:?}").into());
    };
    let logged_bytes = |field: &str| -> TestResult<u64> {
        Ok(completion
            .field(field)
            .ok_or_else(|| format!("completion event lacks {field}: {completion:?}"))?
            .parse()?)
    };
    let mut sorter_total = 0_u64;
    for field in [
        "outpoint_sort_peak_temporary_file_bytes",
        "address_index_sort_peak_temporary_file_bytes",
        "address_transaction_sort_peak_temporary_file_bytes",
    ] {
        let peak = logged_bytes(field)?;
        assert!(peak > 0, "{field} must count the runs the sorter spilled");
        sorter_total = sorter_total.checked_add(peak).ok_or("peak sum overflow")?;
    }
    assert_eq!(logged_bytes("peak_temporary_file_bytes")?, sorter_total);
    Ok(())
}

async fn bind_loopback() -> Result<Option<tokio::net::TcpListener>, std::io::Error> {
    match tokio::net::TcpListener::bind("127.0.0.1:0").await {
        Ok(listener) => Ok(Some(listener)),
        // Some sandboxed host runners deny every socket operation. The
        // unrestricted Linux CI profile exercises this boundary.
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => Ok(None),
        Err(error) => Err(error),
    }
}

/// Reserves and releases a loopback port for the projector's own listener.
async fn free_loopback_addr() -> Result<Option<SocketAddr>, std::io::Error> {
    let Some(listener) = bind_loopback().await? else {
        return Ok(None);
    };
    listener.local_addr().map(Some)
}

fn spawn_canonical_control(
    listener: tokio::net::TcpListener,
    control: RecordingCanonicalControl,
    cancel: CancellationToken,
) -> Result<String, std::io::Error> {
    let endpoint = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(CanonicalControlServer::new(control))
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                cancel.cancelled_owned(),
            )
            .await
    });
    Ok(endpoint)
}

/// Counts of the canonical-control calls the projector made.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct CallCounts {
    acquires: u32,
    renews: u32,
    releases: u32,
    event_pages: u32,
    writer_statuses: u32,
}

#[derive(Default)]
struct RecordedCalls {
    acquires: AtomicU32,
    renews: AtomicU32,
    releases: AtomicU32,
    event_pages: AtomicU32,
    writer_statuses: AtomicU32,
}

impl RecordedCalls {
    fn snapshot(&self) -> CallCounts {
        CallCounts {
            acquires: self.acquires.load(Ordering::SeqCst),
            renews: self.renews.load(Ordering::SeqCst),
            releases: self.releases.load(Ordering::SeqCst),
            event_pages: self.event_pages.load(Ordering::SeqCst),
            writer_statuses: self.writer_statuses.load(Ordering::SeqCst),
        }
    }
}

/// Serves canonical control from one writer store, as ingest does, and
/// records the calls the projector makes.
#[derive(Clone)]
struct RecordingCanonicalControl {
    writer: Arc<Mutex<Option<RocksDbCanonicalStore>>>,
    calls: Arc<RecordedCalls>,
    stalled_recovery_rpc: Option<(StalledRecoveryRpc, Arc<Notify>)>,
    fault: Arc<Mutex<Option<ControlFault>>>,
}

/// How the fixture writer misbehaves while a test sets it.
#[derive(Clone, Copy, Debug)]
enum ControlFault {
    /// Writer status never answers.
    StatusUnanswered,
    /// The writer commits block three while it answers the next writer status,
    /// then never answers another.
    SilentAfterCommit,
    /// Writer status is refused because the command queue is full.
    StatusBusy,
    /// Event pages are bounded by this fence, whatever the writer committed.
    PageBoundedAt(CanonicalEventFence),
    /// Every event page takes this long.
    SlowPages(Duration),
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum StalledRecoveryRpc {
    EventPage,
}

impl RecordingCanonicalControl {
    fn new(writer: RocksDbCanonicalStore) -> Self {
        Self {
            writer: Arc::new(Mutex::new(Some(writer))),
            calls: Arc::new(RecordedCalls::default()),
            stalled_recovery_rpc: None,
            fault: Arc::default(),
        }
    }

    async fn stall_recovery_rpc(&self, rpc: StalledRecoveryRpc) {
        if let Some((stalled, started)) = &self.stalled_recovery_rpc
            && *stalled == rpc
        {
            started.notify_one();
            std::future::pending::<()>().await;
        }
    }

    fn append(&self, block: CanonicalBuildBlock) -> TestResult {
        self.append_created_at(block, UnixTimestampMillis::new(10))
    }

    fn append_created_at(
        &self,
        block: CanonicalBuildBlock,
        created_at: UnixTimestampMillis,
    ) -> TestResult {
        self.commit(|writer, fence| {
            let settled_tip = settled_block_one();
            Ok(writer
                .commit_live_append(
                    CanonicalLiveAppend::new(fence, block, Vec::new(), settled_tip, created_at),
                    &zinder_testkit::sample_regtest_upgrade_activations(),
                )?
                .0)
        })
    }

    fn replace_from_height_two(&self, blocks: Vec<CanonicalBuildBlock>) -> TestResult {
        self.replace_from_height_two_created_at(blocks, UnixTimestampMillis::new(20))
    }

    fn replace_from_height_two_created_at(
        &self,
        blocks: Vec<CanonicalBuildBlock>,
        created_at: UnixTimestampMillis,
    ) -> TestResult {
        self.commit(|writer, fence| {
            let replacement = blocks
                .into_iter()
                .map(|block| CanonicalReplacementBlock::new(block, Vec::new()))
                .collect();
            Ok(writer
                .commit_live_replacement(
                    CanonicalLiveReplacement::new(fence, replacement, created_at),
                    &zinder_testkit::sample_regtest_upgrade_activations(),
                )?
                .0)
        })
    }

    fn commit(
        &self,
        commit: impl FnOnce(
            RocksDbCanonicalStore,
            CanonicalEventFence,
        ) -> TestResult<RocksDbCanonicalStore>,
    ) -> TestResult {
        let mut writer = self.writer.lock();
        let current = writer.take().ok_or("the fixture writer is missing")?;
        let fence = current.event_fence();
        *writer = Some(commit(current, fence)?);
        drop(writer);
        Ok(())
    }

    fn with_writer<T>(
        &self,
        read: impl FnOnce(&RocksDbCanonicalStore) -> Result<T, CanonicalStoreError>,
    ) -> Result<T, Status> {
        let writer = self.writer.lock();
        let outcome = writer
            .as_ref()
            .ok_or_else(|| Status::unavailable("the fixture writer is committing"))
            .and_then(|writer| read(writer).map_err(|error| canonical_store_status(&error)));
        drop(writer);
        outcome
    }

    fn prune_all_before_tip(&self) -> TestResult<u64> {
        self.with_writer(|writer| {
            let latest = writer.event_fence().chain_event_sequence();
            writer.prune_canonical_events_before(latest, UnixTimestampMillis::now())?;
            writer.canonical_event_retention_floor()
        })
        .map_err(Into::into)
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "test fixture maps only lease and cursor validation errors"
)]
fn canonical_store_status(error: &CanonicalStoreError) -> Status {
    match error {
        CanonicalStoreError::CanonicalEventCursorExpired { .. } => {
            Status::failed_precondition("canonical event cursor has expired")
        }
        CanonicalStoreError::ProjectionBuildLeaseInvalid {
            reason: "lease identity is not held",
        } => Status::failed_precondition("projection build lease is not held"),
        CanonicalStoreError::ProjectionBuildLeaseExpired => {
            Status::failed_precondition("projection build lease has expired")
        }
        CanonicalStoreError::CanonicalEventCursorMalformed { .. }
        | CanonicalStoreError::CanonicalEventCursorUnknownVersion { .. }
        | CanonicalStoreError::ProjectionBuildLeaseInvalid { .. } => {
            Status::invalid_argument("canonical control request is invalid")
        }
        _ => Status::internal(error.to_string()),
    }
}

fn proto_to_projection_lease(
    lease: Option<CanonicalProjectionBuildLease>,
) -> Result<ProjectionBuildLease, Status> {
    let lease = lease.ok_or_else(|| Status::invalid_argument("lease is required"))?;
    let lease_id = <[u8; 16]>::try_from(lease.lease_id)
        .map(ProjectionBuildLeaseId::from_bytes)
        .map_err(|_| Status::invalid_argument("lease_id must be 16 bytes"))?;
    let cursor = CanonicalEventCursor::from_persisted(&lease.anchor_event_cursor)
        .map_err(|error| canonical_store_status(&error))?;
    Ok(ProjectionBuildLease::new(
        lease_id,
        ProjectionBuildAnchor::new(
            zinder_core::ChainEpochId::new(lease.anchor_chain_epoch_id),
            cursor,
        ),
        UnixTimestampMillis::new(lease.expires_at_unix_millis),
    )
    .with_generation(lease.generation))
}

fn projection_lease_to_proto(lease: ProjectionBuildLease) -> CanonicalProjectionBuildLease {
    CanonicalProjectionBuildLease {
        lease_id: lease.id().as_bytes().to_vec(),
        anchor_chain_epoch_id: lease.anchor().chain_epoch_id().value(),
        anchor_event_cursor: lease.anchor().event_cursor().as_bytes().to_vec(),
        expires_at_unix_millis: lease.expires_at().value(),
        generation: lease.generation(),
    }
}

fn settled_block_one() -> BlockId {
    BlockId::new(
        zinder_core::BlockHeight::new(1),
        BlockHash::from_bytes([0x11; 32]),
    )
}

#[tonic::async_trait]
impl CanonicalControl for RecordingCanonicalControl {
    async fn writer_status(
        &self,
        _request: Request<CanonicalWriterStatusRequest>,
    ) -> Result<Response<CanonicalWriterStatusResponse>, Status> {
        self.calls.writer_statuses.fetch_add(1, Ordering::SeqCst);
        let fault = *self.fault.lock();
        match fault {
            Some(ControlFault::StatusUnanswered) => std::future::pending::<()>().await,
            Some(ControlFault::StatusBusy) => {
                return Err(Status::resource_exhausted(
                    "canonical writer command queue is full",
                ));
            }
            Some(ControlFault::SilentAfterCommit) => {
                *self.fault.lock() = Some(ControlFault::StatusUnanswered);
                empty_canonical_block(3, [0x22; 32], [0x43; 32])
                    .and_then(|block| self.append(block))
                    .map_err(|error| Status::internal(error.to_string()))?;
            }
            Some(ControlFault::PageBoundedAt(_) | ControlFault::SlowPages(_)) | None => {}
        }
        self.with_writer(|writer| {
            Ok(CanonicalWriterStatusResponse {
                network_name: zinder_core::wire::encode_zinder_native_chain_name(
                    Network::ZcashRegtest,
                )
                .to_owned(),
                fence: Some(expected_writer_fence(writer.event_fence())),
                oldest_retained_event_sequence: writer.canonical_event_retention_floor()?,
                network_upgrade_schedule: writer.network_upgrade_schedule().map(|schedule| {
                    zinder_proto::wire::encode_canonical_network_upgrade_schedule(
                        schedule.activations(),
                        schedule.revision(),
                    )
                }),
                reorg_window_exceeded: None,
                tip_unconfirmed: false,
                canonical_store_damaged: None,
                upgrade_not_decodable: None,
                upstream_tip_regressed: None,
            })
        })
        .map(Response::new)
    }

    async fn event_page(
        &self,
        request: Request<CanonicalEventPageRequest>,
    ) -> Result<Response<CanonicalEventPageResponse>, Status> {
        self.calls.event_pages.fetch_add(1, Ordering::SeqCst);
        self.stall_recovery_rpc(StalledRecoveryRpc::EventPage).await;
        let fault = *self.fault.lock();
        if let Some(ControlFault::SlowPages(delay)) = fault {
            tokio::time::sleep(delay).await;
        }
        let request = request.into_inner();
        let max_events = NonZeroU32::new(request.max_events)
            .ok_or_else(|| Status::invalid_argument("the page limit must be nonzero"))?;
        self.with_writer(|writer| {
            let writer_fence = if let Some(ControlFault::PageBoundedAt(fence)) = fault {
                fence
            } else {
                writer.event_fence()
            };
            Ok(CanonicalEventPageResponse {
                events: writer
                    .canonical_event_history(CanonicalEventHistoryRequest::new(
                        Some(request.from_cursor.as_slice()),
                        max_events,
                    ))?
                    .into_iter()
                    .map(writer_retained_event)
                    .collect(),
                writer_fence: Some(expected_writer_fence(writer_fence)),
                oldest_retained_event_sequence: writer.canonical_event_retention_floor()?,
            })
        })
        .map(Response::new)
    }

    async fn create_owner_checkpoint(
        &self,
        _request: Request<CreateCanonicalOwnerCheckpointRequest>,
    ) -> Result<Response<CreateCanonicalOwnerCheckpointResponse>, Status> {
        Err(Status::unimplemented("the fixture does not checkpoint"))
    }

    async fn readmit_owner_checkpoint(
        &self,
        _request: Request<ReadmitCanonicalOwnerCheckpointRequest>,
    ) -> Result<Response<CreateCanonicalOwnerCheckpointResponse>, Status> {
        Err(Status::unimplemented("the fixture does not checkpoint"))
    }

    async fn acquire_projection_build_lease(
        &self,
        request: Request<AcquireCanonicalProjectionBuildLeaseRequest>,
    ) -> Result<Response<CanonicalProjectionBuildLeaseResponse>, Status> {
        self.calls.acquires.fetch_add(1, Ordering::SeqCst);
        let requested = proto_to_projection_lease(request.into_inner().lease)?;
        let acquired = self.with_writer(|writer| {
            writer.acquire_projection_build_lease(requested, UnixTimestampMillis::now())
        })?;
        Ok(Response::new(CanonicalProjectionBuildLeaseResponse {
            lease: Some(projection_lease_to_proto(acquired)),
        }))
    }

    async fn renew_projection_build_lease(
        &self,
        request: Request<RenewCanonicalProjectionBuildLeaseRequest>,
    ) -> Result<Response<CanonicalProjectionBuildLeaseResponse>, Status> {
        self.calls.renews.fetch_add(1, Ordering::SeqCst);
        let requested = proto_to_projection_lease(request.into_inner().lease)?;
        let renewed = self.with_writer(|writer| {
            writer.renew_projection_build_lease(requested, UnixTimestampMillis::now())
        })?;
        Ok(Response::new(CanonicalProjectionBuildLeaseResponse {
            lease: Some(projection_lease_to_proto(renewed)),
        }))
    }

    async fn release_projection_build_lease(
        &self,
        request: Request<ReleaseCanonicalProjectionBuildLeaseRequest>,
    ) -> Result<Response<ReleaseCanonicalProjectionBuildLeaseResponse>, Status> {
        self.calls.releases.fetch_add(1, Ordering::SeqCst);
        let requested = proto_to_projection_lease(request.into_inner().lease)?;
        self.with_writer(|writer| writer.release_projection_build_lease(requested))?;
        Ok(Response::new(
            ReleaseCanonicalProjectionBuildLeaseResponse {},
        ))
    }
}

/// Applying a commit the writer made after following started records the
/// commit's delay as the `projector_applied` chain-tip visibility stage. The
/// fixture's earlier commit, applied first, records none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn applying_a_new_commit_records_its_visibility_delay() -> TestResult {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let rendered_metrics = recorder.handle();
    let _recorder_guard = metrics::set_default_local_recorder(&recorder);
    let projector_applied = || {
        rendered_metrics.render().lines().find_map(|line| {
            line.strip_prefix(
                "zinder_chain_tip_visibility_delay_seconds_count{stage=\"projector_applied\"} ",
            )
            .map(str::to_owned)
        })
    };
    let Some(canonical_control_listener) = bind_loopback().await? else {
        return Ok(());
    };
    let temporary = TempDir::new()?;
    let chain = ParkFixture::build(temporary.path())?;
    let control = RecordingCanonicalControl::new(chain.writer);
    let server_cancel = CancellationToken::new();
    let endpoint = spawn_canonical_control(
        canonical_control_listener,
        control.clone(),
        server_cancel.clone(),
    )?;
    let mut config = park_config(temporary.path(), &endpoint, "127.0.0.1:0".parse()?)?;
    config.projector_control.listen_addr = None;
    config.follow.max_transition_logical_bytes =
        NonZeroU64::new(16 * 1024 * 1024).ok_or("raised limit must be nonzero")?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let canonical_control =
        CanonicalWriterControlClient::connect(&config.ingest_control_addr, None, None).await?;
    let owner_control = ProjectorControlTasks::start(&config.projector_control, &cancel).await?;
    let following = run_continuous_wallet_following(
        &config,
        &readiness,
        cancel.clone(),
        chain.secondary,
        canonical_control,
        chain.wallet,
        owner_control,
    );
    tokio::pin!(following);
    let script = async {
        wait_for_report(&readiness, "following ready at height 2", |report| {
            report.is_ready && report.current_height == Some(2)
        })
        .await?;
        assert_eq!(projector_applied(), None);
        control.append_created_at(
            empty_canonical_block(3, [0x22; 32], [0x23; 32])?,
            UnixTimestampMillis::now(),
        )?;
        wait_for_report(&readiness, "following ready at height 3", |report| {
            report.is_ready && report.current_height == Some(3)
        })
        .await?;
        assert_eq!(projector_applied(), Some("1".to_owned()));
        cancel.cancel();
        TestResult::Ok(())
    };
    tokio::pin!(script);
    tokio::select! {
        outcome = &mut following => {
            return Err(format!("wallet following ended before applying the commit: {outcome:?}").into());
        }
        outcome = &mut script => outcome?,
    }
    following.await?;
    server_cancel.cancel();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parked_follower_preserves_retention_across_writer_pruning_and_resumes_after_limit_increase()
-> TestResult {
    let Some(canonical_control_listener) = bind_loopback().await? else {
        return Ok(());
    };
    let temporary = TempDir::new()?;
    let chain = ParkFixture::build(temporary.path())?;
    let control = RecordingCanonicalControl::new(chain.writer);
    let server_cancel = CancellationToken::new();
    let endpoint = spawn_canonical_control(
        canonical_control_listener,
        control.clone(),
        server_cancel.clone(),
    )?;

    let mut config = park_config(temporary.path(), &endpoint, "127.0.0.1:0".parse()?)?;
    config.projector_control.listen_addr = None;
    config.follow.parked_retention_lease_duration = Duration::from_millis(400);

    Box::pin(run_parked_phase(
        &config,
        &control,
        chain.secondary,
        chain.wallet,
    ))
    .await?;
    assert_eq!(control.calls.snapshot().releases, 0);
    assert_eq!(control.prune_all_before_tip()?, 2);

    Box::pin(resume_after_limit_increase(config, &control)).await?;
    server_cancel.cancel();
    Ok(())
}

struct SideBySideFollower {
    config: ProjectorConfig,
    secondary: RocksDbCanonicalSecondary,
    wallet: zinder_wallet_rocksdb::RocksDbWalletFollowingStore,
}

fn build_side_by_side_wallet(
    root: &Path,
    writer: &RocksDbCanonicalStore,
    suffix: &str,
) -> TestResult<(PathBuf, zinder_wallet_rocksdb::RocksDbWalletFollowingStore)> {
    let wallet_path = root.join(format!("wallet-{suffix}"));
    let options = RocksDbWalletBuildOptions {
        supported_reorg_depth: REORG_WINDOW_BLOCKS,
        ..RocksDbWalletBuildOptions::for_local_tests()
    };
    drop(build_wallet_from_canonical(writer, &wallet_path, options)?);
    let wallet = RocksDbWalletStore::open_ready_for_following(
        &wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    Ok((wallet_path, wallet))
}

fn open_side_by_side_follower(
    root: &Path,
    endpoint: &str,
    suffix: &str,
    wallet: zinder_wallet_rocksdb::RocksDbWalletFollowingStore,
    max_transition_logical_bytes: u64,
) -> TestResult<SideBySideFollower> {
    let reorg_policy = CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?;
    let secondary_path = root.join(format!("canonical-secondary-{suffix}"));
    let secondary = RocksDbCanonicalSecondary::open_ready(
        root.join("canonical"),
        &secondary_path,
        &zinder_testkit::sample_regtest_upgrade_activations(),
        zinder_store::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
        reorg_policy,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let mut config = park_config(root, endpoint, "127.0.0.1:0".parse()?)?;
    config.projector_control.listen_addr = None;
    config.wallet_path = root.join(format!("wallet-{suffix}"));
    config.canonical_secondary_path = secondary_path;
    config.follow.max_transition_logical_bytes =
        NonZeroU64::new(max_transition_logical_bytes).ok_or("limit must be nonzero")?;
    Ok(SideBySideFollower {
        config,
        secondary,
        wallet,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn side_by_side_follower_advance_preserves_another_parked_wallets_retention_lease()
-> TestResult {
    let Some(canonical_control_listener) = bind_loopback().await? else {
        return Ok(());
    };
    let temporary = TempDir::new()?;
    let canonical_path = temporary.path().join("canonical");
    let reorg_policy = CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?;
    let (writer, block_one_id) = baseline_writer(&canonical_path, reorg_policy)?;
    let (_, wallet_a) = build_side_by_side_wallet(temporary.path(), &writer, "a")?;
    let (_, wallet_b) = build_side_by_side_wallet(temporary.path(), &writer, "b")?;
    let fence = writer.event_fence();
    let (writer, _) = writer.commit_live_append(
        CanonicalLiveAppend::new(
            fence,
            dense_canonical_block(2, [0x11; 32], [0x22; 32])?,
            Vec::new(),
            block_one_id,
            UnixTimestampMillis::new(2),
        ),
        &zinder_testkit::sample_regtest_upgrade_activations(),
    )?;

    let control = RecordingCanonicalControl::new(writer);
    let server_cancel = CancellationToken::new();
    let endpoint = spawn_canonical_control(
        canonical_control_listener,
        control.clone(),
        server_cancel.clone(),
    )?;

    let follower_a = open_side_by_side_follower(
        temporary.path(),
        &endpoint,
        "a",
        wallet_a,
        TRANSITION_LIMIT_BYTES,
    )?;
    let follower_b =
        open_side_by_side_follower(temporary.path(), &endpoint, "b", wallet_b, 16 * 1024 * 1024)?;
    let config_a = follower_a.config.clone();

    {
        let readiness_a = Readiness::default();
        let cancel_a = CancellationToken::new();
        let canonical_control_a =
            CanonicalWriterControlClient::connect(&config_a.ingest_control_addr, None, None)
                .await?;
        let owner_control_a =
            ProjectorControlTasks::start(&config_a.projector_control, &cancel_a).await?;
        let following_a = run_continuous_wallet_following(
            &config_a,
            &readiness_a,
            cancel_a.clone(),
            follower_a.secondary,
            canonical_control_a,
            follower_a.wallet,
            owner_control_a,
        );
        tokio::pin!(following_a);
        let drive_both =
            drive_side_by_side_park_and_advance(&control, &readiness_a, &cancel_a, follower_b);
        tokio::pin!(drive_both);
        tokio::select! {
            outcome = &mut following_a => {
                return Err(format!("parked follower A exited unexpectedly: {outcome:?}").into());
            }
            outcome = &mut drive_both => outcome?,
        }
        following_a.await?;
    }
    assert_eq!(control.prune_all_before_tip()?, 2);

    Box::pin(resume_after_limit_increase(config_a, &control)).await?;
    server_cancel.cancel();
    Ok(())
}

async fn drive_side_by_side_park_and_advance(
    control: &RecordingCanonicalControl,
    readiness_a: &Readiness,
    cancel_a: &CancellationToken,
    follower_b: SideBySideFollower,
) -> TestResult {
    let parked = wait_for_report(readiness_a, "follower A initial park", |report| {
        matches!(
            report.cause,
            ReadinessCause::WalletTransitionLimitExceeded { .. }
        )
    })
    .await?;
    assert_eq!(parked.current_height, Some(1));
    assert_eq!(control.calls.snapshot().acquires, 1);

    control.append(empty_canonical_block(3, [0x22; 32], [0x23; 32])?)?;
    control.append(empty_canonical_block(4, [0x23; 32], [0x24; 32])?)?;
    wait_for_report(readiness_a, "follower A target height 4", |report| {
        report.target_height == Some(4)
    })
    .await?;

    let readiness_b = Readiness::default();
    let cancel_b = CancellationToken::new();
    let canonical_control_b =
        CanonicalWriterControlClient::connect(&follower_b.config.ingest_control_addr, None, None)
            .await?;
    let owner_control_b =
        ProjectorControlTasks::start(&follower_b.config.projector_control, &cancel_b).await?;
    let following_b = run_continuous_wallet_following(
        &follower_b.config,
        &readiness_b,
        cancel_b.clone(),
        follower_b.secondary,
        canonical_control_b,
        follower_b.wallet,
        owner_control_b,
    );
    tokio::pin!(following_b);
    let wait_b_ready = wait_for_report(&readiness_b, "follower B catches up to 4", |report| {
        report.is_ready && report.current_height == Some(4)
    });
    tokio::pin!(wait_b_ready);
    tokio::select! {
        outcome = &mut following_b => {
            return Err(format!("follower B exited unexpectedly: {outcome:?}").into());
        }
        outcome = &mut wait_b_ready => { outcome?; }
    }
    cancel_b.cancel();
    following_b.await?;
    // Follower B's advance (and startup cleanup attempt) used B's lease identity
    // and therefore left follower A's parked retention anchor intact at sequence 2.
    assert_eq!(control.prune_all_before_tip()?, 2);
    cancel_a.cancel();
    Ok(())
}

async fn run_parked_phase(
    config: &ProjectorConfig,
    control: &RecordingCanonicalControl,
    secondary: RocksDbCanonicalSecondary,
    wallet: zinder_wallet_rocksdb::RocksDbWalletFollowingStore,
) -> TestResult {
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let canonical_control =
        CanonicalWriterControlClient::connect(&config.ingest_control_addr, None, None).await?;
    let owner_control = ProjectorControlTasks::start(&config.projector_control, &cancel).await?;
    let following = run_continuous_wallet_following(
        config,
        &readiness,
        cancel.clone(),
        secondary,
        canonical_control,
        wallet,
        owner_control,
    );
    tokio::pin!(following);
    let drive = drive_parked_pruning_and_renewal(control, &readiness, &cancel);
    tokio::pin!(drive);
    tokio::select! {
        outcome = &mut following => {
            return Err(format!("parked follower exited unexpectedly: {outcome:?}").into());
        }
        outcome = &mut drive => outcome?,
    }
    following.await?;
    Ok(())
}

async fn drive_parked_pruning_and_renewal(
    control: &RecordingCanonicalControl,
    readiness: &Readiness,
    cancel: &CancellationToken,
) -> TestResult {
    let parked = wait_for_report(readiness, "initial park on dense block", |report| {
        matches!(
            report.cause,
            ReadinessCause::WalletTransitionLimitExceeded { .. }
        )
    })
    .await?;
    assert_eq!(parked.current_height, Some(1));
    assert_eq!(control.calls.snapshot().acquires, 1);

    control.append(empty_canonical_block(3, [0x22; 32], [0x23; 32])?)?;
    control.append(empty_canonical_block(4, [0x23; 32], [0x24; 32])?)?;
    let still_parked = wait_for_report(readiness, "park target height 4", |report| {
        report.target_height == Some(4)
    })
    .await?;
    assert!(matches!(
        still_parked.cause,
        ReadinessCause::WalletTransitionLimitExceeded { .. }
    ));
    assert_eq!(control.prune_all_before_tip()?, 2);

    let deadline = tokio::time::Instant::now() + WAIT_TIMEOUT;
    loop {
        if control.calls.snapshot().renews >= 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for parked retention lease renewal"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(matches!(
        readiness.report().cause,
        ReadinessCause::WalletTransitionLimitExceeded { .. }
    ));
    cancel.cancel();
    Ok(())
}

async fn resume_after_limit_increase(
    mut config: ProjectorConfig,
    control: &RecordingCanonicalControl,
) -> TestResult {
    config.follow.max_transition_logical_bytes =
        NonZeroU64::new(16 * 1024 * 1024).ok_or("raised limit must be nonzero")?;
    let reorg_policy = CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?;
    let secondary = RocksDbCanonicalSecondary::open_ready(
        &config.canonical_path,
        &config.canonical_secondary_path,
        &zinder_testkit::sample_regtest_upgrade_activations(),
        zinder_store::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
        reorg_policy,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let wallet = RocksDbWalletStore::open_ready_for_following(
        &config.wallet_path,
        Network::ZcashRegtest,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let canonical_control =
        CanonicalWriterControlClient::connect(&config.ingest_control_addr, None, None).await?;
    let owner_control = ProjectorControlTasks::start(&config.projector_control, &cancel).await?;
    let following = run_continuous_wallet_following(
        &config,
        &readiness,
        cancel.clone(),
        secondary,
        canonical_control,
        wallet,
        owner_control,
    );
    tokio::pin!(following);
    let wait_ready = wait_for_report(&readiness, "resumed catch up to height 4", |report| {
        report.is_ready && report.current_height == Some(4)
    });
    tokio::pin!(wait_ready);
    tokio::select! {
        outcome = &mut following => {
            return Err(format!("resumed follower exited before catching up: {outcome:?}").into());
        }
        outcome = &mut wait_ready => { outcome?; }
    }
    cancel.cancel();
    following.await?;
    assert!(control.calls.snapshot().releases >= 1);
    assert_eq!(control.prune_all_before_tip()?, 4);
    Ok(())
}
