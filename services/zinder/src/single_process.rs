//! Single-process single-host `RocksDB` runtime for `zinder serve`
//! (`light-wallet` and `wallet` presets).
//!
//! Owns one canonical primary `RocksDB` instance, one optional wallet primary
//! `RocksDB` instance, one unified [`zinder_store::SharedBlockCache`] for `wallet`, one
//! shared [`BoundedIoExecutor`], one shared `ReadSnapshotTracker`, and one
//! [`SupervisedRuntime`]. Opens zero secondary `RocksDB` instances, removes
//! loopback `IngestControl` polling, and removes the loopback `zinder-query`
//! gRPC hop by default (binding the native listener only when
//! `query.listen_addr` is explicitly configured).

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use tokio::{sync::watch, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Status};
use zinder_core::{
    BlockHeight, ChainFreshness, TransactionId, wire::encode_zinder_native_chain_name,
};
use zinder_ingest::{
    CanonicalControlHandle, CanonicalIngestControlGrpcAdapter, LiveMempoolOwner,
    runtime::{
        config::{IngestConfigError, resolve_ingest_config_from_raw},
        in_process::start_in_process_ingest,
    },
};
use zinder_lightwalletd::{
    CanonicalReaderSlot, InProcessMempoolBackend, InProcessMempoolSurface, MempoolSnapshotPage,
    MempoolSurfaceError, MempoolTransactionLookup, NodeTipWitness, SharedMempoolSurface,
    runtime::{
        in_process::{build_in_process_light_wallet_server, build_in_process_wallet_server},
        resolve_lightwalletd_config_from_raw,
    },
};
use zinder_proto::{
    capabilities::{CapabilitySurface, always_on_capability_strings},
    v1::{
        chain,
        ingest::{WriterStatusRequest, ingest_control_server::IngestControl as _},
    },
    wire::{TransactionAbsence, decode_chain_freshness, mempool_entry_message},
};
use zinder_query::{
    EpochPinRetention, InProcessMempoolEventStream, InProcessWriter, InProcessWriterBackend,
    NetworkUpgradeScheduleIdentity, RocksDbCanonicalPrimaryReader, ServedCanonicalReader,
    WalletServingReadiness, WriterAttestation,
    in_process::wait_for_in_process_pair_slot,
    run_in_process_pair_publisher,
    runtime::{build_in_process_query_server, resolve_query_config_from_raw},
};
use zinder_runtime::{
    DeploymentProfile, Readiness, ReadinessCause, ReadinessInput, ReadinessReport, ReadinessState,
    ServedChainStatus, SupervisedRuntime, SupervisedTasks, install_metrics_recorder_for_service,
};
use zinder_store::{
    BoundedIoExecutor, CanonicalPrimaryShare, DEFAULT_MAX_READ_SNAPSHOT_LIFETIME,
    EventStreamStartPosition, StreamCursorTokenV1, chain_view_message,
    event_stream_start_from_message, mempool_entry_from_message,
};
use zinder_wallet_projector::runtime::{
    config::resolve_projector_config_from_raw, in_process::start_in_process_projector,
};

use crate::{
    config::SupervisionPlan,
    ops::{RoleOpsSnapshot, SharedOpsState, StartupStage, spawn_supervisor_ops},
    roles::ServiceRole,
    supervisor::SupervisorError,
};

const DEFAULT_MAX_RETAINED_EPOCHS: usize = 64;
const OPS_READINESS_POLL_INTERVAL: Duration = Duration::from_millis(100);
const NODE_WAIT_INITIAL_BACKOFF: Duration = Duration::from_millis(200);
const NODE_WAIT_MAX_BACKOFF: Duration = Duration::from_secs(5);
const MEMPOOL_STREAM_POLL_FALLBACK: Duration = Duration::from_millis(250);

/// Bridges [`LiveMempoolOwner`] and [`CanonicalControlHandle`] directly into
/// both `zinder-lightwalletd` and `zinder-query` inside one OS process.
#[derive(Clone)]
struct LiveInProcessMempool {
    owner: LiveMempoolOwner,
    canonical_control: CanonicalControlHandle,
    /// Answers `WriterStatus` by direct call, with the attestation split
    /// reader processes receive from the writer.
    writer_status: CanonicalIngestControlGrpcAdapter,
}

impl LiveInProcessMempool {
    fn new(
        owner: LiveMempoolOwner,
        canonical_control: CanonicalControlHandle,
        writer_status: CanonicalIngestControlGrpcAdapter,
    ) -> Self {
        Self {
            owner,
            canonical_control,
            writer_status,
        }
    }

    async fn read_event_start(
        &self,
        start: EventStreamStartPosition,
    ) -> Result<zinder_store::CanonicalMempoolEventStreamStart, Status> {
        self.owner
            .resolve_event_start(&self.canonical_control, start)
            .await
    }
}

#[async_trait]
impl InProcessMempoolBackend for LiveInProcessMempool {
    async fn snapshot_page_at_canonical_tip(
        &self,
        max_entries: u32,
        from_cursor: Vec<u8>,
    ) -> Result<MempoolSnapshotPage, MempoolSurfaceError> {
        let (chain_epoch, page) = self
            .owner
            .snapshot_page_at_canonical_tip(&self.canonical_control, max_entries, from_cursor)
            .await
            .map_err(|status| MempoolSurfaceError::Unavailable {
                reason: status.message().to_owned(),
            })?;
        let entries = page
            .entries
            .into_iter()
            .map(|entry| {
                mempool_entry_from_message(entry).map_err(|error| {
                    MempoolSurfaceError::UnsupportedEncoding {
                        reason: error.to_string(),
                    }
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let events_resume_cursor = if page.events_resume_cursor.is_empty() {
            None
        } else {
            Some(StreamCursorTokenV1::from_bytes(page.events_resume_cursor))
        };
        let next_cursor = (!page.next_cursor.is_empty()).then_some(page.next_cursor);
        Ok(MempoolSnapshotPage {
            chain_epoch_id: chain_epoch.id,
            events_resume_cursor,
            entries,
            next_cursor,
        })
    }

    async fn transaction_at_canonical_tip(
        &self,
        transaction_id: TransactionId,
    ) -> Result<MempoolTransactionLookup, MempoolSurfaceError> {
        let (chain_epoch, entry) = self
            .owner
            .entry_at_canonical_tip(&self.canonical_control, transaction_id)
            .await
            .map_err(|status| MempoolSurfaceError::Unavailable {
                reason: status.message().to_owned(),
            })?;
        Ok(InProcessMempoolSurface::transaction_lookup(
            chain_epoch.id,
            entry,
        ))
    }

    async fn resolve_event_start(
        &self,
        start: EventStreamStartPosition,
    ) -> Result<Vec<zinder_store::MempoolEventEnvelope>, MempoolSurfaceError> {
        let stream_start = self.read_event_start(start).await.map_err(|status| {
            MempoolSurfaceError::Unavailable {
                reason: status.message().to_owned(),
            }
        })?;
        let (after_cursor, _after_seq, _head_seq, _sub) = stream_start.into_parts();
        self.owner
            .event_envelope_page(&self.canonical_control, after_cursor)
            .await
            .map_err(|status| MempoolSurfaceError::Unavailable {
                reason: status.message().to_owned(),
            })
    }

    async fn event_page(
        &self,
        after_cursor: Option<StreamCursorTokenV1>,
    ) -> Result<Vec<zinder_store::MempoolEventEnvelope>, MempoolSurfaceError> {
        self.owner
            .event_envelope_page(&self.canonical_control, after_cursor)
            .await
            .map_err(|status| MempoolSurfaceError::Unavailable {
                reason: status.message().to_owned(),
            })
    }

    async fn resolve_cursor_sequence(
        &self,
        cursor: &StreamCursorTokenV1,
    ) -> Result<u64, MempoolSurfaceError> {
        let stream_start = self
            .read_event_start(EventStreamStartPosition::AfterCursor(cursor.clone()))
            .await
            .map_err(|status| MempoolSurfaceError::Unavailable {
                reason: status.message().to_owned(),
            })?;
        Ok(stream_start.into_parts().1)
    }

    async fn wait_for_event_or_withdrawal(
        &self,
        after_sequence: u64,
    ) -> Result<(), MempoolSurfaceError> {
        let mut status_rx = self.owner.subscribe_status_changes();
        let start = self
            .read_event_start(EventStreamStartPosition::LiveTail)
            .await
            .map_err(|status| MempoolSurfaceError::Unavailable {
                reason: status.message().to_owned(),
            })?;
        let (_after_cursor, _after_seq, head_seq, mut head_sub) = start.into_parts();
        if head_seq > after_sequence {
            return Ok(());
        }
        tokio::select! {
            biased;
            advanced = head_sub.wait_for_advance_past(after_sequence) => {
                match advanced {
                    Some(_) => Ok(()),
                    None => Err(MempoolSurfaceError::Unavailable {
                        reason: "in-process mempool event head closed".to_owned(),
                    }),
                }
            }
            changed = status_rx.changed() => {
                if changed.is_err() {
                    return Err(MempoolSurfaceError::Unavailable {
                        reason: "in-process mempool status stream closed".to_owned(),
                    });
                }
                // Confirm the mempool owner is still serving rather than withdrawn.
                let _ = self
                    .owner
                    .event_envelope_page(&self.canonical_control, None)
                    .await
                    .map_err(|status| MempoolSurfaceError::Unavailable {
                        reason: status.message().to_owned(),
                    })?;
                Ok(())
            }
            () = tokio::time::sleep(MEMPOOL_STREAM_POLL_FALLBACK) => {
                let _ = self
                    .owner
                    .event_envelope_page(&self.canonical_control, None)
                    .await
                    .map_err(|status| MempoolSurfaceError::Unavailable {
                        reason: status.message().to_owned(),
                    })?;
                Ok(())
            }
        }
    }
}

#[async_trait]
impl InProcessWriterBackend for LiveInProcessMempool {
    async fn mempool_transaction(
        &self,
        transaction_id: TransactionId,
    ) -> Result<chain::TransactionStatusResponse, Status> {
        let (chain_epoch, entry) = self
            .owner
            .entry_at_canonical_tip(&self.canonical_control, transaction_id)
            .await?;
        let chain_view = Some(chain_view_message(chain_epoch));
        if let Some(entry) = entry {
            return Ok(chain::TransactionStatusResponse {
                chain_view,
                location: Some(chain::TransactionLocation {
                    location: Some(chain::transaction_location::Location::InMempool(
                        mempool_entry_message(&entry),
                    )),
                }),
            });
        }
        Err(TransactionAbsence::at_epoch(chain_epoch, true)
            .into_status("transaction is not visible in the live mempool"))
    }

    async fn mempool_snapshot(
        &self,
        request: chain::MempoolSnapshotRequest,
    ) -> Result<chain::MempoolSnapshotResponse, Status> {
        let max_entries = if request.max_entries == 0 {
            256
        } else {
            request.max_entries.min(1_024)
        };
        let (chain_epoch, page) = self
            .owner
            .snapshot_page_at_canonical_tip(
                &self.canonical_control,
                max_entries,
                request.from_cursor,
            )
            .await?;
        Ok(chain::MempoolSnapshotResponse {
            chain_view: Some(chain_view_message(chain_epoch)),
            entries: page.entries,
            next_cursor: page.next_cursor,
            events_resume_cursor: page.events_resume_cursor,
            source_tip: Some(zinder_store::block_tip_message(
                page.source_tip.height,
                page.source_tip.hash,
            )),
            snapshot_age_millis: page.snapshot_age_millis,
        })
    }

    async fn mempool_events(
        &self,
        request: chain::MempoolEventsRequest,
    ) -> Result<InProcessMempoolEventStream, Status> {
        let start = event_stream_start_from_message(request.start)
            .ok_or_else(|| Status::invalid_argument("mempool events start position is required"))?;
        let stream_start = self.read_event_start(start).await?;
        let (after_cursor, last_seq, _head_seq, _head_sub) = stream_start.into_parts();
        Ok(async_stream_mempool_events(
            self.owner.clone(),
            self.canonical_control.clone(),
            after_cursor,
            last_seq,
        ))
    }

    async fn writer_attestation(&self) -> WriterAttestation {
        let Ok(response) = self
            .writer_status
            .writer_status(Request::new(WriterStatusRequest {}))
            .await
        else {
            return WriterAttestation::unknown();
        };
        let status = response.into_inner();
        // Absent until the writer has observed its node.
        let freshness = status
            .freshness
            .as_ref()
            .and_then(|message| decode_chain_freshness(message).ok())
            .unwrap_or_else(ChainFreshness::unknown);
        WriterAttestation {
            freshness,
            network_upgrade_schedule: NetworkUpgradeScheduleIdentity::from_writer_status(
                status.network_upgrade_schedule_revision,
                &status.network_upgrade_schedule_fingerprint,
            ),
        }
    }
}

fn async_stream_mempool_events(
    owner: LiveMempoolOwner,
    control: CanonicalControlHandle,
    initial_cursor: Option<StreamCursorTokenV1>,
    initial_seq: u64,
) -> InProcessMempoolEventStream {
    let stream = futures_util::stream::unfold(
        (owner, control, initial_cursor, initial_seq, Vec::new()),
        |(owner, control, mut cursor, mut last_seq, mut buffer)| async move {
            loop {
                if let Some(next) = buffer.pop() {
                    return Some((Ok(next), (owner, control, cursor, last_seq, buffer)));
                }
                match owner.event_envelope_page(&control, cursor.clone()).await {
                    Ok(page) if !page.is_empty() => {
                        if let Some(last) = page.last() {
                            cursor = Some(last.cursor.clone());
                            last_seq = last.event_sequence;
                        }
                        let mut encoded = Vec::with_capacity(page.len());
                        for envelope in &page {
                            match zinder_store::mempool_event_envelope_message(envelope) {
                                Ok(msg) => encoded.push(msg),
                                Err(_) => {
                                    return Some((
                                        Err(Status::failed_precondition(
                                            "durable mempool event cannot be encoded",
                                        )),
                                        (owner, control, cursor, last_seq, buffer),
                                    ));
                                }
                            }
                        }
                        encoded.reverse();
                        buffer = encoded;
                    }
                    Ok(_) => {
                        let start = match owner
                            .resolve_event_start(&control, EventStreamStartPosition::LiveTail)
                            .await
                        {
                            Ok(start) => start,
                            Err(status) => {
                                return Some((
                                    Err(status),
                                    (owner, control, cursor, last_seq, buffer),
                                ));
                            }
                        };
                        let (_after_cursor, _after_seq, head_seq, mut head_sub) =
                            start.into_parts();
                        if head_seq <= last_seq {
                            let mut status_rx = owner.subscribe_status_changes();
                            tokio::select! {
                                biased;
                                advanced = head_sub.wait_for_advance_past(last_seq) => {
                                    if advanced.is_none() {
                                        return Some((
                                            Err(Status::unavailable("mempool event head closed")),
                                            (owner, control, cursor, last_seq, buffer),
                                        ));
                                    }
                                }
                                changed = status_rx.changed() => {
                                    if changed.is_err() {
                                        return Some((
                                            Err(Status::unavailable("mempool status channel closed")),
                                            (owner, control, cursor, last_seq, buffer),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                    Err(status) => {
                        return Some((Err(status), (owner, control, cursor, last_seq, buffer)));
                    }
                }
            }
        },
    );
    Box::pin(stream)
}

/// Resolves the shared [`EpochPinRetention`] configured under `[query]`.
fn resolve_epoch_pin_retention(
    plan: &SupervisionPlan,
) -> Result<EpochPinRetention, SupervisorError> {
    let seconds = plan.epoch_pin_retention_seconds;
    EpochPinRetention::from_seconds(seconds).ok_or_else(|| {
        SupervisorError::Setup(std::io::Error::other(format!(
            "query.epoch_pin_retention_seconds ({seconds}) is outside supported bounds ({}..={})",
            EpochPinRetention::MIN_SECONDS,
            EpochPinRetention::MAX_SECONDS
        )))
    })
}

/// Runs single-process `zinder serve` for single-host `RocksDB` `light-wallet`
/// and `wallet` presets.
#[expect(
    clippy::too_many_lines,
    reason = "single composition root keeps store admission, direct watch wiring, listener startup, and task supervision auditable in one place"
)]
pub(crate) async fn run_single_process(plan: SupervisionPlan) -> Result<(), SupervisorError> {
    let network_name = encode_zinder_native_chain_name(plan.network);
    let _ = install_metrics_recorder_for_service("zinder", env!("CARGO_PKG_VERSION"), network_name);
    zinder_runtime::warn_if_open_file_limit_is_low_for(plan.network, plan.storage_engine);

    let initial_snaps: Vec<RoleOpsSnapshot> = plan
        .roles
        .iter()
        .map(|spec| RoleOpsSnapshot::starting(spec.role, spec.required_for_readyz, None))
        .collect();
    let shared_ops = SharedOpsState::new(
        "serve-single-process",
        plan.profile.as_str(),
        network_name,
        initial_snaps,
    );
    let runtime = SupervisedRuntime::new("zinder");
    let _signal_guard = runtime.request_shutdown_on_terminating_signal();
    let stopping = runtime.stopping();
    // Forward SIGTERM into `stopping` while waiting for node/store admission;
    // abort before `runtime.supervise` so normal graceful draining owns `stopping`.
    let startup_signal_bridge = {
        let shutdown_requested = runtime.shutdown_requested();
        let stopping = stopping.clone();
        tokio::spawn(async move {
            shutdown_requested.cancelled().await;
            stopping.cancel();
        })
    };
    let ops_handle = match plan.ops_listen_addr {
        Some(addr) => Some(spawn_supervisor_ops(addr, shared_ops.clone()).await?),
        None => None,
    };

    let epoch_pin_retention = resolve_epoch_pin_retention(&plan)?;
    let epoch_retention = Duration::from_secs(epoch_pin_retention.seconds());
    let io_executor = BoundedIoExecutor::default();
    let writer_readiness_handle = Readiness::new(ReadinessState::starting());
    let projector_readiness_handle = Readiness::new(ReadinessState::starting());
    let storage_readiness = Readiness::new(ReadinessState::starting());
    let storage_serving_readiness =
        WalletServingReadiness::for_in_process(storage_readiness.clone());
    storage_serving_readiness
        .canonical_admission()
        .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
    let serving_runtime_readiness = Readiness::new(ReadinessState::starting());
    let serving_readiness =
        WalletServingReadiness::for_in_process(serving_runtime_readiness.clone());
    let (canonical_share_tx, canonical_share_rx) =
        watch::channel::<Option<CanonicalPrimaryShare>>(None);

    let ops_mirror = tokio::spawn(run_live_ops_snapshot_mirror(
        shared_ops.clone(),
        plan.clone(),
        canonical_share_rx,
        writer_readiness_handle.clone(),
        (plan.profile == DeploymentProfile::Wallet).then(|| projector_readiness_handle.clone()),
        storage_readiness,
        serving_readiness.clone(),
        stopping.clone(),
    ));

    let ingest_spec = plan
        .roles
        .iter()
        .find(|spec| spec.role == ServiceRole::Ingest)
        .ok_or_else(|| {
            SupervisorError::Setup(std::io::Error::other(
                "single-process plan missing ingest role configuration",
            ))
        })?;
    let compat_spec = plan
        .roles
        .iter()
        .find(|spec| spec.role == ServiceRole::CompatLightwalletd)
        .ok_or_else(|| {
            SupervisorError::Setup(std::io::Error::other(
                "single-process plan missing lightwalletd role configuration",
            ))
        })?;
    let compat_cfg = resolve_lightwalletd_config_from_raw(compat_spec.validation_config.clone())
        .map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))?;

    let mut retry_delay = NODE_WAIT_INITIAL_BACKOFF;
    let ingest = loop {
        let attempt_cfg = resolve_ingest_config_from_raw(ingest_spec.validation_config.clone())
            .map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))?;
        match start_in_process_ingest(
            attempt_cfg,
            writer_readiness_handle.clone(),
            DEFAULT_MAX_READ_SNAPSHOT_LIFETIME,
            epoch_retention,
            DEFAULT_MAX_RETAINED_EPOCHS,
            stopping.clone(),
        )
        .await
        {
            Ok(Some(ingest)) => break ingest,
            Ok(None) => {
                startup_signal_bridge.abort();
                shared_ops.set_stage(StartupStage::ShuttingDown);
                stopping.cancel();
                let _ = ops_mirror.await;
                if let Some(handle) = ops_handle {
                    let _ = handle.shutdown().await;
                }
                return Ok(());
            }
            Err(IngestConfigError::Ingest(zinder_ingest::IngestError::Source(
                zinder_source::SourceError::NodeUnavailable { reason },
            ))) => {
                tracing::warn!(
                    target: "zinder::supervisor",
                    event = "single_process_node_wait",
                    error = %reason,
                    retry_in_ms = %retry_delay.as_millis(),
                    "upstream node unavailable during single-process startup; retrying until reachable or shutdown"
                );
                tokio::select! {
                    biased;
                    () = stopping.cancelled() => {
                        startup_signal_bridge.abort();
                        shared_ops.set_stage(StartupStage::ShuttingDown);
                        let _ = ops_mirror.await;
                        if let Some(handle) = ops_handle {
                            let _ = handle.shutdown().await;
                        }
                        return Ok(());
                    }
                    () = tokio::time::sleep(retry_delay) => {}
                }
                retry_delay = (retry_delay * 2).min(NODE_WAIT_MAX_BACKOFF);
            }
            Err(error) => {
                startup_signal_bridge.abort();
                stopping.cancel();
                let _ = ops_mirror.await;
                if let Some(handle) = ops_handle {
                    let _ = handle.shutdown().await;
                }
                return Err(SupervisorError::Setup(std::io::Error::other(
                    error.to_string(),
                )));
            }
        }
    };

    let _ = canonical_share_tx.send(Some(ingest.canonical_share.clone()));
    let mempool_bridge = Arc::new(LiveInProcessMempool::new(
        ingest.mempool_owner.clone(),
        ingest.canonical_control.clone(),
        CanonicalIngestControlGrpcAdapter::new(
            plan.network,
            ingest.canonical_control.clone(),
            ingest.mempool_owner.clone(),
            Arc::clone(&ingest.node_source),
            ingest.writer_readiness.clone(),
        ),
    ));
    let mempool_surface: SharedMempoolSurface = Arc::new(InProcessMempoolSurface::new(Arc::clone(
        &mempool_bridge,
    )
        as Arc<dyn InProcessMempoolBackend>));
    let writer_backend =
        InProcessWriter::new(Arc::clone(&mempool_bridge) as Arc<dyn InProcessWriterBackend>);
    let canonical_control_for_witness = ingest.canonical_control.clone();
    let writer_readiness_for_witness = writer_readiness_handle.clone();

    let writer_readiness_for_park = ingest.writer_readiness.clone();
    let writer_stopping = stopping.clone();
    let (writer_failed_tx, writer_failed_rx) = watch::channel::<Option<String>>(None);
    let supervised_writer = tokio::spawn(async move {
        match ingest.writer_task.await {
            Ok(Ok(())) => {
                if !writer_stopping.is_cancelled() {
                    let _ = writer_failed_tx.send(Some(
                        "canonical-ingest exited before startup completed".to_owned(),
                    ));
                }
                Ok(())
            }
            Ok(Err(IngestConfigError::CanonicalWriter(
                zinder_ingest::CanonicalWriterError::Follow(
                    zinder_ingest::CanonicalFollowError::ReorgWindowExceeded(evidence),
                ),
            ))) => {
                writer_readiness_for_park.park_admission(evidence.parked_readiness());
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
                writer_stopping.cancelled().await;
                Ok(())
            }
            Ok(Err(error)) => {
                let reason = format!("canonical-ingest: {error}");
                let _ = writer_failed_tx.send(Some(reason.clone()));
                Err(std::io::Error::other(reason))
            }
            Err(join_error) => {
                let reason = format!("canonical-ingest: {join_error}");
                let _ = writer_failed_tx.send(Some(reason.clone()));
                Err(std::io::Error::other(reason))
            }
        }
    });

    let mut supervised_tasks = SupervisedTasks::new()
        .with("ops-readiness-mirror", ops_mirror)
        .with_fallible("canonical-ingest", supervised_writer);
    for (name, handle) in ingest.core_tasks {
        supervised_tasks = supervised_tasks.with(name, handle);
    }
    for (name, handle) in ingest.optional_tasks {
        supervised_tasks =
            supervised_tasks.with(name, isolate_optional_task(name, handle, stopping.clone()));
    }

    // Subscribe before capturing the initial epoch so no update is missed.
    let canonical_rx = ingest.canonical_share.subscribe();
    let initial_canonical_snap = ingest.canonical_share.current_snapshot();
    let (tip_epochs_tx, tip_epochs_rx) =
        watch::channel(initial_canonical_snap.chain_epoch().id.value());

    let outcome = if plan.profile == DeploymentProfile::LightWallet {
        run_light_wallet_branch(
            &plan,
            &startup_signal_bridge,
            runtime,
            compat_cfg,
            ingest.canonical_share,
            canonical_rx,
            initial_canonical_snap,
            canonical_control_for_witness,
            writer_readiness_for_witness,
            writer_failed_rx,
            io_executor,
            epoch_pin_retention,
            storage_serving_readiness,
            serving_readiness,
            tip_epochs_tx,
            tip_epochs_rx,
            mempool_surface,
            writer_backend,
            supervised_tasks,
            &shared_ops,
        )
        .await
    } else {
        run_wallet_branch(
            &plan,
            &startup_signal_bridge,
            runtime,
            compat_cfg,
            ingest.canonical_share,
            canonical_control_for_witness,
            writer_readiness_for_witness,
            writer_failed_rx,
            io_executor,
            epoch_pin_retention,
            epoch_retention,
            projector_readiness_handle,
            storage_serving_readiness,
            serving_readiness,
            tip_epochs_tx,
            tip_epochs_rx,
            mempool_surface,
            writer_backend,
            supervised_tasks,
            &shared_ops,
        )
        .await
    };

    if let Some(handle) = ops_handle {
        let _ = handle.shutdown().await;
    }
    outcome
}

#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "light-wallet branch keeps slot mirroring, optional canonical-only query, and compat listener supervision explicit"
)]
async fn run_light_wallet_branch(
    plan: &SupervisionPlan,
    startup_signal_bridge: &JoinHandle<()>,
    runtime: SupervisedRuntime,
    compat_cfg: zinder_lightwalletd::runtime::LightwalletdConfig,
    canonical_share: CanonicalPrimaryShare,
    canonical_rx: watch::Receiver<u64>,
    initial_snap: zinder_store::RocksDbCanonicalPrimarySnapshot,
    canonical_control: CanonicalControlHandle,
    writer_readiness: Readiness,
    mut writer_failed_rx: watch::Receiver<Option<String>>,
    io_executor: BoundedIoExecutor,
    epoch_pin_retention: EpochPinRetention,
    storage_serving_readiness: WalletServingReadiness,
    serving_readiness: WalletServingReadiness,
    tip_epochs_tx: watch::Sender<u64>,
    tip_epochs_rx: watch::Receiver<u64>,
    mempool_surface: SharedMempoolSurface,
    writer_backend: InProcessWriter,
    mut supervised_tasks: SupervisedTasks,
    shared_ops: &SharedOpsState,
) -> Result<(), SupervisorError> {
    let stopping = runtime.stopping();
    let initial_height = initial_snap.chain_epoch().visible_tip_height.value();
    let initial_reader = Arc::new(RocksDbCanonicalPrimaryReader::new(
        initial_snap,
        io_executor.clone(),
    ));
    let slot = CanonicalReaderSlot::new(ServedCanonicalReader::RocksDbPrimary(initial_reader));
    storage_serving_readiness
        .publish_in_process_pair_state(ReadinessState::ready(Some(initial_height)));

    let slot_mirror = tokio::spawn(run_canonical_slot_mirror(
        canonical_share.clone(),
        canonical_rx,
        slot.clone(),
        io_executor.clone(),
        storage_serving_readiness.clone(),
        tip_epochs_tx.clone(),
        stopping.clone(),
    ));
    supervised_tasks = supervised_tasks.with("canonical-slot-mirror", slot_mirror);

    if plan.query_listen_addr_explicit {
        let query_spec = plan
            .roles
            .iter()
            .find(|spec| spec.role == ServiceRole::Query)
            .ok_or_else(|| {
                SupervisorError::Setup(std::io::Error::other(
                    "single-process light-wallet plan with explicit query.listen_addr missing query role configuration",
                ))
            })?;
        let query_cfg = resolve_query_config_from_raw(query_spec.validation_config.clone())
            .map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))?;
        let pair_wait = tokio::select! {
            biased;
            reason = wait_for_writer_failure(&mut writer_failed_rx) => {
                startup_signal_bridge.abort();
                stopping.cancel();
                return Err(SupervisorError::Setup(std::io::Error::other(reason)));
            }
            outcome = wait_for_in_process_pair_slot(
                &canonical_share,
                None,
                &io_executor,
                epoch_pin_retention,
                &stopping,
            ) => outcome.map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))?,
        };
        let Some((pair_slot, pair_updater)) = pair_wait else {
            startup_signal_bridge.abort();
            return Ok(());
        };
        let pair_publisher = tokio::spawn(run_in_process_pair_publisher(
            canonical_share,
            None,
            pair_updater,
            io_executor,
            plan.serving_pair_staleness_ceiling,
            tip_epochs_tx,
            storage_serving_readiness.clone(),
            stopping.clone(),
        ));
        let query_server = build_in_process_query_server(
            &query_cfg,
            &runtime,
            pair_slot,
            serving_readiness.clone(),
            Some(writer_backend),
            false,
        )
        .map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))?;
        supervised_tasks = supervised_tasks
            .with_fallible(
                "epoch-publisher",
                map_err_task(pair_publisher, "epoch-publisher"),
            )
            .with_fallible("native-query-listener", tokio::spawn(query_server.server))
            .with(
                "forwarded-read-refusal-warnings",
                query_server.forwarded_read_warnings,
            )
            .with(
                "query-node-readiness-probe",
                query_server.node_readiness_probe,
            );
    }

    let tip_witness = spawn_in_process_node_tip_witness(
        canonical_control,
        writer_readiness,
        compat_cfg.storage.secondary_catchup_interval,
        stopping.clone(),
    );
    let zinder_lightwalletd::runtime::in_process::InProcessLightwalletdServer {
        listen_addr,
        server,
        core_tasks,
        optional_tasks,
    } = build_in_process_light_wallet_server(
        &compat_cfg,
        &runtime,
        slot,
        serving_readiness.clone(),
        tip_epochs_rx,
        Some(tip_witness),
        Some(mempool_surface),
    )
    .map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))?;
    for (name, handle) in core_tasks {
        supervised_tasks = supervised_tasks.with(name, handle);
    }
    for (name, handle) in optional_tasks {
        supervised_tasks =
            supervised_tasks.with(name, isolate_optional_task(name, handle, stopping.clone()));
    }
    tracing::info!(
        target: "zinder::supervisor",
        event = "single_process_serve_started",
        preset = plan.profile.as_str(),
        listen_addr = %listen_addr,
        visible_height = initial_height,
        secondary_instances = 0,
        "started single-process zinder serve"
    );
    startup_signal_bridge.abort();
    let outcome = runtime
        .supervise(server, supervised_tasks, || {
            storage_serving_readiness.publish_shutting_down();
            serving_readiness.publish_shutting_down();
            shared_ops.set_stage(StartupStage::ShuttingDown);
        })
        .await;
    outcome.map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))
}

#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "wallet branch keeps unified SharedBlockCache, projector convergence, pair publishing, optional query, and compat listener supervision explicit"
)]
async fn run_wallet_branch(
    plan: &SupervisionPlan,
    startup_signal_bridge: &JoinHandle<()>,
    runtime: SupervisedRuntime,
    compat_cfg: zinder_lightwalletd::runtime::LightwalletdConfig,
    canonical_share: CanonicalPrimaryShare,
    canonical_control: CanonicalControlHandle,
    writer_readiness: Readiness,
    mut writer_failed_rx: watch::Receiver<Option<String>>,
    io_executor: BoundedIoExecutor,
    epoch_pin_retention: EpochPinRetention,
    epoch_retention: Duration,
    projector_readiness: Readiness,
    storage_serving_readiness: WalletServingReadiness,
    serving_readiness: WalletServingReadiness,
    tip_epochs_tx: watch::Sender<u64>,
    tip_epochs_rx: watch::Receiver<u64>,
    mempool_surface: SharedMempoolSurface,
    writer_backend: InProcessWriter,
    mut supervised_tasks: SupervisedTasks,
    shared_ops: &SharedOpsState,
) -> Result<(), SupervisorError> {
    let stopping = runtime.stopping();
    let projector_spec = plan
        .roles
        .iter()
        .find(|spec| spec.role == ServiceRole::Projector)
        .ok_or_else(|| {
            SupervisorError::Setup(std::io::Error::other(
                "single-process wallet plan missing wallet-projector role configuration",
            ))
        })?;
    let mut projector_cfg =
        resolve_projector_config_from_raw(projector_spec.validation_config.clone())
            .map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))?;
    let shared_block_cache = canonical_share.block_cache();
    projector_cfg.wallet_rocksdb_budget.block_cache_bytes = shared_block_cache.capacity_bytes();

    let Some(projector) = start_in_process_projector(
        projector_cfg,
        canonical_share.clone(),
        Some(shared_block_cache),
        epoch_retention,
        DEFAULT_MAX_RETAINED_EPOCHS,
        projector_readiness,
        stopping.clone(),
    )
    .await
    .map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))?
    else {
        startup_signal_bridge.abort();
        return Ok(());
    };
    let projector_task = projector.projector_task;
    let wallet_share = tokio::select! {
        biased;
        reason = wait_for_writer_failure(&mut writer_failed_rx) => {
            startup_signal_bridge.abort();
            stopping.cancel();
            return Err(SupervisorError::Setup(std::io::Error::other(reason)));
        }
        () = stopping.cancelled() => {
            startup_signal_bridge.abort();
            return Ok(());
        }
        received = projector.wallet_share_rx => {
            if let Ok(share) = received {
                share
            } else {
                let err = match projector_task.await {
                    Ok(Err(error)) => error.to_string(),
                    Ok(Ok(())) => "wallet-projector stopped before publishing wallet share".to_owned(),
                    Err(join_error) => join_error.to_string(),
                };
                startup_signal_bridge.abort();
                stopping.cancel();
                return Err(SupervisorError::Setup(std::io::Error::other(format!(
                    "wallet-projector: {err}"
                ))));
            }
        }
    };
    supervised_tasks = supervised_tasks.with_fallible(
        "wallet-projector",
        map_err_task(projector_task, "wallet-projector"),
    );

    let pair_wait = tokio::select! {
        biased;
        reason = wait_for_writer_failure(&mut writer_failed_rx) => {
            startup_signal_bridge.abort();
            stopping.cancel();
            return Err(SupervisorError::Setup(std::io::Error::other(reason)));
        }
        outcome = wait_for_in_process_pair_slot(
            &canonical_share,
            Some(&wallet_share),
            &io_executor,
            epoch_pin_retention,
            &stopping,
        ) => outcome.map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))?,
    };
    let Some((pair_slot, pair_updater)) = pair_wait else {
        startup_signal_bridge.abort();
        return Ok(());
    };
    let pair_publisher = tokio::spawn(run_in_process_pair_publisher(
        canonical_share.clone(),
        Some(wallet_share),
        pair_updater,
        io_executor,
        plan.serving_pair_staleness_ceiling,
        tip_epochs_tx,
        storage_serving_readiness.clone(),
        stopping.clone(),
    ));
    supervised_tasks = supervised_tasks.with_fallible(
        "epoch-publisher",
        map_err_task(pair_publisher, "epoch-publisher"),
    );

    if plan.query_listen_addr_explicit {
        let query_spec = plan
            .roles
            .iter()
            .find(|spec| spec.role == ServiceRole::Query)
            .ok_or_else(|| {
                SupervisorError::Setup(std::io::Error::other(
                    "single-process wallet plan with explicit query.listen_addr missing query role configuration",
                ))
            })?;
        let query_cfg = resolve_query_config_from_raw(query_spec.validation_config.clone())
            .map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))?;
        let query_server = build_in_process_query_server(
            &query_cfg,
            &runtime,
            pair_slot.clone(),
            serving_readiness.clone(),
            Some(writer_backend),
            true,
        )
        .map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))?;
        supervised_tasks = supervised_tasks
            .with_fallible("native-query-listener", tokio::spawn(query_server.server))
            .with(
                "forwarded-read-refusal-warnings",
                query_server.forwarded_read_warnings,
            )
            .with(
                "query-node-readiness-probe",
                query_server.node_readiness_probe,
            );
    }

    let tip_witness = spawn_in_process_node_tip_witness(
        canonical_control,
        writer_readiness,
        compat_cfg.storage.secondary_catchup_interval,
        stopping.clone(),
    );
    let zinder_lightwalletd::runtime::in_process::InProcessLightwalletdServer {
        listen_addr,
        server,
        core_tasks,
        optional_tasks,
    } = build_in_process_wallet_server(
        &compat_cfg,
        &runtime,
        pair_slot,
        serving_readiness.clone(),
        tip_epochs_rx,
        Some(tip_witness),
        Some(mempool_surface),
    )
    .map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))?;
    for (name, handle) in core_tasks {
        supervised_tasks = supervised_tasks.with(name, handle);
    }
    for (name, handle) in optional_tasks {
        supervised_tasks =
            supervised_tasks.with(name, isolate_optional_task(name, handle, stopping.clone()));
    }
    let initial_height = canonical_share
        .current_epoch()
        .chain_epoch
        .visible_tip_height
        .value();
    tracing::info!(
        target: "zinder::supervisor",
        event = "single_process_serve_started",
        preset = plan.profile.as_str(),
        listen_addr = %listen_addr,
        visible_height = initial_height,
        secondary_instances = 0,
        "started single-process zinder serve"
    );
    startup_signal_bridge.abort();
    let outcome = runtime
        .supervise(server, supervised_tasks, || {
            storage_serving_readiness.publish_shutting_down();
            serving_readiness.publish_shutting_down();
            shared_ops.set_stage(StartupStage::ShuttingDown);
        })
        .await;
    outcome.map_err(|error| SupervisorError::Setup(std::io::Error::other(error.to_string())))
}

/// Waits until `canonical-ingest` reports an unexpected early exit or failure.
async fn wait_for_writer_failure(rx: &mut watch::Receiver<Option<String>>) -> String {
    loop {
        let current = rx.borrow_and_update().clone();
        if let Some(reason) = current {
            return reason;
        }
        if rx.changed().await.is_err() {
            return "canonical-ingest exited before startup completed".to_owned();
        }
    }
}

/// Polls the in-process canonical writer control handle to keep
/// [`NodeTipWitness`] fresh without loopback `IngestControl` gRPC traffic.
fn spawn_in_process_node_tip_witness(
    canonical_control: CanonicalControlHandle,
    writer_readiness: Readiness,
    poll_interval: Duration,
    cancel: CancellationToken,
) -> (NodeTipWitness, JoinHandle<()>) {
    let witness = NodeTipWitness::for_poll_interval(poll_interval);
    let handle = tokio::spawn({
        let witness = witness.clone();
        async move {
            let mut interval = tokio::time::interval(poll_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    _ = interval.tick() => {
                        let observed = match canonical_control.writer_status().await {
                            Ok(status)
                                if writer_readiness.report().is_ready
                                    && !status.tip_unconfirmed
                                    && status.reorg_window_exceeded.is_none()
                                    && status.canonical_store_damaged.is_none()
                                    && status.upstream_tip_regressed.is_none() =>
                            {
                                status
                                    .fence
                                    .map(|fence| BlockHeight::new(fence.visible_tip_height))
                            }
                            _ => None,
                        };
                        witness.observe(observed);
                    }
                }
            }
        }
    });
    (witness, handle)
}

/// Combines canonical writer readiness and local storage pair readiness.
///
/// Unconfirmed startup tips, reorg-window halts, recorded store damage, and
/// upstream tip regressions immediately block serving gRPC admission.
#[must_use]
fn effective_serving_admission(
    writer_report: &ReadinessReport,
    storage_state: &ReadinessState,
) -> ReadinessState {
    if !writer_report.is_ready {
        return ReadinessState {
            cause: writer_report.cause.clone(),
            current_height: writer_report.current_height,
            target_height: writer_report.target_height,
            phase: writer_report.phase,
        };
    }
    storage_state.clone()
}

/// Converts a live [`ReadinessReport`] into a [`RoleOpsSnapshot`] so `/readyz`
/// always reflects live state instead of a static startup flag.
#[must_use]
pub(crate) fn role_ops_snapshot_from_report(
    role: ServiceRole,
    required: bool,
    report: &ReadinessReport,
) -> RoleOpsSnapshot {
    let mut snap = RoleOpsSnapshot::starting(role, required, None);
    snap.ready = report.is_ready;
    snap.state = if report.is_ready {
        "ready".to_owned()
    } else if matches!(report.cause, ReadinessCause::Starting) {
        "starting".to_owned()
    } else if matches!(report.cause, ReadinessCause::ShuttingDown) {
        "stopped".to_owned()
    } else {
        "not_ready".to_owned()
    };
    snap.cause = serde_json::to_value(&report.cause).ok();
    snap.phase = report.phase.and_then(|phase| {
        serde_json::to_value(phase)
            .ok()
            .and_then(|json| json.as_str().map(str::to_owned))
    });
    snap.current_height = report.current_height;
    snap.target_height = report.target_height;
    snap
}

#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "single background loop mirrors all live role readiness handles, served chain status, and effective serving admission into /readyz and /status"
)]
async fn run_live_ops_snapshot_mirror(
    shared_ops: SharedOpsState,
    plan: SupervisionPlan,
    canonical_share_rx: watch::Receiver<Option<CanonicalPrimaryShare>>,
    writer_readiness: Readiness,
    projector_readiness: Option<Readiness>,
    storage_readiness: Readiness,
    serving_readiness: WalletServingReadiness,
    stopping: CancellationToken,
) {
    let mut interval = tokio::time::interval(OPS_READINESS_POLL_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let ingest_capabilities: Vec<String> = always_on_capability_strings(CapabilitySurface::Ingest)
        .into_iter()
        .map(str::to_owned)
        .collect();
    let mut query_capabilities: Vec<String> =
        always_on_capability_strings(CapabilitySurface::Chain)
            .into_iter()
            .map(str::to_owned)
            .collect();
    if plan.profile == DeploymentProfile::Wallet {
        query_capabilities.extend(
            always_on_capability_strings(CapabilitySurface::Wallet)
                .into_iter()
                .map(str::to_owned),
        );
    }
    let serving_runtime_readiness = serving_readiness.runtime_readiness();
    loop {
        let writer_report = writer_readiness.report();
        let projector_report = projector_readiness.as_ref().map(Readiness::report);
        let storage_report = storage_readiness.report();
        let storage_state = ReadinessState {
            cause: storage_report.cause,
            current_height: storage_report.current_height,
            target_height: storage_report.target_height,
            phase: storage_report.phase,
        };
        serving_readiness.publish_in_process_pair_state(effective_serving_admission(
            &writer_report,
            &storage_state,
        ));
        let serving_report = serving_runtime_readiness.report();
        let served_chain = canonical_share_rx.borrow().as_ref().map(|share| {
            let epoch = share.current_epoch();
            ServedChainStatus {
                served_visible_tip_height: Some(epoch.chain_epoch.visible_tip_height.value()),
                served_settled_tip_height: Some(epoch.chain_epoch.settled_tip_height.value()),
                served_epoch_age_seconds: Some(epoch.published_at.elapsed().as_secs()),
            }
        });
        let snaps: Vec<RoleOpsSnapshot> = plan
            .roles
            .iter()
            .map(|spec| {
                let report = match spec.role {
                    ServiceRole::Ingest => &writer_report,
                    ServiceRole::Projector => projector_report.as_ref().unwrap_or(&writer_report),
                    ServiceRole::Query
                    | ServiceRole::CompatLightwalletd
                    | ServiceRole::Materializer
                    | ServiceRole::Explorer
                    | ServiceRole::CompatCipherscan => &serving_report,
                };
                let mut snap =
                    role_ops_snapshot_from_report(spec.role, spec.required_for_readyz, report);
                match spec.role {
                    ServiceRole::Ingest => {
                        snap.capabilities.clone_from(&ingest_capabilities);
                        snap.capabilities_loaded = true;
                    }
                    ServiceRole::Query => {
                        snap.capabilities.clone_from(&query_capabilities);
                        snap.capabilities_loaded = true;
                    }
                    ServiceRole::Projector
                    | ServiceRole::Materializer
                    | ServiceRole::CompatLightwalletd
                    | ServiceRole::Explorer
                    | ServiceRole::CompatCipherscan => {}
                }
                if spec.role.definition().reports_served_chain {
                    snap.served_chain = served_chain;
                }
                snap
            })
            .collect();
        let stage = if stopping.is_cancelled() {
            StartupStage::ShuttingDown
        } else if !writer_report.is_ready {
            StartupStage::BootstrappingCanonical
        } else if projector_report
            .as_ref()
            .is_some_and(|report| !report.is_ready)
        {
            StartupStage::CatchingUpWalletProjection
        } else if !serving_report.is_ready {
            StartupStage::WaitingForServingListeners
        } else {
            StartupStage::Ready
        };
        shared_ops.update(stage, snaps);

        tokio::select! {
            biased;
            () = stopping.cancelled() => {
                shared_ops.set_stage(StartupStage::ShuttingDown);
                return;
            }
            _ = interval.tick() => {}
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "canonical slot mirror keeps primary share, pre-subscribed watch, slot, readiness, and tip wake explicit"
)]
async fn run_canonical_slot_mirror(
    canonical: CanonicalPrimaryShare,
    mut rx: watch::Receiver<u64>,
    slot: CanonicalReaderSlot,
    io_executor: BoundedIoExecutor,
    serving_readiness: WalletServingReadiness,
    tip_epochs: watch::Sender<u64>,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            changed = rx.changed() => {
                if changed.is_err() {
                    serving_readiness.publish_in_process_pair_state(
                        ReadinessState::not_ready(ReadinessCause::ShuttingDown),
                    );
                    return;
                }
                let snap = canonical.current_snapshot();
                let epoch_id = snap.chain_epoch().id.value();
                let tip_height = snap.chain_epoch().visible_tip_height.value();
                let reader = Arc::new(RocksDbCanonicalPrimaryReader::new(
                    snap,
                    io_executor.clone(),
                ));
                let _replaced = slot.publish(ServedCanonicalReader::RocksDbPrimary(reader));
                serving_readiness.publish_in_process_pair_state(
                    ReadinessState::ready(Some(tip_height)),
                );
                tip_epochs.send_replace(epoch_id);
            }
        }
    }
}

fn map_err_task<E: std::fmt::Display + Send + 'static>(
    handle: JoinHandle<Result<(), E>>,
    task_name: &'static str,
) -> JoinHandle<Result<(), std::io::Error>> {
    tokio::spawn(async move {
        match handle.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(std::io::Error::other(format!("{task_name}: {error}"))),
            Err(join_error) => Err(std::io::Error::other(format!("{task_name}: {join_error}"))),
        }
    })
}

/// Isolates optional capability faults from wallet listener readiness (`ADR-0020`).
///
/// Logs any early exit or panic, records a degraded metric, and waits cleanly
/// for runtime shutdown instead of tearing down wallet listeners.
fn isolate_optional_task(
    task_name: &'static str,
    mut handle: JoinHandle<()>,
    stopping: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        tokio::select! {
            biased;
            () = stopping.cancelled() => {
                handle.abort();
            }
            outcome = &mut handle => {
                if !stopping.is_cancelled() {
                    metrics::counter!(
                        "zinder_optional_capability_faults_total",
                        "task" => task_name
                    )
                    .increment(1);
                    tracing::warn!(
                        target: "zinder::supervisor",
                        event = "optional_capability_task_stopped",
                        task = task_name,
                        ?outcome,
                        "optional capability task stopped; wallet listener readiness remains unaffected"
                    );
                    stopping.cancelled().await;
                }
            }
        }
    })
}

#[cfg(test)]
mod writer_attestation_tests;

#[cfg(test)]
mod tests {
    use zinder_runtime::{Readiness, ReadinessCause, ReadinessState};

    use super::{effective_serving_admission, role_ops_snapshot_from_report};
    use crate::roles::ServiceRole;

    #[test]
    fn parked_or_unconfirmed_writer_blocks_serving_admission() {
        let storage_ready = ReadinessState::ready(Some(120));
        let writer = Readiness::new(ReadinessState::starting());
        let starting = effective_serving_admission(&writer.report(), &storage_ready);
        assert_eq!(starting.cause, ReadinessCause::Starting);

        writer.set(ReadinessState::not_ready(
            ReadinessCause::CanonicalTipUnconfirmed,
        ));
        let unconfirmed = effective_serving_admission(&writer.report(), &storage_ready);
        assert_eq!(unconfirmed.cause, ReadinessCause::CanonicalTipUnconfirmed);

        writer.set(ReadinessState::not_ready(
            ReadinessCause::ReorgWindowExceeded {
                depth: 25,
                configured: 20,
                covered: Some(20),
            },
        ));
        let reorg_parked = effective_serving_admission(&writer.report(), &storage_ready);
        assert!(matches!(
            reorg_parked.cause,
            ReadinessCause::ReorgWindowExceeded { .. }
        ));

        writer.set(ReadinessState::not_ready(
            ReadinessCause::CanonicalStoreDamaged {
                height: Some(110),
                pool: None,
            },
        ));
        let damaged = effective_serving_admission(&writer.report(), &storage_ready);
        assert!(matches!(
            damaged.cause,
            ReadinessCause::CanonicalStoreDamaged { .. }
        ));

        writer.set(ReadinessState::not_ready(
            ReadinessCause::UpstreamTipRegressed {
                local_tip_height: 120,
                observed_tip_height: 95,
            },
        ));
        let regressed = effective_serving_admission(&writer.report(), &storage_ready);
        assert!(matches!(
            regressed.cause,
            ReadinessCause::UpstreamTipRegressed { .. }
        ));

        writer.set(ReadinessState::ready(Some(125)));
        let recovered = effective_serving_admission(&writer.report(), &storage_ready);
        assert_eq!(recovered, storage_ready);
    }

    #[test]
    fn role_ops_snapshot_tracks_starting_ready_and_not_ready_transitions() {
        let readiness = Readiness::new(ReadinessState::starting());
        let starting =
            role_ops_snapshot_from_report(ServiceRole::Ingest, true, &readiness.report());
        assert_eq!(starting.state, "starting");
        assert!(!starting.ready);

        readiness.set(ReadinessState::ready(Some(42)));
        let ready = role_ops_snapshot_from_report(ServiceRole::Ingest, true, &readiness.report());
        assert_eq!(ready.state, "ready");
        assert!(ready.ready);
        assert_eq!(ready.current_height, Some(42));

        readiness.set(ReadinessState::replica_lagging(3, Some(45)));
        let lagging = role_ops_snapshot_from_report(ServiceRole::Query, true, &readiness.report());
        assert_eq!(lagging.state, "not_ready");
        assert!(!lagging.ready);
        assert_eq!(lagging.current_height, Some(45));

        readiness.set(ReadinessState::not_ready(ReadinessCause::ShuttingDown));
        let stopped = role_ops_snapshot_from_report(
            ServiceRole::CompatLightwalletd,
            true,
            &readiness.report(),
        );
        assert_eq!(stopped.state, "stopped");
        assert!(!stopped.ready);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn core_task_failure_stops_supervised_runtime_nonzero_without_hanging()
    -> Result<(), Box<dyn std::error::Error>> {
        let runtime = zinder_runtime::SupervisedRuntime::new("zinder-test");
        let stopping = runtime.stopping();
        let survivor_stopping = stopping.clone();
        let survivor = tokio::spawn(async move {
            survivor_stopping.cancelled().await;
        });
        let failing = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            Err::<(), std::io::Error>(std::io::Error::other("injected core failure"))
        });
        let server = async move {
            stopping.cancelled().await;
            Ok::<(), std::io::Error>(())
        };
        let tasks = zinder_runtime::SupervisedTasks::new()
            .with("survivor", survivor)
            .with_fallible("canonical-ingest", failing);
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            runtime.supervise(server, tasks, || {}),
        )
        .await?;
        let error = outcome
            .err()
            .ok_or("expected supervised runtime to fail when core task fails")?;
        assert!(
            error.to_string().contains("canonical-ingest"),
            "unexpected error: {error}"
        );
        Ok(())
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "checks default and explicit query routing across light-wallet, wallet, explorer, and readers-only presets"
    )]
    fn routing_keeps_explorer_and_postgres_multi_process_and_aligns_retention()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let config_path = dir.path().join("zinder.toml");
        std::fs::write(
            &config_path,
            format!(
                "[network]\nname = \"zcash-regtest\"\n[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n[storage]\ndata_dir = \"{}\"\n[query]\nepoch_pin_retention_seconds = 120\n",
                dir.path().display()
            ),
        )?;
        let load = |preset, readers_only| {
            let scope = crate::config::ConfigScope::serve(crate::cli::ConfigScopeArgs {
                preset: Some(preset),
                readers_only,
                full_blocks: false,
                data_dir: None,
                config_path: Some(config_path.clone()),
            });
            crate::config::prepare_supervision_plan_with_env(
                &scope,
                std::iter::empty::<(String, String)>(),
            )
        };
        let light = load(crate::cli::Preset::LightWallet, false)?;
        assert!(light.single_process);
        assert!(!light.query_listen_addr_explicit);
        assert_eq!(light.epoch_pin_retention_seconds, 120);

        let wallet = load(crate::cli::Preset::Wallet, false)?;
        assert!(wallet.single_process);
        assert!(!wallet.query_listen_addr_explicit);
        assert_eq!(wallet.epoch_pin_retention_seconds, 120);
        assert!(
            wallet
                .roles
                .iter()
                .all(|role| role.role != ServiceRole::Query)
        );

        let explorer = load(crate::cli::Preset::Explorer, false)?;
        assert!(!explorer.single_process);

        let readers_only = load(crate::cli::Preset::Wallet, true)?;
        assert!(!readers_only.single_process);

        // Explicit query.listen_addr keeps Query role enabled on both light-wallet and wallet.
        let explicit_cfg = dir.path().join("explicit.toml");
        std::fs::write(
            &explicit_cfg,
            format!(
                "[network]\nname = \"zcash-regtest\"\n[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n[storage]\ndata_dir = \"{}\"\n[query]\nlisten_addr = \"127.0.0.1:0\"\nepoch_pin_retention_seconds = 180\n",
                dir.path().display()
            ),
        )?;
        let wallet_explicit = crate::config::prepare_supervision_plan_with_env(
            &crate::config::ConfigScope::serve(crate::cli::ConfigScopeArgs {
                preset: Some(crate::cli::Preset::Wallet),
                readers_only: false,
                full_blocks: false,
                data_dir: None,
                config_path: Some(explicit_cfg),
            }),
            std::iter::empty::<(String, String)>(),
        )?;
        assert!(wallet_explicit.single_process);
        assert!(wallet_explicit.query_listen_addr_explicit);
        assert_eq!(wallet_explicit.epoch_pin_retention_seconds, 180);
        assert!(
            wallet_explicit
                .roles
                .iter()
                .any(|role| role.role == ServiceRole::Query)
        );

        let light_explicit = crate::config::prepare_supervision_plan_with_env(
            &crate::config::ConfigScope::serve(crate::cli::ConfigScopeArgs {
                preset: Some(crate::cli::Preset::LightWallet),
                readers_only: false,
                full_blocks: false,
                data_dir: None,
                config_path: Some(dir.path().join("explicit.toml")),
            }),
            std::iter::empty::<(String, String)>(),
        )?;
        assert!(light_explicit.single_process);
        assert!(light_explicit.query_listen_addr_explicit);
        assert_eq!(light_explicit.epoch_pin_retention_seconds, 180);
        assert!(
            light_explicit
                .roles
                .iter()
                .any(|role| role.role == ServiceRole::Query)
        );

        let postgres_cfg = dir.path().join("postgres.toml");
        std::fs::write(
            &postgres_cfg,
            "[network]\nname = \"zcash-regtest\"\n[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n[storage]\nengine = \"postgres\"\n[storage.postgres]\nread_url = \"postgres://user:pass@127.0.0.1:5432/zinder\"\n[wallet.postgres]\nread_url = \"postgres://user:pass@127.0.0.1:5432/zinder\"\n[storage.segment_store]\nbackend = \"fs\"\npath = \"/tmp/zinder-segments\"\n",
        )?;
        let postgres_readers = crate::config::prepare_supervision_plan_with_env(
            &crate::config::ConfigScope::serve(crate::cli::ConfigScopeArgs {
                preset: Some(crate::cli::Preset::Wallet),
                readers_only: true,
                full_blocks: false,
                data_dir: None,
                config_path: Some(postgres_cfg),
            }),
            std::iter::empty::<(String, String)>(),
        )?;
        assert!(!postgres_readers.single_process);

        let ingest_control_cfg = dir.path().join("ingest-control.toml");
        std::fs::write(
            &ingest_control_cfg,
            format!(
                "[network]\nname = \"zcash-regtest\"\n[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n[storage]\ndata_dir = \"{}\"\n[ingest_control]\nlisten_addr = \"127.0.0.1:0\"\n",
                dir.path().display()
            ),
        )?;
        let with_ingest_control = crate::config::prepare_supervision_plan_with_env(
            &crate::config::ConfigScope::serve(crate::cli::ConfigScopeArgs {
                preset: Some(crate::cli::Preset::LightWallet),
                readers_only: false,
                full_blocks: false,
                data_dir: None,
                config_path: Some(ingest_control_cfg),
            }),
            std::iter::empty::<(String, String)>(),
        )?;
        assert!(!with_ingest_control.single_process);

        let projector_control_cfg = dir.path().join("projector-control.toml");
        std::fs::write(
            &projector_control_cfg,
            format!(
                "[network]\nname = \"zcash-regtest\"\n[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n[storage]\ndata_dir = \"{}\"\n[projector_control]\nlisten_addr = \"127.0.0.1:0\"\n",
                dir.path().display()
            ),
        )?;
        let with_projector_control = crate::config::prepare_supervision_plan_with_env(
            &crate::config::ConfigScope::serve(crate::cli::ConfigScopeArgs {
                preset: Some(crate::cli::Preset::Wallet),
                readers_only: false,
                full_blocks: false,
                data_dir: None,
                config_path: Some(projector_control_cfg),
            }),
            std::iter::empty::<(String, String)>(),
        )?;
        assert!(!with_projector_control.single_process);

        Ok(())
    }
}
