//! Direct in-process canonical ingest startup for single-process `zinder serve`.
//!
//! Reuses the exact admission, following, mempool, and background-pass
//! primitives of [`super`], without binding a loopback `IngestControl` gRPC
//! listener or opening secondary `RocksDB` instances. Publishes immutable
//! [`CanonicalPrimaryShare`] epochs through `ArcSwap` and `tokio::sync::watch`,
//! runs primary-backed densification, spent-output recording, and verification
//! workers directly against [`CanonicalPrimaryShare`], and returns individual
//! task handles so the host [`zinder_runtime::SupervisedRuntime`] supervises
//! every background task by name.

use std::{path::PathBuf, sync::Arc, time::Duration};

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_core::NetworkUpgradeActivations;
use zinder_runtime::{ComposedReadiness, Readiness, ReadinessState, StartupPhase};
use zinder_source::{MempoolSource, NodeSource};
use zinder_store::{
    CanonicalBuildLock, CanonicalPrimaryShare, CanonicalReorgPolicy, CanonicalStoreError,
    DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS, MempoolEventRetentionConfig, SpentOutputResolver,
};

use crate::{
    CanonicalControlHandle, CanonicalStoreDamageSignal, DEFAULT_RUNTIME_MEMORY_METRICS_INTERVAL,
    HistoricalWorkGate, LiveMempoolOwner, MempoolRetentionSettings, SpentOutputRunWriteError,
    SpentOutputRunWriter, TreeStateDensificationConfig, TreeStateStrideWriter,
    TreeStateVerificationConfig, canonical_control_channel, follow_admitted_canonical_store,
    mempool_ready_channel, run_live_mempool_owner, run_mempool_retention,
    spawn_node_endpoint_monitor, spawn_runtime_memory_metrics_task,
    tree_state_verification::{PassSettings, damage_readiness_cause},
};

use super::{
    IngestCommandConfig, IngestConfigError, admit_node_endpoints, canonical_writer_config,
    connect_node_set, log_canonical_writer_start, resolve_wallet_serving_modifiers,
    spawn_upstream_health_probe_for, start_source_tip_wake, writer_readiness_for,
};

const WORKER_RETRY_BACKOFF: Duration = Duration::from_millis(50);
const WORKER_GATE_POLL_INTERVAL: Duration = Duration::from_secs(1);
const SPENT_OUTPUT_CAUGHT_UP_POLL_INTERVAL: Duration = Duration::from_secs(1);
const SPENT_OUTPUT_RETRY_INTERVAL: Duration = Duration::from_secs(10);
const SPENT_OUTPUT_REFUSED_BACKOFF: Duration = Duration::from_secs(1);

/// Handles returned once the in-process canonical primary store is admitted and
/// ready to serve reads directly with zero secondary `RocksDB` instances.
pub struct InProcessIngestRuntime {
    /// Cloneable handle granting snapshot-bounded reads and watch updates on
    /// the single primary canonical store.
    pub canonical_share: CanonicalPrimaryShare,
    /// In-process command channel to the canonical writer (used by mempool
    /// tasks and the optional in-process wallet projector).
    pub canonical_control: CanonicalControlHandle,
    /// Shared live mempool index owner.
    pub mempool_owner: LiveMempoolOwner,
    /// Shared canonical store damage signal recorded under the primary path.
    pub store_damage: CanonicalStoreDamageSignal,
    /// Shared mempool source handle.
    pub mempool_source: Arc<dyn MempoolSource>,
    /// Shared admitted upstream node source.
    pub node_source: Arc<dyn NodeSource>,
    /// Writer readiness state observed directly without gRPC polling.
    pub writer_readiness: ComposedReadiness,
    /// Canonical writer task handle (stops the process on unexpected exit).
    pub writer_task: JoinHandle<Result<(), IngestConfigError>>,
    /// Core background tasks to register with `SupervisedRuntime`.
    pub core_tasks: Vec<(&'static str, JoinHandle<()>)>,
    /// Optional capability background tasks whose exits remain isolated from
    /// wallet listener readiness per `ADR-0020`.
    pub optional_tasks: Vec<(&'static str, JoinHandle<()>)>,
}

fn apply_recorded_damage(
    store_damage: &CanonicalStoreDamageSignal,
    writer_readiness: &ComposedReadiness,
) {
    if let Some(damage) = store_damage.current() {
        tracing::error!(
            target: "zinder::ingest",
            event = "canonical_store_damage_recorded_on_startup",
            height = ?damage.height(),
            pool = ?damage.pool,
            "refusing to report canonical writer ready because recorded store damage exists"
        );
        let _ = writer_readiness.park_admission_unless_parked(ReadinessState::not_ready(
            damage_readiness_cause(damage),
        ));
    }
}

/// Admits the single canonical primary store and starts in-process ingest.
///
/// Enables direct epoch publication, spawns the writer, mempool, and
/// primary-backed background worker loops (zero secondary `RocksDB` instances),
/// and returns handles for supervision under the caller's single
/// [`zinder_runtime::SupervisedRuntime`].
///
/// Returns `Ok(None)` if `cancel` fires before store admission finishes.
#[expect(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "single in-process ingest startup function mirrors the supervised runtime task graph cleanly"
)]
pub async fn start_in_process_ingest(
    mut command_config: IngestCommandConfig,
    readiness: Readiness,
    max_snapshot_lifetime: Duration,
    epoch_retention: Duration,
    max_retained_epochs: usize,
    cancel: CancellationToken,
) -> Result<Option<InProcessIngestRuntime>, IngestConfigError> {
    let writer_readiness = writer_readiness_for(
        readiness,
        command_config.runtime_config.node.health.as_ref(),
        &cancel,
    );
    let storage_path_for_lock = command_config.runtime_config.storage_path.clone();
    let build_lock =
        tokio::task::spawn_blocking(move || CanonicalBuildLock::acquire(&storage_path_for_lock))
            .await
            .map_err(|join_error| {
                crate::CanonicalWriterError::from(CanonicalStoreError::ReaderInvalidated {
                    reason: format!("canonical build lock task panicked: {join_error}"),
                })
            })?
            .map_err(crate::CanonicalWriterError::from)?;
    let (nodes, node_switch) = connect_node_set(&command_config.runtime_config)?;
    let Some(admission) = cancel
        .run_until_cancelled(admit_node_endpoints(
            &command_config,
            nodes.clone(),
            node_switch,
            &writer_readiness,
            Some(&build_lock),
        ))
        .await
    else {
        return Ok(None);
    };
    let (network_upgrade_activations, node_failover) = admission?;
    let (node_failover, node_endpoint_monitor) = node_failover.unzip();

    resolve_wallet_serving_modifiers(&mut command_config);
    let canonical_reorg_policy =
        CanonicalReorgPolicy::new(command_config.runtime_config.reorg_window_blocks)
            .map_err(crate::CanonicalWriterError::from)?;
    let historical_work_gate = HistoricalWorkGate::new(writer_readiness.clone());
    let store_damage =
        CanonicalStoreDamageSignal::recorded_in(&command_config.runtime_config.storage_path);
    apply_recorded_damage(&store_damage, &writer_readiness);
    let mut writer_config =
        canonical_writer_config(&command_config, Arc::clone(&network_upgrade_activations));
    writer_config.follow.node_failover = node_failover;

    let (canonical_control, canonical_control_commands) = canonical_control_channel();
    let mempool = command_config.runtime_config.mempool;
    let mempool_owner = LiveMempoolOwner::with_reconciliation_batch_target_raw_transaction_bytes(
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
    let retention_settings = MempoolRetentionSettings {
        retention: mempool_retention,
        budget: command_config.retention.mempool_step_budget(),
        check_interval: command_config.retention.mempool_check_interval(),
    };

    log_canonical_writer_start(&command_config, &writer_config);
    let store = match cancel
        .run_until_cancelled(crate::writer::admit_canonical_store_with_lock(
            &nodes,
            Arc::clone(&network_upgrade_activations),
            &writer_config,
            &writer_readiness,
            &cancel,
            &build_lock,
        ))
        .await
    {
        Some(Ok(mut store)) => {
            let (store, canonical_share) = tokio::task::spawn_blocking(move || {
                let share = store.enable_primary_publication_with_retention(
                    max_snapshot_lifetime,
                    epoch_retention,
                    max_retained_epochs,
                )?;
                Ok::<_, CanonicalStoreError>((store, share))
            })
            .await
            .map_err(|join_error| {
                crate::CanonicalWriterError::from(CanonicalStoreError::ReaderInvalidated {
                    reason: format!("primary publication init task panicked: {join_error}"),
                })
            })?
            .map_err(crate::CanonicalWriterError::from)?;
            let node_source: Arc<dyn NodeSource> = Arc::new(nodes.clone());
            let mut core_tasks = Vec::new();
            let mut optional_tasks = Vec::new();

            if let Some(handle) = spawn_upstream_health_probe_for(
                &command_config,
                &nodes,
                writer_readiness.clone(),
                cancel.clone(),
            ) {
                core_tasks.push(("upstream-health-probe", handle));
            }
            core_tasks.push((
                "runtime-memory-metrics",
                spawn_runtime_memory_metrics_task(
                    DEFAULT_RUNTIME_MEMORY_METRICS_INTERVAL,
                    cancel.clone(),
                ),
            ));
            core_tasks.push((
                "mempool-owner",
                tokio::spawn(run_live_mempool_owner(
                    Arc::clone(&mempool_source),
                    canonical_control.clone(),
                    mempool_owner.clone(),
                    mempool_ready_signal,
                    cancel.clone(),
                )),
            ));
            core_tasks.push((
                "mempool-retention",
                tokio::spawn(run_mempool_retention(
                    canonical_control.clone(),
                    mempool_owner.clone(),
                    retention_settings,
                    cancel.clone(),
                )),
            ));
            if let Some(monitor) = node_endpoint_monitor
                && let Some(admitted) = store.network_upgrade_activations()
            {
                core_tasks.push((
                    "node-endpoint-monitor",
                    spawn_node_endpoint_monitor(
                        monitor,
                        Arc::new(admitted.clone()),
                        cancel.clone(),
                    ),
                ));
            }
            if command_config.tree_state_densification.enabled {
                optional_tasks.push((
                    "tree-state-densification",
                    spawn_in_process_tree_state_densification(
                        canonical_share.clone(),
                        canonical_control.clone(),
                        Arc::clone(&network_upgrade_activations),
                        command_config.tree_state_densification,
                        command_config.runtime_config.storage_path.clone(),
                        historical_work_gate.clone(),
                        cancel.clone(),
                    ),
                ));
            }
            if command_config.spent_output_recording_enabled {
                optional_tasks.push((
                    "spent-output-recording",
                    spawn_in_process_spent_output_recording(
                        canonical_share.clone(),
                        canonical_control.clone(),
                        historical_work_gate.clone(),
                        cancel.clone(),
                    ),
                ));
            }
            if command_config.tree_state_verification.enabled {
                optional_tasks.push((
                    "tree-state-verification",
                    spawn_in_process_tree_state_verification(
                        canonical_share.clone(),
                        Arc::clone(&network_upgrade_activations),
                        command_config.tree_state_verification,
                        command_config.runtime_config.storage_path.clone(),
                        store_damage.clone(),
                        historical_work_gate,
                        cancel.clone(),
                    ),
                ));
            }
            let _ = canonical_reorg_policy;

            let source_tip_subscription = start_source_tip_wake(
                &command_config.runtime_config.node,
                &mut writer_config.follow,
                &cancel,
            );
            let follow_cancel = cancel.clone();
            let follow_readiness = writer_readiness.clone();
            let writer_task = tokio::spawn(async move {
                let _build_lock = build_lock;
                let outcome = follow_admitted_canonical_store(
                    store,
                    &nodes,
                    writer_config.follow,
                    &follow_readiness,
                    &follow_cancel,
                    Some(canonical_control_commands),
                )
                .await;
                if let Some(subscription) = source_tip_subscription {
                    subscription.abort();
                }
                match outcome {
                    Ok(_) | Err(crate::CanonicalWriterError::Cancelled) => Ok(()),
                    Err(error) => Err(error.into()),
                }
            });

            StartupPhase::Ready.start().complete();
            return Ok(Some(InProcessIngestRuntime {
                canonical_share,
                canonical_control,
                mempool_owner,
                store_damage,
                mempool_source,
                node_source,
                writer_readiness,
                writer_task,
                core_tasks,
                optional_tasks,
            }));
        }
        Some(Err(crate::CanonicalWriterError::Cancelled)) | None => return Ok(None),
        Some(Err(error)) => return Err(error.into()),
    };
    #[expect(unreachable_code, reason = "all match arms return explicitly")]
    let _ = store;
}

fn is_retryable_snapshot_error(error: &CanonicalStoreError) -> bool {
    matches!(
        error,
        CanonicalStoreError::ReaderInvalidated { .. } | CanonicalStoreError::SnapshotExpired { .. }
    )
}

async fn sleep_or_cancel(cancel: &CancellationToken, duration: Duration) -> bool {
    tokio::select! {
        biased;
        () = cancel.cancelled() => true,
        () = tokio::time::sleep(duration) => false,
    }
}

async fn wait_for_gate_or_cancel(
    gate: &HistoricalWorkGate,
    allow_while_closed: impl Fn() -> bool,
    cancel: &CancellationToken,
) -> bool {
    loop {
        if cancel.is_cancelled() {
            return true;
        }
        if gate.record_open_metric() || allow_while_closed() {
            return false;
        }
        if sleep_or_cancel(cancel, WORKER_GATE_POLL_INTERVAL).await {
            return true;
        }
    }
}

/// Spawns a primary-backed tree-state densification worker that opens zero
/// secondary `RocksDB` instances.
#[expect(
    clippy::too_many_arguments,
    reason = "delegating wrapper mirrors the explicit runtime dependencies of the shared pass"
)]
pub fn spawn_in_process_tree_state_densification<W: TreeStateStrideWriter>(
    canonical: CanonicalPrimaryShare,
    writer: W,
    activations: Arc<NetworkUpgradeActivations>,
    config: TreeStateDensificationConfig,
    canonical_primary_path: PathBuf,
    historical_work_gate: HistoricalWorkGate,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(
        crate::tree_state_densification::run_primary_tree_state_densification(
            canonical,
            canonical_primary_path,
            writer,
            activations,
            config,
            historical_work_gate,
            cancel,
        ),
    )
}

/// Spawns a primary-backed spent-output recording worker that opens zero
/// secondary `RocksDB` instances.
#[expect(
    clippy::too_many_lines,
    reason = "single background loop keeps gate checks, snapshot resolution, commit backoff, and cancellation together"
)]
pub fn spawn_in_process_spent_output_recording<W: SpentOutputRunWriter>(
    canonical: CanonicalPrimaryShare,
    writer: W,
    historical_work_gate: HistoricalWorkGate,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut resolver = SpentOutputResolver::new(DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS);
        loop {
            if wait_for_gate_or_cancel(&historical_work_gate, || false, &cancel).await {
                return;
            }
            let snap = canonical.current_snapshot();
            let (returned_resolver, step) = tokio::task::spawn_blocking(move || {
                let outcome =
                    (|| -> Result<Option<zinder_store::SpentOutputRun>, CanonicalStoreError> {
                        let _ = snap.spent_output_recorded_through()?;
                        let Some(range) = snap.next_spent_output_unrecorded_range()? else {
                            return Ok(None);
                        };
                        let run = snap.resolve_spent_output_run(&mut resolver, range)?;
                        Ok(Some(run))
                    })();
                (resolver, outcome)
            })
            .await
            .unwrap_or_else(|_| {
                (
                    SpentOutputResolver::new(DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS),
                    Err(CanonicalStoreError::ReaderInvalidated {
                        reason: "in-process spent-output worker task panicked".to_owned(),
                    }),
                )
            });
            resolver = returned_resolver;

            match step {
                Ok(Some(run)) => {
                    let committed = tokio::select! {
                        biased;
                        () = cancel.cancelled() => return,
                        outcome = writer.commit_spent_outputs(run) => outcome,
                    };
                    match committed {
                        Ok(_) => {}
                        Err(SpentOutputRunWriteError::Refused { reason }) => {
                            tracing::debug!(
                                target: "zinder::ingest",
                                event = "in_process_spent_output_refused",
                                reason = %reason,
                                "spent-output run refused; backing off"
                            );
                            if sleep_or_cancel(&cancel, SPENT_OUTPUT_REFUSED_BACKOFF).await {
                                return;
                            }
                        }
                        Err(SpentOutputRunWriteError::Unavailable { reason }) => {
                            tracing::debug!(
                                target: "zinder::ingest",
                                event = "in_process_spent_output_retry",
                                reason = %reason,
                                retry_interval_seconds = SPENT_OUTPUT_RETRY_INTERVAL.as_secs(),
                                "retrying spent-output run commit"
                            );
                            if sleep_or_cancel(&cancel, SPENT_OUTPUT_RETRY_INTERVAL).await {
                                return;
                            }
                        }
                    }
                }
                Ok(None) => {
                    if sleep_or_cancel(&cancel, SPENT_OUTPUT_CAUGHT_UP_POLL_INTERVAL).await {
                        return;
                    }
                }
                Err(error) if is_retryable_snapshot_error(&error) => {
                    if sleep_or_cancel(&cancel, WORKER_RETRY_BACKOFF).await {
                        return;
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        target: "zinder::ingest",
                        event = "in_process_spent_output_failed",
                        error = %error,
                        retry_interval_seconds = SPENT_OUTPUT_RETRY_INTERVAL.as_secs(),
                        "in-process spent-output recording step failed; retrying"
                    );
                    if sleep_or_cancel(&cancel, SPENT_OUTPUT_RETRY_INTERVAL).await {
                        return;
                    }
                }
            }
        }
    })
}

/// Spawns a primary-backed tree-state verification worker that opens zero
/// secondary `RocksDB` instances, persists detected damage to the watermark
/// file, and parks admission on the gate's readiness.
#[must_use]
#[expect(
    clippy::too_many_arguments,
    reason = "delegating wrapper mirrors the explicit runtime dependencies of the shared pass"
)]
pub fn spawn_in_process_tree_state_verification(
    canonical: CanonicalPrimaryShare,
    activations: Arc<NetworkUpgradeActivations>,
    config: TreeStateVerificationConfig,
    canonical_primary_path: PathBuf,
    store_damage: CanonicalStoreDamageSignal,
    historical_work_gate: HistoricalWorkGate,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    let settings = PassSettings {
        network_upgrade_activations: activations,
        gate: historical_work_gate,
        store_damage,
        config,
    };
    tokio::spawn(
        crate::tree_state_verification::run_primary_tree_state_verification(
            canonical,
            canonical_primary_path,
            settings,
            cancel,
        ),
    )
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use tokio_util::sync::CancellationToken;
    use zinder_canonical_facts::{
        CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
        CanonicalTransactionFacts, SerializedBytesDigest, encode_canonical_block_replay,
    };
    use zinder_core::{
        BlockHash, BlockHeaderArtifact, BlockHeight, BlockId, ChainTipMetadata,
        CommitmentTreeCheckpoint, CommitmentTreeFrontier, CommitmentTreeFrontiers, CompactBlock,
        CompactChainMetadata, LockTime, Network, PrivacyShape, ShieldedProtocol,
        TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
        TransactionPublicFacts, TransactionVersion, UnixTimestampMillis, UnsupportedSection,
    };
    use zinder_runtime::{ComposedReadiness, IngestPhase, Readiness, ReadinessState};
    use zinder_store::{
        CanonicalBaselinePublication, CanonicalBuildBlock, CanonicalReorgPolicy,
        CanonicalStoreBuildPlan, RawBlobRetention, RocksDbCanonicalBuilder, RocksDbResourceBudget,
    };

    use super::{
        apply_recorded_damage, spawn_in_process_spent_output_recording,
        spawn_in_process_tree_state_densification, spawn_in_process_tree_state_verification,
    };
    use crate::{
        CanonicalStoreDamage, CanonicalStoreDamageSignal, HistoricalWorkGate,
        TreeStateDensificationConfig, TreeStateVerificationConfig, canonical_control_channel,
    };

    #[test]
    fn recorded_damage_marks_writer_readiness_not_ready() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = tempfile::TempDir::new()?;
        let readiness = Readiness::new(ReadinessState::ready(Some(5)));
        let composed = ComposedReadiness::new(readiness.clone(), &[]);
        composed.publish_admission(ReadinessState::ready(Some(5)));
        let clean = CanonicalStoreDamageSignal::recorded_in(dir.path());
        apply_recorded_damage(&clean, &composed);
        assert!(readiness.report().is_ready);

        let damaged = CanonicalStoreDamageSignal::recorded_in(dir.path());
        damaged.report(CanonicalStoreDamage::UNKNOWN);
        apply_recorded_damage(&damaged, &composed);
        let report = readiness.report();
        assert!(!report.is_ready);
        assert!(matches!(
            report.cause,
            zinder_runtime::ReadinessCause::CanonicalStoreDamaged { .. }
        ));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end test seeds a canonical store and exercises all three primary-backed workers through cancellation"
    )]
    async fn in_process_workers_run_on_primary_without_secondaries_and_stop_on_cancel()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let height = BlockHeight::new(1);
        let block_hash = BlockHash::from_bytes([0x11; 32]);
        let parent_hash = Network::ZcashRegtest.genesis_hash();
        let block_id = BlockId::new(height, block_hash);
        let tx = CanonicalTransactionFacts {
            public_facts: TransactionPublicFacts {
                transaction_id: TransactionId::from_bytes([0x11; 32]),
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
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[0x11]),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
            transparent_inputs: Vec::new(),
            transparent_outputs: Vec::new(),
            lockbox_deposits: Vec::new(),
            post_quantum_inputs: Vec::new(),
        };
        let facts = CanonicalBlockFacts {
            block_header: BlockHeaderArtifact::new(
                height,
                block_hash,
                parent_hash,
                [0; 32],
                [0; 32],
                1,
                0,
                [0; 32],
                0,
                0,
            ),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
                &block_hash.as_bytes(),
            ),
            transactions: vec![tx],
        };
        let replay_envelope = encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
        let checkpoint = CommitmentTreeCheckpoint::new(
            block_id,
            1,
            CommitmentTreeFrontiers::from_validated_parts(
                Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Sapling)),
                None,
                None,
            )?,
        );
        let block = CanonicalBuildBlock {
            proof_input: None,
            facts,
            replay_envelope,
            compact_block: CompactBlock::empty(
                block_id,
                parent_hash,
                1,
                CompactChainMetadata {
                    sapling_commitment_tree_size: 0,
                    orchard_commitment_tree_size: 0,
                    ironwood_commitment_tree_size: 0,
                },
            ),
            tip_metadata: ChainTipMetadata::empty(),
            tree_state_checkpoint: Some(checkpoint.clone()),
            transaction_blobs: Vec::new(),
            block_blob: None,
        };
        let plan = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            block_id,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(2)?,
        )?;
        let mut builder = RocksDbCanonicalBuilder::create_fresh(
            dir.path().join("canonical"),
            plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        builder.bulk_load_blocks(&activations, [Ok::<_, std::convert::Infallible>(block)])?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&checkpoint)?;
        let validated = builder.prepare_cold_certified_publication()?;
        let pub_req = validated.prepare_baseline(CanonicalBaselinePublication::new(
            block_id,
            UnixTimestampMillis::new(1),
        ))?;
        let mut store = validated.publish_baseline(pub_req)?;
        let share = store.enable_primary_publication(Duration::from_secs(30))?;

        let (control, _rx) = canonical_control_channel();
        let canonical_path = dir.path().join("canonical");
        let damage = CanonicalStoreDamageSignal::recorded_in(&canonical_path);
        let readiness = Readiness::new(ReadinessState::starting());
        let writer_readiness = ComposedReadiness::new(readiness.clone(), &[]);
        writer_readiness.publish_admission(
            ReadinessState::ready(Some(1)).with_phase(IngestPhase::FollowingTip),
        );
        let gate = HistoricalWorkGate::new(writer_readiness.clone());
        let cancel = CancellationToken::new();
        let activations = Arc::new(activations);

        let dens = spawn_in_process_tree_state_densification(
            share.clone(),
            control.clone(),
            Arc::clone(&activations),
            TreeStateDensificationConfig::default(),
            canonical_path.clone(),
            gate.clone(),
            cancel.clone(),
        );
        let spent = spawn_in_process_spent_output_recording(
            share.clone(),
            control,
            gate.clone(),
            cancel.clone(),
        );
        let verify = spawn_in_process_tree_state_verification(
            share.clone(),
            Arc::clone(&activations),
            TreeStateVerificationConfig::default(),
            canonical_path.clone(),
            damage.clone(),
            gate.clone(),
            cancel.clone(),
        );

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(damage.current().is_none());
        assert!(readiness.report().is_ready);
        cancel.cancel();
        dens.await?;
        spent.await?;
        verify.await?;

        // An Absent row recorded as damaged must remain damaged and persist.
        let missing_damage =
            crate::CanonicalStoreDamage::from(&zinder_store::TreeStateCheckpointMismatch {
                height: BlockHeight::new(99),
                kind: zinder_store::TreeStateCheckpointMismatchKind::Row,
                pool: None,
                reason: "seed missing damaged row".to_owned(),
            });
        let manifest_sha256 = store.ready_evidence().construction_manifest_sha256;
        crate::tree_state_verification::WatermarkFile::new(&canonical_path, manifest_sha256)
            .write(BlockHeight::new(99), Some(missing_damage), None)?;
        let damage = CanonicalStoreDamageSignal::recorded_in(&canonical_path);
        let recheck_cancel = CancellationToken::new();
        let recheck = spawn_in_process_tree_state_verification(
            share,
            activations,
            TreeStateVerificationConfig::default(),
            canonical_path.clone(),
            damage.clone(),
            gate,
            recheck_cancel.clone(),
        );
        tokio::time::timeout(Duration::from_secs(5), recheck).await??;
        assert_eq!(
            damage
                .current()
                .and_then(crate::CanonicalStoreDamage::height),
            Some(BlockHeight::new(99))
        );
        assert!(!readiness.report().is_ready);
        assert!(matches!(
            readiness.report().cause,
            zinder_runtime::ReadinessCause::CanonicalStoreDamaged { .. }
        ));
        let reloaded = CanonicalStoreDamageSignal::recorded_in(&canonical_path);
        assert_eq!(
            reloaded
                .current()
                .and_then(crate::CanonicalStoreDamage::height),
            Some(BlockHeight::new(99))
        );
        drop(store);
        Ok(())
    }
}
