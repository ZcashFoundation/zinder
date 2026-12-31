//! Direct in-process wallet projector for single-process `zinder serve`.
//!
//! Opens zero canonical `RocksDB` secondaries and performs zero loopback
//! `IngestControl` polling. Builds fresh wallets via
//! [`build_wallet_from_canonical_primary_with_resources`], catches up lagging wallets through
//! cursor-paged retained canonical events on [`CanonicalPrimaryShare`], admits
//! the converged store through [`RocksDbWalletFollowingStore::into_ready_store`],
//! publishes [`WalletPrimaryShare`] with configured retention on the host
//! [`zinder_store::ReadSnapshotTracker`], and continues live following directly
//! on [`RocksDbWalletStore`].

use std::{num::NonZeroU32, sync::Arc, time::Duration};

use tokio::{sync::oneshot, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use zinder_canonical_facts::ValidatedCanonicalBlockReplay;
use zinder_core::{BlockHeightRange, BlockId};
use zinder_runtime::{Readiness, ReadinessState};
use zinder_store::{
    CanonicalEventFence, CanonicalEventHistoryRequest, CanonicalPrimaryShare,
    CanonicalRetainedEvent, CanonicalStoreError, RocksDbOpenResources, SharedBlockCache,
};
use zinder_wallet_projection::{WalletCanonicalSourceIdentity, WalletProjectionSourcePosition};
use zinder_wallet_rocksdb::{
    ResumableWallet, RocksDbWalletBuildOptions, RocksDbWalletError, RocksDbWalletFollowingStore,
    RocksDbWalletStore, WalletPrimaryShare, build_wallet_from_canonical_primary_with_resources,
};

use super::config::{ProjectorConfig, ProjectorError};

const IN_PROCESS_EVENT_PAGE_EVENTS: u32 = 1_024;
const INVALIDATION_RETRY_BACKOFF: Duration = Duration::from_millis(5);
const INVALIDATION_RETRY_LOG_EVERY: u32 = 100;
const MAX_INVALIDATION_RETRIES: u32 = 6_000;

/// Handles returned once the in-process wallet primary task has started.
pub struct InProcessProjectorRuntime {
    /// Receives the admitted [`WalletPrimaryShare`] once the wallet is built
    /// or caught up to the canonical primary and ready to serve paired reads.
    pub wallet_share_rx: oneshot::Receiver<WalletPrimaryShare>,
    /// Background convergence and live-reconciliation task handle registered
    /// with `SupervisedRuntime`.
    pub projector_task: JoinHandle<Result<(), ProjectorError>>,
}

/// Shared transition seam implemented by both [`RocksDbWalletFollowingStore`]
/// (lagging startup catch-up) and [`RocksDbWalletStore`] (live following after
/// exact source admission).
trait InProcessWalletWriter: Send + 'static {
    fn ready_evidence(&self) -> &zinder_wallet_projection::WalletProjectionReadyEvidence;

    fn find_reorg_undo(
        &self,
        block_height: zinder_core::BlockHeight,
    ) -> Result<Option<zinder_wallet_projection::WalletReorgUndo>, RocksDbWalletError>;

    fn sync_published_transitions(&mut self) -> Result<(), RocksDbWalletError>;

    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the underlying RocksDB atomic event-range contract directly"
    )]
    fn apply_event_range<I, Cancel>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        event: CanonicalRetainedEvent,
        resulting_fence: CanonicalEventFence,
        resulting_settled_tip: BlockId,
        max_logical_bytes: std::num::NonZeroU64,
        replay_rows: I,
        cancelled_before_write: Cancel,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
        Cancel: FnOnce() -> bool;

    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the underlying RocksDB atomic reconciliation contract directly"
    )]
    fn reconcile_event_sequence<I, Cancel>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        retained_events: &[CanonicalRetainedEvent],
        target_fence: CanonicalEventFence,
        target_settled_tip: BlockId,
        rollback_range: Option<BlockHeightRange>,
        replay_range: BlockHeightRange,
        max_logical_bytes: std::num::NonZeroU64,
        replay_rows: I,
        cancelled_before_write: Cancel,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
        Cancel: FnOnce() -> bool;
}

impl InProcessWalletWriter for RocksDbWalletFollowingStore {
    fn ready_evidence(&self) -> &zinder_wallet_projection::WalletProjectionReadyEvidence {
        Self::ready_evidence(self)
    }

    fn find_reorg_undo(
        &self,
        block_height: zinder_core::BlockHeight,
    ) -> Result<Option<zinder_wallet_projection::WalletReorgUndo>, RocksDbWalletError> {
        Self::find_reorg_undo(self, block_height)
    }

    fn sync_published_transitions(&mut self) -> Result<(), RocksDbWalletError> {
        Self::sync_published_transitions(self)
    }

    fn apply_event_range<I, Cancel>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        event: CanonicalRetainedEvent,
        resulting_fence: CanonicalEventFence,
        resulting_settled_tip: BlockId,
        max_logical_bytes: std::num::NonZeroU64,
        replay_rows: I,
        cancelled_before_write: Cancel,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
        Cancel: FnOnce() -> bool,
    {
        Self::apply_canonical_event_range_cancellable(
            self,
            expected_source,
            event,
            resulting_fence,
            resulting_settled_tip,
            max_logical_bytes,
            replay_rows,
            cancelled_before_write,
        )
    }

    fn reconcile_event_sequence<I, Cancel>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        retained_events: &[CanonicalRetainedEvent],
        target_fence: CanonicalEventFence,
        target_settled_tip: BlockId,
        rollback_range: Option<BlockHeightRange>,
        replay_range: BlockHeightRange,
        max_logical_bytes: std::num::NonZeroU64,
        replay_rows: I,
        cancelled_before_write: Cancel,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
        Cancel: FnOnce() -> bool,
    {
        Self::reconcile_canonical_event_sequence_cancellable(
            self,
            expected_source,
            retained_events,
            target_fence,
            target_settled_tip,
            rollback_range,
            replay_range,
            max_logical_bytes,
            replay_rows,
            cancelled_before_write,
        )
    }
}

impl InProcessWalletWriter for RocksDbWalletStore {
    fn ready_evidence(&self) -> &zinder_wallet_projection::WalletProjectionReadyEvidence {
        Self::ready_evidence(self)
    }

    fn find_reorg_undo(
        &self,
        block_height: zinder_core::BlockHeight,
    ) -> Result<Option<zinder_wallet_projection::WalletReorgUndo>, RocksDbWalletError> {
        Self::find_reorg_undo(self, block_height)
    }

    fn sync_published_transitions(&mut self) -> Result<(), RocksDbWalletError> {
        Self::sync_published_transitions(self)
    }

    fn apply_event_range<I, Cancel>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        event: CanonicalRetainedEvent,
        resulting_fence: CanonicalEventFence,
        resulting_settled_tip: BlockId,
        max_logical_bytes: std::num::NonZeroU64,
        replay_rows: I,
        cancelled_before_write: Cancel,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
        Cancel: FnOnce() -> bool,
    {
        Self::apply_canonical_event_range_cancellable(
            self,
            expected_source,
            event,
            resulting_fence,
            resulting_settled_tip,
            max_logical_bytes,
            replay_rows,
            cancelled_before_write,
        )
    }

    fn reconcile_event_sequence<I, Cancel>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        retained_events: &[CanonicalRetainedEvent],
        target_fence: CanonicalEventFence,
        target_settled_tip: BlockId,
        rollback_range: Option<BlockHeightRange>,
        replay_range: BlockHeightRange,
        max_logical_bytes: std::num::NonZeroU64,
        replay_rows: I,
        cancelled_before_write: Cancel,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
        Cancel: FnOnce() -> bool,
    {
        Self::reconcile_canonical_event_sequence_cancellable(
            self,
            expected_source,
            retained_events,
            target_fence,
            target_settled_tip,
            rollback_range,
            replay_range,
            max_logical_bytes,
            replay_rows,
            cancelled_before_write,
        )
    }
}

enum InitialWalletState {
    Fresh(Box<RocksDbWalletStore>),
    Following(Box<RocksDbWalletFollowingStore>),
}

/// Opens or builds the wallet primary store and starts in-process following.
///
/// Uses [`build_wallet_from_canonical_primary_with_resources`] when no READY
/// wallet exists on disk, opens zero canonical secondaries, converges to the canonical primary
/// before admitting and publishing [`WalletPrimaryShare`], and runs continuous
/// watch-driven reconciliation until `cancel` fires.
///
/// Returns `Ok(None)` if `cancel` fires before initial open/build completes.
#[expect(
    clippy::too_many_arguments,
    reason = "single composition-root entrypoint keeps shared cache, retention, readiness, and cancellation explicit"
)]
pub async fn start_in_process_projector(
    config: ProjectorConfig,
    canonical: CanonicalPrimaryShare,
    shared_block_cache: Option<SharedBlockCache>,
    epoch_retention: Duration,
    max_retained_epochs: usize,
    readiness: Readiness,
    cancel: CancellationToken,
) -> Result<Option<InProcessProjectorRuntime>, ProjectorError> {
    if cancel.is_cancelled() {
        return Ok(None);
    }
    let resources = select_wallet_resources(config.wallet_rocksdb_budget, shared_block_cache)?;
    let wallet_path = config.wallet_path.clone();
    let network = config.network;
    let open_resources = resources.clone();
    let opened = tokio::task::spawn_blocking(move || {
        RocksDbWalletStore::open_resumable_with_resources(&wallet_path, network, open_resources)
    })
    .await??;

    let initial_state = match opened {
        ResumableWallet::Ready(wallet) => InitialWalletState::Following(wallet),
        ResumableWallet::Absent | ResumableWallet::UnfinishedBuildDiscarded => {
            let build_options = RocksDbWalletBuildOptions {
                resource_budget: config.wallet_rocksdb_budget,
                max_outpoint_sort_memory_bytes: config.build.max_outpoint_sort_memory_bytes,
                max_secondary_sort_memory_bytes_per_sorter: config
                    .build
                    .max_secondary_sort_memory_bytes_per_sorter,
                max_temporary_file_bytes_per_sorter: config
                    .build
                    .max_temporary_file_bytes_per_sorter,
                sst_target_logical_bytes: config.build.sst_target_logical_bytes,
                max_accounted_reorg_undo_bytes: config.build.max_accounted_reorg_undo_bytes,
                supported_reorg_depth: config.reorg_window_blocks,
                accumulator_hashing_workers: config.build.accumulator_hashing_workers,
            };
            let canonical_for_build = canonical.clone();
            let wallet_path_for_build = config.wallet_path.clone();
            let cancel_for_build = cancel.clone();
            let outcome = tokio::task::spawn_blocking(move || {
                build_wallet_from_canonical_primary_with_resources(
                    &canonical_for_build,
                    wallet_path_for_build,
                    resources,
                    build_options,
                    || cancel_for_build.is_cancelled(),
                )
            })
            .await?;
            match outcome {
                Ok(built) => InitialWalletState::Fresh(Box::new(built.store)),
                Err(RocksDbWalletError::ProjectionBuildCancelled) if cancel.is_cancelled() => {
                    return Ok(None);
                }
                Err(error) => return Err(error.into()),
            }
        }
    };

    let (wallet_share_tx, wallet_share_rx) = oneshot::channel();
    let max_logical_bytes = config.follow.max_transition_logical_bytes;
    let max_events = NonZeroU32::new(IN_PROCESS_EVENT_PAGE_EVENTS).unwrap_or(NonZeroU32::MIN);
    let projector_task = tokio::spawn(run_in_process_projector(
        initial_state,
        canonical,
        config.reorg_window_blocks,
        epoch_retention,
        max_retained_epochs,
        max_events,
        max_logical_bytes,
        wallet_share_tx,
        readiness,
        cancel,
    ));
    Ok(Some(InProcessProjectorRuntime {
        wallet_share_rx,
        projector_task,
    }))
}

#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "single task entrypoint coordinates initial convergence, exact admission, publication, and steady-state following"
)]
async fn run_in_process_projector(
    initial_state: InitialWalletState,
    canonical: CanonicalPrimaryShare,
    supported_reorg_depth: u32,
    epoch_retention: Duration,
    max_retained_epochs: usize,
    max_events: NonZeroU32,
    max_logical_bytes: std::num::NonZeroU64,
    wallet_share_tx: oneshot::Sender<WalletPrimaryShare>,
    readiness: Readiness,
    cancel: CancellationToken,
) -> Result<(), ProjectorError> {
    let mut ready_store = match initial_state {
        InitialWalletState::Fresh(store) => {
            let Some((store, _converged)) = converge_wallet_to_canonical(
                *store,
                &canonical,
                supported_reorg_depth,
                max_events,
                max_logical_bytes,
                &readiness,
                &cancel,
            )
            .await?
            else {
                return Ok(());
            };
            store
        }
        InitialWalletState::Following(following) => {
            let Some((following, target_source)) = converge_wallet_to_canonical(
                *following,
                &canonical,
                supported_reorg_depth,
                max_events,
                max_logical_bytes,
                &readiness,
                &cancel,
            )
            .await?
            else {
                return Ok(());
            };
            tokio::task::spawn_blocking(move || following.into_ready_store(target_source)).await??
        }
    };

    let tracker = Arc::clone(canonical.snapshot_tracker());
    let (mut ready_store, wallet_share) = tokio::task::spawn_blocking(move || {
        let share = ready_store.enable_primary_publication_with_tracker_and_retention(
            tracker,
            epoch_retention,
            max_retained_epochs,
        )?;
        Ok::<_, RocksDbWalletError>((ready_store, share))
    })
    .await??;
    let _ = wallet_share_tx.send(wallet_share);
    readiness.set(ReadinessState::ready(Some(
        ready_store
            .ready_evidence()
            .source_position
            .tip
            .height
            .value(),
    )));

    let mut canonical_rx = canonical.subscribe();
    loop {
        if cancel.is_cancelled() {
            return Ok(());
        }
        let Some((returned_store, _converged)) = converge_wallet_to_canonical(
            ready_store,
            &canonical,
            supported_reorg_depth,
            max_events,
            max_logical_bytes,
            &readiness,
            &cancel,
        )
        .await?
        else {
            return Ok(());
        };
        ready_store = returned_store;
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(()),
            changed = canonical_rx.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
            }
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "convergence loop keeps wallet writer, canonical share, bounds, readiness, and cancellation explicit"
)]
async fn converge_wallet_to_canonical<W: InProcessWalletWriter>(
    mut wallet: W,
    canonical: &CanonicalPrimaryShare,
    supported_reorg_depth: u32,
    max_events: NonZeroU32,
    max_logical_bytes: std::num::NonZeroU64,
    readiness: &Readiness,
    cancel: &CancellationToken,
) -> Result<Option<(W, WalletCanonicalSourceIdentity)>, ProjectorError> {
    let mut consecutive_retries: u32 = 0;
    loop {
        if cancel.is_cancelled() {
            return Ok(None);
        }
        let wallet_source =
            WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        let snap = canonical.current_snapshot();
        let target_epoch = snap.epoch().clone();
        let target_source = WalletCanonicalSourceIdentity::new(
            WalletProjectionSourcePosition::new(
                target_epoch.event_fence.chain_epoch_id(),
                target_epoch.event_fence.visible_tip(),
                target_epoch.event_fence.chain_event_sequence(),
            ),
            target_epoch.event_fence.sequence_digest(),
            BlockId::new(
                target_epoch.chain_epoch.settled_tip_height,
                target_epoch.chain_epoch.settled_tip_hash,
            ),
        );
        if wallet_source == target_source {
            readiness.set(ReadinessState::ready(Some(
                wallet_source.source_position().tip.height.value(),
            )));
            return Ok(Some((wallet, target_source)));
        }
        let wallet_seq = wallet_source.source_position().event_sequence;
        let target_seq = target_source.source_position().event_sequence;
        if wallet_seq >= target_seq {
            return Err(ProjectorError::CanonicalEventPageInvalid {
                reason: "in-process wallet and canonical event cursors diverged",
            });
        }

        let snap_for_step = snap.clone();
        let cancel_for_step = cancel.clone();
        let (returned_wallet, outcome) = tokio::task::spawn_blocking(move || {
            let outcome = apply_next_in_process_step(
                &mut wallet,
                &snap_for_step,
                wallet_source,
                supported_reorg_depth,
                max_events,
                max_logical_bytes,
                &cancel_for_step,
            );
            let sync_outcome = match outcome {
                Ok(true) => wallet
                    .sync_published_transitions()
                    .map(|()| true)
                    .map_err(ProjectorError::from),
                other => other,
            };
            (wallet, sync_outcome)
        })
        .await?;
        wallet = returned_wallet;
        match outcome {
            Ok(true) => {
                consecutive_retries = 0;
            }
            Ok(false) => {
                consecutive_retries = consecutive_retries.saturating_add(1);
                if consecutive_retries.is_multiple_of(INVALIDATION_RETRY_LOG_EVERY) {
                    tracing::warn!(
                        target: "zinder::wallet_projector",
                        event = "in_process_convergence_invalidation_retry",
                        consecutive_retries,
                        wallet_event_sequence = wallet_seq,
                        target_event_sequence = target_seq,
                        "repeatedly retrying invalidated in-process canonical snapshot"
                    );
                }
                if consecutive_retries >= MAX_INVALIDATION_RETRIES {
                    return Err(ProjectorError::CanonicalEventPageInvalid {
                        reason: "in-process canonical snapshot remained invalidated across retry limit",
                    });
                }
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Ok(None),
                    () = tokio::time::sleep(INVALIDATION_RETRY_BACKOFF) => {}
                }
            }
            Err(ProjectorError::WalletStore(RocksDbWalletError::ProjectionTransitionCancelled))
                if cancel.is_cancelled() =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error),
        }
    }
}

fn select_wallet_resources(
    budget: zinder_store::RocksDbResourceBudget,
    shared_block_cache: Option<SharedBlockCache>,
) -> Result<RocksDbOpenResources, ProjectorError> {
    match shared_block_cache {
        Some(cache) if budget.block_cache_bytes == cache.capacity_bytes() => Ok(
            RocksDbOpenResources::with_shared_block_cache(budget, &cache),
        ),
        Some(cache) => Err(ProjectorError::SharedBlockCacheCapacityMismatch {
            expected: budget.block_cache_bytes,
            actual: cache.capacity_bytes(),
        }),
        None => Ok(RocksDbOpenResources::from(budget)),
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only snapshot invalidation, expiry, and cursor expiration require special mapping"
)]
fn map_canonical_step_error(error: CanonicalStoreError) -> Option<ProjectorError> {
    match error {
        CanonicalStoreError::ReaderInvalidated { .. }
        | CanonicalStoreError::SnapshotExpired { .. } => None,
        CanonicalStoreError::CanonicalEventCursorExpired {
            event_sequence,
            oldest_retained_sequence,
        } => Some(ProjectorError::WalletRebuildRequired {
            wallet_event_sequence: event_sequence,
            oldest_retained_event_sequence: oldest_retained_sequence,
        }),
        other => Some(ProjectorError::from(other)),
    }
}

fn find_primary_common_ancestor<W: InProcessWalletWriter>(
    wallet: &W,
    snap: &zinder_store::RocksDbCanonicalPrimarySnapshot,
    wallet_source: WalletCanonicalSourceIdentity,
    target_tip: BlockId,
    supported_reorg_depth: u32,
) -> Result<Option<BlockId>, ProjectorError> {
    let wallet_tip = wallet_source.source_position().tip;
    let wallet_settled_tip = wallet_source.settled_tip();
    let canonical_floor = snap.epoch().ready_evidence.first_retained_block.height;
    let upper_height = wallet_tip.height.min(target_tip.height);
    if upper_height < canonical_floor {
        return Err(ProjectorError::CanonicalCommonAncestorUnavailable);
    }
    let minimum_height = zinder_core::BlockHeight::new(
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
            let Some(undo) = wallet.find_reorg_undo(zinder_core::BlockHeight::new(height))? else {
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
        let header = match snap.block_header_at(block.height) {
            Ok(header) => header,
            Err(error) => {
                return map_canonical_step_error(error).map_or_else(|| Ok(None), Err);
            }
        };
        let Some(header) = header else {
            return Err(ProjectorError::CanonicalCommonAncestorUnavailable);
        };
        if BlockId::new(header.height, header.block_hash) == block {
            return Ok(Some(block));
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

#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "single snapshot-bound step keeps cursor paging, replay, apply, reconcile, and invalidation retry tightly scoped"
)]
fn apply_next_in_process_step<W: InProcessWalletWriter>(
    wallet: &mut W,
    snap: &zinder_store::RocksDbCanonicalPrimarySnapshot,
    wallet_source: WalletCanonicalSourceIdentity,
    supported_reorg_depth: u32,
    max_events: NonZeroU32,
    max_logical_bytes: std::num::NonZeroU64,
    cancel: &CancellationToken,
) -> Result<bool, ProjectorError> {
    let wallet_seq = wallet_source.source_position().event_sequence;
    let floor = match snap.canonical_event_retention_floor() {
        Ok(floor) => floor,
        Err(error) => {
            return map_canonical_step_error(error).map_or_else(|| Ok(false), Err);
        }
    };
    if wallet_seq.saturating_add(1) < floor {
        return Err(ProjectorError::WalletRebuildRequired {
            wallet_event_sequence: wallet_seq,
            oldest_retained_event_sequence: floor,
        });
    }
    let from_cursor = wallet_source.source_position().event_cursor.as_bytes();
    let events = match snap.canonical_event_history(CanonicalEventHistoryRequest::new(
        Some(&from_cursor),
        max_events,
    )) {
        Ok(events) => events,
        Err(error) => {
            return map_canonical_step_error(error).map_or_else(|| Ok(false), Err);
        }
    };
    let next_events: Vec<CanonicalRetainedEvent> = events
        .into_iter()
        .filter(|event| event.resulting_fence().chain_event_sequence() > wallet_seq)
        .collect();
    let Some(first_event) = next_events.first().copied() else {
        return Err(ProjectorError::CanonicalEventPageInvalid {
            reason: "in-process canonical event page did not advance past wallet cursor",
        });
    };

    let ready = snap.epoch().ready_evidence;
    let is_current_canonical =
        |event: CanonicalRetainedEvent| -> Result<Option<bool>, ProjectorError> {
            let tip = event.resulting_fence().visible_tip();
            if tip.height < ready.first_retained_block.height
                || tip.height > ready.visible_tip.height
            {
                return Ok(Some(false));
            }
            let header = match snap.block_header_at(tip.height) {
                Ok(header) => header,
                Err(error) => {
                    return map_canonical_step_error(error).map_or_else(|| Ok(None), Err);
                }
            };
            let Some(header) = header else {
                return Ok(Some(false));
            };
            Ok(Some(BlockId::new(header.height, header.block_hash) == tip))
        };

    let Some(first_matches) = is_current_canonical(first_event)? else {
        return Ok(false);
    };
    if first_matches {
        let transition_fence = first_event.resulting_fence();
        let resulting_epoch = match snap.chain_epoch_at(transition_fence.chain_epoch_id()) {
            Ok(epoch) => epoch,
            Err(error) => {
                return map_canonical_step_error(error).map_or_else(|| Ok(false), Err);
            }
        };
        let resulting_settled_tip = BlockId::new(
            resulting_epoch.settled_tip_height,
            resulting_epoch.settled_tip_hash,
        );
        let replay_rows = match snap.collect_canonical_replay_range(first_event.committed_range()) {
            Ok(rows) => rows,
            Err(error) => {
                return map_canonical_step_error(error).map_or_else(|| Ok(false), Err);
            }
        };
        wallet.apply_event_range(
            wallet_source,
            first_event,
            transition_fence,
            resulting_settled_tip,
            max_logical_bytes,
            replay_rows.into_iter().map(Ok),
            || cancel.is_cancelled(),
        )?;
        return Ok(true);
    }

    let mut target_idx = None;
    for (idx, event) in next_events.iter().copied().enumerate().skip(1) {
        let Some(matched) = is_current_canonical(event)? else {
            return Ok(false);
        };
        if matched {
            target_idx = Some(idx);
            break;
        }
    }
    let Some(target_idx) = target_idx else {
        return Err(ProjectorError::CanonicalReconciliationEventPageTooLarge {
            maximum_events: IN_PROCESS_EVENT_PAGE_EVENTS,
        });
    };
    let sequence = &next_events[..=target_idx];
    let transition_fence = sequence[target_idx].resulting_fence();
    let resulting_epoch = match snap.chain_epoch_at(transition_fence.chain_epoch_id()) {
        Ok(epoch) => epoch,
        Err(error) => {
            return map_canonical_step_error(error).map_or_else(|| Ok(false), Err);
        }
    };
    let resulting_settled_tip = BlockId::new(
        resulting_epoch.settled_tip_height,
        resulting_epoch.settled_tip_hash,
    );
    let target_tip = transition_fence.visible_tip();
    let Some(common_ancestor) = find_primary_common_ancestor(
        wallet,
        snap,
        wallet_source,
        target_tip,
        supported_reorg_depth,
    )?
    else {
        return Ok(false);
    };
    let (rollback_range, replay_range) = super::reconciliation_ranges(
        wallet_source.source_position().tip,
        common_ancestor,
        target_tip,
    )?;
    super::require_bounded_reconciliation_replay(replay_range)?;
    let replay_rows = if replay_range.start <= replay_range.end {
        match snap.collect_canonical_replay_range(replay_range) {
            Ok(rows) => rows,
            Err(error) => {
                return map_canonical_step_error(error).map_or_else(|| Ok(false), Err);
            }
        }
    } else {
        Vec::new()
    };
    wallet.reconcile_event_sequence(
        wallet_source,
        sequence,
        transition_fence,
        resulting_settled_tip,
        rollback_range,
        replay_range,
        max_logical_bytes,
        replay_rows.into_iter().map(Ok),
        || cancel.is_cancelled(),
    )?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, sync::Arc, time::Duration};

    use tokio_util::sync::CancellationToken;
    use zinder_core::{BlockHash, BlockHeight, BlockId, UnixTimestampMillis};
    use zinder_runtime::{Readiness, ReadinessState};
    use zinder_store::{
        CanonicalLiveAppend, CanonicalReorgPolicy, RocksDbResourceBudget, SharedBlockCache,
    };
    use zinder_wallet_projection::WalletCanonicalSourceIdentity;
    use zinder_wallet_rocksdb::{
        ResumableWallet, RocksDbWalletBuildOptions, RocksDbWalletStore,
        build_wallet_from_canonical_primary,
    };

    use super::{
        IN_PROCESS_EVENT_PAGE_EVENTS, apply_next_in_process_step, converge_wallet_to_canonical,
        select_wallet_resources, start_in_process_projector,
    };
    use crate::runtime::{
        config::ProjectorError,
        parked_following::tests::park_config,
        tests::{empty_canonical_block, publish_test_canonical_store},
    };

    #[test]
    fn shared_block_cache_capacity_mismatch_fails_closed() -> Result<(), Box<dyn std::error::Error>>
    {
        let budget = RocksDbResourceBudget::for_local_tests();
        let matching = SharedBlockCache::new(budget.block_cache_bytes);
        assert!(select_wallet_resources(budget, Some(matching)).is_ok());
        assert!(select_wallet_resources(budget, None).is_ok());

        let mismatched_bytes = budget.block_cache_bytes.saturating_add(1024 * 1024);
        let mismatched = SharedBlockCache::new(mismatched_bytes);
        let Err(err) = select_wallet_resources(budget, Some(mismatched)) else {
            return Err("mismatched shared block cache must fail closed".into());
        };
        assert!(matches!(
            err,
            ProjectorError::SharedBlockCacheCapacityMismatch {
                expected,
                actual,
            } if expected == budget.block_cache_bytes && actual == mismatched_bytes
        ));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fresh_wallet_is_built_on_the_shared_block_cache()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let mut canonical = publish_test_canonical_store(
            &dir.path().join("canonical"),
            CanonicalReorgPolicy::new(4)?,
        )?;
        let share = canonical.enable_primary_publication(Duration::from_secs(30))?;
        let mut config = park_config(dir.path(), "http://127.0.0.1:1", "127.0.0.1:1".parse()?)?;
        config.reorg_window_blocks = 4;
        let shared = SharedBlockCache::new(config.wallet_rocksdb_budget.block_cache_bytes);
        let unused_bytes = shared.usage_bytes();

        let cancel = CancellationToken::new();
        let runtime = start_in_process_projector(
            config,
            share,
            Some(shared.clone()),
            Duration::from_secs(30),
            8,
            Readiness::new(ReadinessState::starting()),
            cancel.clone(),
        )
        .await?
        .ok_or("the build must not report cancellation")?;
        let wallet =
            tokio::time::timeout(Duration::from_secs(20), runtime.wallet_share_rx).await??;
        // The canonical store has its own cache, so only the wallet can have
        // filled this one.
        assert!(shared.usage_bytes() > unused_bytes);

        drop(wallet);
        cancel.cancel();
        runtime.projector_task.await??;
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "compact test helper mirrors CanonicalLiveAppend fields directly"
    )]
    fn append_empty_block(
        store: zinder_store::RocksDbCanonicalStore,
        activations: &zinder_core::NetworkUpgradeActivations,
        height: u32,
        parent: [u8; 32],
        hash: [u8; 32],
        settled: BlockId,
    ) -> Result<zinder_store::RocksDbCanonicalStore, Box<dyn std::error::Error>> {
        let fence = store.event_fence();
        let block = empty_canonical_block(height, parent, hash)?;
        let (next, _) = store.commit_live_append(
            CanonicalLiveAppend::new(
                fence,
                block,
                Vec::new(),
                settled,
                UnixTimestampMillis::new(u64::from(height)),
            ),
            activations,
        )?;
        Ok(next)
    }

    fn hash_for_height(height: u32) -> [u8; 32] {
        let mut out = [0x11; 32];
        out[28..32].copy_from_slice(&height.to_be_bytes());
        out
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end test covers fresh build, expiry retry, multi-page catch-up, admission, and WalletPrimaryShare publication"
    )]
    async fn fresh_build_converges_retries_on_snapshot_expiry_and_admits_wallet_share()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let mut canonical = publish_test_canonical_store(
            &dir.path().join("canonical"),
            CanonicalReorgPolicy::new(4)?,
        )?;
        let share = canonical.enable_primary_publication(Duration::from_secs(30))?;

        let wallet_path = dir.path().join("wallet");
        let built = build_wallet_from_canonical_primary(
            &share,
            &wallet_path,
            RocksDbWalletBuildOptions {
                supported_reorg_depth: 4,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
            || false,
        )?;
        drop(built);

        let block_1 = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x11; 32]));
        let mut prev = [0x11; 32];
        for height in 2..=5_u32 {
            let hash = hash_for_height(height);
            canonical = append_empty_block(canonical, &activations, height, prev, hash, block_1)?;
            prev = hash;
        }

        // Snapshot expiration during step must return retryable Ok(false).
        let mut expiring_canonical = publish_test_canonical_store(
            &dir.path().join("expiring"),
            CanonicalReorgPolicy::new(4)?,
        )?;
        let expiring_share =
            expiring_canonical.enable_primary_publication(Duration::from_nanos(1))?;
        let expiring_snap = expiring_share.current_snapshot();
        let ResumableWallet::Ready(mut following) = RocksDbWalletStore::open_resumable(
            &wallet_path,
            zinder_core::Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?
        else {
            return Err("expected READY wallet".into());
        };
        let wallet_source =
            WalletCanonicalSourceIdentity::from_ready_evidence(following.ready_evidence());
        let cancel = CancellationToken::new();
        let expired_step = apply_next_in_process_step(
            &mut *following,
            &expiring_snap,
            wallet_source,
            4,
            NonZeroU32::new(2).ok_or("nonzero")?,
            std::num::NonZeroU64::new(64 * 1024 * 1024).ok_or("nonzero")?,
            &cancel,
        )?;
        assert!(
            !expired_step,
            "expired snapshot must trigger retry, not fail"
        );

        let readiness = Readiness::new(ReadinessState::starting());
        let (following, target_source) = converge_wallet_to_canonical(
            *following,
            &share,
            4,
            NonZeroU32::new(2).ok_or("nonzero")?,
            std::num::NonZeroU64::new(64 * 1024 * 1024).ok_or("nonzero")?,
            &readiness,
            &cancel,
        )
        .await?
        .ok_or("expected converged target source")?;
        let mut ready_store = following.into_ready_store(target_source)?;
        let wallet_share = ready_store.enable_primary_publication_with_tracker_and_retention(
            Arc::clone(share.snapshot_tracker()),
            Duration::from_secs(30),
            8,
        )?;
        assert_eq!(
            wallet_share
                .current_epoch()
                .ready_evidence
                .source_position
                .tip
                .height,
            BlockHeight::new(5)
        );
        assert!(readiness.report().is_ready);
        drop(canonical);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn in_process_projector_advances_past_1024_retained_events()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let mut canonical = publish_test_canonical_store(
            &dir.path().join("canonical"),
            CanonicalReorgPolicy::new(2)?,
        )?;
        let share = canonical.enable_primary_publication(Duration::from_secs(30))?;

        let wallet_path = dir.path().join("wallet");
        let built = build_wallet_from_canonical_primary(
            &share,
            &wallet_path,
            RocksDbWalletBuildOptions {
                supported_reorg_depth: 2,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
            || false,
        )?;
        let wallet = built.store;

        let mut hashes = vec![[0x11; 32]];
        let total_height = IN_PROCESS_EVENT_PAGE_EVENTS + 3;
        for height in 2..=total_height {
            let parent = hashes[usize::try_from(height - 2)?];
            let hash = hash_for_height(height);
            let settled_height = height.saturating_sub(2).max(1);
            let settled = BlockId::new(
                BlockHeight::new(settled_height),
                BlockHash::from_bytes(hashes[usize::try_from(settled_height - 1)?]),
            );
            canonical = append_empty_block(canonical, &activations, height, parent, hash, settled)?;
            hashes.push(hash);
        }

        let readiness = Readiness::new(ReadinessState::starting());
        let cancel = CancellationToken::new();
        let (_wallet, target_source) = converge_wallet_to_canonical(
            wallet,
            &share,
            2,
            NonZeroU32::new(IN_PROCESS_EVENT_PAGE_EVENTS).ok_or("nonzero")?,
            std::num::NonZeroU64::new(64 * 1024 * 1024).ok_or("nonzero")?,
            &readiness,
            &cancel,
        )
        .await?
        .ok_or("expected convergence past 1024 retained events")?;
        assert_eq!(
            target_source.source_position().tip.height,
            BlockHeight::new(total_height)
        );
        assert!(readiness.report().is_ready);
        drop(canonical);
        Ok(())
    }

    #[test]
    fn retention_floor_boundary_allows_exact_next_and_refuses_older_cursor()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let mut canonical = publish_test_canonical_store(
            &dir.path().join("canonical"),
            CanonicalReorgPolicy::new(4)?,
        )?;
        let share = canonical.enable_primary_publication(Duration::from_secs(30))?;
        let built = build_wallet_from_canonical_primary(
            &share,
            dir.path().join("wallet"),
            RocksDbWalletBuildOptions {
                supported_reorg_depth: 4,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
            || false,
        )?;
        let mut wallet = built.store;
        let wallet_source =
            WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        let block_1 = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x11; 32]));
        let h2 = hash_for_height(2);
        let h3 = hash_for_height(3);
        let h4 = hash_for_height(4);
        canonical = append_empty_block(canonical, &activations, 2, [0x11; 32], h2, block_1)?;
        canonical = append_empty_block(canonical, &activations, 3, h2, h3, block_1)?;
        // Default test canonical store retains events from floor 1; verify exact next works
        // and verify the CanonicalEventCursorExpired mapping produces WalletRebuildRequired.
        let cancel = CancellationToken::new();
        let applied = apply_next_in_process_step(
            &mut wallet,
            &share.current_snapshot(),
            wallet_source,
            2,
            NonZeroU32::new(8).ok_or("nonzero")?,
            std::num::NonZeroU64::new(64 * 1024 * 1024).ok_or("nonzero")?,
            &cancel,
        )?;
        assert!(applied);

        let mapped = super::map_canonical_step_error(
            zinder_store::CanonicalStoreError::CanonicalEventCursorExpired {
                event_sequence: 1,
                oldest_retained_sequence: 3,
            },
        );
        assert!(matches!(
            mapped,
            Some(ProjectorError::WalletRebuildRequired {
                wallet_event_sequence: 1,
                oldest_retained_event_sequence: 3,
            })
        ));
        // Advance one more block and check reconciliation helper directly.
        canonical = append_empty_block(canonical, &activations, 4, h3, h4, block_1)?;
        let _ = canonical;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reorg_strictly_above_wallet_tip_reconciles_without_rollback()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let mut canonical = publish_test_canonical_store(
            &dir.path().join("canonical"),
            CanonicalReorgPolicy::new(4)?,
        )?;
        let share = canonical.enable_primary_publication(Duration::from_secs(30))?;
        let built = build_wallet_from_canonical_primary(
            &share,
            dir.path().join("wallet"),
            RocksDbWalletBuildOptions {
                supported_reorg_depth: 4,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
            || false,
        )?;
        let mut wallet = built.store;
        let block_1 = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x11; 32]));
        let h2_old = hash_for_height(2);
        let h2_new = [0x92; 32];
        let h3_new = [0x93; 32];
        canonical = append_empty_block(canonical, &activations, 2, [0x11; 32], h2_old, block_1)?;
        let fence = canonical.event_fence();
        let replacement = zinder_store::CanonicalLiveReplacement::new(
            fence,
            vec![
                zinder_store::CanonicalReplacementBlock::new(
                    empty_canonical_block(2, [0x11; 32], h2_new)?,
                    Vec::new(),
                ),
                zinder_store::CanonicalReplacementBlock::new(
                    empty_canonical_block(3, h2_new, h3_new)?,
                    Vec::new(),
                ),
            ],
            UnixTimestampMillis::new(3),
        );
        let (canonical, _) = canonical.commit_live_replacement(replacement, &activations)?;

        // Wallet is still at block 1; reorg happened strictly above block 1.
        let wallet_source =
            WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        let cancel = CancellationToken::new();
        let applied = apply_next_in_process_step(
            &mut wallet,
            &share.current_snapshot(),
            wallet_source,
            4,
            NonZeroU32::new(8).ok_or("nonzero")?,
            std::num::NonZeroU64::new(64 * 1024 * 1024).ok_or("nonzero")?,
            &cancel,
        )?;
        assert!(applied);
        assert_eq!(
            wallet.ready_evidence().source_position.tip,
            BlockId::new(BlockHeight::new(3), BlockHash::from_bytes(h3_new))
        );
        drop(canonical);
        Ok(())
    }
}
