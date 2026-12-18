//! Bounded PostgreSQL wallet projection continuous follow loop.
//!
//! # Follow State Machine
//!
//! 1. **Admission & fencing**: Opens an existing `BUILD_STATE_READY`
//!    PostgreSQL wallet via [`zinder_postgres::PostgresWalletStore::open`] after
//!    claiming a [`zinder_postgres::PostgresWalletWriterFence`] on
//!    `wallet_writer_fence`, and opens [`zinder_postgres::PostgresCanonicalReader`]
//!    on the canonical store. A background lease heartbeat renews the wallet
//!    writer fence for the session lifetime, and every write transaction
//!    re-verifies the fence inside PostgreSQL.
//! 2. **Epoch observation**: Polls `store_metadata` / `chain_event` via
//!    [`zinder_postgres::PostgresCanonicalReader::refresh_snapshot`] on
//!    `secondary_catchup_interval` (defaulting to `250ms`), or wakes early
//!    through [`crate::postgres_follow::PostgresWalletFollowSession::wake_handle`] when an external hint
//!    (such as an optional `LISTEN` signal) arrives.
//! 3. **Bounded transition selection**: Reads at most `event_page_limit`
//!    retained `chain_event` rows strictly after the wallet's persisted
//!    `event_sequence`.
//!    - If `oldest_retained_event_sequence > wallet_event_sequence + 1` while
//!      the wallet trails the canonical fence, the session parks readiness as
//!      not ready without mutating the wallet and returns
//!      [`crate::postgres_follow::PostgresWalletFollowError::WalletRebuildRequired`].
//!    - If the next event is `ChainCommitted` whose resulting tip remains on
//!      the current canonical branch, it applies that single event's range.
//!    - If the next event is `ChainReorged` or was overwritten by a later reorg
//!      in the page, it collapses through the earliest event whose resulting
//!      tip returns to the current canonical branch, discovers the common
//!      ancestor from stored `reorg_undo` rows within `supported_reorg_depth`,
//!      rolls back to that ancestor, and replays the winning branch.
//! 4. **Fenced atomic commit**: Plans one transition at a time inside a
//!    `REPEATABLE READ READ ONLY` wallet transaction through
//!    [`zinder_wallet_projection::WalletTransitionPlanner`] (bounded by
//!    `max_transition_logical_bytes`), folds settlement, and commits all seven
//!    logical families, `READY` evidence, and `writer_generation + 1` in one
//!    fenced compare-and-swap transaction.
//! 5. **Logical-byte park & restartability**: If a transition exceeds
//!    `max_transition_logical_bytes`, the store stays unchanged, readiness
//!    publishes `WalletTransitionLimitExceeded`, and the session parks until
//!    cancelled or a later canonical event changes the transition. A crash or
//!    cancellation between transitions leaves the last `READY` generation
//!    intact so reopening resumes cleanly from it.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU32, NonZeroU64},
    sync::Arc,
    time::Duration,
};

use thiserror::Error;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use zinder_canonical_facts::{
    CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
    ValidatedCanonicalBlockReplay,
};
use zinder_core::{BlockHash, BlockHeight, BlockHeightRange, BlockId};
use zinder_postgres::{
    PostgresCanonicalReader, PostgresCanonicalSnapshot, PostgresPoolConfig, PostgresReaderConfig,
    PostgresSnapshotInvalidation, PostgresStoreError, PostgresWalletStore,
    PostgresWalletWriterFence, validate_postgres_identifier,
};
use zinder_store::{ChainEvent, ChainEventEnvelope, MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS};
use zinder_wallet_projection::{
    REQUIRED_CANONICAL_REPLAY_CONTRACT, WALLET_STORE_CONTROL_KEY, WalletProjectionBuildState,
    WalletProjectionContractError, WalletProjectionReadyEvidence, WalletProjectionSourcePosition,
    WalletStoreControlRecord, WalletTransitionError, WalletTransitionPlanLimits,
    WalletTransitionPlanner, WalletTransitionPublication, WalletTransitionRead,
    WalletUndoSuffixCheck, validate_transition_logical_byte_limit,
};

/// First backoff after a recoverable canonical refresh failure.
const INITIAL_REFRESH_RETRY: Duration = Duration::from_millis(100);
/// Longest backoff between canonical refresh attempts.
const MAX_REFRESH_RETRY: Duration = Duration::from_secs(5);

/// Returns whether a canonical refresh failure can recover on retry.
///
/// Connection loss, serialization failures, and a canonical store that is not
/// ready or has an unfinished schema step retry. Fence loss, corruption,
/// configuration and admission failures stay fatal.
fn is_recoverable_refresh_failure(error: &PostgresStoreError) -> bool {
    (error.is_connection_failure()
        || error.is_awaiting_store()
        || matches!(error, PostgresStoreError::SerializationFailure { .. }))
        && !error.is_fatal_for_writer()
}

use zinder_runtime::{Readiness, ReadinessCause, ReadinessReport, ReadinessState};

use crate::postgres_build::{LeaseHeartbeatGuard, replay_block_id, spawn_wallet_lease_heartbeat};
use crate::runtime::following_readiness::FollowingReadiness;

/// Default poll cadence matching `storage.secondary_catchup_interval`.
pub const DEFAULT_POSTGRES_FOLLOW_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Default lease TTL claimed and renewed on `wallet_writer_fence`.
pub const DEFAULT_POSTGRES_FOLLOW_LEASE_TTL: Duration = Duration::from_secs(30);

/// Default logical-byte ceiling enforced on each planned follow transition (`512 MiB`).
pub const DEFAULT_POSTGRES_FOLLOW_MAX_LOGICAL_BYTES: NonZeroU64 =
    match NonZeroU64::new(512 * 1024 * 1024) {
        Some(bytes) => bytes,
        None => NonZeroU64::MIN,
    };

/// Default maximum retained `chain_event` rows inspected per follow step.
pub const DEFAULT_POSTGRES_FOLLOW_EVENT_PAGE_LIMIT: NonZeroU32 = match NonZeroU32::new(1_024) {
    Some(limit) => limit,
    None => NonZeroU32::MIN,
};

/// Configuration for a fenced PostgreSQL wallet projection follow session.
#[derive(Clone, Debug)]
pub struct PostgresWalletFollowOptions {
    /// Canonical PostgreSQL + `.zseg` reader configuration.
    pub canonical_reader: PostgresReaderConfig,
    /// Target PostgreSQL wallet schema pool configuration.
    pub wallet_pool: PostgresPoolConfig,
    /// Owner identifier recorded in `wallet_writer_fence`.
    pub writer_owner_id: String,
    /// Lease duration claimed and renewed on `wallet_writer_fence`.
    pub writer_lease_ttl: Duration,
    /// Canonical poll interval matching `storage.secondary_catchup_interval`.
    pub secondary_catchup_interval: Duration,
    /// Accounted logical-byte ceiling for one planned transition batch.
    pub max_transition_logical_bytes: NonZeroU64,
    /// Optional accounted byte limit on the retained live `reorg_undo` suffix.
    pub max_accounted_reorg_undo_bytes: Option<u64>,
    /// Whether the planner caches durable point reads inside unused batch budget.
    pub remember_durable_reads: bool,
    /// Maximum retained `chain_event` rows scanned in one follow step.
    pub event_page_limit: NonZeroU32,
    /// Optional grace period before pruning displaced `live_block` rows below `settled_tip`.
    pub displaced_block_grace_period: Option<Duration>,
}

impl PostgresWalletFollowOptions {
    /// Constructs follow options with bounded defaults (`250ms` catchup poll,
    /// `30s` writer lease, `512 MiB` transition budget, `1024` event page).
    #[must_use]
    pub fn new(
        canonical_reader: PostgresReaderConfig,
        wallet_pool: PostgresPoolConfig,
        writer_owner_id: impl Into<String>,
    ) -> Self {
        Self {
            canonical_reader,
            wallet_pool,
            writer_owner_id: writer_owner_id.into(),
            writer_lease_ttl: DEFAULT_POSTGRES_FOLLOW_LEASE_TTL,
            secondary_catchup_interval: DEFAULT_POSTGRES_FOLLOW_POLL_INTERVAL,
            max_transition_logical_bytes: DEFAULT_POSTGRES_FOLLOW_MAX_LOGICAL_BYTES,
            max_accounted_reorg_undo_bytes: None,
            remember_durable_reads: true,
            event_page_limit: DEFAULT_POSTGRES_FOLLOW_EVENT_PAGE_LIMIT,
            displaced_block_grace_period: None,
        }
    }
}

/// Kind of canonical transition applied in one [`PostgresWalletFollowStep::Applied`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum PostgresFollowTransitionKind {
    /// Contiguous forward extension (`ChainCommitted`) without rollback.
    Append,
    /// Rollback through stored `reorg_undo` rows followed by winning-branch replay.
    Reorg {
        /// Number of blocks rolled back from the previous wallet tip.
        reverted_blocks: u32,
        /// Number of blocks replayed from the winning branch.
        replayed_blocks: u32,
    },
}

/// Outcome of executing a single [`PostgresWalletFollowSession::step`].
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum PostgresWalletFollowStep {
    /// Wallet READY position already matches the canonical store's visible tip and epoch.
    CaughtUp {
        /// Persisted canonical source position of the READY wallet.
        source_position: WalletProjectionSourcePosition,
    },
    /// One atomic transition was planned, verified, and committed to PostgreSQL.
    Applied {
        /// Whether the transition extended forward or reconciled a reorg.
        transition_kind: PostgresFollowTransitionKind,
        /// Newly committed canonical source position.
        source_position: WalletProjectionSourcePosition,
        /// Newly committed canonical settlement boundary.
        settled_tip: BlockId,
        /// Newly committed monotonic wallet `writer_generation`.
        writer_generation: u64,
        /// Number of canonical replay blocks applied in this transition.
        scanned_block_count: u64,
        /// Peak accounted logical bytes used by this transition.
        peak_batch_logical_bytes: u64,
    },
    /// Canonical store moved concurrently while reading a pinned snapshot; retry next step.
    Reconverge,
    /// Transition exceeded `max_transition_logical_bytes`; wallet stayed unchanged and parked.
    ParkedLogicalByteLimit {
        /// Tip of the canonical fence that could not be applied within budget.
        resulting_tip: BlockId,
        /// Event sequence of the refused transition.
        resulting_event_sequence: u64,
        /// Accounted logical bytes reached when planning stopped.
        required_bytes: u64,
        /// Configured logical-byte limit.
        limit_bytes: u64,
    },
    /// Cooperative cancellation was observed before committing a transition.
    Cancelled,
}

/// Failure during PostgreSQL wallet projection following.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PostgresWalletFollowError {
    /// Follow configuration failed validation before opening stores.
    #[error("invalid postgres wallet follow configuration: {reason}")]
    InvalidConfig {
        /// Validation detail.
        reason: String,
    },
    /// Canonical PostgreSQL reader or replay query failed.
    #[error("canonical postgres store failed during wallet follow: {source}")]
    CanonicalStore {
        /// Underlying canonical store failure.
        #[source]
        source: PostgresStoreError,
    },
    /// Wallet PostgreSQL store admission, fencing, or commit failed.
    #[error("wallet postgres store failed during wallet follow: {source}")]
    WalletStore {
        /// Underlying wallet store failure.
        #[source]
        source: PostgresStoreError,
    },
    /// Shared transition planner rejected a transition.
    #[error("wallet projection transition planning failed: {source}")]
    Transition {
        /// Underlying transition planner failure.
        #[source]
        source: WalletTransitionError<PostgresStoreError>,
    },
    /// Durable wallet or canonical facts contract failed validation.
    #[error("wallet projection contract failed: {source}")]
    Contract {
        /// Underlying projection contract failure.
        #[from]
        source: WalletProjectionContractError,
    },
    /// Canonical fence, lineage, or replay linkage disagreed with wallet state.
    #[error("canonical source fence mismatch during wallet follow: {reason}")]
    CanonicalFenceMismatch {
        /// Exact mismatch detail.
        reason: String,
    },
    /// Canonical event retention pruned past the wallet's cursor; rebuild is required.
    #[error(
        "wallet cursor {wallet_event_sequence} is below canonical retained-event floor {oldest_retained_event_sequence}; rebuild the wallet before resuming"
    )]
    WalletRebuildRequired {
        /// Last canonical event sequence applied by the wallet.
        wallet_event_sequence: u64,
        /// Oldest canonical event sequence still retained in `chain_event`.
        oldest_retained_event_sequence: u64,
    },
    /// Overwritten reorg run exceeded the bounded retained-event page limit.
    #[error(
        "wallet reconciliation requires more than {maximum_events} retained events in one bounded page"
    )]
    CanonicalReconciliationEventPageTooLarge {
        /// Configured per-page retained-event limit.
        maximum_events: u32,
    },
    /// Reconciliation replay suffix exceeded `MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS`.
    #[error(
        "wallet reconciliation replay suffix has {requested_blocks} blocks, exceeding the bounded maximum {maximum_blocks}"
    )]
    CanonicalReconciliationReplayTooLarge {
        /// Number of blocks in the winning suffix.
        requested_blocks: u32,
        /// Hard bounded replay maximum.
        maximum_blocks: u32,
    },
    /// No verified common ancestor exists within the wallet's retained `reorg_undo` suffix.
    #[error(
        "wallet and current canonical history have no verified common ancestor in the retained undo suffix"
    )]
    CanonicalCommonAncestorUnavailable,
    /// Session was cancelled before completing open.
    #[error("postgres wallet follow session cancelled")]
    Cancelled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ParkedRefusal {
    event_sequence: u64,
    tip: BlockId,
    required_bytes: u64,
    limit_bytes: u64,
}

/// Fenced, restartable continuous follow session driving a READY PostgreSQL
/// wallet projection from the canonical PostgreSQL + `.zseg` store.
pub struct PostgresWalletFollowSession {
    options: PostgresWalletFollowOptions,
    canonical_reader: PostgresCanonicalReader,
    wallet_store: PostgresWalletStore,
    fence: PostgresWalletWriterFence,
    heartbeat: LeaseHeartbeatGuard,
    following_readiness: FollowingReadiness,
    cancel: CancellationToken,
    wake_hint: Arc<Notify>,
    verified_undo_suffix_generation: Option<u64>,
    parked_refused: Option<ParkedRefusal>,
}

impl PostgresWalletFollowSession {
    /// Opens a fenced follow session with fresh [`Readiness`] and
    /// [`CancellationToken`] handles.
    pub async fn open(
        options: PostgresWalletFollowOptions,
    ) -> Result<Self, PostgresWalletFollowError> {
        Self::open_with_controls(options, Readiness::default(), CancellationToken::new()).await
    }

    /// Opens a fenced follow session wired to caller-supplied `readiness` and
    /// `cancel` handles for integration with a runtime or query layer.
    pub async fn open_with_controls(
        options: PostgresWalletFollowOptions,
        readiness: Readiness,
        cancel: CancellationToken,
    ) -> Result<Self, PostgresWalletFollowError> {
        validate_follow_options(&options)?;
        if cancel.is_cancelled() {
            return Err(PostgresWalletFollowError::Cancelled);
        }

        let (canonical_reader, canonical_snapshot, _) =
            PostgresCanonicalReader::open(options.canonical_reader.clone())
                .await
                .map_err(|source| PostgresWalletFollowError::CanonicalStore { source })?;
        validate_canonical_contract(&canonical_snapshot)?;

        PostgresWalletStore::admit_writer(&options.wallet_pool, canonical_snapshot.network())
            .await
            .map_err(|source| PostgresWalletFollowError::WalletStore { source })?;

        let fence = PostgresWalletStore::claim_writer_fence(
            &options.wallet_pool,
            &options.writer_owner_id,
            options.writer_lease_ttl,
        )
        .await
        .map_err(|source| PostgresWalletFollowError::WalletStore { source })?;
        let heartbeat = spawn_wallet_lease_heartbeat(
            options.wallet_pool.clone(),
            fence.clone(),
            options.writer_lease_ttl,
        );

        let wallet_store = match PostgresWalletStore::open(
            options.wallet_pool.clone(),
            canonical_snapshot.network(),
            Some(fence.clone()),
        )
        .await
        {
            Ok(store) => store,
            Err(source) => {
                drop(heartbeat);
                let _ =
                    PostgresWalletStore::release_writer_fence(&options.wallet_pool, &fence).await;
                return Err(PostgresWalletFollowError::WalletStore { source });
            }
        };

        let mut session = Self {
            options,
            canonical_reader,
            wallet_store,
            fence,
            heartbeat,
            following_readiness: FollowingReadiness::new(&readiness),
            cancel,
            wake_hint: Arc::new(Notify::new()),
            verified_undo_suffix_generation: None,
            parked_refused: None,
        };
        if let Err(err) = session.validate_initial_alignment(&canonical_snapshot) {
            let _ = session.release_fence_best_effort().await;
            return Err(err);
        }
        Ok(session)
    }

    /// Returns the live [`Readiness`] handle updated by this session.
    #[must_use]
    pub const fn readiness(&self) -> &Readiness {
        self.following_readiness.readiness()
    }

    /// Returns an immutable readiness snapshot suitable for health/query gating.
    #[must_use]
    pub fn readiness_snapshot(&self) -> ReadinessReport {
        self.following_readiness.readiness().report()
    }

    /// Returns the cooperative [`CancellationToken`] governing this session.
    #[must_use]
    pub const fn cancel_token(&self) -> &CancellationToken {
        &self.cancel
    }

    /// Requests cooperative cancellation of this follow session.
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    /// Returns a wake handle that an optional `LISTEN` hint task can notify to
    /// wake [`Self::run`] ahead of the next poll interval.
    #[must_use]
    pub fn wake_handle(&self) -> Arc<Notify> {
        Arc::clone(&self.wake_hint)
    }

    /// Returns the admitted [`PostgresWalletStore`] owned by this session.
    #[must_use]
    pub const fn wallet_store(&self) -> &PostgresWalletStore {
        &self.wallet_store
    }

    /// Returns the active [`PostgresWalletWriterFence`] held by this session.
    #[must_use]
    pub const fn writer_fence(&self) -> &PostgresWalletWriterFence {
        &self.fence
    }

    /// Returns the latest persisted READY evidence of the followed wallet.
    pub fn ready_evidence(
        &self,
    ) -> Result<&WalletProjectionReadyEvidence, PostgresWalletFollowError> {
        self.wallet_store
            .snapshot()
            .ready_evidence()
            .map_err(|source| PostgresWalletFollowError::WalletStore { source })
    }

    /// Returns the latest persisted monotonic `writer_generation`.
    #[must_use]
    pub fn writer_generation(&self) -> u64 {
        self.wallet_store.snapshot().control().writer_generation
    }

    /// Executes one bounded follow iteration: refreshes canonical metadata,
    /// checks retention and fence ownership, and plans + commits at most one
    /// atomic wallet transition.
    pub async fn step(&mut self) -> Result<PostgresWalletFollowStep, PostgresWalletFollowError> {
        if self.cancel.is_cancelled() {
            return Ok(PostgresWalletFollowStep::Cancelled);
        }
        self.check_fence_alive()?;

        let Some(canonical_snapshot) = self.refresh_canonical_with_retry().await? else {
            return Ok(PostgresWalletFollowStep::Cancelled);
        };
        validate_canonical_contract(&canonical_snapshot)?;
        self.validate_reorg_capacity(&canonical_snapshot)?;

        let wallet_ready = self.ready_evidence()?.clone();
        let wallet_pos = wallet_ready.source_position;
        let target_epoch = canonical_snapshot.chain_epoch();
        let target_seq = canonical_snapshot.event_fence().chain_event_sequence();
        let target_height = target_epoch.visible_tip_height.value();

        match wallet_pos.event_sequence.cmp(&target_seq) {
            std::cmp::Ordering::Equal => {
                return self.handle_equal_sequence(&wallet_ready, &target_epoch);
            }
            std::cmp::Ordering::Greater => {
                let err = PostgresWalletFollowError::CanonicalFenceMismatch {
                    reason: format!(
                        "wallet event_sequence {} is ahead of canonical visible_event_sequence {target_seq}",
                        wallet_pos.event_sequence
                    ),
                };
                self.publish_not_ready(&wallet_pos, target_height);
                return Err(err);
            }
            std::cmp::Ordering::Less => {}
        }

        self.following_readiness
            .trailing(wallet_pos.tip.height.value(), target_height);
        self.advance_from_events(
            &canonical_snapshot,
            &wallet_ready,
            target_seq,
            target_height,
        )
        .await
    }

    fn handle_equal_sequence(
        &mut self,
        wallet_ready: &WalletProjectionReadyEvidence,
        target_epoch: &zinder_core::ChainEpoch,
    ) -> Result<PostgresWalletFollowStep, PostgresWalletFollowError> {
        let wallet_pos = wallet_ready.source_position;
        let target_tip = BlockId::new(
            target_epoch.visible_tip_height,
            target_epoch.visible_tip_hash,
        );
        let target_settled = BlockId::new(
            target_epoch.settled_tip_height,
            target_epoch.settled_tip_hash,
        );
        if wallet_pos.chain_epoch_id != target_epoch.id
            || wallet_pos.tip != target_tip
            || wallet_ready.settled_tip != target_settled
        {
            self.publish_not_ready(&wallet_pos, target_epoch.visible_tip_height.value());
            return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
                reason:
                    "wallet source position disagrees with canonical epoch at equal event_sequence"
                        .to_owned(),
            });
        }
        self.parked_refused = None;
        self.following_readiness
            .caught_up(wallet_pos.tip.height.value());
        self.following_readiness
            .readiness()
            .set_served_chain_epoch(target_epoch);
        Ok(PostgresWalletFollowStep::CaughtUp {
            source_position: wallet_pos,
        })
    }

    async fn advance_from_events(
        &mut self,
        canonical_snapshot: &PostgresCanonicalSnapshot,
        wallet_ready: &WalletProjectionReadyEvidence,
        target_seq: u64,
        target_height: u32,
    ) -> Result<PostgresWalletFollowStep, PostgresWalletFollowError> {
        let wallet_pos = wallet_ready.source_position;
        let events = match canonical_snapshot
            .retained_chain_events_after(wallet_pos.event_sequence, self.options.event_page_limit)
            .await
        {
            Ok(events) => events,
            Err(err) => {
                return self.handle_canonical_snapshot_error(err, &wallet_pos, target_height);
            }
        };

        let Some(selected) = (match self
            .select_next_transition(canonical_snapshot, &events, target_seq)
            .await
        {
            Ok(selected) => selected,
            Err(PostgresWalletFollowError::CanonicalStore { source }) => {
                return self.handle_canonical_snapshot_error(source, &wallet_pos, target_height);
            }
            Err(err) => return Err(err),
        }) else {
            return Ok(PostgresWalletFollowStep::Reconverge);
        };

        let next_tip = selected.visible_tip();
        if let Some(parked) = self.parked_refused
            && parked.event_sequence == selected.envelope.event_sequence
            && parked.tip == next_tip
        {
            self.publish_logical_byte_park(&wallet_pos, target_height, parked);
            return Ok(PostgresWalletFollowStep::ParkedLogicalByteLimit {
                resulting_tip: next_tip,
                resulting_event_sequence: parked.event_sequence,
                required_bytes: parked.required_bytes,
                limit_bytes: parked.limit_bytes,
            });
        }

        let outcome = self
            .execute_selected_transition(canonical_snapshot, wallet_ready, &selected)
            .await;
        self.finish_transition_outcome(canonical_snapshot, &wallet_pos, &selected, outcome)
    }

    fn finish_transition_outcome(
        &mut self,
        canonical_snapshot: &PostgresCanonicalSnapshot,
        wallet_pos: &WalletProjectionSourcePosition,
        selected: &SelectedFollowTransition,
        outcome: Result<PostgresWalletFollowStep, PostgresWalletFollowError>,
    ) -> Result<PostgresWalletFollowStep, PostgresWalletFollowError> {
        let target_height = canonical_snapshot.chain_epoch().visible_tip_height.value();
        match outcome {
            Ok(step @ PostgresWalletFollowStep::Applied { .. }) => {
                self.parked_refused = None;
                self.update_readiness_after_apply(&selected.envelope, canonical_snapshot);
                Ok(step)
            }
            Ok(step) => Ok(step),
            Err(PostgresWalletFollowError::CanonicalStore { source }) => {
                self.handle_canonical_snapshot_error(source, wallet_pos, target_height)
            }
            Err(PostgresWalletFollowError::Transition {
                source:
                    WalletTransitionError::LogicalByteLimitExceeded {
                        limit_bytes,
                        required_bytes,
                    },
            }) => {
                let next_tip = selected.visible_tip();
                let parked = ParkedRefusal {
                    event_sequence: selected.envelope.event_sequence,
                    tip: next_tip,
                    required_bytes,
                    limit_bytes,
                };
                self.parked_refused = Some(parked);
                self.publish_logical_byte_park(wallet_pos, target_height, parked);
                tracing::error!(
                    target: "zinder::projector",
                    event = "postgres_wallet_following_parked",
                    required_bytes,
                    limit_bytes,
                    wallet_height = wallet_pos.tip.height.value(),
                    target_height,
                    "postgres wallet following parked on logical-byte limit; wallet unchanged"
                );
                Ok(PostgresWalletFollowStep::ParkedLogicalByteLimit {
                    resulting_tip: next_tip,
                    resulting_event_sequence: parked.event_sequence,
                    required_bytes,
                    limit_bytes,
                })
            }
            Err(err) => {
                if matches!(
                    err,
                    PostgresWalletFollowError::WalletStore {
                        source: PostgresStoreError::WriterFenceLost { .. }
                    }
                ) {
                    self.publish_not_ready(wallet_pos, target_height);
                }
                Err(err)
            }
        }
    }

    /// Runs the continuous follow loop until cancelled or a fatal error occurs.
    ///
    /// Drains consecutive transitions without sleeping between steps, and waits
    /// on `secondary_catchup_interval` (or [`Self::wake_handle`]) when caught
    /// up or parked on a logical-byte limit.
    pub async fn run(&mut self) -> Result<(), PostgresWalletFollowError> {
        loop {
            match self.step().await? {
                PostgresWalletFollowStep::Cancelled => {
                    self.following_readiness
                        .readiness()
                        .set(ReadinessState::not_ready(ReadinessCause::ShuttingDown));
                    return Ok(());
                }
                PostgresWalletFollowStep::Applied { .. } | PostgresWalletFollowStep::Reconverge => {
                }
                PostgresWalletFollowStep::CaughtUp { .. }
                | PostgresWalletFollowStep::ParkedLogicalByteLimit { .. } => {
                    tokio::select! {
                        () = self.cancel.cancelled() => {
                            self.following_readiness
                                .readiness()
                                .set(ReadinessState::not_ready(ReadinessCause::ShuttingDown));
                            return Ok(());
                        }
                        () = self.wake_hint.notified() => {}
                        () = tokio::time::sleep(self.options.secondary_catchup_interval) => {}
                    }
                }
            }
        }
    }

    /// Stops the lease heartbeat and releases `wallet_writer_fence`.
    pub async fn close(mut self) -> Result<(), PostgresWalletFollowError> {
        self.cancel.cancel();
        self.release_fence_best_effort()
            .await
            .map_err(|source| PostgresWalletFollowError::WalletStore { source })?;
        self.wallet_store.set_writer_fence(None);
        Ok(())
    }

    async fn release_fence_best_effort(&self) -> Result<(), PostgresStoreError> {
        PostgresWalletStore::release_writer_fence(&self.options.wallet_pool, &self.fence).await
    }

    fn validate_initial_alignment(
        &mut self,
        canonical_snapshot: &PostgresCanonicalSnapshot,
    ) -> Result<(), PostgresWalletFollowError> {
        self.validate_reorg_capacity(canonical_snapshot)?;
        let wallet_ready = self.ready_evidence()?.clone();
        let wallet_pos = wallet_ready.source_position;
        let target_epoch = canonical_snapshot.chain_epoch();
        let target_seq = canonical_snapshot.event_fence().chain_event_sequence();
        let wallet_height = wallet_pos.tip.height.value();
        let target_height = target_epoch.visible_tip_height.value();

        self.following_readiness =
            FollowingReadiness::for_wallet(self.following_readiness.readiness(), wallet_height);

        match wallet_pos.event_sequence.cmp(&target_seq) {
            std::cmp::Ordering::Equal => {
                let target_tip = BlockId::new(
                    target_epoch.visible_tip_height,
                    target_epoch.visible_tip_hash,
                );
                let target_settled = BlockId::new(
                    target_epoch.settled_tip_height,
                    target_epoch.settled_tip_hash,
                );
                if wallet_pos.chain_epoch_id != target_epoch.id
                    || wallet_pos.tip != target_tip
                    || wallet_ready.settled_tip != target_settled
                {
                    return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
                        reason: "wallet source position disagrees with canonical epoch at equal event_sequence"
                            .to_owned(),
                    });
                }
                self.following_readiness.caught_up(wallet_height);
                self.following_readiness
                    .readiness()
                    .set_served_chain_epoch(&target_epoch);
            }
            std::cmp::Ordering::Greater => {
                return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
                    reason: format!(
                        "wallet event_sequence {} is ahead of canonical visible_event_sequence {target_seq}",
                        wallet_pos.event_sequence
                    ),
                });
            }
            std::cmp::Ordering::Less => {
                self.following_readiness
                    .trailing(wallet_height, target_height);
            }
        }
        Ok(())
    }

    fn validate_reorg_capacity(
        &self,
        canonical_snapshot: &PostgresCanonicalSnapshot,
    ) -> Result<(), PostgresWalletFollowError> {
        let supported = self.wallet_store.snapshot().control().supported_reorg_depth;
        let reorg_window = canonical_snapshot.reorg_window_blocks();
        if supported < reorg_window {
            return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
                reason: format!(
                    "wallet supported_reorg_depth {supported} < canonical reorg_window_blocks {reorg_window}"
                ),
            });
        }
        Ok(())
    }

    fn check_fence_alive(&self) -> Result<(), PostgresWalletFollowError> {
        if let Some(lost) = self.heartbeat.lost_fence() {
            if let Ok(ready) = self.ready_evidence() {
                let pos = ready.source_position;
                self.publish_not_ready(&pos, pos.tip.height.value());
            }
            return Err(PostgresWalletFollowError::WalletStore { source: lost });
        }
        Ok(())
    }

    /// Refreshes canonical metadata, retrying recoverable database failures.
    ///
    /// A transient connection failure leaves the wallet READY generation
    /// intact. Readiness reports storage unavailable until a refresh succeeds.
    /// Fence loss, corruption, configuration and rebuild-required errors stay
    /// fatal. Returns `None` when cancellation arrives during a backoff.
    async fn refresh_canonical_with_retry(
        &self,
    ) -> Result<Option<PostgresCanonicalSnapshot>, PostgresWalletFollowError> {
        let mut delay = INITIAL_REFRESH_RETRY;
        loop {
            if self.cancel.is_cancelled() {
                return Ok(None);
            }
            match self.canonical_reader.refresh_snapshot().await {
                Ok((snapshot, _)) => return Ok(Some(snapshot)),
                Err(source) if is_recoverable_refresh_failure(&source) => {
                    self.following_readiness
                        .readiness()
                        .set(ReadinessState::not_ready(
                            ReadinessCause::StorageUnavailable,
                        ));
                    tokio::select! {
                        () = self.cancel.cancelled() => return Ok(None),
                        () = tokio::time::sleep(delay) => {}
                    }
                    delay = (delay * 2).min(MAX_REFRESH_RETRY);
                }
                Err(source) => return Err(PostgresWalletFollowError::CanonicalStore { source }),
            }
        }
    }

    fn publish_not_ready(&self, wallet_pos: &WalletProjectionSourcePosition, target_height: u32) {
        self.following_readiness.readiness().set(ReadinessState {
            cause: ReadinessCause::StorageUnavailable,
            current_height: Some(wallet_pos.tip.height.value()),
            target_height: Some(target_height),
            phase: None,
        });
    }

    fn publish_logical_byte_park(
        &self,
        wallet_pos: &WalletProjectionSourcePosition,
        target_height: u32,
        parked: ParkedRefusal,
    ) {
        self.following_readiness
            .readiness()
            .set(ReadinessState::wallet_transition_limit_exceeded(
                parked.required_bytes,
                parked.limit_bytes,
                Some(wallet_pos.tip.height.value()),
                Some(target_height),
            ));
    }

    fn handle_canonical_snapshot_error(
        &self,
        source: PostgresStoreError,
        wallet_pos: &WalletProjectionSourcePosition,
        target_height: u32,
    ) -> Result<PostgresWalletFollowStep, PostgresWalletFollowError> {
        if let PostgresStoreError::EventCursorExpired {
            event_sequence,
            oldest_retained_sequence,
        } = source
        {
            self.publish_not_ready(wallet_pos, target_height);
            return Err(PostgresWalletFollowError::WalletRebuildRequired {
                wallet_event_sequence: event_sequence,
                oldest_retained_event_sequence: oldest_retained_sequence,
            });
        }
        if let PostgresStoreError::SnapshotInvalidated { reason, .. } = &source {
            if let PostgresSnapshotInvalidation::EventsPruned {
                oldest_retained_event_sequence,
                ..
            } = reason
            {
                self.publish_not_ready(wallet_pos, target_height);
                return Err(PostgresWalletFollowError::WalletRebuildRequired {
                    wallet_event_sequence: wallet_pos.event_sequence,
                    oldest_retained_event_sequence: *oldest_retained_event_sequence,
                });
            }
            return Ok(PostgresWalletFollowStep::Reconverge);
        }
        if source.is_awaiting_store() {
            // The next step's refresh waits for the store with backoff.
            self.publish_not_ready(wallet_pos, target_height);
            return Ok(PostgresWalletFollowStep::Reconverge);
        }
        Err(PostgresWalletFollowError::CanonicalStore { source })
    }

    async fn select_next_transition(
        &self,
        canonical_snapshot: &PostgresCanonicalSnapshot,
        events: &[ChainEventEnvelope],
        target_seq: u64,
    ) -> Result<Option<SelectedFollowTransition>, PostgresWalletFollowError> {
        if events.is_empty() {
            if canonical_snapshot.event_fence().chain_event_sequence() >= target_seq {
                return Ok(None);
            }
            return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
                reason: "retained chain_event window returned empty while wallet trailed canonical fence".to_owned(),
            });
        }

        let first_retained = canonical_snapshot.history_bounds().first_available_height();
        let canonical_tip_height = canonical_snapshot.chain_epoch().visible_tip_height;
        let mut unique_heights = BTreeSet::new();
        for envelope in events {
            let h = envelope.chain_epoch.visible_tip_height;
            if h >= first_retained && h <= canonical_tip_height {
                unique_heights.insert(h);
            }
        }
        let query_heights: Vec<BlockHeight> = unique_heights.into_iter().collect();
        let headers = canonical_snapshot
            .block_headers_at(&query_heights)
            .await
            .map_err(|source| PostgresWalletFollowError::CanonicalStore { source })?;
        let mut canonical_hashes: BTreeMap<BlockHeight, BlockHash> = BTreeMap::new();
        for (height, maybe_header) in query_heights.into_iter().zip(headers) {
            if let Some(header) = maybe_header {
                canonical_hashes.insert(height, header.block_hash);
            }
        }

        for (index, envelope) in events.iter().enumerate() {
            let epoch = envelope.chain_epoch;
            if canonical_hashes.get(&epoch.visible_tip_height) == Some(&epoch.visible_tip_hash) {
                let is_reorg =
                    index > 0 || matches!(envelope.event, ChainEvent::ChainReorged { .. });
                return Ok(Some(SelectedFollowTransition {
                    envelope: envelope.clone(),
                    is_reorg,
                }));
            }
        }

        Err(
            PostgresWalletFollowError::CanonicalReconciliationEventPageTooLarge {
                maximum_events: self.options.event_page_limit.get(),
            },
        )
    }

    async fn resolve_transition_ranges(
        &self,
        canonical_snapshot: &PostgresCanonicalSnapshot,
        wallet_ready: &WalletProjectionReadyEvidence,
        selected: &SelectedFollowTransition,
    ) -> Result<(Option<BlockHeightRange>, BlockHeightRange, BlockHash), PostgresWalletFollowError>
    {
        let wallet_pos = wallet_ready.source_position;
        let target_tip = selected.visible_tip();
        if selected.is_reorg {
            let supported_depth = self.wallet_store.snapshot().control().supported_reorg_depth;
            let ancestor = discover_common_ancestor(
                &self.wallet_store,
                canonical_snapshot,
                wallet_ready,
                target_tip,
                supported_depth,
            )
            .await?;
            let (rollback_range, replay_range) =
                compute_reconciliation_ranges(wallet_pos.tip, ancestor, target_tip)?;
            return Ok((rollback_range, replay_range, ancestor.hash));
        }

        let ChainEvent::ChainCommitted { committed } = &selected.envelope.event else {
            return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
                reason: "non-reorg transition must carry ChainCommitted".to_owned(),
            });
        };
        let expected_start = wallet_pos.tip.height.next().ok_or_else(|| {
            PostgresWalletFollowError::CanonicalFenceMismatch {
                reason: "wallet tip height overflow".to_owned(),
            }
        })?;
        if committed.block_range.start != expected_start
            || committed.block_range.end != target_tip.height
        {
            return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
                reason: "committed event block range is not contiguous with wallet tip".to_owned(),
            });
        }
        Ok((None, committed.block_range, wallet_pos.tip.hash))
    }

    async fn execute_selected_transition(
        &mut self,
        canonical_snapshot: &PostgresCanonicalSnapshot,
        wallet_ready: &WalletProjectionReadyEvidence,
        selected: &SelectedFollowTransition,
    ) -> Result<PostgresWalletFollowStep, PostgresWalletFollowError> {
        let target_tip = selected.visible_tip();
        let target_settled = selected.settled_tip();
        let (rollback_range, replay_range, expected_parent_hash) = self
            .resolve_transition_ranges(canonical_snapshot, wallet_ready, selected)
            .await?;

        let replay_count = require_bounded_replay_range(replay_range)?;
        let replay_rows =
            load_validated_replay_range(canonical_snapshot, replay_range, expected_parent_hash)
                .await?;

        let control = self.wallet_store.snapshot().control().clone();
        let undo_suffix_check = if !selected.is_reorg
            && self.verified_undo_suffix_generation == Some(control.writer_generation)
        {
            WalletUndoSuffixCheck::Incremental
        } else {
            WalletUndoSuffixCheck::Full
        };
        let limits = WalletTransitionPlanLimits {
            max_logical_bytes: self.options.max_transition_logical_bytes,
            max_undo_bytes: self.options.max_accounted_reorg_undo_bytes,
            remember_durable_reads: self.options.remember_durable_reads,
        };
        let next_source_position = WalletProjectionSourcePosition::new(
            selected.envelope.chain_epoch.id,
            target_tip,
            selected.envelope.event_sequence,
        );

        let planned = plan_transition_in_read_txn(
            &self.wallet_store,
            &control,
            wallet_ready,
            TransitionPlanInputs {
                rollback_range,
                replay_range,
                replay_rows,
                expected_tip: target_tip,
                resulting_settled_tip: target_settled,
                resulting_source_position: next_source_position,
                undo_suffix_check,
                limits,
            },
        )
        .await?;

        let transition_kind =
            rollback_range.map_or(PostgresFollowTransitionKind::Append, |reverted| {
                PostgresFollowTransitionKind::Reorg {
                    reverted_blocks: range_block_count(reverted),
                    replayed_blocks: replay_count,
                }
            });
        self.commit_planned_follow_transition(
            &control,
            wallet_ready.settled_tip.height,
            (selected, transition_kind, replay_count),
            planned,
        )
        .await
    }

    async fn commit_planned_follow_transition(
        &mut self,
        control: &WalletStoreControlRecord,
        previous_settled_height: BlockHeight,
        (selected, transition_kind, replay_count): (
            &SelectedFollowTransition,
            PostgresFollowTransitionKind,
            u32,
        ),
        mut planned: zinder_wallet_projection::PlannedWalletTransition,
    ) -> Result<PostgresWalletFollowStep, PostgresWalletFollowError> {
        let target_tip = selected.visible_tip();
        let target_settled = selected.settled_tip();
        let next_source_position = WalletProjectionSourcePosition::new(
            selected.envelope.chain_epoch.id,
            target_tip,
            selected.envelope.event_sequence,
        );
        let next_generation = control
            .writer_generation
            .checked_add(1)
            .ok_or(WalletTransitionError::TransitionGenerationOverflow)
            .map_err(|source| PostgresWalletFollowError::Transition { source })?;
        let next_control = WalletStoreControlRecord {
            network: control.network,
            supported_reorg_depth: control.supported_reorg_depth,
            writer_generation: next_generation,
            build_state: WalletProjectionBuildState::Ready(planned.ready_evidence.clone()),
        };
        let encoded_control = next_control.encode()?;
        planned
            .logical_bytes
            .reserve_control(WALLET_STORE_CONTROL_KEY, &encoded_control)
            .map_err(|source| PostgresWalletFollowError::Transition { source })?;
        let peak_batch_logical_bytes = planned.logical_bytes.accounted_bytes();
        let expected_ready = planned.ready_evidence.clone();
        let publication = planned.to_publication(control.writer_generation, next_control)?;

        self.check_fence_alive()?;
        self.apply_publication_with_recovery(
            publication,
            next_generation,
            &expected_ready,
            control.writer_generation,
        )
        .await?;

        self.verified_undo_suffix_generation = Some(next_generation);
        if let Some(grace) = self.options.displaced_block_grace_period
            && (selected.is_reorg || target_settled.height > previous_settled_height)
            && let Err(error) = self.wallet_store.prune_displaced_live_blocks(grace).await
        {
            // Pruning is optional cleanup after the transition is durable.
            tracing::warn!(
                target: "zinder::projector",
                %error,
                "displaced-block pruning after a committed wallet transition failed; it retries on a later transition"
            );
        }

        Ok(PostgresWalletFollowStep::Applied {
            transition_kind,
            source_position: next_source_position,
            settled_tip: target_settled,
            writer_generation: next_generation,
            scanned_block_count: u64::from(replay_count),
            peak_batch_logical_bytes,
        })
    }

    /// Applies one planned publication, adopting it when a lost commit
    /// response hides that it already landed.
    ///
    /// A commit error other than a lost fence re-admits the wallet. If the
    /// durable generation and READY evidence are the planned ones, the
    /// transition is treated as applied. If the generation is unchanged, one
    /// retry runs; any other state is returned as the original error.
    async fn apply_publication_with_recovery(
        &mut self,
        publication: WalletTransitionPublication,
        next_generation: u64,
        expected_ready: &WalletProjectionReadyEvidence,
        previous_generation: u64,
    ) -> Result<(), PostgresWalletFollowError> {
        let publication = std::sync::Arc::new(publication);
        let mut retried = false;
        loop {
            match self
                .wallet_store
                .apply_transition_batch_async(std::sync::Arc::clone(&publication))
                .await
            {
                Ok(()) => return Ok(()),
                Err(source) => {
                    if matches!(source, PostgresStoreError::WriterFenceLost { .. }) {
                        return Err(PostgresWalletFollowError::WalletStore { source });
                    }
                    let refreshed = self
                        .wallet_store
                        .snapshot()
                        .refresh()
                        .await
                        .map_err(|source| PostgresWalletFollowError::WalletStore { source })?;
                    let fence = self.wallet_store.writer_fence().cloned();
                    self.wallet_store = PostgresWalletStore::from_snapshot(refreshed, fence);
                    let observed = self.wallet_store.snapshot().control();
                    if observed.writer_generation == next_generation
                        && matches!(
                            &observed.build_state,
                            WalletProjectionBuildState::Ready(ready) if ready == expected_ready
                        )
                    {
                        return Ok(());
                    }
                    if observed.writer_generation == previous_generation && !retried {
                        retried = true;
                        continue;
                    }
                    return Err(PostgresWalletFollowError::WalletStore { source });
                }
            }
        }
    }

    fn update_readiness_after_apply(
        &mut self,
        applied_envelope: &ChainEventEnvelope,
        canonical_snapshot: &PostgresCanonicalSnapshot,
    ) {
        let applied_height = applied_envelope.chain_epoch.visible_tip_height.value();
        let snapshot_seq = canonical_snapshot.event_fence().chain_event_sequence();
        let snapshot_height = canonical_snapshot.chain_epoch().visible_tip_height.value();
        if applied_envelope.event_sequence == snapshot_seq {
            self.following_readiness.caught_up(applied_height);
            self.following_readiness
                .readiness()
                .set_served_chain_epoch(&applied_envelope.chain_epoch);
        } else {
            self.following_readiness.wallet_advanced(applied_height);
            self.following_readiness
                .trailing(applied_height, snapshot_height);
        }
    }
}

struct SelectedFollowTransition {
    envelope: ChainEventEnvelope,
    is_reorg: bool,
}

impl SelectedFollowTransition {
    const fn visible_tip(&self) -> BlockId {
        BlockId::new(
            self.envelope.chain_epoch.visible_tip_height,
            self.envelope.chain_epoch.visible_tip_hash,
        )
    }

    const fn settled_tip(&self) -> BlockId {
        BlockId::new(
            self.envelope.chain_epoch.settled_tip_height,
            self.envelope.chain_epoch.settled_tip_hash,
        )
    }
}

struct TransitionPlanInputs {
    rollback_range: Option<BlockHeightRange>,
    replay_range: BlockHeightRange,
    replay_rows: Vec<ValidatedCanonicalBlockReplay>,
    expected_tip: BlockId,
    resulting_settled_tip: BlockId,
    resulting_source_position: WalletProjectionSourcePosition,
    undo_suffix_check: WalletUndoSuffixCheck,
    limits: WalletTransitionPlanLimits,
}

async fn plan_transition_in_read_txn(
    wallet_store: &PostgresWalletStore,
    control: &WalletStoreControlRecord,
    base: &WalletProjectionReadyEvidence,
    inputs: TransitionPlanInputs,
) -> Result<zinder_wallet_projection::PlannedWalletTransition, PostgresWalletFollowError> {
    let control_clone = control.clone();
    let base_clone = base.clone();
    let plan_outcome = wallet_store
        .read_transaction_async(move |read_txn| {
            let planned = (|| {
                let mut planner = WalletTransitionPlanner::from_ready_evidence(
                    read_txn,
                    &control_clone,
                    &base_clone,
                    inputs.limits,
                )?;
                if let Some(rollback_range) = inputs.rollback_range {
                    planner.rollback_range(rollback_range)?;
                }
                planner.apply_replay_range(
                    inputs.replay_range,
                    inputs.replay_rows.into_iter().map(Ok),
                )?;
                if planner.current_tip() != inputs.expected_tip {
                    return Err(WalletTransitionError::Rejected {
                        reason: "applied replay tip differs from the target canonical epoch",
                    });
                }
                planner.advance_settled_tip(inputs.resulting_settled_tip)?;
                planner.require_publishable_undo_suffix(inputs.undo_suffix_check)?;
                planner.finish(inputs.resulting_source_position)
            })();
            match planned {
                Ok(transition) => Ok(Ok(transition)),
                Err(WalletTransitionError::Store(store_err)) => Err(store_err),
                Err(other) => Ok(Err(other)),
            }
        })
        .await
        .map_err(|source| PostgresWalletFollowError::WalletStore { source })?;

    plan_outcome.map_err(|source| PostgresWalletFollowError::Transition { source })
}

async fn load_validated_replay_range(
    canonical: &PostgresCanonicalSnapshot,
    replay_range: BlockHeightRange,
    mut expected_parent_hash: BlockHash,
) -> Result<Vec<ValidatedCanonicalBlockReplay>, PostgresWalletFollowError> {
    if replay_range.start > replay_range.end {
        return Ok(Vec::new());
    }
    let heights: Vec<BlockHeight> = replay_range.into_iter().collect();
    let batch = canonical
        .block_replay_facts_batch(&heights)
        .await
        .map_err(|source| PostgresWalletFollowError::CanonicalStore { source })?;
    if batch.len() != heights.len() {
        return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
            reason: format!(
                "canonical batch returned {} blocks for {} requested heights",
                batch.len(),
                heights.len()
            ),
        });
    }

    let mut replays = Vec::with_capacity(heights.len());
    for (expected_height, maybe_facts) in heights.into_iter().zip(batch) {
        let facts =
            maybe_facts.ok_or_else(|| PostgresWalletFollowError::CanonicalFenceMismatch {
                reason: format!(
                    "canonical snapshot is missing block facts at height {}",
                    expected_height.value()
                ),
            })?;
        if facts.block_header.height != expected_height {
            return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
                reason: format!(
                    "canonical block height {} != expected {}",
                    facts.block_header.height.value(),
                    expected_height.value()
                ),
            });
        }
        if facts.block_header.parent_hash != expected_parent_hash {
            return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
                reason: format!(
                    "canonical parent hash mismatch at height {}",
                    expected_height.value()
                ),
            });
        }
        expected_parent_hash = facts.block_header.block_hash;
        let replay = ValidatedCanonicalBlockReplay::from_authenticated_facts(
            facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        );
        let _ = replay_block_id(&replay);
        replays.push(replay);
    }
    Ok(replays)
}

async fn discover_common_ancestor(
    wallet_store: &PostgresWalletStore,
    canonical: &PostgresCanonicalSnapshot,
    wallet_ready: &WalletProjectionReadyEvidence,
    target_tip: BlockId,
    supported_reorg_depth: u32,
) -> Result<BlockId, PostgresWalletFollowError> {
    let wallet_tip = wallet_ready.source_position.tip;
    let wallet_settled_tip = wallet_ready.settled_tip;
    let upper_height = BlockHeight::new(wallet_tip.height.value().min(target_tip.height.value()));
    let canonical_floor = canonical.history_bounds().first_available_height();
    let minimum_height = BlockHeight::new(
        wallet_tip
            .height
            .value()
            .saturating_sub(supported_reorg_depth)
            .max(canonical_floor.value())
            .max(wallet_settled_tip.height.value()),
    );
    if upper_height < canonical_floor || upper_height < minimum_height {
        return Err(PostgresWalletFollowError::CanonicalCommonAncestorUnavailable);
    }

    let query_heights: Vec<BlockHeight> = BlockHeightRange::inclusive(minimum_height, upper_height)
        .into_iter()
        .collect();
    let headers = canonical
        .block_headers_at(&query_heights)
        .await
        .map_err(|source| PostgresWalletFollowError::CanonicalStore { source })?;
    let mut canonical_blocks: BTreeMap<BlockHeight, BlockId> = BTreeMap::new();
    for (height, maybe_header) in query_heights.into_iter().zip(headers) {
        if let Some(header) = maybe_header {
            canonical_blocks.insert(height, BlockId::new(header.height, header.block_hash));
        }
    }

    wallet_store
        .read_transaction_async(move |read_txn| {
            walk_wallet_undo_for_ancestor(
                read_txn,
                &canonical_blocks,
                wallet_tip,
                wallet_settled_tip,
                (upper_height, minimum_height),
            )
        })
        .await
        .map_err(|source| PostgresWalletFollowError::WalletStore { source })?
}

fn walk_wallet_undo_for_ancestor(
    read_txn: &zinder_postgres::PostgresWalletReadTxn<'_>,
    canonical_blocks: &BTreeMap<BlockHeight, BlockId>,
    wallet_tip: BlockId,
    wallet_settled_tip: BlockId,
    (upper_height, minimum_height): (BlockHeight, BlockHeight),
) -> Result<Result<BlockId, PostgresWalletFollowError>, PostgresStoreError> {
    let mut height = upper_height.value();
    let mut expected_parent_hash = None;
    loop {
        let current_h = BlockHeight::new(height);
        let block = if current_h == wallet_tip.height {
            wallet_tip
        } else if current_h == wallet_settled_tip.height {
            wallet_settled_tip
        } else {
            let Some(undo) = read_txn.read_reorg_undo(current_h)? else {
                return Ok(Err(
                    PostgresWalletFollowError::CanonicalCommonAncestorUnavailable,
                ));
            };
            undo.block
        };
        if block.height != current_h {
            return Ok(Err(
                PostgresWalletFollowError::CanonicalCommonAncestorUnavailable,
            ));
        }
        if let Some(expected_hash) = expected_parent_hash
            && block.hash != expected_hash
        {
            return Ok(Err(
                PostgresWalletFollowError::CanonicalCommonAncestorUnavailable,
            ));
        }
        if canonical_blocks.get(&block.height) == Some(&block) {
            return Ok(Ok(block));
        }
        let Some(undo) = read_txn.read_reorg_undo(block.height)? else {
            return Ok(Err(
                PostgresWalletFollowError::CanonicalCommonAncestorUnavailable,
            ));
        };
        if undo.block != block {
            return Ok(Err(
                PostgresWalletFollowError::CanonicalCommonAncestorUnavailable,
            ));
        }
        expected_parent_hash = Some(undo.parent_hash);
        if height == minimum_height.value() {
            return Ok(Err(
                PostgresWalletFollowError::CanonicalCommonAncestorUnavailable,
            ));
        }
        let Some(prev) = height.checked_sub(1) else {
            return Ok(Err(
                PostgresWalletFollowError::CanonicalCommonAncestorUnavailable,
            ));
        };
        height = prev;
    }
}

fn compute_reconciliation_ranges(
    wallet_tip: BlockId,
    common_ancestor: BlockId,
    target_tip: BlockId,
) -> Result<(Option<BlockHeightRange>, BlockHeightRange), PostgresWalletFollowError> {
    if common_ancestor.height > wallet_tip.height || common_ancestor.height > target_tip.height {
        return Err(PostgresWalletFollowError::CanonicalCommonAncestorUnavailable);
    }
    let rollback_range = if common_ancestor.height < wallet_tip.height {
        let start = common_ancestor
            .height
            .next()
            .ok_or(PostgresWalletFollowError::CanonicalCommonAncestorUnavailable)?;
        Some(BlockHeightRange::inclusive(start, wallet_tip.height))
    } else {
        None
    };
    let replay_range = if common_ancestor.height < target_tip.height {
        let start = common_ancestor
            .height
            .next()
            .ok_or(PostgresWalletFollowError::CanonicalCommonAncestorUnavailable)?;
        BlockHeightRange::inclusive(start, target_tip.height)
    } else {
        BlockHeightRange::empty_at(target_tip.height)
    };
    Ok((rollback_range, replay_range))
}

fn range_block_count(range: BlockHeightRange) -> u32 {
    range
        .end
        .value()
        .checked_sub(range.start.value())
        .and_then(|distance| distance.checked_add(1))
        .unwrap_or(0)
}

fn require_bounded_replay_range(range: BlockHeightRange) -> Result<u32, PostgresWalletFollowError> {
    let block_count = range_block_count(range);
    if block_count > MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS {
        return Err(
            PostgresWalletFollowError::CanonicalReconciliationReplayTooLarge {
                requested_blocks: block_count,
                maximum_blocks: MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS,
            },
        );
    }
    Ok(block_count)
}

fn validate_follow_options(
    options: &PostgresWalletFollowOptions,
) -> Result<(), PostgresWalletFollowError> {
    if options.writer_owner_id.is_empty() {
        return Err(PostgresWalletFollowError::InvalidConfig {
            reason: "writer_owner_id must not be empty".to_owned(),
        });
    }
    if options.writer_lease_ttl.is_zero() {
        return Err(PostgresWalletFollowError::InvalidConfig {
            reason: "writer_lease_ttl must be non-zero".to_owned(),
        });
    }
    if options.secondary_catchup_interval.is_zero() {
        return Err(PostgresWalletFollowError::InvalidConfig {
            reason: "secondary_catchup_interval must be non-zero".to_owned(),
        });
    }
    validate_transition_logical_byte_limit::<PostgresStoreError>(
        options.max_transition_logical_bytes,
    )
    .map_err(|source| PostgresWalletFollowError::Transition { source })?;
    PostgresCanonicalReader::validate_config(&options.canonical_reader)
        .map_err(|source| PostgresWalletFollowError::CanonicalStore { source })?;
    let _ = validate_postgres_identifier(&options.wallet_pool.schema_name, "wallet schema name")
        .map_err(|source| PostgresWalletFollowError::WalletStore { source })?;
    Ok(())
}

fn validate_canonical_contract(
    snapshot: &PostgresCanonicalSnapshot,
) -> Result<(), PostgresWalletFollowError> {
    let event_fence = snapshot.event_fence();
    if event_fence.replay_contract() != REQUIRED_CANONICAL_REPLAY_CONTRACT {
        return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
            reason: format!(
                "canonical replay contract {:?} differs from required {:?}",
                event_fence.replay_contract(),
                REQUIRED_CANONICAL_REPLAY_CONTRACT
            ),
        });
    }
    let epoch = snapshot.chain_epoch();
    let visible_tip = BlockId::new(epoch.visible_tip_height, epoch.visible_tip_hash);
    if event_fence.visible_tip() != visible_tip || event_fence.chain_epoch_id() != epoch.id {
        return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
            reason: "canonical event fence disagrees with admitted chain epoch".to_owned(),
        });
    }
    if event_fence.chain_event_sequence() == 0 {
        return Err(PostgresWalletFollowError::CanonicalFenceMismatch {
            reason: "canonical event sequence must be >= 1".to_owned(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use secrecy::SecretString;
    use tempfile::TempDir;
    use zinder_core::{BlockHash, BlockHeight, BlockId, Network};
    use zinder_postgres::{PostgresPoolConfig, PostgresReaderConfig};
    use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
    use zinder_wallet_projection::MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES;

    use super::*;

    #[test]
    fn only_recoverable_refresh_failures_retry() {
        assert!(is_recoverable_refresh_failure(
            &PostgresStoreError::Connect {
                operation: "refreshing canonical snapshot",
                detail: "connection closed".to_owned(),
            }
        ));
        assert!(is_recoverable_refresh_failure(
            &PostgresStoreError::SerializationFailure {
                operation: "refreshing canonical snapshot",
                detail: "40001".to_owned(),
            }
        ));
        assert!(is_recoverable_refresh_failure(
            &PostgresStoreError::StoreNotReady {
                schema: "canonical".to_owned(),
            }
        ));
        assert!(is_recoverable_refresh_failure(
            &PostgresStoreError::SchemaAdmissionWait {
                code: zinder_store::schema_admission::ReasonCode::MigrationInProgress,
            }
        ));
        assert!(!is_recoverable_refresh_failure(
            &PostgresStoreError::AdmissionRefused {
                reason: "raised floor".to_owned(),
            }
        ));
        assert!(!is_recoverable_refresh_failure(
            &PostgresStoreError::WriterFenceLost {
                expected_term: 1,
                reason: "preempted".to_owned(),
            }
        ));
        assert!(!is_recoverable_refresh_failure(
            &PostgresStoreError::Config {
                reason: "invalid pool".to_owned(),
            }
        ));
    }

    fn test_options(
        dir: &TempDir,
        wallet_schema: &str,
        owner_id: &str,
    ) -> Result<PostgresWalletFollowOptions, Box<dyn std::error::Error>> {
        let blob_store: Arc<dyn SegmentBlobStore> = Arc::new(FsSegmentBlobStore::open(dir.path())?);
        let dsn =
            SecretString::from("postgresql://postgres:postgres@127.0.0.1:5432/zinder".to_owned());
        let canonical_reader = PostgresReaderConfig::new(
            PostgresPoolConfig::new(dsn.clone(), "zinder_canon"),
            blob_store,
            Network::ZcashRegtest,
        );
        let wallet_pool = PostgresPoolConfig::new(dsn, wallet_schema);
        Ok(PostgresWalletFollowOptions::new(
            canonical_reader,
            wallet_pool,
            owner_id,
        ))
    }

    #[test]
    fn follow_options_validation_rejects_invalid_inputs() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = TempDir::new()?;
        let valid = test_options(&dir, "zinder_wallet", "follower-1")?;
        validate_follow_options(&valid)?;

        let empty_owner = test_options(&dir, "zinder_wallet", "")?;
        assert!(matches!(
            validate_follow_options(&empty_owner),
            Err(PostgresWalletFollowError::InvalidConfig { .. })
        ));

        let mut zero_ttl = test_options(&dir, "zinder_wallet", "follower-1")?;
        zero_ttl.writer_lease_ttl = Duration::ZERO;
        assert!(matches!(
            validate_follow_options(&zero_ttl),
            Err(PostgresWalletFollowError::InvalidConfig { .. })
        ));

        let mut zero_poll = test_options(&dir, "zinder_wallet", "follower-1")?;
        zero_poll.secondary_catchup_interval = Duration::ZERO;
        assert!(matches!(
            validate_follow_options(&zero_poll),
            Err(PostgresWalletFollowError::InvalidConfig { .. })
        ));

        let mut huge_limit = test_options(&dir, "zinder_wallet", "follower-1")?;
        huge_limit.max_transition_logical_bytes =
            NonZeroU64::new(MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES + 1)
                .ok_or("non-zero")?;
        assert!(matches!(
            validate_follow_options(&huge_limit),
            Err(PostgresWalletFollowError::Transition {
                source: WalletTransitionError::InvalidLogicalByteLimit { .. }
            })
        ));

        let bad_schema = test_options(&dir, "pg_bad", "follower-1")?;
        assert!(matches!(
            validate_follow_options(&bad_schema),
            Err(PostgresWalletFollowError::WalletStore { .. })
        ));
        Ok(())
    }

    #[test]
    fn reconciliation_ranges_handles_shorter_equal_and_longer_winning_branches()
    -> Result<(), Box<dyn std::error::Error>> {
        let block =
            |h: u32, byte: u8| BlockId::new(BlockHeight::new(h), BlockHash::from_bytes([byte; 32]));
        let (rb, rp) =
            compute_reconciliation_ranges(block(12, 0xaa), block(9, 0x09), block(10, 0xbb))?;
        assert_eq!(
            rb,
            Some(BlockHeightRange::inclusive(
                BlockHeight::new(10),
                BlockHeight::new(12)
            ))
        );
        assert_eq!(
            rp,
            BlockHeightRange::inclusive(BlockHeight::new(10), BlockHeight::new(10))
        );

        let (rb2, rp2) =
            compute_reconciliation_ranges(block(10, 0xaa), block(10, 0xaa), block(12, 0xbb))?;
        assert_eq!(rb2, None);
        assert_eq!(
            rp2,
            BlockHeightRange::inclusive(BlockHeight::new(11), BlockHeight::new(12))
        );

        let err = compute_reconciliation_ranges(block(10, 0xaa), block(11, 0xbb), block(12, 0xcc));
        assert!(matches!(
            err,
            Err(PostgresWalletFollowError::CanonicalCommonAncestorUnavailable)
        ));
        Ok(())
    }
}
