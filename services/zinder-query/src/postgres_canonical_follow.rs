//! Following a `PostgreSQL` canonical store for a role that serves its
//! snapshots.
//!
//! The light-wallet compatibility role and the native query role both open
//! the store's first admitted snapshot, refresh it as the writer commits, and
//! derive storage readiness from the writer fence the store records beside
//! each snapshot. Each role decides what a newer snapshot becomes through the
//! publish callback of [`spawn_postgres_canonical_refresh`].

use std::{future::Future, time::Duration};

use thiserror::Error;
use tokio::{task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;
use zinder_core::{ChainEpoch, Network};
use zinder_postgres::{
    PostgresCanonicalReader, PostgresCanonicalSnapshot, PostgresMempoolReader,
    PostgresReaderConfig, PostgresStoreError, PostgresWriterFenceStatus, PostgresWriterUpgradePark,
    probe_ready_store,
};
use zinder_runtime::{
    ReadinessCause, ReadinessInput, ReadinessState, ResolvedPostgresPoolSettings,
    ResolvedSegmentStoreSettings,
};
use zinder_segment_store::SegmentBlobError;
use zinder_store::{
    CanonicalActivationSchedule, CanonicalReorgPolicy, CanonicalStoreRequirements,
    CanonicalStoredData,
};

use crate::{
    QueryError, WalletServingPairUpdateError, WalletServingPairUpdater, WalletServingReadiness,
    build_postgres_pool_config, build_segment_blob_store,
};

const OPEN_RETRY_INTERVAL: Duration = Duration::from_millis(250);

/// Why following a `PostgreSQL` canonical store stopped.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PostgresCanonicalFollowError {
    /// The store refused this reader for good, for example after a rebuild
    /// of the epoch it serves or a schema change.
    #[error("PostgreSQL canonical store refused the reader: {0}")]
    Store(#[from] PostgresStoreError),
    /// A refreshed snapshot could not be admitted for serving.
    #[error("refreshed PostgreSQL canonical snapshot could not be served: {0}")]
    Publish(#[source] QueryError),
    /// The serving slot refused the pair built from a refreshed snapshot.
    #[error("refreshed PostgreSQL canonical snapshot could not replace the served pair: {0}")]
    PairReplacement(#[from] WalletServingPairUpdateError),
}

/// The first admitted snapshot of a `PostgreSQL` canonical store, the writer
/// fence recorded with it, and the reader that refreshes it.
pub type OpenedPostgresCanonical = (
    PostgresCanonicalReader,
    PostgresCanonicalSnapshot,
    PostgresWriterFenceStatus,
);

/// Builds the configuration a serving role opens a `PostgreSQL` canonical
/// store with.
///
/// The reader admits only a store that holds the data and history
/// `requirements` name, as a `RocksDB` reader admits a store.
/// [`open_postgres_canonical`] checks the reorg window.
///
/// # Errors
///
/// Returns [`SegmentBlobError`] when the settled-segment store cannot be
/// opened.
pub fn postgres_reader_config(
    network: Network,
    postgres: &ResolvedPostgresPoolSettings,
    segment_store: &ResolvedSegmentStoreSettings,
    requirements: &CanonicalStoreRequirements,
) -> Result<PostgresReaderConfig, SegmentBlobError> {
    let mut reader_config = PostgresReaderConfig::new(
        build_postgres_pool_config(postgres),
        build_segment_blob_store(segment_store)?,
        network,
    );
    reader_config.require_raw_blobs = requirements.requires(CanonicalStoredData::TransactionBodies)
        || requirements.requires(CanonicalStoredData::BlockBodies);
    reader_config.required_history_from = requirements.first_required_height();
    reader_config.require_complete_subtree_root_prefix =
        requirements.requires_complete_subtree_root_prefix();
    Ok(reader_config)
}

/// Opens the first admitted snapshot of the store `reader_config` names.
///
/// Until the writer has created the store's tables and finished
/// constructing it, the role reports syncing storage and the open is
/// retried, as it is when `PostgreSQL` gives no answer within the read
/// deadline. A store built for another network or schema version is refused
/// at once. The stored window must match `reorg_policy` exactly. A refresh
/// that observes a window change refuses further reads.
///
/// # Errors
///
/// Returns the store error that refuses this reader for any other reason.
pub async fn open_postgres_canonical(
    reader_config: &PostgresReaderConfig,
    reorg_policy: CanonicalReorgPolicy,
    readiness: &WalletServingReadiness,
) -> Result<OpenedPostgresCanonical, PostgresStoreError> {
    let mut first_wait = true;
    loop {
        let opened =
            match probe_ready_store(&reader_config.pool, reader_config.expected_network).await {
                Ok(true) => Some(
                    PostgresCanonicalReader::open_with_reorg_policy(
                        reader_config.clone(),
                        reorg_policy,
                    )
                    .await,
                ),
                Ok(false) => None,
                Err(error) => Some(Err(error)),
            };
        match opened {
            Some(Ok(opened)) => return Ok(opened),
            None => {}
            Some(Err(error)) if error.is_awaiting_store() => {}
            Some(Err(error @ PostgresStoreError::ReadDeadlineElapsed { .. })) => {
                tracing::debug!(
                    target: "zinder::postgres_canonical",
                    %error,
                    "PostgreSQL gave no answer while opening the store; retrying"
                );
            }
            Some(Err(error)) => return Err(error),
        }
        if first_wait {
            tracing::info!(
                target: "zinder::postgres_canonical",
                schema = %reader_config.pool.schema_name,
                "waiting for PostgreSQL canonical construction to become ready"
            );
            first_wait = false;
        }
        publish_storage(readiness, ReadinessState::syncing(None, None, None));
        tokio::time::sleep(OPEN_RETRY_INTERVAL).await;
    }
}

/// How [`spawn_postgres_canonical_refresh`] follows the store.
#[derive(Clone)]
pub struct PostgresCanonicalRefresh {
    /// The snapshot the role serves when the refresh starts.
    pub served: PostgresCanonicalSnapshot,
    /// When the writer's lease was last observed active.
    pub last_active_lease_at: Option<Instant>,
    /// Pause before each snapshot refresh, capped at half the staleness
    /// ceiling.
    pub catchup_interval: Duration,
    /// How long the served snapshot stays admitted once the writer's lease
    /// stops being renewed.
    pub staleness_ceiling: Duration,
    /// Whether the writer dependency also requires a live mempool heartbeat,
    /// for a role whose readiness covers the mempool it serves.
    pub requires_mempool_heartbeat: bool,
    /// Ends the refresh.
    pub cancel: CancellationToken,
    /// The slot the refresh publishes to, when it is a wallet-serving slot.
    ///
    /// A read that finds the served snapshot invalidated by a reorg reports
    /// it there, and the report starts the next refresh at once instead of
    /// after the catch-up interval.
    pub serving_slot: Option<WalletServingPairUpdater>,
}

/// Refreshes the snapshot of `reader` until `refresh.cancel` fires, and
/// hands each changed snapshot to `publish`.
///
/// A newer epoch or an updated upgrade schedule replaces the served snapshot.
/// A change to the reorg window requires the reader to reopen.
///
/// Storage readiness follows each refresh: a lagging or conflicting epoch,
/// an unready store, and a writer whose lease has lapsed past the staleness
/// ceiling each refuse or degrade the role without publishing. A recorded
/// writer reorg halt refuses traffic from every refresh, including one that
/// keeps the served epoch, until a refresh reads the writer's clear.
///
/// # Errors
///
/// The task fails when the store refuses the reader for good or `publish`
/// fails.
pub fn spawn_postgres_canonical_refresh<Publish>(
    reader: PostgresCanonicalReader,
    readiness: WalletServingReadiness,
    refresh: PostgresCanonicalRefresh,
    mut publish: Publish,
) -> JoinHandle<Result<(), PostgresCanonicalFollowError>>
where
    Publish: FnMut(PostgresCanonicalSnapshot) -> Result<(), PostgresCanonicalFollowError>
        + Send
        + 'static,
{
    let serving_slot = refresh.serving_slot.clone();
    let mut params = RefreshTaskParams::from(refresh);
    tokio::spawn(async move {
        let mempool_reader = params
            .requires_mempool_heartbeat
            .then(|| reader.mempool_reader());
        let staleness_ceiling = params.staleness_ceiling;
        let interval = params.catchup_interval.min(staleness_ceiling / 2);
        while !params.cancel.is_cancelled() {
            let refreshing = Box::pin(async {
                tokio::select! {
                    () = tokio::time::sleep(interval) => {}
                    () = invalidated_pair_reported(serving_slot.as_ref()) => {}
                }
                reader.refresh_snapshot().await
            });
            let Some(refreshed) = params.within_attestation(&readiness, refreshing).await else {
                continue;
            };
            match refreshed {
                Ok((snapshot, fence)) => {
                    publish_observed_halt(&readiness, &fence);
                    let epoch = snapshot.chain_epoch();
                    let schedule = snapshot.network_upgrade_schedule();
                    match params.epoch_floor.advance(epoch) {
                        Ok(true) => {
                            params.served_schedule = schedule.cloned();
                            publish(snapshot)?;
                            readiness.runtime_readiness().set_served_chain_epoch(&epoch);
                        }
                        Ok(false) if schedule != params.served_schedule.as_ref() => {
                            params.served_schedule = schedule.cloned();
                            publish(snapshot)?;
                        }
                        Ok(false) => {}
                        Err(refusal) => {
                            publish_storage(&readiness, refusal);
                            continue;
                        }
                    }
                    if fence.lease_active {
                        params.last_active_lease_at = Some(Instant::now());
                    }
                    let probe = Box::pin(publish_postgres_storage_readiness(
                        &readiness,
                        &fence,
                        staleness_ceiling,
                        mempool_reader.as_ref(),
                    ));
                    params.within_attestation(&readiness, probe).await;
                }
                Err(error) if error.is_awaiting_store() => {
                    publish_storage(&readiness, ReadinessState::syncing(None, None, None));
                }
                Err(error) if error.is_fatal_for_reader() => {
                    publish_storage(
                        &readiness,
                        ReadinessState::not_ready(ReadinessCause::SchemaMismatch),
                    );
                    return Err(error.into());
                }
                Err(error) => {
                    tracing::warn!(
                        target: "zinder::postgres_canonical",
                        event = "postgres_canonical_refresh_failed",
                        %error,
                        "PostgreSQL canonical snapshot refresh failed"
                    );
                    publish_storage(
                        &readiness,
                        ReadinessState::not_ready(ReadinessCause::StorageUnavailable),
                    );
                }
            }
        }
        Ok(())
    })
}

/// Publishes the storage admission and writer dependency that `fence`
/// carries. With `mempool_reader`, the dependency also requires the
/// writer's mempool heartbeat to be live.
///
/// A writer reorg halt that `fence` records becomes the typed
/// `reorg_window_exceeded` cause of both, whatever the writer's lease says,
/// so the halt outranks the refusals of later failed refreshes and the
/// staleness allowance never admits traffic over it.
pub async fn publish_postgres_storage_readiness(
    readiness: &WalletServingReadiness,
    fence: &PostgresWriterFenceStatus,
    staleness_ceiling: Duration,
    mempool_reader: Option<&PostgresMempoolReader>,
) {
    publish_pg_readiness(readiness, fence, staleness_ceiling, async {
        match mempool_reader {
            Some(mempool_reader) => {
                matches!(mempool_reader.live_heartbeat_age().await, Ok(Some(_)))
            }
            None => true,
        }
    })
    .await;
}

async fn invalidated_pair_reported(serving_slot: Option<&WalletServingPairUpdater>) {
    match serving_slot {
        Some(serving_slot) => serving_slot.invalidated_pair_reported().await,
        None => std::future::pending().await,
    }
}

fn publish_storage(readiness: &WalletServingReadiness, storage: ReadinessState) {
    readiness.canonical_admission().publish_admission(storage);
}

struct RefreshTaskParams {
    epoch_floor: EpochFloor,
    served_schedule: Option<CanonicalActivationSchedule>,
    last_active_lease_at: Option<Instant>,
    catchup_interval: Duration,
    staleness_ceiling: Duration,
    requires_mempool_heartbeat: bool,
    cancel: CancellationToken,
}

impl From<PostgresCanonicalRefresh> for RefreshTaskParams {
    fn from(refresh: PostgresCanonicalRefresh) -> Self {
        Self {
            epoch_floor: EpochFloor(refresh.served.chain_epoch()),
            served_schedule: refresh.served.network_upgrade_schedule().cloned(),
            last_active_lease_at: refresh.last_active_lease_at,
            catchup_interval: refresh.catchup_interval,
            staleness_ceiling: refresh.staleness_ceiling,
            requires_mempool_heartbeat: refresh.requires_mempool_heartbeat,
            cancel: refresh.cancel,
        }
    }
}

impl RefreshTaskParams {
    /// Runs `work` until the writer's attestation lapses.
    ///
    /// Once the lease was last active more than the staleness ceiling ago,
    /// the writer dependency degrades and a staleness allowance stops
    /// standing in for an admitted snapshot.
    async fn within_attestation<T>(
        &mut self,
        readiness: &WalletServingReadiness,
        work: impl Future<Output = T>,
    ) -> Option<T> {
        let deadline = self
            .last_active_lease_at
            .and_then(|last_active| last_active.checked_add(self.staleness_ceiling));
        let Some(deadline) = deadline else {
            return self.cancel.run_until_cancelled(work).await;
        };
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => None,
            () = tokio::time::sleep_until(deadline) => {
                self.last_active_lease_at = None;
                let canonical = readiness.canonical_admission();
                canonical.publish_input_unless_writer_halted(
                    ReadinessInput::IngestControl,
                    ReadinessCause::WriterStatusUnavailable,
                );
                let mut storage = canonical.admission_state();
                if matches!(storage.cause, ReadinessCause::ServingPairStale { .. }) {
                    storage.cause = ReadinessCause::Ready;
                    canonical.publish_admission(storage);
                }
                None
            }
            outcome = work => Some(outcome),
        }
    }
}

/// The epoch the role serves, which a refreshed snapshot must not move
/// behind or contradict.
struct EpochFloor(ChainEpoch);

impl EpochFloor {
    fn advance(&mut self, observed: ChainEpoch) -> Result<bool, ReadinessState> {
        match observed.id.cmp(&self.0.id) {
            std::cmp::Ordering::Less => Err(ReadinessState::replica_lagging(
                self.0.id.value() - observed.id.value(),
                Some(self.0.visible_tip_height.value()),
            )),
            std::cmp::Ordering::Equal if observed != self.0 => {
                Err(ReadinessState::not_ready(ReadinessCause::SchemaMismatch))
            }
            std::cmp::Ordering::Equal => Ok(false),
            std::cmp::Ordering::Greater => {
                self.0 = observed;
                Ok(true)
            }
        }
    }
}

/// Halt revisions advance independently of chain epochs. Even a lagging
/// replica can report a halt. Only an admitted refresh can lift it.
fn publish_observed_halt(readiness: &WalletServingReadiness, fence: &PostgresWriterFenceStatus) {
    if let Some(halt) = fence.reorg_window_exceeded {
        readiness.canonical_admission().publish_input(
            ReadinessInput::IngestControl,
            ReadinessCause::from(halt.readiness_detail()),
        );
    }
}

/// Publishes the admission and the writer's upgrade hold that `fence`
/// carries in one publication, then the ingest-control dependency once
/// `mempool_live` answers whether the mempool heartbeat is live.
///
/// The fence alone decides whether traffic is admitted, so a refusal it
/// carries, such as a hold recorded with an unconfirmed tip, reaches request
/// gates while a slow heartbeat probe is still running. The dependency never
/// closes the traffic gate, so it can follow, except a reorg halt, which the
/// admission already refuses with and which skips the probe.
async fn publish_pg_readiness(
    readiness: &WalletServingReadiness,
    fence: &PostgresWriterFenceStatus,
    staleness_ceiling: Duration,
    mempool_live: impl Future<Output = bool>,
) {
    let expired_for = Duration::from_millis(fence.lease_expires_in_ms.min(0).unsigned_abs());
    let within_ceiling = fence.owner_id.is_some() && expired_for < staleness_ceiling;
    let canonical_admission = readiness.canonical_admission();
    canonical_admission.publish_admission_and_writer_upgrade_park(
        pg_admission(fence, expired_for, within_ceiling),
        fence
            .upgrade_not_decodable
            .map(PostgresWriterUpgradePark::readiness_detail),
    );
    if fence.reorg_window_exceeded.is_some() {
        publish_observed_halt(readiness, fence);
        return;
    }
    // A clear is authoritative even when the heartbeat probe times out.
    if matches!(
        canonical_admission.input_cause(ReadinessInput::IngestControl),
        Some(ReadinessCause::ReorgWindowExceeded { .. })
    ) {
        canonical_admission.publish_input(
            ReadinessInput::IngestControl,
            ReadinessCause::IngestControlUnavailable,
        );
    }
    let dependency = if !fence.lease_active && !within_ceiling {
        ReadinessCause::WriterStatusUnavailable
    } else if mempool_live.await {
        ReadinessCause::Ready
    } else {
        ReadinessCause::IngestControlUnavailable
    };
    canonical_admission.publish_input(ReadinessInput::IngestControl, dependency);
}

fn pg_admission(
    fence: &PostgresWriterFenceStatus,
    expired_for: Duration,
    within_ceiling: bool,
) -> ReadinessState {
    let visible_height = Some(fence.epoch.visible_tip_height.value());
    if let Some(halt) = fence.reorg_window_exceeded {
        // The writer stopped on a confirmed fork, so nothing vouches for the
        // stored chain. The halt outranks damage, as it does on a RocksDB
        // reader, and has no staleness allowance.
        return ReadinessState {
            current_height: visible_height,
            ..ReadinessState::not_ready(ReadinessCause::from(halt.readiness_detail()))
        };
    }
    if let Some(damage) = fence.canonical_store_damaged {
        // Damage refuses traffic whatever the lease says and has no
        // staleness allowance.
        return ReadinessState {
            current_height: visible_height,
            ..ReadinessState::not_ready(ReadinessCause::canonical_store_damaged(
                damage.height(),
                damage.pool,
            ))
        };
    }
    if let Some(regression) = fence.upstream_tip_regressed {
        // A tip regression without replacement refuses traffic immediately
        // with no staleness allowance so readers never serve disconnected blocks.
        return ReadinessState::upstream_tip_regressed(
            regression.readiness_detail(),
            visible_height,
        );
    }
    if fence
        .upgrade_not_decodable
        .is_some_and(|park| park.tip_unconfirmed)
    {
        // The node left the visible tip for a branch that forks at or above
        // the upgrade the writer cannot decode, so nothing confirms that tip.
        ReadinessState {
            current_height: visible_height,
            ..ReadinessState::not_ready(ReadinessCause::CanonicalTipUnconfirmed)
        }
    } else if !fence.lease_active && within_ceiling {
        ReadinessState {
            cause: ReadinessCause::ServingPairStale {
                lag_chain_epochs: 0,
                staleness_seconds: expired_for.as_secs(),
            },
            ..ReadinessState::ready(visible_height)
        }
    } else {
        ReadinessState::ready(visible_height)
    }
}

#[cfg(test)]
mod tests;
