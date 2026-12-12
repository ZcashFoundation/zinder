//! Private canonical-secondary publisher for light-wallet compatibility serving.
//!
//! This module owns the canonical-secondary lifecycle that publishes the
//! reader [`crate::CanonicalReaderSlot`] serves for light-wallet mode. No
//! canonical-only topology type crosses the binary boundary.
//!
//! Both generations open on one block cache that the publisher owns, so the
//! configured cache size bounds the process, and a generation opened on a
//! refresh finds the blocks the previous one loaded.

use std::{num::NonZeroU32, path::PathBuf, sync::Arc, time::Duration};

use tokio::{task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;
use zinder_core::Network;
use zinder_proto::v1::ingest::{CanonicalWriterFence, CanonicalWriterStatusResponse};
use zinder_query::{
    CanonicalReader, RocksDbCanonicalReader, StorageReadError,
    WALLET_INGEST_CONTROL_REQUEST_TIMEOUT,
};
use zinder_runtime::{
    CanonicalFenceConvergence, CanonicalFenceConvergenceError, CanonicalFenceConvergencePolicy,
    CanonicalFenceProbe, CanonicalFenceRelation, CanonicalWriterStatusClient, ChainEventWake,
    ChainTipVisibilityObserver, ChainTipVisibilityStage, Readiness, ReadinessCause, ReadinessState,
    WriterAttestation, classify_canonical_writer_fence, converge_on_canonical_writer_fence,
    expected_writer_fence, refresh_within_stale_deadline, writer_attests_network_upgrade_schedule,
};
use zinder_store::{
    CanonicalActivationSchedule, CanonicalReorgPolicy, CanonicalStoreError,
    CanonicalStoreRequirements, CanonicalStoredSet, ResourceGaugeThrottle,
    RocksDbCanonicalSecondary, RocksDbOpenResources, RocksDbResourceBudget,
    SharedSecondaryResources, StoreRole, record_instance_memory_gauges,
};

use crate::CanonicalReaderSlot;

const GENERATION_COUNT: usize = 2;
const CONVERGENCE_RETRY_DELAY_CAP: Duration = Duration::from_millis(100);
const STORED_SET_RETRY_DELAY: Duration = Duration::from_secs(30);

/// Light-wallet canonical publisher lifecycle error.
#[derive(Debug, thiserror::Error)]
pub enum LightWalletServingError {
    /// Canonical store read or lifecycle error.
    #[error("light-wallet canonical storage failed: {0}")]
    Storage(#[from] CanonicalStoreError),
    /// Canonical reader admission failed.
    #[error("light-wallet canonical generation could not be admitted: {0}")]
    Admission(#[from] StorageReadError),
    /// Upstream writer control status error.
    #[error("light-wallet canonical writer status failed: {0}")]
    WriterStatus(String),
    /// Runtime task supervision error.
    #[error("light-wallet canonical runtime failed: {0}")]
    Runtime(String),
    /// Secondary publisher teardown task join error.
    #[error("light-wallet canonical publisher teardown failed: {0}")]
    Teardown(#[source] tokio::task::JoinError),
}

/// Drops `publisher` on a blocking thread, because the last owner of a
/// secondary pays its close.
async fn tear_down_on_blocking_thread<T: Send + 'static>(
    publisher: T,
) -> Result<(), LightWalletServingError> {
    tokio::task::spawn_blocking(move || drop(publisher))
        .await
        .map_err(LightWalletServingError::Teardown)?;
    tracing::info!(
        target: "zinder::compat_lightwalletd",
        event = "light_wallet_serving_publisher_teardown_complete",
        "light-wallet serving publisher teardown completed"
    );
    Ok(())
}

async fn close_unpublished_generation<T: Send + 'static>(generation: Option<T>) {
    let Some(generation) = generation else {
        return;
    };
    if let Err(error) = tokio::task::spawn_blocking(move || drop(generation)).await {
        tracing::error!(
            target: "zinder::compat_lightwalletd",
            event = "light_wallet_serving_candidate_teardown_failed",
            error = %error,
            "unpublished light-wallet generation teardown failed"
        );
    }
}

#[derive(Debug, thiserror::Error)]
enum ConvergenceFailure {
    #[error("writer status transport failed: {0}")]
    WriterStatusTransport(#[source] tonic::Status),
    #[error("writer is ahead of the candidate secondary")]
    WriterAhead,
    #[error("writer fence diverged from the candidate secondary")]
    WriterFenceDiverged,
    #[error("candidate storage failed: {0}")]
    Storage(LightWalletServingError),
}

impl ConvergenceFailure {
    fn header_refusal(&self) -> Option<zinder_store::StoreAdmissionError> {
        if let Self::Storage(LightWalletServingError::Storage(CanonicalStoreError::Header(
            refusal,
        ))) = self
        {
            Some(*refusal)
        } else {
            None
        }
    }

    /// Returns whether the failure describes only the candidate or the
    /// writer-status RPC, so bootstrap tries the first generation again.
    ///
    /// Retry lag, writer-status outages, generation switches, and table
    /// files lost to compaction. Header refusals follow store admission policy.
    fn is_transient(&self) -> bool {
        match self {
            Self::WriterStatusTransport(_) | Self::WriterAhead => true,
            Self::Storage(LightWalletServingError::Storage(source)) => {
                matches!(source, CanonicalStoreError::GenerationChanged)
                    || source.is_missing_table_file()
            }
            Self::Storage(LightWalletServingError::Admission(source)) => {
                matches!(source, StorageReadError::ReaderInvalidated { .. })
            }
            Self::WriterFenceDiverged
            | Self::Storage(
                LightWalletServingError::WriterStatus(_)
                | LightWalletServingError::Runtime(_)
                | LightWalletServingError::Teardown(_),
            ) => false,
        }
    }

    /// Returns whether the store records a smaller reorg window than the
    /// reader requires, which a reopening writer may still raise.
    fn awaits_reorg_window_raise(&self) -> bool {
        matches!(
            self,
            Self::Storage(LightWalletServingError::Storage(source))
                if source.awaits_reorg_window_raise()
        )
    }

    /// Readiness a waiting bootstrap round publishes.
    fn bootstrap_readiness(&self, lag_threshold: u64) -> ReadinessState {
        match self {
            Self::WriterStatusTransport(_) => {
                ReadinessState::not_ready(ReadinessCause::WriterStatusUnavailable)
            }
            Self::WriterAhead => {
                ReadinessState::replica_lagging(lag_threshold.saturating_add(1), None)
            }
            Self::WriterFenceDiverged => ReadinessState::not_ready(ReadinessCause::SchemaMismatch),
            Self::Storage(_) => ReadinessState::not_ready(ReadinessCause::StorageUnavailable),
        }
    }

    /// Stable label naming the cause, logged as `error_class`.
    const fn class(&self) -> &'static str {
        match self {
            Self::WriterStatusTransport(_) => "writer_status_rpc",
            Self::WriterAhead => "replica_behind",
            Self::WriterFenceDiverged => "writer_fence_diverged",
            Self::Storage(LightWalletServingError::Storage(_)) => "canonical_secondary",
            Self::Storage(LightWalletServingError::Admission(_)) => "reader_admission",
            Self::Storage(
                LightWalletServingError::WriterStatus(_)
                | LightWalletServingError::Runtime(_)
                | LightWalletServingError::Teardown(_),
            ) => "runtime",
        }
    }

    fn log_bootstrap_wait(&self, waiting_on: &mut Option<&'static str>) {
        let error_class = self.class();
        if waiting_on.replace(error_class) == Some(error_class) {
            tracing::debug!(
                target: "zinder::compat_lightwalletd",
                event = "light_wallet_serving_bootstrap_waiting",
                error_class,
                error = %self,
                "first light-wallet generation is still waiting"
            );
        } else {
            tracing::info!(
                target: "zinder::compat_lightwalletd",
                event = "light_wallet_serving_bootstrap_waiting",
                error_class,
                error = %self,
                "first light-wallet generation is waiting for admission"
            );
        }
    }

    /// The error a bootstrap that ends on this failure returns.
    fn into_bootstrap_error(self) -> LightWalletServingError {
        match self {
            Self::Storage(error) => error,
            failure @ (Self::WriterStatusTransport(_)
            | Self::WriterAhead
            | Self::WriterFenceDiverged) => LightWalletServingError::Runtime(failure.to_string()),
        }
    }
}

/// Readiness inputs and reader admission policy for light-wallet canonical serving.
#[derive(Clone)]
pub(crate) struct LightWalletServingReadiness {
    inputs: zinder_query::WalletServingReadiness,
}

impl LightWalletServingReadiness {
    pub(crate) fn new(runtime: Readiness) -> Self {
        Self {
            inputs: zinder_query::WalletServingReadiness::new(runtime),
        }
    }

    pub(crate) fn dependencies(&self) -> zinder_query::WalletServingReadiness {
        self.inputs.clone()
    }

    pub(crate) fn runtime(&self) -> Readiness {
        self.inputs.runtime_readiness()
    }

    pub(crate) fn publish_storage(&self, storage: ReadinessState) {
        self.inputs.canonical_admission().publish_admission(storage);
    }

    pub(crate) fn report_header_refusal(
        &self,
        refusal: zinder_store::StoreAdmissionError,
    ) -> Result<(), zinder_store::StoreAdmissionError> {
        self.publish_storage(ReadinessState::not_ready(refusal.into()));
        if refusal.is_retryable() {
            Ok(())
        } else {
            Err(refusal)
        }
    }

    fn begin_refresh(&self, attestation: &mut WriterAttestation, reader: &RocksDbCanonicalReader) {
        self.inputs.begin_canonical_refresh(
            attestation,
            reader.event_fence().visible_tip().height.value(),
        );
    }

    fn confirm_attestation(&self) {
        self.inputs.confirm_canonical_attestation();
    }

    fn accepts_reader_schedule(
        status: &CanonicalWriterStatusResponse,
        schedule: Option<&CanonicalActivationSchedule>,
    ) -> bool {
        writer_attests_network_upgrade_schedule(status, schedule)
    }

    fn observe_reader_schedule(
        &self,
        attestation: &WriterAttestation,
        status: &CanonicalWriterStatusResponse,
        reader: &RocksDbCanonicalReader,
    ) -> bool {
        if Self::accepts_reader_schedule(status, reader.network_upgrade_schedule()) {
            return true;
        }
        attestation.withdraw_allowance();
        let fence = reader.event_fence();
        let lag = status.fence.as_ref().map_or(0, |writer| {
            writer
                .chain_epoch_id
                .saturating_sub(fence.chain_epoch_id().value())
        });
        self.publish_storage(ReadinessState::replica_lagging(
            lag,
            Some(fence.visible_tip().height.value()),
        ));
        false
    }

    /// Publishes the status of the chain epoch `reader` serves.
    fn publish_served_epoch(&self, reader: &RocksDbCanonicalReader) {
        self.inputs
            .runtime_readiness()
            .set_served_chain_epoch(&reader.chain_epoch());
    }

    pub(crate) fn publish_shutting_down(&self) {
        self.inputs.publish_shutting_down();
    }
}

#[derive(Clone, Debug)]
pub(crate) struct LightWalletServingConfig {
    pub(crate) canonical_primary_path: PathBuf,
    pub(crate) canonical_secondary_root: PathBuf,
    pub(crate) network: Network,
    pub(crate) requirements: CanonicalStoreRequirements,
    pub(crate) reorg_policy: CanonicalReorgPolicy,
    pub(crate) resource_budget: RocksDbResourceBudget,
    pub(crate) catchup_interval: Duration,
    pub(crate) convergence_timeout: Duration,
    pub(crate) convergence_attempts: u8,
    pub(crate) staleness_ceiling: Duration,
    pub(crate) lag_threshold: u64,
}

pub(crate) struct LightWalletPublisher {
    config: LightWalletServingConfig,
    writer_status: CanonicalWriterStatusClient,
    readiness: LightWalletServingReadiness,
    slot: CanonicalReaderSlot,
    active: Arc<RocksDbCanonicalReader>,
    active_generation: usize,
    retired: Option<Arc<RocksDbCanonicalReader>>,
    stored_set_retry_at: Option<Instant>,
    /// Both generations use this cache and statistics base so retirement preserves
    /// the blocks and read counts from the replaced generation.
    resources: SharedSecondaryResources,
    /// Gates the memory sample of the open generations, whose table-cache
    /// lookups are too costly to repeat on every refresh.
    instance_memory_throttle: ResourceGaugeThrottle,
    /// Last attestation of the active reader by a following writer with a
    /// confirmed tip, and the halt the writer last reported, which
    /// writer-status failures republish.
    writer_attestation: WriterAttestation,
    /// Records how long each commit took to reach a published generation.
    visibility: ChainTipVisibilityObserver,
    /// Refreshes as soon as the writer announces a commit.
    chain_event_wake: ChainEventWake,
    #[cfg(test)]
    metrics_recorder: Option<Arc<metrics_exporter_prometheus::PrometheusRecorder>>,
}

impl LightWalletPublisher {
    /// Converges, admits, and publishes the first generation, or returns
    /// `None` once `shutdown` is cancelled, after closing any candidate it
    /// opened on a blocking thread.
    pub(crate) async fn bootstrap(
        config: LightWalletServingConfig,
        readiness: LightWalletServingReadiness,
        writer_status: CanonicalWriterStatusClient,
        shutdown: &CancellationToken,
    ) -> Result<Option<(Self, CanonicalReaderSlot)>, LightWalletServingError> {
        let mut writer_status =
            writer_status.with_request_timeout(WALLET_INGEST_CONTROL_REQUEST_TIMEOUT);
        let resources = SharedSecondaryResources::new(config.resource_budget);
        let mut writer_attestation =
            WriterAttestation::new(config.network, config.staleness_ceiling)
                .publishing_upgrade_park_to(readiness.dependencies().canonical_admission().clone());
        let Some((reader, attesting_status)) = admit_first_generation(
            &mut writer_status,
            &config,
            &resources,
            FirstGenerationServing {
                attestation: &mut writer_attestation,
                readiness: &readiness,
                shutdown,
            },
        )
        .await?
        else {
            return Ok(None);
        };
        let reader = Arc::new(reader);
        let slot = CanonicalReaderSlot::new(Arc::clone(&reader));
        let visible_height = reader.event_fence().visible_tip().height.value();
        let refusal = writer_attestation.observe(&attesting_status, Some(visible_height));
        if refusal.is_none() {
            writer_attestation.attest();
        }
        readiness.publish_served_epoch(&reader);
        readiness.publish_storage(
            refusal.unwrap_or_else(|| ReadinessState::ready(Some(visible_height))),
        );
        let publisher = Self {
            config,
            writer_status,
            readiness,
            slot: slot.clone(),
            active: reader,
            active_generation: 0,
            retired: None,
            stored_set_retry_at: None,
            resources,
            instance_memory_throttle: ResourceGaugeThrottle::for_instance_memory(),
            writer_attestation,
            visibility: ChainTipVisibilityStage::ReaderPublished.observe_from_now(),
            chain_event_wake: ChainEventWake::none(),
            #[cfg(test)]
            metrics_recorder: None,
        };
        publisher.record_resource_gauges().await;
        Ok(Some((publisher, slot)))
    }

    /// Refreshes the served generation as soon as `wake` reports that the
    /// writer committed, as well as on every catch-up interval.
    #[must_use]
    pub(crate) fn with_chain_event_wake(mut self, wake: ChainEventWake) -> Self {
        self.chain_event_wake = wake;
        self
    }

    /// Refreshes the served generation until `cancel` is cancelled, then
    /// closes the publisher's secondaries on a blocking thread once
    /// `serving_drained` is cancelled. The task fails when that teardown
    /// fails.
    ///
    /// A refresh runs every catch-up interval, but at least every half
    /// staleness ceiling, when the chain-event wake reports a commit, and
    /// when the staleness ceiling passes.
    pub(crate) fn spawn(
        mut self,
        cancel: CancellationToken,
        serving_drained: CancellationToken,
    ) -> JoinHandle<Result<(), LightWalletServingError>> {
        tokio::spawn(async move {
            // Refreshing at least every half ceiling lets a writer that
            // answers attest the reader before the ceiling passes. The
            // deadline ends admission only for a refresh left unanswered,
            // even while it still runs, or for a loop that starts late.
            let refresh_interval = self
                .writer_attestation
                .refresh_interval(self.config.catchup_interval);
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    () = tokio::time::sleep(refresh_interval) => {}
                    () = self.chain_event_wake.announced() => {}
                    () = self.writer_attestation.stale_deadline().passed() => {}
                }
                let deadline = self.writer_attestation.stale_deadline();
                let admission = self.readiness.inputs.canonical_admission().clone();
                if let Err(error) = refresh_within_stale_deadline(
                    deadline,
                    &admission,
                    Box::pin(self.refresh_once(&cancel)),
                )
                .await
                {
                    tear_down_on_blocking_thread(self).await?;
                    return Err(error);
                }
                if cancel.is_cancelled() {
                    break;
                }
                self.writer_attestation.end_lapsed_allowance();
                self.record_resource_gauges().await;
            }
            serving_drained.cancelled().await;
            tear_down_on_blocking_thread(self).await
        })
    }

    #[allow(
        clippy::too_many_lines,
        reason = "Replacement admission keeps writer attestation, generation leasing, and readiness transitions together."
    )]
    async fn refresh_once(
        &mut self,
        shutdown: &CancellationToken,
    ) -> Result<(), LightWalletServingError> {
        let active = Arc::clone(&self.active);
        self.readiness
            .begin_refresh(&mut self.writer_attestation, &active);
        let status = tokio::select! {
            biased;
            () = shutdown.cancelled() => return Ok(()),
            status = self.writer_status.fetch() => status,
        };
        let status = match status {
            Ok(status) => status,
            Err(_error) => {
                // A writer last seen parked keeps its halt through an outage;
                // only a valid status without the halt clears it.
                if let Some(halt) = self.writer_attestation.remembered_halt() {
                    self.readiness.publish_storage(halt);
                } else {
                    self.record_transport_failure(
                        active.event_fence().visible_tip().height.value(),
                    );
                }
                return Ok(());
            }
        };
        // A parked writer keeps attesting its frozen fence; the reader stays
        // published but refuses traffic with the writer's typed halt.
        if let Some(refusal) = self.writer_attestation.observe(
            &status,
            Some(active.event_fence().visible_tip().height.value()),
        ) {
            self.readiness.publish_storage(refusal);
            return Ok(());
        }
        let behind = match classify_canonical_writer_fence(
            &status,
            self.config.network,
            &expected_writer_fence(active.event_fence()),
        ) {
            CanonicalFenceRelation::Diverged(_) => {
                self.record_failure(
                    ReadinessCause::SchemaMismatch,
                    active.event_fence().visible_tip().height.value(),
                );
                return Ok(());
            }
            CanonicalFenceRelation::Matches => None,
            CanonicalFenceRelation::SecondaryBehind(behind) => Some(behind),
        };
        let lag = behind.map_or(0, |behind| behind.lag_chain_epochs);
        let accepts_active_schedule =
            self.readiness
                .observe_reader_schedule(&self.writer_attestation, &status, &active);
        let visible_height = Some(active.event_fence().visible_tip().height.value());
        if accepts_active_schedule && behind.is_none() {
            self.stored_set_retry_at = None;
            self.writer_attestation.attest();
            self.readiness.confirm_attestation();
            self.readiness
                .publish_storage(ReadinessState::ready(visible_height));
            return Ok(());
        }
        if let Some(retry_at) = self.stored_set_retry_at {
            self.readiness
                .publish_storage(ReadinessState::not_ready(ReadinessCause::SchemaMismatch));
            if Instant::now() < retry_at {
                return Ok(());
            }
        } else if let Some(behind) = behind.filter(|_| accepts_active_schedule) {
            if lag <= self.config.lag_threshold {
                self.readiness
                    .publish_storage(ReadinessState::ready_with_target(
                        visible_height,
                        Some(behind.writer_visible_tip_height),
                    ));
            } else if let Some(staleness) = self.writer_attestation.stale_allowance() {
                self.readiness
                    .publish_storage(ReadinessState::serving_pair_stale(
                        lag,
                        staleness.as_secs(),
                        visible_height,
                    ));
            } else {
                self.record_failure(
                    ReadinessCause::ReplicaLagging {
                        lag_chain_epochs: lag,
                    },
                    active.event_fence().visible_tip().height.value(),
                );
            }
        }
        if let Some(retired) = self.retired.take() {
            // A request or a read in flight still holds the retired
            // generation, whose secondary path the candidate reopens.
            let retired = match Arc::try_unwrap(retired).map(RocksDbCanonicalReader::into_secondary)
            {
                Ok(Ok(secondary)) => secondary,
                Ok(Err(reader)) => {
                    self.retired = Some(Arc::new(reader));
                    return Ok(());
                }
                Err(retired) => {
                    self.retired = Some(retired);
                    return Ok(());
                }
            };
            if let Err(error) = tokio::task::spawn_blocking(move || drop(retired)).await {
                tracing::error!(
                    target: "zinder::compat_lightwalletd",
                    event = "light_wallet_serving_retired_generation_teardown_failed",
                    error = %error,
                    "retired light-wallet serving generation teardown failed"
                );
            }
        }
        let candidate_generation = (self.active_generation + 1) % GENERATION_COUNT;
        let converged = converge_candidate(
            &mut self.writer_status,
            &self.config,
            CandidateGeneration {
                resources: &self.resources,
                generation: candidate_generation,
            },
            ServedReader {
                attestation: &mut self.writer_attestation,
                readiness: &self.readiness,
                active: Some(&active),
            },
            shutdown,
        )
        .await;
        if let Err(failure) = &converged
            && let Some(refusal) = failure.header_refusal()
        {
            return self
                .readiness
                .report_header_refusal(refusal)
                .map_err(|error| {
                    LightWalletServingError::Storage(CanonicalStoreError::Header(error))
                });
        }
        // A halt or store damage a status read during convergence reported
        // outlasts the failure that ended it.
        if let (Err(_), Some(halt)) = (&converged, self.writer_attestation.remembered_halt()) {
            self.readiness.publish_storage(halt);
            return Ok(());
        }
        let (candidate, attesting_status) = match converged {
            Ok(Some(converged)) => converged,
            Ok(None) => return Ok(()),
            Err(ConvergenceFailure::WriterStatusTransport(_)) => {
                let cause = self.writer_attestation.stale_allowance().map_or(
                    ReadinessCause::WriterStatusUnavailable,
                    |staleness| ReadinessCause::ServingPairStale {
                        lag_chain_epochs: lag,
                        staleness_seconds: staleness.as_secs(),
                    },
                );
                self.record_failure(cause, active.event_fence().visible_tip().height.value());
                return Ok(());
            }
            Err(ConvergenceFailure::WriterAhead) => {
                let cause = self.writer_attestation.stale_allowance().map_or(
                    ReadinessCause::ReplicaLagging {
                        lag_chain_epochs: lag,
                    },
                    |staleness| ReadinessCause::ServingPairStale {
                        lag_chain_epochs: lag,
                        staleness_seconds: staleness.as_secs(),
                    },
                );
                self.record_failure(cause, active.event_fence().visible_tip().height.value());
                return Ok(());
            }
            Err(ConvergenceFailure::WriterFenceDiverged) => {
                self.record_failure(
                    ReadinessCause::SchemaMismatch,
                    active.event_fence().visible_tip().height.value(),
                );
                return Ok(());
            }
            Err(ConvergenceFailure::Storage(_)) => {
                self.record_failure(
                    ReadinessCause::StorageUnavailable,
                    active.event_fence().visible_tip().height.value(),
                );
                return Ok(());
            }
        };
        let stored_set = active.secondary().stored_set();
        let stored_set_changed = candidate.stored_set() != stored_set;
        let admitted = admit_generation(candidate, Some(stored_set)).await;
        if shutdown.is_cancelled() {
            close_unpublished_generation(admitted.ok()).await;
            return Ok(());
        }
        let reader = match admitted {
            Ok(reader) => reader,
            Err(LightWalletServingError::Storage(CanonicalStoreError::Header(refusal))) => {
                self.readiness
                    .report_header_refusal(refusal)
                    .map_err(CanonicalStoreError::Header)?;
                return Ok(());
            }
            Err(error) => {
                if stored_set_changed {
                    self.writer_attestation.withdraw_allowance();
                    self.stored_set_retry_at = Some(Instant::now() + STORED_SET_RETRY_DELAY);
                }
                let cause = if matches!(error, LightWalletServingError::Storage(_)) {
                    ReadinessCause::SchemaMismatch
                } else {
                    ReadinessCause::StorageUnavailable
                };
                tracing::warn!(%error, "refusing light-wallet replacement generation");
                self.record_failure(cause, active.event_fence().visible_tip().height.value());
                return Ok(());
            }
        };
        self.stored_set_retry_at = None;
        let reader = Arc::new(reader);
        drop(self.slot.publish(Arc::clone(&reader)));
        self.retired = Some(std::mem::replace(&mut self.active, Arc::clone(&reader)));
        self.active_generation = candidate_generation;
        self.readiness.publish_served_epoch(&reader);
        let served_epoch = reader.chain_epoch();
        self.visibility
            .observe_commit(served_epoch.id, served_epoch.created_at);
        // The writer can park between the first fetch and the one that
        // attested the candidate; the attesting status decides, as at bootstrap.
        let visible_height = reader.event_fence().visible_tip().height.value();
        let refusal = self
            .writer_attestation
            .observe(&attesting_status, Some(visible_height));
        if refusal.is_none() {
            self.writer_attestation.attest();
            self.readiness.confirm_attestation();
        }
        self.readiness.publish_storage(
            refusal.unwrap_or_else(|| ReadinessState::ready(Some(visible_height))),
        );
        Ok(())
    }

    /// Publishes shared cache usage, cumulative tickers, and once per throttle
    /// interval the cache composition, per-column-family properties of the
    /// active generation, and the summed memory of the active generation and
    /// of a replaced one that requests still hold.
    ///
    /// The memory sample looks up every table file's reader, so it runs on
    /// the blocking pool instead of the publisher task.
    async fn record_resource_gauges(&self) {
        self.resources
            .record_resource_gauges(StoreRole::CanonicalSecondary);
        if !self.instance_memory_throttle.should_sample() {
            return;
        }
        let active = Arc::clone(&self.active);
        let retired = self.retired.clone();
        #[cfg(test)]
        let metrics_recorder = self.metrics_recorder.clone();
        let sampled = tokio::task::spawn_blocking(move || {
            let sample = || {
                active.secondary().record_block_cache_entry_gauges();
                active.secondary().record_column_family_property_gauges();
                std::iter::once(active)
                    .chain(retired)
                    .map(|generation| generation.secondary().instance_memory())
                    .sum()
            };
            #[cfg(test)]
            if let Some(recorder) = metrics_recorder {
                return metrics::with_local_recorder(recorder.as_ref(), sample);
            }
            sample()
        })
        .await;
        if let Ok(instances) = sampled {
            record_instance_memory_gauges(StoreRole::CanonicalSecondary, instances);
        }
    }

    fn record_failure(&self, cause: ReadinessCause, height: u32) {
        metrics::counter!(
            "zinder_compat_light_wallet_refresh_failures_total",
            "cause" => cause.metric_label()
        )
        .increment(1);
        tracing::warn!(
            target: "zinder::compat_lightwalletd",
            event = "light_wallet_serving_refresh_failed",
            cause = cause.metric_label(),
            height,
            "light-wallet serving refresh failed"
        );
        self.readiness.publish_storage(ReadinessState {
            cause,
            current_height: Some(height),
            target_height: None,
            phase: None,
        });
    }

    fn record_transport_failure(&self, height: u32) {
        self.record_failure(
            transport_failure_cause(self.writer_attestation.stale_allowance()),
            height,
        );
    }
}

/// Converges and admits the first generation, waiting out a writer the
/// reader started ahead of.
///
/// A reader can start while the canonical writer still reopens its store or
/// while its secondary trails the writer. Lag, a writer-status outage, and a
/// table file that compaction deleted under the candidate therefore retry
/// after the catch-up interval instead of ending bootstrap, and readiness
/// reports why the reader is not serving yet. A store whose reorg window is
/// still smaller than the reader's retries only until the writer first
/// answers writer status, because the writer raises the window before it
/// answers. A migration journal also delays admission. A different network,
/// an incompatible header, or a diverged fence ends bootstrap at once.
///
/// Returns `None` once `shutdown` is cancelled, after closing any candidate
/// or admitted reader on a blocking thread.
async fn admit_first_generation(
    writer_status: &mut CanonicalWriterStatusClient,
    config: &LightWalletServingConfig,
    resources: &SharedSecondaryResources,
    serving: FirstGenerationServing<'_>,
) -> Result<Option<(RocksDbCanonicalReader, CanonicalWriterStatusResponse)>, LightWalletServingError>
{
    let FirstGenerationServing {
        attestation,
        readiness,
        shutdown,
    } = serving;
    let mut waiting_on = None;
    loop {
        let converged = converge_candidate(
            writer_status,
            config,
            CandidateGeneration {
                resources,
                generation: 0,
            },
            ServedReader {
                attestation: &mut *attestation,
                readiness,
                active: None,
            },
            shutdown,
        )
        .await;
        let failure = match converged {
            Ok(None) => return Ok(None),
            Ok(Some((candidate, attesting_status))) => {
                let admitted = admit_generation(candidate, None).await;
                if shutdown.is_cancelled() {
                    close_unpublished_generation(admitted.ok()).await;
                    return Ok(None);
                }
                match admitted {
                    Ok(reader) => return Ok(Some((reader, attesting_status))),
                    Err(error) => ConvergenceFailure::Storage(error),
                }
            }
            Err(failure) => failure,
        };
        if let Some(refusal) = failure.header_refusal() {
            readiness
                .report_header_refusal(refusal)
                .map_err(CanonicalStoreError::Header)?;
        } else {
            let waits_out = tokio::select! {
                biased;
                () = shutdown.cancelled() => return Ok(None),
                waits_out = bootstrap_waits_out(writer_status, &failure) => waits_out,
            };
            if !waits_out {
                return Err(failure.into_bootstrap_error());
            }
            // A writer last seen parked keeps its halt while bootstrap waits.
            readiness.publish_storage(
                attestation
                    .remembered_halt()
                    .unwrap_or_else(|| failure.bootstrap_readiness(config.lag_threshold)),
            );
        }
        failure.log_bootstrap_wait(&mut waiting_on);
        tokio::select! {
            () = shutdown.cancelled() => return Ok(None),
            () = tokio::time::sleep(config.catchup_interval) => {}
        }
    }
}

/// The readiness the first generation publishes to, and the signal that
/// ends its wait.
struct FirstGenerationServing<'a> {
    attestation: &'a mut WriterAttestation,
    readiness: &'a LightWalletServingReadiness,
    shutdown: &'a CancellationToken,
}

/// Returns whether bootstrap retries after `failure` instead of failing.
async fn bootstrap_waits_out(
    writer_status: &mut CanonicalWriterStatusClient,
    failure: &ConvergenceFailure,
) -> bool {
    if failure.awaits_reorg_window_raise() {
        if writer_status.has_answered() {
            return false;
        }
        // A writer that answers has finished revising store control, so the
        // admission of the next open is final.
        if let Err(status_error) = writer_status.fetch().await {
            tracing::debug!(
                target: "zinder::compat_lightwalletd",
                event = "light_wallet_serving_bootstrap_waiting",
                error = %status_error,
                "canonical writer has not answered since the candidate admission refusal"
            );
        }
        return true;
    }
    failure.is_transient()
}

fn transport_failure_cause(stale_allowance: Option<Duration>) -> ReadinessCause {
    stale_allowance.map_or(ReadinessCause::WriterStatusUnavailable, |staleness| {
        ReadinessCause::ServingPairStale {
            lag_chain_epochs: 0,
            staleness_seconds: staleness.as_secs(),
        }
    })
}

async fn open_generation(
    config: &LightWalletServingConfig,
    candidate: CandidateGeneration<'_>,
) -> Result<RocksDbCanonicalSecondary, LightWalletServingError> {
    let CandidateGeneration {
        resources,
        generation,
    } = candidate;
    let primary = config.canonical_primary_path.clone();
    let secondary_root = config.canonical_secondary_root.clone();
    let network = config.network;
    let requirements = config.requirements.clone();
    let reorg = config.reorg_policy;
    let resources = RocksDbOpenResources::from(resources);
    tokio::task::spawn_blocking(move || {
        let secondary = secondary_root.join(format!("generation-{generation}"));
        std::fs::create_dir_all(&secondary).map_err(|error| {
            LightWalletServingError::Runtime(format!(
                "cannot create light-wallet canonical secondary: {error}"
            ))
        })?;
        RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
            primary,
            secondary,
            network,
            requirements,
            reorg,
            resources,
        )
        .map_err(LightWalletServingError::Storage)
    })
    .await
    .map_err(|error| {
        LightWalletServingError::Runtime(format!("light-wallet secondary task failed: {error}"))
    })?
}

/// Admits a converged candidate as the reader requests read, reading the
/// chain epoch it serves.
async fn admit_generation(
    mut candidate: RocksDbCanonicalSecondary,
    admitted_stored_set: Option<CanonicalStoredSet>,
) -> Result<RocksDbCanonicalReader, LightWalletServingError> {
    tokio::task::spawn_blocking(move || {
        if let Some(expected) = admitted_stored_set {
            candidate.require_stored_set(expected)?;
        }
        // The writer can attest the same fence after switching generations.
        candidate.check_generation()?;
        RocksDbCanonicalReader::new(candidate).map_err(LightWalletServingError::Admission)
    })
    .await
    .map_err(|error| {
        LightWalletServingError::Runtime(format!("light-wallet admission task failed: {error}"))
    })?
}

async fn catch_up_generation(
    mut candidate: RocksDbCanonicalSecondary,
) -> Result<RocksDbCanonicalSecondary, LightWalletServingError> {
    Ok(
        tokio::task::spawn_blocking(move || candidate.try_catch_up().map(|_| candidate))
            .await
            .map_err(|error| {
                LightWalletServingError::Runtime(format!(
                    "light-wallet catch-up task failed: {error}"
                ))
            })??,
    )
}

/// The generation slot a candidate opens in, on the publisher's shared cache.
#[derive(Clone, Copy)]
struct CandidateGeneration<'a> {
    resources: &'a SharedSecondaryResources,
    generation: usize,
}

struct CandidateFenceProbe<'a> {
    writer_status: &'a mut CanonicalWriterStatusClient,
    candidate: Option<RocksDbCanonicalSecondary>,
    served: ServedReader<'a>,
    /// A busy writer, like an outstanding RPC, gives no evidence of replica lag.
    awaiting_writer_status: bool,
}

/// The reader a converging candidate would replace, which every writer
/// status the convergence reads may refuse.
struct ServedReader<'a> {
    attestation: &'a mut WriterAttestation,
    readiness: &'a LightWalletServingReadiness,
    /// The published reader, or `None` at bootstrap.
    active: Option<&'a RocksDbCanonicalReader>,
}

impl CanonicalFenceProbe for CandidateFenceProbe<'_> {
    type Error = ConvergenceFailure;

    async fn catch_up(&mut self) -> Result<Option<CanonicalWriterFence>, ConvergenceFailure> {
        let candidate = self.candidate.take().ok_or_else(candidate_unavailable)?;
        let candidate = catch_up_generation(candidate)
            .await
            .map_err(ConvergenceFailure::Storage)?;
        let fence = expected_writer_fence(candidate.event_fence());
        self.candidate = Some(candidate);
        Ok(Some(fence))
    }

    async fn writer_status(&mut self) -> Result<CanonicalWriterStatusResponse, ConvergenceFailure> {
        self.awaiting_writer_status = true;
        let status = self.writer_status.fetch().await;
        self.awaiting_writer_status = status.is_err();
        status.map_err(ConvergenceFailure::WriterStatusTransport)
    }

    fn writer_busy(&self, error: &Self::Error) -> bool {
        matches!(error, ConvergenceFailure::WriterStatusTransport(status)
            if status.code() == tonic::Code::ResourceExhausted)
    }

    fn attests_writer_schedule(&self, status: &CanonicalWriterStatusResponse) -> bool {
        self.candidate.as_ref().is_some_and(|candidate| {
            LightWalletServingReadiness::accepts_reader_schedule(
                status,
                candidate.network_upgrade_schedule(),
            )
        })
    }

    fn observe_writer_status(&mut self, status: &CanonicalWriterStatusResponse) {
        let height = self
            .served
            .active
            .map(|reader| reader.event_fence().visible_tip().height.value());
        if let Some(refusal) = self.served.attestation.observe(status, height) {
            self.served.readiness.publish_storage(refusal);
        } else if let Some(reader) = self.served.active {
            self.served
                .readiness
                .observe_reader_schedule(self.served.attestation, status, reader);
        }
    }
}

fn candidate_unavailable() -> ConvergenceFailure {
    ConvergenceFailure::Storage(LightWalletServingError::Runtime(
        "light-wallet candidate is unavailable".to_owned(),
    ))
}

/// Opens a candidate in `generation`, converges it on the writer fence, and
/// returns it with the writer status that attested it, or `None` on shutdown.
async fn converge_candidate<'a>(
    writer_status: &'a mut CanonicalWriterStatusClient,
    config: &LightWalletServingConfig,
    generation: CandidateGeneration<'_>,
    served: ServedReader<'a>,
    shutdown: &CancellationToken,
) -> Result<Option<(RocksDbCanonicalSecondary, CanonicalWriterStatusResponse)>, ConvergenceFailure>
{
    let retry_delay = config.catchup_interval.min(CONVERGENCE_RETRY_DELAY_CAP);
    if shutdown.is_cancelled() {
        return Ok(None);
    }
    let opened = open_generation(config, generation).await;
    if shutdown.is_cancelled() {
        close_unpublished_generation(opened.ok()).await;
        return Ok(None);
    }
    let candidate = opened.map_err(ConvergenceFailure::Storage)?;
    let mut probe = CandidateFenceProbe {
        writer_status,
        candidate: Some(candidate),
        served,
        awaiting_writer_status: false,
    };
    let outcome = converge_on_canonical_writer_fence(
        &mut probe,
        config.network,
        CanonicalFenceConvergencePolicy {
            timeout: config.convergence_timeout,
            max_attempts: NonZeroU32::new(u32::from(config.convergence_attempts.max(1))),
            initial_delay: retry_delay,
            max_delay: retry_delay,
        },
        shutdown,
    )
    .await;
    let unpublished = match outcome {
        Ok(CanonicalFenceConvergence::Converged(attesting_status)) => {
            let candidate = probe.candidate.ok_or_else(candidate_unavailable)?;
            return Ok(Some((candidate, *attesting_status)));
        }
        Ok(CanonicalFenceConvergence::Cancelled) => Ok(None),
        Err(CanonicalFenceConvergenceError::DidNotConverge) if probe.awaiting_writer_status => Err(
            ConvergenceFailure::WriterStatusTransport(tonic::Status::deadline_exceeded(
                "writer status unavailable within the convergence bounds",
            )),
        ),
        Ok(CanonicalFenceConvergence::Trailing(_))
        | Err(CanonicalFenceConvergenceError::DidNotConverge) => {
            Err(ConvergenceFailure::WriterAhead)
        }
        Err(CanonicalFenceConvergenceError::Probe(failure)) => Err(failure),
        Err(CanonicalFenceConvergenceError::Diverged(_)) => {
            Err(ConvergenceFailure::WriterFenceDiverged)
        }
    };
    close_unpublished_generation(probe.candidate).await;
    unpublished
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod teardown_tests;
