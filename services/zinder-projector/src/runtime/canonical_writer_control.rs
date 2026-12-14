//! Authenticated client for canonical event, fence, lease, and checkpoint admission.

use sha2::{Digest as _, Sha256};
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use zinder_core::UnixTimestampMillis;
use zinder_proto::v1::ingest::{
    AcquireCanonicalProjectionBuildLeaseRequest, CanonicalEventPageRequest,
    CanonicalEventPageResponse, CanonicalProjectionBuildLease,
    CanonicalProjectionBuildLeaseResponse, CanonicalWriterStatusResponse,
    CreateCanonicalOwnerCheckpointRequest, CreateCanonicalOwnerCheckpointResponse,
    ReadmitCanonicalOwnerCheckpointRequest, ReleaseCanonicalProjectionBuildLeaseRequest,
    RenewCanonicalProjectionBuildLeaseRequest, ReportWalletProjectionFenceRequest,
    WalletProjectionFence, canonical_control_client::CanonicalControlClient,
    ingest_control_client::IngestControlClient,
};
use zinder_runtime::{
    AuthenticatedChannel, BearerToken, BearerTokenConnectError, CanonicalWriterStatusClient,
    ChainEventWake, bearer_metadata, connect_zinder_grpc_at_startup,
};
use zinder_wallet_projection::WalletCanonicalSourceIdentity;

/// Computes a restart-stable canonical retention lease identity unique to this wallet store.
pub(crate) fn parked_following_lease_id(
    wallet_database_identity: &[u8],
    wallet_path: &std::path::Path,
) -> [u8; 16] {
    let resolved_path =
        std::fs::canonicalize(wallet_path).unwrap_or_else(|_| wallet_path.to_path_buf());
    #[cfg(unix)]
    let path_bytes = std::os::unix::ffi::OsStrExt::as_bytes(resolved_path.as_os_str());
    #[cfg(not(unix))]
    let owned_path_bytes = resolved_path.to_string_lossy().into_owned();
    #[cfg(not(unix))]
    let path_bytes = owned_path_bytes.as_bytes();

    let mut hasher = Sha256::new();
    hasher.update(b"zinder-parked-following-lease-v1");
    hasher.update(
        u64::try_from(wallet_database_identity.len())
            .unwrap_or(u64::MAX)
            .to_le_bytes(),
    );
    hasher.update(wallet_database_identity);
    hasher.update(
        u64::try_from(path_bytes.len())
            .unwrap_or(u64::MAX)
            .to_le_bytes(),
    );
    hasher.update(path_bytes);
    let digest = hasher.finalize();
    let mut lease_id = [0_u8; 16];
    lease_id.copy_from_slice(&digest[..16]);
    lease_id
}

/// Per-wallet canonical retention lease state tracked across parked following and resume.
pub(crate) struct ParkedRetentionLeaseState {
    pub(crate) lease_id: [u8; 16],
    pub(crate) held: Option<CanonicalRetentionLease>,
    pub(crate) clear_persisted_on_advance: bool,
}

impl ParkedRetentionLeaseState {
    pub(crate) const fn new(lease_id: [u8; 16]) -> Self {
        Self {
            lease_id,
            held: None,
            clear_persisted_on_advance: true,
        }
    }
}

/// Exact lease identity and anchor held while a parked follower prevents cursor expiry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CanonicalRetentionLease {
    lease_id: [u8; 16],
    generation: u64,
    anchor_chain_epoch_id: u64,
    anchor_event_cursor: Vec<u8>,
    expires_at: UnixTimestampMillis,
}

impl CanonicalRetentionLease {
    /// Creates a retention lease anchored at an admitted canonical event fence.
    pub(crate) const fn new(
        lease_id: [u8; 16],
        anchor_chain_epoch_id: u64,
        anchor_event_cursor: Vec<u8>,
        expires_at: UnixTimestampMillis,
    ) -> Self {
        Self {
            lease_id,
            generation: 0,
            anchor_chain_epoch_id,
            anchor_event_cursor,
            expires_at,
        }
    }

    /// Returns a renewal preserving the lease identity, generation, and canonical anchor.
    pub(crate) fn renewed(&self, expires_at: UnixTimestampMillis) -> Self {
        Self {
            expires_at,
            ..self.clone()
        }
    }

    /// Returns the current exclusive expiry timestamp.
    pub(crate) const fn expires_at(&self) -> UnixTimestampMillis {
        self.expires_at
    }

    /// Returns whether this lease protects the exact canonical epoch and event cursor.
    pub(crate) fn matches_anchor(&self, chain_epoch_id: u64, event_cursor: &[u8]) -> bool {
        self.anchor_chain_epoch_id == chain_epoch_id && self.anchor_event_cursor == event_cursor
    }

    fn into_proto(self) -> CanonicalProjectionBuildLease {
        CanonicalProjectionBuildLease {
            lease_id: self.lease_id.to_vec(),
            generation: self.generation,
            anchor_chain_epoch_id: self.anchor_chain_epoch_id,
            anchor_event_cursor: self.anchor_event_cursor,
            expires_at_unix_millis: self.expires_at.value(),
        }
    }

    fn from_proto(
        proto: CanonicalProjectionBuildLease,
    ) -> Result<Self, CanonicalWriterControlError> {
        let lease_id = <[u8; 16]>::try_from(proto.lease_id).map_err(|bytes| {
            CanonicalWriterControlError::InvalidResponse(format!(
                "canonical lease id has {} bytes, expected 16",
                bytes.len()
            ))
        })?;
        if proto.anchor_event_cursor.is_empty() {
            return Err(CanonicalWriterControlError::InvalidResponse(
                "canonical lease response omitted its event cursor".to_owned(),
            ));
        }
        if proto.generation == 0 {
            return Err(CanonicalWriterControlError::InvalidResponse(
                "canonical lease response omitted its generation".to_owned(),
            ));
        }
        Ok(Self {
            lease_id,
            generation: proto.generation,
            anchor_chain_epoch_id: proto.anchor_chain_epoch_id,
            anchor_event_cursor: proto.anchor_event_cursor,
            expires_at: UnixTimestampMillis::new(proto.expires_at_unix_millis),
        })
    }
}

#[derive(Clone)]
pub(crate) struct CanonicalWriterControlClient {
    channel: AuthenticatedChannel,
    client: CanonicalControlClient<AuthenticatedChannel>,
    ingest_control: IngestControlClient<AuthenticatedChannel>,
    writer_status: CanonicalWriterStatusClient,
    checkpoint_bearer_token: Option<BearerToken>,
}

impl CanonicalWriterControlClient {
    /// Connects through the common authenticated Zinder transport.
    #[cfg(test)]
    pub(crate) async fn connect(
        endpoint: &str,
        bearer_token: Option<&BearerToken>,
        checkpoint_bearer_token: Option<&BearerToken>,
    ) -> Result<Self, CanonicalWriterControlError> {
        let channel = zinder_runtime::connect_zinder_grpc(endpoint, bearer_token).await?;
        Ok(Self::from_channel(channel, checkpoint_bearer_token))
    }

    /// Connects while the projector starts, dialing again after each dial
    /// that times out, so a writer that is slow to come up delays startup
    /// instead of ending it. Returns `None` when `cancel` fires first.
    pub(crate) async fn connect_at_startup(
        endpoint: &str,
        bearer_token: Option<&BearerToken>,
        checkpoint_bearer_token: Option<&BearerToken>,
        cancel: &CancellationToken,
    ) -> Result<Option<Self>, CanonicalWriterControlError> {
        Ok(
            connect_zinder_grpc_at_startup(endpoint, bearer_token, cancel)
                .await?
                .map(|channel| Self::from_channel(channel, checkpoint_bearer_token)),
        )
    }

    fn from_channel(
        channel: AuthenticatedChannel,
        checkpoint_bearer_token: Option<&BearerToken>,
    ) -> Self {
        Self {
            writer_status: CanonicalWriterStatusClient::from_channel(channel.clone()),
            ingest_control: IngestControlClient::new(channel.clone()),
            client: CanonicalControlClient::new(channel.clone()),
            channel,
            checkpoint_bearer_token: checkpoint_bearer_token.cloned(),
        }
    }

    /// Subscribes to the writer's `VisibleChainEvents` stream on this
    /// connection until `cancel` fires, and returns a wake that resolves once
    /// per newer event the stream delivers.
    ///
    /// The subscription starts at the writer's live tail and reconnects after
    /// [`COMMIT_WAKE_RECONNECT_BACKOFF`] when it fails or ends. While it is
    /// down the wake stays quiet, and the follow poll alone paces the loop.
    pub(crate) fn spawn_commit_wake(&self, cancel: &CancellationToken) -> ChainEventWake {
        let (event_sequences, receiver) = tokio::sync::watch::channel(0_u64);
        // Built before the task starts, so it misses no event the task receives.
        let wake = ChainEventWake::from_event_sequences(receiver);
        let channel = self.channel.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            while cancel
                .run_until_cancelled(async {
                    follow_writer_commits(channel.clone(), &event_sequences).await;
                    tokio::time::sleep(COMMIT_WAKE_RECONNECT_BACKOFF).await;
                })
                .await
                .is_some()
            {}
        });
        wake
    }

    /// Starts telling the writer the fence of each wallet transition the
    /// projector applies, through `IngestControl.ReportWalletProjectionFence`,
    /// so the writer can wake colocated readers on it.
    ///
    /// Reports run on their own task and never hold up following. Each
    /// report is bounded by [`WALLET_PROJECTION_FENCE_REPORT_TIMEOUT`], and a
    /// newer fence replaces a report still in flight. A writer that does not
    /// implement the RPC is not asked again; any other failure is logged and
    /// the next fence is reported. The task ends with `cancel` or when the
    /// returned reporter is dropped, even while a report is in flight.
    pub(crate) fn spawn_wallet_projection_fence_reports(
        &self,
        cancel: &CancellationToken,
    ) -> WalletProjectionFenceReports {
        let (sender, mut fences) = tokio::sync::watch::channel(None);
        let mut client = self.ingest_control.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            // Whether a fence arrived while the previous one was reported.
            let mut newer_pending = false;
            loop {
                if !newer_pending {
                    tokio::select! {
                        biased;
                        () = cancel.cancelled() => return,
                        changed = fences.changed() => {
                            if changed.is_err() {
                                return;
                            }
                        }
                    }
                }
                newer_pending = false;
                let fence = *fences.borrow_and_update();
                let Some(fence) = fence else {
                    continue;
                };
                let report = tokio::time::timeout(
                    WALLET_PROJECTION_FENCE_REPORT_TIMEOUT,
                    client.report_wallet_projection_fence(ReportWalletProjectionFenceRequest {
                        fence: Some(fence),
                    }),
                );
                // A newer fence, cancellation, or a dropped reporter ends a
                // report still in flight, so a writer that stops answering
                // never holds the task.
                let outcome = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    changed = fences.changed() => {
                        if changed.is_err() {
                            return;
                        }
                        newer_pending = true;
                        continue;
                    }
                    outcome = report => outcome,
                };
                match outcome {
                    Ok(Ok(_)) => {}
                    Ok(Err(status)) if status.code() == tonic::Code::Unimplemented => {
                        tracing::info!(
                            target: "zinder::projector",
                            event = "wallet_projection_fence_reports_unsupported",
                            "the canonical writer does not relay wallet projection fences; readers catch up on their timer"
                        );
                        return;
                    }
                    Ok(Err(status)) => {
                        tracing::debug!(
                            target: "zinder::projector",
                            event = "wallet_projection_fence_report_failed",
                            code = ?status.code(),
                            "could not report a wallet projection fence"
                        );
                    }
                    Err(_elapsed) => {
                        tracing::debug!(
                            target: "zinder::projector",
                            event = "wallet_projection_fence_report_timed_out",
                            "a wallet projection fence report timed out"
                        );
                    }
                }
            }
        });
        WalletProjectionFenceReports { sender }
    }

    /// Reads the writer fence used to authenticate the canonical secondary.
    pub(crate) async fn writer_status(
        &mut self,
    ) -> Result<CanonicalWriterStatusResponse, CanonicalWriterControlError> {
        self.writer_status
            .fetch()
            .await
            .map_err(CanonicalWriterControlError::Status)
    }

    /// Reads one bounded retained-event page after an exact durable cursor.
    ///
    /// An empty cursor is deliberately not accepted here: the production
    /// projector always resumes from a READY wallet cursor or constructs a
    /// wallet at an explicitly retained canonical anchor. Starting from the
    /// writer's retention floor would silently skip a persisted wallet fence.
    pub(crate) async fn event_page(
        &mut self,
        from_cursor: &[u8],
        max_events: u32,
    ) -> Result<CanonicalEventPageResponse, CanonicalWriterControlError> {
        if from_cursor.is_empty() {
            return Err(CanonicalWriterControlError::InvalidRequest(
                "retained-event page requires a nonempty persisted cursor".to_owned(),
            ));
        }
        if max_events == 0 {
            return Err(CanonicalWriterControlError::InvalidRequest(
                "retained-event page limit must be nonzero".to_owned(),
            ));
        }
        self.client
            .event_page(CanonicalEventPageRequest {
                from_cursor: from_cursor.to_vec(),
                max_events,
            })
            .await
            .map(tonic::Response::into_inner)
            .map_err(CanonicalWriterControlError::Status)
    }

    /// Requests one canonical owner checkpoint under the writer's configured
    /// shared staging root. The endpoint's dedicated checkpoint capability is
    /// enforced by the canonical owner; this ordinary retained-event client is
    /// not a substitute for that authorization boundary.
    pub(crate) async fn create_owner_checkpoint(
        &mut self,
        candidate_id: String,
        staging_root_binding: Vec<u8>,
        expected_fence: zinder_proto::v1::ingest::CanonicalWriterFence,
    ) -> Result<CreateCanonicalOwnerCheckpointResponse, CanonicalWriterControlError> {
        let checkpoint_bearer_token = self.checkpoint_bearer_token.as_ref().ok_or_else(|| {
            CanonicalWriterControlError::InvalidRequest(
                "canonical checkpoint capability is not configured".to_owned(),
            )
        })?;
        let mut request = tonic::Request::new(CreateCanonicalOwnerCheckpointRequest {
            candidate_id,
            staging_root_binding,
            expected_fence: Some(expected_fence),
        });
        let metadata = bearer_metadata(checkpoint_bearer_token).map_err(|error| {
            CanonicalWriterControlError::InvalidRequest(format!(
                "could not encode canonical checkpoint capability: {error}"
            ))
        })?;
        request
            .metadata_mut()
            .insert("x-zinder-checkpoint-authorization", metadata);
        self.client
            .create_owner_checkpoint(request)
            .await
            .map(tonic::Response::into_inner)
            .map_err(CanonicalWriterControlError::Status)
    }

    /// Requires the canonical owner to cold-re-admit the exact physical
    /// checkpoint immediately before the wallet owner captures its matching
    /// checkpoint. The dedicated method capability remains mandatory.
    pub(crate) async fn readmit_owner_checkpoint(
        &mut self,
        candidate_id: String,
        staging_root_binding: Vec<u8>,
        expected_fence: zinder_proto::v1::ingest::CanonicalWriterFence,
        expected_database_identity: Vec<u8>,
    ) -> Result<CreateCanonicalOwnerCheckpointResponse, CanonicalWriterControlError> {
        let checkpoint_bearer_token = self.checkpoint_bearer_token.as_ref().ok_or_else(|| {
            CanonicalWriterControlError::InvalidRequest(
                "canonical checkpoint capability is not configured".to_owned(),
            )
        })?;
        let mut request = tonic::Request::new(ReadmitCanonicalOwnerCheckpointRequest {
            candidate_id,
            staging_root_binding,
            expected_fence: Some(expected_fence),
            expected_database_identity,
        });
        let metadata = bearer_metadata(checkpoint_bearer_token).map_err(|error| {
            CanonicalWriterControlError::InvalidRequest(format!(
                "could not encode canonical checkpoint capability: {error}"
            ))
        })?;
        request
            .metadata_mut()
            .insert("x-zinder-checkpoint-authorization", metadata);
        self.client
            .readmit_owner_checkpoint(request)
            .await
            .map(tonic::Response::into_inner)
            .map_err(CanonicalWriterControlError::Status)
    }

    /// Acquires pruning protection on `zinder-ingest` for an anchored event cursor.
    pub(crate) async fn acquire_retention_lease(
        &mut self,
        lease: CanonicalRetentionLease,
    ) -> Result<CanonicalRetentionLease, CanonicalWriterControlError> {
        let expected = lease.clone();
        let response = self
            .client
            .acquire_projection_build_lease(AcquireCanonicalProjectionBuildLeaseRequest {
                lease: Some(lease.into_proto()),
            })
            .await
            .map(tonic::Response::into_inner)
            .map_err(CanonicalWriterControlError::Status)?;
        require_acquired_lease_response(response, &expected)
    }

    /// Renews pruning protection without changing its identity, generation, or anchor.
    pub(crate) async fn renew_retention_lease(
        &mut self,
        lease: CanonicalRetentionLease,
    ) -> Result<CanonicalRetentionLease, CanonicalWriterControlError> {
        let expected = lease.clone();
        let response = self
            .client
            .renew_projection_build_lease(RenewCanonicalProjectionBuildLeaseRequest {
                lease: Some(lease.into_proto()),
            })
            .await
            .map(tonic::Response::into_inner)
            .map_err(CanonicalWriterControlError::Status)?;
        require_exact_lease_response(response, &expected)
    }

    /// Releases the exact generation-bearing lease identity on `zinder-ingest`.
    pub(crate) async fn release_retention_lease(
        &mut self,
        lease: &CanonicalRetentionLease,
    ) -> Result<(), CanonicalWriterControlError> {
        self.client
            .release_projection_build_lease(ReleaseCanonicalProjectionBuildLeaseRequest {
                lease: Some(lease.clone().into_proto()),
            })
            .await
            .map(|_| ())
            .map_err(CanonicalWriterControlError::Status)
    }
}

fn require_exact_lease_response(
    response: CanonicalProjectionBuildLeaseResponse,
    expected: &CanonicalRetentionLease,
) -> Result<CanonicalRetentionLease, CanonicalWriterControlError> {
    let observed = response.lease.ok_or_else(|| {
        CanonicalWriterControlError::InvalidResponse(
            "canonical lease response omitted the lease".to_owned(),
        )
    })?;
    let observed = CanonicalRetentionLease::from_proto(observed)?;
    if &observed != expected {
        return Err(CanonicalWriterControlError::InvalidResponse(
            "canonical lease response differs from the requested identity, anchor, or expiry"
                .to_owned(),
        ));
    }
    Ok(observed)
}

fn require_acquired_lease_response(
    response: CanonicalProjectionBuildLeaseResponse,
    expected: &CanonicalRetentionLease,
) -> Result<CanonicalRetentionLease, CanonicalWriterControlError> {
    let observed = response.lease.ok_or_else(|| {
        CanonicalWriterControlError::InvalidResponse(
            "canonical lease response omitted the acquired lease".to_owned(),
        )
    })?;
    let observed = CanonicalRetentionLease::from_proto(observed)?;
    if observed.lease_id != expected.lease_id
        || observed.anchor_chain_epoch_id != expected.anchor_chain_epoch_id
        || observed.anchor_event_cursor != expected.anchor_event_cursor
        || observed.expires_at != expected.expires_at
    {
        return Err(CanonicalWriterControlError::InvalidResponse(
            "canonical acquired lease response differs from the requested identity, anchor, or expiry"
                .to_owned(),
        ));
    }
    Ok(observed)
}

/// Authenticated canonical-control failure.
#[derive(Debug, Error)]
pub enum CanonicalWriterControlError {
    /// Connecting to canonical control failed.
    #[error(transparent)]
    Connect(#[from] BearerTokenConnectError),

    /// Canonical control RPC returned an error status.
    #[error("canonical control RPC failed: {0}")]
    Status(tonic::Status),

    /// Canonical control response contained invalid evidence or lease fields.
    #[error("canonical control returned invalid evidence: {0}")]
    InvalidResponse(String),

    /// Caller constructed an invalid canonical-control request.
    #[error("canonical control request is invalid: {0}")]
    InvalidRequest(String),
}

/// Wait before the projector subscribes to the writer's chain events again.
pub(crate) const COMMIT_WAKE_RECONNECT_BACKOFF: std::time::Duration =
    std::time::Duration::from_millis(500);

/// Forwards the event sequence of every chain event the writer sends on one
/// subscription into `event_sequences`, until the subscription fails or ends.
async fn follow_writer_commits(
    channel: AuthenticatedChannel,
    event_sequences: &tokio::sync::watch::Sender<u64>,
) {
    let mut client =
        zinder_proto::v1::ingest::ingest_control_client::IngestControlClient::new(channel);
    let response = match client
        .visible_chain_events(tonic::Request::new(
            zinder_store::event_stream_start_message(
                &zinder_store::EventStreamStartPosition::LiveTail,
            ),
        ))
        .await
    {
        Ok(response) => response,
        Err(status) => {
            tracing::debug!(
                target: "zinder::projector",
                event = "commit_wake_subscribe_failed",
                code = ?status.code(),
                "the writer's chain-event subscription failed; the follow poll paces the projector until it reconnects"
            );
            return;
        }
    };
    let mut events = response.into_inner();
    while let Ok(Some(envelope)) = events.message().await {
        event_sequences.send_if_modified(|latest| {
            let newer = envelope.event_sequence > *latest;
            if newer {
                *latest = envelope.event_sequence;
            }
            newer
        });
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CanonicalProjectionBuildLease, CanonicalProjectionBuildLeaseResponse,
        CanonicalRetentionLease, CanonicalWriterControlError, parked_following_lease_id,
        require_acquired_lease_response, require_exact_lease_response,
    };
    use tempfile::TempDir;
    use zinder_core::UnixTimestampMillis;

    /// Each chain event the writer sends on its `VisibleChainEvents` stream
    /// announces the projector's commit wake.
    #[tokio::test]
    async fn a_writer_chain_event_announces_the_commit_wake()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture =
            zinder_testkit::IngestControlFixture::spawn(zinder_core::Network::ZcashRegtest).await?;
        fixture.set_chain_events(&[zinder_proto::v1::chain::ChainEventEnvelope {
            event_sequence: 7,
            ..Default::default()
        }]);
        let client =
            super::CanonicalWriterControlClient::connect(fixture.endpoint(), None, None).await?;
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut wake = client.spawn_commit_wake(&cancel);

        tokio::time::timeout(std::time::Duration::from_secs(5), wake.announced())
            .await
            .map_err(|_| "a writer chain event did not announce the commit wake")?;

        cancel.cancel();
        fixture.shutdown().await?;
        Ok(())
    }

    /// Without chain events from the writer, the commit wake stays quiet, so
    /// the follow poll alone paces the projector.
    #[tokio::test]
    async fn a_writer_without_chain_events_never_announces_the_commit_wake()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture =
            zinder_testkit::IngestControlFixture::spawn(zinder_core::Network::ZcashRegtest).await?;
        let client =
            super::CanonicalWriterControlClient::connect(fixture.endpoint(), None, None).await?;
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut wake = client.spawn_commit_wake(&cancel);

        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(1_200), wake.announced())
                .await
                .is_err()
        );

        cancel.cancel();
        fixture.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn applied_wallet_fences_reach_the_writer_and_coalesce_to_the_newest() -> eyre::Result<()>
    {
        use zinder_proto::v1::ingest::WalletProjectionFence;
        let writer =
            zinder_testkit::IngestControlFixture::spawn(zinder_core::Network::ZcashRegtest).await?;
        let client = super::CanonicalWriterControlClient::connect(writer.endpoint(), None, None)
            .await
            .map_err(|error| eyre::eyre!("{error}"))?;
        let cancel = tokio_util::sync::CancellationToken::new();
        let reports = client.spawn_wallet_projection_fence_reports(&cancel);
        let fence = |event_sequence| WalletProjectionFence {
            chain_epoch_id: event_sequence,
            event_sequence,
            visible_tip_height: 100,
        };

        let reported = writer.next_reported_wallet_projection_fence();
        reports.report(fence(4));
        assert_eq!(reported.await?, fence(4));

        // Fences queued faster than they are reported end on the newest.
        reports.report(fence(5));
        reports.report(fence(6));
        let newest = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if writer.reported_wallet_projection_fence() == Some(fence(6)) {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(newest.is_ok(), "the newest fence was never reported");
        cancel.cancel();
        writer.shutdown().await
    }

    #[tokio::test]
    async fn a_newer_fence_replaces_a_report_the_writer_never_answers() -> eyre::Result<()> {
        use zinder_proto::v1::ingest::WalletProjectionFence;
        let writer =
            zinder_testkit::IngestControlFixture::spawn(zinder_core::Network::ZcashRegtest).await?;
        let client = super::CanonicalWriterControlClient::connect(writer.endpoint(), None, None)
            .await
            .map_err(|error| eyre::eyre!("{error}"))?;
        let cancel = tokio_util::sync::CancellationToken::new();
        let reports = client.spawn_wallet_projection_fence_reports(&cancel);
        let fence = |event_sequence| WalletProjectionFence {
            chain_epoch_id: event_sequence,
            event_sequence,
            visible_tip_height: 100,
        };

        writer.set_wallet_projection_fence_reports_stalled(true);
        reports.report(fence(7));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        writer.set_wallet_projection_fence_reports_stalled(false);
        let reported = writer.next_reported_wallet_projection_fence();
        reports.report(fence(8));
        let reported =
            tokio::time::timeout(super::WALLET_PROJECTION_FENCE_REPORT_TIMEOUT / 2, reported)
                .await
                .map_err(|_| eyre::eyre!("the newer fence waited for the stalled report"))??;
        assert_eq!(reported, fence(8));
        cancel.cancel();
        writer.shutdown().await
    }

    #[test]
    fn parked_following_lease_id_is_stable_across_path_spellings_and_isolated_per_wallet()
    -> Result<(), std::io::Error> {
        let directory = TempDir::new()?;
        let wallet_a = directory.path().join("wallet-a");
        let wallet_b = directory.path().join("wallet-b");
        std::fs::create_dir_all(&wallet_a)?;
        std::fs::create_dir_all(&wallet_b)?;
        let dotted_wallet_a = wallet_a.join(".").join("..").join("wallet-a");

        assert_eq!(
            parked_following_lease_id(b"db-identity-a", &wallet_a),
            parked_following_lease_id(b"db-identity-a", &dotted_wallet_a)
        );
        assert_ne!(
            parked_following_lease_id(b"db-identity-a", &wallet_a),
            parked_following_lease_id(b"db-identity-b", &wallet_a)
        );
        assert_ne!(
            parked_following_lease_id(b"db-identity-a", &wallet_a),
            parked_following_lease_id(b"db-identity-a", &wallet_b)
        );
        Ok(())
    }

    #[test]
    fn acquisition_accepts_only_the_writer_assigned_generation_change()
    -> Result<(), CanonicalWriterControlError> {
        let requested = requested_lease();
        let acquired = require_acquired_lease_response(
            lease_response(7, UnixTimestampMillis::new(20)),
            &requested,
        )?;

        assert_eq!(acquired.generation, 7);
        assert!(matches!(
            require_acquired_lease_response(
                lease_response(7, UnixTimestampMillis::new(21)),
                &requested,
            ),
            Err(CanonicalWriterControlError::InvalidResponse(_))
        ));
        Ok(())
    }

    #[test]
    fn renewal_requires_the_exact_generation_bearing_lease() {
        let expected = CanonicalRetentionLease {
            generation: 7,
            ..requested_lease()
        };

        assert!(
            require_exact_lease_response(
                lease_response(7, UnixTimestampMillis::new(20)),
                &expected,
            )
            .is_ok()
        );
        assert!(matches!(
            require_exact_lease_response(
                lease_response(8, UnixTimestampMillis::new(20)),
                &expected,
            ),
            Err(CanonicalWriterControlError::InvalidResponse(_))
        ));
    }

    fn requested_lease() -> CanonicalRetentionLease {
        CanonicalRetentionLease::new(
            [0x11; 16],
            3,
            vec![1, 0, 0, 0, 0, 0, 0, 0, 4],
            UnixTimestampMillis::new(20),
        )
    }

    fn lease_response(
        generation: u64,
        expires_at: UnixTimestampMillis,
    ) -> CanonicalProjectionBuildLeaseResponse {
        CanonicalProjectionBuildLeaseResponse {
            lease: Some(CanonicalProjectionBuildLease {
                lease_id: vec![0x11; 16],
                anchor_chain_epoch_id: 3,
                anchor_event_cursor: vec![1, 0, 0, 0, 0, 0, 0, 0, 4],
                expires_at_unix_millis: expires_at.value(),
                generation,
            }),
        }
    }
}

/// Longest a wallet projection fence report may take before the reporter
/// gives up on it and waits for the next fence.
pub(crate) const WALLET_PROJECTION_FENCE_REPORT_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(1);

/// Hands the fence of each applied wallet transition to the task that
/// reports it to the canonical writer.
#[derive(Debug)]
pub(crate) struct WalletProjectionFenceReports {
    sender: tokio::sync::watch::Sender<Option<WalletProjectionFence>>,
}

impl WalletProjectionFenceReports {
    /// Queues `fence` for reporting, replacing any fence not yet reported.
    pub(crate) fn report(&self, fence: WalletProjectionFence) {
        self.sender.send_replace(Some(fence));
    }
}

/// The fence a wallet reached, given its source after a transition.
pub(crate) fn wallet_projection_fence(
    source: WalletCanonicalSourceIdentity,
) -> WalletProjectionFence {
    let position = source.source_position();
    WalletProjectionFence {
        chain_epoch_id: position.chain_epoch_id.value(),
        event_sequence: position.event_sequence,
        visible_tip_height: position.tip.height.value(),
    }
}
