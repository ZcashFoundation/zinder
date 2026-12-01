//! Authenticated client for canonical event, fence, and checkpoint admission.

use thiserror::Error;
use tokio_util::sync::CancellationToken;
use zinder_proto::v1::ingest::{
    CanonicalEventPageRequest, CanonicalEventPageResponse, CanonicalWriterStatusRequest,
    CanonicalWriterStatusResponse, CreateCanonicalOwnerCheckpointRequest,
    CreateCanonicalOwnerCheckpointResponse, ReadmitCanonicalOwnerCheckpointRequest,
    canonical_control_client::CanonicalControlClient,
};
use zinder_runtime::{
    AuthenticatedChannel, BearerToken, BearerTokenConnectError, bearer_metadata,
    connect_zinder_grpc_at_startup,
};

#[derive(Clone)]
pub(crate) struct CanonicalWriterControlClient {
    client: CanonicalControlClient<AuthenticatedChannel>,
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
            client: CanonicalControlClient::new(channel),
            checkpoint_bearer_token: checkpoint_bearer_token.cloned(),
        }
    }

    /// Reads the writer fence used to authenticate the canonical secondary.
    pub(crate) async fn writer_status(
        &mut self,
    ) -> Result<CanonicalWriterStatusResponse, CanonicalWriterControlError> {
        self.client
            .writer_status(CanonicalWriterStatusRequest {})
            .await
            .map(tonic::Response::into_inner)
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

    /// Canonical control response contained invalid evidence.
    #[error("canonical control returned invalid evidence: {0}")]
    InvalidResponse(String),

    /// Caller constructed an invalid canonical-control request.
    #[error("canonical control request is invalid: {0}")]
    InvalidRequest(String),
}
