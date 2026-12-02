//! Authenticated client for reading `CanonicalControl.WriterStatus`.

use std::time::Duration;

use zinder_proto::v1::ingest::{
    CanonicalWriterStatusRequest, CanonicalWriterStatusResponse,
    canonical_control_client::CanonicalControlClient,
};

use crate::{AuthenticatedChannel, BearerToken, BearerTokenConnectError, connect_zinder_grpc};

/// Narrow authenticated client for reading `CanonicalControl.WriterStatus`
/// from the canonical writer.
#[derive(Clone)]
pub struct CanonicalWriterStatusClient {
    client: CanonicalControlClient<AuthenticatedChannel>,
    request_timeout: Option<Duration>,
}

impl CanonicalWriterStatusClient {
    /// Connects to `endpoint` through the shared authenticated Zinder gRPC
    /// transport.
    pub async fn connect(
        endpoint: &str,
        bearer_token: Option<&BearerToken>,
    ) -> Result<Self, BearerTokenConnectError> {
        let channel = connect_zinder_grpc(endpoint, bearer_token).await?;
        Ok(Self::from_channel(channel))
    }

    /// Wraps an already-connected authenticated channel.
    #[must_use]
    pub fn from_channel(channel: AuthenticatedChannel) -> Self {
        Self {
            client: CanonicalControlClient::new(channel),
            request_timeout: None,
        }
    }

    /// Bounds every `WriterStatus` RPC with `timeout`.
    #[must_use]
    pub const fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }

    /// Reads the canonical writer's current status and fence.
    pub async fn fetch(&mut self) -> Result<CanonicalWriterStatusResponse, tonic::Status> {
        let mut request = tonic::Request::new(CanonicalWriterStatusRequest {});
        if let Some(timeout) = self.request_timeout {
            request.set_timeout(timeout);
        }
        self.client
            .writer_status(request)
            .await
            .map(tonic::Response::into_inner)
    }
}
