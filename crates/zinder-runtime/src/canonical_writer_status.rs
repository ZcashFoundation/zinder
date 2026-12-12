//! Authenticated client for reading `IngestControl.WriterStatus`.

use std::time::Duration;

use zinder_proto::v1::ingest::{
    WriterPhase, WriterStatusRequest, WriterStatusResponse,
    ingest_control_client::IngestControlClient,
};

use crate::{AuthenticatedChannel, BearerToken, BearerTokenConnectError, connect_zinder_grpc};

/// Narrow authenticated client for reading `IngestControl.WriterStatus`
/// from the canonical writer.
#[derive(Clone)]
pub struct CanonicalWriterStatusClient {
    client: IngestControlClient<AuthenticatedChannel>,
    request_timeout: Option<Duration>,
    answered: bool,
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
            client: IngestControlClient::new(channel),
            request_timeout: None,
            answered: false,
        }
    }

    /// Bounds every `WriterStatus` RPC with `timeout`.
    #[must_use]
    pub const fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }

    /// Returns whether the writer has answered any [`Self::fetch`] through
    /// this client.
    ///
    /// The canonical writer answers writer status only once it has finished
    /// reopening its store, including any raise of the recorded reorg window,
    /// so a reader that started alongside it treats an admission refusal it
    /// sees after the first answer as final.
    #[must_use]
    pub const fn has_answered(&self) -> bool {
        self.answered
    }

    /// Reads the canonical writer's current status and fence.
    pub async fn fetch(&mut self) -> Result<WriterStatusResponse, tonic::Status> {
        let mut request = tonic::Request::new(WriterStatusRequest {});
        if let Some(timeout) = self.request_timeout {
            request.set_timeout(timeout);
        }
        let status = self.client.writer_status(request).await?.into_inner();
        // Fresh construction reports progress before there is a store to attest.
        // Fence readers must retry instead of classifying that as divergence.
        if status.phase() == WriterPhase::BulkCatchup && status.fence.is_none() {
            return Err(tonic::Status::unavailable(
                "canonical store is still being built",
            ));
        }
        self.answered = true;
        Ok(status)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_testkit::IngestControlFixture;

    #[tokio::test]
    async fn fence_readers_retry_while_the_writer_is_building_its_first_store() -> eyre::Result<()>
    {
        let control = IngestControlFixture::spawn(zinder_core::Network::ZcashRegtest).await?;
        control.set_writer_phase(WriterPhase::BulkCatchup);
        let mut reader = CanonicalWriterStatusClient::connect(control.endpoint(), None).await?;
        assert_eq!(
            reader.fetch().await.err().map(|error| error.code()),
            Some(tonic::Code::Unavailable)
        );
        assert!(!reader.has_answered());
        control.shutdown().await
    }
}
