//! A wallet service stand-in for listeners whose tests exercise the services
//! and layers around it.

use tonic::{Request, Response, Status};
use zinder_proto::v1::ingest::{
    CreateStateBundleCaptureRequest, CreateStateBundleCaptureResponse,
    projector_control_server::{ProjectorControl, ProjectorControlServer},
};

/// Answers every call with an empty response.
pub(crate) struct StandInWalletService;

impl StandInWalletService {
    pub(crate) fn into_server(self) -> ProjectorControlServer<Self> {
        ProjectorControlServer::new(self)
    }
}

#[tonic::async_trait]
impl ProjectorControl for StandInWalletService {
    async fn create_state_bundle_capture(
        &self,
        _request: Request<CreateStateBundleCaptureRequest>,
    ) -> Result<Response<CreateStateBundleCaptureResponse>, Status> {
        Ok(Response::new(CreateStateBundleCaptureResponse::default()))
    }
}
