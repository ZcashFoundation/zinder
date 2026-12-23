//! `grpc.health.v1.Health` and reflection on a listener assembled by
//! `SupervisedRuntime::public_grpc_router`, run against a real server on
//! loopback beside the `/readyz` endpoint of the same readiness.

use std::{net::SocketAddr, sync::Arc};

use eyre::{OptionExt as _, Result, eyre};
use http::uri::PathAndQuery;
use prost::Message as _;
use prost_types::FileDescriptorProto;
use tokio::net::TcpListener;
use tonic::{Code, Request, transport::Channel};
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_prost::ProstCodec;
use tonic_reflection::pb::v1::{
    ServerReflectionRequest, ServerReflectionResponse, server_reflection_request::MessageRequest,
    server_reflection_response::MessageResponse,
};
use zinder_proto::v1::ingest::{
    CreateStateBundleCaptureRequest, projector_control_client::ProjectorControlClient,
};
use zinder_runtime::{
    ClientAddressSource, OpsEndpointHandle, OpsServer, Readiness, ReadinessCause, ReadinessState,
    ShutdownRequest, SupervisedRuntime, SupervisedTasks, spawn_ops_endpoint,
};
use zinder_testkit::{PublicListenerProbe, next_watch_status, watch_ends};

use super::stand_in_wallet_service::StandInWalletService;

/// The service the test listener serves behind the traffic gate, standing in
/// for a wallet service.
const GATED_SERVICE: &str = "zinder.v1.ingest.ProjectorControl";
const HEALTH_SERVICE: &str = "grpc.health.v1.Health";
const DESCRIBED_CHAIN_SERVICE: &str = "zinder.v1.chain.ChainIndex";

struct TestListener {
    readiness: Readiness,
    shutdown: ShutdownRequest,
    probe: PublicListenerProbe,
    _readyz: OpsEndpointHandle,
}

impl TestListener {
    /// Calls the gated service and returns the code it fails with, if any.
    async fn gated_call_code(&self) -> Option<Code> {
        ProjectorControlClient::new(self.probe.channel())
            .create_state_bundle_capture(CreateStateBundleCaptureRequest::default())
            .await
            .err()
            .map(|status| status.code())
    }
}

/// Serves a gated stand-in wallet service through the production listener
/// assembly, with `/readyz` over the same readiness.
///
/// The runtime publishes nothing to readiness when it stops, so a test can
/// start the drain while readiness still admits traffic.
async fn serve(initial: ReadinessState) -> Result<TestListener> {
    let readiness = Readiness::new(initial);
    let runtime = SupervisedRuntime::new("zinder-query");
    let router = runtime.public_grpc_router(
        StandInWalletService.into_server(),
        zinder_proto::ZINDER_V1_FILE_DESCRIPTOR_SET,
        ClientAddressSource::Connection,
        &readiness,
    )?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let listener_address = listener.local_addr()?;
    let server = router.serve_with_incoming_shutdown(listener, runtime.grpc_server_shutdown());
    let shutdown = runtime.shutdown_request();
    tokio::spawn(runtime.supervise(server, SupervisedTasks::new(), || {}));
    let (ops_address, readyz) = spawn_readyz(&readiness).await?;
    let probe = PublicListenerProbe::connect(listener_address, ops_address).await?;
    Ok(TestListener {
        readiness,
        shutdown,
        probe,
        _readyz: readyz,
    })
}

async fn spawn_readyz(readiness: &Readiness) -> Result<(SocketAddr, OpsEndpointHandle)> {
    let handle = spawn_ops_endpoint(
        "127.0.0.1:0".parse()?,
        OpsServer {
            service_name: "zinder-health-test",
            service_version: "0.0.0",
            network_name: "zcash-regtest",
            advertised_capabilities: Arc::from([]),
        },
        readiness.clone(),
    )
    .await?;
    Ok((handle.local_addr()?, handle))
}

#[tokio::test]
async fn health_agrees_with_readyz_through_ready_warning_and_unready() -> Result<()> {
    let listener = serve(ReadinessState::starting()).await?;
    assert_eq!(
        listener.probe.agreed_status().await?,
        ServingStatus::NotServing
    );

    listener.readiness.set(ReadinessState::ready(Some(10)));
    assert_eq!(
        listener.probe.agreed_status().await?,
        ServingStatus::Serving
    );

    listener
        .readiness
        .set(ReadinessState::serving_pair_stale(2, 600, Some(10)));
    assert_eq!(
        listener.probe.agreed_status().await?,
        ServingStatus::Serving
    );

    listener
        .readiness
        .set(ReadinessState::cursor_at_risk(20, 24, Some(10)));
    assert_eq!(
        listener.probe.agreed_status().await?,
        ServingStatus::Serving
    );

    listener
        .readiness
        .set(ReadinessState::syncing(Some(5), Some(10), Some(15)));
    assert_eq!(
        listener.probe.agreed_status().await?,
        ServingStatus::NotServing
    );
    Ok(())
}

#[tokio::test]
async fn watch_streams_each_readiness_change() -> Result<()> {
    let listener = serve(ReadinessState::starting()).await?;
    let mut watch = listener.probe.watch("").await?;
    assert_eq!(
        next_watch_status(&mut watch).await?,
        ServingStatus::NotServing
    );

    listener.readiness.set(ReadinessState::ready(Some(10)));
    assert_eq!(next_watch_status(&mut watch).await?, ServingStatus::Serving);

    listener
        .readiness
        .set(ReadinessState::syncing(Some(5), Some(10), Some(15)));
    assert_eq!(
        next_watch_status(&mut watch).await?,
        ServingStatus::NotServing
    );
    Ok(())
}

/// A change that reverses at once, faster than any sampling interval, still
/// reaches an open `Watch`.
#[tokio::test]
async fn watch_reports_a_ready_window_that_closes_at_once() -> Result<()> {
    let listener = serve(ReadinessState::starting()).await?;
    let mut watch = listener.probe.watch("").await?;
    assert_eq!(
        next_watch_status(&mut watch).await?,
        ServingStatus::NotServing
    );

    listener.readiness.set(ReadinessState::ready(Some(10)));
    listener
        .readiness
        .set(ReadinessState::syncing(Some(5), Some(10), Some(15)));

    assert_eq!(next_watch_status(&mut watch).await?, ServingStatus::Serving);
    assert_eq!(
        next_watch_status(&mut watch).await?,
        ServingStatus::NotServing
    );
    Ok(())
}

#[tokio::test]
async fn reflection_and_health_answer_while_the_wallet_service_is_refused() -> Result<()> {
    let listener = serve(ReadinessState::starting()).await?;
    assert_eq!(listener.gated_call_code().await, Some(Code::Unavailable));

    let reflected = listener.probe.reflected_services().await?;
    assert!(
        reflected.iter().any(|name| name == GATED_SERVICE),
        "reflection did not list {GATED_SERVICE}: {reflected:?}"
    );
    assert!(
        !reflected.iter().any(|name| name == DESCRIBED_CHAIN_SERVICE),
        "reflection listed {DESCRIBED_CHAIN_SERVICE}, which the listener only describes: {reflected:?}"
    );
    assert!(
        reflected.iter().any(|name| name == HEALTH_SERVICE),
        "reflection did not describe {HEALTH_SERVICE}: {reflected:?}"
    );
    assert_eq!(
        listener.probe.agreed_status().await?,
        ServingStatus::NotServing
    );

    listener.readiness.set(ReadinessState::ready(Some(10)));
    assert_eq!(listener.gated_call_code().await, None);
    Ok(())
}

/// Asks for one descriptor file at `path`. Both reflection versions share one
/// message encoding, so the v1 types serve for v1alpha.
async fn descriptor_file(
    channel: Channel,
    path: &'static str,
    message_request: MessageRequest,
) -> Result<FileDescriptorProto> {
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await?;
    let mut replies = grpc
        .streaming(
            Request::new(tokio_stream::once(ServerReflectionRequest {
                host: String::new(),
                message_request: Some(message_request),
            })),
            PathAndQuery::from_static(path),
            ProstCodec::<ServerReflectionRequest, ServerReflectionResponse>::default(),
        )
        .await?
        .into_inner();
    let reply = replies
        .message()
        .await?
        .ok_or_eyre("reflection ended before answering")?;
    let Some(MessageResponse::FileDescriptorResponse(files)) = reply.message_response else {
        return Err(eyre!("expected a descriptor file, got {reply:?}"));
    };
    let file = files
        .file_descriptor_proto
        .first()
        .ok_or_eyre("reflection returned no descriptor file")?;
    Ok(FileDescriptorProto::decode(file.as_slice())?)
}

/// A client decodes the `ErrorInfo` detail of a refused call from the file
/// that declares it and the files that one imports.
#[tokio::test]
async fn both_reflection_versions_resolve_error_info_and_its_imports() -> Result<()> {
    let listener = serve(ReadinessState::ready(Some(10))).await?;
    for path in [
        "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
        "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
    ] {
        let declaring = descriptor_file(
            listener.probe.channel(),
            path,
            MessageRequest::FileContainingSymbol("google.rpc.ErrorInfo".to_owned()),
        )
        .await?;
        assert_eq!(declaring.package(), "google.rpc", "{path}");
        assert!(
            declaring
                .message_type
                .iter()
                .any(|message| message.name() == "ErrorInfo"),
            "{path}"
        );
        for import in declaring.dependency {
            let imported = descriptor_file(
                listener.probe.channel(),
                path,
                MessageRequest::FileByFilename(import.clone()),
            )
            .await?;
            assert_eq!(imported.name(), import, "{path}");
        }
    }
    Ok(())
}

/// Shutdown publishes `shutting_down` before the drain, so health and
/// `/readyz` turn together while the listener still answers, and the drain
/// then ends open watches.
#[tokio::test]
async fn shutdown_turns_health_with_readyz_before_the_drain_ends_watches() -> Result<()> {
    let listener = serve(ReadinessState::ready(Some(10))).await?;
    let mut watch = listener.probe.watch("").await?;
    assert_eq!(next_watch_status(&mut watch).await?, ServingStatus::Serving);

    listener
        .readiness
        .set(ReadinessState::not_ready(ReadinessCause::ShuttingDown));

    assert_eq!(
        next_watch_status(&mut watch).await?,
        ServingStatus::NotServing
    );
    assert_eq!(
        listener.probe.agreed_status().await?,
        ServingStatus::NotServing
    );

    listener.shutdown.request();
    watch_ends(&mut watch).await
}

/// A drain that starts while readiness still admits traffic reports
/// `NOT_SERVING` to open watches before ending them.
#[tokio::test]
async fn a_drain_reports_not_serving_before_ending_watches() -> Result<()> {
    let listener = serve(ReadinessState::ready(Some(10))).await?;
    let mut watch = listener.probe.watch("").await?;
    assert_eq!(next_watch_status(&mut watch).await?, ServingStatus::Serving);

    listener.shutdown.request();

    assert_eq!(
        next_watch_status(&mut watch).await?,
        ServingStatus::NotServing
    );
    watch_ends(&mut watch).await
}

#[tokio::test]
async fn named_service_reports_the_listener_status_and_unknown_names_are_not_found() -> Result<()> {
    let listener = serve(ReadinessState::ready(Some(10))).await?;
    assert_eq!(
        listener.probe.check(GATED_SERVICE).await?,
        ServingStatus::Serving
    );

    let unknown = listener.probe.check("not.a.Service").await;
    assert_eq!(
        unknown.err().map(|status| status.code()),
        Some(Code::NotFound)
    );

    let mut watch = listener.probe.watch("not.a.Service").await?;
    assert_eq!(
        next_watch_status(&mut watch).await?,
        ServingStatus::ServiceUnknown
    );
    Ok(())
}
