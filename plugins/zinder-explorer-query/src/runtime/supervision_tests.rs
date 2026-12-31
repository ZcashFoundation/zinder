use std::{
    convert::Infallible,
    net::TcpListener as PortReservation,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use eyre::{Result, eyre};
use tokio::{net::TcpListener, sync::Notify, time::timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Status,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::NamedService,
};
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_types::StatusExt as _;
use zinder_proto::v1::explorer::{
    MempoolSummaryRequest, ServerInfoRequest, explorer_query_client::ExplorerQueryClient,
    explorer_query_server::SERVICE_NAME,
};
use zinder_runtime::{
    AuthenticatedChannel, BearerTokenClientInterceptor, ReadinessCause, RuntimeSupervisionError,
    RuntimeTaskFailure,
};
use zinder_testkit::{PROBE_WAIT_LIMIT, PublicListenerProbe, next_watch_status, watch_ends};

use super::*;

#[tokio::test]
async fn an_early_exit_or_panic_names_the_task_and_drains_before_exit_one() -> Result<()> {
    for panics in [false, true] {
        let runtime = SupervisedRuntime::new(crate::runtime::SERVICE.name);
        let composed = ComposedReadiness::new(Readiness::default(), &[]);
        composed.publish_admission(ReadinessState::ready(None));
        let readiness = composed.runtime_readiness();
        let shutdown = runtime.grpc_server_shutdown();
        let mut cause_at_drain = None;
        let server = async {
            shutdown.await;
            cause_at_drain = Some(readiness.report().cause);
            Ok(())
        };
        let until_stop = tokio::spawn(runtime.stopping().cancelled_owned());
        let tasks = if panics {
            #[allow(
                clippy::panic,
                reason = "inject a probe panic to exercise its JoinError"
            )]
            let probe = tokio::spawn(async { panic!("injected probe failure") });
            supervised_tasks(None, Some(probe), Some(until_stop), None)
        } else {
            supervised_tasks(None, Some(until_stop), Some(tokio::spawn(async {})), None)
        };
        let error = timeout(
            PROBE_WAIT_LIMIT,
            runtime.supervise(server, tasks, || composed.publish_shutting_down()),
        )
        .await?
        .err()
        .ok_or_else(|| eyre!("runtime exited successfully after losing a task"))?;
        assert_eq!(cause_at_drain, Some(ReadinessCause::ShuttingDown));
        if panics {
            assert!(
                matches!(&error, RuntimeSupervisionError::TaskFailed {
                task: "upstream-observation probe",
                source: RuntimeTaskFailure::Join(join)
            } if join.is_panic()),
                "{error}"
            );
        } else {
            assert!(
                matches!(
                    &error,
                    RuntimeSupervisionError::TaskStopped {
                        task: "secondary catch-up"
                    }
                ),
                "{error}"
            );
        }
        assert_eq!(
            zinder_runtime::emit_runtime_error(
                crate::runtime::SERVICE,
                &ExplorerConfigError::from(error),
            ),
            ExitCode::from(1)
        );
    }
    Ok(())
}

async fn check_health_and_traffic(
    probe: &PublicListenerProbe,
    readiness: &Readiness,
    explorer: &mut ExplorerQueryClient<AuthenticatedChannel>,
) -> Result<()> {
    let mut unauthenticated = ExplorerQueryClient::new(probe.channel());
    assert_eq!(
        unauthenticated
            .server_info(ServerInfoRequest {})
            .await
            .err()
            .map(|status| status.code()),
        Some(Code::Unauthenticated)
    );
    let mut watch = probe.watch(SERVICE_NAME).await?;
    assert_eq!(probe.agreed_status().await?, ServingStatus::Serving);
    assert_eq!(next_watch_status(&mut watch).await?, ServingStatus::Serving);
    explorer.server_info(ServerInfoRequest {}).await?;

    readiness.set(ReadinessState::not_ready(
        ReadinessCause::StorageUnavailable,
    ));
    assert_eq!(probe.agreed_status().await?, ServingStatus::NotServing);
    assert_eq!(probe.check(SERVICE_NAME).await?, ServingStatus::NotServing);
    assert_eq!(
        next_watch_status(&mut watch).await?,
        ServingStatus::NotServing
    );
    assert_eq!(
        explorer
            .server_info(ServerInfoRequest {})
            .await
            .err()
            .map(|status| status.code()),
        Some(Code::Unavailable)
    );
    let reflected = probe.reflected_services().await?;
    assert!(reflected.iter().any(|name| name == SERVICE_NAME));
    assert!(reflected.iter().any(|name| name == "grpc.health.v1.Health"));

    readiness.set(ReadinessState::ready(None));
    assert_eq!(probe.agreed_status().await?, ServingStatus::Serving);
    assert_eq!(next_watch_status(&mut watch).await?, ServingStatus::Serving);
    Ok(())
}

#[derive(Clone, Default)]
struct PendingWalletSnapshot {
    requested: Arc<Notify>,
}

impl PendingWalletSnapshot {
    fn serve(&self, listener: TcpListener) -> JoinHandle<Result<(), tonic::transport::Error>> {
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(self.clone())
                .serve_with_incoming(TcpListenerStream::new(listener)),
        )
    }
}

impl NamedService for PendingWalletSnapshot {
    const NAME: &'static str = zinder_proto::v1::chain::chain_index_server::SERVICE_NAME;
}

impl Service<http::Request<Body>> for PendingWalletSnapshot {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        if request.uri().path() == "/zinder.v1.chain.ChainIndex/MempoolSnapshot" {
            self.requested.notify_one();
            Box::pin(std::future::pending())
        } else {
            Box::pin(async {
                Ok(
                    Status::unimplemented("wallet fixture serves only mempool snapshots")
                        .into_http(),
                )
            })
        }
    }
}

#[tokio::test]
async fn explorer_health_follows_readyz_and_a_pending_federated_call_ends_at_the_drain_deadline()
-> Result<()> {
    const DRAIN_TIMEOUT: Duration = Duration::from_millis(100);
    let wallet = TcpListener::bind("127.0.0.1:0").await?;
    let grpc_port = TcpListener::bind("127.0.0.1:0").await?;
    let ops_port = PortReservation::bind("127.0.0.1:0")?;
    let grpc = grpc_port.local_addr()?;
    let ops = ops_port.local_addr()?;
    let dir = tempfile::tempdir()?;
    let token_path = dir.path().join("explorer.token");
    std::fs::write(&token_path, "test-token")?;
    let config = config::load_explorer_config(
        None,
        ExplorerConfigOverrides {
            network: Some("zcash-regtest".to_owned()),
            storage_path: Some(dir.path().join("store")),
            secondary_path: Some(dir.path().join("secondary")),
            bearer_token_path: Some(token_path),
            listen_addr: Some(grpc),
            ops_listen_addr: Some(ops),
            wallet_query_endpoint: Some(format!("http://{}", wallet.local_addr()?)),
        },
    )?;
    let pending_wallet = PendingWalletSnapshot::default();
    let wallet_server = pending_wallet.serve(wallet);
    let runtime =
        SupervisedRuntime::new(crate::runtime::SERVICE.name).with_grpc_drain_timeout(DRAIN_TIMEOUT);
    let shutdown = runtime.shutdown_request();
    let readiness = Readiness::default();
    drop(ops_port);
    let serving = serve_explorer(config, runtime, readiness.clone(), Some(grpc_port));
    let server = tokio::spawn(serving);
    let probe = timeout(PROBE_WAIT_LIMIT, async {
        loop {
            if let Ok(probe) = PublicListenerProbe::connect(grpc, ops).await {
                break probe;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let token = "test-token".parse()?;
    let mut explorer = ExplorerQueryClient::with_interceptor(
        probe.channel(),
        BearerTokenClientInterceptor::new(Some(&token))?,
    );
    check_health_and_traffic(&probe, &readiness, &mut explorer).await?;
    let mut watch = probe.watch("").await?;
    assert_eq!(next_watch_status(&mut watch).await?, ServingStatus::Serving);
    let pending = tokio::spawn(async move {
        explorer
            .mempool_summary(MempoolSummaryRequest::default())
            .await
    });
    timeout(PROBE_WAIT_LIMIT, pending_wallet.requested.notified()).await?;
    let started = tokio::time::Instant::now();
    shutdown.request();
    assert_eq!(
        next_watch_status(&mut watch).await?,
        ServingStatus::NotServing
    );
    watch_ends(&mut watch).await?;
    let status = timeout(PROBE_WAIT_LIMIT, pending)
        .await??
        .err()
        .ok_or_else(|| eyre!("pending Explorer call succeeded during shutdown"))?;
    assert!(started.elapsed() >= DRAIN_TIMEOUT);
    assert_eq!(status.code(), Code::Unavailable);
    let details = status.get_error_details();
    let error = details
        .error_info()
        .ok_or_else(|| eyre!("missing ErrorInfo: {status}"))?;
    assert_eq!(error.reason, "SERVICE_NOT_READY");
    assert_eq!(
        error.metadata.get("readiness_cause").map(String::as_str),
        Some("shutting_down")
    );
    timeout(PROBE_WAIT_LIMIT, server).await???;
    wallet_server.abort();
    assert_eq!(readiness.report().cause, ReadinessCause::ShuttingDown);
    Ok(())
}

#[tokio::test]
async fn an_unbound_listener_stops_explorer_before_it_reports_ready() -> Result<()> {
    let occupied = TcpListener::bind("127.0.0.1:0").await?;
    let dir = tempfile::tempdir()?;
    let config = config::load_explorer_config(
        None,
        ExplorerConfigOverrides {
            network: Some("zcash-regtest".to_owned()),
            storage_path: Some(dir.path().join("store")),
            secondary_path: Some(dir.path().join("secondary")),
            listen_addr: Some(occupied.local_addr()?),
            ..ExplorerConfigOverrides::default()
        },
    )?;
    refuse_an_occupied_listen_addr(config).await
}

/// Serves `config`, whose listen address another socket holds, and checks that
/// the bind failure stops the Explorer before it admits traffic.
pub(super) async fn refuse_an_occupied_listen_addr(config: ExplorerConfig) -> Result<()> {
    let runtime = SupervisedRuntime::new(crate::runtime::SERVICE.name);
    let readiness = Readiness::default();
    let outcome = timeout(
        PROBE_WAIT_LIMIT,
        serve_explorer(config, runtime, readiness.clone(), None),
    )
    .await?;
    // Errors rather than panics, so the PostgreSQL caller can drop its schema.
    eyre::ensure!(
        matches!(
            &outcome,
            Err(ExplorerConfigError::Supervision(
                RuntimeSupervisionError::GrpcServer { source }
            )) if source.kind() == std::io::ErrorKind::AddrInUse
        ),
        "{outcome:?}"
    );
    // Startup never published an admission. A role that reported ready first
    // would have reached supervision and ended as `ShuttingDown`.
    let cause = readiness.report().cause;
    eyre::ensure!(cause == ReadinessCause::Starting, "{cause:?}");
    Ok(())
}

#[tokio::test]
async fn shutdown_joins_an_upstream_observation_waiting_on_the_node() -> Result<()> {
    let node = TcpListener::bind("127.0.0.1:0").await?;
    let settings = ExplorerServerInfoSettings::default();
    let source = ZebraJsonRpcSource::new(
        settings.network,
        format!("http://{}", node.local_addr()?),
        zinder_source::NodeAuth::None,
        Duration::from_secs(60),
    )?;
    let cancel = CancellationToken::new();
    let observation = ExplorerQueryGrpcAdapter::new(settings).spawn_upstream_observation_probe(
        Arc::new(source),
        Duration::from_millis(1),
        cancel.clone(),
    );
    let (_unanswered, _) = timeout(PROBE_WAIT_LIMIT, node.accept()).await??;
    cancel.cancel();
    timeout(PROBE_WAIT_LIMIT, observation).await??;
    Ok(())
}

#[tokio::test]
async fn losing_the_operations_endpoint_stops_explorer() -> Result<()> {
    // Dropping the endpoint's executor fails its server task while Explorer is still running.
    let operations = tokio::task::spawn_blocking(|| -> Result<_> {
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        Ok(executor.block_on(spawn_ops_endpoint_for(
            crate::runtime::SERVICE.name,
            Some("127.0.0.1:0".parse()?),
            "test",
            "zcash-regtest",
            Readiness::default(),
            Arc::from([]),
        ))?)
    })
    .await??;
    let runtime = SupervisedRuntime::new(crate::runtime::SERVICE.name);
    let stop = runtime.grpc_server_shutdown();
    let outcome = timeout(
        PROBE_WAIT_LIMIT,
        runtime.supervise(
            async {
                stop.await;
                Ok(())
            },
            supervised_tasks(operations, None, None, None),
            || {},
        ),
    )
    .await?;
    assert!(
        matches!(
            outcome,
            Err(RuntimeSupervisionError::TaskFailed {
                task: "operations endpoint",
                ..
            })
        ),
        "{outcome:?}"
    );
    Ok(())
}
