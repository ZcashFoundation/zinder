#![allow(
    missing_docs,
    reason = "Integration test names describe the gRPC health contract under test."
)]

use std::{net::SocketAddr, sync::Arc};

use eyre::Result;
use tokio::net::TcpListener;
use tonic::Code;
use tonic_health::pb::health_check_response::ServingStatus;
use zinder_core::Network;
use zinder_proto::v1::chain::{self, chain_index_client::ChainIndexClient};
use zinder_query::{NativeIndexGrpcAdapter, WalletEndpointMetadata, WalletServingReadiness};
use zinder_runtime::{
    OpsEndpointHandle, OpsServer, Readiness, ReadinessState, SupervisedRuntime, SupervisedTasks,
};
use zinder_testkit::{ChainFixture, PublicListenerProbe, next_watch_status, watch_ends};

use crate::common::native_serving_query_over;

const CHAIN_SERVICE: &str = "zinder.v1.chain.ChainIndex";
const WALLET_SERVICE: &str = "zinder.v1.wallet.WalletIndex";
const HEALTH_SERVICE: &str = "grpc.health.v1.Health";
const REFLECTION_SERVICE: &str = "grpc.reflection.v1.ServerReflection";
const REFLECTION_V1ALPHA_SERVICE: &str = "grpc.reflection.v1alpha.ServerReflection";

/// The native listener's health follows `/readyz`.
///
/// The listener is assembled and supervised as `zinder-query` assembles and
/// supervises it. The test publishes the shutdown itself first, so it can
/// check health while the listener still answers.
#[tokio::test]
async fn native_listener_health_follows_readyz_through_readiness_and_shutdown() -> Result<()> {
    let (wallet_query, _store_fixture, _ingest_control_fixture) =
        native_serving_query_over(&ChainFixture::new(Network::ZcashRegtest).extend_blocks(1))
            .await?;
    let readiness = Readiness::default();
    let serving_readiness = WalletServingReadiness::new(readiness.clone());
    let runtime = SupervisedRuntime::new(zinder_query::runtime::SERVICE.name);
    let servers = NativeIndexGrpcAdapter::new(wallet_query, WalletEndpointMetadata::default())
        .with_traffic_readiness(readiness.clone())
        .into_servers();
    let router = runtime.public_grpc_router_with_companion_and_transport(
        crate::common::native_listener_services(servers),
        zinder_runtime::ClientAddressSource::Connection,
        &readiness,
        std::convert::identity,
    )?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let listener_address = listener.local_addr()?;
    let server = router.serve_with_incoming_shutdown(listener, runtime.grpc_server_shutdown());
    let shutdown = runtime.shutdown_request();
    let supervised = tokio::spawn({
        let serving_readiness = serving_readiness.clone();
        runtime.supervise(server, SupervisedTasks::new(), move || {
            serving_readiness.publish_shutting_down();
        })
    });
    let (ops_address, _readyz) = spawn_readyz(&readiness).await?;
    let probe = PublicListenerProbe::connect(listener_address, ops_address).await?;
    let mut chain_client = ChainIndexClient::new(probe.channel());
    let mut watch = probe.watch("").await?;

    assert_eq!(probe.agreed_status().await?, ServingStatus::NotServing);
    assert_eq!(
        next_watch_status(&mut watch).await?,
        ServingStatus::NotServing
    );
    let refused = chain_client
        .visible_tip_block(chain::VisibleTipBlockRequest::default())
        .await;
    let refusal = refused
        .err()
        .ok_or_else(|| eyre::eyre!("not-ready listener accepted a call"))?;
    assert_eq!(refusal.code(), Code::Unavailable);
    let delay = refusal
        .metadata()
        .get("grpc-retry-pushback-ms")
        .ok_or_else(|| eyre::eyre!("missing retry pushback"))?
        .to_str()?
        .parse::<i32>()?;
    assert!((500..=1500).contains(&delay));
    let reflected = probe.reflected_services().await?;
    assert!(
        [CHAIN_SERVICE, WALLET_SERVICE]
            .iter()
            .all(|service| reflected.iter().any(|name| name == service))
            && reflected.iter().any(|name| name == HEALTH_SERVICE),
        "reflection did not describe the wallet and health services: {reflected:?}"
    );

    readiness.set(ReadinessState::ready(Some(1)));
    assert_eq!(probe.agreed_status().await?, ServingStatus::Serving);
    assert_eq!(probe.check(CHAIN_SERVICE).await?, ServingStatus::Serving);
    assert_eq!(probe.check(WALLET_SERVICE).await?, ServingStatus::Serving);
    assert_eq!(next_watch_status(&mut watch).await?, ServingStatus::Serving);
    chain_client
        .visible_tip_block(chain::VisibleTipBlockRequest::default())
        .await?;

    serving_readiness.publish_shutting_down();
    assert_eq!(probe.agreed_status().await?, ServingStatus::NotServing);
    assert_eq!(
        next_watch_status(&mut watch).await?,
        ServingStatus::NotServing
    );

    shutdown.request();
    watch_ends(&mut watch).await?;
    supervised.await??;
    Ok(())
}

/// Reflection lists the services a listener serves, beside health and
/// reflection, though its descriptor set also describes the others.
#[tokio::test]
async fn reflection_lists_only_the_services_a_listener_serves() -> Result<()> {
    let (query, _store, _ingest) =
        native_serving_query_over(&ChainFixture::new(Network::ZcashRegtest).extend_blocks(1))
            .await?;
    let readiness = Readiness::new(ReadinessState::ready(Some(1)));
    let runtime = SupervisedRuntime::new(zinder_query::runtime::SERVICE.name);
    let servers =
        NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default()).into_servers();
    let (ops_address, _readyz) = spawn_readyz(&readiness).await?;
    let chain_only = no_service_like(&servers.wallet);
    for (wallet, expected) in [
        (
            Some(servers.wallet),
            &[
                HEALTH_SERVICE,
                REFLECTION_SERVICE,
                REFLECTION_V1ALPHA_SERVICE,
                CHAIN_SERVICE,
                WALLET_SERVICE,
            ][..],
        ),
        (
            chain_only,
            &[
                HEALTH_SERVICE,
                REFLECTION_SERVICE,
                REFLECTION_V1ALPHA_SERVICE,
                CHAIN_SERVICE,
            ][..],
        ),
    ] {
        let router = runtime.public_grpc_router_with_companion_and_transport(
            (
                servers.chain.clone(),
                wallet,
                zinder_proto::ZINDER_V1_FILE_DESCRIPTOR_SET,
            ),
            zinder_runtime::ClientAddressSource::Connection,
            &readiness,
            std::convert::identity,
        )?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let listener_address = listener.local_addr()?;
        let server = tokio::spawn(
            router.serve_with_incoming_shutdown(listener, runtime.grpc_server_shutdown()),
        );
        let probe = PublicListenerProbe::connect(listener_address, ops_address).await?;
        let mut reflected = probe.reflected_services().await?;
        reflected.sort();
        assert_eq!(reflected, expected);
        server.abort();
    }
    Ok(())
}

/// Names the companion type of a listener that serves no companion.
const fn no_service_like<Service>(_service: &Service) -> Option<Service> {
    None
}

async fn spawn_readyz(readiness: &Readiness) -> Result<(SocketAddr, OpsEndpointHandle)> {
    let handle = zinder_runtime::spawn_ops_endpoint(
        "127.0.0.1:0".parse()?,
        OpsServer {
            service_name: "query",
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
async fn supervisor_grpc_healthcheck_preserves_the_proxy_fallback_counter() -> Result<()> {
    let (query, _store, _ingest) =
        native_serving_query_over(&ChainFixture::new(Network::ZcashRegtest).extend_blocks(1))
            .await?;
    let readiness = Readiness::new(ReadinessState::ready(Some(1)));
    let (ops, _handle) = spawn_readyz(&readiness).await?;
    let runtime = SupervisedRuntime::new(zinder_query::runtime::SERVICE.name);
    let servers = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default())
        .with_traffic_readiness(readiness.clone())
        .into_servers();
    let router = runtime.public_grpc_router_with_companion_and_transport(
        crate::common::native_listener_services(servers),
        zinder_runtime::ClientAddressSource::ProxyHeader,
        &readiness,
        std::convert::identity,
    )?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = router.serve_with_incoming_shutdown(listener, runtime.grpc_server_shutdown());
    let shutdown = runtime.shutdown_request();
    let supervised = tokio::spawn(runtime.supervise(server, SupervisedTasks::new(), || {}));
    let before = missing_proxy_header_count(ops).await?;
    let probe = zinder_query::runtime::run_process_from_args(
        "zinder-query",
        ["zinder-query", "grpc-healthcheck", &addr.to_string()],
    )
    .await;
    assert_eq!(probe, std::process::ExitCode::SUCCESS);
    let after_check = missing_proxy_header_count(ops).await?;
    let mut wallet = ChainIndexClient::connect(format!("http://{addr}")).await?;
    wallet
        .visible_tip_block(chain::VisibleTipBlockRequest::default())
        .await?;
    let after_wallet = missing_proxy_header_count(ops).await?;
    assert_eq!(
        [before, after_check, after_wallet],
        [before, before, before + 1]
    );
    shutdown.request();
    supervised.await??;
    Ok(())
}

async fn missing_proxy_header_count(ops: SocketAddr) -> Result<u64> {
    let scrape = reqwest::get(format!("http://{ops}/metrics"))
        .await?
        .error_for_status()?
        .text()
        .await?;
    let series = r#"zinder_grpc_proxy_client_address_fallbacks_total{reason="missing"} "#;
    Ok(scrape
        .lines()
        .find_map(|line| line.strip_prefix(series))
        .unwrap_or("0")
        .parse()?)
}
