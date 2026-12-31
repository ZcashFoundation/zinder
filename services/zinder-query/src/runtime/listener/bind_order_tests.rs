//! The native index listener is bound before the node probe can release the
//! last readiness hold, so `/readyz` never answers 200 while the gRPC port
//! refuses connections.

use std::{io, net::SocketAddr, sync::Arc, time::Duration};

use eyre::{Result, ensure, eyre};
use tokio::net::{TcpListener, TcpStream};
use zinder_core::Network;
use zinder_runtime::{
    OpsEndpointHandle, OpsServer, Readiness, ReadinessCause, ReadinessInput, ReadinessState,
    RuntimeSupervisionError, SupervisedRuntime,
};
use zinder_testkit::{ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations};

use super::bind_before_traffic;
use crate::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingReadPair,
    WalletServingReadiness,
    runtime::{
        QueryConfig, QueryConfigError, QueryConfigOverrides, SERVICE,
        build_in_process_query_server, load_query_config_with_env,
    },
};

/// The node probe's first observation is the last readiness hold, as it is
/// once the serving pair and ingest control are admitted.
fn held_only_by_the_node_probe(readiness: &Readiness) -> WalletServingReadiness {
    let serving_readiness = WalletServingReadiness::new(readiness.clone());
    let admission = serving_readiness.canonical_admission();
    admission.publish_admission(ReadinessState::ready(Some(1)));
    admission.publish_input(ReadinessInput::IngestControl, ReadinessCause::Ready);
    serving_readiness
}

/// Publishes the node probe's first observation, as the probe does at once
/// when no node is configured.
fn release_node_hold(serving_readiness: &WalletServingReadiness) {
    serving_readiness
        .canonical_admission()
        .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
}

async fn spawn_readyz(readiness: &Readiness) -> Result<(SocketAddr, OpsEndpointHandle)> {
    let handle = zinder_runtime::spawn_ops_endpoint(
        "127.0.0.1:0".parse()?,
        OpsServer {
            service_name: SERVICE.name,
            service_version: "0.0.0",
            network_name: "zcash-regtest",
            advertised_capabilities: Arc::from([]),
        },
        readiness.clone(),
    )
    .await?;
    Ok((handle.local_addr()?, handle))
}

async fn readyz_status(ops_address: SocketAddr) -> Result<u16> {
    Ok(reqwest::get(format!("http://{ops_address}/readyz"))
        .await?
        .status()
        .as_u16())
}

/// A listener that cannot bind holds readiness: the role stops with the
/// gRPC server's bind error and `/readyz` never answers 200.
#[tokio::test]
async fn an_unbound_listener_holds_readiness() -> Result<()> {
    let occupied = std::net::TcpListener::bind("127.0.0.1:0")?;
    let occupied_address = occupied.local_addr()?;
    let readiness = Readiness::default();
    let serving_readiness = held_only_by_the_node_probe(&readiness);
    let (ops_address, _ops) = spawn_readyz(&readiness).await?;

    let bound = bind_before_traffic(None, occupied_address, || {
        release_node_hold(&serving_readiness);
    })
    .await;

    match bound {
        Err(RuntimeSupervisionError::GrpcServer { source })
            if source.kind() == io::ErrorKind::AddrInUse => {}
        Err(other) => return Err(eyre!("expected the gRPC bind error, got {other:?}")),
        Ok(_) => return Err(eyre!("bound an address another socket holds")),
    }
    let status = readyz_status(ops_address).await?;
    ensure!(
        status != 200,
        "/readyz answered {status} while the gRPC port was not bound"
    );
    ensure!(!readiness.report().is_ready);
    Ok(())
}

/// The in-process server `zinder serve` runs binds before it starts its node
/// probe, which has no node to wait for here and would release the hold at
/// once.
#[tokio::test]
async fn an_unbound_in_process_listener_holds_readiness() -> Result<()> {
    let occupied = std::net::TcpListener::bind("127.0.0.1:0")?;
    let query_config = regtest_query_config(occupied.local_addr()?)?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let mut store =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    let (canonical, wallet) = store.take_readers()?;
    let pair_slot = WalletServingPairSlot::new(Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?));
    let runtime = SupervisedRuntime::new(SERVICE.name);

    for enable_wallet_serving in [true, false] {
        let readiness = Readiness::default();
        let built = build_in_process_query_server(
            &query_config,
            &runtime,
            pair_slot.clone(),
            held_only_by_the_node_probe(&readiness),
            None,
            enable_wallet_serving,
        )
        .await;

        match built {
            Err(QueryConfigError::Supervision(RuntimeSupervisionError::GrpcServer { source }))
                if source.kind() == io::ErrorKind::AddrInUse => {}
            Err(other) => return Err(eyre!("expected the gRPC bind error, got {other:?}")),
            Ok(_) => return Err(eyre!("built a server on an address another socket holds")),
        }
        // A probe started before the bind would release the hold on its first
        // poll, so let every spawned task run before checking.
        tokio::time::sleep(Duration::from_millis(50)).await;
        ensure!(!readiness.report().is_ready);
    }
    Ok(())
}

/// Resolves a storage-only regtest query that listens on `listen_addr`.
fn regtest_query_config(listen_addr: SocketAddr) -> Result<QueryConfig> {
    let environment = [
        ("ZINDER_NETWORK__NAME", "zcash-regtest".to_owned()),
        ("ZINDER_STORAGE__DATA_DIR", "/var/lib/zinder".to_owned()),
        ("ZINDER_QUERY__LISTEN_ADDR", listen_addr.to_string()),
    ]
    .map(|(key, setting)| (key.to_owned(), setting));
    Ok(load_query_config_with_env(
        None,
        QueryConfigOverrides::default(),
        environment,
    )?)
}

/// Once the hold is released, `/readyz` answers 200 and the gRPC port
/// accepts connections.
#[tokio::test]
async fn a_ready_listener_accepts_connections() -> Result<()> {
    let readiness = Readiness::default();
    let serving_readiness = held_only_by_the_node_probe(&readiness);
    let (ops_address, _ops) = spawn_readyz(&readiness).await?;
    ensure!(readyz_status(ops_address).await? != 200);

    let (incoming, ()) = bind_before_traffic(None, "127.0.0.1:0".parse()?, || {
        release_node_hold(&serving_readiness);
    })
    .await?;

    ensure!(readyz_status(ops_address).await? == 200);
    TcpStream::connect(incoming.local_addr()?).await?;
    Ok(())
}

/// A listener the caller already bound, as `zinder serve` supplies, is used
/// as it is.
#[tokio::test]
async fn a_supplied_listener_is_kept() -> Result<()> {
    let supplied = TcpListener::bind("127.0.0.1:0").await?;
    let supplied_address = supplied.local_addr()?;

    let (incoming, ()) = bind_before_traffic(Some(supplied), "127.0.0.1:1".parse()?, || {}).await?;

    ensure!(incoming.local_addr()? == supplied_address);
    Ok(())
}
