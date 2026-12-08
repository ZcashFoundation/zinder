//! A `RocksDB` Explorer serves block reads from its own canonical copy, so it
//! refuses them while the `WalletQuery` it composes reports that the held
//! canonical writer's tip is unconfirmed.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use eyre::{Result, eyre};
use parking_lot::RwLock;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Server;
use tonic::{Code, Status};
use tonic_types::StatusExt as _;
use zinder_core::Network;
use zinder_explorer::{ExplorerQueryGrpcAdapter, ExplorerServerInfoSettings};
use zinder_proto::v1::explorer::{
    BlockDetailRequest, block_detail_request, explorer_query_client::ExplorerQueryClient,
};
use zinder_proto::v1::ops::UpgradeNotDecodableDetail;
use zinder_proto::v1::wallet::{VisibleTipBlockRequest, wallet_query_client::WalletQueryClient};
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingReadPair,
};
use zinder_runtime::{
    AuthenticatedChannel, ComposedReadiness, Readiness, ReadinessCause, ReadinessInput,
    ReadinessState, TrafficReadinessInterceptor, connect_zinder_grpc, follow_wallet_upgrade_hold,
};
use zinder_testkit::IngestControlFixture;

use super::{
    ChainFixtureBundle, ServerHandle, serve_wallet_slot_with_traffic_readiness,
    setup_canonical_chain_fixture,
};

const HELD_AT: UpgradeNotDecodableDetail = UpgradeNotDecodableDetail {
    height: 4,
    consensus_branch_id: 0xFFFF_FFF0,
    transaction_version: None,
};
const FOLLOW_INTERVAL: Duration = Duration::from_millis(50);
const TRANSITION_LIMIT: Duration = Duration::from_secs(10);

/// The Explorer closes its block reads while the held writer's tip is
/// unconfirmed.
///
/// It keeps serving `BlockTransactions` from its canonical copy while the
/// writer holds, refuses it once the `WalletQuery` reports the held writer's
/// tip unconfirmed, and serves it again once the `WalletQuery` confirms the
/// tip.
#[tokio::test(flavor = "multi_thread")]
async fn an_unconfirmed_wallet_query_tip_closes_explorer_block_reads_until_confirmed() -> Result<()>
{
    let mut fixture = setup_canonical_chain_fixture()?;
    let (wallet_server, wallet_readiness, _ingest_control) =
        serve_held_wallet_query(&mut fixture).await?;
    let (explorer_server, mut client, explorer_readiness) =
        serve_explorer(&mut fixture, wallet_server.addr).await?;
    let stopping = CancellationToken::new();
    let follower = spawn_follower(&explorer_readiness, wallet_server.addr, &stopping).await?;

    wait_for_cause(
        &explorer_readiness,
        &ReadinessCause::upgrade_not_decodable(HELD_AT),
    )
    .await?;
    block_transactions(&mut client)
        .await
        .map_err(|status| eyre!("held Explorer refused a block read: {status:?}"))?;

    wallet_readiness.publish_admission(ReadinessState::not_ready(
        ReadinessCause::CanonicalTipUnconfirmed,
    ));
    wait_for_cause(
        &explorer_readiness,
        &ReadinessCause::CanonicalTipUnconfirmed,
    )
    .await?;
    assert_eq!(explorer_readiness.writer_upgrade_park(), Some(HELD_AT));
    let refusal = block_transactions(&mut client)
        .await
        .err()
        .ok_or_else(|| eyre!("the Explorer served a block read on an unconfirmed tip"))?;
    assert_eq!(refusal.code(), Code::Unavailable, "{refusal:?}");
    assert_eq!(
        refusal
            .get_error_details()
            .error_info()
            .and_then(|error_info| error_info.metadata.get("readiness_cause").cloned())
            .as_deref(),
        Some("canonical_tip_unconfirmed"),
        "{refusal:?}"
    );

    wallet_readiness.publish_admission_and_writer_upgrade_park(ReadinessState::ready(None), None);
    wait_for_cause(&explorer_readiness, &ReadinessCause::Ready).await?;
    block_transactions(&mut client)
        .await
        .map_err(|status| eyre!("confirmed Explorer refused a block read: {status:?}"))?;

    stopping.cancel();
    follower.await?;
    explorer_server.shutdown().await?;
    wallet_server.shutdown().await?;
    Ok(())
}

/// Serves the fixture's `WalletQuery` behind a traffic gate whose writer
/// holds at [`HELD_AT`] with a confirmed tip.
async fn serve_held_wallet_query(
    fixture: &mut ChainFixtureBundle,
) -> Result<(ServerHandle, ComposedReadiness, IngestControlFixture)> {
    let mut wallet_fixture = fixture
        .wallet_fixture
        .take()
        .ok_or_else(|| eyre!("missing wallet fixture"))?;
    let (canonical, wallet) = wallet_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let wallet_readiness = ComposedReadiness::new(Readiness::default(), &[]);
    wallet_readiness
        .publish_admission_and_writer_upgrade_park(ReadinessState::ready(None), Some(HELD_AT));
    let (server, ingest_control) = serve_wallet_slot_with_traffic_readiness(
        WalletServingPairSlot::new(serving_pair),
        Some(wallet_readiness.runtime_readiness()),
    )
    .await?;
    Ok((server, wallet_readiness, ingest_control))
}

/// Serves an Explorer over the fixture's canonical copy behind the request
/// gate of a readiness composed as the `RocksDB` Explorer runtime composes it.
async fn serve_explorer(
    fixture: &mut ChainFixtureBundle,
    wallet_addr: SocketAddr,
) -> Result<(
    ServerHandle,
    ExplorerQueryClient<AuthenticatedChannel>,
    ComposedReadiness,
)> {
    let canonical_secondary = fixture
        .canonical_secondary
        .take()
        .ok_or_else(|| eyre!("missing canonical secondary"))?;
    let readiness = ComposedReadiness::with_required_and_dependency_inputs(
        Readiness::default(),
        &[ReadinessInput::CanonicalCatchup],
        &[ReadinessInput::MaterializedViewCatchup],
    );
    readiness.publish_input(ReadinessInput::CanonicalCatchup, ReadinessCause::Ready);
    readiness.publish_admission(ReadinessState::ready(None));
    let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
        network: Network::ZcashRegtest,
    })
    .with_canonical_store(Arc::new(RwLock::new(canonical_secondary)))
    .with_materialized_view_store(fixture.mv_secondary.clone())
    .with_wallet_query_endpoint(format!("http://{wallet_addr}"))
    .with_prevout_resolution_online(true);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let cancel = CancellationToken::new();
    let shutdown = cancel.clone();
    let gate = TrafficReadinessInterceptor::new(readiness.runtime_readiness());
    let task = tokio::spawn(async move {
        Server::builder()
            .add_service(InterceptedService::new(adapter.into_server(), gate))
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                shutdown.cancelled_owned(),
            )
            .await
    });
    let channel = connect_zinder_grpc(&format!("http://{addr}"), None).await?;
    Ok((
        ServerHandle { addr, cancel, task },
        ExplorerQueryClient::new(channel),
        readiness,
    ))
}

/// Follows the `WalletQuery` at `wallet_addr` as the Explorer's follower
/// does, every [`FOLLOW_INTERVAL`].
async fn spawn_follower(
    readiness: &ComposedReadiness,
    wallet_addr: SocketAddr,
    stopping: &CancellationToken,
) -> Result<JoinHandle<()>> {
    let wallet_channel = connect_zinder_grpc(&format!("http://{wallet_addr}"), None).await?;
    Ok(tokio::spawn(follow_wallet_upgrade_hold(
        readiness.clone(),
        FOLLOW_INTERVAL,
        stopping.clone(),
        move || {
            let mut wallet = WalletQueryClient::new(wallet_channel.clone());
            async move {
                wallet
                    .visible_tip_block(VisibleTipBlockRequest { at_epoch_id: None })
                    .await
                    .map(drop)
            }
        },
    )))
}

async fn block_transactions(
    client: &mut ExplorerQueryClient<AuthenticatedChannel>,
) -> std::result::Result<(), Status> {
    client
        .block_transactions(BlockDetailRequest {
            selector: Some(block_detail_request::Selector::BlockHeight(2)),
            at_epoch_id: None,
        })
        .await
        .map(drop)
}

async fn wait_for_cause(readiness: &ComposedReadiness, expected: &ReadinessCause) -> Result<()> {
    let runtime = readiness.runtime_readiness();
    let deadline = tokio::time::Instant::now() + TRANSITION_LIMIT;
    while runtime.report().cause != *expected {
        if tokio::time::Instant::now() >= deadline {
            return Err(eyre!(
                "Explorer readiness stayed {:?}, expected {expected:?}",
                runtime.report().cause
            ));
        }
        tokio::time::sleep(FOLLOW_INTERVAL / 2).await;
    }
    Ok(())
}
