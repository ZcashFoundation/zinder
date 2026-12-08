//! The Cipherscan adapter learns the canonical writer's upgrade hold from the
//! `WalletQuery` it calls.

use std::{
    convert::Infallible,
    task::{Context, Poll},
    time::Duration,
};

use eyre::{Result, eyre};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::NamedService,
    transport::Server,
};
use zinder_compat_cipherscan::{CipherscanMarketPriceEndpoints, CipherscanRestAdapter};
use zinder_core::Network;
use zinder_proto::v1::ops::UpgradeNotDecodableDetail;
use zinder_runtime::{
    ComposedReadiness, Readiness, ReadinessCause, ReadinessState, connect_zinder_grpc,
    not_ready_status,
};

const HELD_AT: UpgradeNotDecodableDetail = UpgradeNotDecodableDetail {
    height: 2,
    consensus_branch_id: 0x42e1_3092,
    transaction_version: Some(7),
};

/// A `WalletQuery` whose canonical writer holds below [`HELD_AT`], so it
/// refuses every call with the hold.
#[derive(Clone)]
struct HeldWalletQuery;

impl NamedService for HeldWalletQuery {
    const NAME: &'static str = zinder_proto::v1::wallet::wallet_query_server::SERVICE_NAME;
}

impl Service<http::Request<Body>> for HeldWalletQuery {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: http::Request<Body>) -> Self::Future {
        Box::pin(async {
            Ok(not_ready_status(&ReadinessCause::upgrade_not_decodable(HELD_AT)).into_http())
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_adapter_reports_the_wallet_query_hold_with_its_transaction_version() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let wallet_addr = listener.local_addr()?;
    let stopping = CancellationToken::new();
    let server = tokio::spawn(
        Server::builder()
            .add_service(HeldWalletQuery)
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                stopping.clone().cancelled_owned(),
            ),
    );
    let endpoint = format!("http://{wallet_addr}");
    let adapter = CipherscanRestAdapter::new(
        Network::ZcashRegtest,
        connect_zinder_grpc(&endpoint, None).await?,
        connect_zinder_grpc(&endpoint, None).await?,
        CipherscanMarketPriceEndpoints::new(
            reqwest::Url::parse("http://127.0.0.1:9/current")?,
            "http://127.0.0.1:9/history/{date}".to_owned(),
        )?,
        stopping.clone(),
    )?;

    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[]);
    composed.publish_admission(ReadinessState::ready(None));
    let follower = adapter.spawn_wallet_upgrade_hold_follower(composed.clone(), stopping.clone());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while composed.writer_upgrade_park().is_none() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stopping.cancel();
    follower.await?;
    server
        .await?
        .map_err(|error| eyre!("the WalletQuery stub failed: {error}"))?;

    let report = readiness.report();
    assert_eq!(report.cause, ReadinessCause::upgrade_not_decodable(HELD_AT));
    assert_eq!(report.upgrade_hold, Some(HELD_AT));
    assert!(report.is_ready);
    let rendered = serde_json::to_value(&report)?;
    assert_eq!(
        rendered["upgrade_hold"],
        serde_json::json!({
            "height": 2,
            "consensus_branch_id": 0x42e1_3092_u32,
            "transaction_version": 7,
        })
    );
    Ok(())
}
