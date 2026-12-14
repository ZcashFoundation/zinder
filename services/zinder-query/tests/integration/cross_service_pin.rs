#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

use eyre::{Result, eyre};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Code, transport::Server};
use tonic_types::StatusExt as _;
use zinder_core::Network;
use zinder_proto::v1::{chain, wallet};
use zinder_query::{NativeIndexGrpcAdapter, WalletEndpointMetadata};
use zinder_testkit::{ChainFixture, NativeIndexClients};

use crate::common::native_serving_query_over;

const REGTEST_ADDRESS: &str = "tmBsTi2xWTjUdEXnuTceL7fecEQKeWaPDJd";

#[tokio::test]
async fn a_chain_index_pin_reads_wallet_index_at_the_same_epoch() -> Result<()> {
    let (mut clients, _fixtures) = spawn_native_index().await?;
    let tip = clients
        .chain
        .visible_tip_block(chain::VisibleTipBlockRequest::default())
        .await?
        .into_inner();
    let chain_epoch = chain_epoch_of(tip.chain_view)?;

    let balances = clients
        .wallet
        .transparent_address_balances(balances_request(visible_tip_of(&chain_epoch)?))
        .await?
        .into_inner();

    assert_eq!(chain_epoch_of(balances.chain_view)?, chain_epoch);
    Ok(())
}

#[tokio::test]
async fn a_wallet_index_pin_reads_chain_index_at_the_same_epoch() -> Result<()> {
    let (mut clients, _fixtures) = spawn_native_index().await?;
    let balances = clients
        .wallet
        .transparent_address_balances(wallet::TransparentAddressBalancesRequest {
            addresses: vec![address_lookup()],
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await?
        .into_inner();
    let chain_epoch = chain_epoch_of(balances.chain_view)?;
    let pin = visible_tip_of(&chain_epoch)?;

    let block = clients
        .chain
        .compact_block(chain::CompactBlockRequest {
            height: pin.height,
            at_epoch_id: None,
            at_visible_tip: Some(pin),
        })
        .await?
        .into_inner();

    assert_eq!(chain_epoch_of(block.chain_view)?, chain_epoch);
    Ok(())
}

#[tokio::test]
async fn a_pin_the_listener_does_not_serve_is_refused_by_both_services() -> Result<()> {
    let (mut clients, _fixtures) = spawn_native_index().await?;
    let tip = clients
        .chain
        .visible_tip_block(chain::VisibleTipBlockRequest::default())
        .await?
        .into_inner();
    let served_tip = visible_tip_of(&chain_epoch_of(tip.chain_view)?)?;
    let unserved_pin = chain::BlockTip {
        height: served_tip.height,
        hash: "00".repeat(32),
    };

    let chain_refusal = clients
        .chain
        .compact_block(chain::CompactBlockRequest {
            height: served_tip.height,
            at_epoch_id: None,
            at_visible_tip: Some(unserved_pin.clone()),
        })
        .await
        .err()
        .ok_or_else(|| eyre!("ChainIndex answered a pin it does not serve"))?;
    let wallet_refusal = clients
        .wallet
        .transparent_address_balances(balances_request(unserved_pin))
        .await
        .err()
        .ok_or_else(|| eyre!("WalletIndex answered a pin it does not serve"))?;

    for refusal in [chain_refusal, wallet_refusal] {
        assert_eq!(refusal.code(), Code::FailedPrecondition, "{refusal:?}");
        assert_eq!(
            refusal
                .get_details_error_info()
                .map(|error_info| error_info.reason),
            Some("CHAIN_EPOCH_PIN_UNAVAILABLE".to_owned()),
            "{refusal:?}",
        );
    }
    Ok(())
}

fn address_lookup() -> wallet::AddressLookup {
    wallet::AddressLookup {
        selector: Some(wallet::address_lookup::Selector::Address(
            REGTEST_ADDRESS.to_owned(),
        )),
    }
}

fn balances_request(pin: chain::BlockTip) -> wallet::TransparentAddressBalancesRequest {
    wallet::TransparentAddressBalancesRequest {
        addresses: vec![address_lookup()],
        at_epoch_id: None,
        at_visible_tip: Some(pin),
    }
}

fn chain_epoch_of(chain_view: Option<chain::ChainView>) -> Result<chain::ChainEpoch> {
    chain_view
        .and_then(|chain_view| chain_view.chain_epoch)
        .ok_or_else(|| eyre!("the response omitted its chain epoch"))
}

fn visible_tip_of(chain_epoch: &chain::ChainEpoch) -> Result<chain::BlockTip> {
    chain_epoch
        .visible_tip
        .clone()
        .ok_or_else(|| eyre!("the chain epoch omitted its visible tip"))
}

async fn spawn_native_index() -> Result<(
    NativeIndexClients<tonic::transport::Channel>,
    impl Sized + use<>,
)> {
    let (native_query, store_fixture, ingest_control_fixture) =
        native_serving_query_over(&ChainFixture::new(Network::ZcashRegtest).extend_blocks(3))
            .await?;
    let routes =
        NativeIndexGrpcAdapter::new(native_query, WalletEndpointMetadata::default()).into_routes();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let server_addr = listener.local_addr()?;
    tokio::spawn(
        Server::builder()
            .add_routes(routes)
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let clients = NativeIndexClients::connect(format!("http://{server_addr}")).await?;
    Ok((clients, (store_fixture, ingest_control_fixture)))
}
