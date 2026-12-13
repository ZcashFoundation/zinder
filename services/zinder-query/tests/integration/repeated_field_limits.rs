#![allow(
    missing_docs,
    reason = "Integration test names describe the pre-decode request bounds under test."
)]

use eyre::{Result, eyre};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Code, Status, transport::Server};
use zinder_core::{MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST, Network};
use zinder_proto::{
    ZINDER_V1_FILE_DESCRIPTOR_SET,
    v1::{chain, wallet},
};
use zinder_query::{
    CHAIN_INDEX_FIELD_LIMITS, NativeIndexGrpcAdapter, WALLET_INDEX_FIELD_LIMITS,
    WalletEndpointMetadata,
};
use zinder_runtime::{MAX_DECODING_MESSAGE_BYTES, MethodFieldLimits, RepeatedElementEncoding};
use zinder_store::{EventStreamStartPosition, event_stream_start_message};
use zinder_testkit::{
    ChainFixture, NativeIndexClients, RepeatedRequestField, repeated_request_fields,
};

use crate::common::native_serving_query_over;

/// Empty `string` or message elements that fill one request frame: each takes
/// two bytes on the wire and at least 24 once decoded.
const EMPTY_ELEMENTS_PER_FRAME: usize = (MAX_DECODING_MESSAGE_BYTES - 64) / 2;

#[test]
fn field_limits_cover_every_repeated_request_field() -> Result<()> {
    for (service, limits) in [
        (
            zinder_proto::v1::chain::chain_index_server::SERVICE_NAME,
            CHAIN_INDEX_FIELD_LIMITS,
        ),
        (
            zinder_proto::v1::wallet::wallet_index_server::SERVICE_NAME,
            WALLET_INDEX_FIELD_LIMITS,
        ),
    ] {
        assert_eq!(
            bounded_fields(limits),
            repeated_request_fields(ZINDER_V1_FILE_DESCRIPTOR_SET, service)?,
            "{service}",
        );
    }
    Ok(())
}

fn bounded_fields(limits: &[MethodFieldLimits]) -> Vec<RepeatedRequestField> {
    let mut bounded: Vec<RepeatedRequestField> = limits
        .iter()
        .flat_map(|method| {
            method.fields().iter().map(|field| RepeatedRequestField {
                method: method.method().to_owned(),
                field_name: field.field_name().to_owned(),
                field_path: field.field_path().to_vec(),
                varint_elements: field.encoding() == RepeatedElementEncoding::Varint,
            })
        })
        .collect();
    bounded.sort();
    bounded
}

#[tokio::test]
async fn an_address_chain_events_request_of_empty_addresses_is_refused_before_decoding()
-> Result<()> {
    let (mut client, _fixtures) = spawn_wallet_query().await?;

    let refusal = client
        .wallet
        .transparent_address_chain_events(address_chain_events_request(vec![
            wallet::AddressLookup::default();
            EMPTY_ELEMENTS_PER_FRAME
        ]))
        .await
        .err();

    assert_refused_before_decoding(
        refusal.as_ref(),
        "TransparentAddressChainEvents",
        "addresses",
    )
}

#[tokio::test]
async fn an_outpoint_request_of_empty_outpoints_is_refused_before_decoding() -> Result<()> {
    let (mut client, _fixtures) = spawn_wallet_query().await?;

    let refusal = client
        .wallet
        .transparent_outpoint_spend_status(wallet::TransparentOutpointSpendStatusRequest {
            outpoints: vec![chain::OutPoint::default(); EMPTY_ELEMENTS_PER_FRAME],
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await
        .err();

    assert_refused_before_decoding(
        refusal.as_ref(),
        "TransparentOutpointSpendStatus",
        "outpoints",
    )
}

#[tokio::test]
async fn an_outpoint_request_just_over_the_handler_cap_gets_the_typed_refusal() -> Result<()> {
    let (mut client, _fixtures) = spawn_wallet_query().await?;

    let refusal = client
        .wallet
        .transparent_outpoint_spend_status(wallet::TransparentOutpointSpendStatusRequest {
            outpoints: vec![chain::OutPoint::default(); MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST + 1],
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await
        .err()
        .ok_or_else(|| eyre!("an outpoint list over the cap must be refused"))?;

    assert_eq!(refusal.code(), Code::InvalidArgument);
    assert!(
        !refusal.message().contains("elements; at most"),
        "the handler, not the pre-decode bound, must refuse: {refusal:?}",
    );
    Ok(())
}

#[tokio::test]
async fn chain_events_streams_still_open_and_deliver_events() -> Result<()> {
    let (mut client, _fixtures) = spawn_wallet_query().await?;

    // A filter matching no commit opens a stream that stays open and idle.
    let filtered = client
        .wallet
        .transparent_address_chain_events(address_chain_events_request(vec![
            wallet::AddressLookup {
                selector: Some(wallet::address_lookup::Selector::Address(
                    "tmBsTi2xWTjUdEXnuTceL7fecEQKeWaPDJd".to_owned(),
                )),
            },
        ]))
        .await;
    let mut events = client
        .chain
        .chain_events(chain::ChainEventsRequest {
            start: Some(event_stream_start_message(
                &EventStreamStartPosition::EarliestRetained,
            )),
            family: chain::ChainEventStreamFamily::Visible as i32,
        })
        .await?
        .into_inner();
    let first_event = events.message().await?;

    assert!(
        filtered.is_ok(),
        "the filtered stream was refused: {filtered:?}"
    );
    assert!(first_event.is_some(), "the stream closed before any event");
    Ok(())
}

fn address_chain_events_request(
    addresses: Vec<wallet::AddressLookup>,
) -> wallet::TransparentAddressChainEventsRequest {
    wallet::TransparentAddressChainEventsRequest {
        start: Some(event_stream_start_message(
            &EventStreamStartPosition::EarliestRetained,
        )),
        family: chain::ChainEventStreamFamily::Visible as i32,
        addresses,
    }
}

fn assert_refused_before_decoding(
    refusal: Option<&Status>,
    method: &str,
    field_name: &str,
) -> Result<()> {
    let refusal = refusal.ok_or_else(|| eyre!("{method} flood was accepted"))?;
    assert_eq!(refusal.code(), Code::InvalidArgument, "{refusal:?}");
    let expected_prefix = format!("{method} request field {field_name} carries ");
    assert!(
        refusal.message().starts_with(&expected_prefix),
        "expected a pre-decode refusal starting {expected_prefix:?}: {refusal:?}",
    );
    Ok(())
}

async fn spawn_wallet_query() -> Result<(
    NativeIndexClients<tonic::transport::Channel>,
    impl Sized + use<>,
)> {
    let (wallet_query, store_fixture, ingest_control_fixture) =
        native_serving_query_over(&ChainFixture::new(Network::ZcashRegtest).extend_blocks(2))
            .await?;
    let routes =
        NativeIndexGrpcAdapter::new(wallet_query, WalletEndpointMetadata::default()).into_routes();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let server_addr = listener.local_addr()?;
    tokio::spawn(
        Server::builder()
            .add_routes(routes)
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let client = NativeIndexClients::connect(format!("http://{server_addr}")).await?;
    Ok((client, (store_fixture, ingest_control_fixture)))
}

#[tokio::test]
async fn address_batch_requests_are_refused_before_decoding_above_the_wire_bound() -> Result<()> {
    let (mut client, _fixtures) = spawn_wallet_query().await?;
    let addresses = vec![
        wallet::AddressLookup::default();
        2 * zinder_core::MAX_TRANSPARENT_ADDRESSES_PER_BATCH + 1
    ];
    let balance_refusal = client
        .wallet
        .transparent_address_balances(wallet::TransparentAddressBalancesRequest {
            addresses: addresses.clone(),
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await
        .err();
    assert_refused_before_decoding(
        balance_refusal.as_ref(),
        "TransparentAddressBalances",
        "addresses",
    )?;
    let output_refusal = client
        .wallet
        .transparent_addresses_unspent_outputs(wallet::TransparentAddressesUnspentOutputsRequest {
            addresses,
            start_height: 1,
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await
        .err();
    assert_refused_before_decoding(
        output_refusal.as_ref(),
        "TransparentAddressesUnspentOutputs",
        "addresses",
    )
}
