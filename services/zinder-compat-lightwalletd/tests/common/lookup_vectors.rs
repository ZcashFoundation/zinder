//! The shared Regtest lookup vectors, and the transparent address methods
//! they are sent to.

use eyre::{Result, eyre};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Status,
    transport::{Channel, Server},
};
use zinder_proto::compat::lightwalletd::{
    Address, AddressList, BlockId, BlockRange, Empty, GetAddressUtxosArg,
    TransparentAddressBlockFilter,
    compact_tx_streamer_client::CompactTxStreamerClient,
    compact_tx_streamer_server::{CompactTxStreamer, CompactTxStreamerServer},
};

/// A Regtest case of `test-vectors/pq_ua_lookup_vectors.json`.
pub(crate) struct RegtestLookupVector {
    pub(crate) name: String,
    pub(crate) address: String,
    /// The canonical lookup string of the key the address names, or `None`
    /// for an address a server must refuse.
    pub(crate) canonical: Option<String>,
}

pub(crate) fn regtest_lookup_vectors() -> Result<Vec<RegtestLookupVector>> {
    let vectors: serde_json::Value = serde_json::from_str(zinder_testkit::PQ_UA_LOOKUP_VECTORS)?;
    vectors["cases"]
        .as_array()
        .ok_or_else(|| eyre!("the lookup vectors have no cases"))?
        .iter()
        .filter(|case| case["network"] == "regtest")
        .map(|case| {
            let (Some(name), Some(address)) = (case["name"].as_str(), case["address"].as_str())
            else {
                return Err(eyre!("a lookup vector lacks its name or address"));
            };
            let canonical = case["canonical"].as_str().map(str::to_owned);
            if case["lookup_eligible"].as_bool() != Some(canonical.is_some()) {
                return Err(eyre!(
                    "{name}: only an eligible vector has a canonical form"
                ));
            }
            Ok(RegtestLookupVector {
                name: name.to_owned(),
                address: address.to_owned(),
                canonical,
            })
        })
        .collect()
}

/// Calls each of the six lightwalletd transparent address methods with
/// `address` alone, and returns the method names with the status each failed
/// with, or `None` for one that completed.
pub(crate) async fn transparent_method_failures(
    client: &mut CompactTxStreamerClient<Channel>,
    address: &str,
) -> [(&'static str, Option<Status>); 6] {
    let balance = client
        .get_taddress_balance(AddressList {
            addresses: vec![address.to_owned()],
        })
        .await
        .err();
    let balance_stream = client
        .get_taddress_balance_stream(tokio_stream::iter([Address {
            address: address.to_owned(),
        }]))
        .await
        .err();
    let utxos = GetAddressUtxosArg {
        addresses: vec![address.to_owned()],
        ..GetAddressUtxosArg::default()
    };
    let utxo_list = client.get_address_utxos(utxos.clone()).await.err();
    let utxo_stream = stream_failure(client.get_address_utxos_stream(utxos).await).await;
    let filter = TransparentAddressBlockFilter {
        address: address.to_owned(),
        range: Some(BlockRange {
            start: Some(BlockId {
                height: 1,
                hash: Vec::new(),
            }),
            end: None,
            pool_types: Vec::new(),
        }),
    };
    let txids = stream_failure(client.get_taddress_txids(filter.clone()).await).await;
    let transactions = stream_failure(client.get_taddress_transactions(filter).await).await;
    [
        ("GetTaddressBalance", balance),
        ("GetTaddressBalanceStream", balance_stream),
        ("GetAddressUtxos", utxo_list),
        ("GetAddressUtxosStream", utxo_stream),
        ("GetTaddressTxids", txids),
        ("GetTaddressTransactions", transactions),
    ]
}

/// [`transparent_method_failures`] of `adapter`, served on a local port for
/// the call.
pub(crate) async fn served_method_failures(
    adapter: impl CompactTxStreamer,
    address: &str,
) -> Result<[(&'static str, Option<Status>); 6]> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let server = Server::builder()
        .add_service(CompactTxStreamerServer::new(adapter))
        .serve_with_incoming(TcpListenerStream::new(listener));
    let calls = async {
        let mut client = CompactTxStreamerClient::connect(url).await?;
        Ok(transparent_method_failures(&mut client, address).await)
    };
    tokio::select! {
        stopped = server => Err(eyre!("RPC server stopped: {stopped:?}")),
        failures = tokio::time::timeout(std::time::Duration::from_secs(20), calls) => failures?,
    }
}

/// Checks that `adapter` advertises `pqTransparentSupport` as `supported`
/// and that each transparent address method agrees.
///
/// Each method answers the valid post-quantum `lookup`, or refuses it with
/// `UNIMPLEMENTED`. A malformed lookup is `INVALID_ARGUMENT` either way.
pub(crate) async fn assert_post_quantum_admission(
    adapter: &(impl CompactTxStreamer + Clone),
    lookup: &str,
    supported: bool,
) -> Result<()> {
    let lightd_info = adapter
        .get_lightd_info(tonic::Request::new(Empty {}))
        .await?
        .into_inner();
    assert_eq!(lightd_info.pq_transparent_support, supported);
    let refusal = (!supported).then_some(Code::Unimplemented);
    for (address, expected) in [
        (lookup.to_owned(), refusal),
        (format!("{lookup}!"), Some(Code::InvalidArgument)),
    ] {
        for (method, failure) in served_method_failures(adapter.clone(), &address).await? {
            assert_eq!(
                failure.as_ref().map(Status::code),
                expected,
                "{method} {address}: {failure:?}"
            );
        }
    }
    Ok(())
}

/// The failure of a stream call, whether at the call or at a later message.
async fn stream_failure<T>(
    call: Result<tonic::Response<tonic::Streaming<T>>, Status>,
) -> Option<Status> {
    let mut messages = match call {
        Err(status) => return Some(status),
        Ok(response) => response.into_inner(),
    };
    loop {
        match messages.message().await {
            Ok(Some(_)) => {}
            Ok(None) => return None,
            Err(status) => return Some(status),
        }
    }
}
