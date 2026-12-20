//! The native `WalletQuery` listener never records a client address, and
//! records request parameters only below `info` and never in a metric label
//! (ADR-0025 decision 7).
//!
//! Each test serves the production listener on a runtime whose threads are
//! all captured, and drives the transparent and transaction methods with
//! distinctive parameters from one client origin.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use eyre::{Result, ensure};
use tokio::net::TcpListener;
use tokio_stream::StreamExt as _;
use tonic::Status;
use zinder_core::{Network, TransactionId};
use zinder_proto::v1::{
    chain,
    wallet::{self, address_lookup::Selector},
};
use zinder_runtime::{
    ClientAddressSource, CorsOrigins, GrpcProxyProtocol, RangeAdmissionPolicy, Readiness,
    ReadinessState, SupervisedRuntime, install_runtime_tracing_from_sources,
};
use zinder_testkit::NativeIndexClients;
use zinder_testkit::{
    ChainFixture, IngestControlFixture, MockTransactionBroadcaster, WalletServingStoreFixture,
    client_address_privacy::{
        CapturingServerRuntime, ClientOrigin, OriginChannel, RequestParameter,
        is_trace_export_child, regtest_transparent_address, run_with_trace_export,
    },
    sample_regtest_upgrade_activations,
};

use super::{QueryListener, serve_listener};
use crate::{
    AdmittedIngestControl, NativeIndexGrpcAdapter, OrderedBroadcaster, RocksDbCanonicalReader,
    RocksDbWalletReader, WalletEndpointMetadata, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};

const TIP: u32 = 120;
const CALL_LIMIT: Duration = Duration::from_secs(10);
/// The methods the tests drive, each of which opens a `wallet.request` span
/// while trace export is on.
const DRIVEN_METHODS: [&str; 7] = [
    "TransparentAddressUnspentOutputs",
    "TransparentAddressBalances",
    "TransparentAddressesUnspentOutputs",
    "TransparentAddressTxIdsInRange",
    "TransparentOutpointSpendStatus",
    "Transaction",
    "BroadcastTransaction",
];
const REQUESTED_HEIGHTS: [u32; 3] = [103, 106, 109];
const LOOKED_UP_TRANSACTION: &str =
    "d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7";
const SPENT_TRANSACTION: &str = "e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3";
const ACCEPTED_TRANSACTION: [u8; 32] = [0xa9; 32];
const SENT_TRANSACTION: [u8; 48] = [0xc4; 48];
const ADDRESS_HASH: [u8; 20] = [0x5e; 20];
const LOCK_HASH: [u8; 32] = [0x4f; 32];

/// The native listener, served on a captured runtime.
struct CapturedListener {
    address: SocketAddr,
    server: CapturingServerRuntime,
    node: MockTransactionBroadcaster,
    _supervision: SupervisedRuntime,
    _store: WalletServingStoreFixture,
    _ingest_control: IngestControlFixture,
}

impl CapturedListener {
    /// Serves a `TIP`-block chain, broadcasting through a verified node,
    /// with the client-address handling `origin` needs.
    async fn start(origin: ClientOrigin) -> Result<Self> {
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(TIP);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, wallet) = store.take_readers()?;
        let slot = WalletServingPairSlot::new(Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?));
        let node =
            MockTransactionBroadcaster::accepted(TransactionId::from_bytes(ACCEPTED_TRANSACTION))
                .with_node_activations(sample_regtest_upgrade_activations());
        let broadcaster = OrderedBroadcaster::new(node.clone(), []);
        broadcaster.verify(&slot).await?;
        let ingest_control_fixture = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
        let ingest_control = AdmittedIngestControl::connect(
            ingest_control_fixture.endpoint(),
            None,
            Network::ZcashRegtest,
        )
        .await?;
        let query = WalletServingQuery::from_admitted_native_serving_pair(slot, ingest_control)
            .with_node_broadcast(Some(broadcaster));
        let adapter = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default());

        let server = CapturingServerRuntime::start()?;
        let (client_address, proxy_protocol) = match origin {
            ClientOrigin::Peer => (
                ClientAddressSource::Connection,
                GrpcProxyProtocol::default(),
            ),
            ClientOrigin::ProxyPreface => (
                ClientAddressSource::Connection,
                GrpcProxyProtocol::resolve(Some("127.0.0.1/32"), ClientAddressSource::Connection)?,
            ),
            ClientOrigin::ProxyHeader => (
                ClientAddressSource::ProxyHeader,
                GrpcProxyProtocol::default(),
            ),
        };
        let runtime = server.runtime()?;
        let _entered = runtime.enter();
        let supervision = SupervisedRuntime::new(crate::runtime::SERVICE.name);
        let readiness = Readiness::new(ReadinessState::ready(Some(TIP)));
        let incoming = std::net::TcpListener::bind("127.0.0.1:0")?;
        incoming.set_nonblocking(true)?;
        let incoming = TcpListener::from_std(incoming)?;
        let address = incoming.local_addr()?;
        let listener = QueryListener {
            listen_addr: address,
            grpc_web: false,
            cors_origins: &CorsOrigins::default(),
            client_address,
            proxy_protocol,
            tls: None,
            range_admission: RangeAdmissionPolicy::default(),
            public_status: None,
            reflection: true,
        };
        let servers = adapter.into_servers();
        runtime.spawn(serve_listener(
            &supervision,
            (servers.chain, Some(servers.wallet)),
            Some(incoming),
            &listener,
            &readiness,
        )?);
        Ok(Self {
            address,
            server,
            node,
            _supervision: supervision,
            _store: store,
            _ingest_control: ingest_control_fixture,
        })
    }
}

fn by_address() -> wallet::AddressLookup {
    wallet::AddressLookup {
        selector: Some(Selector::Address(regtest_transparent_address(ADDRESS_HASH))),
    }
}

fn by_lock_hash() -> wallet::AddressLookup {
    wallet::AddressLookup {
        selector: Some(Selector::LockHash(LOCK_HASH.to_vec())),
    }
}

/// Every value the driven calls carry that the listener must not record at
/// `info` or above or in a metric label.
fn request_parameters() -> Vec<RequestParameter> {
    let mut parameters: Vec<RequestParameter> = REQUESTED_HEIGHTS
        .into_iter()
        .map(|height| RequestParameter::Height(u64::from(height)))
        .collect();
    parameters.extend(
        [
            regtest_transparent_address(ADDRESS_HASH),
            LOOKED_UP_TRANSACTION.to_owned(),
            SPENT_TRANSACTION.to_owned(),
        ]
        .map(RequestParameter::Text),
    );
    parameters.extend(
        [
            ADDRESS_HASH.to_vec(),
            LOCK_HASH.to_vec(),
            ACCEPTED_TRANSACTION.to_vec(),
            SENT_TRANSACTION.to_vec(),
        ]
        .map(RequestParameter::Bytes),
    );
    parameters
}

/// Waits for a call and keeps only whether it was answered, because these
/// tests check what the listener records, not what it answers.
async fn settle<T>(call: impl Future<Output = Result<tonic::Response<T>, Status>>) -> Option<T> {
    match tokio::time::timeout(CALL_LIMIT, call).await {
        Ok(Ok(response)) => Some(response.into_inner()),
        Ok(Err(_)) | Err(_) => None,
    }
}

/// Calls every transparent and transaction method.
async fn drive_transparent_and_transaction_methods(
    wallet: &mut NativeIndexClients<OriginChannel>,
) -> Result<()> {
    let [start_height, utxo_height, end_height] = REQUESTED_HEIGHTS;
    settle(wallet.wallet.transparent_address_unspent_outputs(
        wallet::TransparentAddressUnspentOutputsRequest {
            address: Some(by_address()),
            start_height: utxo_height,
            at_epoch_id: None,
            at_visible_tip: None,
        },
    ))
    .await;
    settle(
        wallet
            .wallet
            .transparent_address_balances(wallet::TransparentAddressBalancesRequest {
                addresses: vec![by_address(), by_lock_hash()],
                at_epoch_id: None,
                at_visible_tip: None,
            }),
    )
    .await;
    if let Some(mut pages) = settle(wallet.wallet.transparent_addresses_unspent_outputs(
        wallet::TransparentAddressesUnspentOutputsRequest {
            addresses: vec![by_lock_hash()],
            start_height: utxo_height,
            at_epoch_id: None,
            at_visible_tip: None,
        },
    ))
    .await
    {
        while let Ok(Some(Ok(_))) = tokio::time::timeout(CALL_LIMIT, pages.next()).await {}
    }
    settle(wallet.wallet.transparent_address_tx_ids_in_range(
        wallet::TransparentAddressTxIdsInRangeRequest {
            address: Some(by_address()),
            start_height,
            end_height,
            max_entries: 10,
            from_cursor: Vec::new(),
        },
    ))
    .await;
    settle(wallet.wallet.transparent_outpoint_spend_status(
        wallet::TransparentOutpointSpendStatusRequest {
            outpoints: vec![chain::OutPoint {
                transaction_id: SPENT_TRANSACTION.to_owned(),
                output_index: 3,
            }],
            at_epoch_id: None,
            at_visible_tip: None,
        },
    ))
    .await;
    settle(wallet.chain.transaction(chain::TransactionRequest {
        transaction_id: LOOKED_UP_TRANSACTION.to_owned(),
        at_epoch_id: None,
        at_visible_tip: None,
        status_only: false,
    }))
    .await;
    let broadcast = settle(wallet.chain.broadcast_transaction(
        chain::BroadcastTransactionRequest {
            raw_transaction: SENT_TRANSACTION.to_vec(),
        },
    ))
    .await;
    ensure!(
        broadcast.is_some(),
        "the listener must serve the driven calls"
    );
    Ok(())
}

/// Drives the transparent and transaction methods as `origin` and checks the
/// logs, spans, and metric labels the listener recorded.
async fn records_no_client_address_beside_request_parameters(
    origin: ClientOrigin,
    test: &str,
) -> Result<()> {
    if !is_trace_export_child() {
        return run_with_trace_export(module_path!(), test).await;
    }
    let (_tracing, _merged) =
        install_runtime_tracing_from_sources(crate::runtime::SERVICE.name, None)?;
    let listener = CapturedListener::start(origin).await?;
    let channel = OriginChannel::connect(listener.address, origin).await?;
    drive_transparent_and_transaction_methods(&mut NativeIndexClients::new(channel.clone()))
        .await?;
    ensure!(
        listener.node.call_count() == 1,
        "the node must receive the broadcast"
    );

    listener
        .server
        .check_wallet_request_spans(&DRIVEN_METHODS)?;
    listener.server.check_node_rpc_span()?;
    listener.server.check_wallet_rpc_completed_event()?;
    let client_addresses = channel.client_addresses();
    let parameters = request_parameters();
    listener.server.check_client_addresses(&client_addresses)?;
    listener
        .server
        .check_request_parameters_below_info(&parameters)?;
    listener
        .server
        .check_metric_labels(&client_addresses, &parameters)?;
    ensure!(
        !listener.server.log().events().is_empty() && !listener.server.log().spans().is_empty(),
        "the capture must record the listener's events and spans"
    );
    Ok(())
}

#[tokio::test]
async fn a_direct_peer_address_is_never_recorded() -> Result<()> {
    records_no_client_address_beside_request_parameters(
        ClientOrigin::Peer,
        "a_direct_peer_address_is_never_recorded",
    )
    .await
}

#[tokio::test]
async fn a_proxy_preface_address_is_never_recorded() -> Result<()> {
    records_no_client_address_beside_request_parameters(
        ClientOrigin::ProxyPreface,
        "a_proxy_preface_address_is_never_recorded",
    )
    .await
}

#[tokio::test]
async fn a_proxy_header_address_is_never_recorded() -> Result<()> {
    records_no_client_address_beside_request_parameters(
        ClientOrigin::ProxyHeader,
        "a_proxy_header_address_is_never_recorded",
    )
    .await
}

/// A served tree state adds no metric label that names its requested height.
///
/// Genesis is the height to ask for, because a label that rounds heights
/// down to a band, as `height_band` did, names it exactly.
#[tokio::test]
async fn a_served_tree_state_names_no_requested_height_in_a_metric_label() -> Result<()> {
    const GENESIS: u32 = 0;
    let listener = CapturedListener::start(ClientOrigin::Peer).await?;
    let channel = OriginChannel::connect(listener.address, ClientOrigin::Peer).await?;
    let served = settle(
        NativeIndexClients::new(channel.clone())
            .chain
            .tree_state_at_height(chain::TreeStateAtHeightRequest {
                height: GENESIS,
                at_epoch_id: None,
                at_visible_tip: None,
            }),
    )
    .await;
    ensure!(
        served.is_some(),
        "the listener must serve the genesis tree state"
    );
    listener.server.check_metric_labels(
        &channel.client_addresses(),
        &[RequestParameter::Height(u64::from(GENESIS))],
    )
}
