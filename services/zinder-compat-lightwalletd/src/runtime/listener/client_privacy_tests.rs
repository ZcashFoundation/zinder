//! The compatibility listener never records a client address, and records
//! request parameters only below `info` and never in a metric label
//! (ADR-0025 decision 7).
//!
//! Each test serves the production listener on a runtime whose threads are
//! all captured, drives every `CompactTxStreamer` method with distinctive
//! parameters from one client origin, and checks what the listener logged,
//! traced, and counted.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use eyre::{Result, ensure};
use tokio::{net::TcpListener, sync::watch};
use tokio_stream::StreamExt as _;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use zinder_core::{Network, RawTransactionBytes, TransactionId};
use zinder_proto::compat::lightwalletd::{
    self, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_runtime::{
    ClientAddressSource, CorsOrigins, GrpcProxyProtocol, RangeAdmissionPolicy, Readiness,
    ReadinessState, RuntimeService, SupervisedRuntime, install_runtime_tracing_from_sources,
};
use zinder_testkit::{
    ChainFixture, MockTransactionBroadcaster, WalletServingStoreFixture,
    client_address_privacy::{
        CapturingServerRuntime, ClientOrigin, OriginChannel, RequestParameter,
        is_trace_export_child, regtest_transparent_address, run_with_trace_export,
    },
    sample_regtest_upgrade_activations,
};
use zinder_wallet_query::{
    OrderedBroadcaster, RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair,
};

use super::{
    BrowserListener,
    gateway_tests::{MinedBlocks, PendingMempool},
    serve_listener,
};
use crate::{LightwalletdGrpcAdapter, LightwalletdPing};

const TIP: u32 = 120;
const CALL_LIMIT: Duration = Duration::from_secs(10);
/// The methods the tests drive, each of which opens a `wallet.request` span
/// while trace export is on.
const DRIVEN_METHODS: [&str; 21] = [
    "GetLatestBlock",
    "GetBlock",
    "GetBlockNullifiers",
    "GetBlockRange",
    "GetBlockRangeNullifiers",
    "GetTransaction",
    "GetTreeState",
    "GetLatestTreeState",
    "GetSubtreeRoots",
    "GetLightdInfo",
    "GetStandardFee",
    "Ping",
    "GetTaddressTxids",
    "GetTaddressTransactions",
    "GetTaddressBalance",
    "GetTaddressBalanceStream",
    "GetAddressUtxos",
    "GetAddressUtxosStream",
    "GetMempoolTx",
    "GetMempoolStream",
    "SendTransaction",
];
/// The heights and range bounds the calls ask for. None is a height the
/// listener reports on its own, such as the tip.
const REQUESTED_HEIGHTS: [u64; 6] = [103, 106, 107, 109, 111, 113];
/// A subtree index no tree reaches.
const SUBTREE_START_INDEX: u32 = 7_919;
const LOOKED_UP_TRANSACTION: [u8; 32] = [0xd7; 32];
const ACCEPTED_TRANSACTION: [u8; 32] = [0xa9; 32];
const SENT_TRANSACTION: [u8; 48] = [0xc4; 48];
const EXCLUDED_SUFFIX: [u8; 4] = [0xb8; 4];
const ADDRESS_HASH: [u8; 20] = [0x5e; 20];

type PrivacyQuery = WalletServingQuery<Option<OrderedBroadcaster<MockTransactionBroadcaster>>>;

/// The production compatibility listener, served on a captured runtime.
struct CapturedListener {
    address: SocketAddr,
    server: CapturingServerRuntime,
    node: MockTransactionBroadcaster,
    tip_changes: watch::Sender<u64>,
    _supervision: SupervisedRuntime,
    _store: WalletServingStoreFixture,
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
        let query: PrivacyQuery =
            WalletServingQuery::from_serving_pair_slot(slot).with_node_broadcast(Some(broadcaster));
        let (tip_changes, observed_tips) = watch::channel(0);
        let adapter = LightwalletdGrpcAdapter::new(query)
            .with_mempool_surface(Arc::new(PendingMempool::new()?))
            .with_tip_change_watcher(Arc::new(MinedBlocks(observed_tips)))
            .with_ping(LightwalletdPing::enabled(CancellationToken::new()));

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
        let supervision = SupervisedRuntime::new(RuntimeService::Lightwalletd);
        let readiness = Readiness::new(ReadinessState::ready(Some(TIP)));
        let incoming = std::net::TcpListener::bind("127.0.0.1:0")?;
        incoming.set_nonblocking(true)?;
        let incoming = TcpListener::from_std(incoming)?;
        let address = incoming.local_addr()?;
        let listener = BrowserListener {
            grpc_web: false,
            cors_origins: &CorsOrigins::default(),
            client_address,
            proxy_protocol,
            tls: None,
            range_admission: RangeAdmissionPolicy::default(),
            public_status: None,
            reflection: true,
        };
        runtime.spawn(serve_listener(
            &supervision,
            adapter.into_server(),
            incoming,
            &listener,
            &readiness,
        )?);
        Ok(Self {
            address,
            server,
            node,
            tip_changes,
            _supervision: supervision,
            _store: store,
        })
    }
}

fn transparent_address() -> String {
    regtest_transparent_address(ADDRESS_HASH)
}

fn block_id(height: u64) -> lightwalletd::BlockId {
    lightwalletd::BlockId {
        height,
        hash: Vec::new(),
    }
}

fn block_range(start: u64, end: u64) -> lightwalletd::BlockRange {
    lightwalletd::BlockRange {
        start: Some(block_id(start)),
        end: Some(block_id(end)),
        pool_types: Vec::new(),
    }
}

/// Every value the driven calls carry that the listener must not record at
/// `info` or above or in a metric label.
fn request_parameters() -> Vec<RequestParameter> {
    let mut parameters: Vec<RequestParameter> = REQUESTED_HEIGHTS
        .into_iter()
        .chain([u64::from(SUBTREE_START_INDEX)])
        .map(RequestParameter::Height)
        .collect();
    parameters.push(RequestParameter::Text(transparent_address()));
    parameters.extend(
        [
            LOOKED_UP_TRANSACTION.to_vec(),
            ACCEPTED_TRANSACTION.to_vec(),
            SENT_TRANSACTION.to_vec(),
            EXCLUDED_SUFFIX.to_vec(),
            ADDRESS_HASH.to_vec(),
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

/// Reads a server stream to its end, or until it fails or stalls.
async fn drain<T>(
    call: impl Future<Output = Result<tonic::Response<tonic::Streaming<T>>, Status>>,
) {
    if let Some(mut stream) = settle(call).await {
        while let Ok(Some(Ok(_))) = tokio::time::timeout(CALL_LIMIT, stream.next()).await {}
    }
}

/// Calls the block, transaction, and tree-state methods.
#[allow(
    deprecated,
    reason = "The listener still serves the deprecated nullifier methods, so the check covers them."
)]
async fn drive_chain_methods(wallet: &mut CompactTxStreamerClient<OriginChannel>) -> Result<()> {
    let latest = settle(wallet.get_latest_block(lightwalletd::ChainSpec {})).await;
    ensure!(
        latest.is_some_and(|block| block.height == u64::from(TIP)),
        "the listener must serve the driven calls"
    );
    settle(wallet.get_block(block_id(111))).await;
    settle(wallet.get_block_nullifiers(block_id(113))).await;
    drain(wallet.get_block_range(block_range(103, 107))).await;
    drain(wallet.get_block_range_nullifiers(block_range(106, 107))).await;
    settle(wallet.get_transaction(lightwalletd::TxFilter {
        block: None,
        index: 0,
        hash: LOOKED_UP_TRANSACTION.to_vec(),
    }))
    .await;
    settle(wallet.get_tree_state(block_id(109))).await;
    settle(wallet.get_latest_tree_state(lightwalletd::Empty {})).await;
    drain(wallet.get_subtree_roots(lightwalletd::GetSubtreeRootsArg {
        start_index: SUBTREE_START_INDEX,
        shielded_protocol: lightwalletd::ShieldedProtocol::Sapling.into(),
        max_entries: 2,
    }))
    .await;
    settle(wallet.get_lightd_info(lightwalletd::Empty {})).await;
    settle(wallet.get_standard_fee(lightwalletd::Empty {})).await;
    settle(wallet.ping(lightwalletd::Duration { interval_us: 1 })).await;
    Ok(())
}

/// Calls the transparent-address, mempool, and broadcast methods.
async fn drive_wallet_methods(
    wallet: &mut CompactTxStreamerClient<OriginChannel>,
    listener: &CapturedListener,
) {
    let address = transparent_address();
    let history = lightwalletd::TransparentAddressBlockFilter {
        address: address.clone(),
        range: Some(block_range(103, 109)),
    };
    drain(wallet.get_taddress_txids(history.clone())).await;
    drain(wallet.get_taddress_transactions(history)).await;
    settle(wallet.get_taddress_balance(lightwalletd::AddressList {
        addresses: vec![address.clone()],
    }))
    .await;
    settle(
        wallet.get_taddress_balance_stream(tokio_stream::iter([lightwalletd::Address {
            address: address.clone(),
        }])),
    )
    .await;
    let utxos = lightwalletd::GetAddressUtxosArg {
        addresses: vec![address],
        start_height: 106,
        max_entries: 0,
    };
    settle(wallet.get_address_utxos(utxos.clone())).await;
    drain(wallet.get_address_utxos_stream(utxos)).await;
    drain(wallet.get_mempool_tx(lightwalletd::GetMempoolTxRequest {
        exclude_txid_suffixes: vec![EXCLUDED_SUFFIX.to_vec()],
        pool_types: Vec::new(),
    }))
    .await;
    if let Some(mut mempool) = settle(wallet.get_mempool_stream(lightwalletd::Empty {})).await {
        let _snapshot = tokio::time::timeout(CALL_LIMIT, mempool.next()).await;
        listener.tip_changes.send_modify(|tip| *tip += 1);
        while let Ok(Some(Ok(_))) = tokio::time::timeout(CALL_LIMIT, mempool.next()).await {}
    }
    settle(wallet.send_transaction(lightwalletd::RawTransaction {
        data: SENT_TRANSACTION.to_vec(),
        height: 0,
    }))
    .await;
}

/// Drives every `CompactTxStreamer` method as `origin` and checks the logs,
/// spans, and metric labels the listener recorded.
async fn records_no_client_address_beside_request_parameters(
    origin: ClientOrigin,
    test: &str,
) -> Result<()> {
    if !is_trace_export_child() {
        return run_with_trace_export(module_path!(), test).await;
    }
    let (_tracing, _merged) =
        install_runtime_tracing_from_sources(RuntimeService::WalletQuery, None)?;
    let listener = CapturedListener::start(origin).await?;
    let channel = OriginChannel::connect(listener.address, origin).await?;
    let mut wallet = CompactTxStreamerClient::new(channel.clone());
    drive_chain_methods(&mut wallet).await?;
    drive_wallet_methods(&mut wallet, &listener).await;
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
    assert_eq!(
        zinder_testkit::client_address_privacy::PROXY_CLIENT_ADDRESS_HEADER,
        zinder_runtime::PROXY_CLIENT_ADDRESS_HEADER
    );
    records_no_client_address_beside_request_parameters(
        ClientOrigin::ProxyHeader,
        "a_proxy_header_address_is_never_recorded",
    )
    .await
}

/// A wallet can broadcast through an endpoint it never syncs from: a
/// `SendTransaction` that is the first and only call on a new connection
/// reaches the node and returns its answer.
#[tokio::test]
async fn send_transaction_alone_on_a_new_connection_reaches_the_node() -> Result<()> {
    let listener = CapturedListener::start(ClientOrigin::Peer).await?;
    let channel = OriginChannel::connect(listener.address, ClientOrigin::Peer).await?;
    let sent = tokio::time::timeout(
        CALL_LIMIT,
        CompactTxStreamerClient::new(channel).send_transaction(lightwalletd::RawTransaction {
            data: SENT_TRANSACTION.to_vec(),
            height: 0,
        }),
    )
    .await??
    .into_inner();

    assert_eq!(sent.error_code, 0, "{}", sent.error_message);
    assert_eq!(
        listener.node.captured_calls(),
        [RawTransactionBytes::new(SENT_TRANSACTION.to_vec())]
    );
    Ok(())
}
