//! Lost broadcast reply recovery across a current sender and a lagging receiver
//! on both `light-wallet` and `wallet` serving presets.

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use eyre::{Result, eyre};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use serde_json::json;
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};
use tonic::{
    Code, Request,
    body::Body,
    codegen::{Service, http},
    server::NamedService,
    transport::Channel,
};
use tonic_types::StatusExt as _;
use zinder_core::{
    BlockHeight, ChainEpoch, Network, NetworkUpgradeActivations, TransactionId,
    TransactionPublicFacts, wire::encode_rpc_transaction_id_hex,
};
use zinder_lightwalletd::{
    DEFAULT_TIP_WAIT_MAX_BLOCKS, DEFAULT_TIP_WAIT_MAX_WAITERS, LightwalletdGrpcAdapter, TipWait,
};
use zinder_proto::compat::lightwalletd::{
    self, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_proto::wire::TransactionAbsence;
use zinder_query::{
    CanonicalReader as _, EpochPinRetention, OrderedBroadcaster, RocksDbCanonicalReader,
    RocksDbWalletReader, WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
};
use zinder_runtime::{ClientAddressSource, public_grpc_server};
use zinder_source::{
    NodeAuth, ZebraJsonRpcSource, ZebraJsonRpcSourceOptions, decode::decode_transaction,
};
use zinder_store::RawBlobRetention;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    IngestControlFixture, JsonRpcStub, JsonRpcTestServer, RpcReply, WalletServingStoreFixture,
    method,
};

use super::{
    nu7_fixture_transaction, publish_pending_mempool_entry, transaction,
    transaction_readers_with_node,
};
use crate::common::{admitted_mempool_surface, verified_node::verifiable_node};

const NU7_HEIGHT: u32 = 110;
const BROADCAST_TIMEOUT: Duration = Duration::from_millis(200);
const NODE_REPLY_DELAY: Duration = Duration::from_millis(600);
const CLIENT_DEADLINE: Duration = Duration::from_secs(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const TIP_WAIT_TIMEOUT: Duration = Duration::from_secs(3);

struct Generation {
    canonical: Arc<RocksDbCanonicalReader>,
    wallet: Arc<RocksDbWalletReader>,
    _store: WalletServingStoreFixture,
}

impl Generation {
    fn admit(writer: &mut CanonicalWriterFixture) -> Result<Self> {
        let mut store = writer.serving_store_fixture()?;
        let (mut canonical, wallet) = store.take_readers()?;
        canonical.try_catch_up()?;
        Ok(Self {
            canonical: Arc::new(RocksDbCanonicalReader::new(canonical)?),
            wallet: Arc::new(RocksDbWalletReader::new(wallet)),
            _store: store,
        })
    }

    fn read_pair(&self) -> Result<Arc<WalletServingReadPair>> {
        Ok(Arc::new(WalletServingReadPair::new(
            self.canonical.clone(),
            self.wallet.clone(),
        )?))
    }
}

struct SignedFixture {
    schedule: NetworkUpgradeActivations,
    chain: ChainFixture,
    writer: CanonicalWriterFixture,
    lagged: Generation,
    pending: Generation,
    facts: TransactionPublicFacts,
    raw: Vec<u8>,
    mined_height: BlockHeight,
}

impl SignedFixture {
    fn build() -> Result<Self> {
        let schedule = crate::common::verified_node::one_upgrade_per_height()?;
        let mut upgrades = schedule.activations().to_vec();
        let nu7 = upgrades
            .iter_mut()
            .find(|upgrade| upgrade.name == "NU7")
            .ok_or_else(|| eyre!("fixture must activate NU7"))?;
        nu7.activation_height = BlockHeight::new(NU7_HEIGHT);
        let schedule = NetworkUpgradeActivations::new(Network::ZcashRegtest, upgrades)?;
        let mined_height = BlockHeight::new(NU7_HEIGHT + 1);
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .extend_blocks(NU7_HEIGHT + 1)
            .with_raw_blob_retention(RawBlobRetention::All);
        let raw = nu7_fixture_transaction(&schedule, mined_height)?;
        let facts = decode_transaction(&raw)?.public_facts(Some(mined_height), &schedule)?;
        assert_eq!(facts.version, zinder_core::TransactionVersion::V6);
        let mined_block = chain
            .block_at(mined_height)
            .ok_or_else(|| eyre!("missing mining block"))?;
        let rows = FixtureTransactionRows::from_raw_transaction(
            facts.transaction_id,
            mined_height,
            mined_block.hash,
            0,
            raw.clone(),
        );
        let chain = chain.with_transaction_rows(rows);
        let mut writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).through(BlockHeight::new(NU7_HEIGHT - 1)),
            &schedule,
        )?;
        let lagged = Generation::admit(&mut writer)?;
        writer.append_live_block(&chain)?;
        let pending = Generation::admit(&mut writer)?;
        assert_eq!(
            lagged.canonical.chain_epoch().visible_tip_height.value() + 1,
            NU7_HEIGHT
        );
        assert_eq!(
            pending.canonical.chain_epoch().visible_tip_height.value(),
            NU7_HEIGHT
        );
        Ok(Self {
            schedule,
            chain,
            writer,
            lagged,
            pending,
            facts,
            raw,
            mined_height,
        })
    }

    fn mine_next_block(&mut self) -> Result<Generation> {
        self.writer.append_live_block(&self.chain)?;
        let mined = Generation::admit(&mut self.writer)?;
        assert_eq!(
            mined.canonical.chain_epoch().visible_tip_height,
            self.mined_height
        );
        Ok(mined)
    }
}

struct RunningListener {
    endpoint: String,
    shutdown: Option<oneshot::Sender<()>>,
    task: JoinHandle<std::io::Result<()>>,
}

impl RunningListener {
    async fn start<S>(service: S) -> Result<Self>
    where
        S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
            + NamedService
            + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            public_grpc_server(ClientAddressSource::Connection)
                .add_service(service)
                .serve_with_incoming_shutdown(listener, async move {
                    let _stopped = stopped.await;
                })
                .await
        });
        Ok(Self {
            endpoint,
            shutdown: Some(stop),
            task,
        })
    }

    async fn connect(&self) -> Result<CompactTxStreamerClient<Channel>> {
        Ok(tokio::time::timeout(
            CONNECT_TIMEOUT,
            CompactTxStreamerClient::connect(self.endpoint.clone()),
        )
        .await??)
    }

    async fn stop(mut self) -> Result<()> {
        if let Some(stop) = self.shutdown.take() {
            let _ = stop.send(());
        }
        tokio::time::timeout(CONNECT_TIMEOUT, self.task).await???;
        Ok(())
    }
}

fn delayed_accept_stub(raw: &[u8], id: TransactionId, accepted: Arc<AtomicBool>) -> JsonRpcStub {
    let expected_hex = hex::encode(raw);
    let txid_hex = encode_rpc_transaction_id_hex(id);
    method("sendrawtransaction").reply_with(move |params| {
        if params[0] == json!(expected_hex) {
            accepted.store(true, Ordering::Release);
            RpcReply::Delay(
                NODE_REPLY_DELAY,
                Box::new(RpcReply::result(json!(txid_hex))),
            )
        } else {
            RpcReply::error_with_code(-22, "submitted bytes did not match fixture")
        }
    })
}

fn broadcast_options() -> ZebraJsonRpcSourceOptions {
    ZebraJsonRpcSourceOptions {
        broadcast_timeout: Some(BROADCAST_TIMEOUT),
        ..Default::default()
    }
}

async fn wait_for_tip_waiters(metrics: &PrometheusHandle, count: u32) -> Result<()> {
    let expected = format!("zinder_lightwalletd_tip_waiters {count}");
    let started = Instant::now();
    while !metrics.render().lines().any(|line| line == expected) {
        eyre::ensure!(
            started.elapsed() < Duration::from_secs(5),
            "expected {expected}"
        );
        tokio::task::yield_now().await;
    }
    Ok(())
}

struct SequenceContext<'a> {
    fixture: &'a mut SignedFixture,
    control: &'a IngestControlFixture,
    node: &'a JsonRpcTestServer,
    accepted: &'a AtomicBool,
    metrics: &'a PrometheusHandle,
}

async fn run_lost_broadcast_sequence<Sender, Receiver, Publish>(
    sender_service: Sender,
    receiver_service: Receiver,
    context: &mut SequenceContext<'_>,
    mut publish_receiver: Publish,
) -> Result<()>
where
    Sender: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
        + NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    Sender::Future: Send + 'static,
    Receiver: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
        + NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    Receiver::Future: Send + 'static,
    Publish: FnMut(&Generation) -> Result<()>,
{
    let sender_listener = RunningListener::start(sender_service).await?;
    let receiver_listener = match RunningListener::start(receiver_service).await {
        Ok(listener) => listener,
        Err(err) => {
            let _ = sender_listener.stop().await;
            return Err(err);
        }
    };
    let sequence_outcome = execute_three_step_sequence(
        &sender_listener,
        &receiver_listener,
        context,
        &mut publish_receiver,
    )
    .await;
    let sender_stop = sender_listener.stop().await;
    let receiver_stop = receiver_listener.stop().await;
    sequence_outcome?;
    sender_stop?;
    receiver_stop?;
    Ok(())
}

async fn execute_three_step_sequence<Publish>(
    sender_listener: &RunningListener,
    receiver_listener: &RunningListener,
    context: &mut SequenceContext<'_>,
    publish_receiver: &mut Publish,
) -> Result<()>
where
    Publish: FnMut(&Generation) -> Result<()>,
{
    let mut sender = sender_listener.connect().await?;
    let mut receiver = receiver_listener.connect().await?;
    let pending_epoch = context.fixture.pending.canonical.chain_epoch();

    assert_lost_broadcast_reply(&mut sender, &context.fixture.raw, context.accepted).await?;
    assert_pending_on_lagging_receiver(
        &mut receiver,
        context.control,
        &context.fixture.facts,
        pending_epoch,
        &context.fixture.raw,
    )
    .await?;

    publish_receiver(&context.fixture.pending)?;
    let mined = context.fixture.mine_next_block()?;
    let mined_epoch = mined.canonical.chain_epoch();
    context.control.set_mempool_entries(&[]);
    context.control.set_mempool_transaction_error(Some(
        TransactionAbsence::at_epoch(mined_epoch, true).into_status("not in the mempool"),
    ));

    assert_mined_after_publication(&mut receiver, context.metrics, context.fixture, || {
        publish_receiver(&mined)
    })
    .await?;

    assert_eq!(context.node.requests_for("sendrawtransaction")?.len(), 1);
    assert!(context.node.requests_for("getrawtransaction")?.is_empty());
    Ok(())
}

async fn assert_lost_broadcast_reply(
    sender: &mut CompactTxStreamerClient<Channel>,
    raw: &[u8],
    accepted: &AtomicBool,
) -> Result<()> {
    let mut request = Request::new(lightwalletd::RawTransaction {
        data: raw.to_vec(),
        height: 0,
    });
    request.set_timeout(CLIENT_DEADLINE);
    let status = sender
        .send_transaction(request)
        .await
        .err()
        .ok_or_else(|| eyre!("delayed broadcast reply unexpectedly succeeded"))?;
    assert!(
        accepted.load(Ordering::Acquire),
        "node did not observe identical submitted bytes"
    );
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(
        status
            .get_error_details()
            .error_info()
            .map(|detail| detail.reason.as_str()),
        Some("NODE_UNAVAILABLE")
    );
    assert!(status.metadata().get("grpc-retry-pushback-ms").is_some());
    Ok(())
}

async fn assert_pending_on_lagging_receiver(
    receiver: &mut CompactTxStreamerClient<Channel>,
    control: &IngestControlFixture,
    facts: &TransactionPublicFacts,
    epoch: ChainEpoch,
    raw: &[u8],
) -> Result<()> {
    publish_pending_mempool_entry(control, facts, epoch, raw)?;
    let mut request = transaction(facts.transaction_id);
    request.set_timeout(CLIENT_DEADLINE);
    let pending = receiver.get_transaction(request).await?.into_inner();
    assert_eq!(pending.height, 0);
    assert_eq!(pending.data, raw);
    Ok(())
}

async fn assert_mined_after_publication<Publish>(
    receiver: &mut CompactTxStreamerClient<Channel>,
    metrics: &PrometheusHandle,
    fixture: &SignedFixture,
    publish_mined: Publish,
) -> Result<()>
where
    Publish: FnOnce() -> Result<()>,
{
    let mut request = transaction(fixture.facts.transaction_id);
    request.set_timeout(CLIENT_DEADLINE);
    let lookup = receiver.get_transaction(request);
    tokio::pin!(lookup);
    tokio::select! {
        reply = &mut lookup => {
            let status_summary = match reply {
                Ok(resp) => format!("ok at height {}", resp.into_inner().height),
                Err(status) => format!("err {} ({})", status.code(), status.message()),
            };
            return Err(eyre!("lookup completed before publication: {status_summary}"));
        }
        waited = wait_for_tip_waiters(metrics, 1) => waited?,
    }
    publish_mined()?;
    let mined = lookup.await?.into_inner();
    assert_eq!(mined.height, u64::from(fixture.mined_height.value()));
    assert_eq!(mined.data, fixture.raw);
    wait_for_tip_waiters(metrics, 0).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn lost_broadcast_reply_light_wallet() -> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _local = metrics::set_default_local_recorder(&recorder);

    let mut fixture = SignedFixture::build()?;
    let control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let accepted = Arc::new(AtomicBool::new(false));
    let send_stub = delayed_accept_stub(
        &fixture.raw,
        fixture.facts.transaction_id,
        Arc::clone(&accepted),
    );
    let run_outcome = async {
        let readers = transaction_readers_with_node(
            &fixture.schedule,
            Arc::clone(&fixture.pending.canonical),
            Arc::clone(&fixture.lagged.canonical),
            &control,
            (send_stub, broadcast_options()),
        )
        .await?;
        let slot = readers.reader_slot;
        let mut context = SequenceContext {
            fixture: &mut fixture,
            control: &control,
            node: &readers.node,
            accepted: &accepted,
            metrics: &metrics,
        };
        run_lost_broadcast_sequence(
            readers.sender.into_server(),
            readers.receiver.into_server(),
            &mut context,
            |generation| {
                drop(slot.publish(Arc::clone(&generation.canonical)));
                Ok(())
            },
        )
        .await
    }
    .await;
    let control_shutdown = control.shutdown().await;
    run_outcome?;
    control_shutdown?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn lost_broadcast_reply_wallet() -> Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _local = metrics::set_default_local_recorder(&recorder);

    let mut fixture = SignedFixture::build()?;
    let control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let accepted = Arc::new(AtomicBool::new(false));
    let send_stub = delayed_accept_stub(
        &fixture.raw,
        fixture.facts.transaction_id,
        Arc::clone(&accepted),
    );
    let run_outcome = async {
        let node = verifiable_node(
            &fixture.schedule,
            fixture.pending.canonical.chain_epoch().visible_tip_hash,
            [send_stub],
        )?;
        let source = ZebraJsonRpcSource::with_options(
            Network::ZcashRegtest,
            node.url(),
            NodeAuth::None,
            broadcast_options(),
        )?;
        let sender_slot = WalletServingPairSlot::new(fixture.pending.read_pair()?);
        let broadcaster = OrderedBroadcaster::new(source, []);
        broadcaster.verify(&sender_slot).await?;
        let sender_query = WalletServingQuery::from_serving_pair_slot(sender_slot)
            .with_node_broadcast(Some(broadcaster));
        let sender = LightwalletdGrpcAdapter::new(sender_query);

        let (receiver_slot, receiver_updater) = WalletServingPairSlot::with_updater(
            fixture.lagged.read_pair()?,
            EpochPinRetention::default(),
        );
        let mempool = admitted_mempool_surface(control.endpoint()).await?;
        let receiver =
            LightwalletdGrpcAdapter::new(WalletServingQuery::from_serving_pair_slot(receiver_slot))
                .with_mempool_surface(mempool)
                .with_tip_wait(TipWait::new(
                    TIP_WAIT_TIMEOUT,
                    DEFAULT_TIP_WAIT_MAX_BLOCKS,
                    DEFAULT_TIP_WAIT_MAX_WAITERS,
                ));
        let mut context = SequenceContext {
            fixture: &mut fixture,
            control: &control,
            node: &node,
            accepted: &accepted,
            metrics: &metrics,
        };
        run_lost_broadcast_sequence(
            sender.into_server(),
            receiver.into_server(),
            &mut context,
            |generation| {
                let _released = receiver_updater.publish(generation.read_pair()?)?;
                Ok(())
            },
        )
        .await
    }
    .await;
    let control_shutdown = control.shutdown().await;
    run_outcome?;
    control_shutdown?;
    Ok(())
}
