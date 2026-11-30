//! Activation-shaped broadcast traffic through both lightwalletd serving modes.

mod measurements;

use std::{convert::Infallible, pin::pin, sync::Arc, time::Duration};

use eyre::{Result, ensure, eyre};

use futures_util::future::join_all;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    sync::{Notify, oneshot},
    task::{JoinHandle, JoinSet},
    time::Instant,
};
use tonic::{
    Code, Request, Status,
    body::Body,
    server::NamedService,
    transport::{Channel, Endpoint},
};
use tower::Service;
use zebra_chain::{
    parameters::NetworkUpgrade, serialization::ZcashDeserializeInto as _, transaction::Transaction,
};
use zinder_core::{
    BlockHeight, BlockId, Network, NetworkUpgradeActivations, UnixTimestampMillis,
    wire::decode_rpc_transaction_id_hex,
};
use zinder_ingest::{CanonicalConstructionConfig, load_fresh_canonical};
use zinder_proto::compat::lightwalletd::{
    ChainSpec, RawTransaction, SendResponse, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_query::{
    DEFAULT_TREE_STATE_REPLAY_WAIT, DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT, ForwardedReadLimit,
    OrderedBroadcaster, RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair,
};
use zinder_runtime::{
    BrowserOrigins, ClientAddressSource, GrpcProxyProtocol, RangeAdmissionPolicy, Readiness,
    ReadinessState, RuntimeService, SupervisedRuntime,
};
use zinder_source::{NodeAuth, NodeSource as _, NodeTarget, ZebraJsonRpcSource};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
    RocksDbCanonicalBuilder, RocksDbResourceBudget,
};
use zinder_testkit::{
    P2pkhSpendArgs, TRANSPARENT_BROADCAST_TEST_SEED, TransparentTestKey, WalletServingStoreFixture,
    live::{init, optional_env, require_live_for},
    local_network_from_activations,
};

use self::measurements::BurstMetrics;
use crate::{
    CanonicalReaderSlot, LightwalletdGrpcAdapter,
    runtime::listener::{BrowserListener, serve_listener},
};

const ACTIVATION: u32 = 140;
const CLIENT_COUNTS: [usize; 5] = [8, 24, 32, 96, 128];
const TRANSACTIONS: usize = 24;
const RESPONSE_BUDGET: Duration = Duration::from_secs(9);
const TIP_OVERLAP_BUDGET: Duration = Duration::from_secs(5);

type Client = CompactTxStreamerClient<Channel>;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live test; see CLAUDE.md §Live Node Tests"]
#[allow(
    clippy::too_many_lines,
    reason = "The scenario keeps activation, mining, and fallback in one chain sequence."
)]
async fn resubmission_bursts_across_activation() -> Result<()> {
    let _guard = init();
    let Some(env) = require_live_for(&[Network::ZcashRegtest])? else {
        return Ok(());
    };
    if optional_env("ZINDER_TEST_NU7_BURST")?.as_deref() != Some("1") {
        return Ok(());
    }
    let metrics = BurstMetrics::install(
        optional_env("ZINDER_TEST_NU7_BURST_REPORT")?.as_deref() == Some("1"),
    )?;
    let rpc = RegtestRpc::new(&env.target)?;
    let node = ZebraJsonRpcSource::from_node_target(&env.target)?;
    let activations = Arc::new(node.fetch_network_upgrade_activations().await?);
    assert_eq!(
        activations.activation_height_by_name("NU7"),
        Some(BlockHeight::new(ACTIVATION))
    );
    let tip = node.tip_id().await?;
    ensure!(
        tip.height.value() < ACTIVATION - 1,
        "start with a fresh premine below height 139"
    );
    rpc.mine(ACTIVATION - 2 - tip.height.value()).await?;
    let (submissions, v4) = fixture_transactions(&rpc, &activations).await?;
    let proxy = NodeProxy::start(&env.target).await?;
    let mut primary = env.target.clone();
    primary.json_rpc_addr = format!("http://{}", proxy.address);
    let proxied_node = ZebraJsonRpcSource::from_node_target(&primary)?;
    let nodes = OrderedBroadcaster::connect(&primary, std::slice::from_ref(&env.target))?;
    let before = Serving::start(
        &env.target,
        &node,
        &proxied_node,
        &activations,
        nodes.clone(),
    )
    .await?;
    before.assert_tips(ACTIVATION - 2).await?;
    rpc.mine(2).await?;
    drop(before);

    let mut served = Serving::start(
        &env.target,
        &node,
        &proxied_node,
        &activations,
        nodes.clone(),
    )
    .await?;
    assert_eq!(served.wallet.height, ACTIVATION);
    let (wallet_first, light_first) = submissions.split_at(TRANSACTIONS / 2);
    for (mode, first_submissions) in [
        (&served.wallet, wallet_first),
        (&served.light_wallet, light_first),
    ] {
        mode.wave("activation", first_submissions, 0, &metrics)
            .await?;
    }

    rpc.assert_mempool_contains(&submissions).await?;
    for mode in [&served.wallet, &served.light_wallet] {
        mode.assert_tip_during_send(&proxy, &submissions[0]).await?;
    }
    served
        .retry_client_counts("mempool", &submissions, &metrics)
        .await?;

    served.assert_v4_rejection(&rpc, &v4).await?;

    let mut pending = submissions.iter().collect::<Vec<_>>();
    let mut height = ACTIVATION;
    while !pending.is_empty() {
        let block = rpc
            .mine(1)
            .await?
            .ok_or_else(|| eyre!("generate returned no block hash"))?;
        height += 1;
        let block = rpc.call_for_result("getblock", json!([block, 1])).await?;
        let mined = block["tx"]
            .as_array()
            .ok_or_else(|| eyre!("getblock returned no transactions"))?;
        pending.retain(|tx| !mined.iter().any(|id| id.as_str() == Some(&tx.txid)));
        ensure!(
            height < ACTIVATION + 120,
            "{} transactions expired before mining",
            pending.len()
        );
        served = Serving::start(
            &env.target,
            &node,
            &proxied_node,
            &activations,
            nodes.clone(),
        )
        .await?;
        if !pending.is_empty() {
            let pending_transactions = pending.iter().map(|tx| (*tx).clone()).collect::<Vec<_>>();
            served
                .retry("pending", &pending_transactions, &metrics)
                .await?;
        }
    }
    served
        .retry_client_counts("mined", &submissions, &metrics)
        .await?;

    proxy.stop().await;
    let tx = &submissions[0];
    let accepted = send(served.wallet.tip_client.clone(), tx.request.clone()).await?;
    assert_eq!(nodes.preferred_position(), 1);
    assert_eq!(accepted.error_code, 0);
    assert_eq!(accepted.error_message, tx.txid);
    Ok(())
}

#[derive(Clone)]
struct Submission {
    request: RawTransaction,
    txid: String,
}

#[derive(Deserialize)]
struct Output {
    txid: String,
    #[serde(rename = "outputIndex")]
    vout: u32,
    satoshis: u64,
    height: u32,
}

async fn fixture_transactions(
    rpc: &RegtestRpc<'_>,
    activations: &NetworkUpgradeActivations,
) -> Result<(Vec<Submission>, RawTransaction)> {
    let key = TransparentTestKey::from_seed_with_local_network(
        &TRANSPARENT_BROADCAST_TEST_SEED,
        local_network_from_activations(activations),
    )?;
    let recipient = key.scratch_recipient_address(879);
    let outputs: Vec<Output> = serde_json::from_value(
        rpc.call_for_result(
            "getaddressutxos",
            json!([{ "addresses": [key.address_base58()] }]),
        )
        .await?,
    )?;
    // Each request spends a separate mature output. The same signed bytes are
    // replayed through both modes, with the expiry copied into half the envelopes.
    let mut outputs = outputs
        .into_iter()
        .filter(|output| output.height <= ACTIVATION - 1 - 100);
    let mut spend_args = |target_height| -> Result<_> {
        let output = outputs
            .next()
            .ok_or_else(|| eyre!("need {} mature fixture outputs", TRANSACTIONS + 1))?;
        Ok(P2pkhSpendArgs {
            coinbase_txid_be: decode_rpc_transaction_id_hex(&output.txid)?.as_bytes(),
            coinbase_vout: output.vout,
            coinbase_value_zats: output.satoshis,
            recipient: &recipient,
            target_height,
        })
    };
    let expiry = ACTIVATION + 120;
    let v4 = key.build_p2pkh_spend_v4(&spend_args(ACTIVATION - 1)?, expiry)?;
    let submissions = (0..TRANSACTIONS)
        .map(|index| {
            let raw_tx = key.build_p2pkh_spend(&spend_args(ACTIVATION)?)?;
            let tx: Transaction = raw_tx.as_slice().zcash_deserialize_into()?;
            assert_eq!(tx.version(), 6);
            assert_eq!(tx.network_upgrade(), Some(NetworkUpgrade::Nu7));
            assert_eq!(tx.expiry_height().map(|height| height.0), Some(expiry));
            Ok(Submission {
                request: RawTransaction {
                    data: raw_tx,
                    height: if index % 2 == 0 { u64::from(expiry) } else { 0 },
                },
                txid: tx.hash().to_string(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((
        submissions,
        RawTransaction {
            data: v4,
            height: 0,
        },
    ))
}

struct Serving {
    _store: WalletServingStoreFixture,
    wallet: ServingMode,
    light_wallet: ServingMode,
}

impl Serving {
    async fn start(
        target: &NodeTarget,
        node: &ZebraJsonRpcSource,
        light_wallet_node: &ZebraJsonRpcSource,
        activations: &Arc<NetworkUpgradeActivations>,
        broadcaster: OrderedBroadcaster<ZebraJsonRpcSource>,
    ) -> Result<Self> {
        let tip = node.tip_id().await?;
        let (store, canonical, pair) = build_readers(target, node, activations, tip).await?;
        let slot = WalletServingPairSlot::new(Arc::new(pair));
        broadcaster.verify(&slot).await?;
        let query =
            WalletServingQuery::from_serving_pair_slot(slot).with_node_broadcast(Some(broadcaster));
        let wallet = LightwalletdGrpcAdapter::new(query);
        let light_wallet = LightwalletdGrpcAdapter::for_light_wallet(
            CanonicalReaderSlot::new(canonical),
            light_wallet_node.clone(),
            DEFAULT_TREE_STATE_REPLAY_WAIT,
            DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
            ForwardedReadLimit::default(),
        );
        let wallet = ServingMode::start("wallet", tip.height.value(), wallet.into_server()).await?;
        let light_wallet = ServingMode::start(
            "light-wallet",
            tip.height.value(),
            light_wallet.into_server(),
        )
        .await?;
        Ok(Self {
            _store: store,
            wallet,
            light_wallet,
        })
    }

    async fn assert_tips(&self, height: u32) -> Result<()> {
        for mode in [&self.wallet, &self.light_wallet] {
            assert_tip(&mut mode.tip_client.clone(), height).await?;
        }
        Ok(())
    }

    async fn assert_v4_rejection(
        &self,
        rpc: &RegtestRpc<'_>,
        transaction: &RawTransaction,
    ) -> Result<()> {
        let params = json!([hex::encode(&transaction.data)]);
        // The node can wrap subsequent replies in a cached rejection. Compare
        // the compatibility replies with the node's verdict after a replay.
        let initial = rpc.call("sendrawtransaction", params.clone()).await?;
        ensure!(
            initial["error"]["message"]
                .as_str()
                .is_some_and(|message| message.contains("not supported by the network upgrade")),
            "unexpected initial v4 verdict: {}",
            initial["error"]
        );
        let node_reply = rpc.call("sendrawtransaction", params).await?;
        let rejection_code = i32::try_from(
            node_reply["error"]["code"]
                .as_i64()
                .ok_or_else(|| eyre!("v4 rejection has no numeric code"))?,
        )?;
        let rejection = node_reply["error"]["message"]
            .as_str()
            .ok_or_else(|| eyre!("node accepted v4 after NU7"))?;
        ensure!(
            rejection_code != 0 && rejection.contains("not supported by the network upgrade"),
            "unexpected v4 rejection: {rejection}"
        );
        for mode in [&self.wallet, &self.light_wallet] {
            let reply = send(mode.tip_client.clone(), transaction.clone()).await?;
            assert_eq!(reply.error_code, rejection_code);
            assert_eq!(reply.error_message, rejection);
        }
        Ok(())
    }

    async fn retry_client_counts(
        &self,
        phase: &str,
        submissions: &[Submission],
        metrics: &BurstMetrics,
    ) -> Result<()> {
        for count in CLIENT_COUNTS {
            let wave: Vec<_> = submissions.iter().cycle().take(count).cloned().collect();
            self.retry(phase, &wave, metrics).await?;
        }
        Ok(())
    }

    async fn retry(
        &self,
        phase: &str,
        submissions: &[Submission],
        metrics: &BurstMetrics,
    ) -> Result<()> {
        for mode in [&self.wallet, &self.light_wallet] {
            mode.wave(phase, submissions, -27, metrics).await?;
        }
        Ok(())
    }
}

async fn build_readers(
    target: &NodeTarget,
    node: &ZebraJsonRpcSource,
    activations: &Arc<NetworkUpgradeActivations>,
    tip: BlockId,
) -> Result<(
    WalletServingStoreFixture,
    Arc<RocksDbCanonicalReader>,
    WalletServingReadPair,
)> {
    let genesis = node.fetch_block_at(BlockHeight::new(0)).await?;
    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        genesis.block_time_seconds,
        tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(100)?,
    )?;
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("canonical-primary");
    let builder = RocksDbCanonicalBuilder::create_fresh(
        &path,
        plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let config = CanonicalConstructionConfig::for_local_tests(
        target.request_timeout,
        Arc::clone(activations),
    );
    let loaded = load_fresh_canonical(builder, node, &config).await?;
    let validated = loaded.builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        tip,
        UnixTimestampMillis::now(),
    ))?;
    let canonical = validated.publish_baseline(publication)?;
    let mut fixture =
        WalletServingStoreFixture::from_published_canonical(temp, &path, canonical, activations)?;
    let (canonical, wallet) = fixture.take_readers()?;
    let canonical = Arc::new(RocksDbCanonicalReader::new(canonical)?);
    let pair = WalletServingReadPair::new(
        canonical.clone(),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?;
    Ok((fixture, canonical, pair))
}

struct ServingMode {
    height: u32,
    name: &'static str,
    endpoint: Endpoint,
    tip_client: Client,
    server: JoinHandle<std::io::Result<()>>,
}

impl ServingMode {
    async fn start<S>(name: &'static str, height: u32, service: S) -> Result<Self>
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
        let endpoint = Endpoint::from_shared(format!("http://{}", listener.local_addr()?))?;
        let runtime = SupervisedRuntime::new(RuntimeService::CompatLightwalletd);
        let readiness = Readiness::new(ReadinessState::ready(Some(height)));
        let settings = BrowserListener {
            browser_origins: &BrowserOrigins::default(),
            client_address: ClientAddressSource::default(),
            proxy_protocol: GrpcProxyProtocol::default(),
            tls: None,
            range_admission: RangeAdmissionPolicy::default(),
        };
        let server = tokio::spawn(serve_listener(
            &runtime, service, listener, &settings, &readiness,
        )?);
        let tip_client = Client::new(endpoint.connect().await?);
        Ok(Self {
            height,
            name,
            endpoint,
            tip_client,
            server,
        })
    }

    async fn assert_tip_during_send(
        &self,
        proxy: &NodeProxy,
        submission: &Submission,
    ) -> Result<()> {
        let (node_replied, release_reply) = proxy.hold_next_reply();
        let mut tip_client = self.tip_client.clone();
        let mut sending = pin!(send(self.tip_client.clone(), submission.request.clone()));
        tokio::time::timeout(TIP_OVERLAP_BUDGET, async {
            tokio::select! {
                biased;
                reply = &mut sending => Err(eyre!("{} send completed before the tip probe: {reply:?}", self.name)),
                probe = async {
                    node_replied.await?;
                    assert_tip(&mut tip_client, self.height).await?;
                    Ok::<_, eyre::Report>(())
                } => probe,
            }
        })
        .await
        .map_err(|_| eyre!("{} did not serve the tip while the node reply was held", self.name))??;
        release_reply
            .send(())
            .map_err(|()| eyre!("proxy stopped holding the node reply"))?;
        assert_eq!(sending.await?.error_code, -27);
        Ok(())
    }

    async fn wave(
        &self,
        phase: &str,
        submissions: &[Submission],
        expected_code: i32,
        metrics: &BurstMetrics,
    ) -> Result<()> {
        let clients =
            futures_util::future::try_join_all(submissions.iter().map(|_| self.endpoint.connect()))
                .await?;
        metrics.start();
        let sends = join_all(clients.into_iter().zip(submissions).map(
            |(channel, submission)| async move {
                let started = Instant::now();
                let reply = send(Client::new(channel), submission.request.clone()).await;
                SendSample {
                    latency: started.elapsed(),
                    bytes: submission.request.data.len(),
                    reply,
                }
            },
        ));
        let sends_done = Notify::new();
        let (results, probes) = tokio::join!(
            async {
                let results = sends.await;
                sends_done.notify_one();
                results
            },
            self.probe_during_wave(&sends_done)
        );
        let probes = probes?;
        metrics.report(self.name, phase, &results, &probes);
        let mut retries = Vec::new();
        let mut backoff = probes.retry_after;
        for (sample, tx) in results.into_iter().zip(submissions) {
            match sample.reply {
                Ok(reply) => assert_send_reply(&reply, tx, expected_code),
                Err(status) => {
                    backoff = backoff.max(receive_backoff(&status)?);
                    retries.push(tx);
                }
            }
        }
        assert_eq!(metrics.refusals(), 0, "{phase} {}", self.name);
        assert_eq!(
            metrics.receive_refusals(),
            retries.len() + probes.receive_refusals,
            "{phase} {}",
            self.name
        );
        if !backoff.is_zero() {
            tokio::time::sleep(backoff).await;
            for tx in retries {
                let reply = send(self.tip_client.clone(), tx.request.clone()).await?;
                assert_send_reply(&reply, tx, expected_code);
            }
            assert_tip(&mut self.tip_client.clone(), self.height).await?;
        }
        Ok(())
    }

    async fn probe_during_wave(&self, sends_done: &Notify) -> Result<TipProbes> {
        let mut client = self.tip_client.clone();
        let mut probes = TipProbes::default();
        loop {
            let interval = match assert_tip(&mut client, self.height).await {
                Ok(()) => {
                    probes.successes += 1;
                    Duration::from_millis(1)
                }
                Err(status) => {
                    let backoff = receive_backoff(&status)?;
                    probes.receive_refusals += 1;
                    probes.retry_after = probes.retry_after.max(backoff);
                    backoff
                }
            };
            tokio::select! {
                biased;
                () = sends_done.notified() => return Ok(probes),
                () = tokio::time::sleep(interval) => {}
            }
        }
    }
}

impl Drop for ServingMode {
    fn drop(&mut self) {
        self.server.abort();
    }
}

struct SendSample {
    latency: Duration,
    bytes: usize,
    reply: Result<SendResponse, tonic::Status>,
}

#[derive(Default)]
struct TipProbes {
    successes: usize,
    receive_refusals: usize,
    retry_after: Duration,
}

fn assert_send_reply(reply: &SendResponse, submission: &Submission, expected_code: i32) {
    assert_eq!(reply.error_code, expected_code, "{}", reply.error_message);
    if expected_code == 0 {
        assert_eq!(reply.error_message, submission.txid);
    }
}

fn receive_backoff(status: &Status) -> Result<Duration> {
    ensure!(
        status.code() == Code::Unavailable
            && status.message()
                == "server is receiving too many requests at once; retry with backoff",
        "unexpected gRPC status: {status}"
    );
    let delay: u64 = status
        .metadata()
        .get("grpc-retry-pushback-ms")
        .ok_or_else(|| eyre!("receive refusal has no retry pushback"))?
        .to_str()?
        .parse()?;
    ensure!(
        (500..=1500).contains(&delay),
        "unexpected receive pushback: {delay}"
    );
    Ok(Duration::from_millis(delay))
}

async fn send(mut client: Client, tx: RawTransaction) -> Result<SendResponse, tonic::Status> {
    let mut request = Request::new(tx);
    request.set_timeout(RESPONSE_BUDGET);
    Ok(client.send_transaction(request).await?.into_inner())
}

async fn assert_tip(client: &mut Client, height: u32) -> Result<(), Status> {
    let mut request = Request::new(ChainSpec {});
    request.set_timeout(RESPONSE_BUDGET);
    assert_eq!(
        client.get_latest_block(request).await?.into_inner().height,
        u64::from(height)
    );
    Ok(())
}

struct RegtestRpc<'a> {
    client: reqwest::Client,
    target: &'a NodeTarget,
}

impl<'a> RegtestRpc<'a> {
    fn new(target: &'a NodeTarget) -> Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(60))
                .build()?,
            target,
        })
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value> {
        use secrecy::ExposeSecret as _;
        let mut request = self
            .client
            .post(&self.target.json_rpc_addr)
            .header("content-type", "application/json")
            .body(
                json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params })
                    .to_string(),
            );
        if let NodeAuth::Basic { username, password } = &self.target.node_auth {
            request = request.basic_auth(username, Some(password.expose_secret()));
        }
        Ok(serde_json::from_slice(
            &request.send().await?.bytes().await?,
        )?)
    }

    async fn call_for_result(&self, method: &str, params: Value) -> Result<Value> {
        let reply = self.call(method, params).await?;
        ensure!(reply["error"].is_null(), "{method}: {}", reply["error"]);
        Ok(reply["result"].clone())
    }

    async fn assert_mempool_contains(&self, submissions: &[Submission]) -> Result<()> {
        let mempool: Vec<String> =
            serde_json::from_value(self.call_for_result("getrawmempool", json!([])).await?)?;
        for tx in submissions {
            assert!(
                mempool.contains(&tx.txid),
                "{} missing from mempool",
                tx.txid
            );
        }
        Ok(())
    }

    async fn mine(&self, blocks: u32) -> Result<Option<String>> {
        if blocks == 0 {
            return Ok(None);
        }
        let hashes: Vec<String> =
            serde_json::from_value(self.call_for_result("generate", json!([blocks])).await?)?;
        Ok(hashes.last().cloned())
    }
}

struct NodeProxy {
    address: std::net::SocketAddr,
    task: JoinHandle<()>,
    next_reply: Arc<Mutex<Option<HeldReply>>>,
}

struct HeldReply {
    node_replied: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

impl NodeProxy {
    async fn start(target: &NodeTarget) -> Result<Self> {
        let url = reqwest::Url::parse(&target.json_rpc_addr)?;
        ensure!(url.scheme() == "http", "the Regtest proxy requires HTTP");
        let upstream = url.socket_addrs(|| None)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let next_reply = Arc::new(Mutex::new(None));
        let proxy_reply = Arc::clone(&next_reply);
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((inbound, _)) = accepted else { break };
                        let upstream = upstream.clone();
                        let next_reply = Arc::clone(&proxy_reply);
                        connections.spawn(async move {
                            if let Ok(outbound) = TcpStream::connect(upstream.as_slice()).await {
                                let _ = Self::forward(inbound, outbound, &next_reply).await;
                            }
                        });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Ok(Self {
            address,
            task,
            next_reply,
        })
    }

    fn hold_next_reply(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (node_replied, reply_seen) = oneshot::channel();
        let (release_reply, release) = oneshot::channel();
        assert!(
            self.next_reply
                .lock()
                .replace(HeldReply {
                    node_replied,
                    release
                })
                .is_none()
        );
        (reply_seen, release_reply)
    }

    async fn forward(
        mut client: TcpStream,
        mut node: TcpStream,
        next_reply: &Mutex<Option<HeldReply>>,
    ) -> std::io::Result<()> {
        client.set_nodelay(true)?;
        node.set_nodelay(true)?;
        let (mut client_reads, mut client_writes) = client.split();
        let (mut node_reads, mut node_writes) = node.split();
        tokio::try_join!(
            async {
                tokio::io::copy(&mut client_reads, &mut node_writes).await?;
                node_writes.shutdown().await
            },
            async {
                let mut buffer = vec![0; 8192];
                loop {
                    let read = node_reads.read(&mut buffer).await?;
                    if read == 0 {
                        return client_writes.shutdown().await;
                    }
                    let held = next_reply.lock().take();
                    if let Some(HeldReply {
                        node_replied,
                        release,
                    }) = held
                    {
                        let _ = node_replied.send(());
                        let _ = release.await;
                    }
                    client_writes.write_all(&buffer[..read]).await?;
                }
            }
        )?;
        Ok(())
    }

    async fn stop(mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
    }
}

impl Drop for NodeProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}
