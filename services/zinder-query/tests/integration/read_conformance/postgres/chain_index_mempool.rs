//! `ChainIndex` mempool reads on `PostgreSQL` storage.
//!
//! A query over `PostgreSQL` storage has no ingest control, so it reads the
//! live mempool from the tables the writer's mempool lease publishes, and
//! chain value pools from its node. These cases compose the query as the
//! runtime does and check that it answers transaction lookups, snapshots,
//! events, and value pools with the messages and refusals ingest control
//! sends.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use eyre::{ensure, eyre};
use serde_json::json;
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_stream::{StreamExt as _, wrappers::TcpListenerStream};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Status, transport::Server};
use tonic_types::StatusExt as _;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, ChainEpoch, ChainValuePool, ChainValuePools,
    ChainValuePoolsAtTip, CompactTransactionData, MempoolEntry, MempoolObservation, Network,
    RawTransactionBytes, TransactionId, UnixTimestampMillis,
    wire::{
        decode_rpc_transaction_id_hex, encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex,
    },
};
use zinder_postgres::{PostgresMempoolDelta, PostgresMempoolWriter};
use zinder_proto::{
    capabilities,
    v1::{chain, ops::ErrorReason},
    wire::TransactionAbsence,
};
use zinder_query::{
    CanonicalReader, NativeIndexGrpcAdapter, OrderedBroadcaster, PostgresLiveMempool,
    WalletEndpointMetadata, WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
};
use zinder_source::{NodeAuth, ZebraJsonRpcSource};
use zinder_store::{RawBlobRetention, chain_value_pools_at_tip_message};
use zinder_testkit::{
    CanonicalBaseline, JsonRpcTestServer, NativeIndexClients, RpcReply, method,
    sample_regtest_upgrade_activations,
};

use super::super::{
    ReaderHarness,
    canonical::{MINED_HEIGHT, TIP, block_id, chain_with_mined_transaction},
};
use super::PostgresReaderHarness;

const OBSERVED_AT: UnixTimestampMillis = UnixTimestampMillis::new(1_700_000_001_000);
/// How long a reader waits for the writer to certify a new visible tip
/// before it reports the mempool unavailable.
const TIP_TRANSITION_GRACE: Duration = Duration::from_secs(30);

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_postgres_chain_index_serves_the_writer_mempool() -> eyre::Result<()> {
    let mut store = MempoolStore::publish()?;
    let mut mempool = store.harness.mempool_writer()?;
    mempool
        .replace_snapshot(
            &[store.entry(1)?, store.entry(2)?],
            &[],
            OBSERVED_AT,
            store.tip,
        )
        .await?;
    let mut endpoint = MempoolEndpoint::serve(&mut store.harness).await?;

    assert_mempool_capabilities(&endpoint.capabilities().await?)?;

    let snapshot = endpoint
        .clients
        .chain
        .mempool_snapshot(chain::MempoolSnapshotRequest {
            max_entries: 0,
            from_cursor: Vec::new(),
        })
        .await?
        .into_inner();
    assert_eq!(
        snapshot_transactions(&snapshot)?,
        [transaction(1), transaction(2)]
    );
    let served_coverage = endpoint.served_coverage().await?;
    let chain_view = snapshot
        .chain_view
        .clone()
        .ok_or_else(|| eyre!("a snapshot names its chain view"))?;
    assert_eq!(chain_view.coverage.as_ref(), Some(&served_coverage));
    let chain_epoch = chain_view
        .chain_epoch
        .ok_or_else(|| eyre!("a snapshot names its chain epoch"))?;
    assert_eq!(chain_epoch.chain_epoch_id, store.epoch.id.value());
    let source_tip = snapshot
        .source_tip
        .ok_or_else(|| eyre!("a snapshot names its source tip"))?;
    assert_eq!(source_tip.height, store.tip.height.value());
    assert!(snapshot.next_cursor.is_empty(), "two entries fit one page");

    let pending = endpoint.transaction(transaction(1)).await?.into_inner();
    assert_eq!(
        pending
            .chain_view
            .as_ref()
            .and_then(|chain_view| chain_view.coverage.as_ref()),
        Some(&served_coverage)
    );
    let Some(chain::transaction_location::Location::InMempool(entry)) =
        pending.location.and_then(|location| location.location)
    else {
        return Err(eyre!("a pending transaction must read as in the mempool"));
    };
    assert_eq!(
        decode_rpc_transaction_id_hex(&entry.transaction_id)?,
        transaction(1)
    );

    let absent = endpoint
        .transaction(transaction(9))
        .await
        .err()
        .ok_or_else(|| eyre!("an unknown transaction must not be found"))?;
    let absence = TransactionAbsence::from_status(&absent)?
        .ok_or_else(|| eyre!("an unknown transaction must carry a typed absence: {absent:?}"))?;
    assert_eq!(absence.chain_epoch_id, store.epoch.id);
    assert!(absence.covers_mempool);
    endpoint.shut_down().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn mempool_events_replay_the_retained_log_and_follow_the_writer() -> eyre::Result<()> {
    let mut store = MempoolStore::publish()?;
    let mut mempool = store.harness.mempool_writer()?;
    mempool
        .replace_snapshot(
            &[store.entry(1)?, store.entry(2)?],
            &[],
            OBSERVED_AT,
            store.tip,
        )
        .await?;
    let mut endpoint = MempoolEndpoint::serve(&mut store.harness).await?;

    let mut replay = endpoint
        .events(chain::event_stream_start::Position::EarliestRetained(
            chain::EarliestRetained {},
        ))
        .await?;
    let first = next_added(&mut replay).await?;
    assert_eq!(first.1, transaction(1));
    assert_eq!(next_added(&mut replay).await?.1, transaction(2));
    let mut live = endpoint.live_tail().await?;
    let mut resumed = endpoint
        .events(chain::event_stream_start::Position::AfterCursor(first.0))
        .await?;

    add(&mut mempool, store.entry(3)?).await?;

    assert_eq!(next_added(&mut live).await?.1, transaction(3));
    assert_eq!(next_added(&mut replay).await?.1, transaction(3));
    assert_eq!(next_added(&mut resumed).await?.1, transaction(2));
    assert_eq!(next_added(&mut resumed).await?.1, transaction(3));
    drop((replay, live, resumed));
    endpoint.shut_down().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn mempool_reads_refuse_without_a_live_mempool_writer() -> eyre::Result<()> {
    let mut store = MempoolStore::publish()?;
    let mut endpoint = MempoolEndpoint::serve(&mut store.harness).await?;

    let snapshot = endpoint
        .clients
        .chain
        .mempool_snapshot(chain::MempoolSnapshotRequest::default())
        .await
        .err()
        .ok_or_else(|| eyre!("a snapshot without a mempool writer must refuse"))?;
    assert_reason(&snapshot, ErrorReason::NodeUnavailable);
    let events = endpoint
        .live_tail()
        .await
        .err()
        .ok_or_else(|| eyre!("an event stream without a mempool writer must refuse"))?;
    assert_reason(&events, ErrorReason::NodeUnavailable);
    let lookup = endpoint
        .transaction(transaction(9))
        .await
        .err()
        .ok_or_else(|| eyre!("an unknown transaction without a mempool must refuse"))?;
    assert_ne!(
        lookup.code(),
        Code::NotFound,
        "an absence needs the mempool"
    );
    assert_reason(&lookup, ErrorReason::NodeUnavailable);
    endpoint.shut_down().await
}

/// A live writer that stops certifying the visible tip leaves its readers
/// waiting for the replacement mempool through the tip-transition grace, then
/// unavailable until it certifies a snapshot again.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn mempool_reads_follow_the_writer_through_a_lost_tip_certification() -> eyre::Result<()> {
    let mut store = MempoolStore::publish()?;
    let mut mempool = store.harness.mempool_writer()?;
    mempool
        .replace_snapshot(
            &[store.entry(1)?, store.entry(2)?],
            &[],
            OBSERVED_AT,
            store.tip,
        )
        .await?;
    let mut endpoint = MempoolEndpoint::serve(&mut store.harness).await?;
    let mut live = endpoint.live_tail().await?;

    mempool.withdraw_snapshot_certification().await?;
    // Past the five seconds a unary read waits for certification, so the
    // refusal arrives at once.
    store
        .harness
        .backdate_tip_certification_loss(Duration::from_secs(10))?;
    endpoint
        .assert_reads_refuse(ErrorReason::ChainEpochPinUnavailable)
        .await?;
    ensure!(
        tokio::time::timeout(Duration::from_secs(1), live.next())
            .await
            .is_err(),
        "an event stream must wait for the replacement mempool within the grace"
    );

    // A live heartbeat leaves the missed grace as the only reason to refuse.
    mempool.refresh_heartbeat().await?;
    store
        .harness
        .backdate_tip_certification_loss(TIP_TRANSITION_GRACE)?;
    endpoint
        .assert_reads_refuse(ErrorReason::NodeUnavailable)
        .await?;
    let ended = tokio::time::timeout(Duration::from_secs(10), live.next())
        .await
        .map_err(|_| eyre!("an event stream must end once the grace has passed"))?
        .ok_or_else(|| eyre!("an event stream must name why it ended"))?
        .err()
        .ok_or_else(|| eyre!("an event stream must end with a refusal"))?;
    assert_reason(&ended, ErrorReason::NodeUnavailable);
    ensure!(
        live.next().await.is_none(),
        "an event stream must close after its refusal"
    );
    let reopened = endpoint
        .live_tail()
        .await
        .err()
        .ok_or_else(|| eyre!("an event stream must not open once the grace has passed"))?;
    assert_reason(&reopened, ErrorReason::NodeUnavailable);
    store
        .harness
        .backdate_tip_certification_loss(3 * TIP_TRANSITION_GRACE)?;
    endpoint
        .assert_reads_refuse(ErrorReason::NodeUnavailable)
        .await?;

    mempool
        .replace_snapshot(
            &[store.entry(1)?, store.entry(2)?, store.entry(3)?],
            &[],
            OBSERVED_AT,
            store.tip,
        )
        .await?;
    let snapshot = endpoint.recertified_snapshot().await?;
    assert_eq!(
        snapshot_transactions(&snapshot)?,
        [transaction(1), transaction(2), transaction(3)]
    );
    let mut resumed = endpoint.live_tail().await?;
    add(&mut mempool, store.entry(4)?).await?;
    assert_eq!(next_added(&mut resumed).await?.1, transaction(4));
    drop((live, resumed));
    endpoint.shut_down().await
}

/// A corrupt event ends every stream that reads it from the shared poller
/// with the same refusal, whether the poller hands the failure to one stream
/// or to several.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_corrupt_mempool_event_ends_shared_and_lone_streams_alike() -> eyre::Result<()> {
    let mut store = MempoolStore::publish()?;
    let mut mempool = store.harness.mempool_writer()?;
    mempool
        .replace_snapshot(&[store.entry(1)?], &[], OBSERVED_AT, store.tip)
        .await?;
    let mut endpoint = MempoolEndpoint::serve(&mut store.harness).await?;

    // A tail waiting at the head reads the next event in the poller's next
    // read, so the first corrupt event fails one tail and the second fails
    // two tails at once.
    let mut lone = endpoint.live_tail().await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    append_corrupt_event(&store.harness)?;
    let mut refusals = vec![stream_refusal(&mut lone).await?];
    let mut shared = [endpoint.live_tail().await?, endpoint.live_tail().await?];
    tokio::time::sleep(Duration::from_millis(500)).await;
    append_corrupt_event(&store.harness)?;
    for tail in &mut shared {
        refusals.push(stream_refusal(tail).await?);
    }
    for refusal in &refusals {
        assert_eq!(refusal.code(), Code::DataLoss, "{refusal:?}");
        assert_reason(refusal, ErrorReason::ArtifactCorrupt);
    }
    drop((lone, shared));
    endpoint.shut_down().await
}

/// `Transaction` answers a mined transaction from the canonical tables before
/// it consults the writer's mempool.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_postgres_chain_index_finds_a_mined_transaction() -> eyre::Result<()> {
    let mut store = MempoolStore::publish()?;
    let mut mempool = store.harness.mempool_writer()?;
    mempool
        .replace_snapshot(&[store.entry(1)?], &[], OBSERVED_AT, store.tip)
        .await?;
    let mut endpoint = MempoolEndpoint::serve(&mut store.harness).await?;

    let mined = endpoint.transaction(store.mined).await?.into_inner();
    assert_eq!(
        mined
            .chain_view
            .as_ref()
            .and_then(|chain_view| chain_view.coverage.as_ref()),
        Some(&endpoint.served_coverage().await?)
    );
    let Some(chain::transaction_location::Location::Mined(mined)) =
        mined.location.and_then(|location| location.location)
    else {
        return Err(eyre!("a mined transaction must read as mined"));
    };
    let mined_at = mined
        .location
        .ok_or_else(|| eyre!("a mined transaction names its block"))?;
    assert_eq!(
        decode_rpc_transaction_id_hex(&mined_at.transaction_id)?,
        store.mined
    );
    assert_eq!(mined_at.block_height, MINED_HEIGHT);
    endpoint.shut_down().await
}

/// A `PostgreSQL` writer publishes no chain value pools, so the query reads
/// them from its node and binds them to the epoch it serves.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_postgres_chain_index_reads_value_pools_from_its_node() -> eyre::Result<()> {
    let mut store = MempoolStore::publish()?;
    let node_tip = BlockId::new(BlockHeight::new(TIP + 1), BlockHash::from_bytes([0x7e; 32]));
    let pools = vec![
        ChainValuePool::new("transparent", true, Some(1_250_000)),
        ChainValuePool::new("lockbox", false, None),
    ];
    let node = value_pools_node(store.tip, node_tip, &pools)?;
    let mut endpoint = MempoolEndpoint::serve_with_node(&mut store.harness, Some(&node)).await?;

    let advertised = endpoint.capabilities().await?;
    ensure!(
        advertised
            .iter()
            .any(|capability| capability == capabilities::CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1),
        "a PostgreSQL ChainIndex with a node must advertise value pools, got {advertised:?}"
    );
    let value_pools = endpoint
        .clients
        .chain
        .chain_value_pools_at_tip(chain::ChainValuePoolsAtTipRequest {})
        .await?
        .into_inner();
    let mut expected = chain_value_pools_at_tip_message(ChainValuePoolsAtTip::from_source(
        store.epoch,
        ChainValuePools::new(node_tip, pools),
    ));
    if let Some(chain_view) = expected.chain_view.as_mut() {
        chain_view.coverage = Some(endpoint.served_coverage().await?);
    }
    expected.chain_view = expected
        .chain_view
        .map(crate::common::with_unattested_freshness);
    assert_eq!(value_pools, expected);
    endpoint.shut_down().await
}

/// Checks that a `PostgreSQL` `ChainIndex` without a node advertises the
/// mempool reads and no read that needs transaction bodies or ingest control.
fn assert_mempool_capabilities(advertised: &[String]) -> eyre::Result<()> {
    for served in [
        capabilities::CHAIN_READ_TRANSACTION_BY_ID_V3,
        capabilities::CHAIN_READ_TRANSACTION_STATUS_V1,
        capabilities::CHAIN_SNAPSHOT_MEMPOOL_V4,
        capabilities::CHAIN_EVENTS_MEMPOOL_V3,
    ] {
        ensure!(
            advertised.iter().any(|capability| capability == served),
            "a PostgreSQL ChainIndex must advertise {served}, got {advertised:?}"
        );
    }
    ensure!(
        advertised
            .iter()
            .all(|capability| capability.starts_with("chain.")
                && capability != capabilities::CHAIN_READ_TRANSACTION_BYTES_V1
                && capability != capabilities::CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1),
        "a PostgreSQL ChainIndex without transaction bodies or ingest control advertised {advertised:?}"
    );
    Ok(())
}

/// A published `PostgreSQL` store with one mined transaction, and the epoch
/// its mempool entries observe.
struct MempoolStore {
    harness: PostgresReaderHarness,
    tip: BlockId,
    epoch: ChainEpoch,
    mined: TransactionId,
}

impl MempoolStore {
    fn publish() -> eyre::Result<Self> {
        let (chain, mined) = chain_with_mined_transaction(RawBlobRetention::None)?;
        let mut harness = PostgresReaderHarness::publish(
            &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(2)),
            &sample_regtest_upgrade_activations(),
        )?;
        let epoch = harness.canonical_reader()?.chain_epoch();
        Ok(Self {
            harness,
            tip: block_id(&chain, TIP)?,
            epoch,
            mined,
        })
    }

    fn entry(&self, seed: u8) -> eyre::Result<MempoolEntry> {
        Ok(MempoolEntry::new(
            transaction(seed),
            None,
            RawTransactionBytes::new(vec![seed; 64]),
            CompactTransactionData {
                fee_zat: Some(1_000),
                sapling_spends: Vec::new(),
                sapling_outputs: Vec::new(),
                orchard_actions: Vec::new(),
                ironwood_actions: Vec::new(),
                transparent_inputs: Vec::new(),
                transparent_outputs: Vec::new(),
                ..CompactTransactionData::default()
            },
            MempoolObservation {
                first_seen_unix_millis: OBSERVED_AT,
                first_seen_chain_epoch: self.epoch,
            },
        )?)
    }
}

/// `ChainIndex` served by the query a `PostgreSQL` reader composes.
pub(super) struct MempoolEndpoint {
    pub(super) clients: NativeIndexClients,
    shutdown: CancellationToken,
    server: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl MempoolEndpoint {
    pub(super) async fn serve(harness: &mut PostgresReaderHarness) -> eyre::Result<Self> {
        Self::serve_with_node(harness, None).await
    }

    async fn serve_with_node(
        harness: &mut PostgresReaderHarness,
        node: Option<&JsonRpcTestServer>,
    ) -> eyre::Result<Self> {
        let reader: Arc<dyn CanonicalReader> = Arc::new(harness.canonical_reader()?);
        let slot =
            WalletServingPairSlot::new(Arc::new(WalletServingReadPair::canonical_only(reader)?));
        let nodes = match node {
            Some(node) => {
                let nodes = OrderedBroadcaster::new(
                    ZebraJsonRpcSource::new(
                        Network::ZcashRegtest,
                        node.url(),
                        NodeAuth::None,
                        Duration::from_secs(2),
                    )?,
                    [],
                );
                nodes.verify(&slot).await?;
                Some(nodes)
            }
            None => None,
        };
        let shutdown = CancellationToken::new();
        let (mempool, _poller) =
            PostgresLiveMempool::spawn(harness.mempool_reader()?, shutdown.clone());
        let query =
            WalletServingQuery::postgres_chain_index(slot, mempool).with_node_broadcast(nodes);
        let servers =
            NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default()).into_servers();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address: SocketAddr = listener.local_addr()?;
        let server = tokio::spawn(
            Server::builder()
                .add_service(servers.chain)
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(listener),
                    shutdown.clone().cancelled_owned(),
                ),
        );
        let clients = NativeIndexClients::connect(format!("http://{address}")).await?;
        Ok(Self {
            clients,
            shutdown,
            server,
        })
    }

    async fn capabilities(&mut self) -> eyre::Result<Vec<String>> {
        Ok(self
            .clients
            .chain
            .server_info(chain::ServerInfoRequest {})
            .await?
            .into_inner()
            .info
            .and_then(|server_info| server_info.common)
            .ok_or_else(|| eyre!("ServerInfo omitted its common information"))?
            .capabilities)
    }

    /// The coverage the reader states for the epoch it serves.
    async fn served_coverage(&mut self) -> eyre::Result<chain::ChainCoverage> {
        self.clients
            .chain
            .visible_tip_block(chain::VisibleTipBlockRequest::default())
            .await?
            .into_inner()
            .chain_view
            .and_then(|chain_view| chain_view.coverage)
            .ok_or_else(|| eyre!("VisibleTipBlock stated no coverage"))
    }

    async fn transaction(
        &mut self,
        transaction_id: TransactionId,
    ) -> Result<tonic::Response<chain::TransactionStatusResponse>, Status> {
        self.clients
            .chain
            .transaction(chain::TransactionRequest {
                transaction_id: encode_rpc_transaction_id_hex(transaction_id),
                ..chain::TransactionRequest::default()
            })
            .await
    }

    /// Asserts that a snapshot and a transaction lookup both refuse with
    /// `reason`.
    async fn assert_reads_refuse(&mut self, reason: ErrorReason) -> eyre::Result<()> {
        let snapshot = self
            .clients
            .chain
            .mempool_snapshot(chain::MempoolSnapshotRequest::default())
            .await
            .err()
            .ok_or_else(|| eyre!("a snapshot of an uncertified mempool must refuse"))?;
        assert_reason(&snapshot, reason);
        let lookup = self
            .transaction(transaction(1))
            .await
            .err()
            .ok_or_else(|| eyre!("a lookup in an uncertified mempool must refuse"))?;
        assert_reason(&lookup, reason);
        Ok(())
    }

    /// Reads a snapshot once the reader observes that the writer certified
    /// the visible tip again, which it does at its next certification probe.
    async fn recertified_snapshot(&mut self) -> eyre::Result<chain::MempoolSnapshotResponse> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            match self
                .clients
                .chain
                .mempool_snapshot(chain::MempoolSnapshotRequest::default())
                .await
            {
                Ok(snapshot) => return Ok(snapshot.into_inner()),
                Err(status) if tokio::time::Instant::now() < deadline => {
                    assert_reason(&status, ErrorReason::ChainEpochPinUnavailable);
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                Err(status) => return Err(status.into()),
            }
        }
    }

    async fn live_tail(&mut self) -> Result<tonic::Streaming<chain::MempoolEventEnvelope>, Status> {
        self.events(chain::event_stream_start::Position::LiveTail(
            chain::LiveTail {},
        ))
        .await
    }

    async fn events(
        &mut self,
        position: chain::event_stream_start::Position,
    ) -> Result<tonic::Streaming<chain::MempoolEventEnvelope>, Status> {
        self.clients
            .chain
            .mempool_events(chain::MempoolEventsRequest {
                start: Some(chain::EventStreamStart {
                    position: Some(position),
                }),
            })
            .await
            .map(tonic::Response::into_inner)
    }

    /// Stops the listener, so it releases its readers before the harness
    /// that opened them drops.
    pub(super) async fn shut_down(self) -> eyre::Result<()> {
        self.shutdown.cancel();
        drop(self.clients);
        self.server.await??;
        Ok(())
    }
}

/// A node that passes first-contact verification at `served_tip` and reports
/// `pools` at `node_tip`.
fn value_pools_node(
    served_tip: BlockId,
    node_tip: BlockId,
    pools: &[ChainValuePool],
) -> eyre::Result<JsonRpcTestServer> {
    let value_pools: Vec<serde_json::Value> = pools
        .iter()
        .map(|pool| {
            json!({
                "id": pool.id,
                "monitored": pool.monitored,
                "chainValueZat": pool.chain_value_zat,
            })
        })
        .collect();
    let blockchain_info = RpcReply::blockchain_info(
        json!({
            "blocks": node_tip.height.value(),
            "bestblockhash": encode_rpc_block_hash_hex(node_tip.hash),
            "valuePools": value_pools,
        }),
        &sample_regtest_upgrade_activations(),
    )?;
    JsonRpcTestServer::start([
        method("rpc.discover").reply_with(|_| {
            RpcReply::result(json!({
                "openrpc": "1.3.2",
                "methods": [{"name": "rpc.discover"}, {"name": "sendrawtransaction"}],
            }))
        }),
        method("getblockchaininfo").reply_with(move |_| blockchain_info.clone()),
        method("getblockhash").reply_with(move |_| {
            RpcReply::result(json!(encode_rpc_block_hash_hex(served_tip.hash)))
        }),
    ])
}

async fn add(mempool: &mut PostgresMempoolWriter, entry: MempoolEntry) -> eyre::Result<()> {
    mempool
        .apply_delta(
            &PostgresMempoolDelta {
                added: vec![(entry, OBSERVED_AT)],
                invalidated: Vec::new(),
                mined: Vec::new(),
            },
            100,
        )
        .await?;
    Ok(())
}

/// Returns the cursor and transaction of the next event, which must add a
/// transaction.
async fn next_added(
    events: &mut tonic::Streaming<chain::MempoolEventEnvelope>,
) -> eyre::Result<(Vec<u8>, TransactionId)> {
    let envelope = tokio::time::timeout(std::time::Duration::from_secs(10), events.next())
        .await
        .map_err(|_| eyre!("no mempool event arrived"))?
        .ok_or_else(|| eyre!("the mempool event stream ended"))??;
    let Some(chain::mempool_event_envelope::Event::Added(added)) = envelope.event else {
        return Err(eyre!("expected an added transaction, got {envelope:?}"));
    };
    let entry = added
        .entry
        .ok_or_else(|| eyre!("an added event carries its entry"))?;
    Ok((
        envelope.cursor,
        decode_rpc_transaction_id_hex(&entry.transaction_id)?,
    ))
}

/// Appends an event whose stored envelope does not decode.
fn append_corrupt_event(harness: &PostgresReaderHarness) -> eyre::Result<()> {
    let appended = harness.execute(
        "WITH corrupt AS ( \
             INSERT INTO {schema}.mempool_event (event_sequence, envelope_bytes) \
             SELECT latest_sequence + 1, decode('00', 'hex') \
             FROM {schema}.mempool_writer_state WHERE id = 1 \
             RETURNING event_sequence) \
         UPDATE {schema}.mempool_writer_state \
         SET latest_sequence = (SELECT event_sequence FROM corrupt) WHERE id = 1",
    )?;
    ensure!(appended == 1, "the corrupt event must extend the log");
    Ok(())
}

/// Returns the refusal that ends `events`.
async fn stream_refusal(
    events: &mut tonic::Streaming<chain::MempoolEventEnvelope>,
) -> eyre::Result<Status> {
    tokio::time::timeout(Duration::from_secs(10), events.next())
        .await
        .map_err(|_| eyre!("a stream must end at a corrupt event"))?
        .ok_or_else(|| eyre!("a stream must name why it ended"))?
        .err()
        .ok_or_else(|| eyre!("a corrupt event must end the stream with a refusal"))
}

fn snapshot_transactions(
    snapshot: &chain::MempoolSnapshotResponse,
) -> eyre::Result<Vec<TransactionId>> {
    snapshot
        .entries
        .iter()
        .map(|entry| Ok(decode_rpc_transaction_id_hex(&entry.transaction_id)?))
        .collect()
}

pub(super) fn assert_reason(status: &Status, reason: ErrorReason) {
    assert_eq!(
        status
            .get_error_details()
            .error_info()
            .map(|detail| detail.reason.as_str()),
        Some(reason.as_str_name()),
        "{status:?}"
    );
}

fn transaction(seed: u8) -> TransactionId {
    TransactionId::from_bytes([seed; 32])
}
