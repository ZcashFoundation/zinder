//! Light-wallet reads at the canonical and forwarding boundaries.

mod lost_broadcast_reply;

use std::{future::Future, sync::Arc, time::Duration};

use eyre::{Result, eyre};
use prost::Message as _;
use serde_json::json;
use tokio_stream::StreamExt as _;
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, Status};
use tonic_types::StatusExt as _;
use zinder_core::{
    BlockHeight, CompactTransactionData, MempoolEntry, MempoolObservation, Network,
    RawTransactionBytes, ShieldedProtocol, TransactionId,
    wire::{
        encode_internal_transaction_id, encode_rpc_block_hash_bytes, encode_rpc_block_hash_hex,
        encode_rpc_transaction_id_hex,
    },
};
use zinder_lightwalletd::{
    DEFAULT_TIP_WAIT_MAX_BLOCKS, DEFAULT_TIP_WAIT_MAX_WAITERS, LightwalletdGrpcAdapter, TipWait,
};
use zinder_proto::compat::lightwalletd::{
    self, compact_tx_streamer_server::CompactTxStreamer as _,
};
use zinder_proto::wire::TransactionAbsence;
use zinder_query::{
    CanonicalReader as _, OrderedBroadcaster, RocksDbCanonicalReader, RocksDbWalletReader,
    WalletServingPairSlot, WalletServingQuery, WalletServingReadPair, WalletServingReadiness,
};
use zinder_runtime::{Readiness, ReadinessCause, ReadinessInput, ReadinessState};
use zinder_source::{NodeAuth, ZebraJsonRpcSource, decode::decode_transaction};
use zinder_store::RawBlobRetention;
use zinder_testkit::{
    ChainFixture, FixtureTransactionRows, IngestControlFixture, JsonRpcTestServer, P2pkhSpendArgs,
    RpcReply, TransparentTestKey, WalletServingStoreFixture, commitment_tree_checkpoints,
    local_network_from_activations, method, sample_regtest_upgrade_activations,
    with_note_commitments,
};

use super::Fixture;
use crate::common::admitted_mempool_surface;

#[tokio::test]
async fn light_wallet_uses_the_encoded_range_body() -> Result<()> {
    let fixture = Fixture::new([])?;
    let hook = fixture
        .adapter
        .encoded_block_range()
        .ok_or_else(|| eyre!("light-wallet must provide the generated server's encoded range"))?;
    let id = lightwalletd::BlockId {
        height: 1,
        hash: Vec::new(),
    };
    let request = lightwalletd::BlockRange {
        start: Some(id.clone()),
        end: Some(id),
        pool_types: Vec::new(),
    };
    let mut encoded = hook
        .get_encoded_block_range(Request::new(request.clone()))
        .await?
        .into_inner();
    let mut decoded = fixture
        .adapter
        .get_block_range(Request::new(request))
        .await?
        .into_inner();
    let message = encoded
        .next()
        .await
        .ok_or_else(|| eyre!("missing encoded block"))??;
    let block = decoded
        .next()
        .await
        .ok_or_else(|| eyre!("missing typed block"))??;
    assert_eq!(
        lightwalletd::CompactBlock::decode(message.payload())?,
        block
    );
    assert!(encoded.next().await.is_none());
    assert!(decoded.next().await.is_none());
    Ok(())
}

fn transaction(id: TransactionId) -> Request<lightwalletd::TxFilter> {
    Request::new(lightwalletd::TxFilter {
        hash: encode_internal_transaction_id(id).to_vec(),
        ..Default::default()
    })
}

fn send() -> Request<lightwalletd::RawTransaction> {
    Request::new(lightwalletd::RawTransaction {
        data: vec![0x11],
        height: 0,
    })
}

fn node_unavailable(status: &Status) {
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(
        status
            .get_error_details()
            .error_info()
            .map(|detail| detail.reason.as_str()),
        Some("NODE_UNAVAILABLE")
    );
}

/// A fixture whose served block 1 mines `id` without retaining its bytes.
fn mined_without_retention<Replies: IntoIterator<Item = zinder_testkit::JsonRpcStub>>(
    id: TransactionId,
    timeout: Duration,
    replies: impl FnOnce(zinder_core::BlockId) -> Replies,
) -> Result<(Fixture, zinder_core::BlockId)> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let block = chain
        .blocks()
        .first()
        .ok_or_else(|| eyre!("missing block"))?;
    let served = zinder_core::BlockId::new(block.height, block.hash);
    let rows = FixtureTransactionRows::coinbase(id, block.height, block.hash, vec![0x55]);
    let fixture = Fixture::from_chain(
        &chain.with_transaction_rows(rows),
        &super::one_upgrade_per_height()?,
        replies(served),
        timeout,
    )?;
    Ok((fixture, served))
}

fn mined_reply(id: TransactionId, block: zinder_core::BlockId, hex: &str) -> RpcReply {
    RpcReply::result(json!({
        "hex": hex,
        "txid": zinder_core::wire::encode_rpc_transaction_id_hex(id),
        "height": block.height.value(),
        "blockhash": encode_rpc_block_hash_hex(block.hash),
    }))
}

/// The node calls a [`gated_transactions`] node has entered, and the gate
/// that holds their answers.
struct NodeGate {
    entered: Arc<std::sync::atomic::AtomicUsize>,
    gate: Arc<(parking_lot::Mutex<bool>, parking_lot::Condvar)>,
}

impl NodeGate {
    fn entered(&self) -> usize {
        self.entered.load(std::sync::atomic::Ordering::Acquire)
    }

    async fn wait_for_entered(&self, calls: usize) -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.entered() < calls {
                tokio::task::yield_now().await;
            }
        })
        .await
        .map_err(|_| eyre!("the node received {} of {calls} calls", self.entered()))
    }

    fn open(&self) {
        let (released, ready) = &*self.gate;
        *released.lock() = true;
        ready.notify_all();
    }
}

/// Serves block 1 mining one transaction per byte in `bytes`, without bodies.
///
/// Each transaction has that byte as its ID and its one-byte body, and the
/// node reports each in block 1 once its gate opens.
fn gated_transactions(
    bytes: std::ops::RangeInclusive<u8>,
    reads: zinder_query::ForwardedReadLimit,
) -> Result<(Fixture, NodeGate)> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let block = chain
        .blocks()
        .first()
        .ok_or_else(|| eyre!("missing block"))?;
    let served = zinder_core::BlockId::new(block.height, block.hash);
    let chain = bytes.fold(chain, |chain, byte| {
        chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            TransactionId::from_bytes([byte; 32]),
            served.height,
            served.hash,
            u32::from(byte),
            vec![byte],
        ))
    });
    let gate = NodeGate {
        entered: Arc::default(),
        gate: Arc::new((parking_lot::Mutex::new(false), parking_lot::Condvar::new())),
    };
    let (node_gate, entered) = (Arc::clone(&gate.gate), Arc::clone(&gate.entered));
    let fixture = Fixture::with_reads(
        &chain,
        &super::one_upgrade_per_height()?,
        [method("getrawtransaction").reply_with(move |params| {
            entered.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            let (released, opened) = &*node_gate;
            let mut released = released.lock();
            opened.wait_while_for(
                &mut released,
                |released| !*released,
                Duration::from_secs(20),
            );
            let txid = params[0].as_str().unwrap_or_default();
            RpcReply::result(json!({
                "hex": txid.get(..2).unwrap_or_default(),
                "txid": txid,
                "height": served.height.value(),
                "blockhash": encode_rpc_block_hash_hex(served.hash),
            }))
        })],
        Duration::from_secs(30),
        reads,
    )?;
    Ok((fixture, gate))
}

#[tokio::test]
async fn forwarded_transactions_queue_coalesce_and_refuse_only_past_their_waiting_places()
-> Result<()> {
    // Four node-call slots give transaction lookups a cap of two and, at one
    // waiter per slot, two waiting places.
    let reads = zinder_query::ForwardedReadLimit::new(zinder_query::ForwardedReadConfig::resolve(
        Some(4),
        Some(10_000),
        Some(1),
        None,
    )?);
    let (fixture, gate) = gated_transactions(0x51..=0x55, reads)?;
    let mut lookups = tokio::task::JoinSet::new();
    let mut lookup = |byte: u8| {
        let adapter = fixture.adapter.clone();
        lookups.spawn(async move {
            adapter
                .get_transaction(transaction(TransactionId::from_bytes([byte; 32])))
                .await
                .map(|reply| (byte, reply.into_inner().data))
        });
    };
    for byte in [0x51, 0x52] {
        lookup(byte);
    }
    gate.wait_for_entered(2).await?;
    // Two more wait for a slot, and a repeat of a running lookup joins it.
    for byte in [0x53, 0x54, 0x51] {
        lookup(byte);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        gate.entered(),
        2,
        "a lookup beyond the share reached the node"
    );

    let refused = fixture
        .adapter
        .get_transaction(transaction(TransactionId::from_bytes([0x55; 32])))
        .await
        .err()
        .ok_or_else(|| eyre!("a lookup past every waiting place was admitted"))?;
    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    assert!(refused.message().contains("retry with backoff"));

    gate.open();
    let mut served = Vec::new();
    while let Some(reply) = lookups.join_next().await {
        let (byte, data) = reply??;
        assert_eq!(data, [byte]);
        served.push(byte);
    }
    served.sort_unstable();
    assert_eq!(served, [0x51, 0x51, 0x52, 0x53, 0x54]);
    assert_eq!(
        gate.entered(),
        4,
        "the repeated lookup made its own node call"
    );
    let cached = fixture
        .adapter
        .get_transaction(transaction(TransactionId::from_bytes([0x52; 32])))
        .await?;
    assert_eq!(cached.into_inner().data, [0x52]);
    assert_eq!(gate.entered(), 4, "a cached lookup reached the node");
    Ok(())
}

#[tokio::test]
async fn saturated_forwarded_unary_reads_refuse_before_ten_seconds() -> Result<()> {
    use zinder_query::{ForwardedReadConfig, ForwardedReadKind, ForwardedReadLimit};

    let reads = ForwardedReadLimit::new(ForwardedReadConfig::resolve(
        Some(3),
        Some(ohttp_gateway_forwarded_read_wait_ms()?),
        None,
        None,
    )?);
    let (fixture, _gate) = gated_transactions(0x51..=0x51, reads.clone())?;
    let occupied = Arc::new(tokio::sync::Barrier::new(4));
    let mut holders = tokio::task::JoinSet::new();
    for kind in [
        ForwardedReadKind::Transaction,
        ForwardedReadKind::Utxo,
        ForwardedReadKind::History,
    ] {
        let reads = reads.clone();
        let occupied = Arc::clone(&occupied);
        holders.spawn(async move {
            reads
                .node_call(kind, reads.deadline(), async move {
                    occupied.wait().await;
                    std::future::pending::<Result<(), zinder_source::SourceError>>().await
                })
                .await
        });
    }
    tokio::time::timeout(Duration::from_secs(2), occupied.wait()).await?;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(
        zinder_runtime::public_grpc_server(zinder_runtime::ClientAddressSource::Connection)
            .add_service(fixture.adapter.into_server())
            .serve_with_incoming(listener),
    );
    let mut client =
        lightwalletd::compact_tx_streamer_client::CompactTxStreamerClient::connect(endpoint)
            .await?;
    let (mut balance_client, mut utxo_client) = (client.clone(), client.clone());
    let mut tx = transaction(TransactionId::from_bytes([0x51; 32]));
    let mut balance = super::balance_request();
    let mut utxos = super::bounded_utxos(1);
    let deadline = Duration::from_secs(10);
    tx.set_timeout(deadline);
    balance.set_timeout(deadline);
    utxos.set_timeout(deadline);
    let started = tokio::time::Instant::now();
    let (tx, balance, utxos) = tokio::join!(
        client.get_transaction(tx),
        balance_client.get_taddress_balance(balance),
        utxo_client.get_address_utxos(utxos),
    );
    let elapsed = started.elapsed();
    server.abort();
    for status in [tx.err(), balance.err(), utxos.err()] {
        let status = status.ok_or_else(|| eyre!("a saturated forwarded read succeeded"))?;
        super::refused_for_admission(&status);
        assert!(status.metadata().get("grpc-retry-pushback-ms").is_some());
    }
    assert!(elapsed < deadline, "forwarded reads took {elapsed:?}");
    Ok(())
}

#[tokio::test]
async fn ninety_six_concurrent_forwarded_transactions_all_complete_within_the_wait() -> Result<()> {
    let (fixture, gate) =
        gated_transactions(0x01..=0x60, zinder_query::ForwardedReadLimit::default())?;
    gate.open();
    let lookups = (0x01..=0x60_u8).map(|byte| {
        let adapter = fixture.adapter.clone();
        async move {
            adapter
                .get_transaction(transaction(TransactionId::from_bytes([byte; 32])))
                .await
                .map(|reply| (byte, reply.into_inner().data))
        }
    });
    let replies = tokio::time::timeout(
        Duration::from_secs(30),
        futures_util::future::try_join_all(lookups),
    )
    .await??;
    for (byte, data) in replies {
        assert_eq!(data, [byte]);
    }
    assert_eq!(gate.entered(), 96);
    Ok(())
}

#[tokio::test]
async fn a_forwarded_transaction_that_waits_past_the_wait_is_unavailable() -> Result<()> {
    let reads = zinder_query::ForwardedReadLimit::new(zinder_query::ForwardedReadConfig::resolve(
        Some(4),
        Some(200),
        Some(1),
        None,
    )?);
    let (fixture, gate) = gated_transactions(0x51..=0x53, reads)?;
    let mut held = tokio::task::JoinSet::new();
    for byte in [0x51, 0x52] {
        let adapter = fixture.adapter.clone();
        held.spawn(async move {
            adapter
                .get_transaction(transaction(TransactionId::from_bytes([byte; 32])))
                .await
        });
    }
    gate.wait_for_entered(2).await?;
    let expired = fixture
        .adapter
        .get_transaction(transaction(TransactionId::from_bytes([0x53; 32])))
        .await
        .err()
        .ok_or_else(|| eyre!("a lookup was admitted past its wait"))?;
    assert_eq!(expired.code(), Code::Unavailable, "{expired:?}");
    gate.open();
    while let Some(reply) = held.join_next().await {
        reply??;
    }
    Ok(())
}

#[tokio::test]
async fn a_canonical_miss_answers_while_every_forwarding_slot_is_held() -> Result<()> {
    let reads = zinder_query::ForwardedReadLimit::new(zinder_query::ForwardedReadConfig::resolve(
        Some(1),
        Some(50),
        Some(1),
        None,
    )?);
    let (fixture, gate) = gated_transactions(0x51..=0x51, reads)?;
    let mined_task = tokio::spawn({
        let adapter = fixture.adapter.clone();
        async move {
            adapter
                .get_transaction(transaction(TransactionId::from_bytes([0x51; 32])))
                .await
        }
    });
    gate.wait_for_entered(1).await?;

    let absent = fixture
        .adapter
        .get_transaction(transaction(TransactionId::from_bytes([0x99; 32])))
        .await
        .err()
        .ok_or_else(|| eyre!("an absent transaction was found"))?;
    assert_eq!(absent.code(), Code::NotFound, "{absent:?}");
    assert!(
        fixture.node.requests_for("getblockhash")?.is_empty(),
        "a canonical miss called the node"
    );

    gate.open();
    assert_eq!(mined_task.await??.into_inner().data, [0x51]);
    Ok(())
}

#[tokio::test]
async fn unreadable_upstream_transaction_reply_is_unavailable() -> Result<()> {
    let mined = TransactionId::from_bytes([0x55; 32]);
    let (fixture, _) = mined_without_retention(mined, Duration::from_secs(2), |served| {
        [
            method("getrawtransaction")
                .reply(RpcReply::RawBody("<html>Maintenance</html>".to_owned())),
            method("getrawtransaction").reply(mined_reply(mined, served, "55")),
        ]
    })?;
    let lookup = || fixture.adapter.get_transaction(transaction(mined));
    let status = lookup()
        .await
        .err()
        .ok_or_else(|| eyre!("expected a retryable transaction read failure"))?;
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(lookup().await?.into_inner().data, [0x55]);
    assert_eq!(fixture.node.requests_for("getrawtransaction")?.len(), 2);
    Ok(())
}

#[tokio::test]
async fn coalesced_malformed_hex_get_transaction_preserves_data_loss() -> Result<()> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _local = metrics::set_default_local_recorder(&recorder);
    let codes = coalesced_get_transaction_codes(
        zinder_source::ZebraJsonRpcSourceOptions::default(),
        TransactionId::from_bytes([0x51; 32]),
        &handle,
        |txid, served| {
            RpcReply::result(json!({
                "hex": "zz",
                "txid": txid,
                "height": served.height.value(),
                "blockhash": encode_rpc_block_hash_hex(served.hash),
            }))
        },
    )
    .await?;
    assert_eq!(codes, [Code::DataLoss, Code::DataLoss]);
    Ok(())
}

#[tokio::test]
async fn coalesced_oversized_get_transaction_preserves_resource_exhausted() -> Result<()> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _local = metrics::set_default_local_recorder(&recorder);
    let codes = coalesced_get_transaction_codes(
        zinder_source::ZebraJsonRpcSourceOptions {
            request_timeout: Duration::from_secs(30),
            max_response_bytes: std::num::NonZeroU64::new(2048).ok_or_else(|| eyre!("non-zero"))?,
            ..zinder_source::ZebraJsonRpcSourceOptions::default()
        },
        TransactionId::from_bytes([0x51; 32]),
        &handle,
        |txid, served| {
            RpcReply::result(json!({
                "hex": "55".repeat(2048),
                "txid": txid,
                "height": served.height.value(),
                "blockhash": encode_rpc_block_hash_hex(served.hash),
            }))
        },
    )
    .await?;
    assert_eq!(codes, [Code::ResourceExhausted, Code::ResourceExhausted]);
    Ok(())
}

async fn coalesced_get_transaction_codes(
    options: zinder_source::ZebraJsonRpcSourceOptions,
    id: TransactionId,
    handle: &metrics_exporter_prometheus::PrometheusHandle,
    reply: fn(&str, zinder_core::BlockId) -> RpcReply,
) -> Result<[Code; 2]> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let block = chain
        .blocks()
        .first()
        .ok_or_else(|| eyre!("missing block"))?;
    let served = zinder_core::BlockId::new(block.height, block.hash);
    let chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
        id,
        served.height,
        served.hash,
        vec![0x51],
    ));
    let gate = NodeGate {
        entered: Arc::default(),
        gate: Arc::new((parking_lot::Mutex::new(false), parking_lot::Condvar::new())),
    };
    let (node_gate, entered) = (Arc::clone(&gate.gate), Arc::clone(&gate.entered));
    let fixture = Fixture::from_chain_with_options(
        &chain,
        &super::one_upgrade_per_height()?,
        [method("getrawtransaction").reply_with(move |params| {
            entered.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            let (released, opened) = &*node_gate;
            let mut released = released.lock();
            opened.wait_while_for(
                &mut released,
                |released| !*released,
                Duration::from_secs(20),
            );
            reply(params[0].as_str().unwrap_or_default(), served)
        })],
        options,
        zinder_query::ForwardedReadLimit::default(),
    )?;
    let spawn_lookup = || {
        let adapter = fixture.adapter.clone();
        tokio::spawn(async move { adapter.get_transaction(transaction(id)).await })
    };
    let leader = spawn_lookup();
    gate.wait_for_entered(1).await?;
    let follower = spawn_lookup();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !handle
            .render()
            .contains("zinder_forwarded_transaction_cache_lookups_total{outcome=\"coalesced\"} 1")
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| eyre!("follower lookup never coalesced"))?;
    gate.open();
    let (first, second) = tokio::join!(leader, follower);
    assert_eq!(gate.entered(), 1);
    assert_eq!(fixture.node.requests_for("getrawtransaction")?.len(), 1);
    let first_code = first?
        .err()
        .ok_or_else(|| eyre!("expected first lookup refusal"))?
        .code();
    let second_code = second?
        .err()
        .ok_or_else(|| eyre!("expected second lookup refusal"))?
        .code();
    Ok([first_code, second_code])
}

#[tokio::test]
async fn get_transaction_without_retention_reads_node_bytes_only_for_the_served_location()
-> Result<()> {
    let mined = TransactionId::from_bytes([0x55; 32]);
    let other = zinder_core::BlockId::new(
        BlockHeight::new(1),
        zinder_core::BlockHash::from_bytes([0x45; 32]),
    );
    let (fixture, _) = mined_without_retention(mined, Duration::from_secs(2), |served| {
        [
            method("getrawtransaction").reply(mined_reply(mined, other, "55")),
            // The served block and ID, with bytes ingest did not commit there.
            method("getrawtransaction").reply(mined_reply(mined, served, "56")),
            method("getrawtransaction").reply(mined_reply(mined, served, "55")),
        ]
    })?;
    let epoch = fixture.slot.capture().chain_epoch();
    let pending = MempoolEntry::new(
        TransactionId::from_bytes([0x22; 32]),
        None,
        RawTransactionBytes::new(vec![0x22]),
        CompactTransactionData::default(),
        MempoolObservation {
            first_seen_chain_epoch: epoch,
            first_seen_unix_millis: epoch.created_at,
        },
    )?;
    let control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    control.set_mempool_entries(std::slice::from_ref(&pending));
    let adapter = fixture
        .adapter
        .clone()
        .with_mempool_surface(admitted_mempool_surface(control.endpoint()).await?);
    let refusal =
        |result: Result<_, Status>| result.err().ok_or_else(|| eyre!("expected an RPC refusal"));
    node_unavailable(&refusal(adapter.get_transaction(transaction(mined)).await)?);
    assert_eq!(
        refusal(adapter.get_transaction(transaction(mined)).await)?.code(),
        Code::DataLoss
    );
    // Neither refusal was cached; the verified bytes are, so the last lookup
    // reads no node.
    for (id, height, bytes) in [
        (mined, 1, vec![0x55]),
        (pending.transaction_id(), 0, vec![0x22]),
        (mined, 1, vec![0x55]),
    ] {
        let reply = adapter.get_transaction(transaction(id)).await?.into_inner();
        assert_eq!((reply.height, reply.data), (height, bytes));
    }
    let missing = TransactionId::from_bytes([3; 32]);
    let missing_status = refusal(fixture.adapter.get_transaction(transaction(missing)).await)?;
    assert_eq!(missing_status.code(), Code::NotFound);
    assert!(
        missing_status.message().contains("Transaction not found"),
        "{missing_status:?}"
    );
    assert_eq!(fixture.node.requests_for("getrawtransaction")?.len(), 3);
    drop(fixture.node);
    // Without its node, the reader still answers a pending transaction and
    // a canonical absence.
    let reply = adapter
        .get_transaction(transaction(pending.transaction_id()))
        .await?
        .into_inner();
    assert_eq!((reply.height, reply.data), (0, vec![0x22]));
    let missing_without_node =
        refusal(fixture.adapter.get_transaction(transaction(missing)).await)?;
    assert_eq!(missing_without_node.code(), Code::NotFound);
    assert!(
        missing_without_node
            .message()
            .contains("Transaction not found"),
        "{missing_without_node:?}"
    );
    control.shutdown().await?;
    Ok(())
}

/// `GetTransaction` reports a pruned body unavailable, never `NOT_FOUND`.
///
/// The store locates the mined transaction, and its pruned node answers as
/// it does for an unknown transaction.
#[tokio::test]
async fn get_transaction_reports_a_pruned_body_unavailable_not_absent() -> Result<()> {
    let mined = TransactionId::from_bytes([0x55; 32]);
    let (fixture, _) = mined_without_retention(mined, Duration::from_secs(2), |_| {
        [method("getrawtransaction").reply(RpcReply::error_with_code(
            -5,
            "Transaction not found in mempool or best chain",
        ))]
    })?;

    let refusal = fixture
        .adapter
        .get_transaction(transaction(mined))
        .await
        .err()
        .ok_or_else(|| eyre!("a pruned body must not be served"))?;

    assert_eq!(refusal.code(), Code::Unavailable, "{refusal:?}");
    assert_eq!(
        refusal
            .get_error_details()
            .error_info()
            .map(|detail| detail.reason.as_str()),
        Some("TRANSACTION_BODY_UNAVAILABLE")
    );
    Ok(())
}

#[tokio::test]
async fn retained_mined_and_ingest_pending_transactions_survive_a_stopped_node() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .extend_blocks(1)
        .with_raw_blob_retention(RawBlobRetention::All);
    let block = chain
        .blocks()
        .first()
        .ok_or_else(|| eyre!("missing block"))?;
    let mined = TransactionId::from_bytes([0x55; 32]);
    let rows = FixtureTransactionRows::coinbase(mined, block.height, block.hash, vec![0x55]);
    let fixture = Fixture::from_chain(
        &chain.with_transaction_rows(rows),
        &super::one_upgrade_per_height()?,
        [],
        Duration::from_secs(2),
    )?;
    let epoch = fixture.slot.capture().chain_epoch();
    let pending = MempoolEntry::new(
        TransactionId::from_bytes([0x22; 32]),
        None,
        RawTransactionBytes::new(vec![0x22]),
        CompactTransactionData::default(),
        MempoolObservation {
            first_seen_chain_epoch: epoch,
            first_seen_unix_millis: epoch.created_at,
        },
    )?;
    let control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    control.set_mempool_entries(std::slice::from_ref(&pending));
    let adapter = fixture
        .adapter
        .with_mempool_surface(admitted_mempool_surface(control.endpoint()).await?);
    drop(fixture.node);
    for (id, height, bytes) in [(mined, 1, 0x55), (pending.transaction_id(), 0, 0x22)] {
        let reply = adapter.get_transaction(transaction(id)).await?.into_inner();
        assert_eq!((reply.height, reply.data), (height, vec![bytes]));
    }
    control.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn get_transaction_follows_a_broadcast_and_mining_on_a_lagging_reader() -> Result<()> {
    let schedule = super::one_upgrade_per_height()?;
    let nu7_height = 110;
    let mut upgrades = schedule.activations().to_vec();
    let nu7 = upgrades
        .iter_mut()
        .find(|upgrade| upgrade.name == "NU7")
        .ok_or_else(|| eyre!("fixture must activate NU7"))?;
    nu7.activation_height = BlockHeight::new(nu7_height);
    let schedule = zinder_core::NetworkUpgradeActivations::new(Network::ZcashRegtest, upgrades)?;
    let mined_height = BlockHeight::new(nu7_height + 1);
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .extend_blocks(nu7_height + 1)
        .with_raw_blob_retention(RawBlobRetention::All);
    let raw = nu7_fixture_transaction(&schedule, mined_height)?;
    let facts = decode_transaction(&raw)?.public_facts(Some(mined_height), &schedule)?;
    assert_eq!(facts.version, zinder_core::TransactionVersion::V6);
    let id = facts.transaction_id;
    let mined_block = chain
        .block_at(mined_height)
        .ok_or_else(|| eyre!("missing mining block"))?;
    let rows = FixtureTransactionRows::from_raw_transaction(
        id,
        mined_height,
        mined_block.hash,
        0,
        raw.clone(),
    );
    let chain = chain.with_transaction_rows(rows);
    let mut writer = super::CanonicalWriterFixture::publish(
        &super::CanonicalBaseline::new(&chain).through(BlockHeight::new(nu7_height - 1)),
        &schedule,
    )?;
    let (_lagged_store, lagged_reader) = transaction_reader(&mut writer)?;
    writer.append_live_block(&chain)?;
    let (_pending_store, pending_reader) = transaction_reader(&mut writer)?;
    let pending_epoch = pending_reader.chain_epoch();
    assert_eq!(
        lagged_reader.chain_epoch().visible_tip_height.value() + 1,
        nu7_height
    );
    assert_eq!(pending_epoch.visible_tip_height.value(), nu7_height);

    let control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let readers = transaction_readers(
        &schedule,
        pending_reader.clone(),
        lagged_reader,
        &control,
        id,
    )
    .await?;
    readers
        .send_and_observe_pending(&control, &facts, pending_epoch, &raw)
        .await?;

    drop(readers.reader_slot.publish(pending_reader));
    writer.append_live_block(&chain)?;
    let (_mined_store, mined_reader) = transaction_reader(&mut writer)?;
    let mined_epoch = mined_reader.chain_epoch();
    assert_eq!(mined_epoch.visible_tip_height, mined_height);
    assert_eq!(
        readers
            .reader_slot
            .capture()
            .chain_epoch()
            .visible_tip_height
            .value()
            + 1,
        mined_height.value()
    );
    control.set_mempool_entries(&[]);
    control.set_mempool_transaction_error(Some(
        TransactionAbsence::at_epoch(mined_epoch, true).into_status("not in the mempool"),
    ));

    let mined = lookup_after_publication(&readers.receiver, &readers.reader_slot, mined_reader, id)
        .await??;
    assert_eq!(mined.height, u64::from(mined_height.value()));
    assert_eq!(mined.data, raw);
    control.shutdown().await
}

fn nu7_fixture_transaction(
    schedule: &zinder_core::NetworkUpgradeActivations,
    mined_height: BlockHeight,
) -> Result<Vec<u8>> {
    let key = TransparentTestKey::from_seed_with_local_network(
        &[0x67; 32],
        local_network_from_activations(schedule)?,
    )?;
    Ok(key.build_p2pkh_spend(&P2pkhSpendArgs {
        coinbase_txid_be: [0x12; 32],
        coinbase_vout: 0,
        coinbase_value_zats: 500_000,
        recipient: &key.scratch_recipient_address(1),
        target_height: mined_height.value(),
    })?)
}

#[tokio::test]
async fn get_transaction_proves_absence_after_the_reader_publishes_the_writer_epoch() -> Result<()>
{
    let schedule = super::one_upgrade_per_height()?;
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .extend_blocks(2)
        .with_raw_blob_retention(RawBlobRetention::All);
    let mut writer = super::CanonicalWriterFixture::publish(
        &super::CanonicalBaseline::new(&chain).through(BlockHeight::new(1)),
        &schedule,
    )?;
    let (_lagged_store, lagged_reader) = transaction_reader(&mut writer)?;
    writer.append_live_block(&chain)?;
    let (_current_store, current_reader) = transaction_reader(&mut writer)?;
    let control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let writer_epoch = current_reader.chain_epoch();
    control.set_mempool_transaction_error(Some(
        TransactionAbsence::at_epoch(writer_epoch, true).into_status("not in the mempool"),
    ));
    let absent_id = TransactionId::from_bytes([0x68; 32]);
    let readers = transaction_readers(
        &schedule,
        current_reader.clone(),
        lagged_reader,
        &control,
        absent_id,
    )
    .await?;
    let absent = lookup_after_publication(
        &readers.receiver,
        &readers.reader_slot,
        current_reader,
        absent_id,
    )
    .await?;
    let status = absent
        .err()
        .ok_or_else(|| eyre!("an absent transaction must miss"))?;
    assert_eq!(status.code(), Code::NotFound);
    assert!(!status.metadata().contains_key("grpc-retry-pushback-ms"));
    control.shutdown().await
}

fn transaction_reader(
    writer: &mut super::CanonicalWriterFixture,
) -> Result<(WalletServingStoreFixture, Arc<RocksDbCanonicalReader>)> {
    let mut store = writer.serving_store_fixture()?;
    let (mut canonical, _) = store.take_readers()?;
    canonical.try_catch_up()?;
    Ok((store, Arc::new(RocksDbCanonicalReader::new(canonical)?)))
}

struct TransactionReaders {
    sender: LightwalletdGrpcAdapter<super::NodeBackedLightWallet>,
    receiver: LightwalletdGrpcAdapter<super::NodeBackedLightWallet>,
    reader_slot: super::CanonicalReaderSlot,
    node: JsonRpcTestServer,
}

impl TransactionReaders {
    async fn send_and_observe_pending(
        &self,
        control: &IngestControlFixture,
        facts: &zinder_core::TransactionPublicFacts,
        epoch: zinder_core::ChainEpoch,
        raw: &[u8],
    ) -> Result<()> {
        let request = Request::new(lightwalletd::RawTransaction {
            data: raw.to_vec(),
            height: 0,
        });
        let sent = self.sender.send_transaction(request).await?.into_inner();
        assert_eq!(sent.error_code, 0);
        let requests = self.node.requests_for("sendrawtransaction")?;
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].params[0], json!(hex::encode(raw)));
        publish_pending_mempool_entry(control, facts, epoch, raw)?;
        let pending = self
            .receiver
            .get_transaction(transaction(facts.transaction_id))
            .await?
            .into_inner();
        assert_eq!(pending.height, 0);
        assert_eq!(pending.data, raw);
        Ok(())
    }
}

fn publish_pending_mempool_entry(
    control: &IngestControlFixture,
    facts: &zinder_core::TransactionPublicFacts,
    epoch: zinder_core::ChainEpoch,
    raw: &[u8],
) -> Result<()> {
    let pending = MempoolEntry::new(
        facts.transaction_id,
        facts.auth_digest,
        RawTransactionBytes::new(raw.to_vec()),
        CompactTransactionData::default(),
        MempoolObservation {
            first_seen_chain_epoch: epoch,
            first_seen_unix_millis: epoch.created_at,
        },
    )?;
    control.set_mempool_entries(&[pending]);
    Ok(())
}

async fn transaction_readers_with_node(
    schedule: &zinder_core::NetworkUpgradeActivations,
    current: Arc<RocksDbCanonicalReader>,
    lagged: Arc<RocksDbCanonicalReader>,
    control: &IngestControlFixture,
    node_setup: (
        zinder_testkit::JsonRpcStub,
        zinder_source::ZebraJsonRpcSourceOptions,
    ),
) -> Result<TransactionReaders> {
    let (send_stub, options) = node_setup;
    let node = super::verifiable_node(
        schedule,
        current.chain_epoch().visible_tip_hash,
        [send_stub],
    )?;
    let source = ZebraJsonRpcSource::with_options(
        Network::ZcashRegtest,
        node.url(),
        NodeAuth::None,
        options,
    )?;
    let reader_slot = super::CanonicalReaderSlot::new(lagged);
    let adapter = |slot| {
        LightwalletdGrpcAdapter::for_light_wallet(
            slot,
            source.clone(),
            super::DEFAULT_TREE_STATE_REPLAY_WAIT,
            super::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
            super::ForwardedReadLimit::default(),
        )
    };
    let sender = adapter(super::CanonicalReaderSlot::new(current));
    let receiver = adapter(reader_slot.clone())
        .with_mempool_surface(admitted_mempool_surface(control.endpoint()).await?)
        .with_tip_wait(TipWait::new(
            Duration::from_secs(3),
            DEFAULT_TIP_WAIT_MAX_BLOCKS,
            DEFAULT_TIP_WAIT_MAX_WAITERS,
        ));
    Ok(TransactionReaders {
        sender,
        receiver,
        reader_slot,
        node,
    })
}

async fn transaction_readers(
    schedule: &zinder_core::NetworkUpgradeActivations,
    current: Arc<RocksDbCanonicalReader>,
    lagged: Arc<RocksDbCanonicalReader>,
    control: &IngestControlFixture,
    id: TransactionId,
) -> Result<TransactionReaders> {
    let send_stub = method("sendrawtransaction")
        .reply(RpcReply::result(json!(encode_rpc_transaction_id_hex(id))));
    let options = zinder_source::ZebraJsonRpcSourceOptions {
        request_timeout: Duration::from_secs(2),
        ..Default::default()
    };
    transaction_readers_with_node(schedule, current, lagged, control, (send_stub, options)).await
}

async fn lookup_after_publication(
    adapter: &LightwalletdGrpcAdapter<super::NodeBackedLightWallet>,
    slot: &super::CanonicalReaderSlot,
    reader: Arc<RocksDbCanonicalReader>,
    id: TransactionId,
) -> Result<std::result::Result<lightwalletd::RawTransaction, Status>> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let mut lookup = adapter.get_transaction(transaction(id));
    let lookup = std::future::poll_fn(|context| {
        metrics::with_local_recorder(&recorder, || lookup.as_mut().poll(context))
    });
    tokio::pin!(lookup);
    tokio::select! {
        reply = &mut lookup => return Err(eyre!("lookup completed before publication: {reply:?}")),
        seen = tokio::time::timeout(Duration::from_secs(2), async {
            while !metrics.render().contains("zinder_lightwalletd_tip_waiters 1\n") {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }) => seen?,
    }
    drop(slot.publish(reader));
    let reply = lookup.await.map(tonic::Response::into_inner);
    assert!(
        !metrics
            .render()
            .contains("zinder_lightwalletd_get_transaction_epoch_miss_total")
    );
    Ok(reply)
}

#[tokio::test]
async fn forwarding_rechecks_the_captured_tip_and_recovers_after_a_fork() -> Result<()> {
    let schedule = super::one_upgrade_per_height()?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(12);
    let extended = chain.clone().extend_blocks(1);
    let initial = chain
        .blocks()
        .last()
        .ok_or_else(|| eyre!("missing initial tip"))?;
    let next = extended
        .blocks()
        .last()
        .ok_or_else(|| eyre!("missing appended tip"))?;
    let fixture = Fixture::from_chain(
        &chain,
        &schedule,
        [
            method("getblockhash").reply(RpcReply::result(json!(encode_rpc_block_hash_hex(
                initial.hash
            )))),
            method("getblockhash").reply(RpcReply::result(json!("fe".repeat(32)))),
            method("getblockhash").reply(RpcReply::result(json!(encode_rpc_block_hash_hex(
                next.hash
            )))),
            method("sendrawtransaction").reply_with(|_| RpcReply::result(json!("01".repeat(32)))),
        ],
        Duration::from_secs(2),
    )?;
    fixture.adapter.send_transaction(send()).await?;
    let mut store = zinder_testkit::WalletServingStoreFixture::from_chain_after_live_append(
        &extended, &schedule,
    )?;
    drop(
        fixture
            .slot
            .publish(Arc::new(zinder_query::RocksDbCanonicalReader::new(
                store.take_readers()?.0,
            )?)),
    );
    node_unavailable(
        &fixture
            .adapter
            .send_transaction(send())
            .await
            .err()
            .ok_or_else(|| eyre!("expected an RPC refusal"))?,
    );
    // A canonical miss answers from the served view and makes no node call.
    assert_eq!(
        fixture
            .adapter
            .get_transaction(transaction(TransactionId::from_bytes([1; 32])))
            .await
            .err()
            .map(|status| status.code()),
        Some(Code::NotFound)
    );
    assert!(fixture.node.requests_for("getrawtransaction")?.is_empty());
    assert_eq!(fixture.node.requests_for("sendrawtransaction")?.len(), 1);
    fixture.adapter.send_transaction(send()).await?;
    assert_eq!(
        fixture
            .node
            .requests_for("getblockhash")?
            .into_iter()
            .map(|request| request.params)
            .collect::<Vec<_>>(),
        [json!([12]), json!([13]), json!([13])],
    );
    // Failed tip checks leave the schedule verification in force.
    assert_eq!(fixture.node.requests_for("rpc.discover")?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn send_transaction_rejects_empty_payload_without_calling_node() -> Result<()> {
    let fixture = Fixture::new([method("rpc.discover").reply(RpcReply::result(json!([])))])?;

    let Err(status) = fixture
        .adapter
        .send_transaction(Request::new(lightwalletd::RawTransaction {
            data: Vec::new(),
            height: 0,
        }))
        .await
    else {
        return Err(eyre!("expected InvalidArgument for empty SendTransaction"));
    };

    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), "bad transaction data");
    assert!(fixture.node.requests_for("sendrawtransaction")?.is_empty());
    Ok(())
}

#[tokio::test]
async fn concurrent_forwarding_shares_discovery_schedule_and_one_tip_check() -> Result<()> {
    let broadcasts = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let advertised = Arc::clone(&broadcasts);
    let fixture = Fixture::new([
        method("rpc.discover").reply_with(move |_| {
            let methods = if advertised.load(std::sync::atomic::Ordering::Relaxed) {
                json!([{"name": "getblockchaininfo"}, {"name": "sendrawtransaction"}])
            } else {
                json!([])
            };
            RpcReply::result(json!({"methods": methods}))
        }),
        method("sendrawtransaction").reply_with(|_| RpcReply::result(json!("01".repeat(32)))),
    ])?;
    let other = fixture.adapter.clone();
    let _ = tokio::try_join!(
        fixture.adapter.send_transaction(send()),
        other.send_transaction(send())
    )?;
    assert_eq!(fixture.node.requests_for("rpc.discover")?.len(), 1);
    assert_eq!(fixture.node.requests_for("getblockchaininfo")?.len(), 2);
    // Concurrent checks of the same tip share one call, and its answer is
    // not reused once it returns.
    assert_eq!(fixture.node.requests_for("getblockhash")?.len(), 1);
    assert_eq!(fixture.node.requests_for("sendrawtransaction")?.len(), 2);
    fixture.adapter.send_transaction(send()).await?;
    assert_eq!(fixture.node.requests_for("rpc.discover")?.len(), 1);
    assert_eq!(fixture.node.requests_for("getblockchaininfo")?.len(), 2);
    assert_eq!(fixture.node.requests_for("getblockhash")?.len(), 2);

    broadcasts.store(false, std::sync::atomic::Ordering::Relaxed);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    let responses: [_; 2] = tokio::join!(
        fixture.adapter.send_transaction(send()),
        other.send_transaction(send())
    )
    .into();
    for result in responses {
        let refusal = result
            .err()
            .ok_or_else(|| eyre!("an expired capability allowed forwarding"))?;
        assert_eq!(refusal.code(), Code::FailedPrecondition);
    }
    assert_eq!(fixture.node.requests_for("rpc.discover")?.len(), 2);
    assert_eq!(fixture.node.requests_for("sendrawtransaction")?.len(), 3);

    broadcasts.store(true, std::sync::atomic::Ordering::Relaxed);
    fixture.adapter.send_transaction(send()).await?;
    assert_eq!(fixture.node.requests_for("rpc.discover")?.len(), 3);
    Ok(())
}

#[tokio::test]
async fn concurrent_forwarding_shares_a_failed_tip_check_and_retries_without_rediscovery()
-> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let tip = chain.tip_hash().ok_or_else(|| eyre!("missing tip"))?;
    let fixture = Fixture::from_chain(
        &chain,
        &super::one_upgrade_per_height()?,
        [
            method("getblockhash").reply(RpcReply::result(json!("fe".repeat(32)))),
            method("getblockhash")
                .reply_with(move |_| RpcReply::result(json!(encode_rpc_block_hash_hex(tip)))),
            method("sendrawtransaction").reply_with(|_| RpcReply::result(json!("01".repeat(32)))),
        ],
        Duration::from_secs(2),
    )?;
    let responses: [_; 3] = tokio::join!(
        fixture.adapter.send_transaction(send()),
        fixture.adapter.send_transaction(send()),
        fixture.adapter.send_transaction(send())
    )
    .into();
    for result in responses {
        node_unavailable(
            &result
                .err()
                .ok_or_else(|| eyre!("forwarded after a failed tip check"))?,
        );
    }
    assert_eq!(fixture.node.requests_for("rpc.discover")?.len(), 1);
    assert_eq!(fixture.node.requests_for("getblockhash")?.len(), 1);
    assert!(fixture.node.requests_for("sendrawtransaction")?.is_empty());

    fixture.adapter.send_transaction(send()).await?;
    // A failed tip check leaves the schedule verification in force, so the
    // retry checks only the tip.
    assert_eq!(fixture.node.requests_for("rpc.discover")?.len(), 1);
    assert_eq!(fixture.node.requests_for("getblockhash")?.len(), 2);
    assert_eq!(fixture.node.requests_for("sendrawtransaction")?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn cold_and_expired_discovery_timeouts_are_shared_until_a_fresh_request() -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};

    let stalled = Arc::new(AtomicBool::new(true));
    let discovery = Arc::clone(&stalled);
    let fixture = Fixture::with_node_timeout(
        1,
        [
            method("rpc.discover").reply_with(move |_| {
                let reply = RpcReply::result(json!({"methods": [{"name":"sendrawtransaction"}]}));
                if discovery.load(Ordering::Relaxed) {
                    RpcReply::Delay(Duration::from_secs(10), Box::new(reply))
                } else {
                    reply
                }
            }),
            method("sendrawtransaction").reply_with(|_| RpcReply::result(json!("01".repeat(32)))),
        ],
        Duration::from_millis(750),
    )?;

    for completed in 0..2 {
        if completed == 1 {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(60)).await;
            tokio::time::resume();
            stalled.store(true, Ordering::Relaxed);
        }
        let responses: [_; 3] = tokio::join!(
            fixture.adapter.send_transaction(send()),
            fixture.adapter.send_transaction(send()),
            fixture.adapter.send_transaction(send())
        )
        .into();
        for response in responses {
            node_unavailable(
                &response
                    .err()
                    .ok_or_else(|| eyre!("forwarded while discovery stalled"))?,
            );
        }
        assert_eq!(
            fixture.node.requests_for("rpc.discover")?.len(),
            2 * completed + 1
        );
        assert_eq!(
            fixture.node.requests_for("sendrawtransaction")?.len(),
            completed
        );
        stalled.store(false, Ordering::Relaxed);
        fixture.adapter.send_transaction(send()).await?;
        assert_eq!(
            fixture.node.requests_for("rpc.discover")?.len(),
            2 * completed + 2
        );
        assert_eq!(
            fixture.node.requests_for("sendrawtransaction")?.len(),
            completed + 1
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_changed_fence_during_the_node_tip_check_verifies_the_new_view_and_sends_once()
-> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let schedule = super::one_upgrade_per_height()?;
    let mut initial =
        super::WalletServingStoreFixture::from_chain_after_live_append(&chain, &schedule)?;
    let mut replacement = super::WalletServingStoreFixture::from_chain_after_live_append(
        &chain.extend_blocks(1),
        &schedule,
    )?;
    check_publication_during_tip_lookup(&schedule, &mut initial, &mut replacement, false).await
}

#[tokio::test]
async fn a_changed_schedule_during_the_node_tip_check_verifies_the_new_view_and_sends_once()
-> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let schedule = super::one_upgrade_per_height()?;
    let mut upgrades = schedule.activations().to_vec();
    upgrades.push(zinder_core::NetworkUpgradeActivation {
        branch_id: zinder_core::ConsensusBranchId::new(0x5a1d_e008),
        activation_height: BlockHeight::new(1_000),
        name: "NU8".to_owned(),
    });
    let revised = zinder_core::NetworkUpgradeActivations::new(Network::ZcashRegtest, upgrades)?;
    let mut initial =
        super::WalletServingStoreFixture::from_chain_after_live_append(&chain, &schedule)?;
    let mut replacement = super::WalletServingStoreFixture::from_chain_after_admitted_live_append(
        &chain, &schedule, &revised,
    )?;
    check_publication_during_tip_lookup(&schedule, &mut initial, &mut replacement, true).await
}

async fn check_publication_during_tip_lookup(
    schedule: &zinder_core::NetworkUpgradeActivations,
    initial: &mut super::WalletServingStoreFixture,
    replacement: &mut super::WalletServingStoreFixture,
    same_fence: bool,
) -> Result<()> {
    let initial = Arc::new(super::RocksDbCanonicalReader::new(
        initial.take_readers()?.0,
    )?);
    let replacement = Arc::new(super::RocksDbCanonicalReader::new(
        replacement.take_readers()?.0,
    )?);
    assert_eq!(
        initial.event_fence() == replacement.event_fence(),
        same_fence
    );
    let revision = |reader: &super::RocksDbCanonicalReader| {
        reader
            .network_upgrade_schedule()
            .map(zinder_store::CanonicalActivationSchedule::revision)
    };
    assert_eq!(revision(&initial) == revision(&replacement), !same_fence);
    let old_tip = initial.event_fence().visible_tip();
    let new_tip = replacement.event_fence().visible_tip();
    let slot = super::CanonicalReaderSlot::new(initial.clone());
    let publisher = slot.clone();
    // The first request settles on the replacement. The second crosses a
    // publication at each of its three tip checks.
    let publications = parking_lot::Mutex::new(
        [
            replacement.clone(),
            replacement.clone(),
            initial.clone(),
            replacement,
            initial,
        ]
        .into_iter(),
    );
    let node = super::verifiable_node(
        schedule,
        old_tip.hash,
        [
            method("getblockhash").reply_with(move |params| {
                let publication = publications.lock().next();
                if let Some(reader) = publication {
                    drop(publisher.publish(reader));
                }
                let tip = if params == &json!([old_tip.height.value()]) {
                    old_tip
                } else {
                    new_tip
                };
                RpcReply::result(json!(encode_rpc_block_hash_hex(tip.hash)))
            }),
            method("sendrawtransaction").reply_with(|_| RpcReply::result(json!("01".repeat(32)))),
        ],
    )?;
    let source = super::ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        node.url(),
        super::NodeAuth::None,
        Duration::from_secs(2),
    )?;
    let adapter = super::LightwalletdGrpcAdapter::for_light_wallet(
        slot,
        source,
        super::DEFAULT_TREE_STATE_REPLAY_WAIT,
        super::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
        zinder_query::ForwardedReadLimit::default(),
    );
    assert_publication_outcomes(&adapter, &node, old_tip.height, new_tip.height).await
}

async fn assert_publication_outcomes(
    adapter: &LightwalletdGrpcAdapter<super::NodeBackedLightWallet>,
    node: &JsonRpcTestServer,
    old_height: BlockHeight,
    new_height: BlockHeight,
) -> Result<()> {
    let capture = zinder_testkit::LogCapture::install_for_target("zinder::wallet_serving");
    adapter.send_transaction(send()).await?;
    // The first verification checked the old tip while the new view was
    // published, so the broadcast verified the new view before sending.
    assert_eq!(
        node.requests_for("getblockhash")?
            .iter()
            .map(|request| request.params.clone())
            .collect::<Vec<_>>(),
        [json!([old_height.value()]), json!([new_height.value()])],
    );
    assert_eq!(node.requests_for("sendrawtransaction")?.len(), 1);
    assert_eq!(node.requests_for("rpc.discover")?.len(), 2);
    assert!(
        !capture.any(|event| event.field("event") == Some("broadcast_endpoint_failed")),
        "a broadcast that crossed a publication logged a node failure: {:?}",
        capture.events()
    );
    let refused = adapter
        .send_transaction(send())
        .await
        .err()
        .ok_or_else(|| eyre!("repeated publications must refuse before send"))?;
    assert_eq!(refused.code(), Code::Unavailable);
    assert_eq!(
        refused
            .get_details_error_info()
            .map(|detail| detail.reason)
            .as_deref(),
        Some("SERVED_VIEW_CHANGED")
    );
    assert_eq!(
        refused
            .metadata()
            .get("grpc-retry-pushback-ms")
            .and_then(|delay| delay.to_str().ok()),
        Some("250")
    );
    assert_eq!(node.requests_for("getblockhash")?.len(), 5);
    assert_eq!(node.requests_for("sendrawtransaction")?.len(), 1);
    Ok(())
}

async fn assert_unleased_during<T>(
    fixture: &Fixture,
    method_name: &str,
    request: impl Future<Output = Result<T, Status>>,
) -> Result<()> {
    let reader = fixture.slot.capture();
    let mut request = std::pin::pin!(request);
    tokio::select! {
        _ = &mut request => return Err(eyre!("delayed {method_name} finished before inspection")),
        observation = tokio::time::timeout(Duration::from_secs(2), async {
            while fixture.node.requests_for(method_name)?.is_empty() { tokio::task::yield_now().await; }
            Ok::<(),eyre::Report>(())
        }) => observation??,
    }
    assert_eq!(
        Arc::strong_count(&reader),
        2,
        "{method_name} leased a generation"
    );
    Ok(())
}

#[tokio::test]
async fn send_transaction_node_timeout_returns_pushback_before_the_client_deadline() -> Result<()> {
    let fixture = Fixture::with_node_options(
        [method("sendrawtransaction").reply(RpcReply::Delay(
            Duration::from_secs(2),
            Box::new(RpcReply::Close),
        ))],
        zinder_source::ZebraJsonRpcSourceOptions {
            broadcast_timeout: Some(Duration::from_millis(200)),
            ..Default::default()
        },
    )?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(
        zinder_runtime::public_grpc_server(zinder_runtime::ClientAddressSource::Connection)
            .add_service(fixture.adapter.into_server())
            .serve_with_incoming(listener),
    );
    let mut client =
        lightwalletd::compact_tx_streamer_client::CompactTxStreamerClient::connect(endpoint)
            .await?;
    let mut request = send();
    let deadline = Duration::from_secs(10);
    request.set_timeout(deadline);
    let started = tokio::time::Instant::now();
    let response = client.send_transaction(request).await;
    server.abort();
    let status = response
        .err()
        .ok_or_else(|| eyre!("stalled broadcast unexpectedly succeeded"))?;
    assert_eq!(status.code(), Code::Unavailable, "{status}");
    assert_eq!(
        status
            .get_details_error_info()
            .map(|info| info.reason)
            .as_deref(),
        Some("NODE_UNAVAILABLE")
    );
    assert!(status.message().contains("sendrawtransaction timed out"));
    assert!(status.metadata().get("grpc-retry-pushback-ms").is_some());
    assert!(started.elapsed() < deadline);
    Ok(())
}

#[tokio::test]
async fn verification_lookup_and_submission_leave_generations_recyclable() -> Result<()> {
    let id = TransactionId::from_bytes([1; 32]);
    let slow = || RpcReply::Delay(Duration::from_secs(4), Box::new(RpcReply::Close));
    let fixture = Fixture::new([method("getblockhash").reply(slow())])?;
    assert_unleased_during(
        &fixture,
        "getblockhash",
        fixture.adapter.send_transaction(send()),
    )
    .await?;
    let (fixture, _) = mined_without_retention(id, Duration::from_secs(2), |_| {
        [
            method("getrawtransaction").reply(slow()),
            method("sendrawtransaction").reply(slow()),
        ]
    })?;
    assert_unleased_during(
        &fixture,
        "getrawtransaction",
        fixture.adapter.get_transaction(transaction(id)),
    )
    .await?;
    assert_unleased_during(
        &fixture,
        "sendrawtransaction",
        fixture.adapter.send_transaction(send()),
    )
    .await
}

#[tokio::test]
async fn lightd_info_reads_the_serving_nodes_cached_build_identity() -> Result<()> {
    use crate::common::verified_node::node_upgrades;

    let schedule = super::one_upgrade_per_height()?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let upgrades = node_upgrades(&schedule);
    let fixture = Fixture::from_chain(
        &chain,
        &schedule,
        [
            method("getblockchaininfo").reply_with(move |_| {
                RpcReply::result(json!({
                    "upgrades": upgrades, "blocks": 1,
                }))
            }),
            method("getinfo").reply_with(|_| {
                RpcReply::result(json!({
                    "build": "v1.2.3-local", "subversion": "/Fixture:1.2.3/",
                }))
            }),
        ],
        Duration::from_secs(2),
    )?;
    let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let query = lean_wallet_query(&mut store, &fixture.node)?;
    let wallet = LightwalletdGrpcAdapter::new(query.clone());

    let request = || Request::new(lightwalletd::Empty {});
    for reply in [
        wallet.get_lightd_info(request()).await?,
        fixture.adapter.get_lightd_info(request()).await?,
    ] {
        assert_eq!(reply.get_ref().zcashd_build, "");
        assert_eq!(reply.get_ref().zcashd_subversion, "");
    }
    assert!(fixture.node.requests()?.is_empty());

    let cancel = CancellationToken::new();
    let _guard = cancel.clone().drop_guard();
    let readiness = || WalletServingReadiness::new(Readiness::default());
    let interval = Duration::from_millis(250);
    let light_probe =
        fixture
            .adapter
            .spawn_node_readiness_probe(readiness(), interval, cancel.clone());
    let wallet_probe = query.spawn_node_readiness_probe(readiness(), interval, cancel.clone());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let replies = [
                wallet.get_lightd_info(request()).await?,
                fixture.adapter.get_lightd_info(request()).await?,
            ];
            if replies
                .iter()
                .all(|reply| !reply.get_ref().zcashd_build.is_empty())
            {
                for reply in replies {
                    let identity = reply.into_inner();
                    assert_eq!(identity.zcashd_build, "v1.2.3-local");
                    assert_eq!(identity.zcashd_subversion, "/Fixture:1.2.3/");
                    assert_eq!(identity.vendor, "Zinder");
                    assert_eq!(identity.version, env!("CARGO_PKG_VERSION"));
                    assert_eq!(identity.git_commit, zinder_runtime::BUILD_GIT_COMMIT);
                }
                break Ok::<_, Status>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    cancel.cancel();
    light_probe.await?;
    wallet_probe.await?;
    assert_lightd_info_hides_unverified_node(&fixture, &chain).await
}

async fn assert_lightd_info_hides_unverified_node(
    fixture: &Fixture,
    chain: &ChainFixture,
) -> Result<()> {
    let mut replacement =
        WalletServingStoreFixture::from_chain(chain, &sample_regtest_upgrade_activations())?;
    let old = fixture.slot.publish(Arc::new(RocksDbCanonicalReader::new(
        replacement.take_readers()?.0,
    )?));
    let lightd_info = || {
        fixture
            .adapter
            .get_lightd_info(Request::new(lightwalletd::Empty {}))
    };
    assert_eq!(lightd_info().await?.get_ref().zcashd_build, "");
    let refused = fixture
        .adapter
        .get_taddress_balance(super::balance_request())
        .await
        .err()
        .ok_or_else(|| eyre!("forwarded balance accepted a conflicting schedule"))?;
    assert!(
        refused
            .message()
            .contains("node network-upgrade activations differ"),
        "{refused}"
    );
    drop(fixture.slot.publish(old));
    let lightd_info = lightd_info().await?.into_inner();
    assert_eq!(lightd_info.zcashd_build, "");
    assert_eq!(lightd_info.zcashd_subversion, "");
    Ok(())
}

/// A new reader whose node answers its first call slowly stays out of traffic
/// until its node probe observes the node.
///
/// The first `GetTransaction` that reads mined bytes from the node and the
/// first `SendTransaction` then reuse the warm connection and verification.
#[tokio::test]
async fn first_node_backed_calls_after_readiness_find_the_node_warm() -> Result<()> {
    const FIRST_ANSWER_DELAY: Duration = Duration::from_millis(1_500);
    let mined = TransactionId::from_bytes([0x55; 32]);
    let upgrades = crate::common::verified_node::node_upgrades(&super::one_upgrade_per_height()?);
    let (fixture, _) = mined_without_retention(mined, Duration::from_secs(10), |served| {
        let discover = json!({"methods": [
            {"name": "rpc.discover"}, {"name": "sendrawtransaction"}, {"name": "getstandardfee"},
        ]});
        [
            method("rpc.discover").reply(RpcReply::delayed(
                FIRST_ANSWER_DELAY,
                RpcReply::result(discover),
            )),
            method("getblockchaininfo").reply_with(move |_| {
                RpcReply::result(json!({"upgrades": upgrades, "blocks": served.height.value()}))
            }),
            method("getrawtransaction").reply_with(move |_| mined_reply(mined, served, "55")),
            method("sendrawtransaction").reply_with(|_| RpcReply::result(json!("01".repeat(32)))),
        ]
    })?;
    let readiness = Readiness::default();
    let composed = WalletServingReadiness::new(readiness.clone());
    composed
        .canonical_admission()
        .publish_admission(ReadinessState::ready(Some(1)));
    assert_eq!(readiness.report().cause, ReadinessCause::Starting);

    let cancel = CancellationToken::new();
    let probe_started = tokio::time::Instant::now();
    let probe = fixture.adapter.clone().spawn_node_readiness_probe(
        composed,
        Duration::from_secs(60),
        cancel.clone(),
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while !readiness.report().is_ready {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| eyre!("reader never became ready"))?;
    assert!(probe_started.elapsed() >= FIRST_ANSWER_DELAY);
    assert!(
        readiness
            .report()
            .degraded
            .iter()
            .all(|dependency| dependency.input != ReadinessInput::NodeSource)
    );

    let requests_started = tokio::time::Instant::now();
    let reply = fixture
        .adapter
        .get_transaction(transaction(mined))
        .await?
        .into_inner();
    assert_eq!((reply.height, reply.data), (1, vec![0x55]));
    assert_eq!(
        fixture
            .adapter
            .send_transaction(send())
            .await?
            .into_inner()
            .error_code,
        0
    );
    assert!(
        requests_started.elapsed() < FIRST_ANSWER_DELAY,
        "node-backed calls took {:?} after readiness",
        requests_started.elapsed()
    );
    assert_eq!(fixture.node.requests_for("getrawtransaction")?.len(), 1);
    cancel.cancel();
    probe.await?;
    Ok(())
}

#[tokio::test]
async fn dependency_probe_reports_a_missing_broadcast_capability_and_a_divergent_tip() -> Result<()>
{
    let fixture = Fixture::new([
        method("rpc.discover").reply(RpcReply::result(json!({"methods": []}))),
        method("getblockhash").reply_with(|_| RpcReply::result(json!("ff".repeat(32)))),
    ])?;
    let runtime = Readiness::default();
    let inputs = WalletServingReadiness::new(runtime.clone());
    inputs
        .canonical_admission()
        .publish_admission(ReadinessState::ready(Some(1)));
    let cancel = CancellationToken::new();
    let probe = fixture.adapter.spawn_node_readiness_probe(
        inputs,
        Duration::from_millis(40),
        cancel.clone(),
    );
    for missing_capability in [true, false] {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                // A failed observation admits traffic with the node degraded.
                let report = runtime.report();
                if report.degraded.iter().any(|row| {
                    row.input == ReadinessInput::NodeSource
                        && (if missing_capability {
                            matches!(row.cause, ReadinessCause::NodeCapabilityMissing { .. })
                        } else {
                            matches!(&row.cause, ReadinessCause::NodeUnavailable(detail) if detail.last_reason.contains("another block at the served tip"))
                        })
                }) {
                    assert!(report.is_ready);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await?;
    }
    cancel.cancel();
    probe.await?;
    Ok(())
}

/// The dependency probe verifies and observes the node through its own call
/// slot, so a forwarded broadcast holding every shared slot does not delay it.
#[tokio::test]
async fn dependency_probe_runs_while_forwarded_calls_hold_every_shared_slot() -> Result<()> {
    const SLOW_BROADCAST: Duration = Duration::from_secs(4);
    let fixture = Fixture::with_node_options(
        [method("sendrawtransaction").reply_with(|_| {
            RpcReply::delayed(SLOW_BROADCAST, RpcReply::result(json!("01".repeat(32))))
        })],
        zinder_source::ZebraJsonRpcSourceOptions {
            request_timeout: Duration::from_secs(5),
            max_concurrent_requests: std::num::NonZeroU32::MIN,
            ..zinder_source::ZebraJsonRpcSourceOptions::default()
        },
    )?;
    let broadcasting = fixture.adapter.clone();
    let broadcast = tokio::spawn(async move { broadcasting.send_transaction(send()).await });
    while fixture.node.requests_for("sendrawtransaction")?.is_empty() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let runtime = Readiness::default();
    let inputs = WalletServingReadiness::new(runtime);
    inputs
        .canonical_admission()
        .publish_admission(ReadinessState::ready(Some(1)));
    let cancel = CancellationToken::new();
    let probe = fixture.adapter.spawn_node_readiness_probe(
        inputs,
        Duration::from_millis(40),
        cancel.clone(),
    );
    tokio::time::timeout(Duration::from_millis(1_500), async {
        while fixture
            .node
            .requests_for("getbestblockheightandhash")?
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok::<(), eyre::Report>(())
    })
    .await
    .map_err(|_| eyre!("the probe waited behind the forwarded broadcast"))??;

    assert!(
        !broadcast.is_finished(),
        "the forwarded broadcast must still hold the shared slot"
    );
    cancel.cancel();
    probe.await?;
    broadcast.await??;
    Ok(())
}

#[tokio::test]
async fn checkpointed_tree_state_rejects_genesis_but_preserves_height_lookups() -> Result<()> {
    use super::super::lightwalletd_grpc::{
        assert_checkpointed_tree_state_selectors, checkpointed_tree_state_store,
    };

    let fixture = Fixture::new([])?;
    let mut store = checkpointed_tree_state_store()?;
    let reader = super::RocksDbCanonicalReader::new(store.take_readers()?.0)?;
    drop(fixture.slot.publish(Arc::new(reader)));
    assert_checkpointed_tree_state_selectors(&fixture.adapter).await?;
    assert!(fixture.node.requests()?.is_empty());
    Ok(())
}

#[tokio::test]
async fn stored_replayed_and_latest_tree_states_return_the_canonical_frontiers() -> Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let chain = with_note_commitments(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(12),
        &activations,
    )?;
    let fixture = Fixture::from_chain(&chain, &activations, [], Duration::from_secs(2))?;
    let expected = commitment_tree_checkpoints(
        &chain,
        &activations,
        &[BlockHeight::new(7), BlockHeight::new(12)],
    )?;
    for checkpoint in expected {
        let height = u64::from(checkpoint.block_id.height.value());
        let reply = fixture
            .adapter
            .get_tree_state(Request::new(lightwalletd::BlockId {
                height: 0,
                hash: encode_rpc_block_hash_bytes(checkpoint.block_id.hash).to_vec(),
            }))
            .await?
            .into_inner();
        assert_eq!(reply.height, height);
        assert_eq!(
            reply.hash,
            encode_rpc_block_hash_hex(checkpoint.block_id.hash)
        );
        assert_eq!(reply.time, checkpoint.block_time_seconds);
        for (protocol, tree) in [
            (ShieldedProtocol::Sapling, &reply.sapling_tree),
            (ShieldedProtocol::Orchard, &reply.orchard_tree),
            (ShieldedProtocol::Ironwood, &reply.ironwood_tree),
        ] {
            assert_eq!(
                tree,
                &checkpoint
                    .frontiers
                    .get(protocol)
                    .map_or_default(|frontier| hex::encode(frontier.final_state_bytes()))
            );
        }
        if height == 12 {
            assert_eq!(
                fixture
                    .adapter
                    .get_latest_tree_state(Request::new(lightwalletd::Empty {}))
                    .await?
                    .into_inner(),
                reply
            );
        }
    }
    assert!(fixture.node.requests()?.is_empty());
    Ok(())
}

#[tokio::test]
async fn subtree_pages_follow_an_append_and_reject_replacement_without_holding_a_reader()
-> Result<()> {
    use tokio_stream::StreamExt as _;
    use zinder_core::{BlockId, CompactBlock};
    use zinder_query::RocksDbCanonicalReader;

    let (mut writer, chain) =
        super::super::lightwalletd_grpc::writer_with_sapling_subtree_roots(1030)?;
    let mut initial_store = writer.serving_store_fixture()?;
    let initial = RocksDbCanonicalReader::new(initial_store.take_readers()?.0)?;
    let fixture = Fixture::new([])?;
    drop(fixture.slot.publish(Arc::new(initial)));
    let divergence = chain
        .tip_height()
        .ok_or_else(|| eyre!("missing original tip"))?;
    let fork = chain.fork_at(divergence)?.extend_blocks(2);
    let roots = || {
        fixture
            .adapter
            .get_subtree_roots(Request::new(lightwalletd::GetSubtreeRootsArg {
                shielded_protocol: lightwalletd::ShieldedProtocol::Sapling.into(),
                start_index: 0,
                max_entries: 0,
            }))
    };
    let mut across_append = roots().await?.into_inner();
    let mut across_reorg = roots().await?.into_inner();
    let metadata = chain
        .compact_block_artifacts()
        .last()
        .ok_or_else(|| eyre!("missing completing block"))?
        .chain_metadata();
    let chain = chain.extend_blocks(1);
    let block = chain
        .blocks()
        .last()
        .ok_or_else(|| eyre!("missing appended block"))?;
    let compact = CompactBlock::empty(
        BlockId::new(block.height, block.hash),
        block.parent_hash,
        block.block_time_seconds,
        metadata,
    );
    writer.append_live_block(&chain.with_compact_block_artifact(compact))?;
    let mut next_store = writer.serving_store_fixture()?;
    let next = RocksDbCanonicalReader::new(next_store.take_readers()?.0)?;
    let replaced = fixture.slot.publish(Arc::new(next));
    assert_eq!(Arc::strong_count(&replaced), 1);
    for index in 0u32..1030 {
        let root = across_append
            .next()
            .await
            .ok_or_else(|| eyre!("append cut off page"))??;
        assert_eq!(&root.root_hash[..4], &index.to_be_bytes());
    }
    assert!(across_append.next().await.is_none());
    let mut fork_store = zinder_testkit::WalletServingStoreFixture::from_chain_after_live_append(
        &fork,
        &sample_regtest_upgrade_activations(),
    )?;
    drop(fixture.slot.publish(Arc::new(RocksDbCanonicalReader::new(
        fork_store.take_readers()?.0,
    )?)));
    for index in 0u32..1000 {
        let root = across_reorg
            .next()
            .await
            .ok_or_else(|| eyre!("initial page cut off"))??;
        assert_eq!(&root.root_hash[..4], &index.to_be_bytes());
    }
    assert_eq!(
        across_reorg
            .next()
            .await
            .ok_or_else(|| eyre!("truncated stream succeeded"))?
            .err()
            .ok_or_else(|| eyre!("expected an RPC refusal"))?
            .code(),
        Code::Unavailable
    );
    assert!(across_reorg.next().await.is_none());
    Ok(())
}

#[test]
fn saturated_replays_return_unavailable_while_latest_checkpoint_is_readable() -> Result<()> {
    use std::{future::poll_fn, num::NonZeroU32, task::Poll};
    use zinder_lightwalletd::LightwalletdGrpcAdapter;
    use zinder_source::{NodeAuth, ZebraJsonRpcSource};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(2)
        .build()?;
    // Handle::block_on drives the calls and RocksDB's blocking pool. Spawned replay
    // tasks wait for Runtime::block_on, keeping every admitted permit occupied.
    #[allow(
        clippy::disallowed_methods,
        reason = "test intentionally uses Handle::block_on on a fresh current_thread runtime so spawned replay tasks wait without running"
    )]
    runtime.handle().block_on(async {
        let slots = std::thread::available_parallelism()?.get();
        let heights = (17_u32..)
            .filter(|height| !height.is_multiple_of(zinder_store::TREE_STATE_CHECKPOINT_STRIDE))
            .take(slots + 1)
            .collect::<Vec<_>>();
        let tip = heights
            .last()
            .ok_or_else(|| eyre!("missing replay height"))?
            + 1;
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(tip);
        let fixture = Fixture::from_chain(
            &chain,
            &sample_regtest_upgrade_activations(),
            [],
            Duration::from_secs(2),
        )?;
        let adapter = LightwalletdGrpcAdapter::for_light_wallet(
            fixture.slot,
            ZebraJsonRpcSource::new(
                Network::ZcashRegtest,
                fixture.node.url(),
                NodeAuth::None,
                Duration::from_secs(1),
            )?,
            Duration::ZERO,
            NonZeroU32::MIN,
            zinder_query::ForwardedReadLimit::default(),
        );
        let mut calls = heights
            .into_iter()
            .map(|height| {
                adapter.get_tree_state(Request::new(lightwalletd::BlockId {
                    height: u64::from(height),
                    hash: Vec::new(),
                }))
            })
            .collect::<Vec<_>>();
        let first = poll_fn(|context| {
            calls
                .iter_mut()
                .find_map(|call| match call.as_mut().poll(context) {
                    Poll::Ready(reply) => Some(reply),
                    Poll::Pending => None,
                })
                .map_or(Poll::Pending, Poll::Ready)
        })
        .await;
        let status = first
            .err()
            .ok_or_else(|| eyre!("reconstruction succeeded with all replay slots occupied"))?;
        assert_eq!(status.code(), Code::Unavailable);
        assert!(status.message().contains("retry shortly"));
        let latest = adapter
            .get_latest_tree_state(Request::new(lightwalletd::Empty {}))
            .await?
            .into_inner();
        assert_eq!(latest.height, u64::from(tip));
        Ok(())
    })
}

#[tokio::test]
async fn transactions_of_one_block_use_their_indexed_digests() -> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let block = chain
        .blocks()
        .first()
        .ok_or_else(|| eyre!("missing block"))?;
    let served = zinder_core::BlockId::new(block.height, block.hash);
    let block = served;
    let coinbase = TransactionId::from_bytes([0x55; 32]);
    let spend = TransactionId::from_bytes([0x56; 32]);
    let chain = chain
        .with_transaction_rows(FixtureTransactionRows::coinbase(
            coinbase,
            block.height,
            block.hash,
            vec![0x55],
        ))
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            spend,
            block.height,
            block.hash,
            1,
            vec![0x56],
        ));
    let fixture = Fixture::from_chain(
        &chain,
        &super::one_upgrade_per_height()?,
        [
            method("getrawtransaction").reply(mined_reply(coinbase, served, "55")),
            method("getrawtransaction").reply(mined_reply(spend, served, "57")),
            method("getrawtransaction").reply(mined_reply(spend, served, "56")),
        ],
        Duration::from_secs(2),
    )?;
    let mined_body = async |id| {
        fixture
            .adapter
            .get_transaction(transaction(id))
            .await
            .map(|reply| {
                let reply = reply.into_inner();
                (reply.height, reply.data)
            })
    };
    assert_eq!(mined_body(coinbase).await?, (1, vec![0x55]));
    let status = mined_body(spend)
        .await
        .err()
        .ok_or_else(|| eyre!("accepted bytes the block's digests do not record"))?;
    assert_eq!(status.code(), Code::DataLoss);
    for _ in 0..2 {
        assert_eq!(mined_body(spend).await?, (1, vec![0x56]));
    }
    assert_eq!(fixture.node.requests_for("getrawtransaction")?.len(), 3);
    Ok(())
}

#[tokio::test]
async fn lean_wallet_verifies_and_caches_mined_bytes_without_forwarding_address_lookups()
-> Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(1);
    let block = super::served_tip(1)?;
    let id = TransactionId::from_bytes([0x55; 32]);
    let chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
        id,
        block.height,
        block.hash,
        vec![0x55],
    ));
    let schedule = super::one_upgrade_per_height()?;
    let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let node = super::verifiable_node(
        &schedule,
        block.hash,
        [
            method("getrawtransaction").reply(mined_reply(id, block, "56")),
            method("getrawtransaction").reply(mined_reply(id, block, "55")),
        ],
    )?;
    let query = lean_wallet_query(&mut store, &node)?
        .with_verified_cold_transactions(zinder_query::ForwardedReadLimit::default());
    assert!(query.has_verified_cold_tx_source());
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?;

    assert_eq!(
        adapter
            .get_taddress_balance(super::balance_request())
            .await?
            .into_inner()
            .value_zat,
        0
    );
    assert!(node.requests_for("getaddressbalance")?.is_empty());
    assert!(node.requests_for("getaddressutxos")?.is_empty());
    assert!(node.requests_for("getrawtransaction")?.is_empty());

    let corrupt = adapter
        .get_transaction(transaction(id))
        .await
        .err()
        .ok_or_else(|| eyre!("accepted bytes that disagree with the canonical digest"))?;
    assert_eq!(corrupt.code(), Code::DataLoss);
    for _ in 0..2 {
        let mined = adapter.get_transaction(transaction(id)).await?.into_inner();
        assert_eq!((mined.height, mined.data), (1, vec![0x55]));
    }
    assert_eq!(node.requests_for("getrawtransaction")?.len(), 2);
    drop(node);
    assert_eq!(
        adapter
            .get_transaction(transaction(id))
            .await?
            .into_inner()
            .data,
        vec![0x55]
    );
    Ok(())
}

/// A `GetTransaction` miss answers from the mempool and never calls the node.
///
/// A pending hit and a same-epoch absence answer the same on the lean
/// `wallet` and `light-wallet` readers, with or without retained bodies,
/// whether the node is unreachable, behind the served tip, or on another
/// chain.
#[tokio::test]
async fn get_transaction_miss_answers_from_the_mempool_without_the_node() -> Result<()> {
    let control = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    for retention in [RawBlobRetention::None, RawBlobRetention::All] {
        for node in [MissNode::Unreachable, MissNode::Behind, MissNode::Forked] {
            Box::pin(assert_miss_behavior(retention, node, &control)).await?;
        }
    }
    control.shutdown().await?;
    Ok(())
}

/// The forwarding node a miss test serves with.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MissNode {
    /// The node stops before any lookup.
    Unreachable,
    /// The node's best chain does not reach the served tip.
    Behind,
    /// The node holds another block at the served tip height.
    Forked,
}

impl MissNode {
    /// Node replies that make the next served-tip check fail as this state.
    fn tip_replies(self) -> Vec<zinder_testkit::JsonRpcStub> {
        match self {
            Self::Unreachable => Vec::new(),
            Self::Behind => vec![
                method("getblockhash").reply(RpcReply::error("block height not in best chain")),
            ],
            Self::Forked => {
                vec![method("getblockhash").reply(RpcReply::result(json!("dd".repeat(32))))]
            }
        }
    }
}

async fn assert_miss_behavior(
    retention: RawBlobRetention,
    node_state: MissNode,
    control: &IngestControlFixture,
) -> Result<()> {
    let schedule = super::one_upgrade_per_height()?;
    let tip = super::served_tip(1)?;
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(retention)
        .extend_blocks(1);
    let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let node = super::verifiable_node(&schedule, tip.hash, node_state.tip_replies())?;
    let query = lean_wallet_query(&mut store, &node)?
        .with_verified_cold_transactions(zinder_query::ForwardedReadLimit::default());
    assert_eq!(
        query.has_verified_cold_tx_source(),
        retention == RawBlobRetention::None
    );
    let wallet_epoch = zinder_query::WalletQueryApi::visible_tip_block(&query, None)
        .await?
        .chain_epoch;
    let wallet = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?;
    let light = Fixture::from_chain(
        &chain,
        &schedule,
        node_state.tip_replies(),
        Duration::from_secs(2),
    )?;
    let light_epoch = light.slot.capture().chain_epoch();
    let (light_adapter, light_node) = (light.adapter.clone(), light.node);
    let live_nodes = if node_state == MissNode::Unreachable {
        drop((node, light_node));
        Vec::new()
    } else {
        vec![node, light_node]
    };

    assert_mempool_answers(control, &wallet, wallet_epoch, node_state).await?;
    assert_mempool_answers(control, &light_adapter, light_epoch, node_state).await?;
    for node in live_nodes {
        let calls = node.requests()?;
        assert!(
            calls.is_empty(),
            "{retention:?} {node_state:?}: a miss called the node: {calls:?}"
        );
    }
    Ok(())
}

/// Asserts that `adapter` answers a pending hit and a same-epoch absence from
/// the mempool, and an absence without a mempool surface as `NOT_FOUND`.
async fn assert_mempool_answers<QueryApi>(
    control: &IngestControlFixture,
    adapter: &LightwalletdGrpcAdapter<QueryApi>,
    epoch: zinder_core::ChainEpoch,
    node_state: MissNode,
) -> Result<()>
where
    LightwalletdGrpcAdapter<QueryApi>:
        lightwalletd::compact_tx_streamer_server::CompactTxStreamer + Clone,
{
    let pending_id = TransactionId::from_bytes([0x22; 32]);
    let missing = TransactionId::from_bytes([0x33; 32]);
    let pending = MempoolEntry::new(
        pending_id,
        None,
        RawTransactionBytes::new(vec![0x22]),
        CompactTransactionData::default(),
        MempoolObservation {
            first_seen_chain_epoch: epoch,
            first_seen_unix_millis: epoch.created_at,
        },
    )?;
    control.set_mempool_entries(std::slice::from_ref(&pending));
    control.set_mempool_transaction_error(None);
    let with_mempool = adapter
        .clone()
        .with_mempool_surface(admitted_mempool_surface(control.endpoint()).await?);

    let reply = with_mempool
        .get_transaction(transaction(pending_id))
        .await?
        .into_inner();
    assert_eq!(
        (reply.height, reply.data),
        (0, vec![0x22]),
        "{node_state:?}"
    );

    control.set_mempool_transaction_error(Some(
        TransactionAbsence::at_epoch(epoch, true).into_status("not in the mempool"),
    ));
    for status in [
        with_mempool.get_transaction(transaction(missing)).await,
        adapter.get_transaction(transaction(missing)).await,
    ] {
        let status = status
            .err()
            .ok_or_else(|| eyre!("an absent transaction was found"))?;
        assert_eq!(status.code(), Code::NotFound, "{node_state:?}: {status:?}");
    }
    control.set_mempool_transaction_error(None);
    Ok(())
}

#[tokio::test]
async fn lean_wallet_history_selects_local_rows_and_verifies_cold_bodies() -> Result<()> {
    let block = super::served_tip(1)?;
    let first = TransactionId::from_bytes([0x55; 32]);
    let second = TransactionId::from_bytes([0x56; 32]);
    let unrelated = TransactionId::from_bytes([0x57; 32]);
    let chain = lean_history_chain(
        block,
        [
            (first, 0x55, true),
            (second, 0x56, true),
            (unrelated, 0x57, false),
        ],
    )?;
    let schedule = super::one_upgrade_per_height()?;
    let mut store = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let node = lean_history_node(&schedule, block, first, second, unrelated)?;
    let query = lean_wallet_query(&mut store, &node)?;
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(
        query
            .clone()
            .with_verified_cold_transactions(zinder_query::ForwardedReadLimit::default()),
    )?;
    let mut corrupt = adapter
        .get_taddress_txids(super::history_request(1, 1))
        .await?
        .into_inner();
    let refusal = corrupt
        .next()
        .await
        .transpose()
        .err()
        .ok_or_else(|| eyre!("history accepted bytes that disagree with the indexed digest"))?;
    assert_eq!(refusal.code(), Code::DataLoss);
    drop(corrupt);

    let ids = adapter
        .get_taddress_txids(super::history_request(1, 1))
        .await?
        .into_inner();
    let current_adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(
        query.with_verified_cold_transactions(zinder_query::ForwardedReadLimit::default()),
    )?;
    let transactions = current_adapter
        .get_taddress_transactions(super::history_request(1, 1))
        .await?
        .into_inner();
    for mut stream in [ids, transactions] {
        for expected in [0x55, 0x56] {
            let row = stream
                .next()
                .await
                .transpose()?
                .ok_or_else(|| eyre!("missing history row"))?;
            assert_eq!((row.height, row.data), (1, vec![expected]));
        }
        assert!(
            stream.next().await.is_none(),
            "history included an unrelated transaction"
        );
    }
    let raw_tx_calls = node.requests_for("getrawtransaction")?.len();
    assert!(
        (4..=6).contains(&raw_tx_calls),
        "expected 4..=6 cold reads across the three streams (depending on whether the first stream's pipelined second row finished or cancelled), observed {raw_tx_calls}",
    );
    assert!(node.requests_for("getaddresstxids")?.is_empty());
    Ok(())
}

fn lean_history_node(
    schedule: &zinder_core::NetworkUpgradeActivations,
    block: zinder_core::BlockId,
    first: TransactionId,
    second: TransactionId,
    unrelated: TransactionId,
) -> Result<JsonRpcTestServer> {
    use std::sync::atomic::{AtomicBool, Ordering};
    use zinder_core::wire::encode_rpc_transaction_id_hex;

    let corrupt_first = AtomicBool::new(true);
    super::verifiable_node(
        schedule,
        block.hash,
        [
            method("getaddresstxids").reply(RpcReply::result(json!([
                encode_rpc_transaction_id_hex(unrelated)
            ]))),
            method("getrawtransaction").reply_with(move |params| {
                if params[0] == encode_rpc_transaction_id_hex(first) {
                    let hex = if corrupt_first.swap(false, Ordering::SeqCst) {
                        "99"
                    } else {
                        "55"
                    };
                    mined_reply(first, block, hex)
                } else if params[0] == encode_rpc_transaction_id_hex(second) {
                    mined_reply(second, block, "56")
                } else {
                    RpcReply::error("transaction is outside the selected address history")
                }
            }),
        ],
    )
}

fn lean_wallet_query(
    store: &mut WalletServingStoreFixture,
    node: &JsonRpcTestServer,
) -> Result<WalletServingQuery<Option<OrderedBroadcaster<ZebraJsonRpcSource>>>> {
    let (canonical, wallet) = store.take_readers()?;
    let pair = WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?;
    let source = ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        node.url(),
        NodeAuth::None,
        Duration::from_secs(2),
    )?;
    Ok(
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(pair)))
            .with_node_broadcast(Some(OrderedBroadcaster::new(source, []))),
    )
}

fn lean_history_chain(
    block: zinder_core::BlockId,
    transactions: [(TransactionId, u8, bool); 3],
) -> Result<ChainFixture> {
    use zinder_core::{TransparentOutPoint, TransparentUnspentOutput};

    let script = super::ADDRESS
        .parse::<zebra_chain::transparent::Address>()?
        .script()
        .as_raw_bytes()
        .to_vec();
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(1);
    for ((id, byte, matches_address), index) in transactions.into_iter().zip(0..) {
        chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            id,
            block.height,
            block.hash,
            index,
            vec![byte],
        ));
        if matches_address {
            chain = chain.with_address_output_index(TransparentUnspentOutput::new(
                script.clone(),
                TransparentOutPoint::new(id, 0),
                1,
                block.height,
                block.hash,
            ));
        }
    }

    Ok(chain)
}

const OHTTP_GATEWAY_PROFILE: &str =
    include_str!("../../../../../deploy/profiles/ohttp-gateway.env");

/// The forwarded-read wait the OHTTP gateway profile sets.
fn ohttp_gateway_forwarded_read_wait_ms() -> Result<u64> {
    Ok(OHTTP_GATEWAY_PROFILE
        .lines()
        .find_map(|line| {
            line.trim()
                .strip_prefix("ZINDER_LIGHTWALLETD__FORWARDED_READ_WAIT_MS=")
        })
        .ok_or_else(|| eyre!("the OHTTP gateway profile sets no forwarded-read wait"))?
        .parse()?)
}

/// Proves settled `GetTransaction` cache hits incur `0` `spawn_blocking` hops
/// while the only blocking thread is occupied, and unsettled heights remain
/// strictly validated via `RocksDB` across reorgs.
#[test]
#[allow(
    clippy::too_many_lines,
    reason = "end-to-end settled tx_cache fast-path and unsettled reorg-safety verification"
)]
fn settled_tx_cache_serves_without_blocking_while_unsettled_validates_reorgs() -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let settled_tx_id = TransactionId::from_bytes([0x61; 32]);
            let unsettled_tx_id = TransactionId::from_bytes([0x62; 32]);
            let settled_bytes = vec![0x04, 0x00, 0x00, 0x80, 0x11, 0x22];
            let unsettled_bytes = vec![0x04, 0x00, 0x00, 0x80, 0x33, 0x44];

            let mut chain = ChainFixture::new(Network::ZcashRegtest)
                .with_raw_blob_retention(RawBlobRetention::None)
                .extend_blocks(4);
            let block_one = chain
                .blocks()
                .first()
                .ok_or_else(|| eyre!("missing block 1"))?
                .clone();
            let block_four = chain
                .blocks()
                .get(3)
                .ok_or_else(|| eyre!("missing block 4"))?
                .clone();
            chain = chain
                .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
                    settled_tx_id,
                    block_one.height,
                    block_one.hash,
                    0,
                    settled_bytes.clone(),
                ))
                .with_transaction_rows(FixtureTransactionRows::coinbase(
                    unsettled_tx_id,
                    block_four.height,
                    block_four.hash,
                    unsettled_bytes.clone(),
                ));

            let block_two = chain
                .blocks()
                .get(1)
                .ok_or_else(|| eyre!("missing block 2"))?
                .clone();
            let activations = crate::common::verified_node::one_upgrade_per_height()?;
            let mut writer = zinder_testkit::CanonicalWriterFixture::publish(
                &zinder_testkit::CanonicalBaseline::new(&chain).with_settled_tip(block_two.height),
                &activations,
            )?;
            let mut initial_store = writer.serving_store_fixture()?;
            let (canonical_reader, _) = initial_store.take_readers()?;
            let reader = Arc::new(RocksDbCanonicalReader::new(canonical_reader)?);
            assert!(
                block_one.height <= reader.chain_epoch().settled_tip_height,
                "block 1 must be settled"
            );
            assert!(
                block_four.height > reader.chain_epoch().settled_tip_height,
                "block 4 must be unsettled"
            );

            let settled_tx_hex = encode_rpc_transaction_id_hex(settled_tx_id);
            let unsettled_tx_hex = encode_rpc_transaction_id_hex(unsettled_tx_id);
            let block_one_hash = encode_rpc_block_hash_hex(block_one.hash);
            let block_four_hash = encode_rpc_block_hash_hex(block_four.hash);
            let settled_hex = hex::encode(&settled_bytes);
            let unsettled_hex = hex::encode(&unsettled_bytes);
            let node = crate::common::verified_node::verifiable_node(
                &activations,
                block_four.hash,
                [method("getrawtransaction").reply_with(move |params| {
                    let requested = params
                        .as_array()
                        .and_then(|array| array.first())
                        .and_then(serde_json::Value::as_str);
                    if requested == Some(settled_tx_hex.as_str()) {
                        RpcReply::result(json!({
                            "hex": settled_hex,
                            "txid": settled_tx_hex,
                            "blockhash": block_one_hash,
                            "height": block_one.height.value(),
                        }))
                    } else if requested == Some(unsettled_tx_hex.as_str()) {
                        RpcReply::result(json!({
                            "hex": unsettled_hex,
                            "txid": unsettled_tx_hex,
                            "blockhash": block_four_hash,
                            "height": block_four.height.value(),
                        }))
                    } else {
                        RpcReply::result(json!(null))
                    }
                })],
            )?;
            let source = ZebraJsonRpcSource::new(
                Network::ZcashRegtest,
                node.url(),
                NodeAuth::None,
                Duration::from_secs(2),
            )?;
            let slot = zinder_lightwalletd::CanonicalReaderSlot::new(reader);
            let adapter = LightwalletdGrpcAdapter::for_light_wallet(
                slot.clone(),
                source,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
                zinder_query::ForwardedReadLimit::default(),
            );

            // Warm both transactions.
            let warmed_settled = adapter
                .get_transaction(transaction(settled_tx_id))
                .await?
                .into_inner();
            assert_eq!(warmed_settled.height, u64::from(block_one.height.value()));
            assert_eq!(warmed_settled.data, settled_bytes);

            let warmed_unsettled = adapter
                .get_transaction(transaction(unsettled_tx_id))
                .await?
                .into_inner();
            assert_eq!(
                warmed_unsettled.height,
                u64::from(block_four.height.value())
            );
            assert_eq!(warmed_unsettled.data, unsettled_bytes);

            // Occupy the only blocking thread.
            let (occupied, entered_blocking_pool) = tokio::sync::oneshot::channel();
            let (release, blocked) = tokio::sync::oneshot::channel();
            let blocking_slot = tokio::task::spawn_blocking(move || {
                let _ = occupied.send(());
                let _ = blocked.blocking_recv();
            });
            entered_blocking_pool.await?;

            // Settled transaction must hit SettledTransactionCache with 0 spawn_blocking hops.
            let fast_settled = tokio::time::timeout(
                Duration::from_secs(5),
                adapter.get_transaction(transaction(settled_tx_id)),
            )
            .await??
            .into_inner();
            assert_eq!(fast_settled.height, u64::from(block_one.height.value()));
            assert_eq!(fast_settled.data, settled_bytes);

            // Unsettled transaction must NOT use the settled fast path and must
            // block waiting for RocksDB on the blocking pool.
            let mut unsettled_call =
                Box::pin(adapter.get_transaction(transaction(unsettled_tx_id)));
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut unsettled_call)
                    .await
                    .is_err(),
                "unsettled transaction bypassed RocksDB validation"
            );
            drop(unsettled_call);

            release
                .send(())
                .map_err(|()| eyre!("blocking pool gate closed early"))?;
            blocking_slot.await?;

            // Reorg block 4 so unsettled_tx_id is displaced.
            let replacement = chain.fork_at(block_four.height)?.extend_blocks(1);
            writer.replace_live_blocks(&replacement, block_four.height)?;
            let mut reorg_store = writer.serving_store_fixture()?;
            let (reorg_canonical, _) = reorg_store.take_readers()?;
            let _replaced = slot.publish(Arc::new(RocksDbCanonicalReader::new(reorg_canonical)?));

            let displaced = adapter
                .get_transaction(transaction(unsettled_tx_id))
                .await
                .err()
                .ok_or_else(|| eyre!("displaced unsettled transaction was still served"))?;
            assert_eq!(displaced.code(), Code::NotFound);

            // Settled transaction remains cached with 0 spawn_blocking hops after the reorg.
            let (occupied, entered_blocking_pool) = tokio::sync::oneshot::channel();
            let (release, blocked) = tokio::sync::oneshot::channel();
            let blocking_slot = tokio::task::spawn_blocking(move || {
                let _ = occupied.send(());
                let _ = blocked.blocking_recv();
            });
            entered_blocking_pool.await?;

            let still_fast = tokio::time::timeout(
                Duration::from_secs(5),
                adapter.get_transaction(transaction(settled_tx_id)),
            )
            .await??
            .into_inner();
            assert_eq!(still_fast.height, u64::from(block_one.height.value()));
            assert_eq!(still_fast.data, settled_bytes);

            release
                .send(())
                .map_err(|()| eyre!("blocking pool gate closed early"))?;
            blocking_slot.await?;
            Ok(())
        })
}

async fn assert_unary_block_cache_hits_and_guards(
    adapter: &LightwalletdGrpcAdapter<zinder_lightwalletd::NodeBackedLightWallet>,
    settled_height: BlockHeight,
    unsettled_height: BlockHeight,
    warm_block: &lightwalletd::CompactBlock,
    warm_nf: &lightwalletd::CompactBlock,
) -> Result<()> {
    let (occupied, entered_blocking_pool) = tokio::sync::oneshot::channel();
    let (release, blocked) = tokio::sync::oneshot::channel();
    let blocking_slot = tokio::task::spawn_blocking(move || {
        let _ = occupied.send(());
        let _ = blocked.blocking_recv();
    });
    entered_blocking_pool.await?;

    let fast_block = tokio::time::timeout(
        Duration::from_secs(5),
        adapter.get_block(Request::new(lightwalletd::BlockId {
            height: u64::from(settled_height.value()),
            hash: Vec::new(),
        })),
    )
    .await??
    .into_inner();
    assert_eq!(&fast_block, warm_block);

    let fast_nf = tokio::time::timeout(
        Duration::from_secs(5),
        adapter.get_block_nullifiers(Request::new(lightwalletd::BlockId {
            height: u64::from(settled_height.value()),
            hash: Vec::new(),
        })),
    )
    .await??
    .into_inner();
    assert_eq!(&fast_nf, warm_nf);

    let wrong_hash = adapter
        .get_block(Request::new(lightwalletd::BlockId {
            height: u64::from(settled_height.value()),
            hash: vec![0xee; 32],
        }))
        .await
        .err()
        .ok_or_else(|| eyre!("mismatched hash succeeded on cached block"))?;
    assert_eq!(wrong_hash.code(), Code::NotFound);

    let mut unsettled_call = Box::pin(adapter.get_block(Request::new(lightwalletd::BlockId {
        height: u64::from(unsettled_height.value()),
        hash: Vec::new(),
    })));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut unsettled_call)
            .await
            .is_err(),
        "unsettled GetBlock bypassed RocksDB validation"
    );
    drop(unsettled_call);

    release
        .send(())
        .map_err(|()| eyre!("blocking pool gate closed early"))?;
    blocking_slot.await?;
    Ok(())
}

fn unary_block_req(height: BlockHeight, hash: Vec<u8>) -> Request<lightwalletd::BlockId> {
    Request::new(lightwalletd::BlockId {
        height: u64::from(height.value()),
        hash,
    })
}

#[test]
fn settled_unary_block_and_nullifiers_hit_cache_without_blocking_pool() -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let mut chain = ChainFixture::new(Network::ZcashRegtest)
                .with_raw_blob_retention(RawBlobRetention::None)
                .extend_blocks(4);
            let (settled_height, unsettled_height) = (BlockHeight::new(2), BlockHeight::new(4));
            let block_two = chain.blocks()[1].clone();
            let block_four = chain.blocks()[3].clone();
            chain = chain.with_transaction_rows(zinder_testkit::FixtureTransactionRows::coinbase(
                TransactionId::from_bytes([0x44; 32]),
                block_four.height,
                block_four.hash,
                b"unary-reorg-coinbase".to_vec(),
            ));
            let mut writer = zinder_testkit::CanonicalWriterFixture::publish(
                &zinder_testkit::CanonicalBaseline::new(&chain).with_settled_tip(settled_height),
                &sample_regtest_upgrade_activations(),
            )?;
            let mut store = writer.serving_store_fixture()?;
            let (mut canonical, _) = store.take_readers()?;
            canonical.try_catch_up()?;
            let node = JsonRpcTestServer::start([])?;
            let source = ZebraJsonRpcSource::new(
                Network::ZcashRegtest,
                node.url(),
                NodeAuth::None,
                Duration::from_secs(2),
            )?;
            let slot = zinder_lightwalletd::CanonicalReaderSlot::new(Arc::new(
                RocksDbCanonicalReader::new(canonical)?,
            ));
            let adapter = LightwalletdGrpcAdapter::for_light_wallet(
                slot.clone(),
                source,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
                zinder_query::ForwardedReadLimit::default(),
            );
            let warm_block = adapter
                .get_block(unary_block_req(settled_height, Vec::new()))
                .await?
                .into_inner();
            let warm_nf = adapter
                .get_block_nullifiers(unary_block_req(settled_height, Vec::new()))
                .await?
                .into_inner();
            assert_unary_block_cache_hits_and_guards(
                &adapter,
                settled_height,
                unsettled_height,
                &warm_block,
                &warm_nf,
            )
            .await?;

            let replacement = chain.fork_at(unsettled_height)?.extend_blocks(1);
            let replaced_hash = replacement.blocks()[unsettled_height.value() as usize - 1].hash;
            writer.replace_live_blocks(&replacement, unsettled_height)?;
            let (reorg_canonical, _) = writer.serving_store_fixture()?.take_readers()?;
            let _replaced = slot.publish(Arc::new(RocksDbCanonicalReader::new(reorg_canonical)?));
            let reorg_req = unary_block_req(unsettled_height, Vec::new());
            let reorg_block = adapter.get_block(reorg_req).await?.into_inner();
            let expected_hash = zinder_core::wire::encode_internal_block_hash(replaced_hash);
            assert_eq!(reorg_block.hash, expected_hash);
            let settled_hash =
                zinder_core::wire::encode_internal_block_hash(block_two.hash).to_vec();
            let settled_after = adapter
                .get_block(unary_block_req(settled_height, settled_hash))
                .await?
                .into_inner();
            assert_eq!(settled_after, warm_block);
            Ok(())
        })
}

async fn warm_and_verify_inline_taddress_txids(
    adapter: &LightwalletdGrpcAdapter<zinder_lightwalletd::NodeBackedLightWallet>,
    settled_bytes: &[u8],
) -> Result<()> {
    let mut warm_stream = adapter
        .get_taddress_txids(super::history_request(1, 1))
        .await?
        .into_inner();
    let warm_row = warm_stream
        .next()
        .await
        .transpose()?
        .ok_or_else(|| eyre!("missing warm settled history row"))?;
    assert_eq!(warm_row.data, settled_bytes);
    assert!(warm_stream.next().await.is_none());

    let (occupied, entered_blocking_pool) = tokio::sync::oneshot::channel();
    let (release, blocked) = tokio::sync::oneshot::channel();
    let blocking_slot = tokio::task::spawn_blocking(move || {
        let _ = occupied.send(());
        let _ = blocked.blocking_recv();
    });
    entered_blocking_pool.await?;

    let mut hot_stream = tokio::time::timeout(
        Duration::from_secs(5),
        adapter.get_taddress_txids(super::history_request(1, 1)),
    )
    .await??
    .into_inner();
    let hot_row = tokio::time::timeout(Duration::from_secs(5), hot_stream.next())
        .await?
        .transpose()?
        .ok_or_else(|| eyre!("missing hot settled history row"))?;
    assert_eq!(hot_row.data, settled_bytes);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), hot_stream.next())
            .await?
            .is_none()
    );
    release
        .send(())
        .map_err(|()| eyre!("blocking pool gate closed early"))?;
    blocking_slot.await?;
    Ok(())
}

#[test]
fn warm_settled_taddress_txids_reuses_locations_without_blocking_pool() -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let mut chain = ChainFixture::new(Network::ZcashRegtest)
                .with_raw_blob_retention(RawBlobRetention::None)
                .extend_blocks(4);
            let block_one = chain.blocks()[0].clone();
            let block_two = chain.blocks()[1].clone();
            let block_four = chain.blocks()[3].clone();
            let settled_tx_id = TransactionId::from_bytes([0x61; 32]);
            let settled_bytes = vec![0x61, 0x01, 0x02];
            chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
                settled_tx_id,
                block_one.height,
                block_one.hash,
                settled_bytes.clone(),
            ));
            let activations = crate::common::verified_node::one_upgrade_per_height()?;
            let mut writer = zinder_testkit::CanonicalWriterFixture::publish(
                &zinder_testkit::CanonicalBaseline::new(&chain).with_settled_tip(block_two.height),
                &activations,
            )?;
            let mut store = writer.serving_store_fixture()?;
            let (canonical_reader, _) = store.take_readers()?;
            let reader = Arc::new(RocksDbCanonicalReader::new(canonical_reader)?);
            let tx_hex = encode_rpc_transaction_id_hex(settled_tx_id);
            let tx_hex_list = tx_hex.clone();
            let block_one_hash = encode_rpc_block_hash_hex(block_one.hash);
            let settled_hex = hex::encode(&settled_bytes);
            let node = crate::common::verified_node::verifiable_node(
                &activations,
                block_four.hash,
                [
                    method("getbestblockheightandhash").reply_with(move |_| {
                        RpcReply::result(json!({
                            "height": block_four.height.value(),
                            "hash": block_four.hash.as_bytes(),
                        }))
                    }),
                    method("getaddresstxids")
                        .reply_with(move |_| RpcReply::result(json!([tx_hex_list]))),
                    method("getrawtransaction").reply_with(move |_| {
                        RpcReply::result(json!({
                            "hex": settled_hex,
                            "txid": tx_hex,
                            "blockhash": block_one_hash,
                            "height": block_one.height.value(),
                        }))
                    }),
                ],
            )?;
            let source = ZebraJsonRpcSource::new(
                Network::ZcashRegtest,
                node.url(),
                NodeAuth::None,
                Duration::from_secs(2),
            )?;
            let adapter = LightwalletdGrpcAdapter::for_light_wallet(
                zinder_lightwalletd::CanonicalReaderSlot::new(reader),
                source,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
                zinder_query::ForwardedReadLimit::default(),
            );
            warm_and_verify_inline_taddress_txids(&adapter, &settled_bytes).await
        })
}

async fn assert_warm_settled_get_transaction_inline<Backend>(
    adapter: &LightwalletdGrpcAdapter<Backend>,
    settled_tx_id: TransactionId,
    settled_height: BlockHeight,
    settled_bytes: &[u8],
    unsettled_tx_id: TransactionId,
) -> Result<()>
where
    LightwalletdGrpcAdapter<Backend>: lightwalletd::compact_tx_streamer_server::CompactTxStreamer,
{
    let tx_req = |id: TransactionId| {
        Request::new(lightwalletd::TxFilter {
            hash: zinder_core::wire::encode_internal_transaction_id(id).to_vec(),
            ..Default::default()
        })
    };

    let warm = adapter
        .get_transaction(tx_req(settled_tx_id))
        .await?
        .into_inner();
    assert_eq!(warm.height, u64::from(settled_height.value()));
    assert_eq!(warm.data, settled_bytes);

    // Also request the unsettled transaction to prove it is never cached.
    let _unsettled = adapter
        .get_transaction(tx_req(unsettled_tx_id))
        .await?
        .into_inner();

    // Occupy the sole blocking thread: warm settled hits must return inline.
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let blocking_slot = tokio::task::spawn_blocking(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.blocking_recv();
    });
    entered_rx.await?;

    let hot = tokio::time::timeout(
        Duration::from_secs(2),
        adapter.get_transaction(tx_req(settled_tx_id)),
    )
    .await
    .map_err(|_| eyre!("warm settled GetTransaction stalled on blocking pool"))??
    .into_inner();
    assert_eq!(hot, warm);

    // Unsettled transactions must still validate against storage (blocking pool).
    let unsettled_blocked = tokio::time::timeout(
        Duration::from_millis(100),
        adapter.get_transaction(tx_req(unsettled_tx_id)),
    )
    .await;
    assert!(
        unsettled_blocked.is_err(),
        "unsettled GetTransaction unexpectedly hit the settled cache"
    );

    release_tx
        .send(())
        .map_err(|()| eyre!("blocking pool gate closed early"))?;
    blocking_slot.await?;
    Ok(())
}

#[test]
fn warm_settled_get_transaction_completes_without_blocking_pool_for_both_presets() -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let mut chain = ChainFixture::new(Network::ZcashRegtest)
                .with_raw_blob_retention(RawBlobRetention::All)
                .extend_blocks(4);
            let block_one = chain.blocks()[0].clone();
            let block_two = chain.blocks()[1].clone();
            let block_four = chain.blocks()[3].clone();
            let settled_tx_id = TransactionId::from_bytes([0x71; 32]);
            let settled_bytes = b"settled-tx-body-parity".to_vec();
            let unsettled_tx_id = TransactionId::from_bytes([0x72; 32]);
            let unsettled_bytes = b"unsettled-tx-body-parity".to_vec();
            chain = chain
                .with_transaction_rows(FixtureTransactionRows::coinbase(
                    settled_tx_id,
                    block_one.height,
                    block_one.hash,
                    settled_bytes.clone(),
                ))
                .with_transaction_rows(FixtureTransactionRows::coinbase(
                    unsettled_tx_id,
                    block_four.height,
                    block_four.hash,
                    unsettled_bytes,
                ));
            let activations = sample_regtest_upgrade_activations();
            let writer = zinder_testkit::CanonicalWriterFixture::publish(
                &zinder_testkit::CanonicalBaseline::new(&chain).with_settled_tip(block_two.height),
                &activations,
            )?;
            let mut store = writer.into_serving_store_fixture()?;
            let (mut canonical, wallet) = store.take_readers()?;
            canonical.try_catch_up()?;
            let canonical_reader = Arc::new(RocksDbCanonicalReader::new(canonical)?);
            let wallet_reader = Arc::new(zinder_query::RocksDbWalletReader::new(wallet));
            let pair = Arc::new(zinder_query::WalletServingReadPair::new(
                canonical_reader.clone(),
                wallet_reader,
            )?);
            let query = zinder_query::WalletServingQuery::from_serving_pair_slot(
                zinder_query::WalletServingPairSlot::new(pair),
            );
            let wallet_adapter = LightwalletdGrpcAdapter::new(query);
            assert_warm_settled_get_transaction_inline(
                &wallet_adapter,
                settled_tx_id,
                block_one.height,
                &settled_bytes,
                unsettled_tx_id,
            )
            .await?;

            let node = JsonRpcTestServer::start([])?;
            let source = ZebraJsonRpcSource::new(
                Network::ZcashRegtest,
                node.url(),
                NodeAuth::None,
                Duration::from_secs(2),
            )?;
            let light_wallet_adapter = LightwalletdGrpcAdapter::for_light_wallet(
                zinder_lightwalletd::CanonicalReaderSlot::new(canonical_reader),
                source,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
                zinder_query::ForwardedReadLimit::default(),
            );
            assert_warm_settled_get_transaction_inline(
                &light_wallet_adapter,
                settled_tx_id,
                block_one.height,
                &settled_bytes,
                unsettled_tx_id,
            )
            .await
        })
}
