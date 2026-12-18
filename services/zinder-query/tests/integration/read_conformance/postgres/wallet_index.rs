//! Mounted `PostgreSQL` `WalletIndex` runtime, capability, lag, and reorg tests.

use std::{collections::BTreeSet, future::Future, sync::Arc, time::Duration};

use eyre::{ensure, eyre};
use tokio::net::TcpListener;
use tokio_stream::StreamExt as _;
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, transport::Server};
use tonic_types::StatusExt as _;
use zinder_core::{
    BlockHeight, BlockId, Network, TransactionId, TransparentLockHash, TransparentOutPoint,
    TransparentSpendFact, TransparentUnspentOutput, wire::encode_rpc_transaction_id_hex,
};
use zinder_proto::{
    capabilities::{
        CHAIN_EVENTS_MEMPOOL_V1, CHAIN_READ_SERVER_INFO_V1, CHAIN_READ_VISIBLE_TIP_BLOCK_V1,
        WALLET_ADDRESS_TRANSPARENT_BALANCES_V1,
        WALLET_ADDRESS_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V1, WALLET_ADDRESS_TRANSPARENT_HISTORY_V1,
        WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1,
        WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V1, WALLET_EVENTS_TRANSPARENT_ADDRESS_CHAIN_V1,
        WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V1,
    },
    v1::{chain, wallet},
};
use zinder_query::{
    NativeIndexGrpcAdapter, WalletEndpointMetadata, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair, runtime::serve_supervised,
};
use zinder_runtime::{Readiness, ReadinessCause, ReadinessInput, ReadinessReport};
use zinder_store::{CanonicalReorgPolicy, RawBlobRetention};
use zinder_testkit::{
    CanonicalBaseline, ChainFixture, FixtureBlock, FixtureTransactionRows, NativeIndexClients,
    sample_regtest_upgrade_activations,
};

use super::super::{ReaderHarness, WalletReaderHarness, rocksdb::RocksDbReaderHarness};
use super::PostgresReaderHarness;

const WAIT: Duration = Duration::from_secs(10);
const SETTLED: u32 = 1;
const REORG_WINDOW: u32 = 100;
const PRIMARY_SCRIPT: &[u8] = &[0x51];
const SECONDARY_SCRIPT: &[u8] = &[0x52];
const OUTPUT_ZAT: u64 = 2_500;
const EXPECTED_WALLET_CAPABILITIES: [&str; 7] = [
    WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V1,
    WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1,
    WALLET_ADDRESS_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V1,
    WALLET_ADDRESS_TRANSPARENT_BALANCES_V1,
    WALLET_ADDRESS_TRANSPARENT_HISTORY_V1,
    WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V1,
    WALLET_EVENTS_TRANSPARENT_ADDRESS_CHAIN_V1,
];

struct WalletParityFixture {
    chain: ChainFixture,
    block_one: BlockId,
    block_three: BlockId,
    spent_outpoint: TransparentOutPoint,
    unspent_outpoint: TransparentOutPoint,
    missing_outpoint: TransparentOutPoint,
}

impl WalletParityFixture {
    fn build() -> eyre::Result<Self> {
        let mut chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(3);
        let b1 = fixture_block(&chain, 1)?;
        let b2 = fixture_block(&chain, 2)?;
        let b3 = fixture_block(&chain, 3)?;

        chain = add_coinbase(chain, &b1, txid(0xc1, 1));
        chain = add_coinbase(chain, &b2, txid(0xc2, 2));
        chain = add_coinbase(chain, &b3, txid(0xc3, 3));

        let b1_first = txid(0x11, 1);
        let b1_second = txid(0x11, 2);
        chain = add_output_tx(chain, &b1, 1, b1_first, PRIMARY_SCRIPT);
        chain = add_output_tx(chain, &b1, 2, b1_second, PRIMARY_SCRIPT);

        chain = add_output_tx(chain, &b2, 1, txid(0x22, 1), PRIMARY_SCRIPT);
        chain = add_output_tx(chain, &b2, 2, txid(0x22, 2), PRIMARY_SCRIPT);
        chain = add_output_tx(chain, &b2, 3, txid(0x29, 1), SECONDARY_SCRIPT);

        let spent_outpoint = TransparentOutPoint::new(b1_first, 0);
        let spender_txid = txid(0x33, 1);
        chain = add_output_tx(chain, &b3, 1, spender_txid, PRIMARY_SCRIPT);
        chain = chain.with_transparent_spend_fact(TransparentSpendFact::new(
            spent_outpoint,
            0,
            spender_txid,
            0,
            b3.height,
            b3.hash,
            OUTPUT_ZAT,
            primary_lock(),
            b1.height,
            b1.hash,
        ));

        Ok(Self {
            chain,
            block_one: BlockId::new(b1.height, b1.hash),
            block_three: BlockId::new(b3.height, b3.hash),
            spent_outpoint,
            unspent_outpoint: TransparentOutPoint::new(spender_txid, 0),
            missing_outpoint: TransparentOutPoint::new(txid(0x99, 9), 7),
        })
    }
}

/// A cold-built `PostgreSQL` wallet mounts `WalletIndex` and `ChainIndex`
/// with full oracle parity.
///
/// Advertises every `wallet.*` capability without `IngestControl` readiness
/// dependencies and matches the `RocksDB` oracle across every `WalletIndex`
/// gRPC method.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_cold_built_postgres_wallet_mounts_wallet_index_matching_the_oracle() -> eyre::Result<()>
{
    let fixture = WalletParityFixture::build()?;
    let activations = sample_regtest_upgrade_activations();
    let baseline = CanonicalBaseline::new(&fixture.chain)
        .with_settled_tip(BlockHeight::new(SETTLED))
        .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?);

    let mut harness = PostgresReaderHarness::publish(&baseline, &activations)?;
    harness.ensure_wallet_built()?;

    let config = harness.wallet_query_config(&[], REORG_WINDOW)?;
    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let address = incoming.local_addr()?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let _stop = cancel.clone().drop_guard();
    let _serving = tokio::spawn(serve_supervised(
        config,
        readiness.clone(),
        cancel.clone(),
        incoming,
    ));

    eventually(
        "the PostgreSQL WalletIndex query to admit traffic",
        || async { Ok(readiness.report().is_ready) },
    )
    .await?;
    let report = readiness.report();
    ensure!(
        report.cause == ReadinessCause::Ready && report.degraded.is_empty(),
        "expected Ready with no degraded inputs, got {report:?}"
    );
    ensure!(
        !report_has_input(&report, ReadinessInput::IngestControl),
        "PostgreSQL readiness must not register IngestControl: {report:?}"
    );

    let mut pg_clients = NativeIndexClients::connect(format!("http://{address}")).await?;
    assert_server_capabilities(&mut pg_clients).await?;

    let mut oracle_harness = RocksDbReaderHarness::publish(&baseline, &activations)?;
    let (_oracle_guard, mut oracle_clients) = mount_rocksdb_oracle(&mut oracle_harness).await?;
    assert_wallet_index_matches_oracle(&mut pg_clients, &mut oracle_clients, &fixture).await?;

    cancel.cancel();
    Ok(())
}

/// A lagging wallet stays ready within the threshold, degrades inside the
/// staleness ceiling, and fails past it.
///
/// Stays HTTP-200 `Ready` within the replica-lag threshold, transitions to
/// HTTP-200 `ServingPairStale` above it inside the ceiling, transitions to
/// HTTP-503 `ReplicaLagging` past the ceiling, and reconverges on catch-up.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_lagging_postgres_wallet_stays_ready_within_threshold_degrades_above_it_and_fails_readiness_past_ceiling()
-> eyre::Result<()> {
    let fixture = WalletParityFixture::build()?;
    let activations = sample_regtest_upgrade_activations();
    let baseline = CanonicalBaseline::new(&fixture.chain)
        .through(BlockHeight::new(1))
        .with_settled_tip(BlockHeight::new(1))
        .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?);

    let mut harness = PostgresReaderHarness::publish(&baseline, &activations)?;
    harness.ensure_wallet_built()?;

    let config = harness.wallet_query_config(
        &[
            ("ZINDER_STORAGE__SECONDARY_CATCHUP_INTERVAL_MS", "50"),
            (
                "ZINDER_STORAGE__SECONDARY_REPLICA_LAG_THRESHOLD_CHAIN_EPOCHS",
                "1",
            ),
            ("ZINDER_STORAGE__SERVING_PAIR_STALENESS_CEILING_MS", "2500"),
        ],
        REORG_WINDOW,
    )?;
    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let address = incoming.local_addr()?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let _stop = cancel.clone().drop_guard();
    let _serving = tokio::spawn(serve_supervised(
        config,
        readiness.clone(),
        cancel.clone(),
        incoming,
    ));

    eventually("the mounted wallet query to admit traffic", || async {
        Ok(readiness.report().is_ready)
    })
    .await?;

    assert_lag_transitions(&mut harness, &fixture, &readiness, address).await?;
    cancel.cancel();
    Ok(())
}

async fn assert_lag_transitions(
    harness: &mut PostgresReaderHarness,
    fixture: &WalletParityFixture,
    readiness: &Readiness,
    address: std::net::SocketAddr,
) -> eyre::Result<()> {
    // One-epoch lag within threshold stays HTTP 200 Ready (no flip per block).
    harness.append_canonical_live_block_only(&fixture.chain, fixture.block_one)?;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let within_threshold = readiness.report();
    ensure!(
        within_threshold.is_ready && within_threshold.cause == ReadinessCause::Ready,
        "1-epoch lag within threshold must remain 200 Ready: {within_threshold:?}"
    );

    // Two-epoch lag exceeds threshold: stays HTTP 200 (ServingPairStale) inside ceiling.
    harness.append_canonical_live_block_only(&fixture.chain, fixture.block_one)?;
    eventually(
        "lagging wallet to report 200 ServingPairStale within ceiling",
        || async {
            let report = readiness.report();
            Ok(report.is_ready
                && matches!(
                    report.cause,
                    ReadinessCause::ServingPairStale {
                        lag_chain_epochs: 2,
                        ..
                    }
                ))
        },
    )
    .await?;

    // Past the staleness ceiling, readiness drops to HTTP 503 ReplicaLagging.
    eventually(
        "lagging wallet to transition to 503 past staleness ceiling",
        || async {
            let report = readiness.report();
            Ok(!report.is_ready
                && matches!(
                    report.cause,
                    ReadinessCause::ReplicaLagging {
                        lag_chain_epochs: 2,
                    }
                ))
        },
    )
    .await?;

    // Catching the wallet up reconverges the served pair back to 200 Ready.
    harness.sync_wallet_only()?;
    eventually(
        "caught-up wallet to reconverge readiness to 200 Ready",
        || async {
            let report = readiness.report();
            Ok(report.is_ready && report.cause == ReadinessCause::Ready)
        },
    )
    .await?;
    let mut clients = NativeIndexClients::connect(format!("http://{address}")).await?;
    let balances = clients
        .wallet
        .transparent_address_balances(balances_request(&[primary_lock()], None))
        .await?
        .into_inner();
    ensure!(
        balances.confirmed_zat == 4 * OUTPUT_ZAT,
        "expected converged balance {} after catch-up, got {}",
        4 * OUTPUT_ZAT,
        balances.confirmed_zat
    );
    Ok(())
}

/// Replacing live blocks behind a mounted query wakes the wallet follow loop
/// via invalidation, reconverges onto the winning branch, and refuses old pins.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_reorg_invalidation_reconverges_the_mounted_postgres_wallet_pair() -> eyre::Result<()> {
    let fixture = WalletParityFixture::build()?;
    let replaced_height = BlockHeight::new(SETTLED + 1);
    let replacement_chain = fork_chain_with_primary_output(&fixture.chain, replaced_height)?;

    let activations = sample_regtest_upgrade_activations();
    let baseline = CanonicalBaseline::new(&fixture.chain)
        .with_settled_tip(BlockHeight::new(SETTLED))
        .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW)?);
    let mut harness = PostgresReaderHarness::publish(&baseline, &activations)?;
    harness.ensure_wallet_built()?;

    let config = harness.wallet_query_config(
        &[
            ("ZINDER_STORAGE__SECONDARY_CATCHUP_INTERVAL_MS", "600000"),
            (
                "ZINDER_STORAGE__SERVING_PAIR_STALENESS_CEILING_MS",
                "1200000",
            ),
        ],
        REORG_WINDOW,
    )?;
    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let address = incoming.local_addr()?;
    let readiness = Readiness::default();
    let cancel = CancellationToken::new();
    let _stop = cancel.clone().drop_guard();
    let _serving = tokio::spawn(serve_supervised(
        config,
        readiness.clone(),
        cancel.clone(),
        incoming,
    ));

    eventually("the reorg wallet query to admit traffic", || async {
        Ok(readiness.report().is_ready)
    })
    .await?;

    let mut clients = NativeIndexClients::connect(format!("http://{address}")).await?;
    let initial = clients
        .wallet
        .transparent_address_balances(balances_request(&[primary_lock()], None))
        .await?
        .into_inner();
    let displaced_epoch = initial
        .chain_view
        .as_ref()
        .and_then(|view| view.chain_epoch.as_ref())
        .ok_or_else(|| eyre!("initial balance lacked chain_epoch"))?
        .chain_epoch_id;
    ensure!(initial.confirmed_zat == 4 * OUTPUT_ZAT);

    harness.replace_canonical_live_blocks_only(&replacement_chain, replaced_height)?;
    harness.sync_wallet_only()?;

    // Even with a 10-minute poll interval, the first unpinned WalletIndex call
    // detects invalidation, wakes the publisher, and reconverges immediately.
    let winning = clients
        .wallet
        .transparent_address_balances(balances_request(&[primary_lock()], None))
        .await?
        .into_inner();
    let winning_epoch = winning
        .chain_view
        .as_ref()
        .and_then(|view| view.chain_epoch.as_ref())
        .ok_or_else(|| eyre!("winning balance lacked chain_epoch"))?;
    ensure!(
        winning_epoch.chain_epoch_id > displaced_epoch && winning.confirmed_zat == 3 * OUTPUT_ZAT,
        "expected winning fork balance {} on newer epoch than {displaced_epoch}, got {winning:?}",
        3 * OUTPUT_ZAT
    );

    let pin_status = clients
        .wallet
        .transparent_address_balances(balances_request(&[primary_lock()], Some(displaced_epoch)))
        .await
        .err()
        .ok_or_else(|| eyre!("displaced epoch pin must be refused"))?;
    assert_pin_unavailable(&pin_status)?;

    cancel.cancel();
    Ok(())
}

fn fork_chain_with_primary_output(
    base: &ChainFixture,
    replaced_height: BlockHeight,
) -> eyre::Result<ChainFixture> {
    let mut replacement_chain = base.fork_at(replaced_height)?.extend_blocks(2);
    let fork_b2 = fixture_block(&replacement_chain, 2)?;
    let fork_b3 = fixture_block(&replacement_chain, 3)?;
    replacement_chain = add_coinbase(replacement_chain, &fork_b2, txid(0xd2, 2));
    replacement_chain = add_coinbase(replacement_chain, &fork_b3, txid(0xd3, 3));
    Ok(add_output_tx(
        replacement_chain,
        &fork_b3,
        1,
        txid(0xe3, 1),
        PRIMARY_SCRIPT,
    ))
}

async fn assert_server_capabilities(clients: &mut NativeIndexClients) -> eyre::Result<()> {
    let reply = clients
        .chain
        .server_info(chain::ServerInfoRequest {})
        .await?
        .into_inner();
    let descriptor = reply
        .info
        .as_ref()
        .and_then(|server| server.common.as_ref())
        .ok_or_else(|| eyre!("ServerInfoResponse omitted common ServerInfo"))?;
    let advertised: BTreeSet<&str> = descriptor.capabilities.iter().map(String::as_str).collect();
    for expected in EXPECTED_WALLET_CAPABILITIES {
        ensure!(
            advertised.contains(expected),
            "missing wallet capability {expected} in {advertised:?}"
        );
    }
    for expected in [
        CHAIN_READ_SERVER_INFO_V1,
        CHAIN_READ_VISIBLE_TIP_BLOCK_V1,
        CHAIN_EVENTS_MEMPOOL_V1,
    ] {
        ensure!(
            advertised.contains(expected),
            "missing chain capability {expected} in {advertised:?}"
        );
    }
    Ok(())
}

async fn assert_wallet_index_matches_oracle(
    pg: &mut NativeIndexClients,
    oracle: &mut NativeIndexClients,
    fixture: &WalletParityFixture,
) -> eyre::Result<()> {
    assert_unspent_parity(pg, oracle).await?;
    assert_batch_unspent_parity(pg, oracle).await?;
    assert_balances_parity(pg, oracle).await?;
    assert_history_parity(pg, oracle).await?;
    assert_spend_status_parity(pg, oracle, fixture).await?;
    Ok(())
}

async fn assert_unspent_parity(
    pg: &mut NativeIndexClients,
    oracle: &mut NativeIndexClients,
) -> eyre::Result<()> {
    for (lock, start_height) in [
        (primary_lock(), 0_u32),
        (primary_lock(), 2_u32),
        (secondary_lock(), 0_u32),
    ] {
        let request = wallet::TransparentAddressUnspentOutputsRequest {
            address: Some(lock_lookup(lock)),
            start_height,
            at_epoch_id: None,
            at_visible_tip: None,
        };
        let pg_outputs = collect_single_unspent(pg, request.clone()).await?;
        let oracle_outputs = collect_single_unspent(oracle, request).await?;
        ensure!(pg_outputs == oracle_outputs, "unspent parity mismatch");
    }
    Ok(())
}

async fn assert_batch_unspent_parity(
    pg: &mut NativeIndexClients,
    oracle: &mut NativeIndexClients,
) -> eyre::Result<()> {
    let request = wallet::TransparentAddressesUnspentOutputsRequest {
        addresses: vec![lock_lookup(primary_lock()), lock_lookup(secondary_lock())],
        start_height: 0,
        at_epoch_id: None,
        at_visible_tip: None,
    };
    let pg_outputs = collect_batch_unspent(pg, request.clone()).await?;
    let oracle_outputs = collect_batch_unspent(oracle, request).await?;
    ensure!(
        pg_outputs == oracle_outputs,
        "batch unspent parity mismatch"
    );
    Ok(())
}

async fn assert_balances_parity(
    pg: &mut NativeIndexClients,
    oracle: &mut NativeIndexClients,
) -> eyre::Result<()> {
    for locks in [
        vec![primary_lock()],
        vec![secondary_lock()],
        vec![primary_lock(), secondary_lock()],
    ] {
        let pg_balance = pg
            .wallet
            .transparent_address_balances(balances_request(&locks, None))
            .await?
            .into_inner();
        let oracle_balance = oracle
            .wallet
            .transparent_address_balances(balances_request(&locks, None))
            .await?
            .into_inner();
        ensure!(
            pg_balance.confirmed_zat == oracle_balance.confirmed_zat
                && pg_balance.address_count == oracle_balance.address_count,
            "balance parity mismatch: pg={pg_balance:?} oracle={oracle_balance:?}"
        );
    }
    Ok(())
}

async fn assert_history_parity(
    pg: &mut NativeIndexClients,
    oracle: &mut NativeIndexClients,
) -> eyre::Result<()> {
    let full = wallet::TransparentAddressTxIdsInRangeRequest {
        address: Some(lock_lookup(primary_lock())),
        start_height: 1,
        end_height: 3,
        max_entries: 0,
        from_cursor: Vec::new(),
    };
    let pg_full = collect_history(pg, full.clone()).await?;
    let oracle_full = collect_history(oracle, full).await?;
    ensure!(pg_full == oracle_full, "full tx history parity mismatch");

    let pg_paged = collect_paginated_history(pg, primary_lock(), 2).await?;
    let oracle_paged = collect_paginated_history(oracle, primary_lock(), 2).await?;
    ensure!(
        strip_cursors(&pg_paged) == strip_cursors(&oracle_paged)
            && strip_cursors(&pg_paged) == strip_cursors(&pg_full),
        "paginated tx history parity mismatch"
    );
    Ok(())
}

async fn assert_spend_status_parity(
    pg: &mut NativeIndexClients,
    oracle: &mut NativeIndexClients,
    fixture: &WalletParityFixture,
) -> eyre::Result<()> {
    let outpoints = vec![
        proto_outpoint(fixture.spent_outpoint),
        proto_outpoint(fixture.unspent_outpoint),
        proto_outpoint(fixture.missing_outpoint),
    ];
    let request = wallet::TransparentOutpointSpendStatusRequest {
        outpoints,
        at_epoch_id: None,
        at_visible_tip: None,
    };
    let pg_reply = pg
        .wallet
        .transparent_outpoint_spend_status(request.clone())
        .await?
        .into_inner();
    let oracle_reply = oracle
        .wallet
        .transparent_outpoint_spend_status(request)
        .await?
        .into_inner();
    ensure!(
        pg_reply.entries == oracle_reply.entries,
        "outpoint spend status parity mismatch: pg={:?} oracle={:?}",
        pg_reply.entries,
        oracle_reply.entries
    );
    ensure!(
        pg_reply.entries.len() == 3 && fixture.block_three.height.value() == 3,
        "expected three spend status entries"
    );
    Ok(())
}

async fn mount_rocksdb_oracle(
    harness: &mut RocksDbReaderHarness,
) -> eyre::Result<(tokio_util::sync::DropGuard, NativeIndexClients)> {
    let canonical = Arc::new(harness.canonical_reader()?);
    let wallet_reader = Arc::new(harness.wallet_reader()?);
    let pair = WalletServingReadPair::new(canonical, wallet_reader)?;
    let query =
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(pair)));
    let servers =
        NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default()).into_servers();

    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let address = incoming.local_addr()?;
    let cancel = CancellationToken::new();
    let guard = cancel.clone().drop_guard();
    let listener = tokio_stream::wrappers::TcpListenerStream::new(incoming);
    tokio::spawn(async move {
        let _serve = Server::builder()
            .add_service(servers.chain)
            .add_service(servers.wallet)
            .serve_with_incoming_shutdown(listener, cancel.cancelled())
            .await;
    });
    let clients = NativeIndexClients::connect(format!("http://{address}")).await?;
    Ok((guard, clients))
}

async fn collect_single_unspent(
    clients: &mut NativeIndexClients,
    request: wallet::TransparentAddressUnspentOutputsRequest,
) -> eyre::Result<Vec<wallet::TransparentUnspentOutput>> {
    let stream = clients
        .wallet
        .transparent_address_unspent_outputs(Request::new(request))
        .await?
        .into_inner();
    drain_unspent_stream(stream).await
}

async fn collect_batch_unspent(
    clients: &mut NativeIndexClients,
    request: wallet::TransparentAddressesUnspentOutputsRequest,
) -> eyre::Result<Vec<wallet::TransparentUnspentOutput>> {
    let stream = clients
        .wallet
        .transparent_addresses_unspent_outputs(Request::new(request))
        .await?
        .into_inner();
    drain_unspent_stream(stream).await
}

async fn drain_unspent_stream(
    mut stream: tonic::Streaming<wallet::TransparentUnspentOutputsChunk>,
) -> eyre::Result<Vec<wallet::TransparentUnspentOutput>> {
    let mut outputs = Vec::new();
    let mut saw_header = false;
    while let Some(chunk) = stream.next().await.transpose()? {
        match chunk.body {
            Some(wallet::transparent_unspent_outputs_chunk::Body::Header(_)) => {
                saw_header = true;
            }
            Some(wallet::transparent_unspent_outputs_chunk::Body::Item(entry)) => {
                ensure!(saw_header, "stream emitted an output before its header");
                outputs.push(entry);
            }
            None => return Err(eyre!("unspent output chunk missed its body")),
        }
    }
    ensure!(saw_header, "unspent output stream omitted its header");
    Ok(outputs)
}

async fn collect_history(
    clients: &mut NativeIndexClients,
    request: wallet::TransparentAddressTxIdsInRangeRequest,
) -> eyre::Result<Vec<wallet::TransparentAddressTxId>> {
    let mut stream = clients
        .wallet
        .transparent_address_tx_ids_in_range(Request::new(request))
        .await?
        .into_inner();
    let mut entries = Vec::new();
    let mut saw_header = false;
    while let Some(chunk) = stream.next().await.transpose()? {
        match chunk.body {
            Some(wallet::transparent_address_tx_ids_chunk::Body::Header(_)) => {
                saw_header = true;
            }
            Some(wallet::transparent_address_tx_ids_chunk::Body::Item(entry)) => {
                ensure!(saw_header, "history stream emitted an entry before header");
                entries.push(entry);
            }
            None => return Err(eyre!("history chunk missed its body")),
        }
    }
    ensure!(saw_header, "history stream omitted its header");
    Ok(entries)
}

async fn collect_paginated_history(
    clients: &mut NativeIndexClients,
    lock: TransparentLockHash,
    max_entries: u32,
) -> eyre::Result<Vec<wallet::TransparentAddressTxId>> {
    let mut collected = Vec::new();
    let mut cursor = Vec::new();
    loop {
        let page = collect_history(
            clients,
            wallet::TransparentAddressTxIdsInRangeRequest {
                address: Some(lock_lookup(lock)),
                start_height: 1,
                end_height: 3,
                max_entries,
                from_cursor: cursor,
            },
        )
        .await?;
        let next = page.last().map_or_default(|entry| entry.cursor.clone());
        collected.extend(page);
        if next.is_empty() {
            return Ok(collected);
        }
        cursor = next;
    }
}

fn strip_cursors(entries: &[wallet::TransparentAddressTxId]) -> Vec<(String, u32, u32, String)> {
    entries
        .iter()
        .map(|entry| {
            (
                entry.transaction_id.clone(),
                entry.block_height,
                entry.tx_index_in_block,
                entry.block_hash.clone(),
            )
        })
        .collect()
}

fn report_has_input(report: &ReadinessReport, input: ReadinessInput) -> bool {
    report
        .degraded
        .iter()
        .any(|dependency| dependency.input == input)
}

fn assert_pin_unavailable(status: &tonic::Status) -> eyre::Result<()> {
    ensure!(
        status.code() == Code::FailedPrecondition,
        "expected FailedPrecondition for displaced pin, got {status:?}"
    );
    ensure!(
        status
            .get_details_error_info()
            .map(|error_info| error_info.reason)
            == Some("CHAIN_EPOCH_PIN_UNAVAILABLE".to_owned()),
        "expected CHAIN_EPOCH_PIN_UNAVAILABLE in error details, got {status:?}"
    );
    Ok(())
}

fn balances_request(
    locks: &[TransparentLockHash],
    at_epoch_id: Option<u64>,
) -> wallet::TransparentAddressBalancesRequest {
    wallet::TransparentAddressBalancesRequest {
        addresses: locks.iter().copied().map(lock_lookup).collect(),
        at_epoch_id,
        at_visible_tip: None,
    }
}

fn lock_lookup(lock: TransparentLockHash) -> wallet::AddressLookup {
    wallet::AddressLookup {
        selector: Some(wallet::address_lookup::Selector::LockHash(
            lock.as_bytes().to_vec(),
        )),
    }
}

fn proto_outpoint(outpoint: TransparentOutPoint) -> chain::OutPoint {
    chain::OutPoint {
        transaction_id: encode_rpc_transaction_id_hex(outpoint.transaction_id),
        output_index: outpoint.output_index,
    }
}

fn primary_lock() -> TransparentLockHash {
    TransparentLockHash::of_script_pub_key(PRIMARY_SCRIPT)
}

fn secondary_lock() -> TransparentLockHash {
    TransparentLockHash::of_script_pub_key(SECONDARY_SCRIPT)
}

fn add_coinbase(chain: ChainFixture, block: &FixtureBlock, txid: TransactionId) -> ChainFixture {
    let raw = format!("wallet-index-coinbase-{}", block.height.value()).into_bytes();
    chain.with_transaction_rows(FixtureTransactionRows::coinbase(
        txid,
        block.height,
        block.hash,
        raw,
    ))
}

fn add_output_tx(
    chain: ChainFixture,
    block: &FixtureBlock,
    tx_index: u32,
    txid: TransactionId,
    script_pub_key: &[u8],
) -> ChainFixture {
    let raw = format!("wallet-index-tx-{}-{}", block.height.value(), tx_index).into_bytes();
    let updated = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
        txid,
        block.height,
        block.hash,
        tx_index,
        raw,
    ));
    updated.with_address_output_index(TransparentUnspentOutput::new(
        script_pub_key.to_vec(),
        TransparentOutPoint::new(txid, 0),
        OUTPUT_ZAT,
        block.height,
        block.hash,
    ))
}

fn txid(prefix: u8, index: u32) -> TransactionId {
    let mut bytes = [prefix; 32];
    bytes[28..].copy_from_slice(&index.to_be_bytes());
    TransactionId::from_bytes(bytes)
}

fn fixture_block(chain: &ChainFixture, height: u32) -> eyre::Result<FixtureBlock> {
    chain
        .block_at(BlockHeight::new(height))
        .cloned()
        .ok_or_else(|| eyre!("the fixture has no block at height {height}"))
}

async fn eventually<F, Fut>(description: &str, mut predicate: F) -> eyre::Result<()>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = eyre::Result<bool>>,
{
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if predicate().await? {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(eyre!("timed out waiting for {description}"));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
