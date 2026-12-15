#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use eyre::eyre;
use metrics_exporter_prometheus::PrometheusBuilder;
use tokio_stream::StreamExt as _;
use tonic::Request;
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockSelector, Network, RawTransactionBytes, ShieldedProtocol,
    SubtreeRootIndex, SubtreeRootRange, TransactionId, TransparentLockHash,
};
use zinder_proto::v1::chain::chain_index_server::ChainIndex as ChainIndexService;
use zinder_proto::v1::wallet::wallet_index_server::WalletIndex as WalletIndexService;
use zinder_proto::v1::{chain, wallet};
use zinder_query::{
    AdmittedIngestControl, MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES, NativeIndexGrpcAdapter,
    RocksDbCanonicalReader, RocksDbWalletReader, TransparentAddressTxIdsInRangeRequest,
    WalletEndpointMetadata, WalletQueryApi, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};
use zinder_store::{
    ChainEventStreamFamily, EventStreamStartPosition, RawBlobRetention, event_stream_start_message,
};
use zinder_testkit::NativeIndexClients;
use zinder_testkit::{
    ChainFixture, FixtureTransactionRows, IngestControlFixture, UNDECODABLE_TEST_BRANCH_ID,
    WalletServingStoreFixture, chain_mining_at_height_one, check_upgrade_park_refusal,
    sample_regtest_upgrade_activations,
};

const FIRST_CHAIN_EVENT_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn native_listener_counts_readiness_refusals_and_completed_ranges_once() -> eyre::Result<()> {
    use tokio::net::TcpListener;
    use zinder_runtime::{
        ClientAddressSource, Readiness, ReadinessState, SupervisedRuntime, WalletRpcMetricsLayer,
    };

    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let release = ReleaseAdapter::open().await?;
    let runtime = SupervisedRuntime::new(zinder_query::runtime::SERVICE.name);
    let readiness = Readiness::new(ReadinessState::starting());
    let stream_shutdown = tokio_util::sync::CancellationToken::new();
    let servers = release
        .adapter
        .with_shutdown(stream_shutdown.clone())
        .into_servers();
    let router = runtime.public_grpc_router_with_companion_and_transport(
        crate::common::native_listener_services(servers),
        ClientAddressSource::Connection,
        &readiness,
        |server| server.layer(WalletRpcMetricsLayer::NativeIndex),
    )?;
    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", incoming.local_addr()?);
    let server =
        tokio::spawn(router.serve_with_incoming_shutdown(incoming, runtime.grpc_server_shutdown()));
    let mut client = NativeIndexClients::connect(endpoint).await?;
    let baseline = handle.render();
    assert!(baseline.contains(r#"zinder_wallet_rpc_readiness_refusals_total{surface="native_index",method="CompactBlocksInRange"} 0"#), "{baseline}");
    let refused = client
        .chain
        .server_info(chain::ServerInfoRequest {})
        .await
        .err()
        .ok_or_else(|| eyre!("starting listener served ServerInfo"))?;
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    readiness.set(ReadinessState::ready(Some(2)));
    client
        .chain
        .server_info(chain::ServerInfoRequest {})
        .await?;
    let range = chain::CompactBlocksInRangeRequest {
        start_height: 1,
        end_height: 2,
        at_epoch_id: None,
        at_visible_tip: None,
        pool_types: Vec::new(),
    };
    let mut chunks = client
        .chain
        .compact_blocks_in_range(range.clone())
        .await?
        .into_inner();
    let mut received = 0;
    while chunks.message().await?.is_some() {
        received += 1;
    }
    assert_eq!(received, 3);
    compare_gate_and_stream_shutdown(&mut client, &readiness, &stream_shutdown, range).await?;
    drop(client);
    runtime.stopping().cancel();
    server.await??;
    let exposition = handle.render();
    for sample in [
        r#"zinder_wallet_rpc_requests_total{surface="native_index",method="ServerInfo",grpc_code="unavailable",error_class="SERVICE_NOT_READY"} 1"#,
        r#"zinder_wallet_rpc_requests_total{surface="native_index",method="ServerInfo",grpc_code="ok",error_class="none"} 1"#,
        r#"zinder_wallet_rpc_readiness_refusals_total{surface="native_index",method="ServerInfo"} 1"#,
        r#"zinder_wallet_rpc_requests_total{surface="native_index",method="CompactBlocksInRange",grpc_code="ok",error_class="none"} 1"#,
        r#"zinder_wallet_rpc_requests_total{surface="native_index",method="CompactBlocksInRange",grpc_code="unavailable",error_class="SERVICE_NOT_READY"} 2"#,
        r#"zinder_wallet_rpc_readiness_refusals_total{surface="native_index",method="CompactBlocksInRange"} 1"#,
        r#"zinder_wallet_rpc_block_range_blocks_sum{surface="native_index",method="CompactBlocksInRange",grpc_code="ok",error_class="none"} 2"#,
        r#"zinder_wallet_rpc_open_streams{surface="native_index",method="CompactBlocksInRange"} 0"#,
    ] {
        assert!(
            exposition.lines().any(|line| line == sample),
            "{sample}\n{exposition}"
        );
    }
    Ok(())
}

/// A native listener whose writer holds at an undecodable upgrade refuses only
/// the answers that depend on the chain tip.
///
/// Ranges, tree states, mined transactions, and requests pinned to a chain
/// epoch keep serving the held chain view. Unpinned tip reads, value pools at
/// the tip, mempool reads, and lookups of transactions the store does not
/// hold fail at once, naming the undecodable block.
#[tokio::test]
async fn native_listener_refuses_only_tip_answers_while_the_writer_holds_at_an_undecodable_upgrade()
-> eyre::Result<()> {
    use tokio::net::TcpListener;
    use zinder_proto::v1::ops::UpgradeNotDecodableDetail;
    use zinder_runtime::{
        ClientAddressSource, Readiness, ReadinessState, SupervisedRuntime, WalletRpcMetricsLayer,
    };

    let mined = TransactionId::from_bytes([0x5A; 32]);
    let release =
        ReleaseAdapter::open_over(chain_mining_at_height_one(RawBlobRetention::None, mined)?)
            .await?;
    let epoch = release
        .adapter_query
        .visible_tip_block(None)
        .await?
        .chain_epoch
        .id
        .value();
    let runtime = SupervisedRuntime::new(zinder_query::runtime::SERVICE.name);
    let park = UpgradeNotDecodableDetail {
        height: 3,
        consensus_branch_id: UNDECODABLE_TEST_BRANCH_ID,
        transaction_version: None,
    };
    let readiness = Readiness::new(ReadinessState::upgrade_not_decodable(park, Some(2)));
    let servers = release
        .adapter
        .with_traffic_readiness(readiness.clone())
        .into_servers();
    let router = runtime.public_grpc_router_with_companion_and_transport(
        crate::common::native_listener_services(servers),
        ClientAddressSource::Connection,
        &readiness,
        |server| server.layer(WalletRpcMetricsLayer::NativeIndex),
    )?;
    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", incoming.local_addr()?);
    let server =
        tokio::spawn(router.serve_with_incoming_shutdown(incoming, runtime.grpc_server_shutdown()));
    let mut client = NativeIndexClients::connect(endpoint).await?;

    held_chain_view_serves(&mut client, epoch, mined).await?;
    for refused in tip_answer_refusals(&mut client).await? {
        check_upgrade_park_refusal(&refused, 3)?;
    }
    drop(client);
    runtime.stopping().cancel();
    server.await??;
    Ok(())
}

/// An upgrade hold refuses tip answers but leaves the spend status of a
/// post-quantum coin served from the held chain view, with and without a
/// hold.
#[tokio::test]
async fn an_upgrade_hold_leaves_a_post_quantum_spend_status_served() -> eyre::Result<()> {
    use tokio::net::TcpListener;
    use zinder_core::TransparentOutPoint;
    use zinder_proto::{v1::ops::UpgradeNotDecodableDetail, wire::outpoint_message};
    use zinder_runtime::{
        ClientAddressSource, Readiness, ReadinessState, SupervisedRuntime, WalletRpcMetricsLayer,
    };

    let funding = TransactionId::from_bytes([0x30; 32]);
    let release = ReleaseAdapter::open_over(chain_funding_a_post_quantum_coin(funding)?).await?;
    let runtime = SupervisedRuntime::new(zinder_query::runtime::SERVICE.name);
    let park = UpgradeNotDecodableDetail {
        height: 3,
        consensus_branch_id: UNDECODABLE_TEST_BRANCH_ID,
        transaction_version: None,
    };
    let readiness = Readiness::new(ReadinessState::upgrade_not_decodable(park, Some(2)));
    let servers = release
        .adapter
        .with_traffic_readiness(readiness.clone())
        .into_servers();
    let router = runtime.public_grpc_router_with_companion_and_transport(
        crate::common::native_listener_services(servers),
        ClientAddressSource::Connection,
        &readiness,
        |server| server.layer(WalletRpcMetricsLayer::NativeIndex),
    )?;
    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", incoming.local_addr()?);
    let server =
        tokio::spawn(router.serve_with_incoming_shutdown(incoming, runtime.grpc_server_shutdown()));
    let mut client = NativeIndexClients::connect(endpoint).await?;
    let spend_status_request = wallet::TransparentOutpointSpendStatusRequest {
        outpoints: vec![outpoint_message(&TransparentOutPoint::new(funding, 0))],
        at_epoch_id: None,
        at_visible_tip: None,
    };

    for holding in [true, false] {
        let answered = client
            .wallet
            .transparent_outpoint_spend_status(spend_status_request.clone())
            .await?
            .into_inner();
        assert!(
            matches!(
                answered.entries.as_slice(),
                [wallet::TransparentOutpointSpendStatusEntry {
                    status: Some(
                        wallet::transparent_outpoint_spend_status_entry::Status::Unspent(_)
                    ),
                    ..
                }]
            ),
            "{answered:?}"
        );
        let tip = client
            .chain
            .visible_tip_block(chain::VisibleTipBlockRequest::default())
            .await;
        if holding {
            let refused_tip = tip
                .err()
                .ok_or_else(|| eyre!("a held writer's last block was served as the tip"))?;
            check_upgrade_park_refusal(&refused_tip, 3)?;
            readiness.set(ReadinessState::ready(Some(2)));
        } else {
            assert_eq!(
                tip?.into_inner()
                    .visible_tip_block
                    .map(|block| block.height),
                Some(2)
            );
        }
    }
    drop(client);
    runtime.stopping().cancel();
    server.await??;
    Ok(())
}

/// A two-block chain whose first block holds a version 7 transaction
/// `funding` with one post-quantum output.
fn chain_funding_a_post_quantum_coin(funding: TransactionId) -> eyre::Result<ChainFixture> {
    use zinder_core::{TransactionVersion, TransparentOutputFact};

    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let block = chain
        .block_at(BlockHeight::new(1))
        .cloned()
        .ok_or_else(|| eyre!("fixture must contain height 1"))?;
    let mut rows = FixtureTransactionRows::from_raw_transaction(
        funding,
        block.height,
        block.hash,
        0,
        b"post-quantum-funding".to_vec(),
    );
    rows.facts.public_facts.version = TransactionVersion::V7;
    rows.facts.public_facts.counts.transparent_output_count = 1;
    rows.facts.transparent_outputs = vec![TransparentOutputFact::post_quantum(
        0, 9_000, 1, 1, [0x5a; 32],
    )];
    Ok(chain.with_transaction_rows(rows))
}

/// Reads of the held chain view that a hold leaves serving: a range, a tree
/// state, a mined transaction, and requests pinned to chain epoch `epoch`.
async fn held_chain_view_serves(
    client: &mut NativeIndexClients<tonic::transport::Channel>,
    epoch: u64,
    mined: TransactionId,
) -> eyre::Result<()> {
    use zinder_core::wire::encode_rpc_transaction_id_hex;

    let mut chunks = client
        .chain
        .compact_blocks_in_range(chain::CompactBlocksInRangeRequest {
            start_height: 1,
            end_height: 2,
            at_epoch_id: None,
            at_visible_tip: None,
            pool_types: Vec::new(),
        })
        .await?
        .into_inner();
    let mut chunk_count = 0;
    while chunks.message().await?.is_some() {
        chunk_count += 1;
    }
    assert_eq!(chunk_count, 3);
    let tree_state = client
        .chain
        .tree_state_at_height(chain::TreeStateAtHeightRequest {
            height: 2,
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await?
        .into_inner();
    assert_eq!(tree_state.height, 2);
    client
        .chain
        .server_info(chain::ServerInfoRequest {})
        .await?;
    client
        .chain
        .transaction(chain::TransactionRequest {
            transaction_id: encode_rpc_transaction_id_hex(mined),
            at_epoch_id: None,
            at_visible_tip: None,
            status_only: false,
        })
        .await?;
    let pinned_tip = client
        .chain
        .visible_tip_block(chain::VisibleTipBlockRequest {
            at_epoch_id: Some(epoch),
            at_visible_tip: None,
        })
        .await?
        .into_inner();
    assert_eq!(
        pinned_tip.visible_tip_block.map(|block| block.height),
        Some(2)
    );
    client
        .chain
        .latest_tree_state_checkpoint(chain::LatestTreeStateCheckpointRequest {
            at_epoch_id: Some(epoch),
            at_visible_tip: None,
        })
        .await?;
    let pinned_absence = client
        .chain
        .transaction(chain::TransactionRequest {
            transaction_id: encode_rpc_transaction_id_hex(TransactionId::from_bytes([0x22; 32])),
            at_epoch_id: Some(epoch),
            at_visible_tip: None,
            status_only: false,
        })
        .await
        .err()
        .ok_or_else(|| eyre!("an absent transaction was found"))?;
    assert_eq!(
        pinned_absence.code(),
        tonic::Code::NotFound,
        "{pinned_absence:?}"
    );
    Ok(())
}

/// The refusals of every unpinned request whose answer depends on the chain
/// tip.
async fn tip_answer_refusals(
    client: &mut NativeIndexClients<tonic::transport::Channel>,
) -> eyre::Result<Vec<tonic::Status>> {
    use zinder_core::wire::encode_rpc_transaction_id_hex;

    let visible_tip = client
        .chain
        .visible_tip_block(chain::VisibleTipBlockRequest::default())
        .await
        .err()
        .ok_or_else(|| eyre!("a held writer's last block was served as the tip"))?;
    let latest_tree_state = client
        .chain
        .latest_tree_state_checkpoint(chain::LatestTreeStateCheckpointRequest::default())
        .await
        .err()
        .ok_or_else(|| eyre!("a held writer's last tree state was served as the tip's"))?;
    let pools = client
        .chain
        .chain_value_pools_at_tip(chain::ChainValuePoolsAtTipRequest {})
        .await
        .err()
        .ok_or_else(|| eyre!("a held writer's last value pools were served as the tip's"))?;
    let mempool = client
        .chain
        .mempool_snapshot(chain::MempoolSnapshotRequest::default())
        .await
        .err()
        .ok_or_else(|| eyre!("a held writer's mempool was served"))?;
    let unmined = client
        .chain
        .transaction(chain::TransactionRequest {
            transaction_id: encode_rpc_transaction_id_hex(TransactionId::from_bytes([0x22; 32])),
            at_epoch_id: None,
            at_visible_tip: None,
            status_only: false,
        })
        .await
        .err()
        .ok_or_else(|| eyre!("an unmined transaction lookup answered"))?;
    Ok(vec![
        visible_tip,
        latest_tree_state,
        pools,
        mempool,
        unmined,
    ])
}

async fn compare_gate_and_stream_shutdown(
    client: &mut NativeIndexClients<tonic::transport::Channel>,
    readiness: &zinder_runtime::Readiness,
    stream_shutdown: &tokio_util::sync::CancellationToken,
    range: chain::CompactBlocksInRangeRequest,
) -> eyre::Result<()> {
    use zinder_runtime::{ReadinessCause, ReadinessState};

    readiness.set(ReadinessState::not_ready(ReadinessCause::ShuttingDown));
    let refused = client
        .chain
        .compact_blocks_in_range(range.clone())
        .await
        .err()
        .ok_or_else(|| eyre!("closed gate served a range"))?;
    readiness.set(ReadinessState::ready(Some(2)));
    stream_shutdown.cancel();
    let mut admitted = client
        .chain
        .compact_blocks_in_range(range)
        .await?
        .into_inner();
    let ended = admitted
        .message()
        .await
        .err()
        .ok_or_else(|| eyre!("shutdown stream served a block"))?;
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    assert_eq!(ended.code(), refused.code());
    assert_eq!(ended.details(), refused.details());
    Ok(())
}

#[test]
fn release_native_reads_record_query_request_samples() -> eyre::Result<()> {
    let exposition = render_metrics_of(async {
        let release = ReleaseAdapter::open().await?;
        ChainIndexService::visible_tip_block(
            &release.adapter,
            Request::new(chain::VisibleTipBlockRequest::default()),
        )
        .await?;
        let past_tip = ChainIndexService::compact_blocks_in_range(
            &release.adapter,
            Request::new(chain::CompactBlocksInRangeRequest {
                start_height: 1,
                end_height: 1001,
                at_epoch_id: None,
                at_visible_tip: None,
                pool_types: Vec::new(),
            }),
        )
        .await;
        if past_tip.is_ok() {
            return Err(eyre!(
                "a compact block range past the visible tip was served"
            ));
        }
        Ok(())
    })?;

    assert_eq!(
        request_count(&exposition, "visible_tip_block", "ok", "none"),
        1,
        "{exposition}"
    );
    assert_eq!(
        request_count(
            &exposition,
            "compact_blocks_in_range",
            "error",
            "artifact_unavailable"
        ),
        1,
        "{exposition}"
    );
    assert!(
        exposition.contains("zinder_query_request_duration_seconds"),
        "{exposition}"
    );
    assert!(
        exposition.contains("zinder_query_compact_block_range_block_count"),
        "{exposition}"
    );
    Ok(())
}

#[test]
fn chain_event_streams_record_one_request_sample() -> eyre::Result<()> {
    let exposition = render_metrics_of(async {
        let release = ReleaseAdapter::open().await?;
        let mut events = ChainIndexService::chain_events(
            &release.adapter,
            Request::new(chain::ChainEventsRequest {
                start: Some(event_stream_start_message(
                    &EventStreamStartPosition::EarliestRetained,
                )),
                family: chain::ChainEventStreamFamily::Visible as i32,
            }),
        )
        .await?
        .into_inner();
        tokio::time::timeout(FIRST_CHAIN_EVENT_TIMEOUT, events.next())
            .await?
            .ok_or_else(|| eyre!("chain-event stream closed before its first event"))??;
        // Direct domain page reads belong to the stream the adapter records.
        release
            .adapter_query
            .chain_events(None, zinder_store::ChainEventStreamFamily::Visible)
            .await?;
        Ok(())
    })?;

    assert_eq!(
        request_count(&exposition, "chain_events", "ok", "none"),
        1,
        "{exposition}"
    );
    Ok(())
}

#[test]
fn shared_serving_query_records_validation_failures() -> eyre::Result<()> {
    let exposition = render_metrics_of(async {
        let (query, _store_fixture) = shared_serving_query()?;
        let inverted = query
            .compact_blocks_in_range_up_to(
                BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(1)),
                zinder_store::HeightOrder::Ascending,
                usize::MAX,
                None,
            )
            .await;
        if inverted.is_ok() {
            return Err(eyre!("inverted compact block range was served"));
        }
        query.compact_block_at(BlockHeight::new(1), None).await?;
        Ok(())
    })?;

    assert_eq!(
        request_count(
            &exposition,
            "compact_blocks_in_range",
            "error",
            "invalid_block_range"
        ),
        1,
        "{exposition}"
    );
    assert_eq!(
        request_count(&exposition, "compact_block_at", "ok", "none"),
        1,
        "{exposition}"
    );
    Ok(())
}

/// Operations that each `WalletServingQuery` request records exactly once.
const SERVING_QUERY_OPERATIONS: &[&str] = &[
    "network_upgrade_activations",
    "visible_tip_block",
    "settled_tip_block",
    "block_id_by_selector",
    "block_header_by_selector",
    "compact_block_at",
    "compact_blocks_in_range",
    "full_block_at",
    "full_blocks_in_range",
    "transaction_by_id",
    "transparent_addresses_unspent_outputs",
    "transparent_address_tx_ids_in_range",
    "transparent_address_balance",
    "tree_state_at",
    "latest_tree_state_checkpoint",
    "subtree_roots_in_range",
    "broadcast_transaction",
    "standard_fee",
];

#[test]
fn every_serving_query_request_records_exactly_one_sample() -> eyre::Result<()> {
    let exposition = render_metrics_of(async {
        let (query, _store_fixture) = shared_serving_query()?;
        request_every_block_read(&query).await;
        request_every_transaction_read(&query).await;
        request_every_transparent_read(&query).await;
        request_chain_event_reads(&query).await;
        Ok(())
    })?;

    for operation in SERVING_QUERY_OPERATIONS {
        assert_eq!(
            operation_count(&exposition, operation),
            1,
            "{operation} must record exactly one sample:\n{exposition}"
        );
    }
    for operation in ["chain_events", "resolve_chain_events_start"] {
        assert_eq!(
            operation_count(&exposition, operation),
            0,
            "the adapter stream records {operation}:\n{exposition}"
        );
    }
    assert_eq!(
        compact_block_range_sample_count(&exposition),
        1,
        "only compact_blocks_in_range samples its block count:\n{exposition}"
    );
    Ok(())
}

#[test]
fn an_idle_filtered_subscription_probes_each_quiet_commit_once() -> eyre::Result<()> {
    let exposition = render_metrics_of(async {
        let release = ReleaseAdapter::open().await?;
        let mut events = WalletIndexService::transparent_address_chain_events(
            &release.adapter,
            Request::new(wallet::TransparentAddressChainEventsRequest {
                start: Some(event_stream_start_message(
                    &EventStreamStartPosition::EarliestRetained,
                )),
                family: chain::ChainEventStreamFamily::Visible as i32,
                addresses: vec![wallet::AddressLookup {
                    selector: Some(wallet::address_lookup::Selector::Address(
                        "tmBsTi2xWTjUdEXnuTceL7fecEQKeWaPDJd".to_owned(),
                    )),
                }],
            }),
        )
        .await?
        .into_inner();
        // Observe several idle polls after the one quiet baseline commit.
        assert!(
            tokio::time::timeout(Duration::from_secs(1), events.next())
                .await
                .is_err()
        );
        Ok(())
    })?;
    assert_eq!(
        operation_count(&exposition, "transparent_address_tx_ids_in_range"),
        1
    );
    Ok(())
}

#[test]
fn transparent_address_balance_records_its_own_rejection() -> eyre::Result<()> {
    let exposition = render_metrics_of(async {
        let release = ReleaseAdapter::open().await?;
        let over_cap = (0..=MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES)
            .map(|index| {
                let mut script_hash = [0_u8; 32];
                script_hash[..4].copy_from_slice(&index.to_be_bytes());
                TransparentLockHash::from_bytes(script_hash)
            })
            .collect();
        if release
            .adapter_query
            .transparent_address_balance(over_cap, None)
            .await
            .is_ok()
        {
            return Err(eyre!("an over-cap balance request was served"));
        }
        Ok(())
    })?;

    assert_eq!(
        request_count(
            &exposition,
            "transparent_address_balance",
            "error",
            "transparent_balance_address_count_exceeded"
        ),
        1,
        "the domain read records its own rejection:\n{exposition}"
    );
    assert_eq!(
        operation_count(&exposition, "transparent_address_balance"),
        1,
        "{exposition}"
    );
    Ok(())
}

async fn request_every_block_read(query: &WalletServingQuery<()>) {
    let first = BlockHeight::new(1);
    let _ = query.network_upgrade_activations().await;
    let _ = query.visible_tip_block(None).await;
    let _ = query.settled_tip_block(None).await;
    let _ = query
        .block_id_by_selector(BlockSelector::Height(first), None)
        .await;
    let _ = query
        .block_header_by_selector(BlockSelector::Height(first), None)
        .await;
    let _ = query.compact_block_at(first, None).await;
    let _ = query
        .compact_blocks_in_range_up_to(
            BlockHeightRange::inclusive(first, first),
            zinder_store::HeightOrder::Ascending,
            usize::MAX,
            None,
        )
        .await;
    let _ = query.full_block_at(first, None).await;
    let _ = query
        .full_blocks_in_range(BlockHeightRange::inclusive(first, first), None)
        .await;
    let _ = query.tree_state_at(first, None).await;
    let _ = query.latest_tree_state_checkpoint(None).await;
    let _ = query
        .subtree_roots(
            SubtreeRootRange::new(
                ShieldedProtocol::Sapling,
                SubtreeRootIndex::new(0),
                NonZeroU32::MIN,
            ),
            None,
        )
        .await;
}

async fn request_every_transaction_read(query: &WalletServingQuery<()>) {
    let transaction_id = TransactionId::from_bytes([0x22; 32]);
    let _ = query.transaction(transaction_id, None, None).await;
    let _ = query
        .broadcast_transaction(RawTransactionBytes::new(vec![0x00]))
        .await;
    let _ = query.standard_fee().await;
}

async fn request_every_transparent_read(query: &WalletServingQuery<()>) {
    let lock_hash = TransparentLockHash::from_bytes([0x11; 32]);
    let _ = query
        .transparent_addresses_unspent_outputs(vec![lock_hash], BlockHeight::new(0), None)
        .await;
    let _ = query
        .transparent_address_tx_ids_in_range(
            TransparentAddressTxIdsInRangeRequest {
                lock_hash,
                start_height: BlockHeight::new(0),
                end_height: BlockHeight::new(2),
                max_entries: NonZeroU32::MIN,
                from_cursor: None,
            },
            None,
        )
        .await;
    let _ = query
        .transparent_address_balance(vec![lock_hash], None)
        .await;
}

async fn request_chain_event_reads(query: &WalletServingQuery<()>) {
    let _ = query
        .resolve_chain_events_start(
            EventStreamStartPosition::EarliestRetained,
            ChainEventStreamFamily::Visible,
        )
        .await;
    let _ = query
        .chain_events(None, ChainEventStreamFamily::Visible)
        .await;
}

/// Shared serving query over a two-block fixture, with the fixture that must
/// outlive it.
fn shared_serving_query() -> eyre::Result<(WalletServingQuery<()>, WalletServingStoreFixture)> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let mut store_fixture = WalletServingStoreFixture::from_chain(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(2),
        activations.as_ref(),
    )?;
    let (canonical, wallet) = store_fixture.take_readers()?;
    let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(
        WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?,
    )));
    Ok((query, store_fixture))
}

/// Release native adapter over the admitted serving query, with the fixtures
/// that must outlive it.
struct ReleaseAdapter {
    adapter: NativeIndexGrpcAdapter<WalletServingQuery<(), AdmittedIngestControl>>,
    adapter_query: WalletServingQuery<(), AdmittedIngestControl>,
    _store_fixture: WalletServingStoreFixture,
    _ingest_control_fixture: IngestControlFixture,
}

impl ReleaseAdapter {
    async fn open() -> eyre::Result<Self> {
        Self::open_over(ChainFixture::new(Network::ZcashRegtest).extend_blocks(2)).await
    }

    async fn open_over(chain: ChainFixture) -> eyre::Result<Self> {
        let activations = Arc::new(sample_regtest_upgrade_activations());
        let mut store_fixture =
            WalletServingStoreFixture::from_chain(&chain, activations.as_ref())?;
        let (canonical, wallet) = store_fixture.take_readers()?;
        let (ingest_control, ingest_control_fixture) =
            crate::common::admitted_ingest_control_fixture().await?;
        let query = WalletServingQuery::from_admitted_native_serving_pair(
            WalletServingPairSlot::new(Arc::new(WalletServingReadPair::new(
                Arc::new(RocksDbCanonicalReader::new(canonical)?),
                Arc::new(RocksDbWalletReader::new(wallet)),
            )?)),
            ingest_control,
        );
        Ok(Self {
            adapter: NativeIndexGrpcAdapter::new(query.clone(), WalletEndpointMetadata::default()),
            adapter_query: query,
            _store_fixture: store_fixture,
            _ingest_control_fixture: ingest_control_fixture,
        })
    }
}

/// Runs `scenario` on a current-thread runtime so every request outcome is
/// recorded on the thread that owns the local recorder.
fn render_metrics_of(
    scenario: impl std::future::Future<Output = eyre::Result<()>>,
) -> eyre::Result<String> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    metrics::with_local_recorder(&recorder, || runtime.block_on(scenario))?;
    Ok(handle.render())
}

fn request_count(exposition: &str, operation: &str, status: &str, error_class: &str) -> u64 {
    let labels = [
        format!("operation=\"{operation}\""),
        format!("status=\"{status}\""),
        format!("error_class=\"{error_class}\""),
    ];
    exposition
        .lines()
        .filter(|line| line.starts_with("zinder_query_request_total{"))
        .filter(|line| labels.iter().all(|label| line.contains(label.as_str())))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<u64>().ok())
        .sum()
}

fn operation_count(exposition: &str, operation: &str) -> u64 {
    let label = format!("operation=\"{operation}\"");
    exposition
        .lines()
        .filter(|line| line.starts_with("zinder_query_request_total{"))
        .filter(|line| line.contains(label.as_str()))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<u64>().ok())
        .sum()
}

/// Sums the sample count of the block-count summary. The exporter renders
/// that count without a second `_count` suffix, so the count line is the one
/// that is neither a quantile nor the sum.
fn compact_block_range_sample_count(exposition: &str) -> u64 {
    exposition
        .lines()
        .filter(|line| line.starts_with("zinder_query_compact_block_range_block_count"))
        .filter(|line| !line.contains("quantile=") && !line.contains("_sum{"))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<u64>().ok())
        .sum()
}
