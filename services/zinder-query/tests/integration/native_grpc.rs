#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::{net::SocketAddr, pin::Pin, time::Duration};

use eyre::eyre;
use tokio::net::TcpListener;
use tokio_stream::{Stream, StreamExt as _, wrappers::TcpListenerStream};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, Response, Status, transport::Server};
use tonic_types::StatusExt;
use zinder_core::wire::{encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex};
use zinder_core::{
    BlockHash, BlockHeight, ChainEpoch, ChainEpochId, MAX_SUBTREE_ROOTS_PER_REQUEST, Network,
    TransactionId,
};
use zinder_proto::capabilities::{
    CHAIN_BROADCAST_TRANSACTION_V1, CHAIN_EVENTS_CHAIN_V1, CHAIN_EVENTS_MEMPOOL_V3,
    CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1, CHAIN_READ_FULL_BLOCK_AT_V1,
    CHAIN_READ_TRANSACTION_BY_ID_V3, CHAIN_READ_TRANSACTION_BYTES_V1,
    CHAIN_READ_TRANSACTION_BYTES_V2, CHAIN_SNAPSHOT_MEMPOOL_V4,
    INGEST_CONTROL_CHAIN_VALUE_POOLS_AT_TIP_V1, INGEST_CONTROL_MEMPOOL_EVENTS_V3,
    INGEST_CONTROL_MEMPOOL_SNAPSHOT_V4, INGEST_CONTROL_MEMPOOL_TRANSACTION_V3,
    INGEST_CONTROL_SERVER_INFO_V1, INGEST_CONTROL_WRITER_STATUS_V1,
};
use zinder_proto::v1::chain::chain_index_server::ChainIndex as ChainIndexService;
use zinder_proto::v1::wallet::wallet_index_server::WalletIndex as WalletIndexService;
use zinder_proto::v1::{
    chain,
    ingest::{
        self, MempoolTransactionRequest, WriterPhase, WriterStatusRequest, WriterStatusResponse,
        ingest_control_server::{IngestControl, IngestControlServer},
    },
    ops, wallet,
};
use zinder_proto::wire::{TransactionAbsence, chain_coverage_from_message};
use zinder_query::{
    AdmittedIngestControl, DEFAULT_MAX_COMPACT_BLOCK_RANGE, IngestControlAdmissionError,
    NativeIndexGrpcAdapter, OrderedBroadcaster, RocksDbCanonicalReader, RocksDbWalletReader,
    WalletEndpointMetadata, WalletQueryApi, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};
use zinder_store::{
    EventStreamStartPosition, RawBlobRetention, StreamCursorTokenV1, event_stream_start_message,
};
use zinder_testkit::NativeIndexClients;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    MockTransactionBroadcaster, WalletServingStoreFixture, sample_regtest_upgrade_activations,
};

/// Operational upper bound used to prove that ingest-control establishment is finite without
/// exposing the implementation timeout as public API.
const TEST_ADVANCE_PAST_INGEST_CONTROL_REQUEST_BOUND: Duration = Duration::from_mins(1);

use crate::common::{
    native_serving_query_from, native_serving_query_over, with_unattested_freshness,
};

#[tokio::test]
async fn ingest_control_admission_accepts_exact_runtime_identity_and_capabilities()
-> eyre::Result<()> {
    let (ingest_control_addr, cancel, server_handle) =
        spawn_ingest_control_server(StaticIngestControl::new()).await?;

    let _admitted = AdmittedIngestControl::connect(
        &format!("http://{ingest_control_addr}"),
        None,
        Network::ZcashRegtest,
    )
    .await?;

    cancel.cancel();
    server_handle.await??;
    Ok(())
}

#[tokio::test]
async fn native_mempool_snapshot_forwards_typed_stale_status_unchanged() -> eyre::Result<()> {
    let stale_status = zinder_proto::status_for_reason(
        zinder_proto::v1::ops::ErrorReason::ChainEpochPinUnavailable,
        "requested chain epoch is no longer available",
    );
    let (adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_with_ingest_control(
            StaticIngestControl::new().with_mempool_snapshot_status(stale_status),
        )
        .await?;

    let status = ChainIndexService::mempool_snapshot(
        &adapter,
        Request::new(chain::MempoolSnapshotRequest {
            max_entries: 1,
            from_cursor: Vec::new(),
        }),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("typed stale snapshot status was not forwarded"))?;
    assert_eq!(status.code(), Code::FailedPrecondition);
    let status_details = status.get_error_details();
    let error_info = status_details
        .error_info()
        .ok_or_else(|| eyre!("typed stale snapshot omitted ErrorInfo"))?;
    assert_eq!(error_info.domain, zinder_proto::ZINDER_ERROR_DOMAIN);
    assert_eq!(
        error_info.reason,
        zinder_proto::v1::ops::ErrorReason::ChainEpochPinUnavailable.as_str_name()
    );

    cancel.cancel();
    server_task.await??;
    Ok(())
}

/// A writer whose live mempool is hydrating answers with `NODE_UNAVAILABLE`,
/// which query forwards instead of blaming an unreachable ingest control.
#[tokio::test]
async fn native_mempool_snapshot_forwards_a_writer_hydration_refusal_unchanged() -> eyre::Result<()>
{
    let hydrating = zinder_proto::status_for_reason(
        ops::ErrorReason::NodeUnavailable,
        "live mempool index is hydrating from an upstream snapshot",
    );
    let (adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_with_ingest_control(
            StaticIngestControl::new().with_mempool_snapshot_status(hydrating),
        )
        .await?;

    let status = ChainIndexService::mempool_snapshot(
        &adapter,
        Request::new(chain::MempoolSnapshotRequest {
            max_entries: 1,
            from_cursor: Vec::new(),
        }),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("a hydrating writer must refuse the snapshot"))?;
    assert_eq!(status.code(), Code::Unavailable);
    let status_details = status.get_error_details();
    let error_info = status_details
        .error_info()
        .ok_or_else(|| eyre!("the hydration refusal omitted ErrorInfo"))?;
    assert_eq!(error_info.domain, zinder_proto::ZINDER_ERROR_DOMAIN);
    assert_eq!(
        error_info.reason,
        ops::ErrorReason::NodeUnavailable.as_str_name()
    );
    assert!(!status.message().contains("ingest control is unreachable"));

    cancel.cancel();
    server_task.await??;
    Ok(())
}

#[tokio::test]
async fn mempool_calls_fail_with_upstream_unreachable_once_ingest_control_stops() -> eyre::Result<()>
{
    let (adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_with_ingest_control(
            StaticIngestControl::new().with_chain_value_pools(Ok(chain_value_pools_response())),
        )
        .await?;
    cancel.cancel();
    server_task.await??;

    let assert_upstream_unreachable = |operation: &str, status: &Status| -> eyre::Result<()> {
        assert_eq!(status.code(), Code::Unavailable, "{operation}: {status:?}");
        let error_details = status.get_error_details();
        let error_info = error_details
            .error_info()
            .ok_or_else(|| eyre!("{operation} omitted ErrorInfo: {status:?}"))?;
        assert_eq!(error_info.domain, zinder_proto::ZINDER_ERROR_DOMAIN);
        assert_eq!(
            error_info.reason,
            ops::ErrorReason::UpstreamUnreachable.as_str_name(),
            "{operation}: {status:?}"
        );
        Ok(())
    };

    let snapshot = ChainIndexService::mempool_snapshot(
        &adapter,
        Request::new(chain::MempoolSnapshotRequest {
            max_entries: 1,
            from_cursor: Vec::new(),
        }),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("mempool snapshot succeeded without ingest control"))?;
    assert_upstream_unreachable("MempoolSnapshot", &snapshot)?;

    let events = ChainIndexService::mempool_events(
        &adapter,
        Request::new(chain::MempoolEventsRequest { start: None }),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("mempool events opened without ingest control"))?;
    assert_upstream_unreachable("MempoolEvents", &events)?;

    let unmined = transaction_status(&adapter, TransactionId::from_bytes([0x48; 32]), None).await?;
    assert_upstream_unreachable("Transaction", &unmined)?;

    let value_pools = ChainIndexService::chain_value_pools_at_tip(
        &adapter,
        Request::new(chain::ChainValuePoolsAtTipRequest {}),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("value pools answered without ingest control"))?;
    assert_upstream_unreachable("ChainValuePoolsAtTip", &value_pools)?;
    Ok(())
}

#[tokio::test]
async fn chain_value_pools_at_tip_forwards_the_writer_answer() -> eyre::Result<()> {
    let ingest_control =
        StaticIngestControl::new().with_chain_value_pools(Ok(chain_value_pools_response()));
    let (adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_with_ingest_control(ingest_control.clone()).await?;

    let server_info =
        ChainIndexService::server_info(&adapter, Request::new(chain::ServerInfoRequest {}))
            .await?
            .into_inner()
            .info
            .ok_or_else(|| eyre!("missing ServerInfo"))?;
    assert!(has_capability(
        &server_info,
        CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1
    ));

    let response = ChainIndexService::chain_value_pools_at_tip(
        &adapter,
        Request::new(chain::ChainValuePoolsAtTipRequest {}),
    )
    .await?
    .into_inner();
    assert_eq!(response, chain_value_pools_response());
    assert_eq!(ingest_control.chain_value_pools_call_count(), 1);

    cancel.cancel();
    server_task.await??;
    Ok(())
}

/// The writer's views carry no coverage. Query states its own on a writer
/// answer at an epoch its reader has admitted, and none on a newer one.
#[tokio::test]
async fn writer_answers_state_coverage_only_at_an_admitted_epoch() -> eyre::Result<()> {
    let ingest_control =
        StaticIngestControl::new().with_chain_value_pools(Ok(chain_value_pools_response()));
    let (adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_with_ingest_control(ingest_control.clone()).await?;
    let value_pools_view = || async {
        ChainIndexService::chain_value_pools_at_tip(
            &adapter,
            Request::new(chain::ChainValuePoolsAtTipRequest {}),
        )
        .await
        .map(|response| response.into_inner().chain_view)
    };

    let ahead_of_reader = value_pools_view()
        .await?
        .ok_or_else(|| eyre!("value pools answer omitted its chain view"))?;
    assert_eq!(ahead_of_reader.coverage, None);

    let reader_view = ChainIndexService::visible_tip_block(
        &adapter,
        Request::new(chain::VisibleTipBlockRequest::default()),
    )
    .await?
    .into_inner()
    .chain_view
    .ok_or_else(|| eyre!("visible tip answer omitted its chain view"))?;
    assert!(reader_view.coverage.is_some(), "{reader_view:?}");
    ingest_control.set_chain_value_pools(Ok(chain::ChainValuePoolsAtTipResponse {
        chain_view: Some(chain::ChainView {
            coverage: None,
            ..reader_view.clone()
        }),
        ..chain_value_pools_response()
    }));
    assert_eq!(value_pools_view().await?, Some(reader_view));

    cancel.cancel();
    server_task.await??;
    Ok(())
}

/// A writer whose node is unavailable refuses with `NODE_UNAVAILABLE`, which
/// query forwards instead of blaming an unreachable ingest control.
#[tokio::test]
async fn chain_value_pools_at_tip_forwards_a_typed_writer_refusal_unchanged() -> eyre::Result<()> {
    let node_unavailable = zinder_proto::status_for_reason(
        ops::ErrorReason::NodeUnavailable,
        "upstream node is unavailable",
    );
    let (adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_with_ingest_control(
            StaticIngestControl::new().with_chain_value_pools(Err(node_unavailable)),
        )
        .await?;

    let status = ChainIndexService::chain_value_pools_at_tip(
        &adapter,
        Request::new(chain::ChainValuePoolsAtTipRequest {}),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("a writer refusal must reach the caller"))?;
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(
        error_reason(&status),
        Some(ops::ErrorReason::NodeUnavailable)
    );

    cancel.cancel();
    server_task.await??;
    Ok(())
}

/// Ingest control omits the capability when its node does not report value
/// pools. Query then neither advertises the method nor contacts the writer.
#[tokio::test]
async fn chain_value_pools_at_tip_is_unadvertised_and_refused_without_writer_support()
-> eyre::Result<()> {
    let ingest_control = StaticIngestControl::new();
    let (adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_with_ingest_control(ingest_control.clone()).await?;

    let server_info =
        ChainIndexService::server_info(&adapter, Request::new(chain::ServerInfoRequest {}))
            .await?
            .into_inner()
            .info
            .ok_or_else(|| eyre!("missing ServerInfo"))?;
    assert!(!has_capability(
        &server_info,
        CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1
    ));
    assert_chain_value_pools_capability_refusal(&adapter).await?;
    assert_eq!(ingest_control.chain_value_pools_call_count(), 0);

    cancel.cancel();
    server_task.await??;
    Ok(())
}

/// A storage-only query has no ingest control to forward through.
#[tokio::test]
async fn chain_value_pools_at_tip_is_unadvertised_and_refused_without_ingest_control()
-> eyre::Result<()> {
    let (query, _store_fixture) = crate::common::serving_query_over(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(1),
    )?;
    assert!(
        !query
            .native_endpoint_capabilities()
            .contains(CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1)
    );
    let adapter = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default());
    assert_chain_value_pools_capability_refusal(&adapter).await
}

async fn assert_chain_value_pools_capability_refusal(
    adapter: &impl ChainIndexService,
) -> eyre::Result<()> {
    let status = ChainIndexService::chain_value_pools_at_tip(
        adapter,
        Request::new(chain::ChainValuePoolsAtTipRequest {}),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("an unadvertised value-pool read succeeded"))?;
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(
        error_reason(&status),
        Some(ops::ErrorReason::EndpointCapabilityUnavailable)
    );
    assert!(
        status
            .message()
            .contains(CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1),
        "the refusal names the capability: {status:?}"
    );
    Ok(())
}

#[tokio::test]
async fn ingest_control_admission_rejects_a_different_service_identity() -> eyre::Result<()> {
    let ingest_control = StaticIngestControl::new().with_service_name("not-zinder-ingest");
    let (ingest_control_addr, cancel, server_handle) =
        spawn_ingest_control_server(ingest_control).await?;

    let outcome = AdmittedIngestControl::connect(
        &format!("http://{ingest_control_addr}"),
        None,
        Network::ZcashRegtest,
    )
    .await;

    assert!(matches!(
        outcome,
        Err(IngestControlAdmissionError::ServiceNameMismatch { .. })
    ));
    cancel.cancel();
    server_handle.await??;
    Ok(())
}

#[tokio::test]
async fn ingest_control_admission_rejects_missing_identity_payload() -> eyre::Result<()> {
    let (ingest_control_addr, cancel, server_handle) =
        spawn_ingest_control_server(StaticIngestControl::new().without_server_info()).await?;

    let outcome = AdmittedIngestControl::connect(
        &format!("http://{ingest_control_addr}"),
        None,
        Network::ZcashRegtest,
    )
    .await;

    assert!(matches!(
        outcome,
        Err(IngestControlAdmissionError::ServerInfoMissing)
    ));
    cancel.cancel();
    server_handle.await??;
    Ok(())
}

#[tokio::test]
async fn ingest_control_admission_rejects_a_different_network() -> eyre::Result<()> {
    let ingest_control = StaticIngestControl::new().with_network("zcash-testnet");
    let (ingest_control_addr, cancel, server_handle) =
        spawn_ingest_control_server(ingest_control).await?;

    let outcome = AdmittedIngestControl::connect(
        &format!("http://{ingest_control_addr}"),
        None,
        Network::ZcashRegtest,
    )
    .await;

    assert!(matches!(
        outcome,
        Err(IngestControlAdmissionError::NetworkMismatch { .. })
    ));
    cancel.cancel();
    server_handle.await??;
    Ok(())
}

#[tokio::test]
async fn ingest_control_admission_rejects_a_different_contract_revision() -> eyre::Result<()> {
    for revision in [12, zinder_proto::CONTRACT_REVISION + 1] {
        let ingest_control = StaticIngestControl::new().with_contract_revision(revision);
        let (ingest_control_addr, cancel, server_handle) =
            spawn_ingest_control_server(ingest_control).await?;

        let outcome = AdmittedIngestControl::connect(
            &format!("http://{ingest_control_addr}"),
            None,
            Network::ZcashRegtest,
        )
        .await;

        assert!(matches!(
            outcome,
            Err(IngestControlAdmissionError::ContractRevisionMismatch {
                expected: zinder_proto::CONTRACT_REVISION,
                actual,
            }) if actual == revision
        ));
        cancel.cancel();
        server_handle.await??;
    }
    Ok(())
}

#[tokio::test]
async fn ingest_control_admission_reports_each_missing_required_capability() -> eyre::Result<()> {
    for missing_capability in [
        INGEST_CONTROL_SERVER_INFO_V1,
        INGEST_CONTROL_WRITER_STATUS_V1,
        INGEST_CONTROL_MEMPOOL_SNAPSHOT_V4,
        INGEST_CONTROL_MEMPOOL_TRANSACTION_V3,
        INGEST_CONTROL_MEMPOOL_EVENTS_V3,
    ] {
        let ingest_control = StaticIngestControl::new().without_capability(missing_capability);
        let (ingest_control_addr, cancel, server_handle) =
            spawn_ingest_control_server(ingest_control).await?;

        let outcome = AdmittedIngestControl::connect(
            &format!("http://{ingest_control_addr}"),
            None,
            Network::ZcashRegtest,
        )
        .await;

        assert!(matches!(
            outcome,
            Err(IngestControlAdmissionError::CapabilitiesMissing { missing })
                if missing == [missing_capability]
        ));
        cancel.cancel();
        server_handle.await??;
    }
    Ok(())
}

#[tokio::test]
async fn ingest_control_admission_reports_transport_failure() {
    let outcome =
        AdmittedIngestControl::connect("http://127.0.0.1:1", None, Network::ZcashRegtest).await;

    assert!(matches!(
        outcome,
        Err(IngestControlAdmissionError::Connect(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn ingest_control_admission_gives_up_on_a_dial_that_never_completes() -> eyre::Result<()> {
    // The listener's backlog accepts the TCP connection, but nothing answers
    // the TLS handshake.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("https://{}", listener.local_addr()?);

    let outcome = tokio::time::timeout(
        zinder_runtime::DEFAULT_ZINDER_GRPC_CONNECT_TIMEOUT + Duration::from_secs(1),
        AdmittedIngestControl::connect(&endpoint, None, Network::ZcashRegtest),
    )
    .await?;

    assert!(matches!(
        outcome,
        Err(IngestControlAdmissionError::Connect(
            zinder_runtime::BearerTokenConnectError::ConnectTimeout { .. }
        ))
    ));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn ingest_control_admission_gives_up_on_a_peer_that_never_speaks_http2() -> eyre::Result<()> {
    // The peer accepts the connection but never sends a frame, so only the
    // wait for its first frame ends the dial.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let peer = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let _held = stream;
                std::future::pending::<()>().await;
            });
        }
    });

    let outcome = tokio::time::timeout(
        zinder_runtime::DEFAULT_ZINDER_GRPC_CONNECT_TIMEOUT + Duration::from_secs(1),
        AdmittedIngestControl::connect(&endpoint, None, Network::ZcashRegtest),
    )
    .await?;
    peer.abort();

    assert!(matches!(
        outcome,
        Err(IngestControlAdmissionError::Connect(
            zinder_runtime::BearerTokenConnectError::ConnectTimeout { .. }
        ))
    ));
    Ok(())
}

#[tokio::test]
async fn native_grpc_service_returns_wallet_reads_from_stored_artifacts() -> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let (wallet_query, _store_fixture, _ingest_control_fixture) =
        native_serving_query_over(&chain).await?;
    let expected_compact_block = wallet_query
        .compact_block_at(zinder_core::BlockHeight::new(1), None)
        .await?;
    let grpc_adapter = NativeIndexGrpcAdapter::new(wallet_query, WalletEndpointMetadata::default());
    let grpc_responses = read_wallet_grpc_responses(&grpc_adapter).await?;

    assert_wallet_grpc_response_epochs(
        &grpc_responses,
        expected_compact_block.chain_epoch.id.value(),
    );
    assert_eq!(
        grpc_responses
            .visible_tip_block
            .visible_tip_block
            .ok_or_else(|| eyre!("missing latest block"))?
            .height,
        1
    );
    assert_eq!(
        grpc_responses.compact_block_range,
        vec![zinder_proto::wire::compact_block_message(
            &expected_compact_block.compact_block
        )]
    );
    assert_eq!(grpc_responses.latest_tree_state_checkpoint.height, 1);
    assert_eq!(
        grpc_responses.latest_tree_state_checkpoint.payload_bytes,
        br#"{"sapling":{"commitments":{"finalState":"000000"}}}"#
    );
    assert!(
        grpc_responses.subtree_roots.subtree_roots.is_empty(),
        "a chain without completed Sapling subtrees serves an empty root range"
    );
    assert!(
        grpc_responses
            .network_upgrade_activations
            .activations
            .iter()
            .any(|activation| activation.name == "NU6.2")
    );

    Ok(())
}

/// A wide compact-block range is bounded only by retained history, while a
/// nullifier range keeps the bounded width.
#[tokio::test]
async fn native_grpc_range_width_follows_the_wide_range_capability() -> eyre::Result<()> {
    let (grpc_adapter, _store_fixture, _ingest_control_fixture) = native_adapter().await?;
    let over_limit = DEFAULT_MAX_COMPACT_BLOCK_RANGE.get().saturating_add(1);
    let capabilities =
        ChainIndexService::server_info(&grpc_adapter, Request::new(chain::ServerInfoRequest {}))
            .await?
            .into_inner()
            .info
            .and_then(|info| info.common)
            .ok_or_else(|| eyre!("missing server descriptor"))?
            .capabilities;
    assert!(capabilities.iter().any(|capability| capability
        == zinder_proto::capabilities::CHAIN_READ_WIDE_COMPACT_BLOCK_RANGE_V1));

    let past_tip = match ChainIndexService::compact_blocks_in_range(
        &grpc_adapter,
        Request::new(chain::CompactBlocksInRangeRequest {
            start_height: 1,
            end_height: over_limit,
            at_epoch_id: None,
            at_visible_tip: None,
            pool_types: Vec::new(),
        }),
    )
    .await
    {
        Ok(_response) => return Err(eyre!("a range past the visible tip was served")),
        Err(status) => status,
    };
    assert_eq!(past_tip.code(), Code::NotFound);
    assert_eq!(
        past_tip
            .get_error_details()
            .error_info()
            .map(|error| error.reason.clone()),
        Some(
            ops::ErrorReason::ArtifactUnavailable
                .as_str_name()
                .to_owned()
        )
    );

    let too_wide = match ChainIndexService::compact_nullifiers_in_range(
        &grpc_adapter,
        Request::new(chain::CompactNullifiersInRangeRequest {
            start_height: 1,
            end_height: over_limit,
            at_epoch_id: None,
            at_visible_tip: None,
            pool_types: Vec::new(),
        }),
    )
    .await
    {
        Ok(_response) => return Err(eyre!("an over-limit nullifier range was served")),
        Err(status) => status,
    };
    assert_eq!(too_wide.code(), Code::InvalidArgument);
    assert_eq!(
        too_wide
            .get_error_details()
            .error_info()
            .map(|error| error.reason.clone()),
        Some(
            ops::ErrorReason::BlockRangeTooLarge
                .as_str_name()
                .to_owned()
        )
    );

    Ok(())
}

#[tokio::test]
async fn native_grpc_service_rejects_oversized_subtree_root_range() -> eyre::Result<()> {
    let (grpc_adapter, _store_fixture, _ingest_control_fixture) = native_adapter().await?;
    let requested = MAX_SUBTREE_ROOTS_PER_REQUEST.saturating_add(1);

    let status = match ChainIndexService::subtree_roots(
        &grpc_adapter,
        Request::new(chain::SubtreeRootsRequest {
            shielded_protocol: chain::ShieldedProtocol::Sapling as i32,
            start_index: 0,
            max_entries: requested,
            at_epoch_id: None,
            at_visible_tip: None,
        }),
    )
    .await
    {
        Ok(response) => {
            return Err(eyre!("expected subtree-root range error, got {response:?}"));
        }
        Err(status) => status,
    };
    let details = status.get_error_details();
    let reason = details
        .error_info()
        .map(|error_info| error_info.reason.as_str());
    let violation = details
        .bad_request()
        .and_then(|bad_request| bad_request.field_violations.first());

    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason, Some("SUBTREE_ROOT_RANGE_TOO_LARGE"));
    assert!(matches!(
        violation,
        Some(violation)
            if violation.field == "max_entries"
                && violation.description.contains("maximum is 1024")
    ));
    assert!(status.message().contains("maximum 1024"));
    Ok(())
}

#[tokio::test]
async fn native_grpc_service_maps_missing_artifacts_to_not_found() -> eyre::Result<()> {
    let (grpc_adapter, _store_fixture, _ingest_control_fixture) = native_adapter().await?;

    let tree_state_status = match ChainIndexService::tree_state_at_height(
        &grpc_adapter,
        Request::new(chain::TreeStateAtHeightRequest {
            height: 99,
            at_epoch_id: None,
            at_visible_tip: None,
        }),
    )
    .await
    {
        Ok(response) => return Err(eyre!("expected tree-state error, got {response:?}")),
        Err(status) => status,
    };
    let missing_block_status = match ChainIndexService::compact_block(
        &grpc_adapter,
        Request::new(chain::CompactBlockRequest {
            height: 99,
            at_epoch_id: None,
            at_visible_tip: None,
        }),
    )
    .await
    {
        Ok(response) => return Err(eyre!("expected compact-block error, got {response:?}")),
        Err(status) => status,
    };

    assert_eq!(tree_state_status.code(), Code::NotFound);
    assert_eq!(missing_block_status.code(), Code::NotFound);

    Ok(())
}

#[tokio::test]
async fn transaction_rejects_conflicting_pins_on_both_lookup_modes() -> eyre::Result<()> {
    let (adapter, _store, _ingest) = native_adapter().await?;
    let epoch = visible_chain_epoch(&adapter).await?;
    for status_only in [false, true] {
        let failure = ChainIndexService::transaction(
            &adapter,
            Request::new(chain::TransactionRequest {
                transaction_id: encode_rpc_transaction_id_hex(TransactionId::from_bytes(
                    [0x45; 32],
                )),
                at_epoch_id: Some(epoch.id.value() + 1),
                at_visible_tip: Some(chain::BlockTip {
                    height: epoch.visible_tip_height.value(),
                    hash: encode_rpc_block_hash_hex(epoch.visible_tip_hash),
                }),
                status_only,
            }),
        )
        .await
        .err()
        .ok_or_else(|| eyre!("conflicting pins were accepted"))?;
        assert_eq!(
            error_reason(&failure),
            Some(ops::ErrorReason::ChainEpochPinUnavailable)
        );
    }
    Ok(())
}

#[tokio::test]
async fn pinned_transaction_miss_is_a_proven_canonical_absence() -> eyre::Result<()> {
    let (grpc_adapter, _store_fixture, _ingest_control_fixture) = native_adapter().await?;
    let chain_epoch_id = visible_chain_epoch(&grpc_adapter).await?.id;
    let requested_transaction_id = TransactionId::from_bytes([0x45; 32]);

    // A pinned lookup never consults the mempool, so it proves a canonical
    // absence at that epoch and says the mempool was not searched.
    let pinned = transaction_status(
        &grpc_adapter,
        requested_transaction_id,
        Some(chain_epoch_id),
    )
    .await?;
    let absence = TransactionAbsence::from_status(&pinned)?
        .ok_or_else(|| eyre!("pinned canonical miss was not a typed absence: {pinned:?}"))?;
    assert_eq!(pinned.code(), Code::NotFound);
    assert_eq!(absence.chain_epoch_id, chain_epoch_id);
    assert!(!absence.covers_mempool);

    Ok(())
}

#[tokio::test]
async fn transaction_absence_requires_a_mempool_miss_at_the_same_epoch() -> eyre::Result<()> {
    let ingest_control = StaticIngestControl::new();
    let mempool_miss = ingest_control.clone();
    let (adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_with_ingest_control(ingest_control).await?;
    let chain_epoch = visible_chain_epoch(&adapter).await?;
    let missing_transaction_id = TransactionId::from_bytes([0x46; 32]);

    // A mempool miss at the replica's epoch completes a proven absence.
    mempool_miss.set_mempool_transaction_miss(
        TransactionAbsence::at_epoch(chain_epoch, true).into_status("not in the test mempool"),
    );
    let proven = transaction_status(&adapter, missing_transaction_id, None).await?;
    assert_eq!(
        TransactionAbsence::from_status(&proven)?,
        Some(TransactionAbsence::at_epoch(chain_epoch, true))
    );

    // A writer at another epoch, ahead because this replica lags or behind
    // because the writer restarted, describes a different chain than the
    // canonical read. The transaction may have moved between the two views, so
    // the lookup fails and names the writer's epoch.
    for writer_epoch_id in [chain_epoch.id.value() + 1, chain_epoch.id.value() - 1] {
        let writer_epoch = ChainEpoch {
            id: ChainEpochId::new(writer_epoch_id),
            ..chain_epoch
        };
        mempool_miss.set_mempool_transaction_miss(
            TransactionAbsence::at_epoch(writer_epoch, true).into_status("not in the test mempool"),
        );
        let mismatched = transaction_status(&adapter, missing_transaction_id, None).await?;
        assert_eq!(mismatched.code(), Code::NotFound);
        assert_eq!(
            error_reason(&mismatched),
            Some(ops::ErrorReason::ChainEpochMissing)
        );
        assert_eq!(
            mismatched
                .get_error_details()
                .resource_info()
                .map(|resource| resource.resource_name.clone()),
            Some(format!("chain_epoch:{writer_epoch_id}"))
        );
        assert_eq!(TransactionAbsence::from_status(&mismatched)?, None);
    }

    // A writer that answers without the typed absence keeps the ambiguous
    // legacy shape rather than becoming an absence.
    mempool_miss.set_mempool_transaction_miss(Status::not_found("legacy mempool miss"));
    let legacy = transaction_status(&adapter, missing_transaction_id, None).await?;
    assert_eq!(legacy.code(), Code::NotFound);
    assert_eq!(
        error_reason(&legacy),
        Some(ops::ErrorReason::ArtifactUnavailable)
    );
    assert!(legacy.get_error_details().resource_info().is_none());

    // An unavailable mempool view is an error, never an absence.
    mempool_miss.set_mempool_transaction_miss(Status::unavailable("mempool is hydrating"));
    let unavailable = transaction_status(&adapter, missing_transaction_id, None).await?;
    assert_eq!(unavailable.code(), Code::Unavailable);
    assert_eq!(TransactionAbsence::from_status(&unavailable)?, None);

    cancel.cancel();
    server_task.await??;
    Ok(())
}

/// A checkpointed store cannot prove a transaction absent, but a pending
/// transaction needs no such proof.
#[tokio::test]
async fn history_floor_miss_still_reports_a_pending_transaction() -> eyre::Result<()> {
    let pending_transaction_id = TransactionId::from_bytes([0x47; 32]);
    let unknown_transaction_id = TransactionId::from_bytes([0x48; 32]);
    let ingest_control = StaticIngestControl::new().with_mempool_transaction_response(
        in_mempool_status_response(pending_transaction_id, vec![0x04, 0x05]),
    );
    let mempool = ingest_control.clone();
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_history_floor(BlockHeight::new(2)),
        &sample_regtest_upgrade_activations(),
    )?;
    let (adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_over(writer.into_serving_store_fixture()?, ingest_control).await?;
    let chain_epoch_id = visible_chain_epoch(&adapter).await?.id;
    let first_available_height = BlockHeight::new(3);

    // An unpinned lookup reports a pending transaction from the mempool.
    let pending = ChainIndexService::transaction(
        &adapter,
        Request::new(chain::TransactionRequest {
            transaction_id: encode_rpc_transaction_id_hex(pending_transaction_id),
            at_epoch_id: None,
            at_visible_tip: None,
            status_only: false,
        }),
    )
    .await?
    .into_inner();
    assert_eq!(
        in_mempool_transaction_id(&pending),
        Some(encode_rpc_transaction_id_hex(pending_transaction_id).as_str())
    );

    // A mempool miss leaves the history floor standing, because the
    // transaction may be mined below it.
    let unknown = transaction_status(&adapter, unknown_transaction_id, None).await?;
    assert_history_floor(&unknown, first_available_height)?;
    assert_eq!(mempool.mempool_transaction_call_count(), 2);

    // A pinned lookup is a canonical read and never consults the mempool.
    let pinned = transaction_status(&adapter, pending_transaction_id, Some(chain_epoch_id)).await?;
    assert_history_floor(&pinned, first_available_height)?;
    assert_eq!(mempool.mempool_transaction_call_count(), 2);

    // A transient mempool failure keeps its own status, so a retry can still
    // find the transaction pending.
    mempool.set_mempool_transaction_miss(Status::unavailable("mempool is hydrating"));
    let unavailable = transaction_status(&adapter, unknown_transaction_id, None).await?;
    assert_eq!(unavailable.code(), Code::Unavailable);

    cancel.cancel();
    server_task.await??;
    Ok(())
}

/// A store without transaction bodies answers a canonical miss from the
/// mempool and never calls its node.
///
/// A pending hit and a same-epoch absence answer the same whether the node is
/// unreachable, behind the served tip, or on another chain, and an
/// epoch-pinned lookup stays a canonical read.
#[tokio::test]
async fn lean_wallet_transaction_miss_answers_from_the_mempool_without_the_node() -> eyre::Result<()>
{
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(1);
    let schedule = one_upgrade_per_height()?;
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let (canonical, wallet) = store_fixture.take_readers()?;
    let pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let chain_epoch = pair.chain_epoch();
    let ingest_control = StaticIngestControl::new()
        .with_mempool_transaction_response(in_mempool_status_response(MISS_PENDING, vec![0x04]));
    ingest_control.set_mempool_transaction_miss(
        TransactionAbsence::at_epoch(chain_epoch, true).into_status("not in the test mempool"),
    );
    let mempool = ingest_control.clone();
    let (ingest_control_addr, cancel, server_task) =
        spawn_ingest_control_server(ingest_control).await?;

    let unreachable = JsonRpcTestServer::start([])?;
    let unreachable_url = unreachable.url();
    drop(unreachable);
    let behind =
        JsonRpcTestServer::start([method("getblockhash")
            .reply_with(|_| RpcReply::error("block height not in best chain"))])?;
    let forked = verifiable_node(&schedule, zinder_core::BlockHash::from_bytes([0xdd; 32]))?;
    for (state, node_url) in [
        ("unreachable", unreachable_url),
        ("behind", behind.url()),
        ("forked", forked.url()),
    ] {
        let admitted = AdmittedIngestControl::connect(
            &format!("http://{ingest_control_addr}"),
            None,
            Network::ZcashRegtest,
        )
        .await?;
        let source = zinder_source::ZebraJsonRpcSource::new(
            Network::ZcashRegtest,
            node_url,
            zinder_source::NodeAuth::None,
            Duration::from_secs(2),
        )?;
        let query = WalletServingQuery::from_admitted_native_serving_pair(
            WalletServingPairSlot::new(Arc::clone(&pair)),
            admitted,
        )
        .with_node_broadcast(Some(OrderedBroadcaster::new(source, [])))
        .with_verified_cold_transactions(zinder_query::ForwardedReadLimit::default());
        assert!(query.has_verified_cold_tx_source());
        let adapter = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default());
        assert_miss_answers_from_the_mempool(&adapter, &mempool, chain_epoch, state).await?;
    }
    assert!(behind.requests()?.is_empty());
    assert!(forked.requests()?.is_empty());

    cancel.cancel();
    server_task.await??;
    Ok(())
}

const MISS_PENDING: TransactionId = TransactionId::from_bytes([0x48; 32]);
const MISS_ABSENT: TransactionId = TransactionId::from_bytes([0x49; 32]);

/// Asserts that `adapter` answers [`MISS_PENDING`] and [`MISS_ABSENT`] from
/// the mempool at `chain_epoch`, and a pinned lookup from the canonical view.
async fn assert_miss_answers_from_the_mempool<Q>(
    adapter: &NativeIndexGrpcAdapter<Q>,
    mempool: &StaticIngestControl,
    chain_epoch: ChainEpoch,
    state: &str,
) -> eyre::Result<()>
where
    NativeIndexGrpcAdapter<Q>: ChainIndexService + WalletIndexService,
{
    let (pending, missing) = (MISS_PENDING, MISS_ABSENT);
    let calls = mempool.mempool_transaction_call_count();

    let found = ChainIndexService::transaction(
        adapter,
        Request::new(chain::TransactionRequest {
            transaction_id: encode_rpc_transaction_id_hex(pending),
            at_epoch_id: None,
            at_visible_tip: None,
            status_only: false,
        }),
    )
    .await?
    .into_inner();
    assert_eq!(
        in_mempool_transaction_id(&found),
        Some(encode_rpc_transaction_id_hex(pending).as_str()),
        "{state}"
    );
    let absent = transaction_status(adapter, missing, None).await?;
    assert_eq!(
        TransactionAbsence::from_status(&absent)?,
        Some(TransactionAbsence::at_epoch(chain_epoch, true)),
        "{state}: {absent:?}"
    );
    assert_eq!(
        mempool.mempool_transaction_call_count(),
        calls + 2,
        "{state}"
    );

    // A pinned lookup consults neither the mempool nor the node.
    let pinned = transaction_status(adapter, missing, Some(chain_epoch.id)).await?;
    assert_eq!(
        TransactionAbsence::from_status(&pinned)?,
        Some(TransactionAbsence::at_epoch(chain_epoch, false)),
        "{state}"
    );
    assert_eq!(
        mempool.mempool_transaction_call_count(),
        calls + 2,
        "{state}"
    );
    let status_only = ChainIndexService::transaction(
        adapter,
        Request::new(chain::TransactionRequest {
            transaction_id: encode_rpc_transaction_id_hex(pending),
            at_epoch_id: None,
            at_visible_tip: Some(chain::BlockTip {
                height: chain_epoch.visible_tip_height.value(),
                hash: encode_rpc_block_hash_hex(chain_epoch.visible_tip_hash),
            }),
            status_only: true,
        }),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("pinned lookup returned a mempool match"))?;
    assert_eq!(
        TransactionAbsence::from_status(&status_only)?,
        Some(TransactionAbsence::at_epoch(chain_epoch, false))
    );
    assert_eq!(mempool.mempool_transaction_call_count(), calls + 2);
    Ok(())
}

/// A lean store advertises transaction bytes only while its node is a
/// verified archive.
///
/// The capability follows each re-evaluation: it appears once the node
/// verifies against the served chain and reports archive storage, and goes
/// away when the node starts pruning, contradicts itself, or stops
/// answering. The store keeps forwarding body reads throughout.
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one scenario walks the node through archive, pruned, contradictory, unreported, and stopped states in order"
)]
async fn lean_wallet_advertises_transaction_bytes_only_while_its_node_is_a_verified_archive()
-> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(1);
    let tip = chain
        .blocks()
        .last()
        .ok_or_else(|| eyre!("missing fixture tip"))?;
    let schedule = one_upgrade_per_height()?;
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let storage = Arc::new(parking_lot::Mutex::new(
        serde_json::json!({"blocks": 1, "pruned": false}),
    ));
    let node = verifiable_node_with_storage(&schedule, tip.hash, Arc::clone(&storage))?;
    let (canonical, wallet) = store_fixture.take_readers()?;
    let pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let (ingest_control_addr, cancel, server_task) =
        spawn_ingest_control_server(StaticIngestControl::new()).await?;
    let admitted = AdmittedIngestControl::connect(
        &format!("http://{ingest_control_addr}"),
        None,
        Network::ZcashRegtest,
    )
    .await?;
    let source = zinder_source::ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        node.url(),
        zinder_source::NodeAuth::None,
        Duration::from_secs(2),
    )?;
    let query = WalletServingQuery::from_admitted_native_serving_pair(
        WalletServingPairSlot::new(pair),
        admitted,
    )
    .with_node_broadcast(Some(OrderedBroadcaster::new(source, [])))
    .with_verified_cold_transactions(zinder_query::ForwardedReadLimit::default());
    let advertised = |query: &WalletServingQuery<_, _>| {
        query
            .native_endpoint_capabilities()
            .contains(CHAIN_READ_TRANSACTION_BYTES_V2)
    };
    let adapter = NativeIndexGrpcAdapter::new(query.clone(), WalletEndpointMetadata::default());
    let served = || async {
        let info =
            ChainIndexService::server_info(&adapter, Request::new(chain::ServerInfoRequest {}))
                .await?
                .into_inner()
                .info
                .ok_or_else(|| eyre!("ServerInfo omitted its descriptor"))?;
        Ok::<_, eyre::Report>(has_capability(&info, CHAIN_READ_TRANSACTION_BYTES_V2))
    };

    assert!(query.has_verified_cold_tx_source());
    assert!(!advertised(&query), "advertised before any evidence");
    assert!(!served().await?);
    assert!(query.refresh_transaction_byte_evidence().await);
    assert!(advertised(&query));
    assert!(served().await?, "ServerInfo kept its startup capabilities");
    assert!(
        !query
            .native_endpoint_capabilities()
            .contains(CHAIN_READ_TRANSACTION_BYTES_V1),
        "a node-backed store advertised the lifetime promise"
    );
    for (pruned_storage, reason) in [
        (
            serde_json::json!({"blocks": 1, "pruned": true, "pruneheight": 0}),
            "pruned",
        ),
        (
            serde_json::json!({"blocks": 1, "pruned": false, "pruneheight": 0}),
            "contradictory",
        ),
        (serde_json::json!({"blocks": 1}), "unreported"),
    ] {
        *storage.lock() = pruned_storage;
        assert!(!query.refresh_transaction_byte_evidence().await, "{reason}");
        assert!(!advertised(&query), "{reason}");
        *storage.lock() = serde_json::json!({"blocks": 1, "pruned": false});
        assert!(query.refresh_transaction_byte_evidence().await, "{reason}");
        assert!(advertised(&query), "{reason}");
    }
    drop(node);
    assert!(!query.refresh_transaction_byte_evidence().await);
    assert!(
        !advertised(&query),
        "advertised after the node stopped answering"
    );
    assert!(!served().await?);

    cancel.cancel();
    server_task.await??;
    Ok(())
}

/// [`verifiable_node`] whose `getblockchaininfo` also carries the storage
/// fields `storage` holds when it answers.
fn verifiable_node_with_storage(
    schedule: &zinder_core::NetworkUpgradeActivations,
    tip_hash: zinder_core::BlockHash,
    storage: Arc<parking_lot::Mutex<serde_json::Value>>,
) -> eyre::Result<zinder_testkit::JsonRpcTestServer> {
    use zinder_core::wire::encode_branch_id_hex;
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let upgrades: serde_json::Map<String, serde_json::Value> = schedule
        .activations()
        .iter()
        .map(|activation| {
            (
                encode_branch_id_hex(activation.branch_id),
                serde_json::json!({
                    "name": activation.name,
                    "activationheight": activation.activation_height.value(),
                    "status": "active",
                }),
            )
        })
        .collect();
    JsonRpcTestServer::start([
        method("rpc.discover").reply_with(|_| {
            RpcReply::result(serde_json::json!({
                "openrpc": "1.3.2",
                "methods": [{"name": "rpc.discover"}, {"name": "sendrawtransaction"}],
            }))
        }),
        method("getblockchaininfo").reply_with(move |_| {
            let mut blockchain_info = serde_json::json!({ "upgrades": upgrades });
            if let (Some(fields), Some(storage)) =
                (blockchain_info.as_object_mut(), storage.lock().as_object())
            {
                fields.extend(storage.clone());
            }
            RpcReply::result(blockchain_info)
        }),
        method("getblockhash").reply_with(move |_| {
            RpcReply::result(serde_json::json!(encode_rpc_block_hash_hex(tip_hash)))
        }),
    ])
}

/// An unpinned lookup below the history floor of a lean store consults the
/// mempool without its node, so a stopped node leaves the history-floor
/// answer intact.
#[tokio::test]
async fn lean_wallet_history_floor_miss_consults_the_mempool_without_the_node() -> eyre::Result<()>
{
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(3);
    let tip = chain
        .blocks()
        .last()
        .ok_or_else(|| eyre!("missing fixture tip"))?;
    let schedule = one_upgrade_per_height()?;
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_history_floor(BlockHeight::new(2)),
        &schedule,
    )?;
    let mut store_fixture = writer.into_serving_store_fixture()?;
    let node = verifiable_node(&schedule, tip.hash)?;
    let (canonical, wallet) = store_fixture.take_readers()?;
    let pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let ingest_control = StaticIngestControl::new();
    let mempool = ingest_control.clone();
    let (ingest_control_addr, cancel, server_task) =
        spawn_ingest_control_server(ingest_control).await?;
    let admitted = AdmittedIngestControl::connect(
        &format!("http://{ingest_control_addr}"),
        None,
        Network::ZcashRegtest,
    )
    .await?;
    let source = zinder_source::ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        node.url(),
        zinder_source::NodeAuth::None,
        Duration::from_secs(2),
    )?;
    let query = WalletServingQuery::from_admitted_native_serving_pair(
        WalletServingPairSlot::new(pair),
        admitted,
    )
    .with_node_broadcast(Some(OrderedBroadcaster::new(source, [])))
    .with_verified_cold_transactions(zinder_query::ForwardedReadLimit::default());
    let adapter = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default());
    let unknown = TransactionId::from_bytes([0x4a; 32]);
    let chain_epoch_id = visible_chain_epoch(&adapter).await?.id;

    drop(node);
    let below_floor = transaction_status(&adapter, unknown, None).await?;
    assert_eq!(mempool.mempool_transaction_call_count(), 1);
    let pinned = transaction_status(&adapter, unknown, Some(chain_epoch_id)).await?;
    assert_eq!(mempool.mempool_transaction_call_count(), 1);
    assert_ne!(below_floor.code(), Code::Unavailable, "{below_floor:?}");
    assert_eq!(
        (below_floor.code(), below_floor.message()),
        (pinned.code(), pinned.message())
    );

    cancel.cancel();
    server_task.await??;
    Ok(())
}

/// A status-only lookup answers a transaction whose body the node dropped.
///
/// The node refuses the body as a pruned node does. The status-only answer
/// is the mined location without bytes, and the same lookup without the
/// selector is unchanged and still fails with `TRANSACTION_BODY_UNAVAILABLE`.
#[tokio::test]
async fn status_only_lookup_answers_a_located_transaction_without_its_body() -> eyre::Result<()> {
    use zinder_testkit::{RpcReply, method};

    let mined_id = TransactionId::from_bytes([0x5b; 32]);
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(1);
    let tip = chain
        .blocks()
        .last()
        .cloned()
        .ok_or_else(|| eyre!("missing fixture tip"))?;
    let chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
        mined_id,
        tip.height,
        tip.hash,
        0,
        b"pruned-body".to_vec(),
    ));
    let schedule = one_upgrade_per_height()?;
    let mut store_fixture = WalletServingStoreFixture::from_chain(&chain, &schedule)?;
    let node = verifiable_node_with(
        &schedule,
        tip.hash,
        [method("getrawtransaction").reply_with(|_| {
            RpcReply::error_with_code(-5, "No such mempool or main chain transaction")
        })],
    )?;
    let (canonical, wallet) = store_fixture.take_readers()?;
    let pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let chain_epoch = pair.chain_epoch();
    let (ingest_control_addr, cancel, server_task) =
        spawn_ingest_control_server(StaticIngestControl::new()).await?;
    let admitted = AdmittedIngestControl::connect(
        &format!("http://{ingest_control_addr}"),
        None,
        Network::ZcashRegtest,
    )
    .await?;
    let source = zinder_source::ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        node.url(),
        zinder_source::NodeAuth::None,
        Duration::from_secs(2),
    )?;
    let query = WalletServingQuery::from_admitted_native_serving_pair(
        WalletServingPairSlot::new(pair),
        admitted,
    )
    .with_node_broadcast(Some(OrderedBroadcaster::new(source, [])))
    .with_verified_cold_transactions(zinder_query::ForwardedReadLimit::default());
    assert!(
        query
            .native_endpoint_capabilities()
            .contains(zinder_proto::capabilities::CHAIN_READ_TRANSACTION_STATUS_V1)
    );
    let adapter = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default());

    for at_epoch_id in [None, Some(chain_epoch.id)] {
        let full = transaction_status(&adapter, mined_id, at_epoch_id).await?;
        assert_eq!(full.code(), Code::Unavailable, "{full:?}");
        assert_eq!(
            error_reason(&full),
            Some(ops::ErrorReason::TransactionBodyUnavailable)
        );

        assert_status_only_mined(&adapter, mined_id, at_epoch_id, &tip).await?;
    }

    cancel.cancel();
    server_task.await??;
    Ok(())
}

/// Asserts that a status-only lookup of `transaction_id` answers the mined
/// arm at `block`, position 0, with chain context and without bytes.
async fn assert_status_only_mined<Q>(
    adapter: &NativeIndexGrpcAdapter<Q>,
    transaction_id: TransactionId,
    at_epoch_id: Option<ChainEpochId>,
    block: &zinder_testkit::FixtureBlock,
) -> eyre::Result<()>
where
    NativeIndexGrpcAdapter<Q>: ChainIndexService + WalletIndexService,
{
    let response = ChainIndexService::transaction(
        adapter,
        Request::new(chain::TransactionRequest {
            transaction_id: encode_rpc_transaction_id_hex(transaction_id),
            at_epoch_id: at_epoch_id.map(ChainEpochId::value),
            at_visible_tip: None,
            status_only: true,
        }),
    )
    .await?
    .into_inner();
    let Some(chain::transaction_location::Location::Mined(mined)) =
        response.location.and_then(|location| location.location)
    else {
        return Err(eyre!("a status-only lookup must answer the mined arm"));
    };
    let location = mined
        .location
        .ok_or_else(|| eyre!("the mined arm must carry its location"))?;
    assert_eq!(location.block_height, block.height.value());
    assert_eq!(location.block_hash, encode_rpc_block_hash_hex(block.hash));
    assert_eq!(location.tx_index_in_block, 0);
    assert!(mined.chain_context.is_some());
    assert_eq!(mined.raw_transaction_bytes, None);
    Ok(())
}

fn one_upgrade_per_height() -> eyre::Result<zinder_core::NetworkUpgradeActivations> {
    Ok(zinder_core::NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        sample_regtest_upgrade_activations()
            .activations()
            .iter()
            .zip(1..)
            .map(
                |(activation, height)| zinder_core::NetworkUpgradeActivation {
                    activation_height: BlockHeight::new(height),
                    ..activation.clone()
                },
            )
            .collect(),
    )?)
}

/// A node double that passes served-tip verification for a pair serving
/// `schedule` with `tip_hash` at its tip.
fn verifiable_node(
    schedule: &zinder_core::NetworkUpgradeActivations,
    tip_hash: zinder_core::BlockHash,
) -> eyre::Result<zinder_testkit::JsonRpcTestServer> {
    verifiable_node_with(schedule, tip_hash, [])
}

/// [`verifiable_node`] that also answers the `extra` methods.
fn verifiable_node_with(
    schedule: &zinder_core::NetworkUpgradeActivations,
    tip_hash: zinder_core::BlockHash,
    extra: impl IntoIterator<Item = zinder_testkit::JsonRpcStub>,
) -> eyre::Result<zinder_testkit::JsonRpcTestServer> {
    use zinder_core::wire::encode_branch_id_hex;
    use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

    let upgrades: serde_json::Map<String, serde_json::Value> = schedule
        .activations()
        .iter()
        .map(|activation| {
            (
                encode_branch_id_hex(activation.branch_id),
                serde_json::json!({
                    "name": activation.name,
                    "activationheight": activation.activation_height.value(),
                    "status": "active",
                }),
            )
        })
        .collect();
    JsonRpcTestServer::start(
        [
            method("rpc.discover").reply_with(|_| {
                RpcReply::result(serde_json::json!({
                    "openrpc": "1.3.2",
                    "methods": [{"name": "rpc.discover"}, {"name": "sendrawtransaction"}],
                }))
            }),
            method("getblockchaininfo")
                .reply_with(move |_| RpcReply::result(serde_json::json!({ "upgrades": upgrades }))),
            method("getblockhash").reply_with(move |_| {
                RpcReply::result(serde_json::json!(encode_rpc_block_hash_hex(tip_hash)))
            }),
        ]
        .into_iter()
        .chain(extra),
    )
}

fn assert_history_floor(status: &Status, first_available_height: BlockHeight) -> eyre::Result<()> {
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(
        error_reason(status),
        Some(ops::ErrorReason::CanonicalHistoryUnavailable)
    );
    assert_eq!(
        zinder_proto::wire::canonical_history_first_available_height(status)?,
        Some(first_available_height)
    );
    assert_eq!(TransactionAbsence::from_status(status)?, None);
    Ok(())
}

async fn transaction_status<Q>(
    adapter: &NativeIndexGrpcAdapter<Q>,
    transaction_id: TransactionId,
    at_epoch_id: Option<ChainEpochId>,
) -> eyre::Result<Status>
where
    NativeIndexGrpcAdapter<Q>: ChainIndexService + WalletIndexService,
{
    match ChainIndexService::transaction(
        adapter,
        Request::new(chain::TransactionRequest {
            transaction_id: encode_rpc_transaction_id_hex(transaction_id),
            at_epoch_id: at_epoch_id.map(ChainEpochId::value),
            at_visible_tip: None,
            status_only: false,
        }),
    )
    .await
    {
        Ok(response) => Err(eyre!(
            "expected a transaction status error, got {response:?}"
        )),
        Err(status) => Ok(status),
    }
}

async fn visible_chain_epoch<Q>(adapter: &NativeIndexGrpcAdapter<Q>) -> eyre::Result<ChainEpoch>
where
    NativeIndexGrpcAdapter<Q>: ChainIndexService + WalletIndexService,
{
    let chain_epoch = ChainIndexService::visible_tip_block(
        adapter,
        Request::new(chain::VisibleTipBlockRequest::default()),
    )
    .await?
    .into_inner()
    .chain_view
    .and_then(|chain_view| chain_view.chain_epoch)
    .ok_or_else(|| eyre!("visible tip response omitted its chain epoch"))?;
    Ok(zinder_proto::wire::chain_epoch_from_message(chain_epoch)?)
}

fn error_reason(status: &Status) -> Option<ops::ErrorReason> {
    status
        .get_error_details()
        .error_info()
        .and_then(|error_info| ops::ErrorReason::from_str_name(&error_info.reason))
}

#[tokio::test]
async fn chain_events_survive_upgrade_holds_but_observe_reorg_halts_between_polls()
-> eyre::Result<()> {
    use zinder_runtime::{Readiness, ReadinessState};
    use zinder_testkit::UNDECODABLE_TEST_BRANCH_ID;

    let (adapter, _store, _ingest) = native_adapter().await?;
    let readiness = Readiness::new(ReadinessState::ready(Some(1)));
    let adapter = adapter.with_traffic_readiness(readiness.clone());
    let mut events = ChainIndexService::chain_events(
        &adapter,
        Request::new(chain::ChainEventsRequest {
            start: Some(event_stream_start_message(
                &EventStreamStartPosition::EarliestRetained,
            )),
            family: chain::ChainEventStreamFamily::Visible as i32,
        }),
    )
    .await?
    .into_inner();

    readiness.set(ReadinessState::upgrade_not_decodable(
        ops::UpgradeNotDecodableDetail {
            height: 2,
            consensus_branch_id: UNDECODABLE_TEST_BRANCH_ID,
            transaction_version: None,
        },
        Some(1),
    ));
    let first = events
        .next()
        .await
        .ok_or_else(|| eyre!("missing retained event"))??;
    assert_eq!(first.event_sequence, 1);

    readiness.set(ReadinessState::reorg_window_exceeded(
        1_001,
        1_000,
        Some(1_000),
        Some(1),
    ));
    readiness.set(ReadinessState::ready(Some(1)));
    let status = tokio::time::timeout(Duration::from_secs(5), events.next())
        .await?
        .and_then(Result::err)
        .ok_or_else(|| eyre!("chain event stream missed the writer halt"))?;
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_native_error_reason(&status, ops::ErrorReason::ReorgWindowExceeded)?;
    assert!(events.next().await.is_none());
    assert_ne!(earliest_chain_event_cursor(&adapter).await?, [] as [u8; 0]);
    Ok(())
}

/// A halt that clears between polls still ends an open `FollowBlocks` stream.
#[tokio::test]
async fn follow_blocks_survives_upgrade_holds_but_ends_on_reorg_halts() -> eyre::Result<()> {
    use zinder_runtime::{Readiness, ReadinessState};
    use zinder_testkit::UNDECODABLE_TEST_BRANCH_ID;

    let (adapter, _store, _ingest) = native_adapter().await?;
    let readiness = Readiness::new(ReadinessState::ready(Some(1)));
    let adapter = adapter
        .with_follow_idle_interval(Duration::from_millis(50))
        .with_traffic_readiness(readiness.clone());
    let mut open = follow_blocks_from_height_one(&adapter).await?;
    next_follow_step(&mut open).await?;

    readiness.set(ReadinessState::upgrade_not_decodable(
        ops::UpgradeNotDecodableDetail {
            height: 2,
            consensus_branch_id: UNDECODABLE_TEST_BRANCH_ID,
            transaction_version: None,
        },
        Some(1),
    ));
    next_follow_step(&mut open).await?;

    readiness.set(ReadinessState::reorg_window_exceeded(
        1_001,
        1_000,
        Some(1_000),
        Some(1),
    ));
    let opened_during_halt = follow_blocks_from_height_one(&adapter).await?;
    readiness.set(ReadinessState::ready(Some(1)));
    for mut ended in [open, opened_during_halt] {
        let status = tokio::time::timeout(Duration::from_secs(5), ended.next())
            .await?
            .and_then(Result::err)
            .ok_or_else(|| eyre!("a follow stream missed the writer halt"))?;
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_native_error_reason(&status, ops::ErrorReason::ReorgWindowExceeded)?;
        assert!(ended.next().await.is_none());
    }

    let mut recovered = follow_blocks_from_height_one(&adapter).await?;
    next_follow_step(&mut recovered).await?;
    Ok(())
}

type FollowSteps = Pin<Box<dyn Stream<Item = Result<chain::FollowBlocksStep, Status>> + Send>>;

/// Opens a visible-family `FollowBlocks` stream on the adapter, past the
/// listener's traffic gate.
async fn follow_blocks_from_height_one(
    adapter: &NativeServingAdapter,
) -> eyre::Result<FollowSteps> {
    Ok(ChainIndexService::follow_blocks(
        adapter,
        Request::new(chain::FollowBlocksRequest {
            start: Some(chain::follow_blocks_request::Start::FromHeight(1)),
            family: chain::ChainEventStreamFamily::Visible as i32,
        }),
    )
    .await?
    .into_inner())
}

/// Requires the stream's next item to be a step rather than its end.
async fn next_follow_step(steps: &mut FollowSteps) -> eyre::Result<chain::FollowBlocksStep> {
    Ok(tokio::time::timeout(Duration::from_secs(5), steps.next())
        .await?
        .ok_or_else(|| eyre!("the follow stream ended"))??)
}

#[tokio::test]
async fn native_grpc_service_streams_chain_events_from_the_store() -> eyre::Result<()> {
    let (grpc_adapter, _store_fixture, _ingest_control_fixture) = native_adapter().await?;

    let mut event_stream = ChainIndexService::chain_events(
        &grpc_adapter,
        Request::new(chain::ChainEventsRequest {
            start: Some(event_stream_start_message(
                &EventStreamStartPosition::EarliestRetained,
            )),
            family: chain::ChainEventStreamFamily::Visible as i32,
        }),
    )
    .await?
    .into_inner();
    let first_event = event_stream
        .next()
        .await
        .ok_or_else(|| eyre!("chain-events stream closed before first event"))??;

    assert_eq!(first_event.event_sequence, 1);
    let chain_view = first_event
        .chain_view
        .ok_or_else(|| eyre!("missing chain view"))?;
    assert_eq!(
        chain_view
            .chain_epoch
            .ok_or_else(|| eyre!("missing chain epoch"))?
            .chain_epoch_id,
        1
    );
    let coverage = chain_coverage_from_message(
        &chain_view
            .coverage
            .ok_or_else(|| eyre!("the envelope states no coverage"))?,
    )?;
    assert_eq!(coverage.sealed_tip(), None);
    assert_eq!(coverage.visible_event_floor(), Some(1));
    assert!(matches!(
        first_event.event,
        Some(chain::chain_event_envelope::Event::ChainCommitted(committed))
            if committed.committed.as_ref().is_some_and(|inner| {
                inner.start_height == 1 && inner.end_height == 1
            })
    ));
    assert_ne!(first_event.cursor, [] as [u8; 0]);

    Ok(())
}

/// A cursor whose next event was pruned from the canonical store expires.
///
/// The cursor is taken from a serving pair before the writer prunes; a pair
/// admitted after the prune reports it expired with the new retention floor.
#[tokio::test]
async fn native_grpc_service_expires_pruned_chain_event_cursors() -> eyre::Result<()> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(1)),
        &sample_regtest_upgrade_activations(),
    )?;
    writer.append_live_block(&chain)?;
    writer.append_live_block(&chain)?;
    let (before_prune, _before_prune_store, _before_prune_ingest_control) =
        native_serving_query_from(writer.serving_store_fixture()?).await?;
    let first_cursor = earliest_chain_event_cursor(&NativeIndexGrpcAdapter::new(
        before_prune,
        WalletEndpointMetadata::default(),
    ))
    .await?;

    let retention = writer.prune_canonical_events_before(3)?;
    assert_eq!(retention.oldest_retained_sequence, 3);
    let (after_prune, _after_prune_store, _after_prune_ingest_control) =
        native_serving_query_from(writer.serving_store_fixture()?).await?;
    let grpc_adapter = NativeIndexGrpcAdapter::new(after_prune, WalletEndpointMetadata::default());
    let request = Request::new(chain::ChainEventsRequest {
        start: Some(event_stream_start_message(
            &EventStreamStartPosition::AfterCursor(StreamCursorTokenV1::from_bytes(first_cursor)),
        )),
        family: chain::ChainEventStreamFamily::Visible as i32,
    });
    let status = match ChainIndexService::chain_events(&grpc_adapter, request).await {
        Err(status) => status,
        Ok(response) => match response.into_inner().next().await {
            Some(Err(status)) => status,
            Some(Ok(event)) => return Err(eyre!("expected cursor expiry, got event {event:?}")),
            None => return Err(eyre!("chain-events stream closed before cursor error")),
        },
    };
    let details = status.get_error_details();
    let violation = details
        .precondition_failure()
        .and_then(|failure| failure.violations.first())
        .cloned();

    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(
        matches!(
            &violation,
            Some(violation)
                if violation.r#type == "CHAIN_EVENT_CURSOR_EXPIRED"
                    && violation.subject == "chain_event:1"
                    && violation.description.contains('3')
        ),
        "unexpected cursor-expiry violation: {violation:?}"
    );

    Ok(())
}

/// Returns the cursor of the first event retained by the adapter's store.
async fn earliest_chain_event_cursor(grpc_adapter: &NativeServingAdapter) -> eyre::Result<Vec<u8>> {
    let mut event_stream = ChainIndexService::chain_events(
        grpc_adapter,
        Request::new(chain::ChainEventsRequest {
            start: Some(event_stream_start_message(
                &EventStreamStartPosition::EarliestRetained,
            )),
            family: chain::ChainEventStreamFamily::Visible as i32,
        }),
    )
    .await?
    .into_inner();
    let first_event = event_stream
        .next()
        .await
        .ok_or_else(|| eyre!("chain-events stream closed before the first event"))??;
    assert_eq!(first_event.event_sequence, 1);
    Ok(first_event.cursor)
}

#[tokio::test]
async fn native_grpc_service_rejects_unset_event_stream_start() -> eyre::Result<()> {
    let (grpc_adapter, _store_fixture, _ingest_control_fixture) = native_adapter().await?;

    for start in [None, Some(chain::EventStreamStart { position: None })] {
        let status = match ChainIndexService::chain_events(
            &grpc_adapter,
            Request::new(chain::ChainEventsRequest {
                start,
                family: chain::ChainEventStreamFamily::Visible as i32,
            }),
        )
        .await
        {
            Ok(_response) => return Err(eyre!("expected unset-start rejection")),
            Err(status) => status,
        };
        assert_eq!(status.code(), Code::InvalidArgument);
    }

    Ok(())
}

#[tokio::test]
async fn native_grpc_service_honors_request_epoch_pin() -> eyre::Result<()> {
    let (grpc_adapter, _store_fixture, _ingest_control_fixture) = native_adapter().await?;
    let current_epoch_id = 1;

    let response = ChainIndexService::visible_tip_block(
        &grpc_adapter,
        Request::new(chain::VisibleTipBlockRequest {
            at_epoch_id: Some(current_epoch_id),
            at_visible_tip: None,
        }),
    )
    .await?
    .into_inner();
    let response_epoch = response
        .chain_view
        .clone()
        .and_then(|chain_view| chain_view.chain_epoch)
        .ok_or_else(|| eyre!("missing response chain epoch"))?;
    let visible_tip_block = response
        .visible_tip_block
        .ok_or_else(|| eyre!("missing latest block"))?;
    assert_eq!(response_epoch.chain_epoch_id, current_epoch_id);
    assert_eq!(visible_tip_block.height, 1);

    let unavailable = ChainIndexService::visible_tip_block(
        &grpc_adapter,
        Request::new(chain::VisibleTipBlockRequest {
            at_epoch_id: Some(current_epoch_id + 1),
            at_visible_tip: None,
        }),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("a pin to a non-current epoch must fail closed"))?;
    assert_eq!(unavailable.code(), Code::FailedPrecondition);

    Ok(())
}

#[tokio::test]
async fn native_grpc_service_resolves_a_visible_tip_pin_and_refuses_another_chain()
-> eyre::Result<()> {
    let (grpc_adapter, _store_fixture, _ingest_control_fixture) = native_adapter().await?;
    let current = visible_chain_epoch(&grpc_adapter).await?;
    let pinned_tip = |hash| chain::BlockTip {
        height: current.visible_tip_height.value(),
        hash,
    };
    let current_tip = pinned_tip(encode_rpc_block_hash_hex(current.visible_tip_hash));

    let response = ChainIndexService::compact_block(
        &grpc_adapter,
        Request::new(chain::CompactBlockRequest {
            height: current.visible_tip_height.value(),
            at_epoch_id: None,
            at_visible_tip: Some(current_tip.clone()),
        }),
    )
    .await?
    .into_inner();
    let response_epoch = response
        .chain_view
        .and_then(|chain_view| chain_view.chain_epoch)
        .ok_or_else(|| eyre!("missing response chain epoch"))?;
    assert_eq!(response_epoch.chain_epoch_id, current.id.value());
    assert_eq!(response_epoch.visible_tip, Some(current_tip.clone()));

    // Both pins name the same epoch, so the read answers.
    ChainIndexService::settled_tip_block(
        &grpc_adapter,
        Request::new(chain::SettledTipBlockRequest {
            at_epoch_id: Some(current.id.value()),
            at_visible_tip: Some(current_tip.clone()),
        }),
    )
    .await?;

    // Another chain at the same height is refused, even when the request
    // also names this reader's epoch id, as a pin taken from another store
    // with the same id would.
    let other_chain = pinned_tip(encode_rpc_block_hash_hex(BlockHash::from_bytes([0xee; 32])));
    for at_epoch_id in [None, Some(current.id.value())] {
        let refused = ChainIndexService::settled_tip_block(
            &grpc_adapter,
            Request::new(chain::SettledTipBlockRequest {
                at_epoch_id,
                at_visible_tip: Some(other_chain.clone()),
            }),
        )
        .await
        .err()
        .ok_or_else(|| eyre!("a pin on another chain must fail closed"))?;
        assert_eq!(refused.code(), Code::FailedPrecondition);
        assert_eq!(
            error_reason(&refused),
            Some(ops::ErrorReason::ChainEpochPinUnavailable)
        );
    }

    // A matching tip with another epoch id names two epochs, so it fails.
    let mismatched_id = ChainIndexService::settled_tip_block(
        &grpc_adapter,
        Request::new(chain::SettledTipBlockRequest {
            at_epoch_id: Some(current.id.value() + 1),
            at_visible_tip: Some(current_tip),
        }),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("pins that name two epochs must fail closed"))?;
    assert_eq!(
        error_reason(&mismatched_id),
        Some(ops::ErrorReason::ChainEpochPinUnavailable)
    );

    let malformed = ChainIndexService::settled_tip_block(
        &grpc_adapter,
        Request::new(chain::SettledTipBlockRequest {
            at_epoch_id: None,
            at_visible_tip: Some(pinned_tip("not hex".to_owned())),
        }),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("a malformed pin must be rejected"))?;
    assert_eq!(malformed.code(), Code::InvalidArgument);
    Ok(())
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "each retention case proves binding-time discovery and its canonical, live, pinned, and full-block call paths together"
)]
async fn native_serving_pair_capabilities_and_calls_follow_raw_blob_retention() -> eyre::Result<()>
{
    for (retention, minimum) in [
        (RawBlobRetention::None, RawBlobRetention::None),
        (RawBlobRetention::All, RawBlobRetention::All),
        (RawBlobRetention::All, RawBlobRetention::None),
    ] {
        Box::pin(assert_native_retention_case(retention, minimum)).await?;
    }
    Ok(())
}

#[allow(
    clippy::too_many_lines,
    reason = "one retention case proves its capability descriptor and every canonical, live, pinned, snapshot, and full-block outcome as one contract"
)]
async fn assert_native_retention_case(
    raw_blob_retention: RawBlobRetention,
    minimum: RawBlobRetention,
) -> eyre::Result<()> {
    let (expect_transaction_bytes, expect_full_blocks) = match raw_blob_retention {
        RawBlobRetention::None => (false, false),
        RawBlobRetention::All => (true, true),
    };
    let mined_transaction_id = TransactionId::from_bytes([0x78; 32]);
    let mempool_transaction_id = TransactionId::from_bytes([0x89; 32]);
    let mined_raw_transaction_bytes =
        format!("mined-transaction-{raw_blob_retention}").into_bytes();
    let mempool_raw_transaction_bytes = vec![0x01, 0x02, 0x03];
    let ingest_control =
        StaticIngestControl::new().with_mempool_transaction_response(in_mempool_status_response(
            mempool_transaction_id,
            mempool_raw_transaction_bytes.clone(),
        ));
    let ingest_control_observer = ingest_control.clone();
    let (ingest_control_addr, cancel, server_handle) =
        spawn_ingest_control_server(ingest_control).await?;
    let admitted_ingest_control = AdmittedIngestControl::connect(
        &format!("http://{ingest_control_addr}"),
        None,
        Network::ZcashRegtest,
    )
    .await?;
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(raw_blob_retention)
        .extend_blocks(1);
    let pre_tx_block = chain
        .blocks()
        .first()
        .cloned()
        .ok_or_else(|| eyre!("retention fixture omitted its canonical block"))?;
    let chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
        mined_transaction_id,
        pre_tx_block.height,
        pre_tx_block.hash,
        0,
        mined_raw_transaction_bytes.clone(),
    ));
    let block = chain
        .blocks()
        .first()
        .cloned()
        .ok_or_else(|| eyre!("retention fixture omitted its canonical block"))?;
    let mut writer =
        CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &activations)?;
    let mut store_fixture = writer.serving_store_fixture()?;
    let (matching_canonical, wallet) = store_fixture.take_readers()?;
    let scratch = tempfile::tempdir()?;
    let canonical = zinder_store::RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
        writer.canonical_primary_path(),
        scratch.path(),
        Network::ZcashRegtest,
        zinder_store::CanonicalStoreRequirements::for_blob_retention(minimum),
        matching_canonical.reorg_policy(),
        zinder_store::RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(canonical.raw_blob_retention(), raw_blob_retention);
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let wallet_query = WalletServingQuery::from_admitted_native_serving_pair(
        WalletServingPairSlot::new(serving_pair),
        admitted_ingest_control,
    );
    let grpc_adapter = NativeIndexGrpcAdapter::new(wallet_query, WalletEndpointMetadata::default());

    let server_info =
        ChainIndexService::server_info(&grpc_adapter, Request::new(chain::ServerInfoRequest {}))
            .await?
            .into_inner()
            .info
            .ok_or_else(|| eyre!("native ServerInfo omitted its binding-time descriptor"))?;
    assert!(
        has_capability(&server_info, CHAIN_READ_TRANSACTION_BY_ID_V3),
        "{raw_blob_retention} retention must admit typed canonical and live transaction lookup"
    );
    for live_capability in [CHAIN_SNAPSHOT_MEMPOOL_V4, CHAIN_EVENTS_MEMPOOL_V3] {
        assert!(
            has_capability(&server_info, live_capability),
            "{raw_blob_retention} retention omitted admitted live capability {live_capability}"
        );
    }
    assert_eq!(
        has_capability(&server_info, CHAIN_READ_TRANSACTION_BYTES_V2),
        expect_transaction_bytes,
        "{raw_blob_retention} retention advertised incorrect mined transaction-byte support"
    );
    assert_eq!(
        has_capability(&server_info, CHAIN_READ_TRANSACTION_BYTES_V1),
        expect_transaction_bytes,
        "{raw_blob_retention} retention advertised incorrect lifetime transaction-byte support"
    );
    assert_eq!(
        has_capability(&server_info, CHAIN_READ_FULL_BLOCK_AT_V1),
        expect_full_blocks,
        "{raw_blob_retention} retention advertised incorrect full-block support"
    );

    assert_eq!(
        has_capability(
            &server_info,
            zinder_proto::capabilities::CHAIN_READ_FULL_BLOCK_RANGE_V1
        ),
        expect_full_blocks,
    );

    let mempool_snapshot = ChainIndexService::mempool_snapshot(
        &grpc_adapter,
        Request::new(chain::MempoolSnapshotRequest {
            max_entries: 1,
            from_cursor: Vec::new(),
        }),
    )
    .await?
    .into_inner();
    assert!(
        mempool_snapshot.entries.is_empty(),
        "{raw_blob_retention} retention returned an unexpected fixture mempool entry"
    );
    assert_eq!(
        mempool_snapshot.source_tip,
        mempool_snapshot
            .chain_view
            .as_ref()
            .and_then(|chain_view| chain_view.chain_epoch.as_ref())
            .and_then(|chain_epoch| chain_epoch.visible_tip.clone()),
        "{raw_blob_retention} retention changed the admitted ingest snapshot identity"
    );

    let canonical_response = ChainIndexService::transaction(
        &grpc_adapter,
        Request::new(chain::TransactionRequest {
            transaction_id: encode_rpc_transaction_id_hex(mined_transaction_id),
            at_epoch_id: None,
            at_visible_tip: None,
            status_only: false,
        }),
    )
    .await?
    .into_inner();
    let canonical_epoch_id = canonical_response
        .chain_view
        .as_ref()
        .and_then(|chain_view| chain_view.chain_epoch.as_ref())
        .map(|chain_epoch| chain_epoch.chain_epoch_id)
        .ok_or_else(|| eyre!("canonical transaction response omitted its chain epoch"))?;
    let mined = match canonical_response
        .location
        .as_ref()
        .and_then(|location| location.location.as_ref())
    {
        Some(chain::transaction_location::Location::Mined(mined)) => mined,
        other => {
            return Err(eyre!(
                "{raw_blob_retention} retention returned non-mined canonical location: {other:?}"
            ));
        }
    };
    let mined_location = mined
        .location
        .as_ref()
        .ok_or_else(|| eyre!("canonical mined response omitted its location"))?;
    assert_eq!(
        mined_location.transaction_id,
        encode_rpc_transaction_id_hex(mined_transaction_id),
        "canonical response must identify the requested transaction"
    );
    assert_eq!(mined_location.block_height, block.height.value());
    assert_eq!(
        mined_location.block_hash,
        encode_rpc_block_hash_hex(block.hash)
    );
    assert_eq!(mined_location.tx_index_in_block, 0);
    let chain_context = mined
        .chain_context
        .as_ref()
        .ok_or_else(|| eyre!("canonical mined response omitted its branch context"))?;
    assert_eq!(
        chain_context.consensus_branch_id,
        activations.consensus_branch_id_at(block.height).value()
    );
    assert_eq!(
        chain_context.block_time,
        i64::from(block.block_time_seconds)
    );
    assert_eq!(chain_context.confirmations, 1);
    assert_eq!(
        mined.raw_transaction_bytes.as_deref(),
        expect_transaction_bytes.then_some(mined_raw_transaction_bytes.as_slice()),
        "{raw_blob_retention} retention returned incorrect mined transaction bytes"
    );
    assert_eq!(
        ingest_control_observer.mempool_transaction_call_count(),
        0,
        "an unpinned canonical hit must not consult the live provider"
    );

    let mempool_response = ChainIndexService::transaction(
        &grpc_adapter,
        Request::new(chain::TransactionRequest {
            transaction_id: encode_rpc_transaction_id_hex(mempool_transaction_id),
            at_epoch_id: None,
            at_visible_tip: None,
            status_only: false,
        }),
    )
    .await?
    .into_inner();
    let mempool_entry = match mempool_response
        .location
        .as_ref()
        .and_then(|location| location.location.as_ref())
    {
        Some(chain::transaction_location::Location::InMempool(entry)) => entry,
        other => {
            return Err(eyre!(
                "{raw_blob_retention} retention returned non-mempool live location: {other:?}"
            ));
        }
    };
    assert_eq!(
        mempool_entry.transaction_id,
        encode_rpc_transaction_id_hex(mempool_transaction_id)
    );
    assert_eq!(
        mempool_entry.raw_transaction_bytes,
        mempool_raw_transaction_bytes
    );
    assert_eq!(
        ingest_control_observer.mempool_transaction_call_count(),
        1,
        "an unpinned canonical miss must consult the live provider exactly once"
    );

    let Err(pinned_status) = ChainIndexService::transaction(
        &grpc_adapter,
        Request::new(chain::TransactionRequest {
            transaction_id: encode_rpc_transaction_id_hex(mempool_transaction_id),
            at_epoch_id: Some(canonical_epoch_id),
            at_visible_tip: None,
            status_only: false,
        }),
    )
    .await
    else {
        return Err(eyre!(
            "pinned canonical miss unexpectedly read live mempool state"
        ));
    };
    assert_eq!(pinned_status.code(), Code::NotFound);
    let pinned_absence = TransactionAbsence::from_status(&pinned_status)?
        .ok_or_else(|| eyre!("pinned canonical miss was not a typed absence"))?;
    assert_eq!(pinned_absence.chain_epoch_id.value(), canonical_epoch_id);
    assert!(!pinned_absence.covers_mempool);
    assert_eq!(
        ingest_control_observer.mempool_transaction_call_count(),
        1,
        "a pinned canonical miss must not consult the live provider"
    );

    let full_block_outcome = ChainIndexService::full_block(
        &grpc_adapter,
        Request::new(chain::FullBlockRequest {
            height: block.height.value(),
            at_epoch_id: Some(canonical_epoch_id),
            at_visible_tip: None,
        }),
    )
    .await;
    if expect_full_blocks {
        let full_block = full_block_outcome?
            .into_inner()
            .full_block
            .ok_or_else(|| eyre!("full-block response omitted its block"))?;
        assert_eq!(full_block.height, block.height.value());
        assert_eq!(full_block.block_hash, encode_rpc_block_hash_hex(block.hash));
        assert_eq!(
            full_block.parent_block_hash,
            encode_rpc_block_hash_hex(Network::ZcashRegtest.genesis_hash())
        );
        assert_eq!(full_block.payload_bytes, block.raw_block_bytes);
    } else {
        let status = full_block_outcome.err().ok_or_else(|| {
            eyre!("{raw_blob_retention} retention served an unretained full block")
        })?;
        assert_eq!(status.code(), Code::FailedPrecondition);
    }

    cancel.cancel();
    server_handle.await??;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn established_native_mempool_event_stream_outlives_the_unary_ingest_timeout()
-> eyre::Result<()> {
    let (adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_with_ingest_control(StaticIngestControl::new()).await?;
    let mut events = ChainIndexService::mempool_events(
        &adapter,
        Request::new(chain::MempoolEventsRequest { start: None }),
    )
    .await?
    .into_inner();

    tokio::time::advance(TEST_ADVANCE_PAST_INGEST_CONTROL_REQUEST_BOUND).await;
    tokio::task::yield_now().await;
    let pending_event =
        tokio::spawn(
            async move { tokio::time::timeout(Duration::from_millis(1), events.next()).await },
        );
    tokio::task::yield_now().await;
    assert!(
        !pending_event.is_finished(),
        "a healthy quiet event stream must remain open after the unary ingest timeout"
    );
    tokio::time::advance(Duration::from_millis(2)).await;
    assert!(
        pending_event.await?.is_err(),
        "the test-local wait should expire while the event stream remains pending"
    );

    cancel.cancel();
    server_task.await??;
    Ok(())
}

/// An open `MempoolEvents` stream ends with the upgrade hold's refusal once
/// the canonical writer holds.
///
/// The mempool it streams builds on a tip the held chain view no longer
/// reaches.
#[tokio::test]
async fn an_open_native_mempool_event_stream_ends_with_the_refusal_once_a_hold_begins()
-> eyre::Result<()> {
    use zinder_runtime::{Readiness, ReadinessState};
    use zinder_testkit::{UNDECODABLE_TEST_BRANCH_ID, check_upgrade_park_refusal};

    let (adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_with_ingest_control(StaticIngestControl::new()).await?;
    let readiness = Readiness::new(ReadinessState::ready(Some(1)));
    let adapter = adapter.with_traffic_readiness(readiness.clone());
    let mut events = ChainIndexService::mempool_events(
        &adapter,
        Request::new(chain::MempoolEventsRequest { start: None }),
    )
    .await?
    .into_inner();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), events.next())
            .await
            .is_err(),
        "a quiet mempool event stream ended before the hold"
    );

    readiness.set(ReadinessState::upgrade_not_decodable(
        ops::UpgradeNotDecodableDetail {
            height: 2,
            consensus_branch_id: UNDECODABLE_TEST_BRANCH_ID,
            transaction_version: None,
        },
        Some(1),
    ));
    let refusal = tokio::time::timeout(Duration::from_secs(5), events.next())
        .await
        .map_err(|_| eyre!("the mempool event stream kept serving after the hold began"))?
        .and_then(Result::err)
        .ok_or_else(|| eyre!("the mempool event stream ended without the hold refusal"))?;
    check_upgrade_park_refusal(&refusal, 2)?;
    assert!(events.next().await.is_none());

    cancel.cancel();
    server_task.await??;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn stalled_native_mempool_event_stream_establishment_is_bounded() -> eyre::Result<()> {
    let (adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_with_ingest_control(
            StaticIngestControl::new().with_stalled_mempool_events_establishment(),
        )
        .await?;
    let establishment = tokio::spawn(async move {
        ChainIndexService::mempool_events(
            &adapter,
            Request::new(chain::MempoolEventsRequest { start: None }),
        )
        .await
    });

    tokio::task::yield_now().await;
    tokio::time::advance(TEST_ADVANCE_PAST_INGEST_CONTROL_REQUEST_BOUND).await;
    let status = establishment
        .await?
        .err()
        .ok_or_else(|| eyre!("stalled mempool-event establishment unexpectedly succeeded"))?;
    assert_eq!(status.code(), Code::Unavailable);
    let error_details = status.get_error_details();
    let error_info = error_details
        .error_info()
        .ok_or_else(|| eyre!("establishment timeout omitted ErrorInfo"))?;
    assert_eq!(
        error_info.reason,
        ops::ErrorReason::UpstreamUnreachable.as_str_name()
    );

    cancel.cancel();
    server_task.await??;
    Ok(())
}

#[tokio::test]
async fn native_grpc_service_uses_query_owned_capabilities() -> eyre::Result<()> {
    use zinder_proto::capabilities::CHAIN_READ_STANDARD_FEE_V1;

    let (read_only_adapter, _read_only_store, _read_only_ingest) = native_adapter().await?;
    let read_only_info = ChainIndexService::server_info(
        &read_only_adapter,
        Request::new(chain::ServerInfoRequest {}),
    )
    .await?
    .into_inner()
    .info
    .ok_or_else(|| eyre!("missing read-only info"))?;

    assert!(has_capability(&read_only_info, CHAIN_EVENTS_CHAIN_V1));
    assert!(!has_capability(
        &read_only_info,
        CHAIN_BROADCAST_TRANSACTION_V1
    ));
    assert!(!has_capability(&read_only_info, CHAIN_READ_STANDARD_FEE_V1));
    assert_standard_fee_refusal(
        &read_only_adapter,
        Code::FailedPrecondition,
        ops::ErrorReason::EndpointCapabilityUnavailable,
    )
    .await?;

    let activations = Arc::new(sample_regtest_upgrade_activations());
    let mut store_fixture = WalletServingStoreFixture::from_chain(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(1),
        &activations,
    )?;
    let (canonical, wallet) = store_fixture.take_readers()?;
    let (ingest_control, _ingest_control_fixture) =
        crate::common::admitted_ingest_control_fixture().await?;
    let broadcast_query = WalletServingQuery::from_admitted_native_serving_pair(
        WalletServingPairSlot::new(Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?)),
        ingest_control,
    )
    .with_node_broadcast(Some(OrderedBroadcaster::new(
        MockTransactionBroadcaster::accepted(TransactionId::from_bytes([0x33; 32])),
        [],
    )));
    let broadcast_adapter =
        NativeIndexGrpcAdapter::new(broadcast_query, WalletEndpointMetadata::default());
    let broadcast_info = ChainIndexService::server_info(
        &broadcast_adapter,
        Request::new(chain::ServerInfoRequest {}),
    )
    .await?
    .into_inner()
    .info
    .ok_or_else(|| eyre!("missing broadcast info"))?;

    assert!(
        has_capability(&broadcast_info, CHAIN_BROADCAST_TRANSACTION_V1),
        "a configured node advertises broadcast before its first contact"
    );
    assert_eq!(
        broadcast_info.node,
        Some(chain::NodeCapabilitiesDescriptor::default()),
        "an unverified node reports no capabilities"
    );
    assert!(has_capability(&broadcast_info, CHAIN_READ_STANDARD_FEE_V1));
    assert_standard_fee_refusal(
        &broadcast_adapter,
        Code::Unavailable,
        ops::ErrorReason::NodeUnavailable,
    )
    .await?;

    Ok(())
}

async fn assert_standard_fee_refusal(
    adapter: &impl ChainIndexService,
    code: Code,
    reason: ops::ErrorReason,
) -> eyre::Result<()> {
    let status =
        ChainIndexService::standard_fee(adapter, Request::new(chain::StandardFeeRequest {}))
            .await
            .err()
            .ok_or_else(|| eyre!("expected native standard fee refusal"))?;
    assert_eq!(status.code(), code, "{status:?}");
    assert_native_error_reason(&status, reason)
}

fn assert_native_error_reason(status: &Status, reason: ops::ErrorReason) -> eyre::Result<()> {
    let details = status.get_error_details();
    let error = details
        .error_info()
        .ok_or_else(|| eyre!("missing ErrorInfo: {status:?}"))?;
    assert_eq!(error.domain, zinder_proto::ZINDER_ERROR_DOMAIN);
    assert_eq!(error.reason, reason.as_str_name());
    Ok(())
}

#[tokio::test]
async fn native_balance_batch_refuses_unavailable_epoch_and_invalid_selector_counts()
-> eyre::Result<()> {
    let (adapter, _store, _ingest) = native_adapter().await?;
    let address = wallet::AddressLookup {
        selector: Some(wallet::address_lookup::Selector::LockHash(vec![0x51; 32])),
    };
    let status = WalletIndexService::transparent_address_balances(
        &adapter,
        Request::new(wallet::TransparentAddressBalancesRequest {
            addresses: vec![address.clone()],
            at_epoch_id: Some(u64::MAX),
            at_visible_tip: None,
        }),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("accepted unavailable epoch"))?;
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_native_error_reason(&status, ops::ErrorReason::ChainEpochPinUnavailable)?;

    for addresses in [
        Vec::new(),
        vec![address; zinder_core::MAX_TRANSPARENT_ADDRESSES_PER_BATCH + 1],
    ] {
        let count = addresses.len();
        let status = WalletIndexService::transparent_address_balances(
            &adapter,
            Request::new(wallet::TransparentAddressBalancesRequest {
                addresses,
                at_epoch_id: None,
                at_visible_tip: None,
            }),
        )
        .await
        .err()
        .ok_or_else(|| eyre!("accepted {count} selectors"))?;
        assert_eq!(status.code(), Code::InvalidArgument, "{count} selectors");
        assert!(status.message().contains("selectors"), "{status:?}");
    }
    Ok(())
}

struct WalletGrpcResponses {
    visible_tip_block: chain::VisibleTipBlockResponse,
    compact_block_range_header: chain::ChainView,
    compact_block_range: Vec<chain::CompactBlock>,
    latest_tree_state_checkpoint: chain::TreeStateResponse,
    subtree_roots: chain::SubtreeRootsResponse,
    network_upgrade_activations: chain::NetworkUpgradeActivationsResponse,
}

async fn read_wallet_grpc_responses(
    grpc_adapter: &NativeServingAdapter,
) -> Result<WalletGrpcResponses, tonic::Status> {
    let visible_tip_block = ChainIndexService::visible_tip_block(
        grpc_adapter,
        Request::new(chain::VisibleTipBlockRequest::default()),
    )
    .await?
    .into_inner();
    let mut compact_block_stream = ChainIndexService::compact_blocks_in_range(
        grpc_adapter,
        Request::new(chain::CompactBlocksInRangeRequest {
            start_height: 1,
            end_height: 1,
            at_epoch_id: None,
            at_visible_tip: None,
            pool_types: Vec::new(),
        }),
    )
    .await?
    .into_inner();
    let mut compact_block_range_header = None;
    let mut compact_block_range = Vec::new();
    while let Some(compact_block_chunk) = compact_block_stream.next().await {
        match (
            compact_block_chunk?.body,
            compact_block_range_header.is_some(),
        ) {
            (Some(chain::compact_blocks_in_range_chunk::Body::Header(header)), false) => {
                compact_block_range_header = Some(header);
            }
            (Some(chain::compact_blocks_in_range_chunk::Body::Item(compact_block)), true) => {
                compact_block_range.push(compact_block);
            }
            (body, _) => {
                return Err(tonic::Status::internal(format!(
                    "compact block range chunk out of order: {body:?}"
                )));
            }
        }
    }
    let compact_block_range_header = compact_block_range_header.ok_or_else(|| {
        tonic::Status::internal("compact block range ended without its chain-view header")
    })?;
    let latest_tree_state_checkpoint = ChainIndexService::latest_tree_state_checkpoint(
        grpc_adapter,
        Request::new(chain::LatestTreeStateCheckpointRequest::default()),
    )
    .await?
    .into_inner();
    let subtree_roots = ChainIndexService::subtree_roots(
        grpc_adapter,
        Request::new(chain::SubtreeRootsRequest {
            shielded_protocol: chain::ShieldedProtocol::Sapling as i32,
            start_index: 0,
            max_entries: 1,
            at_epoch_id: None,
            at_visible_tip: None,
        }),
    )
    .await?
    .into_inner();
    let network_upgrade_activations = ChainIndexService::network_upgrade_activations(
        grpc_adapter,
        Request::new(chain::NetworkUpgradeActivationsRequest {
            include_chain_view: true,
        }),
    )
    .await?
    .into_inner();

    Ok(WalletGrpcResponses {
        visible_tip_block,
        compact_block_range_header,
        compact_block_range,
        latest_tree_state_checkpoint,
        subtree_roots,
        network_upgrade_activations,
    })
}

fn assert_wallet_grpc_response_epochs(responses: &WalletGrpcResponses, chain_epoch_id: u64) {
    assert_eq!(
        response_chain_epoch_id(&responses.visible_tip_block),
        chain_epoch_id
    );
    assert_eq!(
        response_chain_epoch_id(&responses.compact_block_range_header),
        chain_epoch_id
    );
    assert_eq!(
        response_chain_epoch_id(&responses.latest_tree_state_checkpoint),
        chain_epoch_id
    );
    assert_eq!(
        response_chain_epoch_id(&responses.subtree_roots),
        chain_epoch_id
    );
    assert_eq!(
        response_chain_epoch_id(&responses.network_upgrade_activations),
        chain_epoch_id
    );
}

trait HasChainEpoch {
    fn chain_epoch(&self) -> Option<&chain::ChainEpoch>;
}

impl HasChainEpoch for chain::VisibleTipBlockResponse {
    fn chain_epoch(&self) -> Option<&chain::ChainEpoch> {
        self.chain_view
            .as_ref()
            .and_then(|chain_view| chain_view.chain_epoch.as_ref())
    }
}

impl HasChainEpoch for chain::ChainView {
    fn chain_epoch(&self) -> Option<&chain::ChainEpoch> {
        self.chain_epoch.as_ref()
    }
}

impl HasChainEpoch for chain::TreeStateResponse {
    fn chain_epoch(&self) -> Option<&chain::ChainEpoch> {
        self.chain_view
            .as_ref()
            .and_then(|chain_view| chain_view.chain_epoch.as_ref())
    }
}

impl HasChainEpoch for chain::NetworkUpgradeActivationsResponse {
    fn chain_epoch(&self) -> Option<&chain::ChainEpoch> {
        self.chain_view
            .as_ref()
            .and_then(|chain_view| chain_view.chain_epoch.as_ref())
    }
}

impl HasChainEpoch for chain::SubtreeRootsResponse {
    fn chain_epoch(&self) -> Option<&chain::ChainEpoch> {
        self.chain_view
            .as_ref()
            .and_then(|chain_view| chain_view.chain_epoch.as_ref())
    }
}

fn response_chain_epoch_id(response: &impl HasChainEpoch) -> u64 {
    response
        .chain_epoch()
        .map_or(0, |chain_epoch| chain_epoch.chain_epoch_id)
}

fn has_capability(wallet_info: &chain::IndexServerInfo, capability: &str) -> bool {
    wallet_info.common.as_ref().is_some_and(|common| {
        common
            .capabilities
            .iter()
            .any(|advertised| advertised == capability)
    })
}

type StaticVisibleChainEventsStream =
    Pin<Box<dyn Stream<Item = Result<chain::ChainEventEnvelope, Status>> + Send>>;

#[derive(Clone)]
struct StaticIngestControl {
    server_info: Option<ops::ServerInfo>,
    transaction: Option<chain::TransactionStatusResponse>,
    mempool_snapshot_status: Option<Status>,
    mempool_transaction_calls: Arc<AtomicUsize>,
    mempool_transaction_miss: Arc<parking_lot::Mutex<Option<Status>>>,
    mempool_events_establishment_stalled: bool,
    chain_value_pools: Arc<parking_lot::Mutex<Option<ChainValuePoolsAnswer>>>,
    chain_value_pools_calls: Arc<AtomicUsize>,
}

type ChainValuePoolsAnswer = Result<chain::ChainValuePoolsAtTipResponse, Status>;

impl StaticIngestControl {
    fn new() -> Self {
        Self {
            server_info: Some(ops::ServerInfo {
                network: "zcash-regtest".to_owned(),
                service_name: "zinder-ingest".to_owned(),
                service_version: "test".to_owned(),
                build_git_commit: "test".to_owned(),
                capabilities: [
                    INGEST_CONTROL_SERVER_INFO_V1,
                    INGEST_CONTROL_WRITER_STATUS_V1,
                    INGEST_CONTROL_MEMPOOL_SNAPSHOT_V4,
                    INGEST_CONTROL_MEMPOOL_TRANSACTION_V3,
                    INGEST_CONTROL_MEMPOOL_EVENTS_V3,
                ]
                .into_iter()
                .map(str::to_owned)
                .collect(),
                contract_revision: zinder_proto::CONTRACT_REVISION,
            }),
            transaction: None,
            mempool_snapshot_status: None,
            mempool_transaction_calls: Arc::new(AtomicUsize::new(0)),
            mempool_transaction_miss: Arc::new(parking_lot::Mutex::new(None)),
            mempool_events_establishment_stalled: false,
            chain_value_pools: Arc::new(parking_lot::Mutex::new(None)),
            chain_value_pools_calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Advertises `ChainValuePoolsAtTip` and answers it with `answer`, as a
    /// writer whose node reports value pools does.
    fn with_chain_value_pools(mut self, answer: ChainValuePoolsAnswer) -> Self {
        if let Some(server_info) = self.server_info.as_mut() {
            server_info
                .capabilities
                .push(INGEST_CONTROL_CHAIN_VALUE_POOLS_AT_TIP_V1.to_owned());
        }
        self.set_chain_value_pools(answer);
        self
    }

    /// Replaces the answer every later `ChainValuePoolsAtTip` call returns.
    fn set_chain_value_pools(&self, answer: ChainValuePoolsAnswer) {
        *self.chain_value_pools.lock() = Some(answer);
    }

    fn chain_value_pools_call_count(&self) -> usize {
        self.chain_value_pools_calls.load(Ordering::SeqCst)
    }

    fn with_mempool_transaction_response(
        mut self,
        response: chain::TransactionStatusResponse,
    ) -> Self {
        self.transaction = Some(response);
        self
    }

    fn with_mempool_snapshot_status(mut self, status: Status) -> Self {
        self.mempool_snapshot_status = Some(status);
        self
    }

    /// Replaces the status every later mempool miss returns.
    fn set_mempool_transaction_miss(&self, status: Status) {
        *self.mempool_transaction_miss.lock() = Some(status);
    }

    fn mempool_transaction_call_count(&self) -> usize {
        self.mempool_transaction_calls.load(Ordering::SeqCst)
    }

    fn with_stalled_mempool_events_establishment(mut self) -> Self {
        self.mempool_events_establishment_stalled = true;
        self
    }

    fn with_service_name(mut self, service_name: &str) -> Self {
        if let Some(server_info) = self.server_info.as_mut() {
            service_name.clone_into(&mut server_info.service_name);
        }
        self
    }

    fn without_server_info(mut self) -> Self {
        self.server_info = None;
        self
    }

    fn with_network(mut self, network: &str) -> Self {
        if let Some(server_info) = self.server_info.as_mut() {
            network.clone_into(&mut server_info.network);
        }
        self
    }

    fn with_contract_revision(mut self, contract_revision: u32) -> Self {
        if let Some(server_info) = self.server_info.as_mut() {
            server_info.contract_revision = contract_revision;
        }
        self
    }

    fn without_capability(mut self, capability: &str) -> Self {
        if let Some(server_info) = self.server_info.as_mut() {
            server_info
                .capabilities
                .retain(|advertised| advertised != capability);
        }
        self
    }
}

#[tonic::async_trait]
impl IngestControl for StaticIngestControl {
    type VisibleChainEventsStream = StaticVisibleChainEventsStream;
    type MempoolEventsStream = std::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<chain::MempoolEventEnvelope, Status>> + Send>,
    >;

    async fn server_info(
        &self,
        _request: Request<zinder_proto::v1::ingest::ServerInfoRequest>,
    ) -> Result<Response<zinder_proto::v1::ingest::ServerInfoResponse>, Status> {
        Ok(Response::new(
            zinder_proto::v1::ingest::ServerInfoResponse {
                server_info: self.server_info.clone(),
            },
        ))
    }

    async fn writer_status(
        &self,
        _request: Request<WriterStatusRequest>,
    ) -> Result<Response<WriterStatusResponse>, Status> {
        Ok(Response::new(WriterStatusResponse {
            chain_view: Some(chain::ChainView {
                coverage: None,
                chain_epoch: Some(chain::ChainEpoch {
                    chain_epoch_id: 11,
                    network_name: "zcash-regtest".to_owned(),
                    artifact_schema_version: 1,
                    created_at_millis: 123,
                    visible_tip: Some(chain::BlockTip {
                        height: 5,
                        hash: "05".repeat(32),
                    }),
                    settled_tip: Some(chain::BlockTip {
                        height: 4,
                        hash: "04".repeat(32),
                    }),
                    sapling_commitment_tree_size: 0,
                    orchard_commitment_tree_size: 0,
                    ironwood_commitment_tree_size: 0,
                }),
                materialized_tip: None,
                upstream_tip: None,
                materialized_views: None,
                freshness: None,
            }),
            network_name: "zcash-regtest".to_owned(),
            phase: WriterPhase::FollowingTip.into(),
            gap_blocks: Some(0),
            upstream_not_ready: None,
            reorg_window_exceeded: None,
            freshness: None,
            network_upgrade_schedule_revision: None,
            network_upgrade_schedule_fingerprint: Vec::new(),
        }))
    }

    async fn visible_chain_events(
        &self,
        _request: Request<chain::EventStreamStart>,
    ) -> Result<Response<Self::VisibleChainEventsStream>, Status> {
        Err(Status::unimplemented(
            "test scaffold does not stub VisibleChainEvents",
        ))
    }

    async fn mempool_snapshot(
        &self,
        _request: Request<chain::MempoolSnapshotRequest>,
    ) -> Result<Response<chain::MempoolSnapshotResponse>, Status> {
        if let Some(status) = &self.mempool_snapshot_status {
            return Err(status.clone());
        }
        let chain_epoch = test_chain_epoch();
        Ok(Response::new(chain::MempoolSnapshotResponse {
            source_tip: chain_epoch.visible_tip.clone(),
            chain_view: Some(chain::ChainView {
                coverage: None,
                chain_epoch: Some(chain_epoch),
                materialized_tip: None,
                upstream_tip: None,
                materialized_views: None,
                freshness: None,
            }),
            events_resume_cursor: Vec::new(),
            snapshot_age_millis: 0,
            entries: Vec::new(),
            next_cursor: Vec::new(),
        }))
    }

    async fn mempool_transaction(
        &self,
        request: Request<MempoolTransactionRequest>,
    ) -> Result<Response<chain::TransactionStatusResponse>, Status> {
        self.mempool_transaction_calls
            .fetch_add(1, Ordering::SeqCst);
        let requested_transaction_id = request.into_inner().transaction_id;
        if let Some(transaction) = self.transaction.as_ref().filter(|transaction| {
            in_mempool_transaction_id(transaction) == Some(requested_transaction_id.as_str())
        }) {
            return Ok(Response::new(transaction.clone()));
        }
        Err(self
            .mempool_transaction_miss
            .lock()
            .clone()
            .unwrap_or_else(|| Status::not_found("transaction is not in the test mempool")))
    }

    async fn mempool_events(
        &self,
        _request: Request<chain::MempoolEventsRequest>,
    ) -> Result<Response<Self::MempoolEventsStream>, Status> {
        if self.mempool_events_establishment_stalled {
            return std::future::pending().await;
        }
        Ok(Response::new(Box::pin(tokio_stream::pending())))
    }

    async fn chain_value_pools_at_tip(
        &self,
        _request: Request<chain::ChainValuePoolsAtTipRequest>,
    ) -> Result<Response<chain::ChainValuePoolsAtTipResponse>, Status> {
        self.chain_value_pools_calls.fetch_add(1, Ordering::SeqCst);
        self.chain_value_pools.lock().clone().map_or_else(
            || {
                Err(Status::unimplemented(
                    "upstream node does not advertise chain_value_pools",
                ))
            },
            |answer| answer.map(Response::new),
        )
    }
}

/// Value pools a writer reports at the node tip of [`test_chain_epoch`].
fn chain_value_pools_response() -> chain::ChainValuePoolsAtTipResponse {
    let chain_epoch = test_chain_epoch();
    chain::ChainValuePoolsAtTipResponse {
        source_tip: chain_epoch.visible_tip.clone(),
        chain_view: Some(with_unattested_freshness(chain::ChainView {
            coverage: None,
            chain_epoch: Some(chain_epoch),
            materialized_tip: None,
            upstream_tip: None,
            materialized_views: None,
            freshness: None,
        })),
        pools: [("transparent", 7_000), ("sapling", 11_000), ("lockbox", 0)]
            .into_iter()
            .map(|(id, chain_value_zat)| chain::ChainValuePool {
                id: id.to_owned(),
                monitored: true,
                chain_value_zat: Some(chain_value_zat),
            })
            .collect(),
    }
}

/// Writer answer for a transaction pending in the live mempool.
fn in_mempool_status_response(
    transaction_id: TransactionId,
    raw_transaction_bytes: Vec<u8>,
) -> chain::TransactionStatusResponse {
    chain::TransactionStatusResponse {
        chain_view: Some(chain::ChainView {
            coverage: None,
            chain_epoch: Some(test_chain_epoch()),
            materialized_tip: None,
            upstream_tip: None,
            materialized_views: None,
            freshness: None,
        }),
        location: Some(chain::TransactionLocation {
            location: Some(chain::transaction_location::Location::InMempool(
                chain::MempoolEntry {
                    transaction_id: encode_rpc_transaction_id_hex(transaction_id),
                    auth_digest: String::new(),
                    raw_transaction_bytes,
                    compact_transaction_data: Some(chain::CompactTransactionData::default()),
                    first_seen_unix_millis: 1_700_000_000_000,
                    first_seen_chain_epoch: Some(test_chain_epoch()),
                    transparent_outputs: Vec::new(),
                    transparent_spends: Vec::new(),
                },
            )),
        }),
    }
}

/// Returns the transaction id of a pending-transaction response.
fn in_mempool_transaction_id(response: &chain::TransactionStatusResponse) -> Option<&str> {
    match response.location.as_ref()?.location.as_ref()? {
        chain::transaction_location::Location::InMempool(entry) => Some(&entry.transaction_id),
        chain::transaction_location::Location::Mined(_) => None,
    }
}

fn test_chain_epoch() -> chain::ChainEpoch {
    chain::ChainEpoch {
        chain_epoch_id: 11,
        network_name: "zcash-regtest".to_owned(),
        artifact_schema_version: 1,
        created_at_millis: 123,
        visible_tip: Some(chain::BlockTip {
            height: 5,
            hash: "05".repeat(32),
        }),
        settled_tip: Some(chain::BlockTip {
            height: 4,
            hash: "04".repeat(32),
        }),
        sapling_commitment_tree_size: 0,
        orchard_commitment_tree_size: 0,
        ironwood_commitment_tree_size: 0,
    }
}

type NativeServingAdapter = NativeIndexGrpcAdapter<WalletServingQuery<(), AdmittedIngestControl>>;

/// Native adapter over a one-block release pair, plus the fixtures that must
/// outlive it.
async fn native_adapter() -> eyre::Result<(
    NativeServingAdapter,
    WalletServingStoreFixture,
    zinder_testkit::IngestControlFixture,
)> {
    let (query, store_fixture, ingest_control_fixture) =
        native_serving_query_over(&ChainFixture::new(Network::ZcashRegtest).extend_blocks(1))
            .await?;
    Ok((
        NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default()),
        store_fixture,
        ingest_control_fixture,
    ))
}
type IngestControlServerTask = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

type NativeServingAdapterFixture = (
    NativeServingAdapter,
    WalletServingStoreFixture,
    CancellationToken,
    IngestControlServerTask,
);

async fn native_serving_adapter_with_ingest_control(
    ingest_control: StaticIngestControl,
) -> eyre::Result<NativeServingAdapterFixture> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(1);
    let store_fixture =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    native_serving_adapter_over(store_fixture, ingest_control).await
}

/// Native adapter over the readers of `store_fixture`, admitted against
/// `ingest_control` served on a loopback endpoint.
async fn native_serving_adapter_over(
    mut store_fixture: WalletServingStoreFixture,
    ingest_control: StaticIngestControl,
) -> eyre::Result<NativeServingAdapterFixture> {
    let (ingest_control_addr, cancel, server_task) =
        spawn_ingest_control_server(ingest_control).await?;
    let admitted_ingest_control = AdmittedIngestControl::connect(
        &format!("http://{ingest_control_addr}"),
        None,
        Network::ZcashRegtest,
    )
    .await?;
    let (canonical, wallet) = store_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?);
    let query = WalletServingQuery::from_admitted_native_serving_pair(
        WalletServingPairSlot::new(serving_pair),
        admitted_ingest_control,
    );
    Ok((
        NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default()),
        store_fixture,
        cancel,
        server_task,
    ))
}

async fn spawn_ingest_control_server(
    ingest_control: StaticIngestControl,
) -> eyre::Result<(SocketAddr, CancellationToken, IngestControlServerTask)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let listen_addr = listener.local_addr()?;
    let cancel = CancellationToken::new();
    let server_cancel = cancel.clone();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(IngestControlServer::new(ingest_control))
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                server_cancel.cancelled_owned(),
            )
            .await
    });

    Ok((listen_addr, cancel, server))
}

/// Every served chain epoch names the artifact schema version that
/// `ServerInfo` reports, so a client can compare the two.
#[tokio::test]
async fn served_chain_epochs_report_the_server_info_artifact_schema_version() -> eyre::Result<()> {
    let (grpc_adapter, _store_fixture, _ingest_control_fixture) = native_adapter().await?;

    let server_info =
        ChainIndexService::server_info(&grpc_adapter, Request::new(chain::ServerInfoRequest {}))
            .await?
            .into_inner()
            .info
            .ok_or_else(|| eyre!("native ServerInfo omitted its descriptor"))?;
    let served_epoch = ChainIndexService::visible_tip_block(
        &grpc_adapter,
        Request::new(chain::VisibleTipBlockRequest::default()),
    )
    .await?
    .into_inner()
    .chain_view
    .and_then(|chain_view| chain_view.chain_epoch)
    .ok_or_else(|| eyre!("missing response chain epoch"))?;

    assert_eq!(
        served_epoch.artifact_schema_version,
        server_info.schema_version
    );
    assert_eq!(
        server_info.schema_version,
        u32::from(zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION.value())
    );
    Ok(())
}

#[tokio::test]
async fn mempool_snapshot_preserves_oversized_entry_error_reason_over_real_grpc() -> eyre::Result<()>
{
    let oversized_status = zinder_proto::status_for_reason(
        ops::ErrorReason::UnsupportedWalletEncoding,
        "mempool entry exceeds gRPC response budget",
    );
    let (grpc_adapter, _store_fixture, cancel, server_task) =
        native_serving_adapter_with_ingest_control(
            StaticIngestControl::new().with_mempool_snapshot_status(oversized_status),
        )
        .await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let listen_addr = listener.local_addr()?;
    let wallet_cancel = CancellationToken::new();
    let wallet_shutdown = wallet_cancel.clone();
    let wallet_server = tokio::spawn(async move {
        Server::builder()
            .add_routes(grpc_adapter.into_routes())
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                wallet_shutdown.cancelled_owned(),
            )
            .await
    });
    let mut client = NativeIndexClients::connect(format!("http://{listen_addr}")).await?;

    let status = client
        .chain
        .mempool_snapshot(Request::new(chain::MempoolSnapshotRequest {
            max_entries: 1_024,
            from_cursor: Vec::new(),
        }))
        .await
        .err()
        .ok_or_else(|| eyre!("expected oversized mempool snapshot refusal"))?;
    assert_eq!(status.code(), Code::Unavailable);
    let details = status.get_error_details();
    let error_detail = details
        .error_info()
        .ok_or_else(|| eyre!("missing ErrorInfo on forwarded status"))?;
    assert_eq!(error_detail.domain, zinder_proto::ZINDER_ERROR_DOMAIN);
    assert_eq!(
        error_detail.reason,
        ops::ErrorReason::UnsupportedWalletEncoding.as_str_name()
    );

    drop(client);
    wallet_cancel.cancel();
    wallet_server.await??;
    cancel.cancel();
    server_task.await??;
    Ok(())
}

#[tokio::test]
async fn native_balance_batch_deduplicates_selectors_at_a_retained_epoch() -> eyre::Result<()> {
    let chain = balance_chain()?;
    let activations = sample_regtest_upgrade_activations();
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(2)),
        &activations,
    )?;
    let temporary = tempfile::tempdir()?;
    let config = balance_pair_config(&writer, temporary.path())?;
    let mut wallet_primary = zinder_wallet_rocksdb::build_wallet_from_canonical(
        writer.canonical_primary()?,
        &config.wallet_primary_path,
        zinder_wallet_rocksdb::RocksDbWalletBuildOptions::for_local_tests(),
    )?;
    let cancel = CancellationToken::new();
    let (writer_status, writer_endpoint, control_task) =
        serve_balance_writer_status(writer.canonical_primary()?, cancel.clone()).await?;
    let ingest_control =
        zinder_query::AdmittedIngestControl::connect(&writer_endpoint, None, Network::ZcashRegtest)
            .await?;
    let (publisher, slot) =
        zinder_query::WalletServingPairPublisher::bootstrap_with_admitted_ingest_control(
            config.clone(),
            zinder_query::WalletServingReadiness::new(zinder_runtime::Readiness::new(
                zinder_runtime::ReadinessState::starting(),
            )),
            &ingest_control,
        )
        .await?;
    let drained = CancellationToken::new();
    let publisher_task = publisher.spawn(cancel.clone(), drained.clone());
    let (mut client, wallet_task, _ingest) =
        serve_balance_query(slot.clone(), cancel.clone()).await?;

    let old_epoch = slot.capture_ephemeral().chain_epoch();
    let current = client
        .wallet
        .transparent_address_balances(balance_batch(None))
        .await?
        .into_inner();
    assert_balance_batch(&current, old_epoch, 18);

    let mut publication = slot.subscribe_publications();
    let fence = writer.append_live_block(&chain)?;
    project_balance_epoch(
        &mut wallet_primary,
        &config,
        &activations,
        writer.canonical_primary()?,
    )?;

    writer_status.send_replace(balance_writer_status(writer.canonical_primary()?));
    tokio::time::timeout(Duration::from_secs(5), async {
        while slot.capture_ephemeral().chain_epoch().id != fence.chain_epoch_id() {
            publication.changed().await?;
        }
        Ok::<(), tokio::sync::watch::error::RecvError>(())
    })
    .await??;

    let new_epoch = slot.capture_ephemeral().chain_epoch();
    assert_ne!(new_epoch.id, old_epoch.id);
    let current = client
        .wallet
        .transparent_address_balances(balance_batch(None))
        .await?
        .into_inner();
    assert_balance_batch(&current, new_epoch, 39);
    let pinned = client
        .wallet
        .transparent_address_balances(balance_batch(Some(old_epoch.id)))
        .await?
        .into_inner();
    assert_balance_batch(&pinned, old_epoch, 18);

    drop(client);
    drop(slot);
    cancel.cancel();
    wallet_task.await??;
    drained.cancel();
    publisher_task.await??;
    control_task.await??;
    Ok(())
}

fn project_balance_epoch(
    wallet_primary: &mut zinder_wallet_rocksdb::RocksDbWalletBuildOutcome,
    config: &zinder_query::WalletServingPairConfig,
    activations: &zinder_core::NetworkUpgradeActivations,
    canonical_primary: &zinder_store::RocksDbCanonicalStore,
) -> eyre::Result<()> {
    let anchor = canonical_primary.append_anchor()?;
    let fence = anchor.event_fence();
    let source = wallet_primary.report.canonical_source_identity();
    let replay = zinder_store::RocksDbCanonicalSecondary::open_ready(
        &config.canonical_primary_path,
        config
            .canonical_secondary_root
            .with_file_name("projector-secondary"),
        activations,
        config.canonical_requirements.clone(),
        config.canonical_reorg_policy,
        config.canonical_resource_budget,
    )?;
    let replay_range = zinder_core::BlockHeightRange::inclusive(
        fence.visible_tip().height,
        fence.visible_tip().height,
    );
    let cursor = source.source_position().event_cursor.as_bytes();
    let events = replay.canonical_event_history(
        zinder_store::CanonicalEventHistoryRequest::new(Some(&cursor), std::num::NonZeroU32::MIN),
    )?;
    wallet_primary.store.reconcile_canonical_event_sequence(
        source,
        &events,
        fence,
        anchor.settled_tip(),
        None,
        replay_range,
        std::num::NonZeroU64::MIN.saturating_add(1024 * 1024 - 1),
        replay.scan_canonical_replay_range(replay_range)?,
    )?;

    Ok(())
}

fn balance_chain() -> eyre::Result<ChainFixture> {
    use zinder_core::{TransparentOutPoint, TransparentUnspentOutput};

    let mut chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    for (height, address, amount) in [(1, 0x51, 5), (2, 0x52, 13), (3, 0x51, 21)] {
        let block = chain
            .block_at(BlockHeight::new(height))
            .ok_or_else(|| eyre!("missing block {height}"))?;
        let output = TransparentUnspentOutput::new(
            vec![address],
            TransparentOutPoint::new(TransactionId::from_bytes([u8::try_from(height)?; 32]), 0),
            amount,
            block.height,
            block.hash,
        );
        chain = chain.with_address_output_index(output);
    }
    Ok(chain)
}

fn balance_batch(at_epoch_id: Option<ChainEpochId>) -> wallet::TransparentAddressBalancesRequest {
    wallet::TransparentAddressBalancesRequest {
        addresses: [0x52, 0x51, 0x52]
            .into_iter()
            .map(|address| wallet::AddressLookup {
                selector: Some(wallet::address_lookup::Selector::LockHash(
                    zinder_core::TransparentLockHash::of_script_pub_key(&[address])
                        .as_bytes()
                        .to_vec(),
                )),
            })
            .collect(),
        at_epoch_id: at_epoch_id.map(ChainEpochId::value),
        at_visible_tip: None,
    }
}

fn assert_balance_batch(
    balance: &wallet::TransparentAddressBalancesResponse,
    epoch: ChainEpoch,
    confirmed_zat: u64,
) {
    assert_eq!(balance.address_count, 2);
    assert_eq!(balance.confirmed_zat, confirmed_zat);
    let chain_view = balance.chain_view.as_ref();
    assert_eq!(
        chain_view.and_then(|chain_view| chain_view.chain_epoch.as_ref()),
        zinder_store::chain_view_message(epoch).chain_epoch.as_ref()
    );
    assert!(
        chain_view.is_some_and(|chain_view| chain_view.coverage.is_some()),
        "the balance states its coverage"
    );
    assert_eq!(
        chain_view.and_then(|chain_view| chain_view.freshness.clone()),
        with_unattested_freshness(zinder_store::chain_view_message(epoch)).freshness
    );
}

fn balance_pair_config(
    writer: &CanonicalWriterFixture,
    directory: &std::path::Path,
) -> eyre::Result<zinder_query::WalletServingPairConfig> {
    Ok(zinder_query::WalletServingPairConfig {
        canonical_primary_path: writer.canonical_primary_path().to_owned(),
        canonical_secondary_root: directory.join("canonical-secondaries"),
        wallet_primary_path: directory.join("wallet-primary"),
        wallet_secondary_root: directory.join("wallet-secondaries"),
        network: Network::ZcashRegtest,
        canonical_requirements: zinder_store::CanonicalStoreRequirements::for_blob_retention(
            RawBlobRetention::None,
        ),
        canonical_reorg_policy: writer.canonical_primary()?.reorg_policy(),
        canonical_resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
        wallet_resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
        catchup_interval: Duration::from_millis(10),
        convergence_timeout: Duration::from_secs(2),
        convergence_attempts: std::num::NonZeroU8::MIN.saturating_add(3),
        replica_lag_threshold_chain_epochs: 4,
        serving_pair_staleness_ceiling: Duration::from_secs(30),
        epoch_pin_retention: zinder_query::EpochPinRetention::default(),
    })
}

async fn serve_balance_query(
    slot: WalletServingPairSlot,
    cancel: CancellationToken,
) -> eyre::Result<(
    NativeIndexClients<tonic::transport::Channel>,
    GrpcServerTask,
    zinder_testkit::IngestControlFixture,
)> {
    let (ingest, ingest_fixture) = crate::common::admitted_ingest_control_fixture().await?;
    let adapter = NativeIndexGrpcAdapter::new(
        WalletServingQuery::from_admitted_native_serving_pair(slot, ingest),
        WalletEndpointMetadata::default(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(
        Server::builder()
            .add_routes(adapter.into_routes())
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                cancel.cancelled_owned(),
            ),
    );
    Ok((
        NativeIndexClients::connect(endpoint).await?,
        server,
        ingest_fixture,
    ))
}

type GrpcServerTask = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

async fn serve_balance_writer_status(
    store: &zinder_store::RocksDbCanonicalStore,
    cancel: CancellationToken,
) -> eyre::Result<(
    tokio::sync::watch::Sender<ingest::CanonicalWriterStatusResponse>,
    String,
    GrpcServerTask,
)> {
    use ingest::canonical_control_server::CanonicalControlServer;

    let (status, current) = tokio::sync::watch::channel(balance_writer_status(store));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(
        Server::builder()
            .add_service(CanonicalControlServer::new(BalanceWriterStatus(current)))
            .add_service(IngestControlServer::new(
                zinder_testkit::IngestControlFixtureService::new(Network::ZcashRegtest),
            ))
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                cancel.cancelled_owned(),
            ),
    );
    Ok((status, endpoint, server))
}

fn balance_writer_status(
    store: &zinder_store::RocksDbCanonicalStore,
) -> ingest::CanonicalWriterStatusResponse {
    use ingest::{CanonicalWriterFence, CanonicalWriterStatusResponse};

    let fence = store.event_fence();
    CanonicalWriterStatusResponse {
        network_name: zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest)
            .to_owned(),
        fence: Some(CanonicalWriterFence {
            chain_epoch_id: fence.chain_epoch_id().value(),
            event_sequence: fence.chain_event_sequence(),
            visible_tip_height: fence.visible_tip().height.value(),
            visible_tip_hash: fence.visible_tip().hash.as_bytes().to_vec(),
            visible_block_count: fence.sequence_digest().block_count(),
            canonical_sequence_digest: fence.sequence_digest().as_bytes().to_vec(),
        }),
        oldest_retained_event_sequence: 1,
        network_upgrade_schedule: store.network_upgrade_schedule().map(|schedule| {
            zinder_proto::wire::encode_canonical_network_upgrade_schedule(
                schedule.activations(),
                schedule.revision(),
            )
        }),
        ..CanonicalWriterStatusResponse::default()
    }
}

struct BalanceWriterStatus(tokio::sync::watch::Receiver<ingest::CanonicalWriterStatusResponse>);

#[tonic::async_trait]
impl ingest::canonical_control_server::CanonicalControl for BalanceWriterStatus {
    async fn writer_status(
        &self,
        _: Request<ingest::CanonicalWriterStatusRequest>,
    ) -> Result<Response<ingest::CanonicalWriterStatusResponse>, Status> {
        Ok(Response::new(self.0.borrow().clone()))
    }

    async fn event_page(
        &self,
        _: Request<ingest::CanonicalEventPageRequest>,
    ) -> Result<Response<ingest::CanonicalEventPageResponse>, Status> {
        Err(Status::unimplemented("fixture only serves writer status"))
    }

    async fn create_owner_checkpoint(
        &self,
        _: Request<ingest::CreateCanonicalOwnerCheckpointRequest>,
    ) -> Result<Response<ingest::CreateCanonicalOwnerCheckpointResponse>, Status> {
        Err(Status::unimplemented("fixture only serves writer status"))
    }

    async fn readmit_owner_checkpoint(
        &self,
        _: Request<ingest::ReadmitCanonicalOwnerCheckpointRequest>,
    ) -> Result<Response<ingest::CreateCanonicalOwnerCheckpointResponse>, Status> {
        Err(Status::unimplemented("fixture only serves writer status"))
    }

    async fn acquire_projection_build_lease(
        &self,
        _: Request<ingest::AcquireCanonicalProjectionBuildLeaseRequest>,
    ) -> Result<Response<ingest::CanonicalProjectionBuildLeaseResponse>, Status> {
        Err(Status::unimplemented("fixture only serves writer status"))
    }

    async fn renew_projection_build_lease(
        &self,
        _: Request<ingest::RenewCanonicalProjectionBuildLeaseRequest>,
    ) -> Result<Response<ingest::CanonicalProjectionBuildLeaseResponse>, Status> {
        Err(Status::unimplemented("fixture only serves writer status"))
    }

    async fn release_projection_build_lease(
        &self,
        _: Request<ingest::ReleaseCanonicalProjectionBuildLeaseRequest>,
    ) -> Result<Response<ingest::ReleaseCanonicalProjectionBuildLeaseResponse>, Status> {
        Err(Status::unimplemented("fixture only serves writer status"))
    }
}

#[test]
fn query_config_resolves_and_prints_bounded_epoch_pin_retention() -> eyre::Result<()> {
    use zinder_query::runtime::{
        QueryConfigOverrides, load_query_config_with_env, query_config_toml,
    };

    let load = |seconds: Option<&str>| {
        let environment = [
            ("ZINDER_NETWORK__NAME", "zcash-regtest"),
            ("ZINDER_INGEST_CONTROL__ADDR", "http://127.0.0.1:9101"),
        ]
        .into_iter()
        .chain(seconds.map(|seconds| ("ZINDER_QUERY__EPOCH_PIN_RETENTION_SECONDS", seconds)))
        .map(|(key, setting)| (key.to_owned(), setting.to_owned()));
        load_query_config_with_env(None, QueryConfigOverrides::default(), environment)
    };

    assert_eq!(load(None)?.epoch_pin_retention.seconds(), 60);
    let configured = load(Some("180"))?;
    assert_eq!(configured.epoch_pin_retention.seconds(), 180);
    assert!(query_config_toml(&configured)?.contains("epoch_pin_retention_seconds = 180"));
    for outside_bound in ["59", "301"] {
        let error = load(Some(outside_bound))
            .err()
            .ok_or_else(|| eyre!("accepted an invalid retention"))?;
        assert!(
            error
                .to_string()
                .contains("query.epoch_pin_retention_seconds")
        );
    }
    Ok(())
}
