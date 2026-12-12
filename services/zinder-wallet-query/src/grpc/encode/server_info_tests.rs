//! `WalletServerInfo` assembly from admitted query capabilities and node evidence.

use zinder_proto::capabilities::{
    WALLET_BROADCAST_TRANSACTION_V1, WALLET_EVENTS_MEMPOOL_V3,
    WALLET_READ_BLOCK_HEADER_BY_SELECTOR_V1, WALLET_READ_BLOCK_ID_BY_SELECTOR_V1,
    WALLET_READ_COMPACT_BLOCK_RANGE_V2, WALLET_READ_FULL_BLOCK_AT_V1,
    WALLET_READ_FULL_BLOCK_RANGE_V1, WALLET_READ_NETWORK_UPGRADE_ACTIVATIONS_V1,
    WALLET_READ_SERVER_INFO_V2, WALLET_READ_SETTLED_TIP_BLOCK_V1, WALLET_READ_TRANSACTION_BY_ID_V3,
    WALLET_READ_TRANSACTION_BYTES_V1, WALLET_READ_TRANSACTION_BYTES_V2,
    WALLET_READ_TREE_STATE_AT_HEIGHT_V2, WALLET_READ_VISIBLE_TIP_BLOCK_V1,
    WALLET_SNAPSHOT_MEMPOOL_V4,
};
use zinder_source::{NodeCapabilities, NodeCapability};
use zinder_store::RawBlobRetention;
use zinder_testkit::IngestControlFixture;

use super::{
    NativeWalletEndpointCapabilities, UpstreamNodeCapabilities, WalletEndpointMetadata,
    build_wallet_server_info,
};
use crate::AdmittedIngestControl;

#[tokio::test]
async fn build_wallet_server_info_populates_node_when_upstream_known()
-> Result<(), Box<dyn std::error::Error>> {
    let ingest_fixture = IngestControlFixture::spawn(zinder_core::Network::ZcashRegtest).await?;
    let admitted_ingest_control = AdmittedIngestControl::connect(
        ingest_fixture.endpoint(),
        None,
        zinder_core::Network::ZcashRegtest,
    )
    .await?;
    let metadata = WalletEndpointMetadata::default();
    let capabilities = NativeWalletEndpointCapabilities::for_admitted_native_wallet_query(
        RawBlobRetention::None,
        &admitted_ingest_control,
    );
    let mut upstream = UpstreamNodeCapabilities::from_probed(NodeCapabilities::new([
        NodeCapability::SubtreeRoots,
        NodeCapability::TransactionBroadcast,
    ])?);
    upstream.version = Some("2.4.0".to_owned());

    let descriptor = build_wallet_server_info(metadata, &capabilities, Some(&upstream));
    let Some(node) = descriptor.node else {
        unreachable!("node field must always be set")
    };
    assert_eq!(node.version.as_deref(), Some("2.4.0"));
    assert_eq!(node.capabilities.len(), 2);
    assert!(
        node.capabilities
            .iter()
            .any(|cap| cap == NodeCapability::TransactionBroadcast.name())
    );

    let Some(common) = descriptor.common else {
        unreachable!("common ops.ServerInfo field must always be set")
    };
    assert_eq!(common.service_name, env!("CARGO_PKG_NAME"));
    assert_eq!(common.build_git_commit, zinder_runtime::BUILD_GIT_COMMIT);
    assert_ne!(common.capabilities, [] as [std::string::String; 0]);
    ingest_fixture.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn build_wallet_server_info_emits_empty_node_when_no_upstream()
-> Result<(), Box<dyn std::error::Error>> {
    let ingest_fixture = IngestControlFixture::spawn(zinder_core::Network::ZcashRegtest).await?;
    let admitted_ingest_control = AdmittedIngestControl::connect(
        ingest_fixture.endpoint(),
        None,
        zinder_core::Network::ZcashRegtest,
    )
    .await?;
    let metadata = WalletEndpointMetadata::default();
    let capabilities = NativeWalletEndpointCapabilities::for_admitted_native_wallet_query(
        RawBlobRetention::None,
        &admitted_ingest_control,
    );
    let descriptor = build_wallet_server_info(metadata, &capabilities, None);
    let Some(node) = descriptor.node else {
        unreachable!("node field must always be set")
    };
    assert!(node.version.is_none());
    assert_eq!(node.capabilities, [] as [std::string::String; 0]);

    let Some(common) = descriptor.common else {
        unreachable!("common ops.ServerInfo field must always be set")
    };
    assert_eq!(common.network, "zcash-regtest");
    ingest_fixture.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn wallet_serving_capabilities_come_from_composed_service_evidence()
-> Result<(), Box<dyn std::error::Error>> {
    let ingest_fixture = IngestControlFixture::spawn(zinder_core::Network::ZcashRegtest).await?;
    let admitted_ingest_control = AdmittedIngestControl::connect(
        ingest_fixture.endpoint(),
        None,
        zinder_core::Network::ZcashRegtest,
    )
    .await?;
    let lean = NativeWalletEndpointCapabilities::for_admitted_native_wallet_query(
        RawBlobRetention::None,
        &admitted_ingest_control,
    );
    for always_supported in [
        WALLET_READ_VISIBLE_TIP_BLOCK_V1,
        WALLET_READ_SETTLED_TIP_BLOCK_V1,
        WALLET_READ_BLOCK_ID_BY_SELECTOR_V1,
        WALLET_READ_BLOCK_HEADER_BY_SELECTOR_V1,
        WALLET_READ_COMPACT_BLOCK_RANGE_V2,
        WALLET_READ_TREE_STATE_AT_HEIGHT_V2,
        WALLET_READ_SERVER_INFO_V2,
        WALLET_READ_NETWORK_UPGRADE_ACTIVATIONS_V1,
        WALLET_READ_TRANSACTION_BY_ID_V3,
        WALLET_SNAPSHOT_MEMPOOL_V4,
        WALLET_EVENTS_MEMPOOL_V3,
    ] {
        assert!(lean.contains(always_supported));
    }
    for structurally_absent in [
        WALLET_READ_TRANSACTION_BYTES_V1,
        WALLET_READ_TRANSACTION_BYTES_V2,
        WALLET_READ_FULL_BLOCK_AT_V1,
        WALLET_READ_FULL_BLOCK_RANGE_V1,
        WALLET_BROADCAST_TRANSACTION_V1,
    ] {
        assert!(!lean.contains(structurally_absent));
    }
    let archive_evidence = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let with_node_bytes =
        lean.with_forwarded_transaction_bytes(std::sync::Arc::clone(&archive_evidence));
    assert!(!with_node_bytes.contains(WALLET_READ_TRANSACTION_BYTES_V2));
    archive_evidence.store(true, std::sync::atomic::Ordering::Release);
    assert!(with_node_bytes.contains(WALLET_READ_TRANSACTION_BYTES_V2));
    // A node-backed promise can be withdrawn, so it is never `_v1`.
    assert!(!with_node_bytes.contains(WALLET_READ_TRANSACTION_BYTES_V1));
    assert!(
        with_node_bytes
            .iter()
            .any(|capability| capability == WALLET_READ_TRANSACTION_BYTES_V2)
    );
    assert!(!with_node_bytes.contains(WALLET_READ_FULL_BLOCK_AT_V1));
    archive_evidence.store(false, std::sync::atomic::Ordering::Release);
    assert!(
        !with_node_bytes
            .with_node_broadcast()
            .contains(WALLET_READ_TRANSACTION_BYTES_V2)
    );

    let all = NativeWalletEndpointCapabilities::for_admitted_native_wallet_query(
        RawBlobRetention::All,
        &admitted_ingest_control,
    )
    .with_node_broadcast();
    for evidence_backed in [
        WALLET_READ_FULL_BLOCK_AT_V1,
        WALLET_READ_FULL_BLOCK_RANGE_V1,
        WALLET_BROADCAST_TRANSACTION_V1,
        WALLET_READ_TRANSACTION_BY_ID_V3,
        WALLET_READ_TRANSACTION_BYTES_V1,
        WALLET_READ_TRANSACTION_BYTES_V2,
        WALLET_SNAPSHOT_MEMPOOL_V4,
        WALLET_EVENTS_MEMPOOL_V3,
    ] {
        assert!(all.contains(evidence_backed));
    }
    ingest_fixture.shutdown().await?;
    Ok(())
}
