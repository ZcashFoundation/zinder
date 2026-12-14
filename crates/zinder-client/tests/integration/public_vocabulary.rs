//! Public SDK vocabulary must remain independent of generated protobuf names.

use zinder_client::{Capability, CapabilityDescriptor, ErrorReason, ServerInfo};
use zinder_proto::capabilities::{
    CHAIN_EVENTS_CHAIN_V1, CHAIN_EVENTS_RESUME_POINT_V1, CHAIN_READ_BLOCK_ID_BY_SELECTOR_V1,
    CHAIN_READ_COMPACT_BLOCK_IRONWOOD_V2, CHAIN_READ_COMPACT_BLOCK_RANGE_V2,
    CHAIN_READ_FULL_BLOCK_AT_V1, CHAIN_READ_FULL_BLOCK_RANGE_V1,
    CHAIN_READ_NETWORK_UPGRADE_ACTIVATIONS_V1, CHAIN_READ_SERVER_INFO_V2,
    CHAIN_READ_SETTLED_TIP_BLOCK_V1, CHAIN_READ_SUBTREE_ROOTS_IN_RANGE_V1,
    CHAIN_READ_SUBTREE_ROOTS_IRONWOOD_V1, CHAIN_READ_TRANSACTION_BY_ID_V3,
    CHAIN_READ_TREE_STATE_AT_HEIGHT_V2, CHAIN_READ_VISIBLE_TIP_BLOCK_V1,
    WALLET_ADDRESS_TRANSPARENT_HISTORY_V2, WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V2,
    WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V2,
};

#[test]
fn wallet_capabilities_use_client_owned_exact_match_vocabulary() {
    for (capability, expected) in [
        (Capability::FullBlock, CHAIN_READ_FULL_BLOCK_AT_V1),
        (Capability::FullBlockRange, CHAIN_READ_FULL_BLOCK_RANGE_V1),
        (
            Capability::NetworkUpgradeActivations,
            CHAIN_READ_NETWORK_UPGRADE_ACTIVATIONS_V1,
        ),
    ] {
        assert_eq!(capability.as_str(), expected);
    }
}

#[test]
fn wallet_sync_capabilities_use_client_owned_exact_match_vocabulary() {
    for (capability, expected) in [
        (Capability::ServerInfo, CHAIN_READ_SERVER_INFO_V2),
        (Capability::VisibleTipBlock, CHAIN_READ_VISIBLE_TIP_BLOCK_V1),
        (Capability::SettledTipBlock, CHAIN_READ_SETTLED_TIP_BLOCK_V1),
        (
            Capability::BlockIdBySelector,
            CHAIN_READ_BLOCK_ID_BY_SELECTOR_V1,
        ),
        (
            Capability::CompactBlockRange,
            CHAIN_READ_COMPACT_BLOCK_RANGE_V2,
        ),
        (
            Capability::CompactBlockIronwood,
            CHAIN_READ_COMPACT_BLOCK_IRONWOOD_V2,
        ),
        (Capability::TreeState, CHAIN_READ_TREE_STATE_AT_HEIGHT_V2),
        (
            Capability::SubtreeRoots,
            CHAIN_READ_SUBTREE_ROOTS_IN_RANGE_V1,
        ),
        (
            Capability::SubtreeRootsIronwood,
            CHAIN_READ_SUBTREE_ROOTS_IRONWOOD_V1,
        ),
        (Capability::Transaction, CHAIN_READ_TRANSACTION_BY_ID_V3),
        (
            Capability::TransparentAddressUnspentOutputs,
            WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V2,
        ),
        (
            Capability::TransparentAddressHistory,
            WALLET_ADDRESS_TRANSPARENT_HISTORY_V2,
        ),
        (
            Capability::TransparentOutpointSpendStatus,
            WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V2,
        ),
        (Capability::ChainEvents, CHAIN_EVENTS_CHAIN_V1),
        (
            Capability::ChainEventsResumePoint,
            CHAIN_EVENTS_RESUME_POINT_V1,
        ),
    ] {
        assert_eq!(capability.as_str(), expected);
    }
}

#[test]
fn future_capability_and_error_reason_values_are_preserved() {
    let capability = Capability::Unknown("wallet.read.future_v7".to_owned());
    assert_eq!(capability.as_str(), "wallet.read.future_v7");

    let reason = ErrorReason::from_wire_name("FUTURE_SERVER_REASON");
    assert_eq!(
        reason,
        ErrorReason::Unknown("FUTURE_SERVER_REASON".to_owned())
    );
    assert_eq!(reason.as_str(), "FUTURE_SERVER_REASON");
}

#[allow(
    dead_code,
    reason = "compile-time guard for the client-owned server descriptor"
)]
fn server_info_supports_typed_capabilities(server_info: &ServerInfo) {
    let _ = server_info.supports(Capability::FullBlock);
    let _ = server_info.has("wallet.read.future_v7");
}
