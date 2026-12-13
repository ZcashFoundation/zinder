#![allow(
    missing_docs,
    reason = "Integration test names describe the capability-registry contract under test."
)]

use std::collections::BTreeSet;

use zinder_proto::capabilities::{
    AdvertisePolicy, CAPABILITIES, CHAIN_READ_FULL_BLOCK_AT_V1, CHAIN_READ_FULL_BLOCK_RANGE_V1,
    CHAIN_READ_TRANSACTION_BY_ID_V3, CHAIN_READ_TRANSACTION_BYTES_V1,
    CHAIN_READ_TRANSACTION_BYTES_V2, CapabilitySurface, EXPLORER_MEMPOOL_EVENT_COUNTS_V1,
    EXPLORER_PAID_FEE_DISTRIBUTION_V1, EXPLORER_VALUE_POOL_BALANCE_HISTORY_V1,
    EXPLORER_VALUE_POOL_SUMMARY_V1, ExplorerReadiness, capabilities_for_surface,
};

use zinder_proto::v1::chain::IndexServerInfo;

fn explorer_policy(capability: &str) -> Option<AdvertisePolicy> {
    capabilities_for_surface(CapabilitySurface::Explorer)
        .find(|spec| spec.string == capability)
        .map(|spec| spec.policy)
}

fn chain_policy(capability: &str) -> Option<AdvertisePolicy> {
    capabilities_for_surface(CapabilitySurface::Chain)
        .find(|spec| spec.string == capability)
        .map(|spec| spec.policy)
}

#[test]
fn native_index_registries_preserve_table_order_and_unique_identifiers() {
    for surface in [CapabilitySurface::Chain, CapabilitySurface::Wallet] {
        let capabilities: Vec<&str> = capabilities_for_surface(surface)
            .map(|spec| spec.string)
            .collect();
        let registry_capabilities: Vec<&str> = CAPABILITIES
            .iter()
            .filter(|spec| spec.surface == surface)
            .map(|spec| spec.string)
            .collect();
        let unique_capabilities: BTreeSet<&str> = capabilities.iter().copied().collect();

        assert_ne!(capabilities, [] as [&str; 0]);
        assert_eq!(capabilities, registry_capabilities);
        assert_eq!(
            capabilities.len(),
            unique_capabilities.len(),
            "{surface:?} capability identifiers must be unique"
        );
    }
}

#[test]
fn native_index_surfaces_follow_their_namespace_and_service() {
    for spec in CAPABILITIES {
        let (prefix, service) = match spec.surface {
            CapabilitySurface::Chain => ("chain.", "zinder.v1.chain.ChainIndex."),
            CapabilitySurface::Wallet => ("wallet.", "zinder.v1.wallet.WalletIndex."),
            CapabilitySurface::Explorer | CapabilitySurface::Ingest | _ => continue,
        };
        assert!(
            spec.string.starts_with(prefix),
            "{} is on the {:?} surface",
            spec.string,
            spec.surface
        );
        if let Some(method) = spec.method {
            assert!(
                method.starts_with(service),
                "{} gates {method}",
                spec.string
            );
        }
    }
}

#[test]
fn chain_registry_records_requirements_without_resolving_runtime_support() {
    assert_eq!(
        chain_policy(CHAIN_READ_FULL_BLOCK_AT_V1),
        Some(AdvertisePolicy::RequiresBlockBlobs)
    );
    assert_eq!(
        chain_policy(CHAIN_READ_FULL_BLOCK_RANGE_V1),
        Some(AdvertisePolicy::RequiresBlockBlobs)
    );
    assert_eq!(
        chain_policy(CHAIN_READ_TRANSACTION_BYTES_V1),
        Some(AdvertisePolicy::RequiresTransactionBlobs)
    );
    assert_eq!(
        chain_policy(CHAIN_READ_TRANSACTION_BYTES_V2),
        Some(AdvertisePolicy::RequiresTransactionBodies)
    );
    assert_eq!(
        chain_policy(CHAIN_READ_TRANSACTION_BY_ID_V3),
        Some(AdvertisePolicy::AlwaysOn)
    );
}

#[test]
fn wallet_only_policies_do_not_satisfy_other_surfaces() {
    let readiness = ExplorerReadiness {
        chain_index_online: true,
        canonical_store_online: true,
        materialized_view_store_online: true,
        prevout_resolution_online: true,
        ..ExplorerReadiness::default()
    };
    assert!(!AdvertisePolicy::RequiresBlockBlobs.explorer_satisfied(readiness));
    assert!(!AdvertisePolicy::RequiresTransactionBlobs.explorer_satisfied(readiness));
    assert!(!AdvertisePolicy::RequiresTransactionBodies.explorer_satisfied(readiness));
    assert!(!AdvertisePolicy::RequiresBlockBlobs.ingest_satisfied(true));
    assert!(!AdvertisePolicy::RequiresTransactionBlobs.ingest_satisfied(true));
    assert!(!AdvertisePolicy::RequiresTransactionBodies.ingest_satisfied(true));
}

#[test]
fn transaction_history_policies_require_typed_projection_readiness_and_chain_index() {
    let available = ExplorerReadiness {
        chain_index_online: true,
        transaction_history_available: true,
        ..ExplorerReadiness::default()
    };
    assert!(AdvertisePolicy::RequiresTransactionHistory.explorer_satisfied(available));
    assert!(!AdvertisePolicy::RequiresCompleteTransactionHistory.explorer_satisfied(available));

    let complete = ExplorerReadiness {
        transaction_history_complete: true,
        ..available
    };
    assert!(AdvertisePolicy::RequiresCompleteTransactionHistory.explorer_satisfied(complete));
    let disconnected = ExplorerReadiness {
        chain_index_online: false,
        ..complete
    };
    assert!(!AdvertisePolicy::RequiresTransactionHistory.explorer_satisfied(disconnected));
    assert!(!AdvertisePolicy::RequiresCompleteTransactionHistory.explorer_satisfied(disconnected));
}

#[test]
fn explorer_value_pool_and_mempool_count_policies_require_runtime_support() {
    let readiness = ExplorerReadiness {
        chain_index_online: true,
        materialized_view_store_online: true,
        ..ExplorerReadiness::default()
    };
    let chain_index = IndexServerInfo {
        common: Some(zinder_proto::v1::ops::ServerInfo {
            capabilities: vec![
                zinder_proto::capabilities::Capability::ChainValuePools
                    .as_str()
                    .into(),
            ],
            ..Default::default()
        }),
        ..Default::default()
    };
    let summary = AdvertisePolicy::RequiresChainValuePools;
    assert_eq!(
        explorer_policy(EXPLORER_VALUE_POOL_SUMMARY_V1),
        Some(summary)
    );
    assert!(!summary.explorer_satisfied(readiness));
    assert!(
        !summary.explorer_satisfied_with_chain_index(readiness, Some(&IndexServerInfo::default()))
    );
    assert!(summary.explorer_satisfied_with_chain_index(readiness, Some(&chain_index)));
    assert!(
        !summary
            .explorer_satisfied_with_chain_index(ExplorerReadiness::default(), Some(&chain_index))
    );
    for capability in [
        EXPLORER_PAID_FEE_DISTRIBUTION_V1,
        EXPLORER_MEMPOOL_EVENT_COUNTS_V1,
        EXPLORER_VALUE_POOL_BALANCE_HISTORY_V1,
    ] {
        assert_eq!(explorer_policy(capability), Some(AdvertisePolicy::Unserved));
    }
    assert!(
        !AdvertisePolicy::Unserved
            .explorer_satisfied_with_chain_index(readiness, Some(&chain_index))
    );
}

/// Retired capabilities.
///
/// The strings stay out of the registry so no runtime can advertise them again
/// by accident. ADR-0017 records the transparent ones, retired because no
/// packaged consumer owned them, with the old-to-new mapping. Those retired at
/// contract revision 18 key a transparent coin by its untagged script hash and
/// know no post-quantum key: the address reads, rankings, activity, deltas,
/// and search, and every message that carries a mempool entry, which can now
/// be opaque, or a spending input's index.
const RETIRED_CAPABILITIES: &[&str] = &[
    "wallet.read.transparent_outputs_by_outpoint_v1",
    "wallet.read.transparent_spends_by_outpoint_v1",
    "wallet.read.transparent_unspent_outputs_by_outpoint_v1",
    "wallet.read.transparent_utxo_set_summary_v1",
    "wallet.read.transparent_utxo_set_commitment_v1",
    "wallet.mempool.transparent_outputs_by_address_v1",
    "wallet.mempool.transparent_spends_by_outpoint_v1",
    "wallet.mempool.transparent_outputs_by_outpoint_v1",
    "wallet.address.transparent_balance_v1",
    "explorer.utxo_set.summary_v1",
    "explorer.utxo_set.commitment_v1",
    "ingest.control.transparent_mempool_outputs_by_address_v1",
    "ingest.control.transparent_mempool_spends_by_outpoint_v1",
    "ingest.control.transparent_mempool_outputs_by_outpoint_v1",
    "wallet.read.transaction_by_id_v2",
    "wallet.snapshot.mempool_v3",
    "wallet.events.mempool_v2",
    "ingest.control.mempool_snapshot_v3",
    "ingest.control.mempool_transaction_v2",
    "ingest.control.mempool_events_v2",
    "wallet.address.transparent_balances_v1",
    "wallet.address.transparent_batch_unspent_outputs_v1",
    "wallet.address.transparent_unspent_outputs_v1",
    "wallet.address.transparent_history_v1",
    "wallet.read.transparent_outpoint_spend_status_v1",
    "explorer.transparent_address.ranking_v1",
    "explorer.transparent_address.activity_v2",
    "explorer.transparent_address.deltas_v1",
    "explorer.transaction.detail_v4",
    "explorer.search_v1",
];

#[test]
fn retired_capabilities_stay_out_of_the_registry() {
    let registered: BTreeSet<&str> = CAPABILITIES.iter().map(|spec| spec.string).collect();
    for retired in RETIRED_CAPABILITIES {
        assert!(
            !registered.contains(retired),
            "{retired} is retired and must not be registered"
        );
    }
}
