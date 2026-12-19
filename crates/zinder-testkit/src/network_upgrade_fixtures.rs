//! Network-upgrade-activation fixtures and conversions for tests.
//!
//! Splits the activation-domain helpers out from
//! [`crate::transparent_signer`]: the signer module owns key derivation and
//! v5 transaction building, while this module owns the
//! [`zinder_core::NetworkUpgradeActivations`] shapes that tests need to drive
//! consensus-aware code paths (`MinedTransactionChainContext.consensus_branch_id`,
//! `GetLightdInfo`, transparent-signing branch-id selection).
//!
//! Three helpers and two recorded fixtures live here:
//!
//! - [`ZEBRA_MAINNET_BLOCKCHAIN_INFO`] and [`ZEBRA_TESTNET_BLOCKCHAIN_INFO`]
//!   are `getblockchaininfo` responses recorded from the certified Zebra
//!   release, the source of the upgrade table Zinder relays to wallets.
//! - [`compiled_schedule_divergences`] compares a table with the schedule the
//!   pinned `zcash_protocol` cohort compiles in, the schedule wallets built on
//!   that cohort enforce.
//!
//! - [`sample_regtest_upgrade_activations`] returns a hand-built table that
//!   matches ZFND's `z3` regtest sidecar defaults
//!   (Overwinter..Canopy at 1, NU5 at 2, NU6 at 2, NU6.1 and NU6.2 at 3,
//!   NU6.3 at 603, and NU7 at 703). Intended for in-process integration tests that
//!   exercise `GetLightdInfo` or `MinedTransactionChainContext.consensus_branch_id` without a
//!   live node. Live tests must discover the activations from the running node,
//!   not hard-code them here.
//! - [`local_network_from_activations`] converts a node-discovered
//!   [`zinder_core::NetworkUpgradeActivations`] into the
//!   [`zcash_protocol::local_consensus::LocalNetwork`] shape consumed by
//!   `TransparentTestKey::from_seed_with_local_network`. Live tests that
//!   broadcast through Zebra MUST use this; the activations come from
//!   `NodeSource::fetch_network_upgrade_activations()` and reflect
//!   what the running node is actually configured with. Mismatched heights
//!   produce an `incorrect consensus branch id` rejection from Zebra's
//!   mempool.

use zcash_protocol::consensus::{
    BlockHeight, BranchId, Network as ProtocolNetwork, NetworkUpgrade, Parameters,
};
use zcash_protocol::local_consensus::{ActivationOrderError, LocalNetwork};
use zinder_core::{
    BlockHeight as CoreBlockHeight, ConsensusBranchId, Network, NetworkUpgradeActivation,
    NetworkUpgradeActivations,
};

/// Zebra 8.0.1's Mainnet `getblockchaininfo` JSON-RPC response, recorded
/// from the certified image before it synced a block.
pub const ZEBRA_MAINNET_BLOCKCHAIN_INFO: &str =
    include_str!("../fixtures/zebra-8.0.1-mainnet-getblockchaininfo.json");

/// Zebra 8.0.1's Testnet `getblockchaininfo` JSON-RPC response, recorded
/// from the certified image before it synced a block.
pub const ZEBRA_TESTNET_BLOCKCHAIN_INFO: &str =
    include_str!("../fixtures/zebra-8.0.1-testnet-getblockchaininfo.json");

/// Upgrades every Mainnet and Testnet table must carry with the compiled
/// branch id and activation height.
const REQUIRED_THROUGH_NU8: [NetworkUpgrade; 12] = [
    NetworkUpgrade::Overwinter,
    NetworkUpgrade::Sapling,
    NetworkUpgrade::Blossom,
    NetworkUpgrade::Heartwood,
    NetworkUpgrade::Canopy,
    NetworkUpgrade::Nu5,
    NetworkUpgrade::Nu6,
    NetworkUpgrade::Nu6_1,
    NetworkUpgrade::Nu6_2,
    NetworkUpgrade::Nu6_3,
    NetworkUpgrade::Nu7,
    NetworkUpgrade::Nu8,
];

/// Lists where `activations` departs from the schedule the pinned
/// `zcash_protocol` cohort compiles in for its network.
///
/// An empty list means the table agrees. Every upgrade from Overwinter
/// through NU8 must appear with the compiled branch id and activation height,
/// and every entry must name a branch id the cohort knows, at the height the
/// cohort compiles for it. A wallet built on the cohort treats each listed
/// difference as a consensus divergence. Regtest has no compiled schedule, so
/// its table is reported as one difference.
#[must_use]
pub fn compiled_schedule_divergences(activations: &NetworkUpgradeActivations) -> Vec<String> {
    let parameters = match activations.network() {
        Network::ZcashMainnet => ProtocolNetwork::MainNetwork,
        Network::ZcashTestnet => ProtocolNetwork::TestNetwork,
        network @ (Network::ZcashRegtest | _) => {
            return vec![format!("{network:?} has no compiled upgrade schedule")];
        }
    };
    let compiled_height = |upgrade: NetworkUpgrade| {
        parameters
            .activation_height(upgrade)
            .map(|height| CoreBlockHeight::new(u32::from(height)))
    };
    let mut divergences = Vec::new();
    let mut required_branch_ids = Vec::with_capacity(REQUIRED_THROUGH_NU8.len());
    for upgrade in REQUIRED_THROUGH_NU8 {
        let branch_id = u32::from(upgrade.branch_id());
        required_branch_ids.push(branch_id);
        let served = activations.activation_height_by_branch_id(ConsensusBranchId::new(branch_id));
        match compiled_height(upgrade) {
            None => divergences.push(format!(
                "{upgrade} ({branch_id:08x}) has no compiled height; served at {served:?}"
            )),
            Some(expected) if served != Some(expected) => divergences.push(format!(
                "{upgrade} ({branch_id:08x}) is served at {served:?}, compiled at {}",
                expected.value()
            )),
            Some(_) => {}
        }
    }
    // Entries the first loop checked are not reported twice.
    for activation in activations
        .activations()
        .iter()
        .filter(|activation| !required_branch_ids.contains(&activation.branch_id.value()))
    {
        let branch_id = activation.branch_id.value();
        let compiled = BranchId::try_from(branch_id)
            .ok()
            .and_then(|branch| branch.network_upgrade())
            .map(compiled_height);
        match compiled {
            None => divergences.push(format!(
                "unknown branch id {branch_id:08x} ({}) carries height {}",
                activation.name,
                activation.activation_height.value()
            )),
            Some(height) if height != Some(activation.activation_height) => {
                divergences.push(format!(
                    "{} ({branch_id:08x}) is served at {}, compiled at {height:?}",
                    activation.name,
                    activation.activation_height.value()
                ));
            }
            Some(_) => {}
        }
    }
    divergences
}

/// Sample regtest [`NetworkUpgradeActivations`] for in-process tests.
///
/// Matches the activation heights of the captured ZFND `z3` regtest fixtures:
/// Overwinter..Canopy at 1, NU5 and NU6 at 2, NU6.1 and NU6.2 at 3, and
/// NU6.3 at 603. NU7 activates at 703, above every captured fixture height, so
/// the table carries the complete Zebra 7 upgrade sequence without changing
/// the branch of any captured block. Intended for integration tests that exercise
/// `GetLightdInfo` or `MinedTransactionChainContext.consensus_branch_id` without a live node.
/// Live tests must discover the activations from the running node, not
/// hard-code them here.
#[must_use]
#[allow(
    clippy::expect_used,
    reason = "The activation list is a hand-built fixture with unique branch ids; if construction ever fails it's a test-code bug, not a runtime condition."
)]
pub fn sample_regtest_upgrade_activations() -> NetworkUpgradeActivations {
    NetworkUpgradeActivations::new(
        zinder_core::Network::ZcashRegtest,
        vec![
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0x5ba8_1b19),
                activation_height: CoreBlockHeight::new(1),
                name: "Overwinter".to_owned(),
            },
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0x76b8_09bb),
                activation_height: CoreBlockHeight::new(1),
                name: "Sapling".to_owned(),
            },
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0x2bb4_0e60),
                activation_height: CoreBlockHeight::new(1),
                name: "Blossom".to_owned(),
            },
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0xf5b9_230b),
                activation_height: CoreBlockHeight::new(1),
                name: "Heartwood".to_owned(),
            },
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0xe9ff_75a6),
                activation_height: CoreBlockHeight::new(1),
                name: "Canopy".to_owned(),
            },
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0xc2d6_d0b4),
                activation_height: CoreBlockHeight::new(2),
                name: "NU5".to_owned(),
            },
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0xc8e7_1055),
                activation_height: CoreBlockHeight::new(2),
                name: "NU6".to_owned(),
            },
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0x4dec_4df0),
                activation_height: CoreBlockHeight::new(3),
                name: "NU6.1".to_owned(),
            },
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0x5437_f330),
                activation_height: CoreBlockHeight::new(3),
                name: "NU6.2".to_owned(),
            },
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0x37a5_165b),
                activation_height: CoreBlockHeight::new(603),
                name: "NU6.3".to_owned(),
            },
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0x7719_0ad9),
                activation_height: CoreBlockHeight::new(703),
                name: "NU7".to_owned(),
            },
        ],
    )
    .expect("hand-built regtest activations must have unique branch ids")
}

/// Builds a [`LocalNetwork`] from a node-discovered upgrade table.
///
/// Populates each consensus upgrade's activation height from the entry whose
/// `name` matches (case-insensitive). Upgrades the table does not advertise
/// stay `None`, which `zcash_primitives` reads as "not yet activated". Use
/// this for any signing path that needs to match the running node's active
/// consensus rules. The activations come from
/// `NodeSource::fetch_network_upgrade_activations()` and reflect the
/// node's `getblockchaininfo.upgrades` advertisement.
///
/// # Errors
///
/// Returns [`ActivationOrderError`] if the advertised activation heights are
/// not monotonically non-decreasing in canonical upgrade order.
pub fn local_network_from_activations(
    activations: &NetworkUpgradeActivations,
) -> Result<LocalNetwork, ActivationOrderError> {
    const UPGRADES: [(&str, NetworkUpgrade); 12] = [
        ("Overwinter", NetworkUpgrade::Overwinter),
        ("Sapling", NetworkUpgrade::Sapling),
        ("Blossom", NetworkUpgrade::Blossom),
        ("Heartwood", NetworkUpgrade::Heartwood),
        ("Canopy", NetworkUpgrade::Canopy),
        ("NU5", NetworkUpgrade::Nu5),
        ("NU6", NetworkUpgrade::Nu6),
        ("NU6.1", NetworkUpgrade::Nu6_1),
        ("NU6.2", NetworkUpgrade::Nu6_2),
        ("NU6.3", NetworkUpgrade::Nu6_3),
        ("NU7", NetworkUpgrade::Nu7),
        ("NU8", NetworkUpgrade::Nu8),
    ];

    let steps: Vec<(NetworkUpgrade, BlockHeight)> = UPGRADES
        .into_iter()
        .filter_map(|(name, upgrade)| {
            activations
                .activation_height_by_name(name)
                .map(|height| (upgrade, BlockHeight::from_u32(height.value())))
        })
        .collect();

    LocalNetwork::new(&steps)
}

#[cfg(test)]
mod tests {
    use zcash_protocol::consensus::{BlockHeight, NetworkUpgrade, Parameters as _};
    use zcash_protocol::local_consensus::ActivationOrderError;

    use super::{local_network_from_activations, sample_regtest_upgrade_activations};
    use zinder_core::{
        BlockHeight as CoreBlockHeight, ConsensusBranchId, Network, NetworkUpgradeActivation,
        NetworkUpgradeActivations,
    };

    #[test]
    fn local_network_from_activations_preserves_sample_regtest_heights()
    -> Result<(), ActivationOrderError> {
        let local = local_network_from_activations(&sample_regtest_upgrade_activations())?;
        assert_eq!(
            local.activation_height(NetworkUpgrade::Overwinter),
            Some(BlockHeight::from_u32(1))
        );
        assert_eq!(
            local.activation_height(NetworkUpgrade::Canopy),
            Some(BlockHeight::from_u32(1))
        );
        assert_eq!(
            local.activation_height(NetworkUpgrade::Nu5),
            Some(BlockHeight::from_u32(2))
        );
        assert_eq!(
            local.activation_height(NetworkUpgrade::Nu6),
            Some(BlockHeight::from_u32(2))
        );
        assert_eq!(
            local.activation_height(NetworkUpgrade::Nu6_1),
            Some(BlockHeight::from_u32(3))
        );
        assert_eq!(
            local.activation_height(NetworkUpgrade::Nu6_2),
            Some(BlockHeight::from_u32(3))
        );
        assert_eq!(
            local.activation_height(NetworkUpgrade::Nu6_3),
            Some(BlockHeight::from_u32(603))
        );
        assert_eq!(
            local.activation_height(NetworkUpgrade::Nu7),
            Some(BlockHeight::from_u32(703))
        );
        assert_eq!(local.activation_height(NetworkUpgrade::Nu8), None);
        Ok(())
    }

    #[test]
    #[allow(
        clippy::expect_used,
        reason = "Constructing a fixture activation table with unique branch IDs to test non-monotonic rejection."
    )]
    fn local_network_from_activations_rejects_non_monotonic_schedule() {
        let activations = NetworkUpgradeActivations::new(
            Network::ZcashRegtest,
            vec![
                NetworkUpgradeActivation {
                    branch_id: ConsensusBranchId::new(0xc2d6_d0b4),
                    activation_height: CoreBlockHeight::new(10),
                    name: "NU5".to_owned(),
                },
                NetworkUpgradeActivation {
                    branch_id: ConsensusBranchId::new(0xc8e7_1055),
                    activation_height: CoreBlockHeight::new(5),
                    name: "NU6".to_owned(),
                },
            ],
        )
        .expect("unique branch IDs");
        assert!(matches!(
            local_network_from_activations(&activations),
            Err(ActivationOrderError::HeightBelowEarlierUpgrade {
                upgrade: NetworkUpgrade::Nu6,
                earlier_upgrade: NetworkUpgrade::Nu5,
                ..
            })
        ));
    }
}
