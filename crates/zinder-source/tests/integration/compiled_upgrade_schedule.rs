//! The upgrade table Zinder relays from the certified node matches the
//! schedule the pinned `zcash_protocol` cohort compiles in.
//!
//! Zinder serves the table its node announces in `getblockchaininfo`, and a
//! wallet built on the same cohort refuses to start, or schedules a shutdown,
//! when that table differs from its own schedule. These tests parse the
//! recorded responses through the production JSON-RPC path and fail when any
//! branch id or activation height through NU8 differs from the cohort.

use std::{collections::HashMap, time::Duration};

use serde_json::value::RawValue;
use zinder_core::{
    BlockHeight, ConsensusBranchId, Network, NetworkUpgradeActivation, NetworkUpgradeActivations,
};
use zinder_source::{NodeAuth, NodeSource, ZebraJsonRpcSource};
use zinder_testkit::{
    JsonRpcTestServer, RpcReply, ZEBRA_MAINNET_BLOCKCHAIN_INFO, ZEBRA_TESTNET_BLOCKCHAIN_INFO,
    compiled_schedule_divergences, method,
};

/// Serves a recorded `getblockchaininfo` response, key order intact, and
/// returns the table the source parses from it.
async fn relayed_table(
    network: Network,
    recorded_response: &str,
) -> eyre::Result<NetworkUpgradeActivations> {
    let mut envelope: HashMap<String, Box<RawValue>> = serde_json::from_str(recorded_response)?;
    let recorded_result = envelope
        .remove("result")
        .ok_or_else(|| eyre::eyre!("the recorded response must hold a result"))?;
    let server = JsonRpcTestServer::start([
        method("getblockchaininfo").reply(RpcReply::ResultJson(recorded_result))
    ])?;
    let source = ZebraJsonRpcSource::new(
        network,
        server.url(),
        NodeAuth::None,
        Duration::from_secs(5),
    )?;
    Ok(source.fetch_network_upgrade_activations().await?)
}

#[tokio::test]
async fn relayed_mainnet_table_matches_the_compiled_schedule_through_nu8() -> eyre::Result<()> {
    let table = relayed_table(Network::ZcashMainnet, ZEBRA_MAINNET_BLOCKCHAIN_INFO).await?;

    assert_eq!(compiled_schedule_divergences(&table), Vec::<String>::new());
    assert_eq!(
        table.activation_height_by_name("NU8"),
        Some(BlockHeight::new(3_685_000))
    );
    Ok(())
}

#[tokio::test]
async fn relayed_testnet_table_matches_the_compiled_schedule_through_nu8() -> eyre::Result<()> {
    let table = relayed_table(Network::ZcashTestnet, ZEBRA_TESTNET_BLOCKCHAIN_INFO).await?;

    assert_eq!(compiled_schedule_divergences(&table), Vec::<String>::new());
    assert_eq!(
        table.activation_height_by_name("NU8"),
        Some(BlockHeight::new(4_726_000))
    );
    Ok(())
}

/// Replaces the entry for `branch_id` with `replacement`, or drops it.
fn with_entry(
    table: &NetworkUpgradeActivations,
    branch_id: u32,
    replacement: Option<NetworkUpgradeActivation>,
) -> eyre::Result<NetworkUpgradeActivations> {
    let entries = table
        .activations()
        .iter()
        .filter(|activation| activation.branch_id != ConsensusBranchId::new(branch_id))
        .cloned()
        .chain(replacement)
        .collect();
    Ok(NetworkUpgradeActivations::new(table.network(), entries)?)
}

#[tokio::test]
async fn any_change_through_nu8_is_a_divergence() -> eyre::Result<()> {
    const NU8: u32 = 0x42e1_3092;
    const NU6_3: u32 = 0x37a5_165b;
    for (network, recorded) in [
        (Network::ZcashMainnet, ZEBRA_MAINNET_BLOCKCHAIN_INFO),
        (Network::ZcashTestnet, ZEBRA_TESTNET_BLOCKCHAIN_INFO),
    ] {
        let table = relayed_table(network, recorded).await?;
        let nu8_height = table
            .activation_height_by_branch_id(ConsensusBranchId::new(NU8))
            .ok_or_else(|| eyre::eyre!("the recorded table must carry NU8"))?;

        let moved_height = with_entry(
            &table,
            NU8,
            Some(NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(NU8),
                activation_height: BlockHeight::new(nu8_height.value() + 1),
                name: "NU8".to_owned(),
            }),
        )?;
        let missing_upgrade = with_entry(&table, NU6_3, None)?;
        let changed_branch_id = with_entry(
            &table,
            NU8,
            Some(NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(NU8 ^ 1),
                activation_height: nu8_height,
                name: "NU8".to_owned(),
            }),
        )?;
        let unknown_with_height = with_entry(
            &table,
            0xdead_beef,
            Some(NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0xdead_beef),
                activation_height: BlockHeight::new(nu8_height.value() + 10),
                name: "Unknown".to_owned(),
            }),
        )?;

        // A changed branch id both drops NU8 and adds an unknown upgrade.
        for (case, changed, expected_divergences) in [
            ("moved NU8 height", moved_height, 1),
            ("missing NU6.3", missing_upgrade, 1),
            ("changed NU8 branch id", changed_branch_id, 2),
            ("unknown upgrade with a height", unknown_with_height, 1),
        ] {
            let divergences = compiled_schedule_divergences(&changed);
            assert_eq!(
                divergences.len(),
                expected_divergences,
                "{network:?}: {case} is reported once per difference: {divergences:?}"
            );
        }
    }
    Ok(())
}
