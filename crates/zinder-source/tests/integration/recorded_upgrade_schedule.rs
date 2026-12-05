#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

//! The Mainnet and Testnet upgrade tables Zebra 7.1.0 reports match the
//! pinned `zcash_protocol` cohort through NU7.
//!
//! Zinder relays every upgrade its node announces, so a wallet whose compiled
//! schedule differs from the served table refuses to start or schedules a
//! shutdown. These tests parse the recorded `getblockchaininfo` responses
//! through the production source and compare each upgrade from Overwinter
//! through NU7 with the `zcash_protocol` constants the workspace pins.

use std::time::Duration;

use eyre::eyre;
use serde_json::Value;
use zcash_protocol::consensus::{MAIN_NETWORK, NetworkUpgrade, Parameters, TEST_NETWORK};
use zinder_core::{Network, NetworkUpgradeActivations};
use zinder_source::{NodeAuth, NodeSource, ZebraJsonRpcSource};
use zinder_testkit::{JsonRpcTestServer, RpcReply, method};

const MAINNET_FIXTURE: &str = include_str!(
    "../../../../services/zinder-ingest/tests/fixtures/zebra-7.1.0-mainnet-getblockchaininfo-height-0.json"
);
const TESTNET_FIXTURE: &str = include_str!(
    "../../../../services/zinder-ingest/tests/fixtures/zebra-7.1.0-testnet-getblockchaininfo-height-0.json"
);

/// Every upgrade the pinned cohort schedules, Overwinter through NU7.
const UPGRADES_THROUGH_NU7: [NetworkUpgrade; 11] = [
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
];

#[tokio::test]
async fn recorded_mainnet_schedule_matches_the_pinned_cohort() -> eyre::Result<()> {
    let table = served_table(Network::ZcashMainnet, recorded_result(MAINNET_FIXTURE)?).await?;
    assert_eq!(divergences(&table, &MAIN_NETWORK), Vec::<String>::new());
    assert_eq!(table.activations().len(), UPGRADES_THROUGH_NU7.len());
    Ok(())
}

#[tokio::test]
async fn recorded_testnet_schedule_matches_the_pinned_cohort() -> eyre::Result<()> {
    let table = served_table(Network::ZcashTestnet, recorded_result(TESTNET_FIXTURE)?).await?;
    assert_eq!(divergences(&table, &TEST_NETWORK), Vec::<String>::new());
    assert_eq!(table.activations().len(), UPGRADES_THROUGH_NU7.len());
    Ok(())
}

/// The comparison fails for a changed height, a changed branch id, and an
/// unknown upgrade that carries a height, so a drifted table cannot pass.
#[tokio::test]
async fn a_drifted_schedule_is_reported_as_a_divergence() -> eyre::Result<()> {
    let recorded = recorded_result(MAINNET_FIXTURE)?;

    let mut moved_height = recorded.clone();
    *upgrade_mut(&mut moved_height, "77190ad9")?
        .get_mut("activationheight")
        .ok_or_else(|| eyre!("NU7 has no activationheight"))? = Value::from(3_543_406_u32);
    let table = served_table(Network::ZcashMainnet, moved_height).await?;
    assert_eq!(divergences(&table, &MAIN_NETWORK).len(), 1);

    let mut renamed_branch = recorded.clone();
    let upgrades = upgrades_mut(&mut renamed_branch)?;
    let nu6_3 = upgrades
        .remove("37a5165b")
        .ok_or_else(|| eyre!("the recording has no NU6.3"))?;
    upgrades.insert("37a5165c".to_owned(), nu6_3);
    let table = served_table(Network::ZcashMainnet, renamed_branch).await?;
    assert_eq!(
        divergences(&table, &MAIN_NETWORK).len(),
        2,
        "the missing NU6.3 and the unknown branch id both diverge"
    );

    let mut unknown_upgrade = recorded;
    upgrades_mut(&mut unknown_upgrade)?.insert(
        "deadbeef".to_owned(),
        serde_json::json!({ "name": "NU8", "activationheight": 4_000_000, "status": "pending" }),
    );
    let table = served_table(Network::ZcashMainnet, unknown_upgrade).await?;
    assert_eq!(divergences(&table, &MAIN_NETWORK).len(), 1);
    Ok(())
}

/// Reads the `getblockchaininfo` result a fixture recorded.
fn recorded_result(fixture: &str) -> eyre::Result<Value> {
    let recorded: Value = serde_json::from_str(fixture)?;
    recorded
        .get("response")
        .and_then(|response| response.get("result"))
        .cloned()
        .ok_or_else(|| eyre!("the fixture has no response.result"))
}

fn upgrades_mut(blockchain_info: &mut Value) -> eyre::Result<&mut serde_json::Map<String, Value>> {
    blockchain_info
        .get_mut("upgrades")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| eyre!("the result has no upgrades object"))
}

fn upgrade_mut<'doc>(
    blockchain_info: &'doc mut Value,
    branch_id_hex: &str,
) -> eyre::Result<&'doc mut Value> {
    upgrades_mut(blockchain_info)?
        .get_mut(branch_id_hex)
        .ok_or_else(|| eyre!("the result has no upgrade {branch_id_hex}"))
}

/// Serves `blockchain_info` as a node's `getblockchaininfo` and parses it through the
/// production source, as ingest does when it admits a schedule.
async fn served_table(
    network: Network,
    blockchain_info: Value,
) -> eyre::Result<NetworkUpgradeActivations> {
    let server = JsonRpcTestServer::start([
        method("getblockchaininfo").reply(RpcReply::result(blockchain_info))
    ])?;
    let source = ZebraJsonRpcSource::new(
        network,
        server.url(),
        NodeAuth::None,
        Duration::from_secs(5),
    )?;
    Ok(source.fetch_network_upgrade_activations().await?)
}

/// Describes every way `table` differs from `params` through NU7: an
/// upgrade missing or at another height, and any branch id the cohort does
/// not schedule that carries a height.
fn divergences(table: &NetworkUpgradeActivations, params: &impl Parameters) -> Vec<String> {
    let mut found = Vec::new();
    let mut known = Vec::new();
    for upgrade in UPGRADES_THROUGH_NU7 {
        let branch_id = u32::from(upgrade.branch_id());
        known.push(branch_id);
        let expected = params.activation_height(upgrade).map(u32::from);
        let served = table
            .activations()
            .iter()
            .find(|activation| activation.branch_id.value() == branch_id)
            .map(|activation| activation.activation_height.value());
        if served != expected {
            found.push(format!(
                "{upgrade} ({branch_id:08x}) is served at {served:?}, the cohort schedules {expected:?}"
            ));
        }
    }
    for activation in table.activations() {
        if !known.contains(&activation.branch_id.value()) {
            found.push(format!(
                "unknown upgrade {} ({:08x}) carries height {}",
                activation.name,
                activation.branch_id.value(),
                activation.activation_height.value()
            ));
        }
    }
    found
}
