#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

//! `NetworkUpgradeActivations` returns its activation list and its chain view
//! from one serving pair, so a client decides Active or Pending for each
//! upgrade against the same epoch the list was served with.

use tonic::Request;
use zinder_core::{BlockHeight, ChainEpoch, Network, NetworkUpgradeActivations};
use zinder_proto::v1::wallet::{self, wallet_query_server::WalletQuery as _};
use zinder_query::{
    WalletEndpointMetadata, WalletQueryGrpcAdapter, WalletServingPairSlot, WalletServingQuery,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, sample_regtest_upgrade_activations,
};

use crate::common::serving_pair_slot;

/// Across a writer-admitted schedule revision, every response pairs the
/// activation list with the epoch of the serving pair that holds it.
///
/// The writer serves epoch E1 under the earlier schedule, appends a block
/// (epoch E2, same schedule), and then admits a revision that adds NU7
/// without moving the chain epoch, as a writer restart can. The revised pair
/// therefore shares E2 with the unrevised one and serves another list.
#[tokio::test]
async fn activation_list_and_chain_view_come_from_one_serving_pair() -> eyre::Result<()> {
    let earlier = sample_regtest_upgrade_activations()
        .activations()
        .iter()
        .filter(|activation| activation.name != "NU7")
        .cloned()
        .collect::<Vec<_>>();
    let earlier = NetworkUpgradeActivations::new(Network::ZcashRegtest, earlier)?;
    let revised = sample_regtest_upgrade_activations();
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(2)),
        &earlier,
    )?;
    let mut before_append = writer.serving_store_fixture()?;
    writer.append_live_block(&chain)?;
    let mut unrevised = writer.serving_store_fixture()?;
    writer.admit_network_upgrade_schedule(&revised)?;
    let mut revised_store = writer.into_serving_store_fixture()?;

    let cases = [
        (serving_pair_slot(&mut before_append)?, &earlier),
        (serving_pair_slot(&mut unrevised)?, &earlier),
        (serving_pair_slot(&mut revised_store)?, &revised),
    ];
    let mut epochs = Vec::new();
    for (slot, expected) in &cases {
        epochs.push(assert_served_together(slot, expected).await?);
    }
    assert_ne!(
        epochs[0].id, epochs[1].id,
        "the appended block moves the epoch"
    );
    assert_eq!(
        epochs[1], epochs[2],
        "the schedule revision keeps the chain epoch and changes only the list"
    );
    Ok(())
}

/// Reads one response from `slot`'s query and checks that its list is
/// `expected` and its chain view is the pair's epoch. Returns that epoch.
async fn assert_served_together(
    slot: &WalletServingPairSlot,
    expected: &NetworkUpgradeActivations,
) -> eyre::Result<ChainEpoch> {
    let pair_epoch = slot.capture().chain_epoch();
    let query = WalletServingQuery::from_serving_pair_slot(slot.clone());
    let adapter = WalletQueryGrpcAdapter::new(query, WalletEndpointMetadata::default());
    let response = adapter
        .network_upgrade_activations(Request::new(wallet::NetworkUpgradeActivationsRequest {}))
        .await?
        .into_inner();
    assert_eq!(
        response.chain_view,
        Some(zinder_store::chain_view_message(pair_epoch))
    );
    assert_eq!(response.activations, wire_activations(expected));
    Ok(pair_epoch)
}

fn wire_activations(
    activations: &NetworkUpgradeActivations,
) -> Vec<wallet::NetworkUpgradeActivation> {
    activations
        .activations()
        .iter()
        .map(|activation| wallet::NetworkUpgradeActivation {
            consensus_branch_id: activation.branch_id.value(),
            name: activation.name.clone(),
            activation_height: activation.activation_height.value(),
        })
        .collect()
}
