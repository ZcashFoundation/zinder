//! The writer attestation a `NetworkUpgradeActivations` answer relays speaks
//! for its table only when the writer made it with the schedule revision the
//! serving pair holds.

use std::{
    error::Error,
    sync::Arc,
    time::{Duration, SystemTime},
};

use tonic::Request;
use zinder_core::{
    BlockHeight, BlockId, ChainFreshness, ChainFreshnessState, Network, NetworkUpgradeActivations,
    UpstreamHeights,
};
use zinder_proto::{
    v1::chain::{self, chain_index_server::ChainIndex as ChainIndexService},
    wire::{chain_freshness_message, decode_chain_freshness},
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, IngestControlFixture,
    WalletServingStoreFixture, sample_regtest_upgrade_activations,
};

use crate::{
    AdmittedIngestControl, NativeIndexGrpcAdapter, RocksDbCanonicalReader, RocksDbWalletReader,
    WalletEndpointMetadata, WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
};

/// The schedule `activations` admits with its last upgrade, which activates
/// above `tip`, one block later: a revision a writer may admit without
/// moving its tip.
fn with_a_later_upgrade(
    activations: &NetworkUpgradeActivations,
    tip: BlockHeight,
) -> Result<NetworkUpgradeActivations, Box<dyn Error>> {
    let mut entries = activations.activations().to_vec();
    let last = entries
        .last_mut()
        .filter(|upgrade| upgrade.activation_height > tip)
        .ok_or("the schedule's last upgrade activates above the tip")?;
    last.activation_height = last
        .activation_height
        .next()
        .ok_or("the activation height cannot advance")?;
    Ok(NetworkUpgradeActivations::new(
        activations.network(),
        entries,
    )?)
}

fn read_pair(
    store: &mut WalletServingStoreFixture,
) -> Result<Arc<WalletServingReadPair>, Box<dyn Error>> {
    let (canonical, wallet) = store.take_readers()?;
    Ok(Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?))
}

/// One schedule row as the wire carries it: branch id, name, and height.
type ActivationRow = (u32, String, u32);

/// The rows `activations` answers with.
fn activation_rows(activations: &NetworkUpgradeActivations) -> Vec<ActivationRow> {
    activations
        .activations()
        .iter()
        .map(|upgrade| {
            (
                upgrade.branch_id.value(),
                upgrade.name.clone(),
                upgrade.activation_height.value(),
            )
        })
        .collect()
}

/// Reads the schedule through the adapter and decodes the rows and the
/// attestation it relayed.
async fn served_schedule<Q>(
    adapter: &NativeIndexGrpcAdapter<Q>,
) -> Result<(Vec<ActivationRow>, ChainFreshness), Box<dyn Error>>
where
    NativeIndexGrpcAdapter<Q>: ChainIndexService,
{
    let response = adapter
        .network_upgrade_activations(Request::new(chain::NetworkUpgradeActivationsRequest {
            include_chain_view: true,
        }))
        .await?
        .into_inner();
    let freshness = response
        .chain_view
        .and_then(|view| view.freshness)
        .ok_or("the schedule answer carried no attestation")?;
    let rows = response
        .activations
        .into_iter()
        .map(|row| (row.consensus_branch_id, row.name, row.activation_height))
        .collect();
    Ok((rows, decode_chain_freshness(&freshness)?))
}

/// A same-tip schedule revision is not attested with the older table.
///
/// A writer that admits a revision at an unchanged tip and attests `Current`
/// does not vouch for the older table a serving pair still holds: the answer
/// relays the attestation as `Unknown` until the pair holding the writer's
/// revision is published.
#[tokio::test]
async fn a_same_tip_schedule_revision_is_not_attested_until_the_pair_holds_it()
-> Result<(), Box<dyn Error>> {
    let network = Network::ZcashRegtest;
    let chain = ChainFixture::new(network).extend_blocks(3);
    let activations = sample_regtest_upgrade_activations();
    let revised = with_a_later_upgrade(&activations, BlockHeight::new(3))?;
    // The revision moves one height, so only the rows themselves tell the
    // two tables apart.
    assert_ne!(activation_rows(&activations), activation_rows(&revised));
    let mut writer =
        CanonicalWriterFixture::publish(&CanonicalBaseline::new(&chain), &activations)?;
    let mut held = writer.serving_store_fixture()?;
    writer.admit_network_upgrade_schedule(&revised)?;
    let mut revised_store = writer.serving_store_fixture()?;
    let writer_revision = writer
        .canonical_primary()?
        .network_upgrade_schedule()
        .map(zinder_store::CanonicalActivationSchedule::revision);

    let slot = WalletServingPairSlot::new(read_pair(&mut held)?);
    let held_epoch = slot.capture_ephemeral().chain_epoch();
    let tip = BlockId::new(held_epoch.visible_tip_height, held_epoch.visible_tip_hash);
    let ingest = IngestControlFixture::spawn(network).await?;
    ingest.set_freshness(Some(chain_freshness_message(&ChainFreshness::observed(
        ChainFreshnessState::Current,
        SystemTime::now(),
        Duration::ZERO,
        Some(tip),
        UpstreamHeights::default(),
    ))));
    ingest.set_network_upgrade_schedule_revision(writer_revision);
    let admitted = AdmittedIngestControl::connect(ingest.endpoint(), None, network).await?;
    admitted.probe_health().await?;
    assert_eq!(
        admitted
            .writer_attestation()
            .network_upgrade_schedule_revision,
        writer_revision
    );
    let query = WalletServingQuery::from_admitted_native_serving_pair(slot.clone(), admitted);
    let adapter = NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default());

    let (stale_rows, stale) = served_schedule(&adapter).await?;
    assert_eq!(stale_rows, activation_rows(&activations));
    assert_eq!(stale.state, ChainFreshnessState::Unknown);
    assert_eq!(stale.confirmed_block, None);

    let revised_pair = read_pair(&mut revised_store)?;
    assert_eq!(revised_pair.chain_epoch().visible_tip_hash, tip.hash);
    slot.publish_for_test(revised_pair);
    let (current_rows, current) = served_schedule(&adapter).await?;
    assert_eq!(current_rows, activation_rows(&revised));
    assert_eq!(current.state, ChainFreshnessState::Current);
    assert_eq!(current.confirmed_block, Some(tip));
    Ok(())
}
