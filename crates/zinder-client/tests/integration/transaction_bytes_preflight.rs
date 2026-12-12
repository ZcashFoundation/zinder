//! Check current transaction body availability through the typed client.

use eyre::Result;
use zinder_client::{
    Capability, CapabilityDescriptor, ChainIndex, Network, RemoteChainIndex, RemoteOpenOptions,
    ServerInfo,
};
use zinder_query::{WalletEndpointMetadata, WalletQueryGrpcAdapter, WalletServingQuery};
use zinder_store::RawBlobRetention;
use zinder_testkit::{ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations};

use super::{remote_chain_index::spawn_wallet_query, wallet_scan::serving_fixture};

const NETWORK: Network = Network::ZcashRegtest;

const REQUIRED: [Capability; 2] = [Capability::Transaction, Capability::TransactionBytes];

#[tokio::test]
async fn archive_store_passes_a_transaction_bytes_preflight() -> Result<()> {
    let descriptor = server_info_for(RawBlobRetention::All).await?;
    assert_eq!(missing_capabilities(&descriptor), Vec::<Capability>::new());
    assert!(
        descriptor
            .capabilities
            .contains(&Capability::TransactionBytes)
    );
    Ok(())
}

#[tokio::test]
async fn lean_store_without_an_archive_node_fails_a_transaction_bytes_preflight() -> Result<()> {
    let descriptor = server_info_for(RawBlobRetention::None).await?;
    assert_eq!(
        missing_capabilities(&descriptor),
        [Capability::TransactionBytes,]
    );
    Ok(())
}

/// Returns every required capability `descriptor` does not advertise, so a
/// preflight can report them all at once.
fn missing_capabilities(descriptor: &ServerInfo) -> Vec<Capability> {
    REQUIRED
        .into_iter()
        .filter(|capability| !descriptor.supports(capability.clone()))
        .collect()
}

/// Serves a one-block fixture store with `retention` and reads its
/// `ServerInfo` through `RemoteChainIndex`.
async fn server_info_for(retention: RawBlobRetention) -> Result<ServerInfo> {
    let chain = ChainFixture::new(NETWORK)
        .with_raw_blob_retention(retention)
        .extend_blocks(1);
    let mut store =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    let (slot, control, _control_fixture) = serving_fixture(&mut store).await?;
    let endpoint = spawn_wallet_query(WalletQueryGrpcAdapter::new(
        WalletServingQuery::from_admitted_native_serving_pair(slot, control),
        WalletEndpointMetadata::default(),
    ))
    .await?;
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: NETWORK,
    })?;
    Ok(index.server_info().await?)
}
