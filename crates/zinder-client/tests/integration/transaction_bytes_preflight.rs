//! Typed preflight for the transaction-bytes capability.
//!
//! A client that needs raw transaction bytes requires
//! [`Capability::TransactionBytes`] in its preflight, so a store that cannot
//! serve bodies is rejected before the first transaction lookup.

use eyre::Result;
use zinder_client::{
    Capability, CapabilityDescriptor, ChainIndex, Network, RemoteChainIndex, RemoteOpenOptions,
    ServerInfo,
};
use zinder_query::{NativeIndexGrpcAdapter, WalletEndpointMetadata, WalletServingQuery};
use zinder_store::RawBlobRetention;
use zinder_testkit::{ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations};

use super::{remote_chain_index::spawn_wallet_query, wallet_scan::serving_fixture};

const NETWORK: Network = Network::ZcashRegtest;

/// The capabilities a client that reads raw transaction bytes requires, in
/// the order a preflight reports them.
const REQUIRED: [Capability; 2] = [Capability::Transaction, Capability::TransactionBytes];

#[tokio::test]
async fn archive_store_passes_a_transaction_bytes_preflight() -> Result<()> {
    let descriptor = server_info_for(RawBlobRetention::All).await?;
    assert_eq!(missing_capabilities(&descriptor), Vec::<Capability>::new());
    // The advertised string parses to the typed variant, not `Unknown`.
    assert!(
        descriptor
            .capabilities
            .contains(&Capability::TransactionBytes),
        "ServerInfo did not parse the bytes capability to its typed variant: {:?}",
        descriptor.capabilities
    );
    Ok(())
}

/// A store without bodies and without a verified archive node does not
/// advertise the bytes capability, so the preflight names it.
#[tokio::test]
async fn lean_store_without_an_archive_node_fails_a_transaction_bytes_preflight() -> Result<()> {
    let descriptor = server_info_for(RawBlobRetention::None).await?;
    assert_eq!(
        missing_capabilities(&descriptor),
        [Capability::TransactionBytes]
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
    let endpoint = spawn_wallet_query(NativeIndexGrpcAdapter::new(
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
