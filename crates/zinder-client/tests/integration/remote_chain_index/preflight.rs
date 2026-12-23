//! Capability preflight on connect and on every replacement channel.

use std::sync::{Arc, atomic::Ordering};

use eyre::{Result, eyre};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use zinder_client::{
    Capability, ChainIndex as _, IndexerError, MIN_SUPPORTED_CONTRACT_REVISION, Network,
    RemoteChainIndex, RemoteOpenOptions, RetryPolicy,
};
use zinder_proto::{capabilities::CHAIN_READ_NETWORK_UPGRADE_ACTIVATIONS_V1, v1::chain};

use super::{CountingServerInfo, WalletRevision, spawn_malformed_event_service};

async fn spawn_server_info(reply: WalletRevision) -> Result<String> {
    spawn_malformed_event_service::<chain::ChainEventsRequest, chain::ChainEventEnvelope>(
        "/zinder.v1.chain.ChainIndex/ChainEvents",
        Vec::new(),
        reply,
    )
    .await
}

async fn preflight(
    endpoint: String,
    required: &[Capability],
) -> Result<RemoteChainIndex, IndexerError> {
    RemoteChainIndex::connect_and_preflight(
        RemoteOpenOptions {
            endpoint,
            network: Network::ZcashRegtest,
        },
        required,
    )
    .await
}

#[track_caller]
fn assert_incompatible(
    error: &IndexerError,
    expected_missing: &[Capability],
    expected_revision: Option<u32>,
) {
    assert!(
        matches!(
            error,
            IndexerError::IncompatibleServer {
                missing_capabilities,
                unsupported_contract_revision,
            } if missing_capabilities.as_slice() == expected_missing
                && *unsupported_contract_revision == expected_revision
        ),
        "unexpected error: {error:?}"
    );
}

#[tokio::test]
async fn preflight_lists_every_missing_capability_in_one_error() -> Result<()> {
    let endpoint = spawn_server_info(WalletRevision::WithCapabilities(
        zinder_proto::CONTRACT_REVISION,
        &[CHAIN_READ_NETWORK_UPGRADE_ACTIVATIONS_V1],
    ))
    .await?;

    let refusal = preflight(
        endpoint,
        &[
            Capability::FollowBlocks,
            Capability::NetworkUpgradeActivations,
            Capability::VisibleTipPin,
            Capability::FollowBlocks,
        ],
    )
    .await
    .err()
    .ok_or_else(|| eyre!("preflight accepted a server missing two capabilities"))?;

    assert_incompatible(
        &refusal,
        &[Capability::FollowBlocks, Capability::VisibleTipPin],
        None,
    );
    assert_eq!(refusal.retry_policy(), RetryPolicy::OperatorActionRequired);
    let message = refusal.to_string();
    assert!(
        message.contains(Capability::FollowBlocks.as_str()),
        "{message}"
    );
    assert!(
        message.contains(Capability::VisibleTipPin.as_str()),
        "{message}"
    );
    Ok(())
}

#[tokio::test]
async fn preflight_reports_an_old_contract_revision_with_the_missing_capabilities() -> Result<()> {
    let old_revision = MIN_SUPPORTED_CONTRACT_REVISION - 1;
    let endpoint = spawn_server_info(WalletRevision::WithCapabilities(
        old_revision,
        &[CHAIN_READ_NETWORK_UPGRADE_ACTIVATIONS_V1],
    ))
    .await?;

    let refusal = preflight(
        endpoint,
        &[
            Capability::NetworkUpgradeActivations,
            Capability::StandardFee,
        ],
    )
    .await
    .err()
    .ok_or_else(|| eyre!("preflight accepted an unsupported contract revision"))?;

    assert_incompatible(&refusal, &[Capability::StandardFee], Some(old_revision));
    assert_eq!(
        refusal.to_string(),
        format!(
            "incompatible server: it does not advertise {} and speaks native contract revision \
             {old_revision}, but zinder-client {} requires revision \
             {MIN_SUPPORTED_CONTRACT_REVISION} or later; upgrade the server, or use the \
             zinder-client release that matches it",
            Capability::StandardFee.as_str(),
            env!("CARGO_PKG_VERSION")
        )
    );
    Ok(())
}

#[tokio::test]
async fn a_replacement_channel_that_lost_a_required_capability_fails_preflight_again() -> Result<()>
{
    let service = CountingServerInfo::new();
    let server_info_calls = Arc::clone(&service.calls);
    let advertise_standard_fee = Arc::clone(&service.advertise_standard_fee);
    let fail_next_standard_fee_unavailable =
        Arc::clone(&service.fail_next_standard_fee_unavailable);
    advertise_standard_fee.store(true, Ordering::SeqCst);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    tokio::spawn(
        Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );

    let index = preflight(
        endpoint,
        &[
            Capability::StandardFee,
            Capability::NetworkUpgradeActivations,
        ],
    )
    .await?;
    assert_eq!(index.standard_fee().await?.fee_zat(), 1_000);

    // The server stops advertising StandardFee, and a transport failure makes
    // the handle open a replacement channel.
    advertise_standard_fee.store(false, Ordering::SeqCst);
    fail_next_standard_fee_unavailable.store(true, Ordering::SeqCst);
    assert!(matches!(
        index.standard_fee().await,
        Err(IndexerError::ServiceUnavailable { .. })
    ));

    // A call that does not itself need StandardFee still fails, because the
    // replacement channel no longer meets the handle's requirements.
    let refusal = index
        .network_upgrade_activations()
        .await
        .err()
        .ok_or_else(|| eyre!("a replacement channel skipped preflight"))?;
    assert_incompatible(&refusal, &[Capability::StandardFee], None);

    // So does a call that needs no capability at all.
    let refusal = index
        .current_epoch()
        .await
        .err()
        .ok_or_else(|| eyre!("an unpinned read skipped preflight"))?;
    assert_incompatible(&refusal, &[Capability::StandardFee], None);

    // A snapshot refuses the channel after a single ServerInfo.
    let calls_before = server_info_calls.load(Ordering::SeqCst);
    let refusal = index
        .snapshot()
        .await
        .err()
        .ok_or_else(|| eyre!("a snapshot skipped preflight"))?;
    assert_incompatible(&refusal, &[Capability::StandardFee], None);
    assert_eq!(server_info_calls.load(Ordering::SeqCst) - calls_before, 1);

    // The refusal is not cached: once the server advertises the capability
    // again, the next call admits the channel and succeeds.
    advertise_standard_fee.store(true, Ordering::SeqCst);
    assert_eq!(index.standard_fee().await?.fee_zat(), 1_000);
    Ok(())
}
