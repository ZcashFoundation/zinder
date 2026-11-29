//! View reads while the views are ahead of the tip `WalletQuery` reports.
//!
//! `WalletQuery` can hold its prior tip while its generation slots are full,
//! as the scripted reader here does at block 1, while the materializer and
//! the Explorer's canonical secondary advance. Methods that fence their reads
//! at a height serve the rows at or below it; methods that cannot fence serve
//! while the canonical secondary vouches for the views' tip.

use std::sync::Arc;

use eyre::{Result, eyre};
use parking_lot::RwLock;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;
use tonic::transport::Server;
use zinder_explorer::{ExplorerQueryGrpcAdapter, ExplorerServerInfoSettings};
use zinder_proto::v1::explorer::{
    BlockActivityDistributionRequest, MigrationOverviewRequest, TransparentAddressDeltasRequest,
    explorer_query_client::ExplorerQueryClient,
};
use zinder_proto::v1::wallet::{
    AddressLookup, address_lookup, wallet_query_server::WalletQueryServer,
};
use zinder_runtime::AuthenticatedChannel;
use zinder_store::RocksDbCanonicalSecondary;
use zinder_testkit::sample_regtest_upgrade_activations;

use super::super::mempool_pagination::ScriptedWalletQuery;
use super::{
    ServerHandle, apply_live_reorg_and_append, commit_reorg_block2, open_explorer_secondaries,
    publish_baseline_store, spawn_explorer_server,
};
use sha2::{Digest, Sha256};
use zinder_materialized_views::MaterializedViewStore;

#[tokio::test(flavor = "multi_thread")]
async fn views_ahead_of_a_trailing_wallet_tip_keep_serving() -> Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let canonical_dir = TempDir::new()?;
    let canonical_path = canonical_dir.path().join("canonical");
    let secondary_dir = TempDir::new()?;
    let (canonical_primary, mut baseline) =
        publish_baseline_store(&canonical_path, secondary_dir.path(), &activations)?;
    let script_hash: [u8; 32] = Sha256::digest(&baseline.tx_b1_script).into();
    // The Explorer's canonical secondary opens before the reorg and append,
    // so it trails the views until a request catches it up.
    let (canonical_secondary, mv_secondary) =
        open_explorer_secondaries(&canonical_path, secondary_dir.path())?;
    let _reorg = apply_live_reorg_and_append(&mut baseline, canonical_primary, &activations)?;
    mv_secondary.try_catch_up()?;
    let canonical_secondary = Arc::new(RwLock::new(canonical_secondary));
    let (wallet, explorer, mut client) =
        explorer_over_trailing_wallet(Arc::clone(&canonical_secondary), mv_secondary).await?;

    // An aggregate the views cannot fence serves as of the canonical tip.
    let overview = client
        .migration_overview(MigrationOverviewRequest::default())
        .await?
        .into_inner();
    let reported_height = overview
        .freshness
        .and_then(|freshness| freshness.chain_view)
        .and_then(|chain_view| chain_view.chain_epoch)
        .and_then(|chain_epoch| chain_epoch.visible_tip)
        .map(|tip| tip.height);
    // Range methods serve the rows at or below the reported tip.
    let deltas = client
        .transparent_address_deltas(deltas_request(script_hash, 3))
        .await?
        .into_inner();
    let activity = client
        .block_activity_distribution(BlockActivityDistributionRequest {
            start_height: 1,
            end_height: 3,
        })
        .await?
        .into_inner();

    explorer.shutdown().await?;
    wallet.shutdown().await?;

    assert_eq!(
        reported_height,
        Some(3),
        "the response reports the canonical tip that vouched for the views"
    );
    assert!(
        deltas.entries.iter().all(|entry| entry.block_height <= 1),
        "{deltas:?}"
    );
    assert!(!deltas.entries.is_empty(), "block 1 pays the script");
    assert_eq!(activity.materialized_block_count, 1);
    assert_eq!(activity.missing_block_count, 2);
    assert_eq!(
        canonical_secondary.read().chain_epoch()?.visible_tip_height,
        zinder_core::BlockHeight::new(3),
        "the request caught the trailing canonical secondary up"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_displaced_view_suffix_is_refused_once_the_canonical_store_replaced_it() -> Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let canonical_dir = TempDir::new()?;
    let canonical_path = canonical_dir.path().join("canonical");
    let secondary_dir = TempDir::new()?;
    let (canonical_primary, mut baseline) =
        publish_baseline_store(&canonical_path, secondary_dir.path(), &activations)?;
    let script_hash: [u8; 32] = Sha256::digest(&baseline.tx_b1_script).into();
    let (_canonical_primary, _, _, _) =
        commit_reorg_block2(&mut baseline, &activations, canonical_primary)?;
    // The views keep the replaced block 2 above the reported tip; the
    // canonical secondary holds its replacement.
    let (canonical_secondary, mv_secondary) =
        open_explorer_secondaries(&canonical_path, secondary_dir.path())?;
    let (wallet, explorer, mut client) =
        explorer_over_trailing_wallet(Arc::new(RwLock::new(canonical_secondary)), mv_secondary)
            .await?;

    let overview = client
        .migration_overview(MigrationOverviewRequest::default())
        .await;
    let deltas = client
        .transparent_address_deltas(deltas_request(script_hash, 2))
        .await;

    explorer.shutdown().await?;
    wallet.shutdown().await?;

    assert_eq!(
        overview.as_ref().err().map(tonic::Status::code),
        Some(Code::Unavailable),
        "the replaced block 2 must not be served as current: {overview:?}"
    );
    let deltas = deltas
        .map_err(|status| eyre!("rows at or below the reported tip still serve: {status:?}"))?
        .into_inner();
    assert!(
        deltas.entries.iter().all(|entry| entry.block_height <= 1),
        "{deltas:?}"
    );
    Ok(())
}

fn deltas_request(script_hash: [u8; 32], end_height: u32) -> TransparentAddressDeltasRequest {
    TransparentAddressDeltasRequest {
        address: Some(AddressLookup {
            selector: Some(address_lookup::Selector::ScriptHash(script_hash.to_vec())),
        }),
        start_height: 0,
        end_height,
        max_entries: 0,
        from_cursor: Vec::new(),
        at_epoch_id: None,
    }
}

/// Serves a `WalletQuery` that reports block 1 as its tip, and an Explorer
/// over it with `canonical_secondary` and `views`.
async fn explorer_over_trailing_wallet(
    canonical_secondary: Arc<RwLock<RocksDbCanonicalSecondary>>,
    views: MaterializedViewStore,
) -> Result<(
    ServerHandle,
    ServerHandle,
    ExplorerQueryClient<AuthenticatedChannel>,
)> {
    let wallet = spawn_trailing_wallet().await?;
    let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
        network: zinder_core::Network::ZcashRegtest,
    })
    .with_canonical_store(canonical_secondary)
    .with_materialized_view_store(views)
    .with_wallet_query_endpoint(format!("http://{}", wallet.addr));
    let (explorer, client) = spawn_explorer_server(adapter).await?;
    Ok((wallet, explorer, client))
}

async fn spawn_trailing_wallet() -> Result<ServerHandle> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let cancel = tokio_util::sync::CancellationToken::new();
    let shutdown = cancel.clone();
    // Block 1's hash, [0x11; 32], is the scripted reader's tip.
    let wallet = ScriptedWalletQuery::three_page_snapshot(Vec::new(), Vec::new(), Vec::new());
    let task = tokio::spawn(async move {
        Server::builder()
            .add_service(WalletQueryServer::new(wallet))
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                shutdown.cancelled_owned(),
            )
            .await
    });
    Ok(ServerHandle { addr, cancel, task })
}
