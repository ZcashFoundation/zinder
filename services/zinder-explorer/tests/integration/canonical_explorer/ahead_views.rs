//! View reads while the views are ahead of the tip `WalletQuery` reports.
//!
//! `WalletQuery` can hold its prior tip while its generation slots are full,
//! as the scripted reader here does at block 1, while the materializer and
//! the Explorer's canonical secondary advance. Methods that fence their reads
//! at a height keep serving the rows at or below it; aggregates that cannot
//! fence refuse as retryably unavailable. Every response reports the epoch
//! `WalletQuery` published.

use std::sync::Arc;

use eyre::{Result, eyre};
use parking_lot::RwLock;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;
use tonic::transport::Server;
use zinder_core::BlockHeight;
use zinder_core::wire::encode_rpc_block_hash_hex;
use zinder_explorer::{ExplorerQueryGrpcAdapter, ExplorerServerInfoSettings};
use zinder_materialized_views::{
    BLOCK_SUMMARY_SCHEMA, MaterializedViewStore, MaterializedViewStoreOptions,
    RECENT_TRANSACTIONS_SCHEMA, TRANSPARENT_ADDRESS_DELTAS_SCHEMA,
    TRANSPARENT_OUTPOINT_SPEND_SCHEMA,
};
use zinder_proto::capabilities::{
    EXPLORER_BLOCK_TRANSACTIONS_V2, EXPLORER_MIGRATION_OVERVIEW_V1,
    EXPLORER_TRANSPARENT_ADDRESS_ACTIVITY_V3,
};
use zinder_proto::v1::explorer::{
    BlockActivityDistributionRequest, BlockDetailRequest, ExplorerFreshness, FeeSummaryRequest,
    MigrationOverviewRequest, ServerInfoRequest, TransparentAddressActivityRequest,
    TransparentAddressDeltasRequest, block_detail_request,
};
use zinder_proto::v1::wallet::{
    AddressLookup, BlockTip, address_lookup, wallet_query_server::WalletQueryServer,
};
use zinder_store::RocksDbResourceBudget;
use zinder_testkit::sample_regtest_upgrade_activations;

use super::super::mempool_pagination::ScriptedWalletQuery;
use super::{
    ServerHandle, apply_live_reorg_and_append, open_explorer_secondaries, publish_baseline_store,
    setup_canonical_chain_fixture, spawn_explorer_server,
};

#[tokio::test(flavor = "multi_thread")]
async fn views_ahead_of_a_trailing_wallet_tip_serve_only_fenced_methods() -> Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let canonical_dir = TempDir::new()?;
    let canonical_path = canonical_dir.path().join("canonical");
    let secondary_dir = TempDir::new()?;
    let (canonical_primary, mut baseline) =
        publish_baseline_store(&canonical_path, secondary_dir.path(), &activations)?;
    let script_hash: [u8; 32] =
        zinder_core::TransparentLockHash::of_script_pub_key(&baseline.tx_b1_script).as_bytes();
    // The Explorer's canonical secondary opens before the reorg and append,
    // so it trails the views, which reach block 3.
    let (canonical_secondary, mv_secondary) =
        open_explorer_secondaries(&canonical_path, secondary_dir.path())?;
    let _reorg = apply_live_reorg_and_append(&mut baseline, canonical_primary, &activations)?;
    mv_secondary.try_catch_up()?;
    let canonical_secondary = Arc::new(RwLock::new(canonical_secondary));
    let wallet = spawn_trailing_wallet().await?;
    let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
        network: zinder_core::Network::ZcashRegtest,
    })
    .with_canonical_store(Arc::clone(&canonical_secondary))
    .with_materialized_view_store(mv_secondary)
    .with_wallet_query_endpoint(format!("http://{}", wallet.addr));
    let (explorer, mut client) = spawn_explorer_server(adapter).await?;

    // Range-bounded and fenced methods serve the rows at or below block 1.
    let deltas = client
        .transparent_address_deltas(deltas_through_block_three(script_hash))
        .await?
        .into_inner();
    let activity = client
        .block_activity_distribution(BlockActivityDistributionRequest {
            start_height: 1,
            end_height: 3,
        })
        .await?
        .into_inner();
    let fees = client
        .fee_summary(FeeSummaryRequest {
            start_height: 1,
            end_height: 3,
        })
        .await?
        .into_inner();
    // An aggregate the views cannot fence refuses until WalletQuery catches up.
    let overview = client
        .migration_overview(MigrationOverviewRequest::default())
        .await;

    explorer.shutdown().await?;
    wallet.shutdown().await?;

    assert!(!deltas.entries.is_empty(), "block 1 pays the script");
    assert!(
        deltas.entries.iter().all(|entry| entry.block_height <= 1),
        "{deltas:?}"
    );
    assert_eq!(activity.materialized_block_count, 1);
    assert_eq!(activity.missing_block_count, 2);
    assert_eq!(
        overview.as_ref().err().map(tonic::Status::code),
        Some(Code::Unavailable),
        "{overview:?}"
    );
    for freshness in [
        deltas.freshness.as_ref(),
        activity.freshness.as_ref(),
        fees.freshness.as_ref(),
    ] {
        assert_eq!(
            reported_epoch(freshness),
            Some((1, 1)),
            "a response reports only the epoch WalletQuery published"
        );
    }
    assert_eq!(
        canonical_secondary.read().chain_epoch()?.visible_tip_height,
        BlockHeight::new(2),
        "no request catches the canonical secondary up"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn block_summary_repair_checks_a_wallet_pin_below_the_shared_head() -> Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let dir = TempDir::new()?;
    let (_primary, baseline) =
        publish_baseline_store(&dir.path().join("canonical"), dir.path(), &activations)?;
    let script_hash =
        zinder_core::TransparentLockHash::of_script_pub_key(&baseline.tx_b1_script).as_bytes();
    let path = dir.path().join("partial");
    let options = MaterializedViewStoreOptions {
        consumers: &[
            RECENT_TRANSACTIONS_SCHEMA,
            TRANSPARENT_ADDRESS_DELTAS_SCHEMA,
            TRANSPARENT_OUTPOINT_SPEND_SCHEMA,
        ],
        rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
        ..Default::default()
    };
    super::build_tailer(
        baseline.tail_canonical,
        MaterializedViewStore::open(&path, options)?,
        Arc::new(activations),
        super::TEST_REORG_WINDOW,
    )
    .catch_up()?;
    let _writer = MaterializedViewStore::repair_explorer_views(&path, options)?;
    let reader = MaterializedViewStore::open_explorer_views_secondary(
        &path,
        dir.path().join("reader"),
        options,
    )?;
    assert!(!reader.has_consumer(BLOCK_SUMMARY_SCHEMA.name));
    assert_eq!(
        reader.replay_head()?.map(|tip| tip.height),
        Some(BlockHeight::new(2))
    );

    for (byte, same_branch) in [(0x11, true), (0x99, false)] {
        let pin = BlockTip {
            height: 1,
            hash: encode_rpc_block_hash_hex(zinder_core::BlockHash::from_bytes([byte; 32])),
        };
        let wallet = spawn_scripted_wallet(
            ScriptedWalletQuery::three_page_snapshot(Vec::new(), Vec::new(), Vec::new())
                .reporting_tip(pin.clone()),
        )
        .await?;
        let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
            network: zinder_core::Network::ZcashRegtest,
        })
        .with_materialized_view_store(reader.clone())
        .with_wallet_query_endpoint(format!("http://{}", wallet.addr));
        let (explorer, mut client) = spawn_explorer_server(adapter).await?;
        let result = client
            .transparent_address_deltas(deltas_through_block_three(script_hash))
            .await;
        explorer.shutdown().await?;
        wallet.shutdown().await?;
        if !same_branch {
            assert_eq!(
                result.err().map(|status| status.code()),
                Some(Code::Unavailable)
            );
            continue;
        }
        let deltas = result?.into_inner();
        assert!(!deltas.entries.is_empty(), "block 1 pays the script");
        assert!(deltas.entries.iter().all(|entry| entry.block_height == 1));
        assert_eq!(
            deltas
                .freshness
                .and_then(|freshness| freshness.chain_view)
                .and_then(|view| view.indexed_tip)
                .and_then(|indexed| indexed.tip),
            Some(pin)
        );
    }
    Ok(())
}

fn deltas_through_block_three(script_hash: [u8; 32]) -> TransparentAddressDeltasRequest {
    TransparentAddressDeltasRequest {
        address: Some(AddressLookup {
            selector: Some(address_lookup::Selector::LockHash(script_hash.to_vec())),
        }),
        start_height: 0,
        end_height: 3,
        max_entries: 0,
        from_cursor: Vec::new(),
        at_epoch_id: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn methods_with_their_own_fence_are_advertised_and_serve_ahead_views() -> Result<()> {
    let mut fixture = setup_canonical_chain_fixture()?;
    let canonical_secondary = fixture
        .canonical_secondary
        .take()
        .ok_or_else(|| eyre!("missing canonical secondary"))?;
    let script_hash: [u8; 32] =
        zinder_core::TransparentLockHash::of_script_pub_key(&fixture.tx_b1_script).as_bytes();
    // The views and the canonical secondary reach block 3; WalletQuery still
    // reports block 2 of the same branch.
    let wallet = spawn_scripted_wallet(
        ScriptedWalletQuery::three_page_snapshot(Vec::new(), Vec::new(), Vec::new()).reporting_tip(
            BlockTip {
                height: 2,
                hash: encode_rpc_block_hash_hex(fixture.b2_new_hash),
            },
        ),
    )
    .await?;
    let adapter = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
        network: zinder_core::Network::ZcashRegtest,
    })
    .with_canonical_store(Arc::new(RwLock::new(canonical_secondary)))
    .with_materialized_view_store(fixture.mv_secondary.clone())
    .with_wallet_query_endpoint(format!("http://{}", wallet.addr));
    let (explorer, mut client) = spawn_explorer_server(adapter).await?;

    let capabilities = client
        .server_info(ServerInfoRequest {})
        .await?
        .into_inner()
        .info
        .and_then(|info| info.common)
        .map_or_else(Vec::new, |common| common.capabilities);
    let activity = client
        .transparent_address_activity(TransparentAddressActivityRequest {
            address: Some(AddressLookup {
                selector: Some(address_lookup::Selector::LockHash(script_hash.to_vec())),
            }),
            ..TransparentAddressActivityRequest::default()
        })
        .await;
    let transactions = client
        .block_transactions(BlockDetailRequest {
            selector: Some(block_detail_request::Selector::BlockHeight(2)),
            at_epoch_id: None,
        })
        .await;

    explorer.shutdown().await?;
    wallet.shutdown().await?;

    for capability in [
        EXPLORER_TRANSPARENT_ADDRESS_ACTIVITY_V3,
        EXPLORER_BLOCK_TRANSACTIONS_V2,
    ] {
        assert!(
            capabilities
                .iter()
                .any(|advertised| advertised == capability),
            "{capability} serves ahead views: {capabilities:?}"
        );
    }
    assert!(
        !capabilities
            .iter()
            .any(|advertised| advertised == EXPLORER_MIGRATION_OVERVIEW_V1),
        "an aggregate that cannot fence is withheld: {capabilities:?}"
    );
    activity.map_err(|status| eyre!("TransparentAddressActivity refused: {status:?}"))?;
    let transactions = transactions
        .map_err(|status| eyre!("BlockTransactions refused: {status:?}"))?
        .into_inner();
    assert!(
        !transactions.transactions.is_empty(),
        "block 2 has transactions"
    );
    Ok(())
}

/// The reported epoch's id and visible tip height.
fn reported_epoch(freshness: Option<&ExplorerFreshness>) -> Option<(u64, u32)> {
    let chain_epoch = freshness?.chain_view.as_ref()?.chain_epoch.as_ref()?;
    Some((
        chain_epoch.chain_epoch_id,
        chain_epoch.visible_tip.as_ref()?.height,
    ))
}

/// Serves a `WalletQuery` whose current epoch, 1, ends at block 1, whose hash
/// `[0x11; 32]` is the fixture's block 1.
async fn spawn_trailing_wallet() -> Result<ServerHandle> {
    spawn_scripted_wallet(ScriptedWalletQuery::three_page_snapshot(
        Vec::new(),
        Vec::new(),
        Vec::new(),
    ))
    .await
}

async fn spawn_scripted_wallet(wallet: ScriptedWalletQuery) -> Result<ServerHandle> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let cancel = tokio_util::sync::CancellationToken::new();
    let shutdown = cancel.clone();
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
