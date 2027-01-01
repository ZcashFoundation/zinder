//! Explorer pagination and aggregation across byte-split `ChainIndex.MempoolSnapshot` pages.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use eyre::{Result, eyre};
use prost::Message as _;
use tokio::{net::TcpListener, sync::Mutex};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, Response, Status, transport::Channel};
use tonic_types::StatusExt as _;
use zebra_chain::{serialization::ZcashDeserialize as _, transaction::Transaction};
use zinder_core::{
    BlockHash, BlockHeight, ChainEpochId, ChainFreshness, ChainFreshnessState, Network,
    NetworkUpgradeActivations, UpstreamHeights,
    explorer_reasons::VALUE_POOLS_AT_ANOTHER_TIP,
    wire::{
        encode_rpc_block_hash_hex, encode_rpc_transaction_id_hex, encode_zinder_native_chain_name,
    },
};
use zinder_explorer_query::{ExplorerQueryGrpcAdapter, ExplorerServerInfoSettings};
use zinder_explorer_views::{
    BLOCK_SUMMARY_COLUMN_FAMILY, BLOCK_SUMMARY_CONSUMER_NAME, BlockSummaryConsumer,
    MaterializedViewStore, MaterializedViewStoreOptions,
};
use zinder_proto::v1::explorer::TransactionVersionKind;
use zinder_proto::{
    ZINDER_ERROR_DOMAIN, status_for_reason,
    v1::{
        chain::{
            self, ChainValuePoolsAtTipRequest, ChainValuePoolsAtTipResponse,
            MempoolSnapshotRequest as WalletMempoolSnapshotRequest,
            MempoolSnapshotResponse as WalletMempoolSnapshotResponse, VisibleTipBlockRequest,
            VisibleTipBlockResponse,
            chain_index_server::{ChainIndex, ChainIndexServer},
        },
        explorer::{
            BlockSummariesInRangeRequest, BlockSummary, BlockSummaryRecord, MempoolActivityRequest,
            MempoolSnapshotRequest, MempoolSummaryRequest, OverviewSnapshotRequest,
            OverviewSnapshotResponse, RecentTransactionsRequest, UnavailableReason,
            explorer_query_client::ExplorerQueryClient,
        },
        ops::{ErrorReason, UpgradeNotDecodableDetail},
    },
    wire::{
        OVERVIEW_VALUE_POOLS_FIELD_PATH, TransactionAbsence, chain_freshness_message,
        decode_chain_freshness,
    },
};
use zinder_runtime::{
    ComposedReadiness, Readiness, ReadinessCause, ReadinessState, not_ready_status,
};
use zinder_source::decode::decode_transaction;
use zinder_testkit::{ChainFixture, NU8_ACTIVATION_HEIGHT, Nu8RegtestChain};

const NINE_KIB_SCRIPT_BYTES: usize = 9 * 1_024;
const PAGE_ONE_ENTRIES: u32 = 250;
const PAGE_TWO_ENTRIES: u32 = 250;
const PAGE_THREE_ENTRIES: u32 = 100;
const TOTAL_BYTE_SPLIT_ENTRIES: u32 = PAGE_ONE_ENTRIES + PAGE_TWO_ENTRIES + PAGE_THREE_ENTRIES;

#[tokio::test(flavor = "multi_thread")]
async fn explorer_mempool_walk_skips_an_opaque_page_and_counts_it_against_the_budget() -> Result<()>
{
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let first = build_wallet_entries(0, 1, 1_750_000_000_000, &activations)?;
    let last = build_wallet_entries(1, 1, 1_750_000_002_000, &activations)?;
    let opaque = chain::MempoolEntry {
        transaction_id: "ef".repeat(32),
        raw_transaction_bytes: vec![0xFF],
        first_seen_unix_millis: 1_750_000_001_000,
        ..Default::default()
    };
    let expected_ids = globally_sorted_txids(&[&first, &last]);
    let wallet = ScriptedWalletQuery::three_page_snapshot(first, vec![opaque], last);
    let requested = wallet.recorded_max_entries.clone();
    let (mut client, guard) = spawn_explorer_over_scripted_wallet(wallet).await?;

    let summary = client
        .mempool_summary(MempoolSummaryRequest::default())
        .await?
        .into_inner();
    assert_eq!(summary.transaction_count, 2);

    let snapshot = client
        .mempool_snapshot(MempoolSnapshotRequest {
            max_entries: 3,
            from_cursor: Vec::new(),
        })
        .await?
        .into_inner();
    assert_eq!(
        snapshot
            .entries
            .into_iter()
            .map(|row| row.transaction_id)
            .collect::<Vec<_>>(),
        expected_ids,
    );

    let activity = client
        .mempool_activity(MempoolActivityRequest {
            max_entries: 3,
            from_cursor: Vec::new(),
        })
        .await?
        .into_inner();
    assert_eq!(
        activity
            .entries
            .into_iter()
            .map(|row| row.transaction_id)
            .collect::<Vec<_>>(),
        expected_ids,
    );
    assert_eq!(
        requested.lock().await.as_slice(),
        &[4_096, 4_095, 4_094].repeat(3)
    );

    guard.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn explorer_drains_byte_split_wallet_mempool_across_overview_summary_snapshot_and_activity()
-> Result<()> {
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let page_one = build_wallet_entries(0, PAGE_ONE_ENTRIES, 1_750_000_000_000, &activations)?;
    let page_two = build_wallet_entries(
        PAGE_ONE_ENTRIES,
        PAGE_TWO_ENTRIES,
        1_750_000_100_000,
        &activations,
    )?;
    let page_three = build_wallet_entries(
        PAGE_ONE_ENTRIES + PAGE_TWO_ENTRIES,
        PAGE_THREE_ENTRIES,
        1_750_000_200_000,
        &activations,
    )?;
    let expected_total_bytes: u64 = page_one
        .iter()
        .chain(page_two.iter())
        .chain(page_three.iter())
        .map(|entry| u64::try_from(entry.raw_transaction_bytes.len()).unwrap_or(u64::MAX))
        .sum();
    let aggregate_wire_bytes = encoded_page_bytes(1, &page_one, &[1])
        + encoded_page_bytes(1, &page_two, &[2])
        + encoded_page_bytes(1, &page_three, &[]);
    assert!(
        aggregate_wire_bytes > 4 * 1_024 * 1_024,
        "3 pages must exceed tonic's 4 MiB single-message limit in aggregate ({aggregate_wire_bytes} bytes)"
    );
    let expected_newest_ids = globally_sorted_txids(&[&page_one, &page_two, &page_three]);

    let wallet_service = ScriptedWalletQuery::three_page_snapshot(page_one, page_two, page_three);
    let recorded_max_entries = wallet_service.recorded_max_entries.clone();
    let (mut client, guard) = spawn_explorer_over_scripted_wallet(wallet_service).await?;

    assert_overview_and_summary_totals(&mut client, expected_total_bytes).await?;
    assert_eq!(
        recorded_max_entries.lock().await.as_slice(),
        &[4_096, 3_846, 3_596, 4_096, 3_846, 3_596],
        "each continuation page must request the remaining 4,096-entry budget"
    );

    assert_snapshot_and_activity_global_ordering(
        &mut client,
        expected_total_bytes,
        &expected_newest_ids,
    )
    .await?;

    guard.shutdown().await;
    Ok(())
}

async fn assert_overview_and_summary_totals(
    client: &mut ExplorerQueryClient<Channel>,
    expected_total_bytes: u64,
) -> Result<()> {
    let overview = client
        .overview_snapshot(OverviewSnapshotRequest {
            recent_blocks_limit: 0,
            recent_transactions_limit: 0,
            mempool_window_seconds: 0,
            fee_summary_block_count: 0,
        })
        .await?
        .into_inner();
    let overview_mempool = overview
        .mempool
        .ok_or_else(|| eyre!("overview missing mempool summary"))?;
    assert_eq!(overview_mempool.transaction_count, TOTAL_BYTE_SPLIT_ENTRIES);
    assert_eq!(overview_mempool.total_size_bytes, expected_total_bytes);
    assert!(
        overview_mempool.oldest_entry_age_millis
            >= overview_mempool.newest_entry_age_millis + 199_000,
        "overview ages must span page 1 oldest and page 3 newest entries: {overview_mempool:?}"
    );

    let summary = client
        .mempool_summary(MempoolSummaryRequest::default())
        .await?
        .into_inner();
    assert_eq!(summary.transaction_count, TOTAL_BYTE_SPLIT_ENTRIES);
    assert_eq!(summary.total_size_bytes, expected_total_bytes);
    let shape_total: u32 = summary
        .privacy_shape_distribution
        .iter()
        .map(|bucket| bucket.count)
        .sum();
    assert_eq!(shape_total, TOTAL_BYTE_SPLIT_ENTRIES);
    Ok(())
}

async fn assert_snapshot_and_activity_global_ordering(
    client: &mut ExplorerQueryClient<Channel>,
    expected_total_bytes: u64,
    expected_newest_ids: &[String],
) -> Result<()> {
    let snap_first = client
        .mempool_snapshot(MempoolSnapshotRequest {
            max_entries: 120,
            from_cursor: Vec::new(),
        })
        .await?
        .into_inner();
    let snap_summary = snap_first
        .summary
        .ok_or_else(|| eyre!("MempoolSnapshot missing summary"))?;
    assert_eq!(snap_summary.transaction_count, TOTAL_BYTE_SPLIT_ENTRIES);
    assert_eq!(snap_summary.total_size_bytes, expected_total_bytes);
    assert_eq!(snap_first.entries.len(), 120);
    let first_ids: Vec<String> = snap_first
        .entries
        .iter()
        .map(|row| row.transaction_id.clone())
        .collect();
    assert_eq!(first_ids.as_slice(), &expected_newest_ids[..120]);

    let snap_second = client
        .mempool_snapshot(MempoolSnapshotRequest {
            max_entries: 120,
            from_cursor: snap_first.next_cursor,
        })
        .await?
        .into_inner();
    let second_ids: Vec<String> = snap_second
        .entries
        .iter()
        .map(|row| row.transaction_id.clone())
        .collect();
    assert_eq!(second_ids.as_slice(), &expected_newest_ids[120..240]);

    let mut activity_ids = Vec::with_capacity(expected_newest_ids.len());
    let mut from_cursor = Vec::new();
    loop {
        let activity_page = client
            .mempool_activity(MempoolActivityRequest {
                max_entries: 256,
                from_cursor,
            })
            .await?
            .into_inner();
        if activity_page.entries.is_empty() {
            break;
        }
        for row in activity_page.entries {
            activity_ids.push(row.transaction_id);
        }
        if activity_page.next_cursor.is_empty() {
            break;
        }
        from_cursor = activity_page.next_cursor;
    }
    assert_eq!(activity_ids, expected_newest_ids);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn explorer_restarts_on_mid_walk_epoch_change_and_rejects_stalled_or_churning_walks()
-> Result<()> {
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let page_one = build_wallet_entries(0, 3, 1_750_000_000_000, &activations)?;
    let page_two = build_wallet_entries(3, 2, 1_750_000_010_000, &activations)?;

    // 1. A single mid-walk cursor expiry restarts cleanly from `from_cursor = []` without double counting.
    let recovering_wallet =
        ScriptedWalletQuery::recovering_after_cursor_expiry(page_one.clone(), page_two.clone());
    let (mut client, guard) = spawn_explorer_over_scripted_wallet(recovering_wallet).await?;
    let summary = client
        .mempool_summary(MempoolSummaryRequest::default())
        .await?
        .into_inner();
    assert_eq!(summary.transaction_count, 5);
    guard.shutdown().await;

    // 2. Perpetual epoch churn across all 3 attempts surfaces `UNAVAILABLE`.
    let churning_wallet = ScriptedWalletQuery::perpetual_epoch_mismatch(page_one);
    let (mut churn_client, churn_guard) =
        spawn_explorer_over_scripted_wallet(churning_wallet).await?;
    let churn_status = churn_client
        .mempool_summary(MempoolSummaryRequest::default())
        .await
        .err()
        .ok_or_else(|| eyre!("expected UNAVAILABLE after exhausted pagination restarts"))?;
    assert_eq!(churn_status.code(), Code::Unavailable);
    assert_eq!(
        churn_status
            .get_error_details()
            .error_info()
            .map(|detail| (detail.domain.clone(), detail.reason.clone())),
        Some((
            ZINDER_ERROR_DOMAIN.to_owned(),
            ErrorReason::UpstreamUnreachable.as_str_name().to_owned(),
        )),
    );
    churn_guard.shutdown().await;

    // 3. An empty page carrying a non-empty `next_cursor` fails closed with `INTERNAL`.
    let stalled_wallet = ScriptedWalletQuery::stalled_empty_cursor();
    let (mut stalled_client, stalled_guard) =
        spawn_explorer_over_scripted_wallet(stalled_wallet).await?;
    let stalled_status = stalled_client
        .mempool_summary(MempoolSummaryRequest::default())
        .await
        .err()
        .ok_or_else(|| eyre!("expected INTERNAL on empty page with non-empty next_cursor"))?;
    assert_eq!(stalled_status.code(), Code::Internal);
    stalled_guard.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn explorer_prices_every_snapshot_page_at_the_block_after_the_walk_epoch_tip() -> Result<()> {
    let activations = NetworkUpgradeActivations::empty(Network::ZcashMainnet);
    let pages = [
        build_grace_floor_wallet_entries(0, 3, 1_750_000_000_000, &activations)?,
        build_grace_floor_wallet_entries(3, 2, 1_750_000_010_000, &activations)?,
    ];
    // Mainnet lowers the marginal fee from 5,000 to 1,000 zatoshis per
    // logical action at height 3,590,000. A tip that moves between pages
    // restarts the walk, so every page is priced at the tip it ends on.
    let cases = [
        (
            "tip 3,589,998",
            ScriptedWalletQuery::mainnet_pages(3_589_998, pages.clone()),
            10_000,
        ),
        (
            "tip 3,589,999",
            ScriptedWalletQuery::mainnet_pages(3_589_999, pages.clone()),
            2_000,
        ),
        (
            "tip advancing after the first page",
            ScriptedWalletQuery::mainnet_tip_advancing_after_first_page(pages),
            2_000,
        ),
    ];

    for (case, wallet_service, fee_zat) in cases {
        let (mut client, guard) = spawn_explorer_on(
            Network::ZcashMainnet,
            wallet_service,
            tempfile::tempdir()?,
            |adapter| adapter,
        )
        .await?;
        let snapshot = client
            .mempool_snapshot(MempoolSnapshotRequest {
                max_entries: 10,
                ..Default::default()
            })
            .await?
            .into_inner();
        let activity = client
            .mempool_activity(MempoolActivityRequest {
                max_entries: 10,
                ..Default::default()
            })
            .await?
            .into_inner();
        guard.shutdown().await;

        for (surface, entries) in [
            ("snapshot", &snapshot.entries),
            ("activity", &activity.entries),
        ] {
            assert_eq!(
                entries
                    .iter()
                    .map(|entry| entry.zip317_conventional_fee_zat)
                    .collect::<Vec<_>>(),
                [Some(fee_zat); 5],
                "{surface} at {case}"
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn explorer_mempool_serves_pre_nu8_entries() -> Result<()> {
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let entries = build_grace_floor_wallet_entries(0, 2, 1_750_000_000_000, &activations)?;
    let expected_ids = globally_sorted_txids(&[&entries]);
    let wallet_service =
        ScriptedWalletQuery::single_page_at_tip(Network::ZcashRegtest, 10, entries);
    let (mut client, guard) = spawn_explorer_on(
        Network::ZcashRegtest,
        wallet_service,
        tempfile::tempdir()?,
        |adapter| adapter,
    )
    .await?;

    let summary = client
        .mempool_summary(MempoolSummaryRequest::default())
        .await?
        .into_inner();
    let snapshot = client
        .mempool_snapshot(MempoolSnapshotRequest {
            max_entries: 10,
            ..Default::default()
        })
        .await?
        .into_inner();
    let activity = client
        .mempool_activity(MempoolActivityRequest {
            max_entries: 10,
            ..Default::default()
        })
        .await?
        .into_inner();
    guard.shutdown().await;

    assert_eq!(summary.transaction_count, 2);
    for (surface, rows) in [
        ("snapshot", &snapshot.entries),
        ("activity", &activity.entries),
    ] {
        let ids: Vec<String> = rows.iter().map(|row| row.transaction_id.clone()).collect();
        assert_eq!(ids, expected_ids, "{surface} txid order");
        for row in rows {
            assert_eq!(row.logical_actions, 1, "{surface} logical_actions");
            // Independently derived Regtest ZIP 317 fee: 1,000 zat/action * max(2, 1) actions.
            assert_eq!(row.zip317_conventional_fee_zat, Some(2_000), "{surface}");
            assert_eq!(row.paid_fee_zat, None, "{surface}");
        }
    }
    Ok(())
}

fn nu8_mempool_entry() -> Result<(zinder_testkit::Nu8TransactionOracle, chain::MempoolEntry)> {
    let chain = Nu8RegtestChain::load()?;
    let nu8_height = BlockHeight::new(NU8_ACTIVATION_HEIGHT.value() + 1);
    let oracle = chain.oracles(nu8_height).get(1).cloned().ok_or_else(|| {
        eyre!(
            "NU8 fixture block {} has no spend transaction",
            nu8_height.value()
        )
    })?;
    let raw_transaction_bytes = chain.transaction_bytes(nu8_height, 1)?;
    let entry = chain::MempoolEntry {
        transaction_id: encode_rpc_transaction_id_hex(oracle.transaction_id),
        auth_digest: oracle
            .auth_digest
            .map_or_else(String::new, zinder_core::wire::encode_rpc_auth_digest_hex),
        raw_transaction_bytes,
        compact_transaction_data: Some(chain::CompactTransactionData::default()),
        first_seen_unix_millis: 1_750_000_000_000,
        first_seen_chain_epoch: None,
        transparent_outputs: Vec::new(),
        transparent_spends: Vec::new(),
    };
    Ok((oracle, entry))
}

#[tokio::test(flavor = "multi_thread")]
async fn explorer_mempool_serves_nu8_v7_entry() -> Result<()> {
    let (oracle, entry) = nu8_mempool_entry()?;
    let wallet_service = ScriptedWalletQuery::single_page_at_tip(
        Network::ZcashRegtest,
        NU8_ACTIVATION_HEIGHT.value(),
        vec![entry],
    );
    let (mut client, guard) = spawn_explorer_on(
        Network::ZcashRegtest,
        wallet_service,
        tempfile::tempdir()?,
        |adapter| adapter,
    )
    .await?;

    let summary = client
        .mempool_summary(MempoolSummaryRequest::default())
        .await?
        .into_inner();
    let snapshot = client
        .mempool_snapshot(MempoolSnapshotRequest {
            max_entries: 10,
            ..Default::default()
        })
        .await?
        .into_inner();
    let activity = client
        .mempool_activity(MempoolActivityRequest {
            max_entries: 10,
            ..Default::default()
        })
        .await?
        .into_inner();
    guard.shutdown().await;

    assert_eq!(summary.transaction_count, 1);
    for (surface, rows) in [
        ("snapshot", &snapshot.entries),
        ("activity", &activity.entries),
    ] {
        assert_eq!(rows.len(), 1, "{surface}");
        let row = &rows[0];
        assert_eq!(
            row.version.as_ref().map(|version| version.kind),
            Some(TransactionVersionKind::V7 as i32),
            "{surface}"
        );
        assert_eq!(row.paid_fee_zat, oracle.explicit_fee_zat, "{surface}");
        assert_eq!(
            row.transparent_output_total_zat,
            oracle.output_total_zat(),
            "{surface}"
        );
        let counts = row
            .component_counts
            .as_ref()
            .ok_or_else(|| eyre!("{surface} missing component_counts"))?;
        assert_eq!(
            usize::try_from(counts.transparent_input_count)?,
            oracle.script_inputs.len() + oracle.post_quantum_inputs.len(),
            "{surface}"
        );
        assert_eq!(
            usize::try_from(counts.transparent_output_count)?,
            oracle.script_outputs.len() + oracle.post_quantum_outputs.len(),
            "{surface}"
        );
        // Block 111 tx 1 has 1 script input and 1 script + 1 post-quantum output (3 logical actions),
        // priced at Regtest Revision 2 (1,000 zat/action).
        assert_eq!(row.logical_actions, 3, "{surface}");
        assert_eq!(row.zip317_conventional_fee_zat, Some(3_000), "{surface}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn explorer_preserves_point_in_time_membership_across_same_epoch_updates() -> Result<()> {
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let initial = build_wallet_entries(0, 2, 1_750_000_000_000, &activations)?;
    let entry_c = build_wallet_entries(2, 1, 1_750_000_050_000, &activations)?;
    let entry_a = initial[0].clone();
    let entry_b = initial[1].clone();
    let entry_c = entry_c[0].clone();

    // 1. Pinned walk at `{A, B}` serves `[A]` then `[B]` (`2` entries, never `{A, B, C}`).
    let pinned_wallet =
        ScriptedWalletQuery::two_pages_with_resume_cursors(entry_a.clone(), entry_b.clone());
    let (mut pinned_client, pinned_guard) =
        spawn_explorer_over_scripted_wallet(pinned_wallet).await?;
    let pinned_snap = pinned_client
        .mempool_snapshot(MempoolSnapshotRequest {
            max_entries: 10,
            from_cursor: Vec::new(),
        })
        .await?
        .into_inner();
    assert_eq!(
        pinned_snap
            .summary
            .as_ref()
            .map(|summary| summary.transaction_count),
        Some(2)
    );
    assert_eq!(
        pinned_snap
            .entries
            .iter()
            .map(|row| row.transaction_id.as_str())
            .collect::<Vec<_>>(),
        vec![
            entry_b.transaction_id.as_str(),
            entry_a.transaction_id.as_str()
        ]
    );
    pinned_guard.shutdown().await;

    // 2. If page 2 shifts `events_resume_cursor` after `A` is evicted and `C` added,
    //    explorer restarts from `from_cursor = []` and reports `{B, C}` (`2` entries, never `3`).
    let shifted_wallet = ScriptedWalletQuery::resume_cursor_shift_then_updated_set(
        entry_a,
        entry_b.clone(),
        entry_c.clone(),
    );
    let (mut shifted_client, shifted_guard) =
        spawn_explorer_over_scripted_wallet(shifted_wallet).await?;
    let shifted_snap = shifted_client
        .mempool_snapshot(MempoolSnapshotRequest {
            max_entries: 10,
            from_cursor: Vec::new(),
        })
        .await?
        .into_inner();
    assert_eq!(
        shifted_snap
            .summary
            .as_ref()
            .map(|summary| summary.transaction_count),
        Some(2),
        "explorer must never combine page 1's evicted A with post-restart {{B, C}}"
    );
    assert_eq!(
        shifted_snap
            .entries
            .iter()
            .map(|row| row.transaction_id.as_str())
            .collect::<Vec<_>>(),
        vec![
            entry_c.transaction_id.as_str(),
            entry_b.transaction_id.as_str()
        ]
    );
    shifted_guard.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn explorer_propagates_first_page_epoch_pin_and_unsupported_encoding_without_retrying()
-> Result<()> {
    // 1. First-page `CHAIN_EPOCH_PIN_UNAVAILABLE` fails immediately after 1 call as `FAILED_PRECONDITION`.
    let pin_wallet = ScriptedWalletQuery::fixed_error(zinder_proto::status_for_reason(
        ErrorReason::ChainEpochPinUnavailable,
        "mempool view did not converge to visible tip within 5s",
    ));
    let pin_calls = pin_wallet.recorded_max_entries.clone();
    let (mut pin_client, pin_guard) = spawn_explorer_over_scripted_wallet(pin_wallet).await?;
    let pin_status = pin_client
        .mempool_summary(MempoolSummaryRequest::default())
        .await
        .err()
        .ok_or_else(|| eyre!("expected first-page CHAIN_EPOCH_PIN_UNAVAILABLE failure"))?;
    assert_eq!(pin_status.code(), Code::FailedPrecondition);
    assert_eq!(
        pin_status
            .get_error_details()
            .error_info()
            .map(|detail| (detail.domain.clone(), detail.reason.clone())),
        Some((
            ZINDER_ERROR_DOMAIN.to_owned(),
            ErrorReason::ChainEpochPinUnavailable
                .as_str_name()
                .to_owned(),
        )),
    );
    assert_eq!(
        pin_calls.lock().await.len(),
        1,
        "first-page CHAIN_EPOCH_PIN_UNAVAILABLE must not retry"
    );
    pin_guard.shutdown().await;

    // 2. `UNSUPPORTED_WALLET_ENCODING` fails immediately after 1 call on both `MempoolSummary` and `OverviewSnapshot`.
    let encoding_wallet = ScriptedWalletQuery::fixed_error(zinder_proto::status_for_reason(
        ErrorReason::UnsupportedWalletEncoding,
        "mempool entry exceeds unary response budget",
    ));
    let encoding_calls = encoding_wallet.recorded_max_entries.clone();
    let (mut enc_client, enc_guard) = spawn_explorer_over_scripted_wallet(encoding_wallet).await?;
    for status in [
        enc_client
            .mempool_summary(MempoolSummaryRequest::default())
            .await
            .err()
            .ok_or_else(|| eyre!("expected MempoolSummary UNSUPPORTED_WALLET_ENCODING"))?,
        enc_client
            .overview_snapshot(OverviewSnapshotRequest::default())
            .await
            .err()
            .ok_or_else(|| eyre!("expected OverviewSnapshot UNSUPPORTED_WALLET_ENCODING"))?,
    ] {
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(
            status
                .get_error_details()
                .error_info()
                .map(|detail| (detail.domain.clone(), detail.reason.clone())),
            Some((
                ZINDER_ERROR_DOMAIN.to_owned(),
                ErrorReason::UnsupportedWalletEncoding
                    .as_str_name()
                    .to_owned(),
            )),
        );
    }
    assert_eq!(
        encoding_calls.lock().await.len(),
        2,
        "UNSUPPORTED_WALLET_ENCODING must make exactly 1 upstream call per explorer RPC"
    );
    enc_guard.shutdown().await;
    Ok(())
}

#[derive(Clone)]
enum WalletSnapshotBehavior {
    ThreePages([Vec<chain::MempoolEntry>; 3]),
    ExpireOnceThenTwoPages {
        expired_once: Arc<AtomicBool>,
        pages: [Vec<chain::MempoolEntry>; 2],
    },
    TwoPinnedPages([Vec<chain::MempoolEntry>; 2]),
    ResumeCursorShiftThenUpdatedSet {
        shifted_once: Arc<AtomicBool>,
        entries: Arc<[chain::MempoolEntry; 3]>,
    },
    FixedError(Status),
    PerpetualEpochMismatch(Vec<chain::MempoolEntry>),
    StalledEmptyCursor,
    MainnetPages {
        visible_tip_height: u32,
        pages: [Vec<chain::MempoolEntry>; 2],
    },
    /// Mainnet pages whose visible tip moves from 3,589,998 to 3,589,999
    /// once the second page has been served.
    MainnetTipAdvancesAfterFirstPage {
        advanced: Arc<AtomicBool>,
        pages: [Vec<chain::MempoolEntry>; 2],
    },
    SinglePageAtTip {
        network: Network,
        visible_tip_height: u32,
        entries: Vec<chain::MempoolEntry>,
    },
}

/// Runs inside one scripted wallet call, as the named method answers.
type WalletCallHook = Arc<dyn Fn() -> Result<(), String> + Send + Sync>;

#[derive(Clone)]
pub(super) struct ScriptedWalletQuery {
    behavior: WalletSnapshotBehavior,
    recorded_max_entries: Arc<Mutex<Vec<u32>>>,
    during_call: Option<(&'static str, WalletCallHook)>,
    /// The tip `VisibleTipBlock` reports for the current epoch.
    reported_tip: chain::BlockTip,
    /// Whether a `VisibleTipBlock` pinned to an epoch never answers.
    stalls_epoch_pins: bool,
    /// The block the canonical writer behind this wallet plane cannot
    /// decode, so its tip answers refuse.
    holds_at: Option<UpgradeNotDecodableDetail>,
    /// The tip `ChainValuePoolsAtTip` reports its pools at, when the
    /// writer's node is not at `reported_tip`.
    value_pools_tip: Option<chain::BlockTip>,
    settled_tips: SettledTipScript,
}

/// How `SettledTipBlock` answers: after `delay`, counting each call.
#[derive(Clone, Default)]
struct SettledTipScript {
    calls: Arc<AtomicUsize>,
    delay: Duration,
}

impl ScriptedWalletQuery {
    pub(super) fn three_page_snapshot(
        first: Vec<chain::MempoolEntry>,
        second: Vec<chain::MempoolEntry>,
        third: Vec<chain::MempoolEntry>,
    ) -> Self {
        Self {
            behavior: WalletSnapshotBehavior::ThreePages([first, second, third]),
            recorded_max_entries: Arc::new(Mutex::new(Vec::new())),
            during_call: None,
            reported_tip: test_block_tip(),
            stalls_epoch_pins: false,
            holds_at: None,
            value_pools_tip: None,
            settled_tips: SettledTipScript::default(),
        }
    }

    fn recovering_after_cursor_expiry(
        first: Vec<chain::MempoolEntry>,
        second: Vec<chain::MempoolEntry>,
    ) -> Self {
        Self {
            behavior: WalletSnapshotBehavior::ExpireOnceThenTwoPages {
                expired_once: Arc::new(AtomicBool::new(false)),
                pages: [first, second],
            },
            recorded_max_entries: Arc::new(Mutex::new(Vec::new())),
            during_call: None,
            reported_tip: test_block_tip(),
            stalls_epoch_pins: false,
            holds_at: None,
            value_pools_tip: None,
            settled_tips: SettledTipScript::default(),
        }
    }

    fn two_pages_with_resume_cursors(
        first: chain::MempoolEntry,
        second: chain::MempoolEntry,
    ) -> Self {
        Self {
            behavior: WalletSnapshotBehavior::TwoPinnedPages([vec![first], vec![second]]),
            recorded_max_entries: Arc::new(Mutex::new(Vec::new())),
            during_call: None,
            reported_tip: test_block_tip(),
            stalls_epoch_pins: false,
            holds_at: None,
            value_pools_tip: None,
            settled_tips: SettledTipScript::default(),
        }
    }

    fn resume_cursor_shift_then_updated_set(
        entry_a: chain::MempoolEntry,
        entry_b: chain::MempoolEntry,
        entry_c: chain::MempoolEntry,
    ) -> Self {
        Self {
            behavior: WalletSnapshotBehavior::ResumeCursorShiftThenUpdatedSet {
                shifted_once: Arc::new(AtomicBool::new(false)),
                entries: Arc::new([entry_a, entry_b, entry_c]),
            },
            recorded_max_entries: Arc::new(Mutex::new(Vec::new())),
            during_call: None,
            reported_tip: test_block_tip(),
            stalls_epoch_pins: false,
            holds_at: None,
            value_pools_tip: None,
            settled_tips: SettledTipScript::default(),
        }
    }

    fn fixed_error(status: Status) -> Self {
        Self {
            behavior: WalletSnapshotBehavior::FixedError(status),
            recorded_max_entries: Arc::new(Mutex::new(Vec::new())),
            during_call: None,
            reported_tip: test_block_tip(),
            stalls_epoch_pins: false,
            holds_at: None,
            value_pools_tip: None,
            settled_tips: SettledTipScript::default(),
        }
    }

    fn perpetual_epoch_mismatch(entries: Vec<chain::MempoolEntry>) -> Self {
        Self {
            behavior: WalletSnapshotBehavior::PerpetualEpochMismatch(entries),
            recorded_max_entries: Arc::new(Mutex::new(Vec::new())),
            during_call: None,
            reported_tip: test_block_tip(),
            stalls_epoch_pins: false,
            holds_at: None,
            value_pools_tip: None,
            settled_tips: SettledTipScript::default(),
        }
    }

    /// Runs `hook` while `method` answers, as a view catch-up that lands
    /// during the Explorer's await on that call.
    fn during(mut self, method: &'static str, hook: WalletCallHook) -> Self {
        self.during_call = Some((method, hook));
        self
    }

    /// Reports `tip` as the current epoch's visible tip; earlier blocks keep
    /// the fixture's block 1.
    pub(super) fn reporting_tip(mut self, tip: chain::BlockTip) -> Self {
        self.reported_tip = tip;
        self
    }

    /// Reports value pools at `tip`, as a writer's node ahead of this
    /// wallet reader does.
    fn reporting_value_pools_at(mut self, tip: chain::BlockTip) -> Self {
        self.value_pools_tip = Some(tip);
        self
    }

    /// Never answers a `VisibleTipBlock` pinned to an epoch.
    fn stalling_epoch_pins(mut self) -> Self {
        self.stalls_epoch_pins = true;
        self
    }

    /// Refuses every tip answer, as a wallet plane whose canonical writer
    /// holds below `park` does, and serves the rest of its chain view.
    fn holding_at(mut self, park: UpgradeNotDecodableDetail) -> Self {
        self.holds_at = Some(park);
        self
    }

    /// Answers each `SettledTipBlock` call after `delay`.
    fn delaying_settled_tips(mut self, delay: Duration) -> Self {
        self.settled_tips.delay = delay;
        self
    }

    fn refuse_while_held(&self) -> Result<(), Status> {
        self.holds_at.map_or(Ok(()), |park| {
            Err(not_ready_status(&ReadinessCause::upgrade_not_decodable(
                park,
            )))
        })
    }

    fn run_hook(&self, method: &'static str) -> Result<(), Status> {
        match &self.during_call {
            Some((hooked, hook)) if *hooked == method => hook().map_err(Status::internal),
            Some(_) | None => Ok(()),
        }
    }

    fn mainnet_pages(visible_tip_height: u32, pages: [Vec<chain::MempoolEntry>; 2]) -> Self {
        Self::with_behavior(WalletSnapshotBehavior::MainnetPages {
            visible_tip_height,
            pages,
        })
    }

    fn mainnet_tip_advancing_after_first_page(pages: [Vec<chain::MempoolEntry>; 2]) -> Self {
        Self::with_behavior(WalletSnapshotBehavior::MainnetTipAdvancesAfterFirstPage {
            advanced: Arc::new(AtomicBool::new(false)),
            pages,
        })
    }

    fn single_page_at_tip(
        network: Network,
        visible_tip_height: u32,
        entries: Vec<chain::MempoolEntry>,
    ) -> Self {
        Self::with_behavior(WalletSnapshotBehavior::SinglePageAtTip {
            network,
            visible_tip_height,
            entries,
        })
        .reporting_tip(chain::BlockTip {
            height: visible_tip_height,
            hash: "22".repeat(32),
        })
    }

    fn with_behavior(behavior: WalletSnapshotBehavior) -> Self {
        Self {
            behavior,
            recorded_max_entries: Arc::new(Mutex::new(Vec::new())),
            during_call: None,
            reported_tip: test_block_tip(),
            stalls_epoch_pins: false,
            holds_at: None,
            value_pools_tip: None,
            settled_tips: SettledTipScript::default(),
        }
    }

    fn stalled_empty_cursor() -> Self {
        Self {
            behavior: WalletSnapshotBehavior::StalledEmptyCursor,
            recorded_max_entries: Arc::new(Mutex::new(Vec::new())),
            during_call: None,
            reported_tip: test_block_tip(),
            stalls_epoch_pins: false,
            holds_at: None,
            value_pools_tip: None,
            settled_tips: SettledTipScript::default(),
        }
    }
}

type EmptyWalletStream<T> =
    std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<T, Status>> + Send + 'static>>;

/// The only transaction the scripted wallet plane proves absent.
fn absent_transaction_id() -> String {
    "33".repeat(32)
}

fn unused_wallet_method<T>() -> Result<Response<T>, Status> {
    Err(Status::unimplemented(
        "unused in explorer mempool pagination test",
    ))
}

#[tonic::async_trait]
impl ChainIndex for ScriptedWalletQuery {
    type CompactNullifiersInRangeStream = EmptyWalletStream<chain::CompactNullifiersInRangeChunk>;

    async fn compact_nullifiers_in_range(
        &self,
        _: Request<chain::CompactNullifiersInRangeRequest>,
    ) -> Result<Response<Self::CompactNullifiersInRangeStream>, Status> {
        Err(Status::unimplemented(
            "compact nullifier ranges are unavailable",
        ))
    }

    async fn standard_fee(
        &self,
        _: Request<chain::StandardFeeRequest>,
    ) -> Result<Response<chain::StandardFeeResponse>, Status> {
        Err(Status::unimplemented("standard fee is unavailable"))
    }

    type CompactBlocksInRangeStream = EmptyWalletStream<chain::CompactBlocksInRangeChunk>;
    type FullBlocksInRangeStream = EmptyWalletStream<chain::FullBlocksInRangeChunk>;
    type ChainEventsStream = EmptyWalletStream<chain::ChainEventEnvelope>;
    type FollowBlocksStream = EmptyWalletStream<chain::FollowBlocksStep>;
    type MempoolEventsStream = EmptyWalletStream<chain::MempoolEventEnvelope>;

    async fn settled_tip_block(
        &self,
        _request: Request<chain::SettledTipBlockRequest>,
    ) -> Result<Response<chain::SettledTipBlockResponse>, Status> {
        self.settled_tips.calls.fetch_add(1, Ordering::SeqCst);
        if !self.settled_tips.delay.is_zero() {
            tokio::time::sleep(self.settled_tips.delay).await;
        }
        if self.holds_at.is_none() {
            return unused_wallet_method();
        }
        Ok(Response::new(chain::SettledTipBlockResponse {
            chain_view: Some(held_chain_view()),
            settled_tip_block: Some(chain::BlockId {
                height: test_block_tip().height,
                block_hash: test_block_tip().hash,
            }),
        }))
    }

    async fn block_id_by_selector(
        &self,
        request: Request<chain::BlockSelectorRequest>,
    ) -> Result<Response<chain::BlockIdResponse>, Status> {
        let height = match request
            .into_inner()
            .selector
            .and_then(|selector| selector.selector)
        {
            Some(chain::block_selector::Selector::Height(height)) => height,
            Some(chain::block_selector::Selector::Hash(hash)) if hash == test_block_tip().hash => {
                test_block_tip().height
            }
            Some(chain::block_selector::Selector::Hash(_)) => {
                return Err(Status::not_found("no block with that hash"));
            }
            _ => return unused_wallet_method(),
        };
        let block_hash = if height == self.reported_tip.height {
            self.reported_tip.hash.clone()
        } else if height == test_block_tip().height {
            test_block_tip().hash
        } else {
            return Err(Status::not_found("no block at that height"));
        };
        Ok(Response::new(chain::BlockIdResponse {
            chain_view: None,
            block_id: Some(chain::BlockId { height, block_hash }),
        }))
    }

    async fn block_header_by_selector(
        &self,
        request: Request<chain::BlockSelectorRequest>,
    ) -> Result<Response<chain::BlockHeaderResponse>, Status> {
        let block_id = self
            .block_id_by_selector(request)
            .await?
            .into_inner()
            .block_id;
        Ok(Response::new(chain::BlockHeaderResponse {
            chain_view: None,
            block_header: Some(chain::BlockHeader {
                block_id,
                ..chain::BlockHeader::default()
            }),
        }))
    }

    async fn compact_block(
        &self,
        _request: Request<chain::CompactBlockRequest>,
    ) -> Result<Response<chain::CompactBlockResponse>, Status> {
        unused_wallet_method()
    }

    async fn compact_blocks_in_range(
        &self,
        _request: Request<chain::CompactBlocksInRangeRequest>,
    ) -> Result<Response<Self::CompactBlocksInRangeStream>, Status> {
        unused_wallet_method()
    }

    async fn full_block(
        &self,
        _request: Request<chain::FullBlockRequest>,
    ) -> Result<Response<chain::FullBlockResponse>, Status> {
        unused_wallet_method()
    }

    async fn full_blocks_in_range(
        &self,
        _request: Request<chain::FullBlocksInRangeRequest>,
    ) -> Result<Response<Self::FullBlocksInRangeStream>, Status> {
        unused_wallet_method()
    }

    async fn transaction(
        &self,
        request: Request<chain::TransactionRequest>,
    ) -> Result<Response<chain::TransactionStatusResponse>, Status> {
        // No transaction is mined here, so a held wallet plane refuses the
        // mempool fallback of every lookup.
        self.refuse_while_held()?;
        if request.into_inner().transaction_id == absent_transaction_id() {
            return Err(TransactionAbsence {
                chain_epoch_id: ChainEpochId::new(1),
                first_covered_height: BlockHeight::new(1),
                visible_tip_height: BlockHeight::new(1),
                visible_tip_hash: BlockHash::from_bytes([1; 32]),
                covers_mempool: true,
            }
            .into_status("no such transaction"));
        }
        Err(status_for_reason(
            ErrorReason::ChainEpochMissing,
            "the live mempool answered at another chain epoch; retry",
        ))
    }

    async fn history_proof(
        &self,
        _request: Request<chain::HistoryProofRequest>,
    ) -> Result<Response<chain::HistoryProofResponse>, Status> {
        unused_wallet_method()
    }

    async fn compact_block_witnesses(
        &self,
        _request: Request<chain::CompactBlockWitnessesRequest>,
    ) -> Result<Response<chain::CompactBlockWitnessesResponse>, Status> {
        unused_wallet_method()
    }

    async fn tree_state_at_height(
        &self,
        _request: Request<chain::TreeStateAtHeightRequest>,
    ) -> Result<Response<chain::TreeStateResponse>, Status> {
        unused_wallet_method()
    }

    async fn latest_tree_state_checkpoint(
        &self,
        _request: Request<chain::LatestTreeStateCheckpointRequest>,
    ) -> Result<Response<chain::TreeStateResponse>, Status> {
        unused_wallet_method()
    }

    async fn subtree_roots(
        &self,
        _request: Request<chain::SubtreeRootsRequest>,
    ) -> Result<Response<chain::SubtreeRootsResponse>, Status> {
        unused_wallet_method()
    }

    async fn broadcast_transaction(
        &self,
        _request: Request<chain::BroadcastTransactionRequest>,
    ) -> Result<Response<chain::BroadcastTransactionResponse>, Status> {
        unused_wallet_method()
    }

    async fn chain_events(
        &self,
        _request: Request<chain::ChainEventsRequest>,
    ) -> Result<Response<Self::ChainEventsStream>, Status> {
        unused_wallet_method()
    }

    async fn chain_events_resume_point(
        &self,
        _request: Request<chain::ChainEventsResumePointRequest>,
    ) -> Result<Response<chain::ChainEventsResumePointResponse>, Status> {
        unused_wallet_method()
    }

    async fn mempool_events(
        &self,
        _request: Request<chain::MempoolEventsRequest>,
    ) -> Result<Response<Self::MempoolEventsStream>, Status> {
        unused_wallet_method()
    }

    async fn follow_blocks(
        &self,
        _request: Request<chain::FollowBlocksRequest>,
    ) -> Result<Response<Self::FollowBlocksStream>, Status> {
        unused_wallet_method()
    }

    async fn server_info(
        &self,
        _request: Request<chain::ServerInfoRequest>,
    ) -> Result<Response<chain::ServerInfoResponse>, Status> {
        self.run_hook("ServerInfo")?;
        unused_wallet_method()
    }

    async fn network_upgrade_activations(
        &self,
        _request: Request<chain::NetworkUpgradeActivationsRequest>,
    ) -> Result<Response<chain::NetworkUpgradeActivationsResponse>, Status> {
        let activations = if self.reported_tip.height >= NU8_ACTIVATION_HEIGHT.value()
            && self.reported_tip.height < 3_000_000
        {
            vec![chain::NetworkUpgradeActivation {
                consensus_branch_id: 0x42E1_3092,
                name: "NU8".to_owned(),
                activation_height: NU8_ACTIVATION_HEIGHT.value(),
            }]
        } else {
            Vec::new()
        };
        Ok(Response::new(chain::NetworkUpgradeActivationsResponse {
            chain_view: None,
            activations,
        }))
    }

    async fn visible_tip_block(
        &self,
        request: Request<VisibleTipBlockRequest>,
    ) -> Result<Response<VisibleTipBlockResponse>, Status> {
        self.run_hook("VisibleTipBlock")?;
        let at_epoch_id = request.into_inner().at_epoch_id;
        if at_epoch_id.is_none() {
            self.refuse_while_held()?;
        }
        if at_epoch_id.is_some() && self.stalls_epoch_pins {
            std::future::pending::<()>().await;
        }
        // This reader retains only its current epoch, 1.
        if at_epoch_id.is_some_and(|epoch_id| epoch_id != 1) {
            return Err(zinder_proto::status_for_reason(
                ErrorReason::ChainEpochPinUnavailable,
                "the epoch is no longer retained",
            ));
        }
        let mut chain_view = test_chain_view(1);
        if let Some(chain_epoch) = chain_view.chain_epoch.as_mut() {
            chain_epoch.visible_tip = Some(self.reported_tip.clone());
        }
        Ok(Response::new(VisibleTipBlockResponse {
            chain_view: Some(chain_view),
            visible_tip_block: Some(chain::BlockId {
                height: self.reported_tip.height,
                block_hash: self.reported_tip.hash.clone(),
            }),
        }))
    }

    async fn chain_value_pools_at_tip(
        &self,
        _request: Request<ChainValuePoolsAtTipRequest>,
    ) -> Result<Response<ChainValuePoolsAtTipResponse>, Status> {
        self.refuse_while_held()?;
        Ok(Response::new(ChainValuePoolsAtTipResponse {
            chain_view: Some(test_chain_view(1)),
            pools: test_value_pools(),
            source_tip: Some(
                self.value_pools_tip
                    .clone()
                    .unwrap_or_else(|| self.reported_tip.clone()),
            ),
        }))
    }

    async fn mempool_snapshot(
        &self,
        request: Request<WalletMempoolSnapshotRequest>,
    ) -> Result<Response<WalletMempoolSnapshotResponse>, Status> {
        let inner = request.into_inner();
        self.run_hook("MempoolSnapshot")?;
        self.refuse_while_held()?;
        self.recorded_max_entries
            .lock()
            .await
            .push(inner.max_entries);
        self.serve_scripted_snapshot(&inner.from_cursor)
            .map(Response::new)
    }
}

impl ScriptedWalletQuery {
    fn serve_scripted_snapshot(
        &self,
        from_cursor: &[u8],
    ) -> Result<WalletMempoolSnapshotResponse, Status> {
        match &self.behavior {
            WalletSnapshotBehavior::ThreePages(pages) => serve_three_pages(pages, from_cursor),
            WalletSnapshotBehavior::ExpireOnceThenTwoPages {
                expired_once,
                pages,
            } => serve_expire_once(expired_once, pages, from_cursor),
            WalletSnapshotBehavior::PerpetualEpochMismatch(entries) => {
                serve_epoch_mismatch(entries, from_cursor)
            }
            WalletSnapshotBehavior::TwoPinnedPages(pages) => serve_pinned_pages(pages, from_cursor),
            WalletSnapshotBehavior::ResumeCursorShiftThenUpdatedSet {
                shifted_once,
                entries,
            } => serve_resume_cursor_shift(shifted_once, entries, from_cursor),
            WalletSnapshotBehavior::FixedError(status) => Err(status.clone()),
            WalletSnapshotBehavior::StalledEmptyCursor => {
                Ok(snapshot_response(1, Vec::new(), vec![9]))
            }
            WalletSnapshotBehavior::MainnetPages {
                visible_tip_height,
                pages,
            } => serve_mainnet_pages(pages, from_cursor, |_| *visible_tip_height),
            WalletSnapshotBehavior::MainnetTipAdvancesAfterFirstPage { advanced, pages } => {
                serve_mainnet_pages(pages, from_cursor, |page| {
                    if page == 1 {
                        advanced.store(true, Ordering::SeqCst);
                    }
                    if advanced.load(Ordering::SeqCst) {
                        3_589_999
                    } else {
                        3_589_998
                    }
                })
            }
            WalletSnapshotBehavior::SinglePageAtTip {
                network,
                visible_tip_height,
                entries,
            } => {
                if !from_cursor.is_empty() {
                    return Err(Status::invalid_argument(format!(
                        "unexpected cursor {from_cursor:?}"
                    )));
                }
                let tip = chain::BlockTip {
                    height: *visible_tip_height,
                    hash: "22".repeat(32),
                };
                Ok(WalletMempoolSnapshotResponse {
                    chain_view: Some(chain::ChainView {
                        coverage: None,
                        chain_epoch: Some(chain::ChainEpoch {
                            chain_epoch_id: u64::from(tip.height),
                            network_name: encode_zinder_native_chain_name(*network).to_owned(),
                            visible_tip: Some(tip.clone()),
                            settled_tip: Some(tip.clone()),
                            artifact_schema_version: 1,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    events_resume_cursor: Vec::new(),
                    snapshot_age_millis: 25,
                    entries: entries.clone(),
                    next_cursor: Vec::new(),
                    source_tip: Some(tip),
                })
            }
        }
    }
}

/// Serves two Mainnet pages, each at the visible tip `tip_for_page` names for
/// its page number.
fn serve_mainnet_pages(
    pages: &[Vec<chain::MempoolEntry>; 2],
    from_cursor: &[u8],
    tip_for_page: impl FnOnce(usize) -> u32,
) -> Result<WalletMempoolSnapshotResponse, Status> {
    let (page, next_cursor) = match from_cursor {
        [] => (0, vec![1]),
        [1] => (1, Vec::new()),
        other => {
            return Err(Status::invalid_argument(format!(
                "unexpected cursor {other:?}"
            )));
        }
    };
    let tip = chain::BlockTip {
        height: tip_for_page(page),
        hash: "22".repeat(32),
    };
    Ok(WalletMempoolSnapshotResponse {
        chain_view: Some(chain::ChainView {
            coverage: None,
            chain_epoch: Some(chain::ChainEpoch {
                chain_epoch_id: u64::from(tip.height),
                network_name: encode_zinder_native_chain_name(Network::ZcashMainnet).to_owned(),
                visible_tip: Some(tip.clone()),
                settled_tip: Some(tip.clone()),
                artifact_schema_version: 1,
                ..Default::default()
            }),
            ..Default::default()
        }),
        events_resume_cursor: Vec::new(),
        snapshot_age_millis: 25,
        entries: pages[page].clone(),
        next_cursor,
        source_tip: Some(tip),
    })
}

fn serve_three_pages(
    pages: &[Vec<chain::MempoolEntry>; 3],
    from_cursor: &[u8],
) -> Result<WalletMempoolSnapshotResponse, Status> {
    match from_cursor {
        [] => Ok(snapshot_response(1, pages[0].clone(), vec![1])),
        [1] => Ok(snapshot_response(1, pages[1].clone(), vec![2])),
        [2] => Ok(snapshot_response(1, pages[2].clone(), Vec::new())),
        other => Err(Status::invalid_argument(format!(
            "unexpected cursor {other:?}"
        ))),
    }
}

fn serve_expire_once(
    expired_once: &AtomicBool,
    pages: &[Vec<chain::MempoolEntry>; 2],
    from_cursor: &[u8],
) -> Result<WalletMempoolSnapshotResponse, Status> {
    match from_cursor {
        [] => Ok(snapshot_response(2, pages[0].clone(), vec![1])),
        [1] => {
            if !expired_once.swap(true, Ordering::SeqCst) {
                return Err(zinder_proto::status_for_reason(
                    ErrorReason::SnapshotPageCursorExpired,
                    "snapshot page cursor expired",
                ));
            }
            Ok(snapshot_response(2, pages[1].clone(), Vec::new()))
        }
        other => Err(Status::invalid_argument(format!(
            "unexpected cursor {other:?}"
        ))),
    }
}

fn serve_epoch_mismatch(
    entries: &[chain::MempoolEntry],
    from_cursor: &[u8],
) -> Result<WalletMempoolSnapshotResponse, Status> {
    match from_cursor {
        [] => Ok(snapshot_response(1, entries.to_vec(), vec![1])),
        [1] => Ok(snapshot_response(2, entries.to_vec(), Vec::new())),
        other => Err(Status::invalid_argument(format!(
            "unexpected cursor {other:?}"
        ))),
    }
}

fn serve_pinned_pages(
    pages: &[Vec<chain::MempoolEntry>; 2],
    from_cursor: &[u8],
) -> Result<WalletMempoolSnapshotResponse, Status> {
    match from_cursor {
        [] => Ok(snapshot_response_with_resume(
            1,
            vec![0xAA],
            pages[0].clone(),
            vec![1],
        )),
        [1] => Ok(snapshot_response_with_resume(
            1,
            vec![0xAA],
            pages[1].clone(),
            Vec::new(),
        )),
        other => Err(Status::invalid_argument(format!(
            "unexpected cursor {other:?}"
        ))),
    }
}

fn serve_resume_cursor_shift(
    shifted_once: &AtomicBool,
    entries: &[chain::MempoolEntry; 3],
    from_cursor: &[u8],
) -> Result<WalletMempoolSnapshotResponse, Status> {
    match from_cursor {
        [] if !shifted_once.load(Ordering::SeqCst) => Ok(snapshot_response_with_resume(
            1,
            vec![0x01],
            vec![entries[0].clone()],
            vec![1],
        )),
        [1] => {
            shifted_once.store(true, Ordering::SeqCst);
            Ok(snapshot_response_with_resume(
                1,
                vec![0x02],
                vec![entries[1].clone(), entries[2].clone()],
                Vec::new(),
            ))
        }
        [] => Ok(snapshot_response_with_resume(
            1,
            vec![0x02],
            vec![entries[1].clone()],
            vec![2],
        )),
        [2] => Ok(snapshot_response_with_resume(
            1,
            vec![0x02],
            vec![entries[2].clone()],
            Vec::new(),
        )),
        other => Err(Status::invalid_argument(format!(
            "unexpected cursor {other:?}"
        ))),
    }
}

/// A hook that applies one replay write to the seeded views and catches the
/// Explorer's secondary up to it, the first time it runs.
fn replay_write_hook(
    primary_path: std::path::PathBuf,
    secondary: MaterializedViewStore,
) -> WalletCallHook {
    let fired = Arc::new(AtomicBool::new(false));
    Arc::new(move || {
        if fired.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let primary = MaterializedViewStore::open(
            &primary_path,
            MaterializedViewStoreOptions {
                network: Network::ZcashRegtest,
                sync_writes: false,
                consumers: MaterializedViewStore::bundled_consumers(),
                rocksdb_resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
                reorg_policy: None,
            },
        )
        .map_err(|error| error.to_string())?;
        primary
            .put_chain_event_cursor(BLOCK_SUMMARY_CONSUMER_NAME, &[2])
            .map_err(|error| error.to_string())?;
        drop(primary);
        secondary.try_catch_up().map_err(|error| error.to_string())
    })
}

/// Writes, once, a view row no mempool read covers, as a backfill batch would.
fn backfill_write_hook(
    primary_path: std::path::PathBuf,
    secondary: MaterializedViewStore,
) -> WalletCallHook {
    let fired = Arc::new(AtomicBool::new(false));
    Arc::new(move || {
        if fired.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let primary = MaterializedViewStore::open(
            &primary_path,
            MaterializedViewStoreOptions {
                network: Network::ZcashRegtest,
                sync_writes: false,
                consumers: MaterializedViewStore::bundled_consumers(),
                rocksdb_resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
                reorg_policy: None,
            },
        )
        .map_err(|error| error.to_string())?;
        primary
            .put_consumer(
                zinder_explorer_views::TRANSACTION_FEES_COLUMN_FAMILY,
                &[0; 8],
                &[],
            )
            .map_err(|error| error.to_string())?;
        drop(primary);
        secondary.try_catch_up().map_err(|error| error.to_string())
    })
}

async fn mempool_snapshot_page(
    client: &mut ExplorerQueryClient<Channel>,
) -> std::result::Result<zinder_proto::v1::explorer::MempoolSnapshotResponse, Status> {
    client
        .mempool_snapshot(MempoolSnapshotRequest {
            max_entries: 120,
            from_cursor: Vec::new(),
        })
        .await
        .map(Response::into_inner)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_write_during_a_mempool_snapshot_serves_the_canonical_page() -> Result<()> {
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let (tempdir, secondary) = open_seeded_materialized_view_store(&chain_fixture)?;
    let hook = backfill_write_hook(tempdir.path().join("mv-primary"), secondary.clone());
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let wallet = ScriptedWalletQuery::three_page_snapshot(
        build_wallet_entries(0, 1, 1_750_000_000_000, &activations)?,
        build_wallet_entries(1, 1, 1_750_000_100_000, &activations)?,
        build_wallet_entries(2, 1, 1_750_000_200_000, &activations)?,
    )
    .during("MempoolSnapshot", hook);
    let wallet_calls = wallet.recorded_max_entries.clone();
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;

    // The snapshot's payload is WalletQuery's; a view write during it drops
    // only the views' optional contribution.
    let snapshot = mempool_snapshot_page(&mut client).await;
    guard.shutdown().await;

    let snapshot = snapshot.map_err(|status| eyre!("the snapshot was refused: {status:?}"))?;
    assert_eq!(
        snapshot.entries.len(),
        3,
        "the first walk's payload: {snapshot:?}"
    );
    assert_eq!(
        wallet_calls.lock().await.len(),
        3,
        "one wallet walk over three pages, never repeated"
    );
    let chain_view = snapshot
        .freshness
        .and_then(|freshness| freshness.chain_view)
        .ok_or_else(|| eyre!("the snapshot reports its chain"))?;
    assert!(chain_view.chain_epoch.is_some());
    assert_eq!(
        (chain_view.materialized_tip, chain_view.materialized_views),
        (None, None),
        "the views' parts are withheld"
    );
    Ok(())
}

/// A view catch-up held past the settle bound, which the test releases.
struct StalledCatchUp {
    current: std::path::PathBuf,
    contents: Arc<std::sync::OnceLock<Vec<u8>>>,
    worker: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
}

impl StalledCatchUp {
    /// Restores the store's `CURRENT`, feeds the blocked catch-up, and waits
    /// for it to return.
    async fn release(self) -> Result<()> {
        let contents = self
            .contents
            .get()
            .cloned()
            .ok_or_else(|| eyre!("the catch-up never stalled"))?;
        let fifo = self.current.with_file_name("CURRENT.stalled");
        std::fs::hard_link(&self.current, &fifo)?;
        let restored = self.current.with_file_name("CURRENT.restored");
        std::fs::write(&restored, &contents)?;
        std::fs::rename(&restored, &self.current)?;
        let fed = tokio::task::spawn_blocking(move || {
            let fed = std::fs::OpenOptions::new()
                .write(true)
                .open(&fifo)
                .and_then(|mut writer| std::io::Write::write_all(&mut writer, &contents));
            drop(std::fs::remove_file(&fifo));
            fed
        });
        fed.await??;
        let worker = self.worker.lock().await.take();
        if let Some(worker) = worker {
            tokio::task::spawn_blocking(move || worker.join())
                .await?
                .map_err(|_| eyre!("the stalled catch-up panicked"))?;
        }
        Ok(())
    }
}

/// Starts, once, a view catch-up that blocks reading the primary's `CURRENT`
/// and holds the catch-up barrier past the settle bound, then lets the
/// wallet call answer.
fn stalled_catch_up_hook(
    primary_path: &std::path::Path,
    secondary: MaterializedViewStore,
) -> (WalletCallHook, StalledCatchUp) {
    let stall = StalledCatchUp {
        current: primary_path.join("CURRENT"),
        contents: Arc::new(std::sync::OnceLock::new()),
        worker: Arc::new(Mutex::new(None)),
    };
    let current = stall.current.clone();
    let contents = Arc::clone(&stall.contents);
    let worker = Arc::clone(&stall.worker);
    let hook: WalletCallHook = Arc::new(move || {
        if contents.get().is_some() {
            return Ok(());
        }
        let saved = std::fs::read(&current).map_err(|error| error.to_string())?;
        let _saved = contents.set(saved);
        std::fs::remove_file(&current).map_err(|error| error.to_string())?;
        let made = std::process::Command::new("mkfifo")
            .arg(&current)
            .status()
            .map_err(|error| error.to_string())?;
        if !made.success() {
            return Err("mkfifo failed".to_owned());
        }
        let secondary = secondary.clone();
        let catch_up = std::thread::spawn(move || drop(secondary.try_catch_up()));
        let mut slot = worker
            .try_lock()
            .map_err(|_| "the stall slot is busy".to_owned())?;
        *slot = Some(catch_up);
        drop(slot);
        std::thread::sleep(
            zinder_explorer_views::MATERIALIZED_VIEW_CATCH_UP_SETTLE_WAIT
                + Duration::from_millis(100),
        );
        Ok(())
    });
    (hook, stall)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_view_read_after_the_mempool_walk_serves_the_wallet_page() -> Result<()> {
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let (tempdir, secondary) = open_seeded_materialized_view_store(&chain_fixture)?;
    let (hook, stall) =
        stalled_catch_up_hook(&tempdir.path().join("mv-primary"), secondary.clone());
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let wallet = ScriptedWalletQuery::three_page_snapshot(
        build_wallet_entries(0, 1, 1_750_000_000_000, &activations)?,
        build_wallet_entries(1, 1, 1_750_000_100_000, &activations)?,
        build_wallet_entries(2, 1, 1_750_000_200_000, &activations)?,
    )
    .during("MempoolSnapshot", hook);
    let wallet_calls = wallet.recorded_max_entries.clone();
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;

    // The walk completes while a catch-up holds the barrier past the bound,
    // so the snapshot's view read cannot settle.
    let snapshot = mempool_snapshot_page(&mut client).await;
    stall.release().await?;
    guard.shutdown().await;

    let snapshot = snapshot.map_err(|status| eyre!("the snapshot was refused: {status:?}"))?;
    assert_eq!(snapshot.entries.len(), 3, "{snapshot:?}");
    assert_eq!(wallet_calls.lock().await.len(), 3, "one wallet walk");
    let chain_view = snapshot
        .freshness
        .and_then(|freshness| freshness.chain_view)
        .ok_or_else(|| eyre!("the snapshot reports its chain"))?;
    assert!(chain_view.chain_epoch.is_some());
    assert_eq!(
        (chain_view.materialized_tip, chain_view.materialized_views),
        (None, None),
        "the views' parts are withheld"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_view_read_during_search_serves_the_candidates() -> Result<()> {
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let (tempdir, secondary) = open_seeded_materialized_view_store(&chain_fixture)?;
    let (hook, stall) =
        stalled_catch_up_hook(&tempdir.path().join("mv-primary"), secondary.clone());
    let wallet = ScriptedWalletQuery::three_page_snapshot(Vec::new(), Vec::new(), Vec::new())
        .during("VisibleTipBlock", hook);
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;

    let search = client
        .search(zinder_proto::v1::explorer::SearchRequest {
            query: "1".to_owned(),
        })
        .await;
    stall.release().await?;
    guard.shutdown().await;

    let search = search
        .map_err(|status| eyre!("the search was refused: {status:?}"))?
        .into_inner();
    assert!(!search.candidates.is_empty(), "{search:?}");
    let materialized_tip = search
        .freshness
        .and_then(|freshness| freshness.chain_view)
        .and_then(|chain_view| chain_view.materialized_tip);
    assert_eq!(materialized_tip, None, "the views' parts are withheld");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn search_finds_nothing_only_for_a_proven_transaction_absence() -> Result<()> {
    let wallet = ScriptedWalletQuery::three_page_snapshot(Vec::new(), Vec::new(), Vec::new());
    let (mut client, guard) = spawn_explorer_over_scripted_wallet(wallet).await?;

    for (query, expected) in [
        (test_block_tip().hash, Some(1)),
        (absent_transaction_id(), Some(0)),
        ("22".repeat(32), None),
    ] {
        let found = client
            .search(zinder_proto::v1::explorer::SearchRequest {
                query: query.clone(),
            })
            .await
            .map(|response| response.into_inner().candidates.len());
        assert_eq!(found.as_ref().ok(), expected.as_ref(), "{query}: {found:?}");
    }

    guard.shutdown().await;
    Ok(())
}

const HELD_AT: UpgradeNotDecodableDetail = UpgradeNotDecodableDetail {
    height: 2,
    consensus_branch_id: 0x42e1_3092,
    transaction_version: Some(7),
};

/// Concurrent responses at one epoch share one read of their stamp's
/// sources, so a burst of reads asks the `ChainIndex` endpoint for its chain
/// view once.
#[tokio::test(flavor = "multi_thread")]
async fn a_burst_of_reads_at_one_epoch_shares_one_stamp_read() -> Result<()> {
    const BURST: usize = 8;
    let wallet = ScriptedWalletQuery::three_page_snapshot(Vec::new(), Vec::new(), Vec::new())
        .delaying_settled_tips(Duration::from_millis(400));
    let settled_tip_calls = Arc::clone(&wallet.settled_tips.calls);
    let (client, guard) = spawn_explorer_over_scripted_wallet(wallet).await?;

    let mut reads = tokio::task::JoinSet::new();
    for _ in 0..BURST {
        let mut client = client.clone();
        reads.spawn(async move {
            client
                .block_summaries_in_range(BlockSummariesInRangeRequest {
                    start_height: 1,
                    end_height: 1,
                    at_epoch_id: None,
                })
                .await
                .map(|response| response.into_inner().summaries.len())
        });
    }
    let mut answered = 0;
    while let Some(read) = reads.join_next().await {
        assert_eq!(read??, 1);
        answered += 1;
    }
    assert_eq!(answered, BURST);
    assert_eq!(settled_tip_calls.load(Ordering::SeqCst), 1);

    guard.shutdown().await;
    Ok(())
}

/// The Explorer serves the held chain view while the wallet plane's writer
/// holds at an upgrade.
///
/// Reads that select data, pinned or not, serve from the held chain view,
/// and answers that report the tip or the mempool return the wallet plane's
/// refusal.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_wallet_plane_refuses_explorer_tip_answers_and_serves_its_chain_view() -> Result<()>
{
    let wallet = ScriptedWalletQuery::three_page_snapshot(Vec::new(), Vec::new(), Vec::new())
        .holding_at(HELD_AT);
    let (mut client, guard) = spawn_explorer_over_scripted_wallet(wallet).await?;

    for at_epoch_id in [None, Some(1)] {
        let summaries = client
            .block_summaries_in_range(BlockSummariesInRangeRequest {
                start_height: 1,
                end_height: 1,
                at_epoch_id,
            })
            .await
            .map_err(|status| eyre!("block summaries at {at_epoch_id:?} refused: {status:?}"))?
            .into_inner();
        assert_eq!(summaries.summaries.len(), 1, "{summaries:?}");
        // The held writer's attestation reaches the Explorer's clients.
        let freshness = summaries
            .freshness
            .and_then(|freshness| freshness.chain_view)
            .and_then(|chain_view| chain_view.freshness)
            .ok_or_else(|| eyre!("the held response carries no attestation"))?;
        assert_eq!(
            decode_chain_freshness(&freshness)?.state,
            ChainFreshnessState::Parked
        );
    }
    for query in ["1".to_owned(), test_block_tip().hash] {
        let search = client
            .search(zinder_proto::v1::explorer::SearchRequest {
                query: query.clone(),
            })
            .await
            .map_err(|status| eyre!("search {query} refused: {status:?}"))?
            .into_inner();
        assert_eq!(search.candidates.len(), 1, "{search:?}");
    }

    assert_held_refusal(
        client
            .search(zinder_proto::v1::explorer::SearchRequest {
                query: "22".repeat(32),
            })
            .await
            .map(drop),
    )?;
    assert_held_refusal(
        client
            .overview_snapshot(OverviewSnapshotRequest {
                recent_blocks_limit: 0,
                recent_transactions_limit: 0,
                mempool_window_seconds: 0,
                fee_summary_block_count: 0,
            })
            .await
            .map(drop),
    )?;
    assert_held_refusal(
        client
            .mempool_summary(MempoolSummaryRequest::default())
            .await
            .map(drop),
    )?;

    assert_follower_records_the_hold(guard.wallet_addr).await?;
    guard.shutdown().await;
    Ok(())
}

/// The `RocksDB` Explorer's follower records the wallet plane's hold, with
/// the refused transaction version, on the Explorer's readiness, which keeps
/// admitting traffic.
async fn assert_follower_records_the_hold(wallet_addr: SocketAddr) -> Result<()> {
    let readiness = Readiness::default();
    let composed = ComposedReadiness::new(readiness.clone(), &[]);
    composed.publish_admission(ReadinessState::ready(None));
    let stopping = CancellationToken::new();
    let follower = ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
        network: Network::ZcashRegtest,
    })
    .with_wallet_query_endpoint(format!("http://{wallet_addr}"))
    .spawn_wallet_upgrade_hold_follower(composed.clone(), stopping.clone())
    .ok_or_else(|| eyre!("the follower needs the WalletQuery endpoint"))?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while composed.writer_upgrade_park().is_none() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stopping.cancel();
    follower.await?;
    let report = readiness.report();
    assert_eq!(report.cause, ReadinessCause::upgrade_not_decodable(HELD_AT));
    assert_eq!(report.upgrade_hold, Some(HELD_AT));
    assert!(report.is_ready);
    let rendered = serde_json::to_value(&report)?;
    assert_eq!(
        rendered["upgrade_hold"]["transaction_version"],
        serde_json::json!(7)
    );
    Ok(())
}

fn assert_held_refusal(answer: std::result::Result<(), Status>) -> Result<()> {
    let Err(refusal) = answer else {
        return Err(eyre!(
            "the Explorer answered a tip read while the writer holds"
        ));
    };
    assert_eq!(refusal.code(), Code::Unavailable, "{refusal:?}");
    assert_eq!(
        zinder_proto::wire::upgrade_not_decodable_refusal(&refusal),
        Some(HELD_AT),
        "{refusal:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_status_that_ages_out_during_capability_discovery_is_not_reported_live() -> Result<()> {
    // The status is 29.9 seconds old when ServerInfo admits the views, and
    // past the 30-second cutoff once WalletQuery's capabilities answer.
    let mut status = live_status_now()?;
    status.observed_at_millis = status.observed_at_millis.saturating_sub(29_900);
    let (tempdir, secondary) = views_with_history_at_epoch(1, Some(&status))?;
    let slow_probe: WalletCallHook = Arc::new(|| {
        std::thread::sleep(Duration::from_millis(500));
        Ok(())
    });
    let wallet = ScriptedWalletQuery::three_page_snapshot(Vec::new(), Vec::new(), Vec::new())
        .during("ServerInfo", slow_probe);
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;

    let info = client
        .server_info(zinder_proto::v1::explorer::ServerInfoRequest {})
        .await?
        .into_inner();
    guard.shutdown().await;

    let health = info
        .info
        .and_then(|server_info| server_info.materialized_view_status)
        .map(|status| status.health);
    let envelope_health = info
        .freshness
        .and_then(|freshness| freshness.chain_view)
        .and_then(|chain_view| chain_view.materialized_views)
        .map(|status| status.health);
    assert_eq!(
        health,
        Some(chain::MaterializedViewHealth::Unspecified as i32),
        "a status older than 30 seconds at the return is not live"
    );
    assert_eq!(envelope_health, health);
    Ok(())
}

/// Records a replay stop once, as a materializer that stops would.
fn replay_stop_hook(
    primary_path: std::path::PathBuf,
    secondary: MaterializedViewStore,
) -> WalletCallHook {
    let fired = Arc::new(AtomicBool::new(false));
    Arc::new(move || {
        if fired.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let primary = MaterializedViewStore::open(
            &primary_path,
            MaterializedViewStoreOptions {
                network: Network::ZcashRegtest,
                sync_writes: false,
                consumers: MaterializedViewStore::bundled_consumers(),
                rocksdb_resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
                reorg_policy: None,
            },
        )
        .map_err(|error| error.to_string())?;
        primary
            .record_replay_stop(
                zinder_explorer_views::MaterializedViewReplayStop::TransitionReplaced,
            )
            .map_err(|error| error.to_string())?;
        drop(primary);
        secondary.try_catch_up().map_err(|error| error.to_string())
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_stop_during_wallet_capability_discovery_withholds_the_views() -> Result<()> {
    let (tempdir, secondary) = views_with_history_at_epoch(1, Some(&live_status_now()?))?;
    let hook = replay_stop_hook(tempdir.path().join("mv-primary"), secondary.clone());
    let wallet = ScriptedWalletQuery::three_page_snapshot(Vec::new(), Vec::new(), Vec::new())
        .during("ServerInfo", hook);
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;

    // ServerInfo admits the live views, then the views stop while it awaits
    // WalletQuery's capabilities.
    let info = client
        .server_info(zinder_proto::v1::explorer::ServerInfoRequest {})
        .await?
        .into_inner();
    guard.shutdown().await;

    let server_info = info
        .info
        .ok_or_else(|| eyre!("ServerInfo carries its info"))?;
    assert_eq!(server_info.materialized_view_status, None);
    let capabilities = server_info
        .common
        .map_or_else(Vec::new, |common| common.capabilities);
    assert!(
        !capabilities
            .iter()
            .any(|capability| capability == zinder_proto::capabilities::EXPLORER_BLOCK_SUMMARY_V1),
        "{capabilities:?}"
    );
    assert!(!advertises_history(&capabilities), "{capabilities:?}");
    let envelope_status = info
        .freshness
        .and_then(|freshness| freshness.chain_view)
        .and_then(|chain_view| chain_view.materialized_views);
    assert_eq!(envelope_status, None);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_store_attached_during_a_mempool_snapshot_serves_the_canonical_page() -> Result<()> {
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let (tempdir, secondary) = open_seeded_materialized_view_store(&chain_fixture)?;
    let attach_to = Arc::new(std::sync::OnceLock::<ExplorerQueryGrpcAdapter>::new());
    let attaches: WalletCallHook = {
        let attach_to = Arc::clone(&attach_to);
        Arc::new(move || {
            let adapter = attach_to
                .get()
                .ok_or_else(|| "the adapter is not serving yet".to_owned())?;
            // Later calls of the same request find the store attached.
            let _attached = adapter.attach_materialized_view_store(secondary.clone());
            Ok(())
        })
    };
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let wallet = ScriptedWalletQuery::three_page_snapshot(
        build_wallet_entries(0, 1, 1_750_000_000_000, &activations)?,
        build_wallet_entries(1, 1, 1_750_000_100_000, &activations)?,
        build_wallet_entries(2, 1, 1_750_000_200_000, &activations)?,
    )
    .during("MempoolSnapshot", attaches);
    let (mut client, guard) = spawn_explorer(wallet, tempdir, |adapter| {
        let _ = attach_to.set(adapter.clone());
        adapter
    })
    .await?;

    let snapshot = mempool_snapshot_page(&mut client).await;
    guard.shutdown().await;

    let snapshot = snapshot.map_err(|status| eyre!("the snapshot was refused: {status:?}"))?;
    assert!(!snapshot.entries.is_empty(), "{snapshot:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replay_write_during_the_overview_wallet_await_refuses_the_overview() -> Result<()> {
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let (tempdir, secondary) = open_seeded_materialized_view_store(&chain_fixture)?;
    let hook = replay_write_hook(tempdir.path().join("mv-primary"), secondary.clone());
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let wallet = ScriptedWalletQuery::three_page_snapshot(
        build_wallet_entries(0, 1, 1_750_000_000_000, &activations)?,
        build_wallet_entries(1, 1, 1_750_000_100_000, &activations)?,
        build_wallet_entries(2, 1, 1_750_000_200_000, &activations)?,
    )
    .during("MempoolSnapshot", hook);
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;

    // The overview read its rows before the mempool call; a view catch-up
    // during that call would otherwise let its freshness describe a later
    // view state than its rows.
    let overview = client
        .overview_snapshot(OverviewSnapshotRequest::default())
        .await;
    guard.shutdown().await;

    assert_eq!(
        overview.as_ref().err().map(tonic::Status::code),
        Some(tonic::Code::Unavailable),
        "{overview:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn overview_serves_value_pools_the_node_reported_at_its_tip() -> Result<()> {
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let (tempdir, secondary) = open_seeded_materialized_view_store(&chain_fixture)?;
    let wallet = overview_wallet()?;
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;

    let overview = client
        .overview_snapshot(OverviewSnapshotRequest::default())
        .await;
    guard.shutdown().await;
    let overview = overview?.into_inner();

    assert_eq!(overview.value_pools, test_value_pools());
    assert_eq!(
        value_pools_unavailable_reasons(&overview),
        Vec::<(i32, &str)>::new()
    );
    Ok(())
}

/// The writer's node is a block ahead of this wallet reader, so its pools
/// describe a tip the overview does not.
#[tokio::test(flavor = "multi_thread")]
async fn overview_withholds_value_pools_the_node_reported_at_a_later_tip() -> Result<()> {
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let (tempdir, secondary) = open_seeded_materialized_view_store(&chain_fixture)?;
    let wallet = overview_wallet()?.reporting_value_pools_at(chain::BlockTip {
        height: 2,
        hash: "22".repeat(32),
    });
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;

    let overview = client
        .overview_snapshot(OverviewSnapshotRequest::default())
        .await;
    guard.shutdown().await;
    let overview = overview?.into_inner();

    assert_eq!(overview.value_pools, Vec::<chain::ChainValuePool>::new());
    assert_eq!(
        value_pools_unavailable_reasons(&overview),
        vec![(
            UnavailableReason::UnavailableStale as i32,
            VALUE_POOLS_AT_ANOTHER_TIP
        )]
    );
    Ok(())
}

/// A wallet query with a one-entry mempool page at each of three pages.
fn overview_wallet() -> Result<ScriptedWalletQuery> {
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    Ok(ScriptedWalletQuery::three_page_snapshot(
        build_wallet_entries(0, 1, 1_750_000_000_000, &activations)?,
        build_wallet_entries(1, 1, 1_750_000_100_000, &activations)?,
        build_wallet_entries(2, 1, 1_750_000_200_000, &activations)?,
    ))
}

fn value_pools_unavailable_reasons(overview: &OverviewSnapshotResponse) -> Vec<(i32, &str)> {
    overview
        .freshness
        .iter()
        .flat_map(|freshness| &freshness.unavailable)
        .filter(|field| field.field_path == OVERVIEW_VALUE_POOLS_FIELD_PATH)
        .map(|field| (field.reason, field.human_reason.as_str()))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replay_write_during_the_recent_transactions_tip_call_refuses_the_page() -> Result<()> {
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let (tempdir, secondary) = open_seeded_materialized_view_store(&chain_fixture)?;
    let hook = replay_write_hook(tempdir.path().join("mv-primary"), secondary.clone());
    let wallet = ScriptedWalletQuery::three_page_snapshot(Vec::new(), Vec::new(), Vec::new())
        .during("VisibleTipBlock", hook);
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;

    let recent = client
        .recent_transactions(RecentTransactionsRequest {
            max_entries: 10,
            from_cursor: Vec::new(),
        })
        .await;
    let retried = client
        .recent_transactions(RecentTransactionsRequest {
            max_entries: 10,
            from_cursor: Vec::new(),
        })
        .await;
    guard.shutdown().await;

    assert_eq!(
        recent.err().map(|status| status.code()),
        Some(tonic::Code::Unavailable),
        "a page whose view reads spanned a replay write is refused"
    );
    assert!(
        retried.is_ok(),
        "the retry reads one view state: {retried:?}"
    );
    Ok(())
}

/// Seeds view rows for `height` on a branch whose block there is `hash`.
fn seed_view_block(
    primary: &MaterializedViewStore,
    height: u32,
    hash: &str,
    transaction_id: &str,
) -> Result<()> {
    primary.put_consumer(
        BLOCK_SUMMARY_COLUMN_FAMILY,
        &BlockSummaryConsumer::key_for_height(BlockHeight::new(height)),
        &BlockSummaryRecord {
            summary: Some(BlockSummary {
                block_height: height,
                block_hash: hash.to_owned(),
                // The block summary consumer always records the parent hash.
                previous_block_hash: "00".repeat(32),
                transaction_count: 1,
                confirmations: 1,
                is_canonical: true,
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec(),
    )?;
    primary.put_consumer(
        zinder_explorer_views::RECENT_TRANSACTIONS_COLUMN_FAMILY,
        &zinder_explorer_views::RecentTransactionsConsumer::key_for_row(
            BlockHeight::new(height),
            0,
        ),
        &zinder_proto::v1::explorer::RecentTransactionEntry {
            transaction_id: transaction_id.to_owned(),
            block_height: height,
            block_hash: hash.to_owned(),
            is_coinbase: true,
            ..Default::default()
        }
        .encode_to_vec(),
    )?;
    primary.put_consumer(
        zinder_explorer_views::TRANSACTION_HISTORY_COLUMN_FAMILY,
        &zinder_explorer_views::TransactionHistoryConsumer::key_for_row(
            BlockHeight::new(height),
            0,
        ),
        &zinder_proto::v1::explorer::TransactionHistoryEntry {
            transaction_id: transaction_id.to_owned(),
            block_height: height,
            block_hash: hash.to_owned(),
            is_coinbase: true,
            ..Default::default()
        }
        .encode_to_vec(),
    )?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn views_ahead_of_the_reported_tip_serve_only_rows_at_or_below_it() -> Result<()> {
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let (tempdir, secondary) = open_seeded_materialized_view_store(&chain_fixture)?;
    {
        // WalletQuery reports P at height 1. The views hold P and a block A
        // above it on a branch the canonical chain may already have replaced.
        let primary = MaterializedViewStore::open(
            tempdir.path().join("mv-primary"),
            MaterializedViewStoreOptions {
                network: Network::ZcashRegtest,
                sync_writes: false,
                consumers: MaterializedViewStore::bundled_consumers(),
                rocksdb_resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
                reorg_policy: None,
            },
        )?;
        seed_view_block(&primary, 1, &test_block_tip().hash, &"c1".repeat(32))?;
        seed_view_block(&primary, 2, &"a2".repeat(32), &"a2".repeat(32))?;
    }
    secondary.try_catch_up()?;
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let wallet = ScriptedWalletQuery::three_page_snapshot(
        build_wallet_entries(0, 1, 1_750_000_000_000, &activations)?,
        build_wallet_entries(1, 1, 1_750_000_100_000, &activations)?,
        build_wallet_entries(2, 1, 1_750_000_200_000, &activations)?,
    );
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;

    let recent = client
        .recent_transactions(RecentTransactionsRequest {
            max_entries: 10,
            from_cursor: Vec::new(),
        })
        .await?
        .into_inner();
    let mut recent_heights = Vec::new();
    let mut recent_stream = recent;
    while let Some(chunk) = recent_stream.message().await? {
        recent_heights.extend(chunk.entries.iter().map(|entry| entry.block_height));
    }
    let overview = client
        .overview_snapshot(OverviewSnapshotRequest::default())
        .await?
        .into_inner();
    let fees = client
        .fee_summary(zinder_proto::v1::explorer::FeeSummaryRequest {
            start_height: 1,
            end_height: 2,
        })
        .await?
        .into_inner();
    guard.shutdown().await;

    assert_eq!(recent_heights, vec![1], "A's row is above the reported tip");
    assert_eq!(
        overview
            .recent_transactions
            .iter()
            .map(|entry| entry.block_height)
            .collect::<Vec<_>>(),
        vec![1]
    );
    assert_eq!(
        fees.block_count, 1,
        "the fee summary stops at the reported tip"
    );
    assert_eq!(
        fees.freshness
            .and_then(|freshness| freshness.chain_view)
            .and_then(|chain_view| chain_view.materialized_tip)
            .and_then(|indexed| indexed.tip)
            .map(|tip| tip.height),
        Some(1),
        "the rows describe the views through the reported tip"
    );
    Ok(())
}

/// Returns the advertised capabilities and the status code of a
/// `TransactionHistory` call, `None` when it is served, over views whose
/// history records `epoch_id`.
async fn history_at_epoch(epoch_id: u64) -> Result<(Vec<String>, Option<Code>)> {
    let (tempdir, secondary) = views_with_history_at_epoch(epoch_id, None)?;
    let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
    let wallet = ScriptedWalletQuery::three_page_snapshot(
        build_wallet_entries(0, 1, 1_750_000_000_000, &activations)?,
        build_wallet_entries(1, 1, 1_750_000_100_000, &activations)?,
        build_wallet_entries(2, 1, 1_750_000_200_000, &activations)?,
    );
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;
    let capabilities = server_info_capabilities(&mut client).await?;
    let history = client
        .transaction_history(zinder_proto::v1::explorer::TransactionHistoryRequest::default())
        .await;
    guard.shutdown().await;
    Ok((capabilities, history.err().map(|status| status.code())))
}

async fn server_info_capabilities(
    client: &mut ExplorerQueryClient<Channel>,
) -> Result<Vec<String>> {
    client
        .server_info(zinder_proto::v1::explorer::ServerInfoRequest {})
        .await?
        .into_inner()
        .info
        .and_then(|server_info| server_info.common)
        .map(|common| common.capabilities)
        .ok_or_else(|| eyre!("server info missing common"))
}

/// Seeds views at block 1 whose transaction history records `epoch_id`, and
/// `status` as their persisted status.
fn views_with_history_at_epoch(
    epoch_id: u64,
    status: Option<&chain::MaterializedViewStatus>,
) -> Result<(tempfile::TempDir, MaterializedViewStore)> {
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let (tempdir, secondary) = open_seeded_materialized_view_store(&chain_fixture)?;
    {
        let primary = MaterializedViewStore::open(
            tempdir.path().join("mv-primary"),
            MaterializedViewStoreOptions {
                network: Network::ZcashRegtest,
                sync_writes: false,
                consumers: MaterializedViewStore::bundled_consumers(),
                rocksdb_resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
                reorg_policy: None,
            },
        )?;
        let tip_hash = zinder_core::wire::decode_rpc_block_hash_hex(&test_block_tip().hash)?;
        primary.put_consumer_state(
            zinder_explorer_views::TRANSACTION_HISTORY_CONSUMER_NAME,
            zinder_explorer_views::MaterializedViewState {
                chain_epoch_id: zinder_core::ChainEpochId::new(epoch_id),
                tip_height: BlockHeight::new(1),
                tip_hash,
                revision: 1,
                coverage: Some(zinder_explorer_views::MaterializedViewCoverage {
                    complete_from_height: BlockHeight::new(1),
                    complete_through_height: BlockHeight::new(1),
                    complete_through_hash: tip_hash,
                }),
            },
        )?;
        if let Some(status) = status {
            primary.put_materialized_view_status(&status.encode_to_vec())?;
        }
    }
    secondary.try_catch_up()?;
    Ok((tempdir, secondary))
}

fn advertises_history(capabilities: &[String]) -> bool {
    capabilities
        .iter()
        .any(|capability| capability == zinder_proto::capabilities::EXPLORER_TRANSACTION_HISTORY_V1)
}

fn live_status_now() -> Result<chain::MaterializedViewStatus> {
    let observed_at_millis = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?;
    Ok(chain::MaterializedViewStatus {
        health: chain::MaterializedViewHealth::Live as i32,
        indexed_height: 1,
        lag_blocks: 0,
        observed_at_millis,
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn views_behind_a_newer_reported_tip_are_not_reported_live() -> Result<()> {
    // The views end on block 1 with a fresh LIVE status, while WalletQuery
    // has advanced to block 2 on the same chain.
    let (tempdir, secondary) = views_with_history_at_epoch(1, Some(&live_status_now()?))?;
    let wallet = ScriptedWalletQuery::three_page_snapshot(Vec::new(), Vec::new(), Vec::new())
        .reporting_tip(chain::BlockTip {
            height: 2,
            hash: "22".repeat(32),
        });
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;
    let info = client
        .server_info(zinder_proto::v1::explorer::ServerInfoRequest {})
        .await?
        .into_inner();
    guard.shutdown().await;

    let health = info
        .info
        .as_ref()
        .and_then(|server_info| server_info.materialized_view_status.as_ref())
        .map(|status| status.health);
    let envelope_health = info
        .freshness
        .as_ref()
        .and_then(|freshness| freshness.chain_view.as_ref())
        .and_then(|chain_view| chain_view.materialized_views.as_ref())
        .map(|status| status.health);
    let capabilities = info
        .info
        .and_then(|server_info| server_info.common)
        .map_or_else(Vec::new, |common| common.capabilities);
    assert_eq!(
        health,
        Some(chain::MaterializedViewHealth::CatchingUp as i32),
        "views below the reported tip are catching up, whatever their status says"
    );
    assert_eq!(envelope_health, health);
    assert!(
        !advertises_history(&capabilities),
        "history behind the reported tip cannot claim complete coverage: {capabilities:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_history_pin_bounds_server_info_and_the_history() -> Result<()> {
    let (tempdir, secondary) = views_with_history_at_epoch(1, None)?;
    let wallet = ScriptedWalletQuery::three_page_snapshot(Vec::new(), Vec::new(), Vec::new())
        .stalling_epoch_pins();
    let (mut client, guard) = spawn_explorer_over_views(wallet, tempdir, secondary).await?;

    let started = tokio::time::Instant::now();
    let capabilities = server_info_capabilities(&mut client).await?;
    let server_info_elapsed = started.elapsed();
    let started = tokio::time::Instant::now();
    let history = client
        .transaction_history(zinder_proto::v1::explorer::TransactionHistoryRequest::default())
        .await;
    let history_elapsed = started.elapsed();
    guard.shutdown().await;

    assert!(
        server_info_elapsed < Duration::from_secs(4),
        "ServerInfo waited {server_info_elapsed:?} on the stalled pin"
    );
    assert!(!advertises_history(&capabilities), "{capabilities:?}");
    assert!(
        capabilities
            .iter()
            .any(|capability| capability == zinder_proto::capabilities::EXPLORER_BLOCK_SUMMARY_V1),
        "the stalled pin withholds only the history: {capabilities:?}"
    );
    assert_eq!(
        history.as_ref().err().map(Status::code),
        Some(Code::Unavailable),
        "{history:?}"
    );
    assert!(
        history_elapsed < Duration::from_secs(7),
        "TransactionHistory waited {history_elapsed:?} on the stalled pin"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn history_recorded_at_an_expired_epoch_is_refused() -> Result<()> {
    let (current, served) = history_at_epoch(1).await?;
    let (expired, refused) = history_at_epoch(7).await?;

    // The fixture has no canonical store to certify complete coverage, so
    // neither Explorer advertises the history; the method still serves the
    // epoch that resolves.
    assert!(!advertises_history(&current), "{current:?}");
    assert!(!advertises_history(&expired), "{expired:?}");
    assert_eq!(served, None);
    assert_eq!(
        refused,
        Some(Code::FailedPrecondition),
        "the history method fails while its epoch no longer resolves"
    );
    Ok(())
}

struct RunningServers {
    _tempdir: tempfile::TempDir,
    wallet_addr: SocketAddr,
    explorer_handle: tokio::task::JoinHandle<std::result::Result<(), tonic::transport::Error>>,
    wallet_handle: tokio::task::JoinHandle<std::result::Result<(), tonic::transport::Error>>,
}

impl RunningServers {
    async fn shutdown(self) {
        self.explorer_handle.abort();
        self.wallet_handle.abort();
        let _ = self.explorer_handle.await;
        let _ = self.wallet_handle.await;
    }
}

async fn spawn_explorer_over_scripted_wallet(
    wallet_service: ScriptedWalletQuery,
) -> Result<(ExplorerQueryClient<Channel>, RunningServers)> {
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(1);
    let (tempdir, secondary_store) = open_seeded_materialized_view_store(&chain_fixture)?;
    spawn_explorer_over_views(wallet_service, tempdir, secondary_store).await
}

async fn spawn_explorer_over_views(
    wallet_service: ScriptedWalletQuery,
    tempdir: tempfile::TempDir,
    secondary_store: MaterializedViewStore,
) -> Result<(ExplorerQueryClient<Channel>, RunningServers)> {
    spawn_explorer(wallet_service, tempdir, |adapter| {
        adapter.with_materialized_view_store(secondary_store)
    })
    .await
}

/// Serves `wallet_service` and a Regtest Explorer over it, configured by
/// `configure`.
async fn spawn_explorer(
    wallet_service: ScriptedWalletQuery,
    tempdir: tempfile::TempDir,
    configure: impl FnOnce(ExplorerQueryGrpcAdapter) -> ExplorerQueryGrpcAdapter,
) -> Result<(ExplorerQueryClient<Channel>, RunningServers)> {
    spawn_explorer_on(Network::ZcashRegtest, wallet_service, tempdir, configure).await
}

/// Serves `wallet_service` and an Explorer for `network` over it, configured
/// by `configure`.
async fn spawn_explorer_on(
    network: Network,
    wallet_service: ScriptedWalletQuery,
    tempdir: tempfile::TempDir,
    configure: impl FnOnce(ExplorerQueryGrpcAdapter) -> ExplorerQueryGrpcAdapter,
) -> Result<(ExplorerQueryClient<Channel>, RunningServers)> {
    let wallet_listener = TcpListener::bind("127.0.0.1:0").await?;
    let wallet_addr = wallet_listener.local_addr()?;
    let wallet_handle = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(ChainIndexServer::new(wallet_service))
            .serve_with_incoming(TcpListenerStream::new(wallet_listener))
            .await
    });

    let explorer_listener = TcpListener::bind("127.0.0.1:0").await?;
    let explorer_addr = explorer_listener.local_addr()?;
    let adapter = configure(ExplorerQueryGrpcAdapter::new(ExplorerServerInfoSettings {
        network,
    }))
    .with_wallet_query_endpoint(format!("http://{wallet_addr}"))
    .with_prevout_resolution_online(true);
    let explorer_handle = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(adapter.into_server())
            .serve_with_incoming(TcpListenerStream::new(explorer_listener))
            .await
    });

    let channel = connect_loopback(explorer_addr).await?;
    Ok((
        ExplorerQueryClient::new(channel),
        RunningServers {
            _tempdir: tempdir,
            wallet_addr,
            explorer_handle,
            wallet_handle,
        },
    ))
}

fn open_seeded_materialized_view_store(
    chain_fixture: &ChainFixture,
) -> Result<(tempfile::TempDir, MaterializedViewStore)> {
    let tempdir = tempfile::tempdir()?;
    let primary_path = tempdir.path().join("mv-primary");
    let secondary_path = tempdir.path().join("mv-secondary");
    let primary = MaterializedViewStore::open(
        &primary_path,
        MaterializedViewStoreOptions {
            network: Network::ZcashRegtest,
            sync_writes: false,
            consumers: MaterializedViewStore::bundled_consumers(),
            rocksdb_resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
            reorg_policy: None,
        },
    )?;
    let fixture_block = chain_fixture
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre!("fixture block 1 missing"))?;
    let record = BlockSummaryRecord {
        summary: Some(BlockSummary {
            block_height: 1,
            // The fake WalletQuery reports this block as its canonical tip.
            block_hash: test_block_tip().hash,
            block_time_unix_seconds: i64::from(fixture_block.block_time_seconds),
            transaction_count: 1,
            previous_block_hash: encode_rpc_block_hash_hex(fixture_block.parent_hash),
            total_size_bytes: u64::try_from(fixture_block.raw_block_bytes.len())?,
            confirmations: 1,
            is_canonical: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    primary.put_consumer(
        BLOCK_SUMMARY_COLUMN_FAMILY,
        &BlockSummaryConsumer::key_for_height(BlockHeight::new(1)),
        &record.encode_to_vec(),
    )?;
    primary.put_chain_event_cursor(BLOCK_SUMMARY_CONSUMER_NAME, &[1])?;

    let secondary = MaterializedViewStore::open_secondary(
        &primary_path,
        &secondary_path,
        MaterializedViewStoreOptions {
            network: Network::ZcashRegtest,
            sync_writes: false,
            consumers: MaterializedViewStore::bundled_consumers(),
            rocksdb_resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
            reorg_policy: None,
        },
    )?;
    secondary.try_catch_up()?;
    Ok((tempdir, secondary))
}

async fn connect_loopback(addr: SocketAddr) -> Result<Channel> {
    let endpoint = format!("http://{addr}");
    for _ in 0..20 {
        if let Ok(channel) = Channel::from_shared(endpoint.clone())?.connect().await {
            return Ok(channel);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Err(eyre!("server at {addr} did not accept connections"))
}

fn snapshot_response(
    epoch_id: u64,
    entries: Vec<chain::MempoolEntry>,
    next_cursor: Vec<u8>,
) -> WalletMempoolSnapshotResponse {
    snapshot_response_with_resume(epoch_id, Vec::new(), entries, next_cursor)
}

fn snapshot_response_with_resume(
    epoch_id: u64,
    events_resume_cursor: Vec<u8>,
    entries: Vec<chain::MempoolEntry>,
    next_cursor: Vec<u8>,
) -> WalletMempoolSnapshotResponse {
    WalletMempoolSnapshotResponse {
        chain_view: Some(test_chain_view(epoch_id)),
        events_resume_cursor,
        snapshot_age_millis: 25,
        entries,
        next_cursor,
        source_tip: Some(test_block_tip()),
    }
}

fn test_chain_view(epoch_id: u64) -> chain::ChainView {
    chain::ChainView {
        coverage: None,
        chain_epoch: Some(chain::ChainEpoch {
            chain_epoch_id: epoch_id,
            network_name: "zcash-regtest".to_owned(),
            visible_tip: Some(test_block_tip()),
            settled_tip: Some(test_block_tip()),
            artifact_schema_version: 1,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// The chain view a wallet plane serves while its writer holds below an
/// undecodable upgrade, attesting that the writer is parked.
fn held_chain_view() -> chain::ChainView {
    chain::ChainView {
        freshness: Some(chain_freshness_message(&ChainFreshness::observed(
            ChainFreshnessState::Parked,
            SystemTime::now(),
            Duration::ZERO,
            None,
            UpstreamHeights::default(),
        ))),
        ..test_chain_view(1)
    }
}

fn test_value_pools() -> Vec<chain::ChainValuePool> {
    vec![chain::ChainValuePool {
        id: "orchard".to_owned(),
        monitored: true,
        chain_value_zat: Some(1_250_000),
    }]
}

fn test_block_tip() -> chain::BlockTip {
    chain::BlockTip {
        height: 1,
        hash: "11".repeat(32),
    }
}

fn encoded_page_bytes(epoch_id: u64, entries: &[chain::MempoolEntry], next_cursor: &[u8]) -> usize {
    snapshot_response(epoch_id, entries.to_vec(), next_cursor.to_vec()).encoded_len()
}

fn globally_sorted_txids(pages: &[&[chain::MempoolEntry]]) -> Vec<String> {
    let mut rows: Vec<((u64, u32), String)> = pages
        .iter()
        .flat_map(|page| page.iter())
        .map(|entry| {
            (
                (
                    entry.first_seen_unix_millis,
                    txid_tail(&entry.transaction_id),
                ),
                entry.transaction_id.clone(),
            )
        })
        .collect();
    rows.sort_by_key(|row| std::cmp::Reverse(row.0));
    rows.into_iter().map(|(_, txid)| txid).collect()
}

fn txid_tail(rpc_hex: &str) -> u32 {
    let Ok(decoded) = zinder_core::wire::decode_rpc_transaction_id_hex(rpc_hex) else {
        return 0;
    };
    let bytes = decoded.as_bytes();
    let mut tail = [0_u8; 4];
    tail.copy_from_slice(&bytes[bytes.len() - 4..]);
    u32::from_be_bytes(tail)
}

fn build_wallet_entries(
    start_sequence: u32,
    count: u32,
    base_first_seen_millis: u64,
    activations: &NetworkUpgradeActivations,
) -> Result<Vec<chain::MempoolEntry>> {
    let mut entries = Vec::with_capacity(usize::try_from(count)?);
    for offset in 0..count {
        let sequence = start_sequence + offset;
        let raw_transaction_bytes = synthetic_raw_transaction(sequence, NINE_KIB_SCRIPT_BYTES)?;
        let facts = decode_transaction(&raw_transaction_bytes)?.public_facts(None, activations)?;
        let _parsed = Transaction::zcash_deserialize(raw_transaction_bytes.as_slice())?;
        entries.push(chain::MempoolEntry {
            transaction_id: encode_rpc_transaction_id_hex(facts.transaction_id),
            auth_digest: String::new(),
            raw_transaction_bytes,
            compact_transaction_data: Some(chain::CompactTransactionData::default()),
            first_seen_unix_millis: base_first_seen_millis + u64::from(offset),
            first_seen_chain_epoch: None,
            transparent_outputs: Vec::new(),
            transparent_spends: Vec::new(),
        });
    }
    Ok(entries)
}

/// Builds entries whose transaction spends one input with an empty script
/// into one output, which ZIP 317 bills at its two-action grace floor.
fn build_grace_floor_wallet_entries(
    start_sequence: u32,
    count: u32,
    base_first_seen_millis: u64,
    activations: &NetworkUpgradeActivations,
) -> Result<Vec<chain::MempoolEntry>> {
    (0..count)
        .map(|offset| {
            let sequence = start_sequence + offset;
            let mut raw_transaction_bytes = vec![1, 0, 0, 0, 1];
            let mut prev_hash = [0xD4_u8; 32];
            prev_hash[..4].copy_from_slice(&sequence.to_le_bytes());
            raw_transaction_bytes.extend_from_slice(&prev_hash);
            raw_transaction_bytes.extend_from_slice(&sequence.to_le_bytes());
            raw_transaction_bytes.push(0);
            raw_transaction_bytes.extend_from_slice(&u32::MAX.to_le_bytes());
            raw_transaction_bytes.push(1);
            raw_transaction_bytes.extend_from_slice(&5_000_u64.to_le_bytes());
            raw_transaction_bytes.extend_from_slice(&[1, 0x51]);
            raw_transaction_bytes.extend_from_slice(&0_u32.to_le_bytes());
            let facts =
                decode_transaction(&raw_transaction_bytes)?.public_facts(None, activations)?;
            Ok(chain::MempoolEntry {
                transaction_id: encode_rpc_transaction_id_hex(facts.transaction_id),
                auth_digest: String::new(),
                raw_transaction_bytes,
                compact_transaction_data: Some(chain::CompactTransactionData::default()),
                first_seen_unix_millis: base_first_seen_millis + u64::from(offset),
                first_seen_chain_epoch: None,
                transparent_outputs: Vec::new(),
                transparent_spends: Vec::new(),
            })
        })
        .collect()
}

fn synthetic_raw_transaction(sequence: u32, unlock_len: usize) -> Result<Vec<u8>> {
    let mut raw_bytes = Vec::with_capacity(64 + unlock_len);
    raw_bytes.extend_from_slice(&1_u32.to_le_bytes());
    raw_bytes.push(1);
    let mut prev_hash = [0xC3_u8; 32];
    prev_hash[..4].copy_from_slice(&sequence.to_le_bytes());
    raw_bytes.extend_from_slice(&prev_hash);
    raw_bytes.extend_from_slice(&sequence.to_le_bytes());
    let wide = u16::try_from(unlock_len)?;
    raw_bytes.push(0xfd);
    raw_bytes.extend_from_slice(&wide.to_le_bytes());
    raw_bytes.extend(std::iter::repeat_n(0x51_u8, unlock_len));
    raw_bytes.extend_from_slice(&u32::MAX.to_le_bytes());
    raw_bytes.push(1);
    raw_bytes.extend_from_slice(&(5_000_u64 + u64::from(sequence)).to_le_bytes());
    raw_bytes.extend_from_slice(&[1, 0x51]);
    raw_bytes.extend_from_slice(&0_u32.to_le_bytes());
    Ok(raw_bytes)
}
