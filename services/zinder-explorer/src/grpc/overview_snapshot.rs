//! `ExplorerQuery.OverviewSnapshot` handler.
//!
//! Composes one coherent point-in-time bundle that overview consumers
//! used to assemble from six independent RPCs (`MempoolSummary` +
//! `FeeSummary` + `ValuePoolSummary` + `BlockSummariesInRange` +
//! `RecentTransactions` + `MempoolEventCounts`). Consumer-side fan-out
//! lets per-card freshness diverge: the tile claims height N while the
//! list shows height N+50 because the calls land on different RPC
//! windows. This handler instead anchors every sub-field to the same
//! `WalletQuery.VisibleTipBlock` tip and reads every materialized-view
//! column-family in one pass, so the response carries one
//! `ExplorerFreshness`. The bundle's snapshot identity is
//! `freshness.chain_view.chain_epoch`; consumers compare its
//! `chain_epoch_id` and `visible_tip` across responses.

use std::time::{SystemTime, UNIX_EPOCH};

use prost::Message as _;
use tonic::{Code, Request, Response, Status};
use tonic_types::StatusExt as _;
use zinder_core::{
    BlockHeight, BlockId,
    explorer_reasons::{
        MEMPOOL_EVENT_COUNTS_NOT_INDEXED, VALUE_POOLS_AT_ANOTHER_TIP,
        WALLET_QUERY_CAPABILITY_NOT_SUPPORTED,
    },
    wire::{decode_rpc_block_hash_hex, encode_height_key_ascending, encode_rpc_block_hash_hex},
};
use zinder_materialized_views::MaterializedViewRead;
use zinder_materialized_views::{
    BLOCK_SUMMARY_COLUMN_FAMILY, MaterializedViewStore, TRANSACTION_HISTORY_COLUMN_FAMILY,
};
use zinder_proto::ZINDER_ERROR_DOMAIN;
use zinder_proto::capabilities::{
    EXPLORER_OVERVIEW_SNAPSHOT_V1, WALLET_READ_CHAIN_VALUE_POOLS_AT_TIP_V1,
    WALLET_SNAPSHOT_MEMPOOL_V4,
};
use zinder_proto::v1::explorer::{
    BlockSummary, BlockSummaryRecord, OverviewFeeSummary, OverviewMempool, OverviewSnapshotRequest,
    OverviewSnapshotResponse, TransactionHistoryEntry, UnavailableField, UnavailableReason,
};
use zinder_proto::v1::ops::ErrorReason;
use zinder_proto::v1::wallet::{
    self, BlockSelector, BlockSelectorRequest, ChainValuePoolsAtTipRequest, block_selector,
    wallet_query_client::WalletQueryClient,
};
use zinder_proto::wire::{
    OVERVIEW_MEMPOOL_EVENTS_FIELD_PATH, OVERVIEW_MEMPOOL_FIELD_PATH,
    OVERVIEW_VALUE_POOLS_FIELD_PATH,
};
use zinder_runtime::AuthenticatedChannel;

use super::block_view::{EpochBlocks, WalletEpochBlocks, annotate_summaries, epoch_tip_block};
use super::chain_epoch::resolve_visible_tip;
use super::chain_epoch::within_wallet_query_deadline;
use super::error::ExplorerError;
use super::freshness::{
    UpstreamObservationCache, attach_upstream_observation, fenced_view_freshness,
};
use super::mempool::{MAX_MEMPOOL_SNAPSHOT_ENTRIES_PER_REQUEST, drain_wallet_mempool_snapshot};
use super::mempool_event_counts::{clamp_window, read_mempool_event_counts};
use super::transaction_history::{decode_history_entry, join_projected_paid_fees};

/// Range cap on `recent_blocks_limit`.
const MIN_RECENT_BLOCKS_LIMIT: u32 = 1;
/// Server-side ceiling on `recent_blocks_limit`.
const MAX_RECENT_BLOCKS_LIMIT: u32 = 16;
/// Server default when `recent_blocks_limit == 0`.
const DEFAULT_RECENT_BLOCKS_LIMIT: u32 = 8;

/// Range cap on `recent_transactions_limit`.
const MIN_RECENT_TRANSACTIONS_LIMIT: u32 = 1;
/// Server-side ceiling on `recent_transactions_limit`.
const MAX_RECENT_TRANSACTIONS_LIMIT: u32 = 64;
/// Server default when `recent_transactions_limit == 0`.
const DEFAULT_RECENT_TRANSACTIONS_LIMIT: u32 = 32;

/// Range cap on `fee_summary_block_count`.
const MIN_FEE_SUMMARY_BLOCK_COUNT: u32 = 1;
/// Server-side ceiling matches the per-request cap of `FeeSummary`.
const MAX_FEE_SUMMARY_BLOCK_COUNT: u32 = 256;
/// Server default when `fee_summary_block_count == 0`.
const DEFAULT_FEE_SUMMARY_BLOCK_COUNT: u32 = 50;

/// Executes one `ExplorerQuery.OverviewSnapshot` request.
pub(crate) async fn query_overview_snapshot(
    materialized_view_store: &MaterializedViewStore,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    upstream_observation_cache: &UpstreamObservationCache,
    request: Request<OverviewSnapshotRequest>,
) -> Result<Response<OverviewSnapshotResponse>, Status> {
    let limits = RequestLimits::from_request(request.into_inner());
    let anchor = anchor_to_wallet_tip(wallet_client).await?;
    let block_records =
        read_block_summary_records(materialized_view_store, anchor.tip_height, &limits)?;
    let epoch_tip = epoch_tip_block(&anchor.chain_epoch)?;
    let recent_blocks = recent_blocks_at_epoch(
        &block_records,
        limits.recent_blocks,
        epoch_tip,
        &mut WalletEpochBlocks::new(wallet_client, &anchor.chain_epoch),
    )
    .await?;
    let fee_summary = aggregate_fee_summary(&block_records, limits.fee_summary_blocks);
    let tip_block_time_unix_seconds =
        epoch_tip_block_time(wallet_client, &anchor.chain_epoch, epoch_tip).await?;
    let recent_transactions = read_recent_transactions(
        materialized_view_store,
        anchor.tip_height,
        limits.recent_transactions,
    )?;
    let mempool_events =
        read_mempool_event_counts(materialized_view_store, limits.mempool_window_seconds)?;
    let mempool = aggregate_mempool_summary(wallet_client).await?;
    let value_pools = read_value_pools(wallet_client, epoch_tip).await?;
    let mut freshness = fenced_view_freshness(
        materialized_view_store,
        EXPLORER_OVERVIEW_SNAPSHOT_V1,
        anchor.chain_epoch,
        wallet_client,
    )
    .await?;
    if mempool.is_none() {
        freshness
            .unavailable
            .push(build_wallet_capability_unavailable_field(
                OVERVIEW_MEMPOOL_FIELD_PATH,
            ));
    }
    if mempool_events.is_none() {
        freshness.unavailable.push(UnavailableField {
            field_path: OVERVIEW_MEMPOOL_EVENTS_FIELD_PATH.to_owned(),
            reason: UnavailableReason::UnavailableNotIndexed as i32,
            human_reason: MEMPOOL_EVENT_COUNTS_NOT_INDEXED.to_owned(),
        });
    }
    let value_pools = match value_pools {
        OverviewValuePools::AtSnapshotTip(value_pools) => value_pools,
        OverviewValuePools::Unsupported => {
            freshness
                .unavailable
                .push(build_wallet_capability_unavailable_field(
                    OVERVIEW_VALUE_POOLS_FIELD_PATH,
                ));
            Vec::new()
        }
        OverviewValuePools::AtAnotherTip => {
            freshness.unavailable.push(UnavailableField {
                field_path: OVERVIEW_VALUE_POOLS_FIELD_PATH.to_owned(),
                reason: UnavailableReason::UnavailableStale as i32,
                human_reason: VALUE_POOLS_AT_ANOTHER_TIP.to_owned(),
            });
            Vec::new()
        }
    };
    let freshness = attach_upstream_observation(upstream_observation_cache, freshness).await;
    Ok(Response::new(OverviewSnapshotResponse {
        freshness: Some(freshness),
        tip_block_time_unix_seconds,
        mempool,
        mempool_events,
        fee_summary: Some(fee_summary),
        value_pools,
        recent_blocks,
        recent_transactions,
    }))
}

/// Server-clamped request limits derived from the caller's inputs.
#[derive(Clone, Copy)]
struct RequestLimits {
    recent_blocks: u32,
    recent_transactions: u32,
    mempool_window_seconds: u32,
    fee_summary_blocks: u32,
}

impl RequestLimits {
    fn from_request(request: OverviewSnapshotRequest) -> Self {
        Self {
            recent_blocks: clamp(
                request.recent_blocks_limit,
                DEFAULT_RECENT_BLOCKS_LIMIT,
                MIN_RECENT_BLOCKS_LIMIT,
                MAX_RECENT_BLOCKS_LIMIT,
            ),
            recent_transactions: clamp(
                request.recent_transactions_limit,
                DEFAULT_RECENT_TRANSACTIONS_LIMIT,
                MIN_RECENT_TRANSACTIONS_LIMIT,
                MAX_RECENT_TRANSACTIONS_LIMIT,
            ),
            mempool_window_seconds: clamp_window(request.mempool_window_seconds),
            fee_summary_blocks: clamp(
                request.fee_summary_block_count,
                DEFAULT_FEE_SUMMARY_BLOCK_COUNT,
                MIN_FEE_SUMMARY_BLOCK_COUNT,
                MAX_FEE_SUMMARY_BLOCK_COUNT,
            ),
        }
    }

    fn block_window_count(&self) -> u32 {
        self.recent_blocks.max(self.fee_summary_blocks)
    }
}

/// Wallet-anchored snapshot identity (chain epoch + canonical tip height).
struct WalletAnchor {
    chain_epoch: wallet::ChainEpoch,
    tip_height: u32,
}

async fn anchor_to_wallet_tip(
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
) -> Result<WalletAnchor, Status> {
    let (chain_epoch, tip_height) = resolve_visible_tip(wallet_client).await?;
    Ok(WalletAnchor {
        chain_epoch,
        tip_height,
    })
}

fn read_block_summary_records(
    materialized_view_store: &MaterializedViewStore,
    canonical_tip_height: u32,
    limits: &RequestLimits,
) -> Result<Vec<BlockSummaryRecord>, Status> {
    let window = limits.block_window_count();
    let start_height = canonical_tip_height.saturating_sub(window.saturating_sub(1));
    let start_key = encode_height_key_ascending(BlockHeight::new(start_height));
    let end_key = encode_height_key_ascending(BlockHeight::new(canonical_tip_height));
    let cap = usize::try_from(window).unwrap_or(MAX_FEE_SUMMARY_BLOCK_COUNT as usize);
    let entries = materialized_view_store
        .range_iterate_consumer(BLOCK_SUMMARY_COLUMN_FAMILY, &start_key, &end_key, cap)
        .map_err(|error| ExplorerError::internal(error.to_string()))?;
    let mut records = Vec::with_capacity(entries.len());
    for (_, payload) in entries {
        let record = BlockSummaryRecord::decode(payload.as_slice()).map_err(|error| {
            ExplorerError::internal(format!("BlockSummaryRecord decode failed: {error}"))
        })?;
        records.push(record);
    }
    Ok(records)
}

/// Returns the newest `limit` of the height-ascending `records`, newest first.
///
/// The view keeps one row per height rather than per epoch, so a row counts
/// as part of the epoch ending at `epoch_tip` only when its block is the
/// epoch's block at that height. Such a row has `is_canonical` set and
/// confirmations counted from `epoch_tip`; any other row has neither.
async fn recent_blocks_at_epoch(
    records: &[BlockSummaryRecord],
    limit: u32,
    epoch_tip: BlockId,
    epoch_blocks: &mut impl EpochBlocks,
) -> Result<Vec<BlockSummary>, Status> {
    let cap = usize::try_from(limit).unwrap_or(MAX_RECENT_BLOCKS_LIMIT as usize);
    let present = records
        .iter()
        .filter(|record| record.summary.is_some())
        .count();
    let mut summaries: Vec<BlockSummary> = records
        .iter()
        .filter_map(|record| record.summary.clone())
        .skip(present.saturating_sub(cap))
        .collect();
    annotate_summaries(&mut summaries, epoch_tip, epoch_blocks).await?;
    summaries.reverse();
    Ok(summaries)
}

/// Returns the header time of `epoch_tip`, the anchored chain epoch's tip.
///
/// The time comes from the tip's header, read at the epoch, and never from a
/// view row: views that trail the epoch or hold a replaced block at the tip's
/// height would otherwise report an older block's time as the tip's.
async fn epoch_tip_block_time(
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    chain_epoch: &wallet::ChainEpoch,
    epoch_tip: BlockId,
) -> Result<i64, Status> {
    let tip_hash = encode_rpc_block_hash_hex(epoch_tip.hash);
    let header = within_wallet_query_deadline(
        "BlockHeaderBySelector",
        wallet_client.block_header_by_selector(Request::new(BlockSelectorRequest {
            selector: Some(BlockSelector {
                selector: Some(block_selector::Selector::Hash(tip_hash.clone())),
            }),
            at_epoch_id: Some(chain_epoch.chain_epoch_id),
            at_visible_tip: None,
        })),
    )
    .await??
    .into_inner()
    .block_header
    .ok_or_else(|| ExplorerError::internal("BlockHeaderResponse.block_header missing"))?;
    let header_block = header.block_id.as_ref().ok_or_else(|| {
        ExplorerError::internal("BlockHeaderResponse.block_header.block_id missing")
    })?;
    if header_block.height != epoch_tip.height.value() || header_block.block_hash != tip_hash {
        return Err(ExplorerError::internal(format!(
            "BlockHeaderBySelector answered block {} at height {} for the epoch tip {tip_hash} at height {}",
            header_block.block_hash,
            header_block.height,
            epoch_tip.height.value(),
        ))
        .into());
    }
    Ok(header.block_time)
}

fn aggregate_fee_summary(records: &[BlockSummaryRecord], limit: u32) -> OverviewFeeSummary {
    let cap = usize::try_from(limit).unwrap_or(MAX_FEE_SUMMARY_BLOCK_COUNT as usize);
    let mut block_count: u32 = 0;
    let mut transaction_count: u32 = 0;
    let mut total_fee_zat: u64 = 0;
    let mut min_fee_zat: Option<u64> = None;
    let mut max_fee_zat: Option<u64> = None;
    for record in records.iter().rev().take(cap) {
        block_count = block_count.saturating_add(1);
        transaction_count = transaction_count.saturating_add(record.fee_transaction_count);
        if let Some(summary) = &record.summary {
            total_fee_zat = total_fee_zat.saturating_add(summary.fees_collected_zat);
        }
        if record.fee_transaction_count > 0 {
            min_fee_zat = Some(
                min_fee_zat.map_or(record.min_zip317_conventional_fee_zat, |prior| {
                    prior.min(record.min_zip317_conventional_fee_zat)
                }),
            );
            max_fee_zat = Some(
                max_fee_zat.map_or(record.max_zip317_conventional_fee_zat, |prior| {
                    prior.max(record.max_zip317_conventional_fee_zat)
                }),
            );
        }
    }
    OverviewFeeSummary {
        block_count,
        transaction_count,
        total_zip317_conventional_fee_zat: total_fee_zat,
        min_zip317_conventional_fee_zat: min_fee_zat.unwrap_or(0),
        max_zip317_conventional_fee_zat: max_fee_zat.unwrap_or(0),
    }
}

/// Reads the newest transactions at or below `through_height`, the reported
/// tip, which bounds the rows the reported chain vouches for.
///
/// Each row's paid fee joins the fee view in the same snapshot, as
/// `TransactionHistory` does, so both methods report the same fee.
fn read_recent_transactions(
    materialized_view_store: &MaterializedViewStore,
    through_height: u32,
    limit: u32,
) -> Result<Vec<TransactionHistoryEntry>, Status> {
    let start_key = zinder_materialized_views::TransactionHistoryConsumer::key_for_row(
        BlockHeight::new(through_height),
        0,
    );
    let end_key = [0xFFu8; zinder_materialized_views::TRANSACTION_HISTORY_KEY_LEN];
    let cap = usize::try_from(limit).unwrap_or(MAX_RECENT_TRANSACTIONS_LIMIT as usize);
    let snapshot = materialized_view_store.read_snapshot();
    let rows = snapshot
        .range_iterate_consumer(TRANSACTION_HISTORY_COLUMN_FAMILY, &start_key, &end_key, cap)
        .map_err(|error| ExplorerError::internal(error.to_string()))?;
    let mut entries = Vec::with_capacity(rows.len());
    for (key, payload) in rows {
        entries.push(decode_history_entry(&key, &payload)?);
    }
    join_projected_paid_fees(&snapshot, &mut entries)?;
    drop(snapshot);
    Ok(entries)
}

#[derive(Default)]
struct OverviewMempoolTotals {
    transaction_count: u32,
    total_size_bytes: u64,
    oldest_first_seen: Option<u64>,
    newest_first_seen: Option<u64>,
}

async fn aggregate_mempool_summary(
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
) -> Result<Option<OverviewMempool>, Status> {
    // Mempool is an optional Overview field. Structural absence is
    // represented through the response freshness envelope; transient
    // transport failures still fail the request.
    let drained = match drain_wallet_mempool_snapshot(
        wallet_client,
        MAX_MEMPOOL_SNAPSHOT_ENTRIES_PER_REQUEST,
        OverviewMempoolTotals::default,
        |totals, _chain_epoch, entry| {
            totals.transaction_count = totals.transaction_count.saturating_add(1);
            let entry_size = u64::try_from(entry.raw_transaction_bytes.len()).unwrap_or(u64::MAX);
            totals.total_size_bytes = totals.total_size_bytes.saturating_add(entry_size);
            totals.oldest_first_seen = Some(
                totals
                    .oldest_first_seen
                    .map_or(entry.first_seen_unix_millis, |prior| {
                        prior.min(entry.first_seen_unix_millis)
                    }),
            );
            totals.newest_first_seen = Some(
                totals
                    .newest_first_seen
                    .map_or(entry.first_seen_unix_millis, |prior| {
                        prior.max(entry.first_seen_unix_millis)
                    }),
            );
            Ok(())
        },
    )
    .await
    {
        Ok(drained) => drained,
        Err(status) if is_endpoint_capability_unavailable(&status, WALLET_SNAPSHOT_MEMPOOL_V4) => {
            return Ok(None);
        }
        Err(status) => return Err(status),
    };
    let now_millis = current_unix_millis();
    let totals = drained.output;
    Ok(Some(OverviewMempool {
        transaction_count: totals.transaction_count,
        total_size_bytes: totals.total_size_bytes,
        oldest_entry_age_millis: totals
            .oldest_first_seen
            .map_or(0, |seen| now_millis.saturating_sub(seen)),
        newest_entry_age_millis: totals
            .newest_first_seen
            .map_or(0, |seen| now_millis.saturating_sub(seen)),
    }))
}

/// Value pools for the overview, which describes one tip.
#[derive(Debug, PartialEq)]
enum OverviewValuePools {
    /// The node reported these pools at the snapshot's tip.
    AtSnapshotTip(Vec<wallet::ChainValuePool>),
    /// The wallet query does not serve value pools.
    Unsupported,
    /// The node reported its pools at another tip, such as when it is ahead
    /// of the wallet reader or advanced after the snapshot was anchored.
    AtAnotherTip,
}

async fn read_value_pools(
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    snapshot_tip: BlockId,
) -> Result<OverviewValuePools, Status> {
    match within_wallet_query_deadline(
        "ChainValuePoolsAtTip",
        wallet_client.chain_value_pools_at_tip(Request::new(ChainValuePoolsAtTipRequest {})),
    )
    .await?
    {
        Ok(response) => value_pools_at_snapshot_tip(response.into_inner(), snapshot_tip),
        Err(status)
            if is_endpoint_capability_unavailable(
                &status,
                WALLET_READ_CHAIN_VALUE_POOLS_AT_TIP_V1,
            ) =>
        {
            Ok(OverviewValuePools::Unsupported)
        }
        Err(status) => Err(status),
    }
}

/// Keeps the pools only when the node reported them at `snapshot_tip`, by
/// height and hash.
fn value_pools_at_snapshot_tip(
    response: wallet::ChainValuePoolsAtTipResponse,
    snapshot_tip: BlockId,
) -> Result<OverviewValuePools, Status> {
    let source_tip = response.source_tip.as_ref().ok_or_else(|| {
        ExplorerError::internal("ChainValuePoolsAtTipResponse.source_tip missing")
    })?;
    let source_hash = decode_rpc_block_hash_hex(&source_tip.hash).map_err(|error| {
        ExplorerError::internal(format!(
            "ChainValuePoolsAtTipResponse.source_tip hash is invalid: {error}"
        ))
    })?;
    if BlockId::new(BlockHeight::new(source_tip.height), source_hash) == snapshot_tip {
        Ok(OverviewValuePools::AtSnapshotTip(response.pools))
    } else {
        Ok(OverviewValuePools::AtAnotherTip)
    }
}

fn is_endpoint_capability_unavailable(status: &Status, capability: &str) -> bool {
    if status.code() != Code::FailedPrecondition {
        return false;
    }

    let details = status.get_error_details();
    let has_matching_error_info = details.error_info().is_some_and(|error_info| {
        error_info.domain == ZINDER_ERROR_DOMAIN
            && error_info.reason == ErrorReason::EndpointCapabilityUnavailable.as_str_name()
    });
    if !has_matching_error_info {
        return false;
    }

    details
        .precondition_failure()
        .is_some_and(|precondition_failure| {
            matches!(precondition_failure.violations.as_slice(), [violation] if {
                violation.r#type == ErrorReason::EndpointCapabilityUnavailable.as_str_name()
                    && violation.subject == capability
            })
        })
}

fn build_wallet_capability_unavailable_field(field_path: &str) -> UnavailableField {
    UnavailableField {
        field_path: field_path.to_owned(),
        reason: UnavailableReason::UnavailableUpstreamNotSupported as i32,
        human_reason: WALLET_QUERY_CAPABILITY_NOT_SUPPORTED.to_owned(),
    }
}

fn current_unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

const fn clamp(requested: u32, default: u32, min: u32, max: u32) -> u32 {
    let target = if requested == 0 { default } else { requested };
    if target < min {
        min
    } else if target > max {
        max
    } else {
        target
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tonic_types::ErrorDetails;
    use zinder_core::BlockHash;
    use zinder_core::wire::encode_rpc_block_hash_hex;

    use super::*;

    fn block(height: u32, branch: u8) -> BlockId {
        let mut bytes = [0; 32];
        bytes[0] = branch;
        bytes[1..5].copy_from_slice(&height.to_le_bytes());
        BlockId::new(BlockHeight::new(height), BlockHash::from_bytes(bytes))
    }

    /// A view row for `block` whose header names `parent`.
    fn record(block: BlockId, parent: BlockId) -> BlockSummaryRecord {
        BlockSummaryRecord {
            summary: Some(BlockSummary {
                block_height: block.height.value(),
                block_hash: encode_rpc_block_hash_hex(block.hash),
                previous_block_hash: encode_rpc_block_hash_hex(parent.hash),
                block_time_unix_seconds: i64::from(block.height.value()) * 75
                    + i64::from(block.hash.as_bytes()[0]),
                ..BlockSummary::default()
            }),
            ..BlockSummaryRecord::default()
        }
    }

    /// The epoch's chain: branch 0 at every height up to `tip_height`.
    struct EpochChain {
        tip_height: u32,
    }

    impl EpochBlocks for EpochChain {
        fn at_height(&mut self, height: u32) -> impl Future<Output = Result<BlockId, Status>> {
            std::future::ready(if height <= self.tip_height {
                Ok(block(height, 0))
            } else {
                Err(Status::internal(format!(
                    "lookup above the tip at {height}"
                )))
            })
        }
    }

    /// Height, `is_canonical`, and confirmations of each recent block.
    fn annotations(recent_blocks: &[BlockSummary]) -> Vec<(u32, bool, u32)> {
        recent_blocks
            .iter()
            .map(|summary| {
                (
                    summary.block_height,
                    summary.is_canonical,
                    summary.confirmations,
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn recent_block_replaced_on_the_epoch_is_not_canonical() -> Result<(), Status> {
        // The epoch replaced block 2; the views still hold the old one there.
        let records = [
            record(block(1, 0), block(0, 0)),
            record(block(2, 1), block(1, 0)),
            record(block(3, 0), block(2, 0)),
        ];

        let recent_blocks = recent_blocks_at_epoch(
            &records,
            DEFAULT_RECENT_BLOCKS_LIMIT,
            block(3, 0),
            &mut EpochChain { tip_height: 3 },
        )
        .await?;

        assert_eq!(
            annotations(&recent_blocks),
            [(3, true, 1), (2, false, 0), (1, true, 3)]
        );
        Ok(())
    }

    #[tokio::test]
    async fn recent_block_replaced_at_the_epoch_tip_is_not_canonical() -> Result<(), Status> {
        // The epoch replaced block 3, the views' newest row, with another block.
        let records = [
            record(block(1, 0), block(0, 0)),
            record(block(2, 0), block(1, 0)),
            record(block(3, 1), block(2, 0)),
        ];

        let recent_blocks = recent_blocks_at_epoch(
            &records,
            DEFAULT_RECENT_BLOCKS_LIMIT,
            block(3, 0),
            &mut EpochChain { tip_height: 3 },
        )
        .await?;

        assert_eq!(
            annotations(&recent_blocks),
            [(3, false, 0), (2, true, 2), (1, true, 3)]
        );
        Ok(())
    }

    #[tokio::test]
    async fn recent_block_above_the_epoch_tip_has_no_confirmations() -> Result<(), Status> {
        let records = [
            record(block(1, 0), block(0, 0)),
            record(block(2, 0), block(1, 0)),
            record(block(3, 0), block(2, 0)),
        ];

        let recent_blocks = recent_blocks_at_epoch(
            &records,
            DEFAULT_RECENT_BLOCKS_LIMIT,
            block(2, 0),
            &mut EpochChain { tip_height: 2 },
        )
        .await?;

        assert_eq!(
            annotations(&recent_blocks),
            [(3, false, 0), (2, true, 1), (1, true, 2)]
        );
        Ok(())
    }

    #[tokio::test]
    async fn recent_blocks_keep_only_the_newest_rows() -> Result<(), Status> {
        let records: Vec<_> = (1..=5)
            .map(|height| record(block(height, 0), block(height - 1, 0)))
            .collect();

        let recent_blocks =
            recent_blocks_at_epoch(&records, 2, block(5, 0), &mut EpochChain { tip_height: 5 })
                .await?;

        assert_eq!(annotations(&recent_blocks), [(5, true, 1), (4, true, 2)]);
        Ok(())
    }

    fn status_with_capability_detail(
        code: Code,
        error_domain: &str,
        error_reason: &str,
        violation_type: &str,
        capability: &str,
    ) -> Status {
        let mut details = ErrorDetails::with_precondition_failure_violation(
            violation_type,
            capability,
            "test precondition",
        );
        details.set_error_info(error_reason, error_domain, HashMap::new());
        Status::with_error_details(code, "test status", details)
    }

    #[test]
    fn endpoint_capability_unavailable_requires_exact_structured_details() {
        let endpoint_reason = ErrorReason::EndpointCapabilityUnavailable.as_str_name();
        let status = status_with_capability_detail(
            Code::FailedPrecondition,
            ZINDER_ERROR_DOMAIN,
            endpoint_reason,
            endpoint_reason,
            WALLET_SNAPSHOT_MEMPOOL_V4,
        );

        assert!(is_endpoint_capability_unavailable(
            &status,
            WALLET_SNAPSHOT_MEMPOOL_V4
        ));
    }

    #[test]
    fn transient_unavailable_is_not_structural_capability_absence() {
        let endpoint_reason = ErrorReason::EndpointCapabilityUnavailable.as_str_name();
        let status = status_with_capability_detail(
            Code::Unavailable,
            ZINDER_ERROR_DOMAIN,
            endpoint_reason,
            endpoint_reason,
            WALLET_SNAPSHOT_MEMPOOL_V4,
        );

        assert!(!is_endpoint_capability_unavailable(
            &status,
            WALLET_SNAPSHOT_MEMPOOL_V4
        ));
    }

    #[test]
    fn endpoint_capability_unavailable_requires_zinder_error_domain() {
        let endpoint_reason = ErrorReason::EndpointCapabilityUnavailable.as_str_name();
        let status = status_with_capability_detail(
            Code::FailedPrecondition,
            "foreign.example",
            endpoint_reason,
            endpoint_reason,
            WALLET_SNAPSHOT_MEMPOOL_V4,
        );

        assert!(!is_endpoint_capability_unavailable(
            &status,
            WALLET_SNAPSHOT_MEMPOOL_V4
        ));
    }

    #[test]
    fn endpoint_capability_unavailable_requires_matching_error_reason() {
        let endpoint_reason = ErrorReason::EndpointCapabilityUnavailable.as_str_name();
        let status = status_with_capability_detail(
            Code::FailedPrecondition,
            ZINDER_ERROR_DOMAIN,
            ErrorReason::DependencyNotConfigured.as_str_name(),
            endpoint_reason,
            WALLET_SNAPSHOT_MEMPOOL_V4,
        );

        assert!(!is_endpoint_capability_unavailable(
            &status,
            WALLET_SNAPSHOT_MEMPOOL_V4
        ));
    }

    #[test]
    fn endpoint_capability_unavailable_requires_matching_precondition_type() {
        let endpoint_reason = ErrorReason::EndpointCapabilityUnavailable.as_str_name();
        let status = status_with_capability_detail(
            Code::FailedPrecondition,
            ZINDER_ERROR_DOMAIN,
            endpoint_reason,
            ErrorReason::DependencyNotConfigured.as_str_name(),
            WALLET_SNAPSHOT_MEMPOOL_V4,
        );

        assert!(!is_endpoint_capability_unavailable(
            &status,
            WALLET_SNAPSHOT_MEMPOOL_V4
        ));
    }

    #[test]
    fn endpoint_capability_unavailable_requires_exact_capability_subject() {
        let endpoint_reason = ErrorReason::EndpointCapabilityUnavailable.as_str_name();
        let status = status_with_capability_detail(
            Code::FailedPrecondition,
            ZINDER_ERROR_DOMAIN,
            endpoint_reason,
            endpoint_reason,
            WALLET_READ_CHAIN_VALUE_POOLS_AT_TIP_V1,
        );

        assert!(!is_endpoint_capability_unavailable(
            &status,
            WALLET_SNAPSHOT_MEMPOOL_V4
        ));
    }

    #[test]
    fn endpoint_capability_unavailable_rejects_composite_preconditions() {
        let endpoint_reason = ErrorReason::EndpointCapabilityUnavailable.as_str_name();
        let mut details = ErrorDetails::with_precondition_failure_violation(
            endpoint_reason,
            WALLET_SNAPSHOT_MEMPOOL_V4,
            "test precondition",
        );
        details.add_precondition_failure_violation(
            ErrorReason::DependencyNotConfigured.as_str_name(),
            "unrelated dependency",
            "unrelated precondition",
        );
        details.set_error_info(endpoint_reason, ZINDER_ERROR_DOMAIN, HashMap::new());
        let status = Status::with_error_details(Code::FailedPrecondition, "test status", details);

        assert!(!is_endpoint_capability_unavailable(
            &status,
            WALLET_SNAPSHOT_MEMPOOL_V4
        ));
    }

    #[test]
    fn recent_transactions_report_the_fee_view_paid_fee() -> eyre::Result<()> {
        let tempdir = tempfile::tempdir()?;
        let store = MaterializedViewStore::open_explorer_views(
            tempdir.path(),
            zinder_materialized_views::MaterializedViewStoreOptions {
                rocksdb_resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
                ..zinder_materialized_views::MaterializedViewStoreOptions::default()
            },
        )?;
        let height = BlockHeight::new(7);
        let paying = zinder_core::TransactionId::from_bytes([0x71; 32]);
        let coinbase = zinder_core::TransactionId::from_bytes([0x70; 32]);
        for (position, transaction_id, is_coinbase) in [(0, coinbase, true), (1, paying, false)] {
            let entry = TransactionHistoryEntry {
                transaction_id: zinder_core::wire::encode_rpc_transaction_id_hex(transaction_id),
                block_height: height.value(),
                block_hash: "00".repeat(32),
                is_coinbase,
                ..TransactionHistoryEntry::default()
            };
            store.put_consumer(
                TRANSACTION_HISTORY_COLUMN_FAMILY,
                &zinder_materialized_views::TransactionHistoryConsumer::key_for_row(
                    height, position,
                ),
                &entry.encode_to_vec(),
            )?;
        }
        let fees = zinder_proto::v1::explorer::TransactionFeesRecord {
            paid_fee_zat: Some(4_321),
            ..Default::default()
        };
        store.put_consumer(
            zinder_materialized_views::TRANSACTION_FEES_COLUMN_FAMILY,
            &zinder_core::wire::encode_internal_transaction_id(paying),
            &fees.encode_to_vec(),
        )?;

        let entries = read_recent_transactions(&store, height.value(), 10)?;
        let mut paid_fees: Vec<_> = entries
            .iter()
            .map(|entry| (entry.is_coinbase, entry.paid_fee_zat))
            .collect();
        paid_fees.sort_unstable();
        assert_eq!(paid_fees, [(false, Some(4_321)), (true, None)]);
        Ok(())
    }

    #[test]
    fn endpoint_capability_unavailable_requires_structured_details() {
        let status = Status::failed_precondition("missing structured details");

        assert!(!is_endpoint_capability_unavailable(
            &status,
            WALLET_SNAPSHOT_MEMPOOL_V4
        ));
    }

    fn value_pools_reported_at(tip: BlockId) -> wallet::ChainValuePoolsAtTipResponse {
        wallet::ChainValuePoolsAtTipResponse {
            chain_view: None,
            pools: vec![wallet::ChainValuePool {
                id: "sapling".to_owned(),
                monitored: true,
                chain_value_zat: Some(42),
            }],
            source_tip: Some(wallet::BlockTip {
                height: tip.height.value(),
                hash: encode_rpc_block_hash_hex(tip.hash),
            }),
        }
    }

    #[test]
    fn value_pools_at_the_snapshot_tip_are_served() -> Result<(), Status> {
        let response = value_pools_reported_at(block(5, 0));
        let pools = response.pools.clone();
        assert_eq!(
            value_pools_at_snapshot_tip(response, block(5, 0))?,
            OverviewValuePools::AtSnapshotTip(pools)
        );
        Ok(())
    }

    /// A node ahead of the wallet reader reports pools the snapshot's tip
    /// does not hold yet.
    #[test]
    fn value_pools_from_a_node_ahead_of_the_snapshot_are_withheld() -> Result<(), Status> {
        assert_eq!(
            value_pools_at_snapshot_tip(value_pools_reported_at(block(6, 0)), block(5, 0))?,
            OverviewValuePools::AtAnotherTip
        );
        Ok(())
    }

    #[test]
    fn value_pools_without_a_source_tip_are_refused() {
        let mut response = value_pools_reported_at(block(5, 0));
        response.source_tip = None;
        assert_eq!(
            value_pools_at_snapshot_tip(response, block(5, 0)).map_err(|status| status.code()),
            Err(Code::Internal)
        );
    }

    #[test]
    fn value_pools_with_an_invalid_source_tip_hash_are_refused() {
        let mut response = value_pools_reported_at(block(5, 0));
        if let Some(source_tip) = response.source_tip.as_mut() {
            source_tip.hash = "not-a-hash".to_owned();
        }
        assert_eq!(
            value_pools_at_snapshot_tip(response, block(5, 0)).map_err(|status| status.code()),
            Err(Code::Internal)
        );
    }

    /// A node on another branch at the same height reports another chain's
    /// pools.
    #[test]
    fn value_pools_at_the_snapshot_height_on_another_branch_are_withheld() -> Result<(), Status> {
        assert_eq!(
            value_pools_at_snapshot_tip(value_pools_reported_at(block(5, 1)), block(5, 0))?,
            OverviewValuePools::AtAnotherTip
        );
        Ok(())
    }
}
