//! `ExplorerQuery.FeeSummary` handler.
//!
//! Aggregates per-transaction ZIP-317 conventional fee floors over an
//! inclusive block range from the typed `BlockSummaryRecord` rows
//! materialized by the materialized-view plane. Coinbase transactions are excluded
//! because they have no fee.
//!
//! The fee fields are ZIP-317 conventional fee floors, not
//! miner-collected fees. Computing actual fees requires prevout
//! resolution and is out of scope for v1; the conventional-fee floor
//! is the minimum a wallet should attach to a transaction with the
//! given shape.

use prost::Message as _;
use tonic::{Request, Response, Status};
use zinder_core::BlockHeight;
use zinder_core::wire::encode_height_key_ascending;
use zinder_materialized_views::MaterializedViewRead;
use zinder_materialized_views::{BLOCK_SUMMARY_COLUMN_FAMILY, MaterializedViewStore};
use zinder_proto::capabilities::EXPLORER_FEE_SUMMARY_V1;
use zinder_proto::v1::explorer::{
    BlockSummaryRecord, ExplorerFreshness, FeeSummaryRequest, FeeSummaryResponse,
};
use zinder_proto::v1::wallet::wallet_query_client::WalletQueryClient;
use zinder_runtime::AuthenticatedChannel;

use super::chain_epoch::resolve_chain_epoch;
use super::error::ExplorerError;
use super::freshness::{
    UpstreamObservationCache, attach_upstream_observation, fenced_view_freshness,
};

/// Hard cap on the blocks one `FeeSummary` request aggregates.
///
/// The wire response is a single aggregate over a contiguous window; the cap
/// bounds one request's materialized-view scan.
const MAX_FEE_SUMMARY_BLOCKS_PER_REQUEST: u32 = 256;

/// Executes one `ExplorerQuery.FeeSummary` request.
pub(crate) async fn query_fee_summary(
    materialized_view_store: &MaterializedViewStore,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    upstream_observation_cache: &UpstreamObservationCache,
    request: Request<FeeSummaryRequest>,
) -> Result<Response<FeeSummaryResponse>, Status> {
    let inner = request.into_inner();
    validate_range(inner.start_height, inner.end_height)?;
    let chain_epoch = resolve_chain_epoch(wallet_client, None).await?;
    // Only blocks at or below the reported tip are on the reported chain.
    let end_height = chain_epoch
        .visible_tip
        .as_ref()
        .map_or(inner.end_height, |tip| inner.end_height.min(tip.height));
    let aggregate =
        aggregate_block_summaries(materialized_view_store, inner.start_height, end_height)?;
    let freshness = fenced_view_freshness(
        materialized_view_store,
        EXPLORER_FEE_SUMMARY_V1,
        chain_epoch,
        wallet_client,
    )
    .await?;
    let mut response = build_response(aggregate, freshness);
    if let Some(freshness) = response.freshness.take() {
        response.freshness =
            Some(attach_upstream_observation(upstream_observation_cache, freshness).await);
    }
    Ok(Response::new(response))
}

fn validate_range(start_height: u32, end_height: u32) -> Result<(), Status> {
    if end_height < start_height {
        return Err(ExplorerError::invalid_request("end_height must be >= start_height").into());
    }
    let span = u64::from(end_height) - u64::from(start_height) + 1;
    if span > u64::from(MAX_FEE_SUMMARY_BLOCKS_PER_REQUEST) {
        return Err(ExplorerError::invalid_request(format!(
            "requested span {span} blocks exceeds the per-request cap of \
             {MAX_FEE_SUMMARY_BLOCKS_PER_REQUEST}",
        ))
        .into());
    }
    Ok(())
}

#[derive(Clone, Copy, Default)]
struct FeeAggregate {
    block_count: u32,
    transaction_count: u32,
    total_fee_zat: u64,
    min_fee_zat: Option<u64>,
    max_fee_zat: Option<u64>,
}

fn aggregate_block_summaries(
    materialized_view_store: &MaterializedViewStore,
    start_height: u32,
    end_height: u32,
) -> Result<FeeAggregate, Status> {
    let start_key = encode_height_key_ascending(BlockHeight::new(start_height));
    let end_key = encode_height_key_ascending(BlockHeight::new(end_height));
    let entries = materialized_view_store
        .range_iterate_consumer(
            BLOCK_SUMMARY_COLUMN_FAMILY,
            &start_key,
            &end_key,
            MAX_FEE_SUMMARY_BLOCKS_PER_REQUEST as usize,
        )
        .map_err(|error| ExplorerError::internal(error.to_string()))?;

    let mut aggregate = FeeAggregate::default();
    for (_, payload) in entries {
        let record = BlockSummaryRecord::decode(payload.as_slice()).map_err(|error| {
            ExplorerError::internal(format!("BlockSummaryRecord decode failed: {error}"))
        })?;
        let summary = record
            .summary
            .ok_or_else(|| ExplorerError::internal("BlockSummaryRecord.summary missing"))?;
        aggregate.block_count = aggregate.block_count.saturating_add(1);
        aggregate.transaction_count = aggregate
            .transaction_count
            .saturating_add(record.fee_transaction_count);
        aggregate.total_fee_zat = aggregate
            .total_fee_zat
            .saturating_add(summary.fees_collected_zat);
        if record.fee_transaction_count > 0 {
            aggregate.min_fee_zat = Some(
                aggregate
                    .min_fee_zat
                    .map_or(record.min_zip317_conventional_fee_zat, |prior| {
                        prior.min(record.min_zip317_conventional_fee_zat)
                    }),
            );
            aggregate.max_fee_zat = Some(
                aggregate
                    .max_fee_zat
                    .map_or(record.max_zip317_conventional_fee_zat, |prior| {
                        prior.max(record.max_zip317_conventional_fee_zat)
                    }),
            );
        }
    }
    Ok(aggregate)
}

fn build_response(aggregate: FeeAggregate, freshness: ExplorerFreshness) -> FeeSummaryResponse {
    FeeSummaryResponse {
        freshness: Some(freshness),
        block_count: aggregate.block_count,
        transaction_count: aggregate.transaction_count,
        total_zip317_conventional_fee_zat: aggregate.total_fee_zat,
        min_zip317_conventional_fee_zat: aggregate.min_fee_zat.unwrap_or(0),
        max_zip317_conventional_fee_zat: aggregate.max_fee_zat.unwrap_or(0),
    }
}
