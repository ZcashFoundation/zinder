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
use zinder_explorer_views::MaterializedViewRead;
use zinder_explorer_views::{BLOCK_SUMMARY_COLUMN_FAMILY, MaterializedViewStore};
use zinder_proto::capabilities::EXPLORER_FEE_SUMMARY_V1;
use zinder_proto::v1::chain::chain_index_client::ChainIndexClient;
use zinder_proto::v1::explorer::{
    BlockSummaryRecord, ExplorerFreshness, FeeSummaryRequest, FeeSummaryResponse,
    OverviewFeeSummary,
};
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
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    upstream_observation_cache: &UpstreamObservationCache,
    request: Request<FeeSummaryRequest>,
) -> Result<Response<FeeSummaryResponse>, Status> {
    let inner = request.into_inner();
    validate_range(inner.start_height, inner.end_height)?;
    let chain_epoch = resolve_chain_epoch(chain_client, None).await?;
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
        chain_client,
    )
    .await?;
    let mut response = build_response(aggregate, freshness);
    if let Some(freshness) = response.freshness.take() {
        response.freshness = Some(attach_upstream_observation(
            upstream_observation_cache,
            freshness,
        ));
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

fn aggregate_block_summaries(
    materialized_view_store: &MaterializedViewStore,
    start_height: u32,
    end_height: u32,
) -> Result<OverviewFeeSummary, Status> {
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

    let mut aggregate = OverviewFeeSummary::default();
    for (_, payload) in entries {
        let record = BlockSummaryRecord::decode(payload.as_slice()).map_err(|error| {
            ExplorerError::internal(format!("BlockSummaryRecord decode failed: {error}"))
        })?;
        add_block_fees(&mut aggregate, &record)?;
    }
    Ok(aggregate)
}

fn add_block_fees(
    aggregate: &mut OverviewFeeSummary,
    record: &BlockSummaryRecord,
) -> Result<(), Status> {
    let summary = record
        .summary
        .as_ref()
        .ok_or_else(|| ExplorerError::internal("BlockSummaryRecord.summary missing"))?;
    aggregate.block_count += 1;
    aggregate.total_zip317_conventional_fee_zat = aggregate
        .total_zip317_conventional_fee_zat
        .checked_add(summary.fees_collected_zat)
        .ok_or_else(|| ExplorerError::internal("conventional fee total overflow"))?;
    if let Some(subset) = summary.known_fee_subset {
        let count = &mut aggregate
            .known_fee_subset
            .get_or_insert_default()
            .unknown_transaction_count;
        *count = count
            .checked_add(subset.unknown_transaction_count)
            .ok_or_else(|| ExplorerError::internal("unknown fee count overflow"))?;
    }
    if record.fee_transaction_count > 0 {
        let low = record.min_zip317_conventional_fee_zat;
        aggregate.min_zip317_conventional_fee_zat = if aggregate.transaction_count == 0 {
            low
        } else {
            low.min(aggregate.min_zip317_conventional_fee_zat)
        };
        aggregate.max_zip317_conventional_fee_zat = aggregate
            .max_zip317_conventional_fee_zat
            .max(record.max_zip317_conventional_fee_zat);
        aggregate.transaction_count = aggregate
            .transaction_count
            .saturating_add(record.fee_transaction_count);
    }
    Ok(())
}

pub(super) fn aggregate_fees(records: &[BlockSummaryRecord]) -> Result<OverviewFeeSummary, Status> {
    let mut aggregate = OverviewFeeSummary::default();
    for record in records {
        add_block_fees(&mut aggregate, record)?;
    }
    Ok(aggregate)
}

fn build_response(
    aggregate: OverviewFeeSummary,
    freshness: ExplorerFreshness,
) -> FeeSummaryResponse {
    FeeSummaryResponse {
        freshness: Some(freshness),
        block_count: aggregate.block_count,
        transaction_count: aggregate.transaction_count,
        known_fee_subset: aggregate.known_fee_subset,
        total_zip317_conventional_fee_zat: aggregate.total_zip317_conventional_fee_zat,
        min_zip317_conventional_fee_zat: aggregate.min_zip317_conventional_fee_zat,
        max_zip317_conventional_fee_zat: aggregate.max_zip317_conventional_fee_zat,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_proto::v1::explorer::BlockSummary;

    #[test]
    fn range_and_overview_label_a_known_subset_and_count_all_missing_fees() -> Result<(), Status> {
        use zinder_proto::v1::explorer::KnownFeeSubset;

        let record = |fees_collected_zat, unknown_transaction_count| BlockSummaryRecord {
            summary: Some(BlockSummary {
                fees_collected_zat,
                known_fee_subset: (unknown_transaction_count > 0).then_some(KnownFeeSubset {
                    unknown_transaction_count,
                }),
                ..BlockSummary::default()
            }),
            ..BlockSummaryRecord::default()
        };
        let aggregate = aggregate_fees(&[record(2, 1), record(0, 3), record(3, 0)])?;
        assert_eq!(aggregate.total_zip317_conventional_fee_zat, 5);
        let expected = Some(KnownFeeSubset {
            unknown_transaction_count: 4,
        });
        assert_eq!(aggregate.known_fee_subset, expected);
        let range = build_response(aggregate, ExplorerFreshness::default());
        assert_eq!(range.known_fee_subset, expected);
        assert_eq!(aggregate_fees(&[record(0, 0)])?.known_fee_subset, None);
        assert!(aggregate_fees(&[record(u64::MAX, 0), record(1, 0)]).is_err());
        Ok(())
    }
}
