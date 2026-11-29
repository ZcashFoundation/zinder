//! `ExplorerQuery` block-view handlers.
//!
//! Both reads project the materialized `BlockSummaryRecord` payloads written
//! by [`zinder_materialized_views::BlockSummaryConsumer`] into the
//! public wire shapes. The handlers wrap reads in the cross-cutting
//! [`ExplorerFreshness`] envelope per
//! [ADR-0019](../../../docs/adrs/0019-explorer-plane.md) and
//! compute `materialized_view_cursor_lag_blocks` against the wallet plane's visible
//! tip.
//!
//! Each handler resolves one chain epoch from the request's `at_epoch_id` and
//! derives the hash lookup, `confirmations`, `is_canonical`, and the
//! freshness epoch from it, so one response never mixes two epochs. The view
//! keeps one row per height rather than per epoch, so a row counts as part of
//! the epoch only when its block is the epoch's block at that height.

use prost::Message as _;
use tonic::{Request, Response, Status};
use zinder_core::wire::{decode_rpc_block_hash_hex, encode_height_key_ascending};
use zinder_core::{BlockHeight, BlockId};
use zinder_proto::capabilities::{EXPLORER_BLOCK_DETAIL_V1, EXPLORER_BLOCK_SUMMARY_V1};
use zinder_proto::v1::explorer::{
    BlockDetailRequest, BlockDetailResponse, BlockSummariesInRangeRequest,
    BlockSummariesInRangeResponse, BlockSummary, BlockSummaryRecord, block_detail_request,
};
use zinder_proto::v1::wallet::{self, block_selector, wallet_query_client::WalletQueryClient};
use zinder_runtime::AuthenticatedChannel;

use super::chain_epoch::{epoch_block, resolve_chain_epoch};
use super::error::ExplorerError;
use super::freshness::{
    UpstreamObservationCache, attach_upstream_observation, build_explorer_freshness,
};
use zinder_materialized_views::{BLOCK_SUMMARY_COLUMN_FAMILY, MaterializedViewStore};

/// Hard cap on the number of block summaries one range request returns.
///
/// The wire response is a single repeated field; a multi-million-row request
/// would blow up the gRPC buffer. The cap mirrors the bounded-page rule used
/// across other explorer reads.
const MAX_BLOCK_SUMMARIES_PER_REQUEST: u32 = 1024;

struct MaterializedBlockView {
    summary: BlockSummary,
    transaction_ids: Vec<String>,
}

pub(crate) async fn query_block_summaries_in_range(
    materialized_view_store: &MaterializedViewStore,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    upstream_observation_cache: &UpstreamObservationCache,
    request: Request<BlockSummariesInRangeRequest>,
) -> Result<Response<BlockSummariesInRangeResponse>, Status> {
    let inner = request.into_inner();
    let start_height = inner.start_height;
    let end_height = inner.end_height;
    validate_block_view_range(start_height, end_height)?;

    let chain_epoch = resolve_chain_epoch(wallet_client, inner.at_epoch_id).await?;
    let mut summaries =
        read_materialized_block_summaries(materialized_view_store, start_height, end_height)?;
    annotate_summaries_at_epoch(wallet_client, &chain_epoch, &mut summaries).await?;

    let freshness = attach_upstream_observation(
        upstream_observation_cache,
        build_explorer_freshness(
            Some(materialized_view_store),
            EXPLORER_BLOCK_SUMMARY_V1,
            Some(chain_epoch),
            0,
        )?,
    )
    .await;

    Ok(Response::new(BlockSummariesInRangeResponse {
        freshness: Some(freshness),
        summaries,
    }))
}

fn validate_block_view_range(start_height: u32, end_height: u32) -> Result<(), Status> {
    if end_height < start_height {
        return Err(ExplorerError::invalid_request("end_height must be >= start_height").into());
    }
    let span = u64::from(end_height) - u64::from(start_height) + 1;
    if span > u64::from(MAX_BLOCK_SUMMARIES_PER_REQUEST) {
        return Err(ExplorerError::invalid_request(format!(
            "requested span {span} blocks exceeds the per-request cap of \
             {MAX_BLOCK_SUMMARIES_PER_REQUEST}",
        ))
        .into());
    }
    Ok(())
}

fn read_materialized_block_summaries(
    materialized_view_store: &MaterializedViewStore,
    start_height: u32,
    end_height: u32,
) -> Result<Vec<BlockSummary>, Status> {
    read_materialized_block_records(materialized_view_store, start_height, end_height)?
        .into_iter()
        .map(|record| {
            record
                .summary
                .ok_or_else(|| ExplorerError::internal("BlockSummaryRecord.summary missing").into())
        })
        .collect()
}

fn read_materialized_block_records(
    materialized_view_store: &MaterializedViewStore,
    start_height: u32,
    end_height: u32,
) -> Result<Vec<BlockSummaryRecord>, Status> {
    let start_key = encode_height_key_ascending(BlockHeight::new(start_height));
    let end_key = encode_height_key_ascending(BlockHeight::new(end_height));
    materialized_view_store
        .range_iterate_consumer(
            BLOCK_SUMMARY_COLUMN_FAMILY,
            &start_key,
            &end_key,
            MAX_BLOCK_SUMMARIES_PER_REQUEST as usize,
        )
        .map_err(|error| ExplorerError::internal(error.to_string()))?
        .into_iter()
        .map(|(_, payload)| {
            BlockSummaryRecord::decode(payload.as_slice()).map_err(|error| {
                ExplorerError::internal(format!("BlockSummaryRecord decode failed: {error}")).into()
            })
        })
        .collect()
}

pub(crate) async fn query_block_detail(
    materialized_view_store: &MaterializedViewStore,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    upstream_observation_cache: &UpstreamObservationCache,
    request: Request<BlockDetailRequest>,
) -> Result<Response<BlockDetailResponse>, Status> {
    let inner = request.into_inner();
    let selector = inner
        .selector
        .ok_or_else(|| ExplorerError::invalid_request("BlockDetailRequest.selector is required"))?;
    let (chain_epoch, materialized) = match selector {
        block_detail_request::Selector::BlockHeight(height) => {
            read_block_detail_at_height(
                materialized_view_store,
                wallet_client,
                height,
                inner.at_epoch_id,
            )
            .await?
        }
        block_detail_request::Selector::BlockHash(hash) => {
            read_block_detail_by_hash(
                materialized_view_store,
                wallet_client,
                hash,
                inner.at_epoch_id,
            )
            .await?
        }
    };
    let freshness = attach_upstream_observation(
        upstream_observation_cache,
        build_explorer_freshness(
            Some(materialized_view_store),
            EXPLORER_BLOCK_DETAIL_V1,
            Some(chain_epoch),
            0,
        )?,
    )
    .await;
    Ok(Response::new(BlockDetailResponse {
        freshness: Some(freshness),
        summary: Some(materialized.summary),
        transaction_ids: materialized.transaction_ids,
    }))
}

/// Reads the view's row at `height` and marks whether its block is on the
/// resolved epoch's chain.
///
/// A pin is resolved before the view is read, so an unavailable pin fails
/// closed. Without a pin the view is read first, so a height the view lacks
/// is reported as not materialized even while the wallet reader is down.
async fn read_block_detail_at_height(
    materialized_view_store: &MaterializedViewStore,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    height: u32,
    at_epoch_id: Option<u64>,
) -> Result<(wallet::ChainEpoch, MaterializedBlockView), Status> {
    let pinned_epoch = match at_epoch_id {
        Some(_) => Some(resolve_chain_epoch(wallet_client, at_epoch_id).await?),
        None => None,
    };
    let mut materialized = read_materialized_block_view(materialized_view_store, height)?;
    let chain_epoch = match pinned_epoch {
        Some(chain_epoch) => chain_epoch,
        None => resolve_chain_epoch(wallet_client, None).await?,
    };
    annotate_summaries_at_epoch(
        wallet_client,
        &chain_epoch,
        std::slice::from_mut(&mut materialized.summary),
    )
    .await?;
    Ok((chain_epoch, materialized))
}

/// Resolves `hash` on the epoch's chain and reads that block from the view.
///
/// When the view holds another block at the resolved height, because it has
/// not yet replayed the epoch's branch or has moved past a retained epoch,
/// the read fails with `EXPLORER_PRECONDITION_UNSATISFIED` rather than
/// present that block as the requested one.
async fn read_block_detail_by_hash(
    materialized_view_store: &MaterializedViewStore,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    hash: String,
    at_epoch_id: Option<u64>,
) -> Result<(wallet::ChainEpoch, MaterializedBlockView), Status> {
    let chain_epoch = resolve_chain_epoch(wallet_client, at_epoch_id).await?;
    let requested_block = epoch_block(
        wallet_client,
        &chain_epoch,
        block_selector::Selector::Hash(hash),
    )
    .await?;
    let mut materialized =
        read_materialized_block_view(materialized_view_store, requested_block.height.value())?;
    if summary_block_id(&materialized.summary)? != requested_block {
        return Err(ExplorerError::unsatisfied_precondition(format!(
            "the block view holds a different block at height {} than the requested chain epoch",
            requested_block.height.value()
        ))
        .into());
    }
    annotate_epoch_fields(
        &mut materialized.summary,
        epoch_tip_height(&chain_epoch)?,
        true,
    );
    Ok((chain_epoch, materialized))
}

fn read_materialized_block_view(
    materialized_view_store: &MaterializedViewStore,
    height: u32,
) -> Result<MaterializedBlockView, Status> {
    let key = encode_height_key_ascending(BlockHeight::new(height));
    let payload = materialized_view_store
        .get_consumer(BLOCK_SUMMARY_COLUMN_FAMILY, &key)
        .map_err(|error| ExplorerError::internal(error.to_string()))?
        .ok_or_else(|| {
            ExplorerError::not_materialized(format!(
                "BlockSummary is not materialized for height {height}"
            ))
        })?;
    let record = BlockSummaryRecord::decode(payload.as_slice()).map_err(|error| {
        ExplorerError::internal(format!("BlockSummaryRecord decode failed: {error}"))
    })?;
    let summary = record
        .summary
        .ok_or_else(|| ExplorerError::internal("BlockSummaryRecord.summary missing"))?;
    Ok(MaterializedBlockView {
        summary,
        transaction_ids: record.transaction_ids,
    })
}

/// Sets `confirmations` and `is_canonical` on height-ascending `summaries`
/// from whether each row's block is `chain_epoch`'s block at that height.
///
/// A row on the epoch's chain vouches for its parent, so the walk from the
/// highest row down asks the wallet only about a row no vouched child
/// covers: the top row at or below the epoch tip, and one more row after
/// each gap or replaced block.
async fn annotate_summaries_at_epoch(
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    chain_epoch: &wallet::ChainEpoch,
    summaries: &mut [BlockSummary],
) -> Result<(), Status> {
    let epoch_tip = epoch_tip_height(chain_epoch)?;
    let mut vouched_parent: Option<BlockId> = None;
    for summary in summaries.iter_mut().rev() {
        let block = summary_block_id(summary)?;
        let on_epoch = match vouched_parent {
            Some(parent) if parent.height == block.height => parent == block,
            _ if block.height.value() > epoch_tip => false,
            _ => {
                epoch_block(
                    wallet_client,
                    chain_epoch,
                    block_selector::Selector::Height(block.height.value()),
                )
                .await?
                    == block
            }
        };
        vouched_parent = if on_epoch {
            summary_parent_block_id(summary)?
        } else {
            None
        };
        annotate_epoch_fields(summary, epoch_tip, on_epoch);
    }
    Ok(())
}

fn annotate_epoch_fields(summary: &mut BlockSummary, epoch_tip: u32, on_epoch: bool) {
    summary.is_canonical = on_epoch;
    summary.confirmations = if on_epoch {
        epoch_tip
            .saturating_sub(summary.block_height)
            .saturating_add(1)
    } else {
        0
    };
}

fn summary_block_id(summary: &BlockSummary) -> Result<BlockId, Status> {
    let hash = decode_rpc_block_hash_hex(&summary.block_hash).map_err(|error| {
        ExplorerError::internal(format!("BlockSummary.block_hash is invalid: {error}"))
    })?;
    Ok(BlockId::new(BlockHeight::new(summary.block_height), hash))
}

fn summary_parent_block_id(summary: &BlockSummary) -> Result<Option<BlockId>, Status> {
    let Some(parent_height) = summary.block_height.checked_sub(1) else {
        return Ok(None);
    };
    let hash = decode_rpc_block_hash_hex(&summary.previous_block_hash).map_err(|error| {
        ExplorerError::internal(format!(
            "BlockSummary.previous_block_hash is invalid: {error}"
        ))
    })?;
    Ok(Some(BlockId::new(BlockHeight::new(parent_height), hash)))
}

fn epoch_tip_height(chain_epoch: &wallet::ChainEpoch) -> Result<u32, Status> {
    chain_epoch
        .visible_tip
        .as_ref()
        .map(|visible_tip| visible_tip.height)
        .ok_or_else(|| {
            ExplorerError::internal("VisibleTipBlockResponse chain epoch visible_tip missing")
                .into()
        })
}
