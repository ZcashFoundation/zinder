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
async fn annotate_summaries_at_epoch(
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    chain_epoch: &wallet::ChainEpoch,
    summaries: &mut [BlockSummary],
) -> Result<(), Status> {
    let epoch_tip = epoch_tip_height(chain_epoch)?;
    let mut epoch_blocks = WalletEpochBlocks {
        wallet_client,
        chain_epoch,
    };
    let on_epoch = rows_on_epoch(summaries, epoch_tip, &mut epoch_blocks).await?;
    for (summary, on_epoch) in summaries.iter_mut().zip(on_epoch) {
        annotate_epoch_fields(summary, epoch_tip, on_epoch);
    }
    Ok(())
}

/// The epoch's block at a height, which the annotation asks for only about
/// rows that local hash links leave undecided.
trait EpochBlocks {
    async fn at_height(&mut self, height: u32) -> Result<BlockId, Status>;
}

/// [`EpochBlocks`] answered by `WalletQuery.BlockIdBySelector`.
struct WalletEpochBlocks<'a> {
    wallet_client: &'a mut WalletQueryClient<AuthenticatedChannel>,
    chain_epoch: &'a wallet::ChainEpoch,
}

impl EpochBlocks for WalletEpochBlocks<'_> {
    async fn at_height(&mut self, height: u32) -> Result<BlockId, Status> {
        epoch_block(
            self.wallet_client,
            self.chain_epoch,
            block_selector::Selector::Height(height),
        )
        .await
    }
}

/// One materialized row's block and the parent its header commits to.
struct RowBlock {
    block: BlockId,
    parent: Option<BlockId>,
}

/// Returns, for each height-ascending row, whether its block is the epoch's
/// block at that height, as `epoch_blocks` reports it.
///
/// Rows at consecutive heights whose `previous_block_hash` names the row
/// below form a linked run. A block hash commits to its parent, so when one
/// row of a run is on the epoch's chain, every row below it in the run is
/// too: each run is on the chain up to a fork point and off it above. A run
/// costs one lookup for its top row, or none when the run above vouches for
/// that row, plus a binary search for the fork point when the top row is off
/// the chain. Rows above `epoch_tip` cost nothing.
async fn rows_on_epoch(
    summaries: &[BlockSummary],
    epoch_tip: u32,
    epoch_blocks: &mut impl EpochBlocks,
) -> Result<Vec<bool>, Status> {
    let mut on_epoch = vec![false; summaries.len()];
    let rows = summaries
        .iter()
        .take_while(|summary| summary.block_height <= epoch_tip)
        .map(|summary| {
            Ok(RowBlock {
                block: summary_block_id(summary)?,
                parent: summary_parent_block_id(summary)?,
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let mut vouched_parent: Option<BlockId> = None;
    let mut run_end = rows.len();
    while let Some(top_index) = run_end.checked_sub(1) {
        let mut run_start = top_index;
        while let Some(below) = run_start.checked_sub(1)
            && rows[run_start].parent == Some(rows[below].block)
        {
            run_start = below;
        }
        let run = &rows[run_start..run_end];
        let on_chain_len = run_on_epoch_len(run, vouched_parent, epoch_blocks).await?;
        on_epoch[run_start..run_start + on_chain_len].fill(true);
        vouched_parent = if on_chain_len > 0 {
            rows[run_start].parent
        } else {
            None
        };
        run_end = run_start;
    }
    Ok(on_epoch)
}

/// Returns how many rows of the linked `run`, counted from its lowest, are on
/// the epoch's chain.
async fn run_on_epoch_len(
    run: &[RowBlock],
    vouched_parent: Option<BlockId>,
    epoch_blocks: &mut impl EpochBlocks,
) -> Result<usize, Status> {
    let Some((top, below_top)) = run.split_last() else {
        return Ok(0);
    };
    let top_on_epoch = match vouched_parent {
        Some(parent) if parent.height == top.block.height => parent == top.block,
        _ => epoch_blocks.at_height(top.block.height.value()).await? == top.block,
    };
    if top_on_epoch {
        return Ok(run.len());
    }
    let (mut low, mut high) = (0, below_top.len());
    while low < high {
        let mid = low + (high - low) / 2;
        let row = &below_top[mid];
        if epoch_blocks.at_height(row.block.height.value()).await? == row.block {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    Ok(low)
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

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use std::collections::BTreeMap;

    use zinder_core::BlockHash;
    use zinder_core::wire::encode_rpc_block_hash_hex;

    use super::*;

    /// A block tree where branch 0 is the epoch's chain and every other
    /// branch leaves it above its fork height.
    struct BlockTree {
        epoch_tip: u32,
        fork_heights: BTreeMap<u8, u32>,
    }

    impl BlockTree {
        fn block(height: u32, branch: u8) -> BlockId {
            let mut bytes = [0; 32];
            bytes[0] = branch;
            bytes[1..5].copy_from_slice(&height.to_le_bytes());
            BlockId::new(BlockHeight::new(height), BlockHash::from_bytes(bytes))
        }

        fn parent_branch(&self, height: u32, branch: u8) -> u8 {
            match self.fork_heights.get(&branch) {
                Some(fork_height) if height > fork_height.saturating_add(1) => branch,
                _ => 0,
            }
        }

        fn summary(&self, height: u32, branch: u8) -> BlockSummary {
            let previous_block_hash = height.checked_sub(1).map_or_else(String::new, |parent| {
                encode_rpc_block_hash_hex(
                    Self::block(parent, self.parent_branch(height, branch)).hash,
                )
            });
            BlockSummary {
                block_height: height,
                block_hash: encode_rpc_block_hash_hex(Self::block(height, branch).hash),
                previous_block_hash,
                ..Default::default()
            }
        }

        fn epoch_block_at(&self, height: u32) -> Result<BlockId, Status> {
            if height > self.epoch_tip {
                return Err(Status::internal(format!(
                    "lookup above the tip at {height}"
                )));
            }
            Ok(Self::block(height, 0))
        }

        /// The row-by-row answer: one lookup per row at or below the tip.
        fn reference(&self, summaries: &[BlockSummary]) -> Result<Vec<bool>, Status> {
            summaries
                .iter()
                .map(|summary| {
                    if summary.block_height > self.epoch_tip {
                        return Ok(false);
                    }
                    Ok(self.epoch_block_at(summary.block_height)? == summary_block_id(summary)?)
                })
                .collect()
        }

        /// Returns the bounded answer and the number of lookups it made.
        async fn annotate(&self, summaries: &[BlockSummary]) -> Result<(Vec<bool>, usize), Status> {
            let mut epoch_blocks = CountingEpochBlocks {
                tree: self,
                lookups: 0,
            };
            let on_epoch = rows_on_epoch(summaries, self.epoch_tip, &mut epoch_blocks).await?;
            Ok((on_epoch, epoch_blocks.lookups))
        }
    }

    struct CountingEpochBlocks<'a> {
        tree: &'a BlockTree,
        lookups: usize,
    }

    impl EpochBlocks for CountingEpochBlocks<'_> {
        fn at_height(&mut self, height: u32) -> impl Future<Output = Result<BlockId, Status>> {
            self.lookups = self.lookups.saturating_add(1);
            std::future::ready(self.tree.epoch_block_at(height))
        }
    }

    /// A named view over a block tree and the most lookups it may cost.
    struct Case(&'static str, BlockTree, Vec<(u32, u8)>, usize);

    fn block_tree(epoch_tip: u32, fork_heights: &[(u8, u32)]) -> BlockTree {
        BlockTree {
            epoch_tip,
            fork_heights: fork_heights.iter().copied().collect(),
        }
    }

    #[tokio::test]
    async fn full_range_across_a_deep_reorg_makes_logarithmic_lookups() -> Result<(), Status> {
        let start = 1_000;
        let end = start + MAX_BLOCK_SUMMARIES_PER_REQUEST - 1;
        let tree = block_tree(end, &[(1, start)]);
        let summaries: Vec<_> = (start..=end)
            .map(|height| tree.summary(height, u8::from(height > start)))
            .collect();

        let (on_epoch, lookups) = tree.annotate(&summaries).await?;

        assert_eq!(on_epoch, tree.reference(&summaries)?);
        assert_eq!(on_epoch.iter().filter(|on_epoch| **on_epoch).count(), 1);
        let bound = 1 + MAX_BLOCK_SUMMARIES_PER_REQUEST.ilog2() as usize;
        assert!(lookups <= bound, "{lookups} lookups exceed {bound}");
        Ok(())
    }

    #[tokio::test]
    async fn bounded_annotation_matches_the_row_by_row_answer() -> Result<(), Status> {
        let cases: [Case; 7] = [
            Case(
                "no reorg",
                block_tree(20, &[]),
                (10..=20).map(|height| (height, 0)).collect(),
                1,
            ),
            Case(
                "replaced suffix",
                block_tree(20, &[(1, 15)]),
                (10..=20)
                    .map(|height| (height, u8::from(height > 15)))
                    .collect(),
                5,
            ),
            Case(
                "replaced middle run with a gap",
                block_tree(30, &[(1, 13)]),
                (10..=30)
                    .filter(|height| *height != 18)
                    .map(|height| (height, u8::from((14..=17).contains(&height))))
                    .collect(),
                5,
            ),
            Case(
                "replaced middle run without a gap",
                block_tree(30, &[(1, 13)]),
                (10..=30)
                    .map(|height| (height, u8::from((14..=17).contains(&height))))
                    .collect(),
                4,
            ),
            Case(
                "rows above the tip",
                block_tree(15, &[]),
                (10..=20).map(|height| (height, 0)).collect(),
                1,
            ),
            Case(
                "single row on the epoch",
                block_tree(20, &[]),
                vec![(12, 0)],
                1,
            ),
            Case(
                "single row off the epoch",
                block_tree(20, &[(1, 11)]),
                vec![(12, 1)],
                1,
            ),
        ];
        for Case(name, tree, rows, max_lookups) in cases {
            let summaries: Vec<_> = rows
                .iter()
                .map(|(height, branch)| tree.summary(*height, *branch))
                .collect();
            let (on_epoch, lookups) = tree.annotate(&summaries).await?;
            assert_eq!(on_epoch, tree.reference(&summaries)?, "{name}");
            assert!(lookups <= max_lookups, "{name}: {lookups} lookups");
        }
        Ok(())
    }

    #[tokio::test]
    async fn bounded_annotation_matches_the_row_by_row_answer_on_generated_views()
    -> Result<(), Status> {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = |bound: u32| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            u32::try_from(state % u64::from(bound)).unwrap_or_default()
        };
        for _ in 0..2_000 {
            let epoch_tip = next(40);
            let fork_heights: Vec<(u8, u32)> = (1..=3).map(|branch| (branch, next(40))).collect();
            let tree = block_tree(epoch_tip, &fork_heights);
            let start = next(6);
            let end = start + next(40);
            let mut summaries = Vec::new();
            for height in start..=end {
                let choice = next(6);
                if choice == 0 {
                    continue;
                }
                let branch = u8::try_from(choice % 4).unwrap_or_default();
                let branch = match tree.fork_heights.get(&branch) {
                    Some(fork_height) if height <= *fork_height => 0,
                    _ => branch,
                };
                summaries.push(tree.summary(height, branch));
            }
            let (on_epoch, _) = tree.annotate(&summaries).await?;
            assert_eq!(on_epoch, tree.reference(&summaries)?);
        }
        Ok(())
    }
}
