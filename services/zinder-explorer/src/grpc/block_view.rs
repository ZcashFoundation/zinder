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
use zinder_materialized_views::MaterializedViewRead;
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
        .map_err(ExplorerError::from)?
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
        epoch_tip_block(&chain_epoch)?.height.value(),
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
        .map_err(ExplorerError::from)?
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
    let epoch_tip = epoch_tip_block(chain_epoch)?;
    let mut epoch_blocks = WalletEpochBlocks::new(wallet_client, chain_epoch);
    annotate_summaries(summaries, epoch_tip, &mut epoch_blocks).await
}

/// Sets `confirmations` and `is_canonical` on height-ascending `summaries`
/// from whether each row's block is the block `epoch_blocks` reports at that
/// height on the chain ending at `epoch_tip`.
pub(super) async fn annotate_summaries(
    summaries: &mut [BlockSummary],
    epoch_tip: BlockId,
    epoch_blocks: &mut impl EpochBlocks,
) -> Result<(), Status> {
    let on_epoch = rows_on_epoch(summaries, epoch_tip, epoch_blocks).await?;
    for (summary, on_epoch) in summaries.iter_mut().zip(on_epoch) {
        annotate_epoch_fields(summary, epoch_tip.height.value(), on_epoch);
    }
    Ok(())
}

/// The epoch's block at a height, which the annotation asks for only about
/// rows that local hash links leave undecided.
pub(super) trait EpochBlocks {
    async fn at_height(&mut self, height: u32) -> Result<BlockId, Status>;
}

/// [`EpochBlocks`] answered by `WalletQuery.BlockIdBySelector`.
pub(super) struct WalletEpochBlocks<'a> {
    wallet_client: &'a mut WalletQueryClient<AuthenticatedChannel>,
    chain_epoch: &'a wallet::ChainEpoch,
}

impl<'a> WalletEpochBlocks<'a> {
    /// Answers with `chain_epoch`'s blocks through `wallet_client`.
    pub(super) const fn new(
        wallet_client: &'a mut WalletQueryClient<AuthenticatedChannel>,
        chain_epoch: &'a wallet::ChainEpoch,
    ) -> Self {
        Self {
            wallet_client,
            chain_epoch,
        }
    }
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
/// costs one lookup for its top row, or none when the row is the epoch's tip
/// or the run above vouches for it, plus a search for the fork point when the
/// top row is off the chain. Rows above `epoch_tip` cost nothing.
async fn rows_on_epoch(
    summaries: &[BlockSummary],
    epoch_tip: BlockId,
    epoch_blocks: &mut impl EpochBlocks,
) -> Result<Vec<bool>, Status> {
    let mut on_epoch = vec![false; summaries.len()];
    let rows = summaries
        .iter()
        .take_while(|summary| summary.block_height <= epoch_tip.height.value())
        .map(|summary| {
            Ok(RowBlock {
                block: summary_block_id(summary)?,
                parent: summary_parent_block_id(summary)?,
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let mut vouched_parent = Some(epoch_tip);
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

/// Rows below an off-chain top row that the fork-point search checks one by
/// one, the common reorg depths, before it widens its steps.
const SHALLOW_REORG_DEPTH: usize = 3;

/// Returns how many rows of the linked `run`, counted from its lowest, are on
/// the epoch's chain.
///
/// When the top row is off the chain, the search probes the
/// [`SHALLOW_REORG_DEPTH`] rows below it one at a time, then rows at offsets
/// that double, until it finds a row on the chain. It then bisects only the
/// rows between that row and the lowest row found off the chain. A reorg of
/// depth `d` up to [`SHALLOW_REORG_DEPTH`] costs at most `d + 1` lookups, and
/// a deeper one about two per doubling of its depth.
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
        _ => row_on_epoch(top, epoch_blocks).await?,
    };
    if top_on_epoch {
        return Ok(run.len());
    }
    let top_index = below_top.len();
    let mut lowest_off = top_index;
    let mut offset = 1_usize;
    while lowest_off > 0 {
        let probe = top_index.saturating_sub(offset);
        if row_on_epoch(&run[probe], epoch_blocks).await? {
            let (mut low, mut high) = (probe + 1, lowest_off);
            while low < high {
                let mid = low + (high - low) / 2;
                if row_on_epoch(&run[mid], epoch_blocks).await? {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            return Ok(low);
        }
        lowest_off = probe;
        offset = if offset < SHALLOW_REORG_DEPTH {
            offset + 1
        } else {
            offset.saturating_mul(2).saturating_add(1)
        };
    }
    Ok(0)
}

async fn row_on_epoch(row: &RowBlock, epoch_blocks: &mut impl EpochBlocks) -> Result<bool, Status> {
    Ok(epoch_blocks.at_height(row.block.height.value()).await? == row.block)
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

pub(super) fn epoch_tip_block(chain_epoch: &wallet::ChainEpoch) -> Result<BlockId, Status> {
    let visible_tip = chain_epoch.visible_tip.as_ref().ok_or_else(|| {
        ExplorerError::internal("VisibleTipBlockResponse chain epoch visible_tip missing")
    })?;
    let hash = decode_rpc_block_hash_hex(&visible_tip.hash).map_err(|error| {
        ExplorerError::internal(format!(
            "VisibleTipBlockResponse chain epoch visible_tip hash is invalid: {error}"
        ))
    })?;
    Ok(BlockId::new(BlockHeight::new(visible_tip.height), hash))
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

    #[test]
    fn block_reads_report_a_rebuilding_secondary_as_unavailable()
    -> Result<(), Box<dyn std::error::Error>> {
        use tonic_types::StatusExt as _;
        use zinder_materialized_views::{
            MaterializedViewStoreError, MaterializedViewStoreOptions,
            REORG_INCIDENTS_COLUMN_FAMILY, REORG_INCIDENTS_SCHEMA,
        };
        use zinder_proto::v1::ops::ErrorReason;
        use zinder_store::RocksDbResourceBudget;

        let dir = tempfile::tempdir()?;
        let root = dir.path().join("views");
        let options = MaterializedViewStoreOptions {
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            ..Default::default()
        };
        drop(MaterializedViewStore::open(
            &root,
            MaterializedViewStoreOptions {
                consumers: &[REORG_INCIDENTS_SCHEMA],
                ..options
            },
        )?);
        let _writer = MaterializedViewStore::repair_explorer_views(&root, options)?;
        let reader = MaterializedViewStore::open_explorer_views_secondary(
            &root,
            dir.path().join("reader"),
            options,
        )?;
        assert!(
            reader
                .get_consumer(REORG_INCIDENTS_COLUMN_FAMILY, b"k")?
                .is_none()
        );
        let missing = reader
            .get_consumer("unregistered", b"k")
            .err()
            .ok_or("unexpected family")?;
        assert!(matches!(
            missing,
            MaterializedViewStoreError::ConsumerColumnFamilyMissing { .. }
        ));
        assert_eq!(
            Status::from(ExplorerError::from(missing)).code(),
            tonic::Code::Internal
        );
        for error in [
            read_materialized_block_records(&reader, 0, 1).err(),
            read_materialized_block_view(&reader, 0).err(),
        ] {
            let status = error.ok_or("pending block summary was readable")?;
            assert_eq!(status.code(), tonic::Code::Unavailable);
            assert_eq!(
                status
                    .get_error_details()
                    .error_info()
                    .map(|info| info.reason.as_str()),
                Some(ErrorReason::UpstreamUnreachable.as_str_name())
            );
            assert!(status.message().contains("being rebuilt"));
        }
        Ok(())
    }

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
            let on_epoch =
                rows_on_epoch(summaries, Self::block(self.epoch_tip, 0), &mut epoch_blocks).await?;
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

    /// A full range whose top `depth` rows a reorg replaced, read while the
    /// epoch's tip is one block above the view, so the top row costs a lookup.
    async fn full_range_lookups_at_reorg_depth(depth: u32) -> Result<usize, Status> {
        let start = 1_000;
        let end = start + MAX_BLOCK_SUMMARIES_PER_REQUEST - 1;
        let fork_height = end - depth;
        let tree = block_tree(end + 1, &[(1, fork_height)]);
        let summaries: Vec<_> = (start..=end)
            .map(|height| tree.summary(height, u8::from(height > fork_height)))
            .collect();
        let (on_epoch, lookups) = tree.annotate(&summaries).await?;
        assert_eq!(on_epoch, tree.reference(&summaries)?, "depth {depth}");
        Ok(lookups)
    }

    #[tokio::test]
    async fn shallow_reorg_lookups_grow_with_depth() -> Result<(), Status> {
        for depth in 1..=SHALLOW_REORG_DEPTH {
            let lookups = full_range_lookups_at_reorg_depth(
                u32::try_from(depth).map_err(|_| Status::internal("depth exceeds u32"))?,
            )
            .await?;
            assert!(lookups <= depth + 1, "depth {depth}: {lookups} lookups");
        }
        Ok(())
    }

    #[tokio::test]
    async fn deep_reorg_lookups_stay_logarithmic() -> Result<(), Status> {
        let bound = 1 + 2 * MAX_BLOCK_SUMMARIES_PER_REQUEST.ilog2() as usize;
        for depth in (4..=17).chain([31, 32, 33, 100, 511, 512, 513, 1_000, 1_022, 1_023]) {
            let lookups = full_range_lookups_at_reorg_depth(depth).await?;
            assert!(
                lookups <= bound,
                "depth {depth}: {lookups} lookups exceed {bound}"
            );
        }
        Ok(())
    }

    /// An unpinned read resolves the current epoch, so once the view reaches
    /// its tip and no reorg is pending, `VisibleTipBlock` is the read's only
    /// wallet call.
    #[tokio::test]
    async fn range_reaching_the_epoch_tip_without_a_reorg_makes_no_lookups() -> Result<(), Status> {
        let start = 1_000;
        let end = start + MAX_BLOCK_SUMMARIES_PER_REQUEST - 1;
        let tree = block_tree(end, &[]);
        let summaries: Vec<_> = (start..=end)
            .map(|height| tree.summary(height, 0))
            .collect();

        let (on_epoch, lookups) = tree.annotate(&summaries).await?;

        assert_eq!(on_epoch, tree.reference(&summaries)?);
        assert!(on_epoch.iter().all(|on_epoch| *on_epoch));
        assert_eq!(lookups, 0);
        Ok(())
    }

    #[tokio::test]
    async fn bounded_annotation_matches_the_row_by_row_answer() -> Result<(), Status> {
        let cases: [Case; 7] = [
            Case(
                "no reorg",
                block_tree(20, &[]),
                (10..=20).map(|height| (height, 0)).collect(),
                0,
            ),
            Case(
                "replaced suffix",
                block_tree(20, &[(1, 15)]),
                (10..=20)
                    .map(|height| (height, u8::from(height > 15)))
                    .collect(),
                6,
            ),
            Case(
                "replaced middle run with a gap",
                block_tree(30, &[(1, 13)]),
                (10..=30)
                    .filter(|height| *height != 18)
                    .map(|height| (height, u8::from((14..=17).contains(&height))))
                    .collect(),
                7,
            ),
            Case(
                "replaced middle run without a gap",
                block_tree(30, &[(1, 13)]),
                (10..=30)
                    .map(|height| (height, u8::from((14..=17).contains(&height))))
                    .collect(),
                6,
            ),
            Case(
                "rows above the tip",
                block_tree(15, &[]),
                (10..=20).map(|height| (height, 0)).collect(),
                0,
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
