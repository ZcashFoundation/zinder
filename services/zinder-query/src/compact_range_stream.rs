//! Native compact ranges bound to the chain view they open on.
//!
//! A range opens on one admitted serving pair, which fixes the header epoch.
//! A [`RangeBinding::OpeningView`] range, as `CompactBlocksInRange` streams,
//! then splits at that epoch's settled tip into settled heights, which ingest
//! never replaces, and a tail above them. Before the opening pair is
//! released, the stream records the hash it served at every requested tail
//! height. Each later read captures the current pair without retaining it:
//! settled blocks are the same in every later epoch, and a tail block is sent
//! only when it matches its recorded hash. Such a stream never holds a
//! serving pair while it waits for its client ([ADR-0003] decision 8).
//!
//! A [`RangeBinding::PinnedPair`] range, as `CompactNullifiersInRange`
//! streams, reads every page from the pair it opened on, so it answers its
//! epoch exactly until the publisher revokes reads on that pair.
//!
//! [ADR-0003]: https://github.com/ZcashFoundation/zinder/blob/main/docs/adrs/0003-epoch-bound-reads-and-storage-roles.md

use std::{future::Future, num::NonZeroU32, sync::Arc};

use tokio::sync::mpsc;
use tracing::Instrument as _;
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, ChainEpoch, ChainEpochId, CompactBlock,
    CompactBlockNullifiers, CompactPool, CompactTransactionNullifiers,
};
use zinder_proto::compat::lightwalletd::EncodedBlock;
use zinder_store::{
    EncodedCompactBlockOutput, EncodedCompactBlockPayload, EncodedCompactBlockRangeRequest,
    HeightOrder, ShieldedProjectionSelection,
};

use crate::{
    COMPACT_BLOCK_STREAM_CHANNEL_CAPACITY, CompactBlockStream, QueryError, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair, grpc::CompactBlockStreamSlot, serving_read,
    u32_to_usize, validate_block_range,
};

/// One compact range a caller asks [`open`] to stream.
pub(crate) struct CompactRangeRequest {
    /// Operation the request is recorded under.
    pub(crate) operation: &'static str,
    /// Heights, order, and per-read byte budget.
    pub(crate) read: CompactRangeRead,
    /// How many heights the request may name and which pair answers each
    /// later page.
    pub(crate) binding: RangeBinding,
    /// Epoch the range must open on, or `None` for the current one.
    pub(crate) at_epoch_id: Option<ChainEpochId>,
}

/// How a compact range reads the pages after its first one, and how many
/// heights it may name.
#[derive(Clone, Copy)]
pub(crate) enum RangeBinding {
    /// At most this many heights, refused with
    /// [`QueryError::BlockRangeTooLarge`] beyond it, every page read from
    /// the pair the range opened on.
    PinnedPair(NonZeroU32),
    /// Any width that retained history and the visible tip allow, later
    /// pages read from the current pair and checked against the opening
    /// view.
    OpeningView,
}

impl RangeBinding {
    fn validate(self, range: BlockHeightRange) -> Result<(), QueryError> {
        match self {
            Self::PinnedPair(max_blocks) => validate_block_range(range, max_blocks),
            Self::OpeningView if range.start > range.end => Err(QueryError::InvalidBlockRange {
                start_height: range.start,
                end_height: range.end,
            }),
            Self::OpeningView => Ok(()),
        }
    }
}

/// What a range keeps after its first page to read the rest.
enum Opened {
    /// The pair the range opened on, which answers every later page.
    Pair(Arc<WalletServingReadPair>),
    /// The opening view the current pair must match.
    View(OpeningView),
}

#[derive(Clone, Copy)]
pub(crate) struct CompactRangeRead {
    range: BlockHeightRange,
    order: HeightOrder,
    max_bytes: usize,
    use_current_snapshot: bool,
}

impl CompactRangeRead {
    pub(crate) const fn new(range: BlockHeightRange, order: HeightOrder, max_bytes: usize) -> Self {
        Self {
            range,
            order,
            max_bytes,
            use_current_snapshot: false,
        }
    }

    const fn with_current_snapshot(self, use_current_snapshot: bool) -> Self {
        Self {
            use_current_snapshot,
            ..self
        }
    }

    fn after(self, last: BlockHeight) -> Option<Self> {
        let range = match self.order {
            HeightOrder::Ascending if last < self.range.end => {
                BlockHeightRange::inclusive(last.next()?, self.range.end)
            }
            HeightOrder::Descending if last > self.range.start => {
                BlockHeightRange::inclusive(self.range.start, BlockHeight::new(last.value() - 1))
            }
            HeightOrder::Ascending | HeightOrder::Descending => return None,
        };
        Some(Self { range, ..self })
    }

    /// Returns the heights of this read on the side of `settled_tip` that
    /// its order visits first, and which side that is.
    fn first_part(self, settled_tip: BlockHeight) -> (Self, RangePart) {
        let BlockHeightRange { start, end } = self.range;
        let (range, part) = match self.order {
            HeightOrder::Ascending if start <= settled_tip => (
                BlockHeightRange::inclusive(start, end.min(settled_tip)),
                RangePart::Settled,
            ),
            HeightOrder::Descending if end > settled_tip => (
                BlockHeightRange::inclusive(
                    start.max(BlockHeight::new(settled_tip.value() + 1)),
                    end,
                ),
                RangePart::Tail,
            ),
            HeightOrder::Ascending => (self.range, RangePart::Tail),
            HeightOrder::Descending => (self.range, RangePart::Settled),
        };
        (Self { range, ..self }, part)
    }
}

/// Which side of the opening view's settled tip a read covers.
#[derive(Clone, Copy, Eq, PartialEq)]
enum RangePart {
    /// At or below the settled tip, where blocks never change.
    Settled,
    /// Above the settled tip, where each block must match the opening view.
    Tail,
}

pub(crate) struct CompactRangePage<Block> {
    last_height: Option<BlockHeight>,
    blocks: Vec<Block>,
}

/// A block a compact range streams, named by its height and hash.
pub(crate) trait RangeBlock {
    /// Returns the block's height and hash.
    fn block_id(&self) -> BlockId;
}

impl RangeBlock for CompactBlock {
    fn block_id(&self) -> BlockId {
        BlockId::new(self.height(), self.block_hash())
    }
}

impl RangeBlock for CompactBlockNullifiers {
    fn block_id(&self) -> BlockId {
        BlockId::new(self.height, self.block_hash)
    }
}

/// What a range keeps of the view it opened on after releasing its pair.
#[derive(Clone)]
struct OpeningView {
    chain_epoch: ChainEpoch,
    /// Lowest requested height above the settled tip.
    tail_start: BlockHeight,
    /// Hash the opening pair served at each requested height from
    /// `tail_start`, at most one per block of the reorg window.
    tail_hashes: Arc<[BlockHash]>,
}

impl OpeningView {
    async fn capture(
        pair: &WalletServingReadPair,
        chain_epoch: ChainEpoch,
        range: BlockHeightRange,
    ) -> Result<Self, QueryError> {
        let tail_start = range.start.max(BlockHeight::new(
            chain_epoch.settled_tip_height.value().saturating_add(1),
        ));
        let tail_hashes = if tail_start <= range.end {
            pair.canonical()
                .block_hashes_in_range(BlockHeightRange::inclusive(tail_start, range.end))
                .await
                .map_err(QueryError::canonical_read)?
        } else {
            Vec::new()
        };
        Ok(Self {
            chain_epoch,
            tail_start,
            tail_hashes: tail_hashes.into(),
        })
    }

    const fn settled_tip(&self) -> BlockHeight {
        self.chain_epoch.settled_tip_height
    }

    /// The error that ends a range this view can no longer answer,
    /// reporting the view's settled tip as the cutoff.
    const fn tail_changed(&self) -> QueryError {
        QueryError::CompactRangeEpochUnavailable {
            chain_epoch_id: self.chain_epoch.id,
            settled_tip: BlockId::new(
                self.chain_epoch.settled_tip_height,
                self.chain_epoch.settled_tip_hash,
            ),
        }
    }

    /// Refuses a pair that cannot answer `read` for this view.
    ///
    /// Settlement never moves backward, so a pair whose settled tip is at
    /// least this view's holds the same settled blocks. A pair whose visible
    /// tip is below a requested tail height no longer holds the block this
    /// view served there.
    fn admit(
        &self,
        pair: &WalletServingReadPair,
        read: CompactRangeRead,
        part: RangePart,
    ) -> Result<(), QueryError> {
        let current = pair.chain_epoch();
        let answers = current.network == self.chain_epoch.network
            && match part {
                RangePart::Settled => current.settled_tip_height >= self.settled_tip(),
                RangePart::Tail => current.visible_tip_height >= read.range.end,
            };
        if answers {
            Ok(())
        } else {
            Err(self.tail_changed())
        }
    }

    /// Checks each tail block against the hash this view served at its
    /// height.
    fn verify_tail<Block: RangeBlock>(&self, blocks: &[Block]) -> Result<(), QueryError> {
        let opened = |height: BlockHeight| {
            let offset = height.value().checked_sub(self.tail_start.value())?;
            self.tail_hashes.get(u32_to_usize(offset)).copied()
        };
        if blocks
            .iter()
            .map(RangeBlock::block_id)
            .all(|block| opened(block.height) == Some(block.hash))
        {
            Ok(())
        } else {
            Err(self.tail_changed())
        }
    }
}

pub(crate) async fn open<Block, Read, PageFuture>(
    slot: WalletServingPairSlot,
    request: CompactRangeRequest,
    read_page: Read,
) -> Result<CompactBlockStream<Block>, QueryError>
where
    Block: RangeBlock + Send + 'static,
    Read: Fn(Arc<WalletServingReadPair>, CompactRangeRead) -> PageFuture
        + Copy
        + Send
        + Sync
        + 'static,
    PageFuture: Future<Output = Result<CompactRangePage<Block>, QueryError>> + Send,
{
    let CompactRangeRequest {
        operation,
        read: first,
        binding,
        at_epoch_id,
    } = request;
    let requested_blocks = Some(first.range.into_iter().len());
    let stream_slot = CompactBlockStreamSlot::current();
    serving_read::record(operation, requested_blocks, async {
        binding.validate(first.range)?;
        let first_read_slot = stream_slot.clone();
        let first_pair_slot = slot.clone();
        // Keep admission until the first storage read ends even if the RPC
        // opening the stream is cancelled.
        let first_read = tokio::spawn(
            async move {
                let _stream_slot = first_read_slot;
                let pin = serving_read::SlotPin::new(&first_pair_slot, at_epoch_id);
                let unpinned_opening =
                    matches!(binding, RangeBinding::OpeningView) && at_epoch_id.is_none();
                serving_read::read_at(pin, move |pair| async move {
                    let chain_epoch = WalletServingQuery::<()>::chain_epoch(&pair, at_epoch_id)?;
                    let first_read = first.with_current_snapshot(unpinned_opening);
                    let page = read_page(Arc::clone(&pair), first_read).await?;
                    let opened = match binding {
                        RangeBinding::PinnedPair(_) => Opened::Pair(pair),
                        RangeBinding::OpeningView => Opened::View(
                            OpeningView::capture(&pair, chain_epoch, first.range).await?,
                        ),
                    };
                    Ok((chain_epoch, page, opened))
                })
                .await
            }
            .in_current_span(),
        );
        let (chain_epoch, page, opened) =
            first_read
                .await
                .map_err(|error| QueryError::BlockingTaskFailed {
                    reason: error.to_string(),
                })??;
        let (blocks, receiver) = mpsc::channel(COMPACT_BLOCK_STREAM_CHANNEL_CAPACITY);
        tokio::spawn(
            async move {
                let _stream_slot = stream_slot;
                match opened {
                    Opened::Pair(pair) => {
                        PinnedContinuation {
                            slot,
                            pair,
                            read_page,
                        }
                        .drive(first, page, blocks)
                        .await;
                    }
                    Opened::View(opening) => {
                        Continuation {
                            slot,
                            opening,
                            unpinned: at_epoch_id.is_none(),
                            read_page,
                        }
                        .drive(first, page, blocks)
                        .await;
                    }
                }
            }
            .in_current_span(),
        );
        Ok(CompactBlockStream {
            chain_epoch,
            blocks: receiver,
        })
    })
    .await
}

/// Reads the rest of a pinned range from the pair it opened on.
struct PinnedContinuation<Read> {
    slot: WalletServingPairSlot,
    pair: Arc<WalletServingReadPair>,
    read_page: Read,
}

impl<Read> PinnedContinuation<Read> {
    async fn drive<Block, PageFuture>(
        self,
        mut read: CompactRangeRead,
        mut page: CompactRangePage<Block>,
        blocks: mpsc::Sender<Result<Block, QueryError>>,
    ) where
        Block: Send + 'static,
        Read: Fn(Arc<WalletServingReadPair>, CompactRangeRead) -> PageFuture + Copy + Send + Sync,
        PageFuture: Future<Output = Result<CompactRangePage<Block>, QueryError>> + Send,
    {
        let Self {
            slot,
            mut pair,
            read_page,
        } = self;
        let chain_epoch_id = pair.canonical_fence().chain_epoch_id();
        loop {
            let next = page.last_height.and_then(|last| read.after(last));
            let sent = tokio::select! {
                biased;
                () = pair.reads_revoked() => return fail_revoked_pair(pair, &blocks).await,
                sent = send_page(&blocks, page.blocks) => sent,
            };
            let Some(next) = next.filter(|_| sent) else {
                return;
            };
            if pair.are_reads_revoked() {
                return fail_revoked_pair(pair, &blocks).await;
            }
            read = next;
            let next_page = serving_read::read_pair(
                &slot,
                pair,
                Some(chain_epoch_id),
                move |pair| async move {
                    let page = read_page(Arc::clone(&pair), read).await?;
                    Ok((pair, page))
                },
            )
            .await;
            match next_page {
                Ok((read_pair, read_page)) => {
                    pair = read_pair;
                    page = read_page;
                }
                Err(error) => {
                    let _ = blocks.send(Err(error)).await;
                    return;
                }
            }
        }
    }
}

async fn fail_revoked_pair<Block>(
    pair: Arc<WalletServingReadPair>,
    blocks: &mpsc::Sender<Result<Block, QueryError>>,
) {
    let error = pair.revoked_read_error();
    drop(pair);
    let _ = blocks.send(Err(error)).await;
}

/// Reads the rest of an opening-view range from the current pair.
struct Continuation<Read> {
    slot: WalletServingPairSlot,
    opening: OpeningView,
    unpinned: bool,
    read_page: Read,
}

impl<Read> Continuation<Read> {
    async fn drive<Block, PageFuture>(
        self,
        mut remaining: CompactRangeRead,
        mut page: CompactRangePage<Block>,
        blocks: mpsc::Sender<Result<Block, QueryError>>,
    ) where
        Block: RangeBlock + Send + 'static,
        Read: Fn(Arc<WalletServingReadPair>, CompactRangeRead) -> PageFuture + Copy + Send + Sync,
        PageFuture: Future<Output = Result<CompactRangePage<Block>, QueryError>> + Send,
    {
        loop {
            let next = page.last_height.and_then(|last| remaining.after(last));
            if !send_page(&blocks, page.blocks).await {
                return;
            }
            let Some(next) = next else {
                return;
            };
            remaining = next;
            page = match self.read(remaining).await {
                Ok(page) => page,
                Err(error) => {
                    let _ = blocks.send(Err(error)).await;
                    return;
                }
            };
        }
    }

    /// Reads the next page of `remaining` from the current pair, which it
    /// holds only for that read.
    async fn read<Block, PageFuture>(
        &self,
        remaining: CompactRangeRead,
    ) -> Result<CompactRangePage<Block>, QueryError>
    where
        Block: RangeBlock + Send,
        Read: Fn(Arc<WalletServingReadPair>, CompactRangeRead) -> PageFuture + Copy + Send + Sync,
        PageFuture: Future<Output = Result<CompactRangePage<Block>, QueryError>> + Send,
    {
        let (read, part) = remaining.first_part(self.opening.settled_tip());
        let read = read.with_current_snapshot(self.unpinned && part == RangePart::Settled);
        let opening = self.opening.clone();
        let read_page = self.read_page;
        let pair = self.slot.capture_ephemeral();
        serving_read::read_ephemeral_pair(&self.slot, pair, move |pair| async move {
            opening.admit(&pair, read, part)?;
            let page = read_page(pair, read).await?;
            if part == RangePart::Tail {
                opening.verify_tail(&page.blocks)?;
            }
            Ok(page)
        })
        .await
    }
}

async fn send_page<Block>(
    sender: &mpsc::Sender<Result<Block, QueryError>>,
    blocks: Vec<Block>,
) -> bool {
    for block in blocks {
        if sender.send(Ok(block)).await.is_err() {
            return false;
        }
    }
    true
}

pub(crate) async fn read_blocks(
    pair: Arc<WalletServingReadPair>,
    read: CompactRangeRead,
) -> Result<CompactRangePage<CompactBlock>, QueryError> {
    let mut blocks = if read.use_current_snapshot {
        pair.canonical()
            .compact_blocks_in_range_up_to_current(read.range, read.order, read.max_bytes)
            .await
            .map_err(QueryError::canonical_read)?
    } else {
        pair.canonical()
            .compact_blocks_in_range_up_to(read.range, read.order, read.max_bytes)
            .await
            .map_err(QueryError::canonical_read)?
    };
    if read.order == HeightOrder::Descending {
        blocks.reverse();
    }
    let last_height = blocks.last().map(CompactBlock::height);
    Ok(CompactRangePage {
        last_height,
        blocks,
    })
}

pub(crate) fn nullifier_selection(pools: &[CompactPool]) -> ShieldedProjectionSelection {
    if pools.is_empty() {
        return ShieldedProjectionSelection::DEFAULT_NULLIFIERS;
    }
    ShieldedProjectionSelection::new(
        pools.contains(&CompactPool::Sapling),
        pools.contains(&CompactPool::Orchard),
        pools.contains(&CompactPool::Ironwood),
        true,
    )
}

pub(crate) async fn read_nullifiers(
    pair: Arc<WalletServingReadPair>,
    read: CompactRangeRead,
    selection: ShieldedProjectionSelection,
) -> Result<CompactRangePage<CompactBlockNullifiers>, QueryError> {
    let request = EncodedCompactBlockRangeRequest {
        range: read.range,
        order: read.order,
        selection,
        output: EncodedCompactBlockOutput::Blocks,
        max_bytes: read.max_bytes,
        enforce_wire_fee_limit: false,
        include_transparent: false,
        include_pq_transparent: false,
    };
    let encoded = if read.use_current_snapshot {
        pair.canonical()
            .encoded_compact_block_range_up_to_current(request, None)
            .await
            .map_err(QueryError::canonical_read)?
    } else {
        pair.canonical()
            .encoded_compact_block_range_up_to(request, None)
            .await
            .map_err(QueryError::canonical_read)?
    };
    let Some(encoded) = encoded else {
        let page = read_blocks(pair, read).await?;
        return Ok(CompactRangePage {
            last_height: page.last_height,
            blocks: page
                .blocks
                .into_iter()
                .map(|block| project_nullifiers(block, selection))
                .collect(),
        });
    };
    let EncodedCompactBlockPayload::Blocks(blocks) = encoded.payload else {
        return Err(QueryError::CompactBlockPayloadMalformed {
            height: encoded.first_link.height,
            reason: "a nullifier block read returned batched frames".to_owned(),
        });
    };
    Ok(CompactRangePage {
        blocks: decode_nullifier_page(blocks, encoded.covered, read.order)?,
        last_height: Some(encoded.last_link.height),
    })
}

fn decode_nullifier_page(
    blocks: Vec<EncodedBlock>,
    covered: BlockHeightRange,
    order: HeightOrder,
) -> Result<Vec<CompactBlockNullifiers>, QueryError> {
    let heights = covered.into_iter();
    let first = match order {
        HeightOrder::Ascending => covered.start,
        HeightOrder::Descending => covered.end,
    };
    if blocks.len() != heights.len() {
        return Err(QueryError::CompactBlockPayloadMalformed {
            height: first,
            reason: "nullifier page length does not match its covered heights".to_owned(),
        });
    }
    blocks
        .into_iter()
        .zip(heights)
        .map(|(block, height)| {
            let height = match order {
                HeightOrder::Ascending => height,
                HeightOrder::Descending => {
                    BlockHeight::new(covered.end.value() - (height.value() - covered.start.value()))
                }
            };
            zinder_proto::wire::decode_projected_block_nullifiers(&block.payload()).map_err(
                |error| QueryError::CompactBlockPayloadMalformed {
                    height,
                    reason: error.to_string(),
                },
            )
        })
        .collect()
}

fn project_nullifiers(
    block: CompactBlock,
    selection: ShieldedProjectionSelection,
) -> CompactBlockNullifiers {
    let block = block.into_parts();
    let transactions = block
        .transactions
        .into_iter()
        .filter_map(|tx| {
            let sapling_nullifiers: Vec<_> = tx
                .data
                .sapling_spends
                .into_iter()
                .filter(|_| selection.sapling)
                .map(|spend| spend.nullifier)
                .collect();
            let orchard_nullifiers: Vec<_> = tx
                .data
                .orchard_actions
                .into_iter()
                .filter(|_| selection.orchard)
                .map(|action| action.nullifier)
                .collect();
            let ironwood_nullifiers: Vec<_> = tx
                .data
                .ironwood_actions
                .into_iter()
                .filter(|_| selection.ironwood)
                .map(|action| action.nullifier)
                .collect();
            if sapling_nullifiers.is_empty()
                && orchard_nullifiers.is_empty()
                && ironwood_nullifiers.is_empty()
            {
                return None;
            }
            Some(CompactTransactionNullifiers {
                index: tx.index,
                transaction_id: tx.transaction_id,
                sapling_nullifiers,
                orchard_nullifiers,
                ironwood_nullifiers,
            })
        })
        .collect();
    CompactBlockNullifiers {
        height: block.block_id.height,
        block_hash: block.block_id.hash,
        previous_block_hash: block.previous_block_hash,
        time: block.time,
        transactions,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_proto::compat::lightwalletd::CompactBlock;

    #[test]
    fn malformed_nullifier_page_reports_the_second_block_height() -> eyre::Result<()> {
        let range = BlockHeightRange::inclusive(BlockHeight::new(10), BlockHeight::new(13));
        for (order, heights) in [
            (HeightOrder::Ascending, [10, 11, 12, 13]),
            (HeightOrder::Descending, [13, 12, 11, 10]),
        ] {
            let blocks = heights
                .iter()
                .enumerate()
                .map(|(offset, &height)| {
                    EncodedBlock::encode(&CompactBlock {
                        height,
                        hash: vec![1; if offset == 1 { 31 } else { 32 }],
                        prev_hash: vec![2; 32],
                        ..CompactBlock::default()
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let decoded = decode_nullifier_page(blocks, range, order);
            assert!(matches!(
                decoded,
                Err(QueryError::CompactBlockPayloadMalformed { height, .. })
                    if u64::from(height.value()) == heights[1]
            ));
        }
        Ok(())
    }
}
