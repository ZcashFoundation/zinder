//! Height and parent links shared by decoded and encoded compact block pages.

use zinder_core::{BlockHeight, BlockHeightRange, CompactBlock};
use zinder_store::{ArtifactFamily, EncodedCompactBlockLink, HeightOrder};

use crate::PostgresStoreError;

/// Returns the end of `range` that a read in `order` visits first.
pub(crate) const fn leading_height(order: HeightOrder, range: BlockHeightRange) -> BlockHeight {
    match order {
        HeightOrder::Ascending => range.start,
        HeightOrder::Descending => range.end,
    }
}

/// Tracks the next height and parent link across settled and live blocks.
pub(crate) struct RangeContinuity {
    range: BlockHeightRange,
    order: HeightOrder,
    // A concurrent seal may move the boundary when the suffix is planned.
    // The last link still belongs to this page and must survive the change.
    pub(crate) settled_read_end: BlockHeight,
    last: Option<EncodedCompactBlockLink>,
}

impl RangeContinuity {
    pub(crate) const fn new(
        range: BlockHeightRange,
        order: HeightOrder,
        settled_read_end: BlockHeight,
    ) -> Self {
        Self {
            range,
            order,
            settled_read_end,
            last: None,
        }
    }

    pub(crate) const fn last(&self) -> Option<EncodedCompactBlockLink> {
        self.last
    }

    /// Returns the height the read keeps next, or `None` after the far end.
    pub(crate) fn expected(&self) -> Option<BlockHeight> {
        let Some(last) = self.last else {
            return Some(leading_height(self.order, self.range));
        };
        match self.order {
            HeightOrder::Ascending => last.height.next().filter(|next| *next <= self.range.end),
            HeightOrder::Descending => last
                .height
                .value()
                .checked_sub(1)
                .map(BlockHeight::new)
                .filter(|previous| *previous >= self.range.start),
        }
    }

    // A settled height without a descriptor means the catalog lost part of
    // a sealed run. A missing live row follows the RocksDB publication rule.
    fn missing(&self, height: BlockHeight) -> PostgresStoreError {
        if height <= self.settled_read_end {
            PostgresStoreError::corrupt(
                ArtifactFamily::CompactBlock,
                format!(
                    "settled compact block {} is in no settled segment below the sealed tip",
                    height.value()
                ),
            )
        } else {
            missing_live_compact_block(height)
        }
    }

    pub(crate) fn require_next(&self, height: BlockHeight) -> Result<(), PostgresStoreError> {
        let Some(expected) = self.expected() else {
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::CompactBlock,
                format!(
                    "compact block at height {} lies past the requested range",
                    height.value()
                ),
            ));
        };
        let skipped = match self.order {
            HeightOrder::Ascending => height > expected,
            HeightOrder::Descending => height < expected,
        };
        if height == expected {
            Ok(())
        } else if skipped {
            Err(self.missing(expected))
        } else {
            Err(PostgresStoreError::corrupt(
                ArtifactFamily::CompactBlock,
                format!(
                    "compact block at height {} repeats a height the range read kept",
                    height.value()
                ),
            ))
        }
    }

    /// Keeps the run from `first` through `last`, in request order, once
    /// `first` extends the blocks kept so far.
    pub(crate) fn push(
        &mut self,
        first: EncodedCompactBlockLink,
        last: EncodedCompactBlockLink,
    ) -> Result<(), PostgresStoreError> {
        let linked = match (self.last, self.order) {
            (None, HeightOrder::Ascending | HeightOrder::Descending) => {
                first.height == leading_height(self.order, self.range)
            }
            (Some(previous), HeightOrder::Ascending) => {
                previous.height.next() == Some(first.height)
                    && first.previous_block_hash == previous.block_hash
            }
            (Some(previous), HeightOrder::Descending) => {
                first.height.next() == Some(previous.height)
                    && previous.previous_block_hash == first.block_hash
            }
        };
        if !linked {
            let previous = self.last.map_or_else(
                || leading_height(self.order, self.range),
                |previous| previous.height,
            );
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::CompactBlock,
                format!(
                    "compact block linkage mismatch between heights {} and {}",
                    previous.value(),
                    first.height.value()
                ),
            ));
        }
        self.last = Some(last);
        Ok(())
    }

    /// Fails unless the kept blocks reach the far end of the range, naming the
    /// first height missing from the store.
    pub(crate) fn require_complete(&self) -> Result<(), PostgresStoreError> {
        self.expected()
            .map_or(Ok(()), |height| Err(self.missing(height)))
    }
}

/// Returns the height, hash, and parent hash of `block`.
pub(crate) fn compact_block_link(block: &CompactBlock) -> EncodedCompactBlockLink {
    EncodedCompactBlockLink {
        height: block.height(),
        block_hash: block.block_hash(),
        previous_block_hash: block.previous_block_hash(),
    }
}

fn missing_live_compact_block(height: BlockHeight) -> PostgresStoreError {
    PostgresStoreError::publication(format!(
        "compact block at height {} is absent",
        height.value()
    ))
}
