//! One read of a wallet reader's most recent compact blocks after it starts
//! serving, so recent ranges are in its block cache before clients ask for
//! them.

use std::time::Instant;

use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use zinder_core::{BlockHeight, BlockHeightRange};
use zinder_store::HeightOrder;

use crate::WalletServingPairSlot;

/// Stored bytes one warm-up read keeps at most, as a compat block-range
/// chunk does, so the warm-up never holds more decoded blocks than a request.
const WARM_READ_MAX_BYTES: usize = 2 * 1024 * 1024;

/// Most heights one warm-up read asks for.
const WARM_READ_MAX_BLOCKS: u32 = 200;

/// Reads the last `blocks` compact blocks of the chain `slot` serves, once,
/// and returns how many it read; `None`, and nothing read, for `blocks == 0`.
///
/// After a restart a `RocksDB` reader's block cache is empty, and its storage
/// reads bypass the page cache, so the first wallets asking for the newest
/// blocks wait on disk reads. The warm-up reads from the visible tip down,
/// at most 200 heights and 2 MiB of stored blocks per read, never below the
/// first height the served chain retains. Each read captures the current
/// pair, so the warm-up never keeps one generation published for its whole
/// length. It stops at the first failed read and as soon as `cancel` fires,
/// and dropping the returned handle aborts it. It only reads: what a later
/// request returns is unchanged, and the blocks it loads stay evictable in
/// the reader's bounded block cache.
#[must_use]
pub fn spawn_recent_block_warm(
    slot: WalletServingPairSlot,
    blocks: u32,
    cancel: CancellationToken,
) -> Option<AbortOnDropHandle<u32>> {
    if blocks == 0 {
        return None;
    }
    Some(AbortOnDropHandle::new(tokio::spawn(async move {
        tokio::select! {
            biased;
            () = cancel.cancelled() => 0,
            read = warm_recent_blocks(&slot, blocks) => read,
        }
    })))
}

/// The lowest height a warm-up of `blocks` from `tip` reads: never below
/// `first_available`, the first height the served chain retains, so a read
/// never asks for a height outside retained history.
const fn warm_floor(tip: u32, blocks: u32, first_available: u32) -> u32 {
    let wanted = tip.saturating_sub(blocks.saturating_sub(1));
    if wanted > first_available {
        wanted
    } else {
        first_available
    }
}

async fn warm_recent_blocks(slot: &WalletServingPairSlot, blocks: u32) -> u32 {
    let started = Instant::now();
    let pair = slot.capture_ephemeral();
    let tip = pair.canonical_fence().visible_tip().height.value();
    let floor = warm_floor(
        tip,
        blocks,
        pair.canonical()
            .history_bounds()
            .first_available_height()
            .value(),
    );
    drop(pair);
    let mut end = tip;
    let mut read = 0_u32;
    while end >= floor {
        let start = end.saturating_sub(WARM_READ_MAX_BLOCKS - 1).max(floor);
        let range = BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end));
        let pair = slot.capture_ephemeral();
        let Ok(chunk) = pair
            .canonical()
            .compact_blocks_in_range_up_to(range, HeightOrder::Descending, WARM_READ_MAX_BYTES)
            .await
        else {
            break;
        };
        // The blocks come back in ascending order and cover consecutive
        // heights ending at `end`, so the next read ends below the lowest.
        let Some(lowest) = chunk.first().map(|block| block.height().value()) else {
            break;
        };
        read = read.saturating_add(u32::try_from(chunk.len()).unwrap_or(u32::MAX));
        let Some(next_end) = lowest.checked_sub(1) else {
            break;
        };
        end = next_end;
    }
    tracing::info!(
        target: "zinder::wallet_serving",
        event = "recent_blocks_warmed",
        blocks = read,
        tip_height = tip,
        elapsed_seconds = started.elapsed().as_secs_f64(),
        "read the most recent compact blocks once so recent ranges are cached"
    );
    read
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio_util::sync::CancellationToken;
    use zinder_core::Network;
    use zinder_store::RawBlobRetention;
    use zinder_testkit::{
        ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations,
    };

    use super::{spawn_recent_block_warm, warm_floor};
    use crate::{
        RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingReadPair,
    };

    fn slot_with_blocks(
        blocks: u32,
    ) -> eyre::Result<(WalletServingStoreFixture, WalletServingPairSlot)> {
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(blocks);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, wallet) = store.take_readers()?;
        let pair = Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?);
        Ok((store, WalletServingPairSlot::new(pair)))
    }

    #[tokio::test]
    async fn the_warm_up_reads_the_most_recent_blocks_once() -> eyre::Result<()> {
        let (_store, slot) = slot_with_blocks(6)?;

        let read = spawn_recent_block_warm(slot, 4, CancellationToken::new())
            .ok_or_else(|| eyre::eyre!("a non-zero count must start the warm-up"))?
            .await?;

        assert_eq!(read, 4);
        Ok(())
    }

    #[tokio::test]
    async fn the_warm_up_reads_every_retained_block_when_asked_for_more() -> eyre::Result<()> {
        let (_store, slot) = slot_with_blocks(3)?;
        let pair = slot.capture_ephemeral();
        let retained = pair.canonical_fence().visible_tip().height.value() + 1
            - pair
                .canonical()
                .history_bounds()
                .first_available_height()
                .value();
        drop(pair);

        let read = spawn_recent_block_warm(slot, 500, CancellationToken::new())
            .ok_or_else(|| eyre::eyre!("a non-zero count must start the warm-up"))?
            .await?;

        assert_eq!(read, retained);
        Ok(())
    }

    #[tokio::test]
    async fn a_cancelled_warm_up_reads_nothing() -> eyre::Result<()> {
        let (_store, slot) = slot_with_blocks(4)?;
        let cancel = CancellationToken::new();
        cancel.cancel();

        let read = spawn_recent_block_warm(slot, 4, cancel)
            .ok_or_else(|| eyre::eyre!("a non-zero count must start the warm-up"))?
            .await?;

        assert_eq!(read, 0);
        Ok(())
    }

    #[test]
    fn the_warm_up_never_reads_below_the_retained_history() {
        // A checkpointed reader retaining 951..=1000 warms those 50 blocks.
        assert_eq!(warm_floor(1_000, 200, 951), 951);
        assert_eq!(warm_floor(1_000, 20, 951), 981);
        assert_eq!(warm_floor(10, 500, 0), 0);
    }

    #[test]
    fn a_zero_count_reads_nothing() -> eyre::Result<()> {
        let (_store, slot) = slot_with_blocks(2)?;

        assert!(spawn_recent_block_warm(slot, 0, CancellationToken::new()).is_none());
        Ok(())
    }
}
