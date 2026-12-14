//! One read of a wallet reader's most recent compact blocks after it starts
//! serving, so recent ranges are in its block cache before clients ask for
//! them.

use std::time::Instant;

use tokio::task::JoinHandle;
use zinder_core::{BlockHeight, BlockHeightRange};

use crate::WalletServingPairSlot;

/// Blocks read per storage call. Each read captures the current pair, so the
/// warm-up never keeps one generation published for its whole length.
const WARM_CHUNK_BLOCKS: u32 = 200;

/// Reads the last `blocks` compact blocks of the chain `slot` serves, once,
/// and returns how many it read; `None`, and nothing read, for `blocks == 0`.
///
/// After a restart a `RocksDB` reader's block cache is empty, and its storage
/// reads bypass the page cache, so the first wallets asking for the newest
/// blocks wait on disk reads. The warm-up reads from the visible tip down,
/// 200 blocks at a time, and stops early at the first height the
/// served chain does not retain or the first failed read. It only reads: what
/// a later request returns is unchanged, and the blocks it loads stay
/// evictable in the reader's bounded block cache.
#[must_use]
pub fn spawn_recent_block_warm(
    slot: WalletServingPairSlot,
    blocks: u32,
) -> Option<JoinHandle<u32>> {
    if blocks == 0 {
        return None;
    }
    Some(tokio::spawn(async move {
        let started = Instant::now();
        let tip = slot
            .capture_ephemeral()
            .canonical_fence()
            .visible_tip()
            .height
            .value();
        let floor = tip.saturating_sub(blocks);
        let mut end = tip;
        let mut read = 0_u32;
        while end > floor {
            let start = end
                .saturating_sub(WARM_CHUNK_BLOCKS - 1)
                .max(floor.saturating_add(1));
            let range = BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end));
            let pair = slot.capture_ephemeral();
            let Ok(chunk) = pair.canonical().compact_blocks_in_range(range).await else {
                break;
            };
            read = read.saturating_add(u32::try_from(chunk.len()).unwrap_or(u32::MAX));
            let Some(next_end) = start.checked_sub(1) else {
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
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use zinder_core::Network;
    use zinder_store::RawBlobRetention;
    use zinder_testkit::{
        ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations,
    };

    use super::spawn_recent_block_warm;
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

        let read = spawn_recent_block_warm(slot, 4)
            .ok_or_else(|| eyre::eyre!("a non-zero count must start the warm-up"))?
            .await?;

        assert_eq!(read, 4);
        Ok(())
    }

    #[tokio::test]
    async fn the_warm_up_stops_at_the_retained_history() -> eyre::Result<()> {
        let (_store, slot) = slot_with_blocks(3)?;
        let tip = slot
            .capture_ephemeral()
            .canonical_fence()
            .visible_tip()
            .height
            .value();

        let read = spawn_recent_block_warm(slot, 500)
            .ok_or_else(|| eyre::eyre!("a non-zero count must start the warm-up"))?
            .await?;

        assert!(
            read > 0 && read <= tip,
            "read {read} of a {tip}-block chain"
        );
        Ok(())
    }

    #[test]
    fn a_zero_count_reads_nothing() -> eyre::Result<()> {
        let (_store, slot) = slot_with_blocks(2)?;

        assert!(spawn_recent_block_warm(slot, 0).is_none());
        Ok(())
    }
}
