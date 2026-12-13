//! Byte-bounded compact pages over the `PostgreSQL` live tail.

use eyre::{ensure, eyre};
use zinder_core::{BlockHeight, BlockHeightRange, CompactBlock};
use zinder_query::{CanonicalReader, StorageReadError};
use zinder_store::{ArtifactFamily, HeightOrder, RawBlobRetention, encode_compact_block_artifact};
use zinder_testkit::{CanonicalBaseline, sample_regtest_upgrade_activations};

use super::super::{
    ReaderHarness,
    canonical::{TIP, chain},
};
use super::PostgresReaderHarness;

/// A live-tail page keeps whole blocks while their encoded bytes fit.
///
/// It fills from the end its order names, as a settled page does. A live row
/// absent below the tip fails only a page that reaches it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn live_tail_pages_keep_the_blocks_their_budget_fits() -> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None);
    // Above the settled tip every block lies in the live tail.
    let mut harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let reader = harness.canonical_reader()?;
    let whole = heights(1, TIP);
    let blocks = reader.compact_blocks_in_range(whole).await?;
    for order in [HeightOrder::Ascending, HeightOrder::Descending] {
        let mut in_order: Vec<_> = blocks
            .iter()
            .map(|block| {
                (
                    block.height().value(),
                    encode_compact_block_artifact(block).len(),
                )
            })
            .collect();
        if order == HeightOrder::Descending {
            in_order.reverse();
        }
        let mut budget = 0;
        for (index, (_, encoded_len)) in in_order.iter().enumerate() {
            budget += encoded_len;
            let filled = reader
                .compact_blocks_in_range_up_to(whole, order, budget)
                .await?;
            ensure!(
                page_heights(&filled) == sorted_heights(&in_order[..=index]),
                "{order:?} within {budget} bytes"
            );
            // One byte short drops the last block, except the first, which a
            // page keeps whatever its size.
            let short = reader
                .compact_blocks_in_range_up_to(whole, order, budget - 1)
                .await?;
            ensure!(
                page_heights(&short) == sorted_heights(&in_order[..index.max(1)]),
                "{order:?} within {} bytes",
                budget - 1
            );
        }
    }

    let deleted = harness.execute("DELETE FROM {schema}.live_tail_block WHERE height = 3")?;
    ensure!(deleted == 1, "the live tail must hold height 3");
    let first_len = encode_compact_block_artifact(
        blocks
            .first()
            .ok_or_else(|| eyre!("the range holds its first block"))?,
    )
    .len();
    let before = reader
        .compact_blocks_in_range_up_to(whole, HeightOrder::Ascending, first_len)
        .await?;
    ensure!(
        page_heights(&before) == [1],
        "a page that stops before the gap answers"
    );
    let through = reader
        .compact_blocks_in_range_up_to(whole, HeightOrder::Ascending, usize::MAX)
        .await;
    ensure!(
        matches!(
            through,
            Err(StorageReadError::ArtifactCorrupt {
                family: ArtifactFamily::CompactBlock,
                ..
            })
        ),
        "a page that reaches the gap reads damage, got {through:?}"
    );
    Ok(())
}

fn sorted_heights(in_order: &[(u32, usize)]) -> Vec<u32> {
    let mut heights: Vec<_> = in_order.iter().map(|(height, _)| *height).collect();
    heights.sort_unstable();
    heights
}

fn page_heights(blocks: &[CompactBlock]) -> Vec<u32> {
    blocks.iter().map(|block| block.height().value()).collect()
}

const fn heights(start: u32, end: u32) -> BlockHeightRange {
    BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end))
}
