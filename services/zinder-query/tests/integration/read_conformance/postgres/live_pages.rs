//! Byte-bounded compact pages over the `PostgreSQL` live tail.

use eyre::{ensure, eyre};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, CompactBlock, CompactSaplingSpend, CompactTransaction,
    CompactTransactionData, TransactionId,
};
use zinder_query::{CanonicalReader, StorageReadError};
use zinder_store::{ArtifactFamily, HeightOrder, RawBlobRetention, encode_compact_block_artifact};
use zinder_testkit::{
    CanonicalBaseline, ChainFixture, FixtureTransactionRows, sample_regtest_upgrade_activations,
};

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

    // The live tail starts at height 2, so pages that stop at 2 or at 4 read
    // live rows on each side of the gap at 3 without reaching it.
    let deleted = harness.execute("DELETE FROM {schema}.live_tail_block WHERE height = 3")?;
    ensure!(deleted == 1, "the live tail must hold height 3");
    let encoded_len = |height: u32| -> eyre::Result<usize> {
        blocks
            .iter()
            .find(|block| block.height().value() == height)
            .map(|block| encode_compact_block_artifact(block).len())
            .ok_or_else(|| eyre!("the range holds block {height}"))
    };
    for (order, kept) in [
        (HeightOrder::Ascending, [1, 2]),
        (HeightOrder::Descending, [4, 5]),
    ] {
        let budget = encoded_len(kept[0])? + encoded_len(kept[1])?;
        let before = reader
            .compact_blocks_in_range_up_to(whole, order, budget)
            .await?;
        ensure!(
            page_heights(&before) == kept,
            "a {order:?} page that stops before the gap answers"
        );
        let through = reader
            .compact_blocks_in_range_up_to(whole, order, budget + 1)
            .await;
        ensure!(
            matches!(
                through,
                Err(StorageReadError::ArtifactCorrupt {
                    family: ArtifactFamily::CompactBlock,
                    ..
                })
            ),
            "a {order:?} page that reaches the gap reads damage, got {through:?}"
        );
    }
    Ok(())
}

/// A descending page closes at the first live block it cannot fit, so a
/// smaller settled block below never fills the budget left over.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_descending_page_never_skips_a_live_block_it_cannot_fit() -> eyre::Result<()> {
    let chain = chain_with_large_block(LARGE_HEIGHT)?;
    // Heights 1 and 2 are settled; the live tail holds 3, the largest block,
    // through the tip.
    let mut harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(LARGE_HEIGHT - 1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let reader = harness.canonical_reader()?;
    let whole = heights(1, TIP);
    let blocks = reader.compact_blocks_in_range(whole).await?;
    let encoded_len = |height: u32| -> eyre::Result<usize> {
        blocks
            .iter()
            .find(|block| block.height().value() == height)
            .map(|block| encode_compact_block_artifact(block).len())
            .ok_or_else(|| eyre!("the range holds block {height}"))
    };
    let skipped = encoded_len(LARGE_HEIGHT)?;
    let settled = encoded_len(LARGE_HEIGHT - 1)?;
    ensure!(
        skipped > settled,
        "the live block must outgrow the settled block below it"
    );
    let above: usize = ((LARGE_HEIGHT + 1)..=TIP)
        .map(encoded_len)
        .sum::<eyre::Result<usize>>()?;

    let page = reader
        .compact_blocks_in_range_up_to(whole, HeightOrder::Descending, above + settled)
        .await?;
    let expected: Vec<u32> = ((LARGE_HEIGHT + 1)..=TIP).collect();
    ensure!(
        page_heights(&page) == expected,
        "the page must end at the live block it cannot fit, got {:?}",
        page_heights(&page)
    );
    Ok(())
}

/// The live block that outgrows the settled blocks below it.
const LARGE_HEIGHT: u32 = 3;

/// The [`chain`] fixture with eight compact transactions in block `height`.
fn chain_with_large_block(height: u32) -> eyre::Result<ChainFixture> {
    let mut chain = chain(RawBlobRetention::None);
    let block = chain
        .block_at(BlockHeight::new(height))
        .cloned()
        .ok_or_else(|| eyre!("fixture is missing block {height}"))?;
    let metadata = block.compact_block_artifact().chain_metadata();
    let mut transactions = Vec::new();
    for index in 0_u8..8 {
        let transaction_id = TransactionId::from_bytes([index + 10; 32]);
        chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            transaction_id,
            block.height,
            block.hash,
            u32::from(index),
            b"large live block".as_slice(),
        ));
        transactions.push(CompactTransaction {
            index: u64::from(index),
            transaction_id,
            data: CompactTransactionData {
                sapling_spends: vec![CompactSaplingSpend {
                    nullifier: [index + 30; 32],
                }],
                ..CompactTransactionData::default()
            },
        });
    }
    Ok(chain.with_compact_block_artifact(CompactBlock::new(
        BlockId::new(block.height, block.hash),
        block.parent_hash,
        block.block_time_seconds,
        transactions,
        metadata,
    )?))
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
