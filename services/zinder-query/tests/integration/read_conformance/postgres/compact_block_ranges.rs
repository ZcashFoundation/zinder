//! Compact block ranges from a damaged `PostgreSQL` store.
//!
//! Every height from the first retained block through the visible tip is
//! covered history. When a covered block is missing, a range read that
//! reaches it fails as a storage failure naming that height, in either order
//! and either representation, and returns no block past it. A budget spent
//! before the missing height keeps the earlier page.

use eyre::{ensure, eyre};
use tonic::Code;
use zinder_core::BlockHeight;
use zinder_postgres::PostgresStoreError;
use zinder_proto::v1::{chain, ops::ErrorReason};
use zinder_query::{CanonicalReader, StorageReadError};
use zinder_store::{
    EncodedCompactBlockOutput, EncodedCompactBlockRangeRequest, HeightOrder, RawBlobRetention,
    ShieldedProjectionSelection,
};
use zinder_testkit::{CanonicalBaseline, sample_regtest_upgrade_activations};

use super::super::{
    ReaderHarness,
    canonical::{chain, range},
};
use super::{
    PostgresReaderHarness, UnbuiltStore,
    chain_index_mempool::{MempoolEndpoint, assert_reason},
};

const BOTH_ORDERS: [HeightOrder; 2] = [HeightOrder::Ascending, HeightOrder::Descending];

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_missing_live_tail_block_fails_every_range_that_reaches_it() -> eyre::Result<()> {
    let mut harness = damaged_store(1).await?;
    // The missing height is first, in the middle, last, and alone.
    for (start, end) in [(3, 4), (2, 4), (2, 3), (3, 3)] {
        for order in BOTH_ORDERS {
            assert_reads_refuse_height(&mut harness, (start, end), order, 3).await?;
        }
    }
    for (order, kept) in [(HeightOrder::Ascending, 2), (HeightOrder::Descending, 4)] {
        assert_budget_keeps_the_page_before_the_gap(&mut harness, order, kept).await?;
    }
    assert_first_page_fails(
        &mut harness,
        Code::Unavailable,
        ErrorReason::StorageUnavailable,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_missing_block_above_a_settled_segment_fails_the_range() -> eyre::Result<()> {
    // Baseline construction prunes height 2 from the live tail when it seals it.
    let mut harness = damaged_store(2).await?;
    for order in BOTH_ORDERS {
        assert_reads_refuse_height(&mut harness, (2, 4), order, 3).await?;
    }
    for (order, kept) in [(HeightOrder::Ascending, 2), (HeightOrder::Descending, 4)] {
        assert_budget_keeps_the_page_before_the_gap(&mut harness, order, kept).await?;
    }
    assert_first_page_fails(
        &mut harness,
        Code::Unavailable,
        ErrorReason::StorageUnavailable,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_missing_settled_segment_refuses_both_chain_index_ranges() -> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None);
    let baseline = CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(4));
    let mut harness = UnbuiltStore::create()?.build_with_segment_blocks(
        &baseline,
        &sample_regtest_upgrade_activations(),
        1,
    )?;
    let deleted = harness.execute(
        "DELETE FROM {schema}.settled_segment_catalog WHERE start_height = 3 AND end_height = 3",
    )?;
    assert_eq!(deleted, 1);
    assert_first_page_fails(&mut harness, Code::DataLoss, ErrorReason::ArtifactCorrupt).await
}

/// Publishes the five-block conformance chain settled through
/// `settled_tip`, checks that a healthy read serves heights 2 through 4, and
/// then deletes live height 3 outside the writer.
async fn damaged_store(settled_tip: u32) -> eyre::Result<PostgresReaderHarness> {
    let chain = chain(RawBlobRetention::None);
    let activations = sample_regtest_upgrade_activations();
    let baseline = CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(settled_tip));
    let mut harness = PostgresReaderHarness::publish(&baseline, &activations)?;
    let reader = harness.canonical_reader()?;
    for order in BOTH_ORDERS {
        let heights: Vec<u32> = reader
            .compact_blocks_in_range_up_to(range(2, 4), order, usize::MAX)
            .await?
            .iter()
            .map(|block| block.height().value())
            .collect();
        ensure!(
            heights == [2, 3, 4],
            "a healthy {order:?} read returned {heights:?}"
        );
    }
    drop(reader);
    let deleted = harness.execute("DELETE FROM {schema}.live_tail_block WHERE height = 3")?;
    assert_eq!(deleted, 1);
    Ok(harness)
}

/// Requires the decoded read and both wire selections of the encoded read of
/// `start..=end` in `order` to refuse `missing` as store damage.
async fn assert_reads_refuse_height(
    harness: &mut PostgresReaderHarness,
    (start, end): (u32, u32),
    order: HeightOrder,
    missing: u32,
) -> eyre::Result<()> {
    let reader = harness.canonical_reader()?;
    let decoded = reader
        .compact_blocks_in_range_up_to(range(start, end), order, usize::MAX)
        .await;
    ensure!(
        is_absent_at(&decoded, missing),
        "{order:?} decoded read of {start}..={end} returned {decoded:?}"
    );
    for request in encoded_requests((start, end), order, usize::MAX) {
        let encoded = reader
            .encoded_compact_block_range_up_to(request, None)
            .await;
        ensure!(
            is_absent_at(&encoded, missing),
            "{order:?} encoded read of {start}..={end} returned {encoded:?}"
        );
    }
    Ok(())
}

/// Requires a one-byte budget over heights 2 through 4 to keep only the block
/// at `kept`, the end `order` visits first, in both representations.
async fn assert_budget_keeps_the_page_before_the_gap(
    harness: &mut PostgresReaderHarness,
    order: HeightOrder,
    kept: u32,
) -> eyre::Result<()> {
    let reader = harness.canonical_reader()?;
    let decoded: Vec<u32> = reader
        .compact_blocks_in_range_up_to(range(2, 4), order, 1)
        .await?
        .iter()
        .map(|block| block.height().value())
        .collect();
    ensure!(decoded == [kept], "{order:?} decoded page was {decoded:?}");
    for request in encoded_requests((2, 4), order, 1) {
        let page = reader
            .encoded_compact_block_range_up_to(request, None)
            .await?
            .ok_or_else(|| eyre!("a {order:?} page keeps its first block"))?;
        ensure!(
            page.block_count == 1 && page.first_link.height == BlockHeight::new(kept),
            "{order:?} encoded page was {page:?}"
        );
    }
    Ok(())
}

/// Returns wire-block and batched nullifier-frame requests for
/// `start..=end`.
pub(super) fn encoded_requests(
    (start, end): (u32, u32),
    order: HeightOrder,
    max_bytes: usize,
) -> [EncodedCompactBlockRangeRequest; 2] {
    let blocks = EncodedCompactBlockRangeRequest {
        range: range(start, end),
        order,
        selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
        include_transparent: true,
        include_pq_transparent: true,
        output: EncodedCompactBlockOutput::Blocks,
        max_bytes,
        enforce_wire_fee_limit: true,
    };
    let nullifier_frames = EncodedCompactBlockRangeRequest {
        selection: ShieldedProjectionSelection::DEFAULT_NULLIFIERS,
        output: EncodedCompactBlockOutput::BatchedFrames {
            opening_frame: true,
        },
        ..blocks
    };
    [blocks, nullifier_frames]
}

fn is_absent_at<T>(outcome: &Result<T, StorageReadError>, height: u32) -> bool {
    matches!(
        outcome,
        Err(StorageReadError::Unavailable { source })
            if matches!(
                source.downcast_ref::<PostgresStoreError>(),
                Some(PostgresStoreError::PublicationRefused { reason })
                    if *reason == format!("compact block at height {height} is absent")
            )
    )
}

/// All three heights fit the opening page, even across the settled tip.
/// A failed page must not open either stream.
async fn assert_first_page_fails(
    harness: &mut PostgresReaderHarness,
    code: Code,
    reason: ErrorReason,
) -> eyre::Result<()> {
    let mut endpoint = MempoolEndpoint::serve(harness).await?;
    for (start_height, end_height) in [(2, 4), (4, 2)] {
        let blocks = endpoint
            .clients
            .chain
            .compact_blocks_in_range(chain::CompactBlocksInRangeRequest {
                start_height,
                end_height,
                ..chain::CompactBlocksInRangeRequest::default()
            })
            .await;
        let nullifiers = endpoint
            .clients
            .chain
            .compact_nullifiers_in_range(chain::CompactNullifiersInRangeRequest {
                start_height,
                end_height,
                ..chain::CompactNullifiersInRangeRequest::default()
            })
            .await;
        for failure in [blocks.err(), nullifiers.err()] {
            let status =
                failure.ok_or_else(|| eyre!("{start_height} to {end_height} opened a stream"))?;
            assert_eq!(status.code(), code, "{status:?}");
            assert_reason(&status, reason);
        }
    }
    endpoint.shut_down().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn served_postgres_reader_skips_inline_hook_and_serves_encoded_range() -> eyre::Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let chain = chain(RawBlobRetention::None);
    let baseline = CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(2));
    let mut harness = PostgresReaderHarness::publish(&baseline, &activations)?;
    let reader = harness.canonical_reader()?;
    let served = zinder_query::ServedCanonicalReader::Postgres(std::sync::Arc::new(reader));
    let direct = harness.canonical_reader()?;
    for order in BOTH_ORDERS {
        for request in encoded_requests((1, 4), order, usize::MAX) {
            assert!(
                served
                    .try_read_cached_encoded_compact_block_range(request)
                    .is_none(),
                "PostgreSQL served reader must not answer inline"
            );
            let async_page = served
                .encoded_compact_block_range_up_to(request, None)
                .await?
                .ok_or_else(|| eyre!("expected async encoded range for {order:?}"))?;
            let direct_page = direct
                .encoded_compact_block_range_up_to(request, None)
                .await?
                .ok_or_else(|| eyre!("expected direct encoded range for {order:?}"))?;
            assert_eq!(async_page.block_count, 4);
            match (async_page.payload, direct_page.payload) {
                (
                    zinder_store::EncodedCompactBlockPayload::Blocks(actual),
                    zinder_store::EncodedCompactBlockPayload::Blocks(expected),
                ) => assert_eq!(actual, expected),
                (
                    zinder_store::EncodedCompactBlockPayload::BatchedFrames(actual),
                    zinder_store::EncodedCompactBlockPayload::BatchedFrames(expected),
                ) => assert_eq!(
                    actual
                        .into_iter()
                        .map(|f| f.as_bytes().to_vec())
                        .collect::<Vec<_>>(),
                    expected
                        .into_iter()
                        .map(|f| f.as_bytes().to_vec())
                        .collect::<Vec<_>>(),
                ),
                (actual, expected) => {
                    eyre::bail!("payload kind mismatch: {actual:?} vs {expected:?}")
                }
            }
        }
    }
    Ok(())
}
