//! Compact block ranges from a damaged `PostgreSQL` store.
//!
//! Every height from the first retained block through the visible tip is
//! covered history. When a covered block is missing, a range read that
//! reaches it fails as a storage failure naming that height, in either order
//! and either representation, and returns no block past it. A budget spent
//! before the missing height keeps the earlier page.

use eyre::{ensure, eyre};
use tonic::{Code, Status};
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
    PostgresReaderHarness,
    chain_index_mempool::{MempoolEndpoint, assert_reason},
};

const BOTH_ORDERS: [HeightOrder; 2] = [HeightOrder::Ascending, HeightOrder::Descending];

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_missing_live_tail_block_fails_every_range_that_reaches_it() -> eyre::Result<()> {
    let mut harness = damaged_store(1, &[3]).await?;
    // The missing height is first, in the middle, last, and alone.
    for (start, end) in [(3, 4), (2, 4), (2, 3), (3, 3)] {
        for order in BOTH_ORDERS {
            assert_reads_refuse_height(&mut harness, (start, end), order, 3).await?;
        }
    }
    for (order, kept) in [(HeightOrder::Ascending, 2), (HeightOrder::Descending, 4)] {
        assert_budget_keeps_the_page_before_the_gap(&mut harness, order, kept).await?;
    }
    assert_wire_refuses_height(&mut harness, (2, 4), 3).await?;
    assert_wire_refuses_height(&mut harness, (4, 2), 3).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_missing_block_above_a_settled_segment_fails_the_range() -> eyre::Result<()> {
    // Removing the live copy of height 2 makes the read take it from the
    // settled segment, so height 3 sits on the tier boundary.
    let mut harness = damaged_store(2, &[2, 3]).await?;
    for order in BOTH_ORDERS {
        assert_reads_refuse_height(&mut harness, (2, 4), order, 3).await?;
    }
    for (order, kept) in [(HeightOrder::Ascending, 2), (HeightOrder::Descending, 4)] {
        assert_budget_keeps_the_page_before_the_gap(&mut harness, order, kept).await?;
    }
    assert_wire_refuses_height(&mut harness, (2, 4), 3).await?;
    assert_wire_refuses_height(&mut harness, (4, 2), 3).await?;
    Ok(())
}

/// Publishes the five-block conformance chain settled through
/// `settled_tip`, checks that a healthy read serves heights 2 through 4, and
/// then deletes the live-tail rows at `missing` outside the writer.
async fn damaged_store(settled_tip: u32, missing: &[u32]) -> eyre::Result<PostgresReaderHarness> {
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
    let heights = missing
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let deleted = harness.execute(&format!(
        "DELETE FROM {{schema}}.live_tail_block WHERE height IN ({heights})"
    ))?;
    assert_eq!(usize::try_from(deleted)?, missing.len());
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
fn encoded_requests(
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

/// Requires `ChainIndex.CompactBlocksInRange` from `start` to `end` to end
/// with `UNAVAILABLE` and `STORAGE_UNAVAILABLE` before it streams a block
/// past `missing`.
async fn assert_wire_refuses_height(
    harness: &mut PostgresReaderHarness,
    (start, end): (u32, u32),
    missing: u32,
) -> eyre::Result<()> {
    let mut endpoint = MempoolEndpoint::serve(harness).await?;
    let (streamed, failure) = stream_range(&mut endpoint, start, end).await;
    endpoint.shut_down().await?;
    let past_missing = |height: &u32| {
        if start <= end {
            *height >= missing
        } else {
            *height <= missing
        }
    };
    ensure!(
        !streamed.iter().any(past_missing),
        "{start} to {end} streamed {streamed:?} past missing height {missing}"
    );
    let status = failure.ok_or_else(|| eyre!("{start} to {end} ended successfully"))?;
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert_reason(&status, ErrorReason::StorageUnavailable);
    Ok(())
}

/// Returns the heights `ChainIndex.CompactBlocksInRange` streamed and the
/// status that ended the stream, if any.
async fn stream_range(
    endpoint: &mut MempoolEndpoint,
    start: u32,
    end: u32,
) -> (Vec<u32>, Option<Status>) {
    let request = chain::CompactBlocksInRangeRequest {
        start_height: start,
        end_height: end,
        ..chain::CompactBlocksInRangeRequest::default()
    };
    let mut stream = match endpoint
        .clients
        .chain
        .compact_blocks_in_range(request)
        .await
    {
        Ok(response) => response.into_inner(),
        Err(status) => return (Vec::new(), Some(status)),
    };
    let mut streamed = Vec::new();
    loop {
        match stream.message().await {
            Ok(Some(chunk)) => streamed.extend(item_height(chunk)),
            Ok(None) => return (streamed, None),
            Err(status) => return (streamed, Some(status)),
        }
    }
}

fn item_height(chunk: chain::CompactBlocksInRangeChunk) -> Option<u32> {
    match chunk.body {
        Some(chain::compact_blocks_in_range_chunk::Body::Item(block)) => Some(block.height),
        Some(chain::compact_blocks_in_range_chunk::Body::Header(_)) | None => None,
    }
}
