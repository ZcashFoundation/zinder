//! A later chunk that finds the tip below its range is read again up to that
//! tip, however many publications lower or raise it meanwhile, and the heights
//! it checked are exactly the heights it was cut to.

use std::num::NonZeroU32;

use eyre::Result;
use tonic::{Code, Status, transport::Server};
use zinder_core::{BlockHeight, BlockHeightRange};
use zinder_lightwalletd::LightwalletdGrpcAdapter;
use zinder_proto::compat::lightwalletd::CompactBlock;
use zinder_store::CanonicalReorgPolicy;
use zinder_testkit::{CanonicalBaseline, CanonicalWriterFixture, ChainFixture};

use super::{
    Endpoint, ReaderFixture, assert_one_linked_chain, assert_stream_ended_with,
    block_range_request, direct_recorder, drain_slowly, sample_regtest_upgrade_activations,
};

const OPENING_TIP: u32 = 1_500;
const REQUEST_END: u32 = 1_600;
const OPENING_CHUNK_END: u32 = 1_000;
/// Reads the opening chunk makes, plus the most a later chunk makes.
const MAX_READS: usize = 1 + 8;

fn heights(start: u32, end: u32) -> BlockHeightRange {
    BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end))
}

/// What a stream over `1..=REQUEST_END` delivered.
struct StreamedAcrossTips {
    blocks: Vec<CompactBlock>,
    ending: Option<Status>,
    /// Every range the encoded reads were offered, in order.
    offered: Vec<BlockHeightRange>,
}

/// How the recorder serves the stream's reads.
#[derive(Clone, Copy)]
struct ReadPath {
    /// Serves pre-encoded ranges, or only the compact-block fallback.
    encoded: bool,
    /// Reports the opening epoch as the current one after it was replaced.
    stale_current_epoch: bool,
}

const ENCODED: ReadPath = ReadPath {
    encoded: true,
    stale_current_epoch: false,
};

/// Streams `1..=REQUEST_END` over the wire while the served view moves
/// through `tips` after the opening chunk, which reads a view whose tip is
/// `opening_tip`.
async fn stream_across_tips(opening_tip: u32, tips: &[u32]) -> Result<StreamedAcrossTips> {
    stream_across_tips_on(ENCODED, opening_tip, tips).await
}

async fn stream_across_tips_on(
    path: ReadPath,
    opening_tip: u32,
    tips: &[u32],
) -> Result<StreamedAcrossTips> {
    let chain = ChainFixture::new(super::NETWORK).extend_blocks(REQUEST_END);
    let reader = |tip: u32| -> Result<ReaderFixture> {
        ReaderFixture::new(
            CanonicalWriterFixture::publish(
                &CanonicalBaseline::new(&chain)
                    .through(BlockHeight::new(tip))
                    .with_settled_tip(BlockHeight::new(1))
                    .with_reorg_policy(CanonicalReorgPolicy::new(REQUEST_END)?),
                &sample_regtest_upgrade_activations(),
            )?
            .into_serving_store_fixture()?,
        )
    };
    let opening = reader(opening_tip)?;
    let mut readers: Vec<(u32, ReaderFixture)> = Vec::new();
    let mut later = Vec::new();
    for tip in tips {
        let mut position = readers.iter().position(|(known, _)| known == tip);
        if position.is_none() {
            readers.push((*tip, reader(*tip)?));
            position = Some(readers.len() - 1);
        }
        let (_, served) = &readers[position.unwrap_or_default()];
        later.push(served.query.clone());
    }
    let mut recorder = direct_recorder(opening.query.clone());
    recorder.expose_encoded_range = path.encoded;
    if path.stale_current_epoch {
        recorder = recorder.with_stale_current_epoch();
    }
    let recorder = recorder.with_later_views(later);
    let adapter = LightwalletdGrpcAdapter::new(recorder.clone())
        .with_max_concurrent_block_range_streams(NonZeroU32::MIN);
    let mut endpoint =
        Endpoint::start(Server::builder().add_service(adapter.into_server())).await?;
    let stream = endpoint
        .client
        .get_block_range(block_range_request(1, u64::from(REQUEST_END)))
        .await?
        .into_inner();
    let drained = drain_slowly(stream).await;
    Ok(StreamedAcrossTips {
        blocks: drained.blocks,
        ending: drained.ending,
        offered: recorder.offered_compact_block_ranges(),
    })
}

/// Each publication that lowers the tip again cuts the retry further, and the
/// stream ends at the lowest tip it read.
#[tokio::test]
async fn consecutive_tip_reductions_cut_the_clamped_read_each_time() -> Result<()> {
    let streamed = stream_across_tips(OPENING_TIP, &[1_400, 1_300]).await?;
    assert_eq!(
        streamed.offered,
        vec![
            heights(1, OPENING_CHUNK_END),
            heights(OPENING_CHUNK_END + 1, REQUEST_END),
            heights(OPENING_CHUNK_END + 1, 1_400),
            heights(OPENING_CHUNK_END + 1, 1_300),
            // The chunk past the lowest tip finds nothing to serve and ends the stream.
            heights(1_301, REQUEST_END),
        ]
    );
    assert_one_linked_chain(&streamed.blocks, 1, 1_300);
    assert_stream_ended_with(streamed.ending.as_ref(), Code::OutOfRange);
    Ok(())
}

/// A tip that rises between the clamp and the read gets the whole range
/// offered again, so the heights above the clamp are never counted as
/// checked.
#[tokio::test]
async fn a_tip_that_rises_between_the_clamp_and_the_read_offers_the_range_again() -> Result<()> {
    let streamed = stream_across_tips(OPENING_TIP, &[1_400, 1_450]).await?;
    assert_eq!(
        streamed.offered,
        vec![
            heights(1, OPENING_CHUNK_END),
            heights(OPENING_CHUNK_END + 1, REQUEST_END),
            heights(OPENING_CHUNK_END + 1, 1_400),
            heights(OPENING_CHUNK_END + 1, REQUEST_END),
            heights(OPENING_CHUNK_END + 1, 1_450),
            // The chunk past the tip finds nothing to serve and ends the stream.
            heights(1_451, REQUEST_END),
        ]
    );
    assert_one_linked_chain(&streamed.blocks, 1, 1_450);
    assert_stream_ended_with(streamed.ending.as_ref(), Code::OutOfRange);
    Ok(())
}

fn assert_tip_churn_ending(streamed: &StreamedAcrossTips) {
    assert_one_linked_chain(&streamed.blocks, 1, OPENING_CHUNK_END.into());
    assert_stream_ended_with(streamed.ending.as_ref(), Code::Unavailable);
    let message = streamed
        .ending
        .as_ref()
        .map_or_else(String::new, |status| status.message().to_owned());
    assert!(
        message.contains("served chain tip changed repeatedly"),
        "{message}"
    );
    assert_eq!(streamed.offered.len(), MAX_READS);
}

/// Publications that keep moving the tip between a clamp and its read leave
/// the retry budget unresolved, which fails retryably instead of answering
/// from an unchecked read.
#[tokio::test]
async fn alternating_tip_rises_exhaust_the_retry_budget_with_a_retryable_status() -> Result<()> {
    let alternating = [1_400, 1_450, 1_400, 1_450, 1_400, 1_450, 1_400, 1_450];
    let streamed = stream_across_tips(OPENING_TIP, &alternating).await?;
    assert_tip_churn_ending(&streamed);
    Ok(())
}

/// Eight consecutive reductions leave the last read still below its range,
/// which fails retryably instead of ending as a clean or reorg ending.
#[tokio::test]
async fn consecutive_tip_reductions_exhaust_the_retry_budget_with_a_retryable_status() -> Result<()>
{
    let reductions = [1_590, 1_580, 1_570, 1_560, 1_550, 1_540, 1_530, 1_520];
    let streamed = stream_across_tips(OPENING_TIP, &reductions).await?;
    assert_tip_churn_ending(&streamed);
    Ok(())
}

/// A stale current epoch must not end a range the replacement pair serves.
///
/// The recorder reports the replaced opening epoch, whose tip is below the
/// second chunk, as the current epoch. Only the query's answer decides: for
/// these unpinned reads it confirms its snapshot only when another read
/// already found it replaced, so no read may trust the current epoch alone.
async fn check_a_stale_current_epoch_does_not_end_the_range(encoded: bool) -> Result<()> {
    let path = ReadPath {
        encoded,
        stale_current_epoch: true,
    };
    let streamed = stream_across_tips_on(path, OPENING_CHUNK_END, &[REQUEST_END]).await?;
    if encoded {
        assert_eq!(
            streamed.offered,
            vec![
                heights(1, OPENING_CHUNK_END),
                heights(OPENING_CHUNK_END + 1, REQUEST_END),
            ]
        );
    }
    assert!(streamed.ending.is_none(), "{:?}", streamed.ending);
    assert_one_linked_chain(&streamed.blocks, 1, REQUEST_END.into());
    Ok(())
}

#[tokio::test]
async fn a_stale_current_epoch_does_not_end_a_range_the_replacement_serves() -> Result<()> {
    check_a_stale_current_epoch_does_not_end_the_range(true).await
}

#[tokio::test]
async fn a_stale_current_epoch_does_not_end_a_range_the_fallback_read_serves() -> Result<()> {
    check_a_stale_current_epoch_does_not_end_the_range(false).await
}
