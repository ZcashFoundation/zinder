//! A live-tail cache that follows a catch-up across a real segment seal.

use std::error::Error;

use rust_rocksdb::statistics::Ticker;
use tempfile::TempDir;
use zinder_core::{BlockHeight, BlockHeightRange, BlockId, Network};
use zinder_proto::compat::lightwalletd::EncodedBlock;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture,
    network_upgrade_fixtures::sample_regtest_upgrade_activations,
};

use super::{CanonicalReorgPolicy, RocksDbCanonicalSecondary};
use crate::{
    CanonicalStoreRequirements, EncodedCompactBlockOutput, EncodedCompactBlockPayload,
    EncodedCompactBlockRangeRequest, HeightOrder, RocksDbResourceBudget, RocksDbStatisticsLevel,
    ShieldedProjectionSelection,
};

type TestOutcome<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

// The first aligned stride, heights 1 through 4096, is sealed only once the
// writer's live commit settles past it.
const STRIDE_END: BlockHeight = BlockHeight::new(4096);
// The build seals only strides a reorg window below its tip, so a tip within
// the default 100-block window of the stride end leaves it unsealed while the
// settled tip already lies above it.
const SETTLED_TIP: BlockHeight = BlockHeight::new(4140);
const INITIAL_TIP: BlockHeight = BlockHeight::new(4150);
const APPENDED_TIP: BlockHeight = BlockHeight::new(4151);
const REORG_WINDOW: u32 = 100;

fn open_reader(
    writer: &CanonicalWriterFixture,
    path: &std::path::Path,
) -> TestOutcome<RocksDbCanonicalSecondary> {
    let mut resources = RocksDbResourceBudget::for_local_tests();
    resources.statistics_level = RocksDbStatisticsLevel::Tickers;
    Ok(RocksDbCanonicalSecondary::open_ready(
        writer.canonical_primary_path(),
        path,
        &sample_regtest_upgrade_activations(),
        CanonicalStoreRequirements::default(),
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
        resources,
    )?)
}

fn inclusive(start: u32, end: BlockHeight) -> BlockHeightRange {
    BlockHeightRange::inclusive(BlockHeight::new(start), end)
}

/// Reads `range` through the public reader and returns its frames with the
/// `MultiGet` calls the read performed.
fn read_frames(
    reader: &RocksDbCanonicalSecondary,
    range: BlockHeightRange,
) -> TestOutcome<(Vec<EncodedBlock>, u64)> {
    let calls = || reader.rocksdb_ticker_count(Ticker::NumberMultigetCalls);
    let before = calls();
    let read = reader
        .encoded_compact_block_range_up_to(
            EncodedCompactBlockRangeRequest {
                range,
                order: HeightOrder::Ascending,
                selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
                include_transparent: false,
                include_pq_transparent: false,
                output: EncodedCompactBlockOutput::Blocks,
                max_bytes: usize::MAX,
                enforce_wire_fee_limit: true,
            },
            None,
        )?
        .ok_or("missing compact block range")?;
    let multigets = calls() - before;
    let EncodedCompactBlockPayload::Blocks(frames) = read.payload else {
        return Err("expected individual compact blocks".into());
    };
    assert_eq!(
        frames.len(),
        usize::try_from(range.end.value() - range.start.value() + 1)?
    );
    Ok((frames, multigets))
}

fn cached_heights(reader: &RocksDbCanonicalSecondary) -> TestOutcome<Vec<BlockHeight>> {
    let cache = reader
        .live_tail_cache()
        .ok_or("the reader must hold a live-tail cache")?;
    assert!(cache.holds_exact_accounting_within_cap());
    Ok(cache.cached_heights())
}

fn heights(range: BlockHeightRange) -> Vec<BlockHeight> {
    (range.start.value()..=range.end.value())
        .map(BlockHeight::new)
        .collect()
}

#[test]
fn catch_up_over_a_segment_seal_prunes_newly_sealed_frames_and_keeps_the_rest() -> TestOutcome {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(APPENDED_TIP.value());
    let baseline = CanonicalBaseline::new(&chain)
        .through(INITIAL_TIP)
        .with_settled_tip(SETTLED_TIP);
    let mut writer =
        CanonicalWriterFixture::publish(&baseline, &sample_regtest_upgrade_activations())?;
    let dir = TempDir::new()?;
    let mut reader = open_reader(&writer, &dir.path().join("warm"))?;
    assert!(reader.sealed_segment_ends().is_empty());

    // Warm a range that straddles the stride end and reaches the visible tip.
    let warmed = inclusive(STRIDE_END.value() - 36, INITIAL_TIP);
    let (warm_frames, cold_multigets) = read_frames(&reader, warmed)?;
    assert!(cold_multigets > 0);
    assert_eq!(cached_heights(&reader)?, heights(warmed));

    // One append settles a block past the stride, so the writer seals it.
    let settled = chain
        .block_at(SETTLED_TIP.next().ok_or("settled tip overflows")?)
        .ok_or("absent settled block")?;
    writer
        .append_live_block_with_settled_tip(&chain, BlockId::new(settled.height, settled.hash))?;
    let caught_up = reader.try_catch_up()?;
    assert_eq!(caught_up.after().visible_tip().height, APPENDED_TIP);
    assert_eq!(
        reader.sealed_segment_ends().last().map(|end| end.height),
        Some(STRIDE_END)
    );

    // Frames at or below the new sealed tip are gone, and so are the frames
    // that were unsettled before the append. The settled, unsealed frames
    // remain.
    let retained = BlockHeightRange::inclusive(
        STRIDE_END.next().ok_or("stride end overflows")?,
        SETTLED_TIP,
    );
    assert_eq!(cached_heights(&reader)?, heights(retained));

    // The retained frames are the same allocations, read with zero MultiGets.
    let (kept, kept_multigets) = read_frames(&reader, retained)?;
    assert_eq!(kept_multigets, 0, "retained frames need no MultiGet");
    let warm_offset = usize::try_from(retained.start.value() - warmed.start.value())?;
    for (warm_frame, kept_frame) in warm_frames[warm_offset..].iter().zip(&kept) {
        assert_eq!(warm_frame, kept_frame);
        assert_eq!(
            warm_frame.as_length_prefixed().as_ptr(),
            kept_frame.as_length_prefixed().as_ptr()
        );
    }

    // A range across the new segment and live-tail boundary matches a cold
    // reader byte for byte, and reading sealed heights admits none of them.
    let spanning = inclusive(warmed.start.value(), APPENDED_TIP);
    let (followed, _) = read_frames(&reader, spanning)?;
    let cold_reader = open_reader(&writer, &dir.path().join("cold"))?;
    let (cold, _) = read_frames(&cold_reader, spanning)?;
    assert_eq!(followed, cold);
    let unsealed = BlockHeightRange::inclusive(retained.start, APPENDED_TIP);
    assert_eq!(cached_heights(&reader)?, heights(unsealed));
    assert_eq!(cached_heights(&cold_reader)?, heights(unsealed));
    Ok(())
}
