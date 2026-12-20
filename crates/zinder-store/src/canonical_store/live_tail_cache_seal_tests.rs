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

/// Has the writer seal a stride behind a reader that has not caught up.
///
/// Publishes a baseline through `initial_tip` settled at `settled_tip`, opens
/// a reader on it, and appends the block that settles one block further, so
/// the writer seals the stride the settled tip passed.
fn seal_behind_an_open_reader(
    dir: &TempDir,
    initial_tip: BlockHeight,
    settled_tip: BlockHeight,
) -> TestOutcome<(CanonicalWriterFixture, RocksDbCanonicalSecondary)> {
    let appended_tip = initial_tip.next().ok_or("tip overflows")?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(appended_tip.value());
    let baseline = CanonicalBaseline::new(&chain)
        .through(initial_tip)
        .with_settled_tip(settled_tip);
    let mut writer =
        CanonicalWriterFixture::publish(&baseline, &sample_regtest_upgrade_activations())?;
    let reader = open_reader(&writer, &dir.path().join("reader"))?;
    let settled = chain
        .block_at(settled_tip.next().ok_or("settled tip overflows")?)
        .ok_or("absent settled block")?;
    writer
        .append_live_block_with_settled_tip(&chain, BlockId::new(settled.height, settled.hash))?;
    Ok((writer, reader))
}

/// Opens the closed primary at `path` directly, as a lost or restored row
/// would reach it.
#[allow(
    clippy::disallowed_methods,
    reason = "test inspects or mutates raw RocksDB column families outside the bounded production open path"
)]
fn open_closed_primary(path: &std::path::Path) -> TestOutcome<rust_rocksdb::DB> {
    let options = rust_rocksdb::Options::default();
    Ok(rust_rocksdb::DB::open_cf(
        &options,
        path,
        rust_rocksdb::DB::list_cf(&options, path)?,
    )?)
}

/// A catch-up refuses a newly sealed stride whose index row was lost.
///
/// The reader is open when the writer seals the stride, and the manifest
/// still records it. The reader keeps the sealed prefix it held and refuses
/// again until the row returns.
#[test]
fn catch_up_refuses_a_newly_sealed_stride_the_index_lost() -> TestOutcome {
    let dir = TempDir::new()?;
    let (mut writer, mut reader) = seal_behind_an_open_reader(&dir, INITIAL_TIP, SETTLED_TIP)?;
    assert!(reader.sealed_segment_ends().is_empty());
    let before = reader.event_fence();
    let primary_path = writer.canonical_primary_path().to_path_buf();
    drop(writer.take_canonical_primary()?);

    let index_key = super::block_load::encode_block_position(BlockHeight::new(1));
    let index_row = {
        let raw = open_closed_primary(&primary_path)?;
        let family = raw
            .cf_handle(super::rocksdb::SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("settled_segment_index family is absent")?;
        let row = raw
            .get_cf(&family, index_key)?
            .ok_or("sealed stride 1..=4096 has no index row")?;
        raw.delete_cf(&family, index_key)?;
        row
    };

    let manifest = primary_path.join(crate::SEGMENTS_MANIFEST_FILE_NAME);
    for attempt in ["first", "repeated"] {
        match reader.try_catch_up() {
            Err(super::CanonicalStoreError::SealedSegmentNotIndexed {
                path,
                start_height,
                end_height,
                indexed_through: None,
            }) if path == manifest
                && start_height == BlockHeight::new(1)
                && end_height == STRIDE_END => {}
            other => {
                return Err(format!(
                    "{attempt} catch-up over a lost index row was not refused: {:?}",
                    other.map(super::secondary::CanonicalSecondaryCatchupOutcome::after)
                )
                .into());
            }
        }
        assert!(reader.sealed_segment_ends().is_empty());
        assert_eq!(reader.event_fence(), before);
        assert!(!reader.has_admitted_view());
    }

    {
        let raw = open_closed_primary(&primary_path)?;
        let family = raw
            .cf_handle(super::rocksdb::SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("settled_segment_index family is absent")?;
        raw.put_cf(&family, index_key, index_row)?;
    }
    let caught_up = reader.try_catch_up()?;
    assert_eq!(caught_up.after().visible_tip().height, APPENDED_TIP);
    assert_eq!(
        reader.sealed_segment_ends().last().map(|end| end.height),
        Some(STRIDE_END)
    );
    assert!(reader.has_admitted_view());
    Ok(())
}

/// A manifest the writer has not yet rewritten after a seal names fewer
/// strides than the index, which a catch-up accepts.
#[test]
fn catch_up_accepts_a_manifest_behind_the_index() -> TestOutcome {
    let dir = TempDir::new()?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(APPENDED_TIP.value());
    let baseline = CanonicalBaseline::new(&chain)
        .through(INITIAL_TIP)
        .with_settled_tip(SETTLED_TIP);
    let mut writer =
        CanonicalWriterFixture::publish(&baseline, &sample_regtest_upgrade_activations())?;
    let manifest = writer
        .canonical_primary_path()
        .join(crate::SEGMENTS_MANIFEST_FILE_NAME);
    let unsealed_manifest = std::fs::read(&manifest)?;
    let mut reader = open_reader(&writer, &dir.path().join("reader"))?;
    let settled = chain
        .block_at(SETTLED_TIP.next().ok_or("settled tip overflows")?)
        .ok_or("absent settled block")?;
    writer
        .append_live_block_with_settled_tip(&chain, BlockId::new(settled.height, settled.hash))?;
    assert_ne!(std::fs::read(&manifest)?, unsealed_manifest);

    std::fs::write(&manifest, &unsealed_manifest)?;
    let caught_up = reader.try_catch_up()?;
    assert_eq!(caught_up.after().visible_tip().height, APPENDED_TIP);
    assert_eq!(
        reader.sealed_segment_ends().last().map(|end| end.height),
        Some(STRIDE_END)
    );
    Ok(())
}

/// A catch-up names a held stride whose index row was lost.
///
/// The reader holds the first stride when the writer seals the next. The
/// refusal names the stride the manifest records rather than the index's own
/// disagreement with READY.
#[test]
fn catch_up_names_a_held_stride_the_index_lost() -> TestOutcome {
    // The build seals 1..=4096 but leaves 4097..=8192 within a reorg window
    // of its tip; the append seals the second stride.
    let initial_tip = BlockHeight::new(8246);
    let settled_tip = BlockHeight::new(8236);
    let dir = TempDir::new()?;
    let (mut writer, mut reader) = seal_behind_an_open_reader(&dir, initial_tip, settled_tip)?;
    let held = reader.sealed_segment_ends();
    assert_eq!(held.last().map(|end| end.height), Some(STRIDE_END));
    let primary_path = writer.canonical_primary_path().to_path_buf();
    drop(writer.take_canonical_primary()?);
    {
        let raw = open_closed_primary(&primary_path)?;
        let family = raw
            .cf_handle(super::rocksdb::SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("settled_segment_index family is absent")?;
        raw.delete_cf(
            &family,
            super::block_load::encode_block_position(BlockHeight::new(1)),
        )?;
    }

    match reader.try_catch_up() {
        Err(super::CanonicalStoreError::SealedSegmentNotIndexed {
            path,
            start_height,
            end_height,
            indexed_through,
        }) if path == primary_path.join(crate::SEGMENTS_MANIFEST_FILE_NAME)
            && start_height == BlockHeight::new(1)
            && end_height == STRIDE_END
            && indexed_through == Some(BlockHeight::new(8192)) => {}
        other => {
            return Err(format!(
                "a catch-up over a lost held row was not refused by name: {:?}",
                other.map(super::secondary::CanonicalSecondaryCatchupOutcome::after)
            )
            .into());
        }
    }
    assert_eq!(reader.sealed_segment_ends(), held);
    Ok(())
}
