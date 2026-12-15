use std::error::Error;

use rust_rocksdb::statistics::Ticker;
use tempfile::TempDir;
use zinder_core::{BlockHash, BlockHeight, BlockHeightRange, Network, TransactionId};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreRequirements, EncodedCompactBlockOutput,
    EncodedCompactBlockPayload, EncodedCompactBlockRangeRequest, HeightOrder,
    RocksDbCanonicalSecondary, RocksDbResourceBudget, RocksDbStatisticsLevel,
    ShieldedProjectionSelection,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    network_upgrade_fixtures::sample_regtest_upgrade_activations,
};

type TestOutcome<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

fn tip_request(tip: BlockHeight) -> EncodedCompactBlockRangeRequest {
    EncodedCompactBlockRangeRequest {
        range: BlockHeightRange::inclusive(BlockHeight::new(2), tip),
        order: HeightOrder::Ascending,
        selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
        include_transparent: false,
        include_pq_transparent: false,
        output: EncodedCompactBlockOutput::Blocks,
        max_bytes: 2 * 1024 * 1024,
        enforce_wire_fee_limit: true,
    }
}

fn assert_cold_and_warm(
    reader: &RocksDbCanonicalSecondary,
    tip: BlockHeight,
    expected_hash: BlockHash,
) -> TestOutcome {
    let calls = || reader.rocksdb_ticker_count(Ticker::NumberMultigetCalls);
    let before = calls();
    let cold = reader
        .encoded_compact_block_range_up_to(tip_request(tip), None)?
        .ok_or("missing cold live-tail range")?;
    assert_eq!(cold.block_count, usize::try_from(tip.value() - 1)?);
    assert_eq!(cold.last_link.block_hash, expected_hash);
    let after = calls();
    assert_eq!(after - before, 3, "cold tip range uses three MultiGets");

    let warm = reader
        .encoded_compact_block_range_up_to(tip_request(tip), None)?
        .ok_or("missing warm live-tail range")?;
    assert_eq!(warm.last_link, cold.last_link);
    assert_eq!(warm.block_count, cold.block_count);
    let (EncodedCompactBlockPayload::Blocks(cold), EncodedCompactBlockPayload::Blocks(warm)) =
        (cold.payload, warm.payload)
    else {
        return Err("expected individual compact blocks".into());
    };
    for (cold_frame, warm_frame) in cold.iter().zip(&warm) {
        assert_eq!(cold_frame, warm_frame);
        assert_eq!(
            cold_frame.as_length_prefixed().as_ptr(),
            warm_frame.as_length_prefixed().as_ptr()
        );
    }
    assert_eq!(calls(), after, "warm tip range performs zero MultiGets");
    Ok(())
}

#[test]
fn tip_range_multigets_on_open_append_and_reorg_then_reuses_warm_frames() -> TestOutcome {
    let activations = sample_regtest_upgrade_activations();
    let initial_tip = BlockHeight::new(41);
    let appended_tip = BlockHeight::new(42);
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(appended_tip.value());
    let initial_hash = chain
        .block_at(initial_tip)
        .ok_or("absent initial tip")?
        .hash;
    let appended_hash = chain
        .block_at(appended_tip)
        .ok_or("absent appended tip")?
        .hash;
    let chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
        TransactionId::from_bytes([42; 32]),
        appended_tip,
        appended_hash,
        vec![42],
    ));
    let baseline = CanonicalBaseline::new(&chain)
        .through(initial_tip)
        .with_settled_tip(BlockHeight::new(1));
    let mut writer = CanonicalWriterFixture::publish(&baseline, &activations)?;
    let dir = TempDir::new()?;
    let mut resources = RocksDbResourceBudget::for_local_tests();
    resources.statistics_level = RocksDbStatisticsLevel::Tickers;
    let mut reader = RocksDbCanonicalSecondary::open_ready(
        writer.canonical_primary_path(),
        dir.path().join("secondary"),
        &activations,
        CanonicalStoreRequirements::default(),
        CanonicalReorgPolicy::new(100)?,
        resources,
    )?;
    assert_cold_and_warm(&reader, initial_tip, initial_hash)?;

    let unchanged = reader.try_catch_up()?;
    assert_eq!(unchanged.before(), unchanged.after());
    let warm_calls = reader.rocksdb_ticker_count(Ticker::NumberMultigetCalls);
    let _ = reader.encoded_compact_block_range_up_to(tip_request(initial_tip), None)?;
    assert_eq!(
        reader.rocksdb_ticker_count(Ticker::NumberMultigetCalls),
        warm_calls
    );

    writer.append_live_block(&chain)?;
    reader.try_catch_up()?;
    assert_cold_and_warm(&reader, appended_tip, appended_hash)?;

    let fork = chain.fork_at(appended_tip)?.extend_blocks(1);
    let replacement_hash = fork.block_at(appended_tip).ok_or("absent fork tip")?.hash;
    assert_ne!(replacement_hash, appended_hash);
    writer.replace_live_blocks(&fork, appended_tip)?;
    reader.try_catch_up()?;
    assert_cold_and_warm(&reader, appended_tip, replacement_hash)?;
    drop(reader);
    let reopened = RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
        writer.canonical_primary_path(),
        dir.path().join("reopened"),
        Network::ZcashRegtest,
        CanonicalStoreRequirements::default(),
        CanonicalReorgPolicy::new(100)?,
        resources,
    )?;
    assert_cold_and_warm(&reopened, appended_tip, replacement_hash)?;
    Ok(())
}

fn shielded_request(range: BlockHeightRange) -> EncodedCompactBlockRangeRequest {
    EncodedCompactBlockRangeRequest {
        range,
        ..tip_request(range.end)
    }
}

fn read_frames(
    reader: &RocksDbCanonicalSecondary,
    range: BlockHeightRange,
) -> TestOutcome<(Vec<zinder_proto::compat::lightwalletd::EncodedBlock>, u64)> {
    let calls = || reader.rocksdb_ticker_count(Ticker::NumberMultigetCalls);
    let before = calls();
    let read = reader
        .encoded_compact_block_range_up_to(shielded_request(range), None)?
        .ok_or("missing live-tail range")?;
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

// Declared before `_dir` so the reader closes before its directory is removed.
struct SettledFixture {
    chain: ChainFixture,
    writer: CanonicalWriterFixture,
    reader: RocksDbCanonicalSecondary,
    _dir: TempDir,
}

const SETTLED_TIP: BlockHeight = BlockHeight::new(39);
const INITIAL_TIP: BlockHeight = BlockHeight::new(41);

impl SettledFixture {
    /// Publishes blocks through 41, settled through 39, with blocks through
    /// `chain_tip` left to append, and opens a reader. The writer and reader
    /// share `reorg_window`.
    fn open(chain_tip: u32, reorg_window: u32) -> TestOutcome<Self> {
        let activations = sample_regtest_upgrade_activations();
        let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(chain_tip);
        let mut with_rows = chain.clone();
        for height in INITIAL_TIP.value() + 1..=chain_tip {
            let height = BlockHeight::new(height);
            let hash = chain.block_at(height).ok_or("absent appended block")?.hash;
            let marker = u8::try_from(height.value())?;
            with_rows = with_rows.with_transaction_rows(FixtureTransactionRows::coinbase(
                TransactionId::from_bytes([marker; 32]),
                height,
                hash,
                vec![marker],
            ));
        }
        let chain = with_rows;
        let reorg_policy = CanonicalReorgPolicy::new(reorg_window)?;
        let baseline = CanonicalBaseline::new(&chain)
            .through(INITIAL_TIP)
            .with_settled_tip(SETTLED_TIP)
            .with_reorg_policy(reorg_policy);
        let writer = CanonicalWriterFixture::publish(&baseline, &activations)?;
        let dir = TempDir::new()?;
        let mut resources = RocksDbResourceBudget::for_local_tests();
        resources.statistics_level = RocksDbStatisticsLevel::Tickers;
        let reader = RocksDbCanonicalSecondary::open_ready(
            writer.canonical_primary_path(),
            dir.path().join("secondary"),
            &activations,
            CanonicalStoreRequirements::default(),
            reorg_policy,
            resources,
        )?;
        assert!(reader.sealed_segment_ends().is_empty());
        Ok(Self {
            chain,
            writer,
            reader,
            _dir: dir,
        })
    }

    /// Appends the next block and settles `settled_height` with it.
    fn append_settling(&mut self, settled_height: u32) -> TestOutcome {
        let settled = self
            .chain
            .block_at(BlockHeight::new(settled_height))
            .ok_or("absent settled block")?;
        self.writer.append_live_block_with_settled_tip(
            &self.chain,
            zinder_core::BlockId::new(settled.height, settled.hash),
        )?;
        Ok(())
    }
}

// No stride is sealed, so every settled block is served from the live tail.
fn settled_range() -> BlockHeightRange {
    BlockHeightRange::inclusive(BlockHeight::new(2), SETTLED_TIP)
}

/// Reads the settled range cold and then warm, returning the cold frames and
/// the `MultiGet` calls the cold read performed.
fn read_settled_cold_then_warm(
    reader: &RocksDbCanonicalSecondary,
) -> TestOutcome<(Vec<zinder_proto::compat::lightwalletd::EncodedBlock>, u64)> {
    let (cold, cold_multigets) = read_frames(reader, settled_range())?;
    assert!(cold_multigets > 0);
    let (warm, warm_multigets) = read_frames(reader, settled_range())?;
    assert_eq!(warm, cold);
    assert_eq!(
        warm_multigets, 0,
        "warm settled range performs zero MultiGets"
    );
    Ok((cold, cold_multigets))
}

fn assert_settled_frames_retained(
    reader: &RocksDbCanonicalSecondary,
    cold: &[zinder_proto::compat::lightwalletd::EncodedBlock],
) -> TestOutcome {
    assert_frames_retained(reader, settled_range(), cold)
}

fn assert_frames_retained(
    reader: &RocksDbCanonicalSecondary,
    range: BlockHeightRange,
    cold: &[zinder_proto::compat::lightwalletd::EncodedBlock],
) -> TestOutcome {
    let (kept, multigets) = read_frames(reader, range)?;
    assert_eq!(kept, cold);
    assert_eq!(multigets, 0, "catch-up retains immutable settled frames");
    for (cold_frame, kept_frame) in cold.iter().zip(&kept) {
        assert_eq!(
            cold_frame.as_length_prefixed().as_ptr(),
            kept_frame.as_length_prefixed().as_ptr()
        );
    }
    Ok(())
}

fn assert_settled_frames_cleared(
    reader: &RocksDbCanonicalSecondary,
    cold: &[zinder_proto::compat::lightwalletd::EncodedBlock],
    cold_multigets: u64,
) -> TestOutcome {
    let (reread, multigets) = read_frames(reader, settled_range())?;
    assert_eq!(reread, cold);
    assert_eq!(multigets, cold_multigets, "catch-up discards the cache");
    for (cold_frame, reread_frame) in cold.iter().zip(&reread) {
        assert_ne!(
            cold_frame.as_length_prefixed().as_ptr(),
            reread_frame.as_length_prefixed().as_ptr()
        );
    }
    Ok(())
}

#[test]
fn settled_unsealed_frames_survive_tip_only_catch_up_until_a_reorg() -> TestOutcome {
    let mut fixture = SettledFixture::open(42, 100)?;
    let (cold, cold_multigets) = read_settled_cold_then_warm(&fixture.reader)?;

    // A tip-only catch-up settles one more block and keeps the settled prefix.
    fixture.append_settling(40)?;
    fixture.reader.try_catch_up()?;
    assert_settled_frames_retained(&fixture.reader, &cold)?;

    // A replacement starts an empty cache even below the replaced height.
    let appended_tip = BlockHeight::new(42);
    let fork = fixture.chain.fork_at(appended_tip)?.extend_blocks(1);
    fixture.writer.replace_live_blocks(&fork, appended_tip)?;
    fixture.reader.try_catch_up()?;
    assert_settled_frames_cleared(&fixture.reader, &cold, cold_multigets)
}

#[test]
fn catch_up_over_an_append_and_its_replacement_discards_settled_frames() -> TestOutcome {
    let mut fixture = SettledFixture::open(42, 100)?;
    let (cold, cold_multigets) = read_settled_cold_then_warm(&fixture.reader)?;

    // The reader catches up once over an append and a replacement of only
    // the appended block, so every event left the previous tip unchanged.
    fixture.append_settling(40)?;
    let appended_tip = BlockHeight::new(42);
    let fork = fixture.chain.fork_at(appended_tip)?.extend_blocks(1);
    fixture.writer.replace_live_blocks(&fork, appended_tip)?;
    let caught_up = fixture.reader.try_catch_up()?;
    assert_eq!(caught_up.after().visible_tip().height, appended_tip);
    assert_settled_frames_cleared(&fixture.reader, &cold, cold_multigets)
}

#[test]
fn periodic_full_authentication_catch_up_discards_settled_frames() -> TestOutcome {
    // With a two-block window, the third catch-up re-derives the replay tail.
    let mut fixture = SettledFixture::open(44, 2)?;
    let (cold, cold_multigets) = read_settled_cold_then_warm(&fixture.reader)?;

    for settled_height in [40, 41] {
        fixture.append_settling(settled_height)?;
        fixture.reader.try_catch_up()?;
        assert_settled_frames_retained(&fixture.reader, &cold)?;
    }
    fixture.append_settling(42)?;
    fixture.reader.try_catch_up()?;
    assert_settled_frames_cleared(&fixture.reader, &cold, cold_multigets)
}

#[test]
fn settled_frames_survive_catch_ups_over_several_contiguous_appends() -> TestOutcome {
    let mut fixture = SettledFixture::open(46, 100)?;
    let (cold, _) = read_settled_cold_then_warm(&fixture.reader)?;

    // Each catch-up spans several appends, so `appended_through` chains
    // from one event to the next before the cache follows the new view.
    fixture.append_settling(40)?;
    fixture.append_settling(41)?;
    let caught_up = fixture.reader.try_catch_up()?;
    assert_eq!(caught_up.after().visible_tip().height, BlockHeight::new(43));
    assert_settled_frames_retained(&fixture.reader, &cold)?;

    // Warm the newly settled heights too, then follow three more appends.
    let widened = BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(41));
    let (widened_cold, widened_multigets) = read_frames(&fixture.reader, widened)?;
    assert!(widened_multigets > 0, "heights 40 and 41 start cold");
    assert_frames_retained(&fixture.reader, widened, &widened_cold)?;
    for settled_height in [42, 43, 44] {
        fixture.append_settling(settled_height)?;
    }
    let caught_up = fixture.reader.try_catch_up()?;
    assert_eq!(caught_up.after().visible_tip().height, BlockHeight::new(46));
    assert_frames_retained(&fixture.reader, widened, &widened_cold)?;
    assert_settled_frames_retained(&fixture.reader, &cold)
}
