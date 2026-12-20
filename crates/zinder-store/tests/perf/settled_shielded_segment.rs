//! Performance gate for `ZSHRNG01` range projection over `#554`-shaped Mainnet ranges.

use std::{error::Error, fs, io, path::PathBuf, sync::Arc, time::Instant};

use bytes::Bytes;
use parking_lot::Mutex;
use tempfile::{NamedTempFile, TempDir};
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, CompactBlock, CompactChainMetadata,
    CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction, CompactTransaction,
    CompactTransactionData, Network, TransactionId,
};
use zinder_proto::compat::lightwalletd::EncodedBlockBatcher;
use zinder_segments::shielded::{
    ShieldedBoundedBatchReadRequest, ShieldedFetchedSlab, ShieldedIndexSlice,
    ShieldedRangeByteBudget, ShieldedReadScratch, ShieldedSlabDecodeRequest,
};
use zinder_store::{
    ByteRange, HeightOrder, PositionalByteSource, SettledShieldedSegmentOpenOptions,
    SettledShieldedSegmentReader, SettledShieldedSegmentWriter, ShieldedProjectionSelection,
    ShieldedSegmentIdentity,
};

type TestOutcome<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

#[cfg(target_os = "linux")]
#[path = "../common/payload_page_probe.rs"]
mod payload_page_probe;

const TOTAL_BLOCKS: u32 = 165_205;
const SEGMENT_BLOCKS: u32 = 4_096;
const TARGET_ORCHARD_ACTIONS: usize = 256_055;
const FIRST_HEIGHT: u32 = 3_428_143;
const WARM_SCAN_BLOCKS: u32 = 8 * SEGMENT_BLOCKS;

#[cfg(debug_assertions)]
const MAX_NULLIFIER_SCAN_MS: u128 = 15_000;
#[cfg(not(debug_assertions))]
const MAX_NULLIFIER_SCAN_MS: u128 = 500;
#[cfg(debug_assertions)]
const MAX_WARM_SCAN_MS: u128 = 15_000;
#[cfg(not(debug_assertions))]
const MAX_WARM_SCAN_MS: u128 = 1_500;

fn deterministic_hash(seed: u32) -> BlockHash {
    let mut bytes = [0_u8; 32];
    bytes[..4].copy_from_slice(&seed.to_le_bytes());
    bytes[28..].copy_from_slice(&seed.to_be_bytes());
    BlockHash::from_bytes(bytes)
}

fn orchard_action(seed: u8) -> CompactShieldedAction {
    CompactShieldedAction {
        nullifier: [seed; 32],
        commitment: [seed.wrapping_add(1); 32],
        ephemeral_key: [seed.wrapping_add(2); 32],
        ciphertext: [seed.wrapping_add(3); 52],
    }
}

fn sapling_spend(seed: u8) -> CompactSaplingSpend {
    CompactSaplingSpend {
        nullifier: [seed; 32],
    }
}

fn sapling_output(seed: u8) -> CompactSaplingOutput {
    CompactSaplingOutput {
        commitment: [seed; 32],
        ephemeral_key: [seed.wrapping_add(1); 32],
        ciphertext: [seed.wrapping_add(2); 52],
    }
}

fn segment_path(dir: &TempDir, seg_idx: usize) -> PathBuf {
    dir.path().join(format!("seg-{seg_idx:03}.zshrng01"))
}

fn build_corpus_templates() -> (
    CompactTransaction,
    CompactTransaction,
    CompactTransaction,
    CompactChainMetadata,
) {
    let orchard_tx = CompactTransaction {
        index: 1,
        transaction_id: TransactionId::from_bytes([0x44; 32]),
        data: CompactTransactionData {
            fee_zat: Some(10_000),
            orchard_actions: vec![orchard_action(0x11); 2],
            ..CompactTransactionData::default()
        },
    };
    let tail_orchard_tx = CompactTransaction {
        index: 1,
        transaction_id: TransactionId::from_bytes([0x45; 32]),
        data: CompactTransactionData {
            fee_zat: Some(10_000),
            orchard_actions: vec![orchard_action(0x21); 3],
            ..CompactTransactionData::default()
        },
    };
    let sapling_deposit_tx = CompactTransaction {
        index: 1,
        transaction_id: TransactionId::from_bytes([0x55; 32]),
        data: CompactTransactionData {
            fee_zat: Some(10_000),
            sapling_spends: vec![sapling_spend(0x31)],
            sapling_outputs: vec![sapling_output(0x32)],
            ..CompactTransactionData::default()
        },
    };
    let metadata = CompactChainMetadata {
        sapling_commitment_tree_size: 1_000_000,
        orchard_commitment_tree_size: 2_000_000,
        ironwood_commitment_tree_size: 0,
    };
    (orchard_tx, tail_orchard_tx, sapling_deposit_tx, metadata)
}

fn select_perf_block_txs(
    abs: u32,
    orchard_written: &mut usize,
    orchard_tx: &CompactTransaction,
    tail_orchard_tx: &CompactTransaction,
    sapling_deposit_tx: &CompactTransaction,
) -> Vec<CompactTransaction> {
    let remaining_orchard = TARGET_ORCHARD_ACTIONS.saturating_sub(*orchard_written);
    if remaining_orchard == 3 {
        *orchard_written += 3;
        vec![tail_orchard_tx.clone()]
    } else if remaining_orchard >= 4 && (abs % 5 < 4 || abs + 2_000 >= TOTAL_BLOCKS) {
        *orchard_written += 2;
        vec![orchard_tx.clone()]
    } else if abs % 10 == 4 {
        vec![sapling_deposit_tx.clone()]
    } else {
        Vec::new()
    }
}

fn write_perf_segment(
    dir: &TempDir,
    seg_idx: usize,
    offset: u32,
    count: u32,
    orchard_written: &mut usize,
) -> TestOutcome<SettledShieldedSegmentReader> {
    let (orchard_tx, tail_orchard_tx, sapling_deposit_tx, metadata) = build_corpus_templates();
    let start = BlockHeight::new(FIRST_HEIGHT + offset);
    let end_height = BlockHeight::new(FIRST_HEIGHT + offset + count - 1);
    let end_block = BlockId::new(end_height, deterministic_hash(end_height.value()));
    let seg_path = segment_path(dir, seg_idx);
    let staged = NamedTempFile::new_in(dir.path())?;
    let mut writer = SettledShieldedSegmentWriter::create(
        &seg_path,
        staged,
        ShieldedSegmentIdentity::span(Network::ZcashMainnet, 1, start, end_block),
    )?;
    for local in 0..count {
        let abs = offset + local;
        let height_val = FIRST_HEIGHT + abs;
        let txs = select_perf_block_txs(
            abs,
            orchard_written,
            &orchard_tx,
            &tail_orchard_tx,
            &sapling_deposit_tx,
        );
        let block = CompactBlock::new(
            BlockId::new(BlockHeight::new(height_val), deterministic_hash(height_val)),
            deterministic_hash(height_val - 1),
            1_730_000_000 + abs,
            txs,
            metadata,
        )?;
        let approx_native = 256 + block.transactions().len() * 512;
        writer.push(&block, approx_native)?;
    }
    let identity = writer.finish()?;
    Ok(SettledShieldedSegmentReader::open(
        &seg_path,
        &identity,
        SettledShieldedSegmentOpenOptions::default(),
    )?)
}

fn build_corpus(
    dir: &TempDir,
    total_blocks: u32,
) -> TestOutcome<Vec<SettledShieldedSegmentReader>> {
    let mut readers = Vec::new();
    let mut offset = 0_u32;
    let mut orchard_written = 0_usize;
    while offset < total_blocks {
        let count = SEGMENT_BLOCKS.min(total_blocks - offset);
        let reader = write_perf_segment(dir, readers.len(), offset, count, &mut orchard_written)?;
        readers.push(reader);
        offset += count;
    }

    if total_blocks == TOTAL_BLOCKS {
        assert_eq!(orchard_written, TARGET_ORCHARD_ACTIONS);
    }
    Ok(readers)
}

fn read_all_segments(
    readers: &[SettledShieldedSegmentReader],
    selection: ShieldedProjectionSelection,
) -> TestOutcome<(usize, usize)> {
    let mut total_blocks = 0_usize;
    let mut total_bytes = 0_usize;
    for reader in readers {
        let identity = reader.identity();
        let blocks = reader.read_projected_range(
            BlockHeightRange::inclusive(identity.start_height, identity.end_block.height),
            HeightOrder::Ascending,
            selection,
        )?;
        total_blocks += blocks.len();
        total_bytes += blocks
            .iter()
            .map(zinder_proto::compat::lightwalletd::EncodedBlock::payload_len)
            .sum::<usize>();
    }
    Ok((total_blocks, total_bytes))
}

#[test]
fn z554_nullifier_projection_across_165k_blocks_stays_under_budget() -> TestOutcome {
    let dir = TempDir::new()?;
    let readers = build_corpus(&dir, TOTAL_BLOCKS)?;

    let start_default_nf = Instant::now();
    let (nf_all_blocks, nf_all_bytes) =
        read_all_segments(&readers, ShieldedProjectionSelection::DEFAULT_NULLIFIERS)?;
    let default_nf_ms = start_default_nf.elapsed().as_millis();

    let orchard_only_nf = ShieldedProjectionSelection::new(false, true, false, true);
    let start_orchard_nf = Instant::now();
    let (nf_orchard_blocks, nf_orchard_bytes) = read_all_segments(&readers, orchard_only_nf)?;
    let orchard_nf_ms = start_orchard_nf.elapsed().as_millis();

    let start_default_range = Instant::now();
    let (default_blocks, default_bytes) =
        read_all_segments(&readers, ShieldedProjectionSelection::DEFAULT_SHIELDED)?;
    let default_range_ms = start_default_range.elapsed().as_millis();

    assert_eq!(nf_all_blocks, usize::try_from(TOTAL_BLOCKS)?);
    assert_eq!(nf_orchard_blocks, usize::try_from(TOTAL_BLOCKS)?);
    assert_eq!(default_blocks, usize::try_from(TOTAL_BLOCKS)?);
    assert!(nf_orchard_bytes < nf_all_bytes);
    assert!(nf_all_bytes < default_bytes);

    #[allow(
        clippy::print_stderr,
        reason = "perf gate reports measured durations across the 165,205-block corpus"
    )]
    {
        eprintln!(
            "zshrng01_perf blocks={} segments={} default_nf_ms={} orchard_nf_ms={} default_range_ms={} nf_all_bytes={} nf_orchard_bytes={} default_bytes={}",
            TOTAL_BLOCKS,
            readers.len(),
            default_nf_ms,
            orchard_nf_ms,
            default_range_ms,
            nf_all_bytes,
            nf_orchard_bytes,
            default_bytes,
        );
    }

    assert!(
        default_nf_ms <= MAX_NULLIFIER_SCAN_MS && orchard_nf_ms <= MAX_NULLIFIER_SCAN_MS,
        "nullifier projection exceeded budget ({MAX_NULLIFIER_SCAN_MS} ms): default_nf={default_nf_ms} ms, orchard_nf={orchard_nf_ms} ms"
    );
    Ok(())
}

#[test]
fn unbounded_warm_cache_range_scan_preserves_residency_and_throughput() -> TestOutcome {
    let dir = TempDir::new()?;
    let readers = build_corpus(&dir, WARM_SCAN_BLOCKS)?;
    let scan = || read_all_segments(&readers, ShieldedProjectionSelection::DEFAULT_SHIELDED);
    #[cfg(target_os = "linux")]
    let probes = {
        let mut probes = Vec::with_capacity(readers.len());
        for (idx, reader) in readers.iter().enumerate() {
            // The format header fits in the first page. Exclude that page and the index boundary.
            let probe = payload_page_probe::PayloadPageProbe::open(
                &segment_path(&dir, idx),
                1,
                reader.index().index_offset(),
            )?;
            probe.evict()?;
            probes.push(probe);
        }
        probes
    };
    #[cfg(target_os = "linux")]
    let calibration = sample_corpus_pages(&probes)?;
    #[cfg(target_os = "linux")]
    let calibrated = calibration.is_some_and(payload_page_probe::PageResidency::confirms_eviction);
    #[cfg(not(target_os = "linux"))]
    let calibrated = false;
    let first_pass_label = if calibrated {
        "cold_ms"
    } else {
        "first_pass_ms"
    };

    let started = Instant::now();
    let first_pass = scan()?;
    let first_pass_ms = started.elapsed().as_millis();
    assert_eq!(first_pass.0, usize::try_from(WARM_SCAN_BLOCKS)?);
    assert!(first_pass.1 > 4 * 1024 * 1024);
    assert_eq!(scan()?, first_pass);
    #[cfg(target_os = "linux")]
    let warm_before = sample_corpus_pages(&probes)?;

    let started = Instant::now();
    let warm = scan()?;
    let warm_ms = started.elapsed().as_millis();
    #[cfg(target_os = "linux")]
    let residency = {
        let warm_after = sample_corpus_pages(&probes)?;
        if calibrated {
            for sample in [warm_before, warm_after] {
                let pages = sample.ok_or("residency probe stopped working after calibration")?;
                assert!(pages.mostly_resident(), "warm scan retained {pages:?}");
            }
        }
        format!("calibration={calibration:?} warm_before={warm_before:?} warm_after={warm_after:?}")
    };
    #[cfg(not(target_os = "linux"))]
    let residency = "residency=unavailable";
    #[allow(
        clippy::print_stderr,
        reason = "reports first-pass and warm scan timings and page residency"
    )]
    {
        eprintln!(
            "zshrng01_warm_cache segments={} blocks={} payload_bytes={} {first_pass_label}={first_pass_ms} warm_ms={warm_ms} calibrated={calibrated} {residency}",
            readers.len(),
            warm.0,
            warm.1,
        );
    }
    assert_eq!(warm, first_pass);
    assert!(
        warm_ms < MAX_WARM_SCAN_MS,
        "warm scan exceeded {MAX_WARM_SCAN_MS} ms: {warm_ms} ms"
    );
    Ok(())
}

#[cfg(target_os = "linux")]
fn sample_corpus_pages(
    probes: &[payload_page_probe::PayloadPageProbe],
) -> std::io::Result<Option<payload_page_probe::PageResidency>> {
    let mut total = payload_page_probe::PageResidency::default();
    for probe in probes {
        let Some(sample) = probe.sample()? else {
            return Ok(None);
        };
        total.resident += sample.resident;
        total.total += sample.total;
    }
    Ok(Some(total))
}

struct CountingByteSource {
    bytes: Bytes,
    reads: Mutex<Vec<ByteRange>>,
}

impl CountingByteSource {
    fn new(raw: Vec<u8>) -> Arc<Self> {
        Arc::new(Self {
            bytes: Bytes::from(raw),
            reads: Mutex::new(Vec::new()),
        })
    }

    fn take_reads(&self) -> Vec<ByteRange> {
        std::mem::take(&mut *self.reads.lock())
    }
}

impl PositionalByteSource for CountingByteSource {
    fn total_len(&self) -> io::Result<u64> {
        self.bytes.total_len()
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.reads.lock().push(ByteRange::new(offset, buf.len()));
        self.bytes.read_exact_at(offset, buf)
    }

    fn read_vec_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.reads.lock().push(ByteRange::new(offset, len));
        self.bytes.read_vec_at(offset, len)
    }
}

fn assert_zero_copy_slab_batching(
    reader: &SettledShieldedSegmentReader<Arc<CountingByteSource>>,
    step: &zinder_segments::shielded::ShieldedReadStep,
    verified_index: zinder_segments::shielded::VerifiedShieldedIndexSlice<'_>,
    slab_bytes: &Bytes,
    backing_bytes: usize,
) -> TestOutcome {
    let slab_start_addr = slab_bytes.as_ptr() as usize;
    let slab_end_addr = slab_start_addr + slab_bytes.len();
    let mut scratch = ShieldedReadScratch::default();

    // Steady-state batcher emits the entire slab zero-copy (no Copy #2).
    let mut steady_batcher = EncodedBlockBatcher::new(false);
    reader
        .index()
        .as_portable()
        .verify_and_decode_shared_slab_into_batcher(
            ShieldedSlabDecodeRequest {
                step,
                fetched: ShieldedFetchedSlab::from_shared(
                    Some(slab_bytes.clone()),
                    Some(verified_index),
                ),
                selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
                order: HeightOrder::Ascending,
            },
            backing_bytes,
            &mut scratch,
            &mut steady_batcher,
        )?;
    let steady_frames = steady_batcher.finish();
    assert_eq!(steady_frames.len(), 1);
    assert_eq!(
        steady_frames[0].as_bytes().as_ptr() as usize,
        slab_start_addr,
        "steady-state ascending passthrough slab must emit zero-copy without Copy #2"
    );
    assert_eq!(steady_frames[0].as_bytes().len(), slab_bytes.len());

    // Opening-frame batcher splits an 8-32 KiB first frame and slices the remainder zero-copy.
    let mut opening_batcher = EncodedBlockBatcher::new(true);
    reader
        .index()
        .as_portable()
        .verify_and_decode_shared_slab_into_batcher(
            ShieldedSlabDecodeRequest {
                step,
                fetched: ShieldedFetchedSlab::from_shared(
                    Some(slab_bytes.clone()),
                    Some(verified_index),
                ),
                selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
                order: HeightOrder::Ascending,
            },
            backing_bytes,
            &mut scratch,
            &mut opening_batcher,
        )?;
    let opening_frames = opening_batcher.finish();
    assert_eq!(opening_frames.len(), 2);
    assert!(
        (EncodedBlockBatcher::FIRST_BATCH_BYTES..EncodedBlockBatcher::BATCH_BYTES)
            .contains(&opening_frames[0].as_bytes().len())
    );
    let rest_addr = opening_frames[1].as_bytes().as_ptr() as usize;
    assert!(
        rest_addr > slab_start_addr && rest_addr < slab_end_addr,
        "remainder after opening split must slice slab_bytes zero-copy"
    );
    Ok(())
}

fn assert_interior_boundary_links_and_pread_count(
    reader: &SettledShieldedSegmentReader<Arc<CountingByteSource>>,
    source: &CountingByteSource,
    step: &zinder_segments::shielded::ShieldedReadStep,
    interior: BlockHeightRange,
    slab_bytes: &Bytes,
) -> TestOutcome {
    let low_link = reader
        .index()
        .as_portable()
        .extract_block_link_from_slab_step(step, 64, slab_bytes)?;
    let high_link = reader
        .index()
        .as_portable()
        .extract_block_link_from_slab_step(step, 191, slab_bytes)?;
    assert_eq!(low_link.0.height, interior.start);
    assert_eq!(low_link.0.hash, deterministic_hash(FIRST_HEIGHT + 64));
    assert_eq!(low_link.1, deterministic_hash(FIRST_HEIGHT + 63));
    assert_eq!(high_link.0.height, interior.end);
    assert_eq!(high_link.0.hash, deterministic_hash(FIRST_HEIGHT + 191));
    assert_eq!(high_link.1, deterministic_hash(FIRST_HEIGHT + 190));
    assert_eq!(source.take_reads().len(), 0);

    let mut scratch = ShieldedReadScratch::default();
    let mut bounded_batcher = EncodedBlockBatcher::new(false);
    let bounded = reader
        .append_bounded_projected_frames(
            ShieldedBoundedBatchReadRequest {
                range: interior,
                order: HeightOrder::Ascending,
                budget: ShieldedRangeByteBudget {
                    max_bytes: usize::MAX,
                    allow_oversized_first: true,
                    enforce_wire_fee_limit: true,
                },
                selection: ShieldedProjectionSelection::DEFAULT_SHIELDED,
            },
            &mut scratch,
            &mut bounded_batcher,
        )?
        .ok_or("expected bounded interior plan")?;
    let reads = source.take_reads();
    let expected_reads =
        bounded.plan.steps().len() + usize::from(bounded.plan.needed_index_byte_range().is_some());
    assert_eq!(
        reads.len(),
        expected_reads,
        "interior chunk read must perform 0 extra boundary-link preads"
    );
    Ok(())
}

#[test]
fn interior_chunk_reads_emit_zero_copy_frames_with_zero_extra_boundary_link_preads() -> TestOutcome
{
    let dir = TempDir::new()?;
    let mut orchard_written = 0_usize;
    let file_reader = write_perf_segment(&dir, 0, 0, 256, &mut orchard_written)?;
    let identity = file_reader.identity();
    let raw = fs::read(segment_path(&dir, 0))?;
    let source = CountingByteSource::new(raw);
    let reader = SettledShieldedSegmentReader::open_source(
        Arc::clone(&source),
        &identity,
        SettledShieldedSegmentOpenOptions::default(),
    )?;
    let _ = source.take_reads();

    assert!(
        reader
            .index()
            .cached_endpoint_link(identity.start_height)?
            .is_some()
    );
    assert!(
        reader
            .index()
            .cached_endpoint_link(identity.end_block.height)?
            .is_some()
    );
    assert_eq!(source.take_reads().len(), 0);

    let interior = BlockHeightRange::inclusive(
        BlockHeight::new(FIRST_HEIGHT + 64),
        BlockHeight::new(FIRST_HEIGHT + 191),
    );
    let plan = reader
        .index()
        .plan_block_range(interior, ShieldedProjectionSelection::DEFAULT_SHIELDED)?;
    assert_eq!(plan.steps().len(), 1);
    let step = &plan.steps()[0];
    let slab_range = step
        .slab_byte_range()
        .ok_or("interior shielded step missing slab range")?;
    let index_range = plan
        .needed_index_byte_range()
        .ok_or("portable interior step missing index range")?;

    let raw_index = source.read_vec_at(index_range.offset, index_range.len)?;
    let verified_index = reader
        .index()
        .authenticate_index_slice(ShieldedIndexSlice::new(index_range.offset, &raw_index))?;
    let slab_vec = source.read_vec_at(slab_range.offset, slab_range.len)?;
    let backing_bytes = slab_vec.capacity();
    let slab_bytes = Bytes::from(slab_vec);
    let _ = source.take_reads();

    assert_zero_copy_slab_batching(&reader, step, verified_index, &slab_bytes, backing_bytes)?;
    assert_interior_boundary_links_and_pread_count(&reader, &source, step, interior, &slab_bytes)
}
