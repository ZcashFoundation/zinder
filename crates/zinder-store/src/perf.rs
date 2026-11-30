//! Rereads of a hot settled range under the constrained page-cache policy.
//!
//! A reader whose memory budget is smaller than the admitted settled corpus
//! opens its segment files under the constrained policy. Wallets reread the
//! same ranges, so after the first pass those reads must come from the page
//! cache, while a one-pass full-payload verification still releases the pages
//! it read. The test fails when a reread fetches more than 5% of the corpus
//! from storage, when reread pages leave the page cache, or when verification
//! leaves them cached.
//!
//! It lives in the crate rather than under `tests/perf/` because only the
//! canonical reader cache selects the constrained policy.

use std::{
    error::Error,
    fs::{self, File},
    path::{Path, PathBuf},
    time::Instant,
};

use tempfile::{NamedTempFile, TempDir};
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, CompactBlockArtifact, CompactChainMetadata,
    CompactShieldedAction, CompactTransaction, CompactTransactionData, Network, TransactionId,
};

use crate::{
    HeightOrder, SettledShieldedSegmentOpenOptions, SettledShieldedSegmentReader,
    SettledShieldedSegmentWriter, ShieldedProjectionSelection, ShieldedSegmentIdentity,
};

#[cfg(target_os = "linux")]
use crate::payload_page_probe;

type TestOutcome<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

const SEGMENTS: u32 = 6;
const SEGMENT_BLOCKS: u32 = 2_048;
const ACTIONS_PER_BLOCK: usize = 8;
const REREADS: usize = 4;
#[cfg(debug_assertions)]
const MAX_REREAD_MS: u128 = 15_000;
#[cfg(not(debug_assertions))]
const MAX_REREAD_MS: u128 = 1_500;

struct ConstrainedCorpus {
    _dir: TempDir,
    readers: Vec<SettledShieldedSegmentReader>,
    bytes: u64,
    #[cfg(target_os = "linux")]
    probes: Vec<payload_page_probe::PayloadPageProbe>,
}

impl ConstrainedCorpus {
    /// Writes the corpus, opens every file under the constrained policy, and
    /// evicts its pages.
    fn open() -> TestOutcome<Self> {
        let dir = TempDir::new()?;
        let mut readers = Vec::new();
        let mut bytes = 0;
        #[cfg(target_os = "linux")]
        let mut probes = Vec::new();
        for segment in 0..SEGMENTS {
            let (path, identity) = write_segment(dir.path(), segment)?;
            bytes += fs::metadata(&path)?.len();
            let reader = SettledShieldedSegmentReader::open_file_with_scan_policy(
                File::open(&path)?,
                &identity,
                SettledShieldedSegmentOpenOptions::default(),
                true,
            )?;
            #[cfg(target_os = "linux")]
            {
                // The format header fits in the first page. Exclude that page and the index boundary.
                let probe = payload_page_probe::PayloadPageProbe::open(
                    &path,
                    1,
                    reader.index().index_offset(),
                )?;
                probe.evict()?;
                probes.push(probe);
            }
            readers.push(reader);
        }
        Ok(Self {
            _dir: dir,
            readers,
            bytes,
            #[cfg(target_os = "linux")]
            probes,
        })
    }
}

#[test]
fn constrained_reader_rereads_a_hot_range_from_the_page_cache() -> TestOutcome {
    let corpus = ConstrainedCorpus::open()?;
    let (cold_ms, cold_read, first_pass) = measured_scan(&corpus.readers)?;
    assert_eq!(first_pass.0, usize::try_from(SEGMENTS * SEGMENT_BLOCKS)?);
    // A tmpfs or a kernel without task I/O accounting reports no storage reads.
    let storage_accounted = cold_read.is_some_and(|bytes| bytes * 2 >= corpus.bytes);
    let mut reread_ms = Vec::with_capacity(REREADS);
    let mut reread_bytes = Vec::with_capacity(REREADS);
    for _ in 0..REREADS {
        let (elapsed_ms, read, pass) = measured_scan(&corpus.readers)?;
        assert_eq!(pass, first_pass);
        reread_ms.push(elapsed_ms);
        reread_bytes.push(read);
        if storage_accounted {
            let read = read.ok_or("task I/O accounting stopped reporting")?;
            assert!(
                read * 20 <= corpus.bytes,
                "a reread fetched {read} of {} corpus bytes from storage",
                corpus.bytes
            );
        }
    }
    let residency = verify_and_sample_residency(&corpus, storage_accounted)?;
    #[allow(
        clippy::print_stderr,
        reason = "reports cold and reread timings, storage reads, and page residency"
    )]
    {
        eprintln!(
            "zshrng02_constrained_reread segments={SEGMENTS} blocks={} payload_bytes={} corpus_bytes={} cold_ms={cold_ms} cold_read_bytes={cold_read:?} reread_ms={reread_ms:?} reread_read_bytes={reread_bytes:?} storage_accounted={storage_accounted} {residency}",
            first_pass.0, first_pass.1, corpus.bytes,
        );
    }
    let slowest = reread_ms.iter().copied().max().unwrap_or_default();
    assert!(
        slowest < MAX_REREAD_MS,
        "a constrained reread exceeded {MAX_REREAD_MS} ms: {slowest} ms"
    );
    Ok(())
}

/// Checks that the rereads left the corpus cached and that a one-pass
/// verification releases it.
///
/// Sampling a page that is not cached starts a read of that page, so the
/// corpus is sampled only after the rereads. A cold pass that fetched most of
/// the corpus from storage shows that the filesystem honours page release, so
/// only then must verification leave the corpus uncached.
#[cfg(target_os = "linux")]
fn verify_and_sample_residency(
    corpus: &ConstrainedCorpus,
    release_observed: bool,
) -> TestOutcome<String> {
    let reread = sample_corpus_pages(&corpus.probes)?;
    if let Some(reread) = reread {
        assert!(reread.mostly_resident(), "rereads retained {reread:?}");
    }
    for reader in &corpus.readers {
        reader.verify_full_payload()?;
    }
    let verified = sample_corpus_pages(&corpus.probes)?;
    if release_observed && let Some(verified) = verified {
        assert!(
            verified.confirms_eviction(),
            "one-pass verification retained {verified:?}"
        );
    }
    Ok(format!(
        "reread_residency={reread:?} verified_residency={verified:?}"
    ))
}

#[cfg(not(target_os = "linux"))]
fn verify_and_sample_residency(
    corpus: &ConstrainedCorpus,
    _release_observed: bool,
) -> TestOutcome<String> {
    for reader in &corpus.readers {
        reader.verify_full_payload()?;
    }
    Ok("residency=unavailable".to_owned())
}

/// Reads every segment's full range through the served projection path and
/// returns the elapsed milliseconds, the bytes this thread fetched from
/// storage, and the block and payload byte counts.
fn measured_scan(
    readers: &[SettledShieldedSegmentReader],
) -> TestOutcome<(u128, Option<u64>, (usize, usize))> {
    let read_before = thread_storage_read_bytes();
    let started = Instant::now();
    let mut blocks = 0;
    let mut payload_bytes = 0;
    for reader in readers {
        let identity = reader.identity();
        let range = BlockHeightRange::inclusive(identity.start_height, identity.end_block.height);
        let projected = reader.read_projected_range(
            range,
            HeightOrder::Ascending,
            ShieldedProjectionSelection::DEFAULT_SHIELDED,
        )?;
        blocks += projected.len();
        payload_bytes += projected
            .iter()
            .map(zinder_proto::compat::lightwalletd::EncodedBlock::payload_len)
            .sum::<usize>();
    }
    let elapsed_ms = started.elapsed().as_millis();
    let read = read_before
        .zip(thread_storage_read_bytes())
        .map(|(before, after)| after.saturating_sub(before));
    Ok((elapsed_ms, read, (blocks, payload_bytes)))
}

fn write_segment(dir: &Path, segment: u32) -> TestOutcome<(PathBuf, ShieldedSegmentIdentity)> {
    let first = 1 + segment * SEGMENT_BLOCKS;
    let end_height = BlockHeight::new(first + SEGMENT_BLOCKS - 1);
    let path = dir.join(format!("seg-{segment:03}.zshrng02"));
    let mut writer = SettledShieldedSegmentWriter::create(
        &path,
        NamedTempFile::new_in(dir)?,
        ShieldedSegmentIdentity::span(
            Network::ZcashMainnet,
            1,
            BlockHeight::new(first),
            BlockId::new(end_height, block_hash(end_height.value())),
        ),
    )?;
    let metadata = CompactChainMetadata {
        sapling_commitment_tree_size: 1_000_000,
        orchard_commitment_tree_size: 2_000_000,
        ironwood_commitment_tree_size: 0,
    };
    for height in first..=end_height.value() {
        let seed = height.to_le_bytes()[0];
        let action = CompactShieldedAction {
            nullifier: [seed; 32],
            commitment: [seed ^ 1; 32],
            ephemeral_key: [seed ^ 2; 32],
            ciphertext: [seed ^ 3; 52],
        };
        let transaction = CompactTransaction {
            index: 1,
            transaction_id: TransactionId::from_bytes(block_hash(height).as_bytes()),
            data: CompactTransactionData {
                fee_zat: Some(10_000),
                orchard_actions: vec![action; ACTIONS_PER_BLOCK],
                ..CompactTransactionData::default()
            },
        };
        let block = CompactBlockArtifact::new(
            BlockId::new(BlockHeight::new(height), block_hash(height)),
            block_hash(height - 1),
            1_730_000_000 + height,
            vec![transaction],
            metadata,
        )?;
        writer.push(&block, 256 + ACTIONS_PER_BLOCK * 512)?;
    }
    Ok((path, writer.finish()?))
}

fn block_hash(seed: u32) -> BlockHash {
    let mut bytes = [0_u8; 32];
    bytes[..4].copy_from_slice(&seed.to_le_bytes());
    bytes[28..].copy_from_slice(&seed.to_be_bytes());
    BlockHash::from_bytes(bytes)
}

/// Returns the bytes this thread has caused to be fetched from storage.
fn thread_storage_read_bytes() -> Option<u64> {
    let counters = fs::read_to_string("/proc/thread-self/io").ok()?;
    counters
        .lines()
        .find_map(|line| line.strip_prefix("read_bytes:"))?
        .trim()
        .parse()
        .ok()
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
