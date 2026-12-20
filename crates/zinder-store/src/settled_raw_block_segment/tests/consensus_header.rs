use std::{
    fs::{self, OpenOptions},
    os::unix::fs::FileExt as _,
    path::Path,
};

use bytes::Bytes;
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use zinder_core::{
    BlockHash, BlockHeaderArtifact, BlockHeight, BlockId, wire::encode_internal_block_hash,
};

use super::{
    super::{
        RawBlockCodec, RawBlockRowIndexSlice, RawBlockSegmentHeader, RawBlockSegmentHeaderFields,
        RawBlockSegmentIdentity, RawBlockTransactionSlice, SettledRawBlockSegmentError,
        SettledRawBlockSegmentOpenOptions, SettledRawBlockSegmentReader,
        format::{
            DecodedRowIndexEntry, FRAME_PREFIX_LEN, HEADER_LEN, TxSliceEntry, VALIDATION_INVALID,
            VALIDATION_UNVALIDATED, VALIDATION_VALID,
        },
    },
    FixtureBlock, TEST_NETWORK, TestOutcome, block_hash, write_segment,
};

const LARGE_TX_LEN: usize = 300_000;

struct HeaderFixture {
    block: FixtureBlock,
    header: BlockHeaderArtifact,
    consensus_header: Vec<u8>,
}

struct NoiseBytes(u64);

impl NoiseBytes {
    fn fill(&mut self, len: usize) -> Vec<u8> {
        (0..len)
            .map(|_| {
                self.0 ^= self.0 << 13;
                self.0 ^= self.0 >> 7;
                self.0 ^= self.0 << 17;
                self.0.to_le_bytes()[3]
            })
            .collect()
    }
}

fn header_fixture(
    height: u32,
    parent_hash: BlockHash,
    solution_len: usize,
    tx_lengths: &[usize],
) -> TestOutcome<HeaderFixture> {
    let mut noise = NoiseBytes(0x9e37_79b9_7f4a_7c15 ^ u64::from(height));
    let version = 4_u32;
    let merkle_root_hash = [u8::try_from(height)?; 32];
    let commitment_bytes = [0xc0; 32];
    let block_time = 1_700_000_000_u32 + height;
    let bits = 0x200f_0f0f_u32;
    let nonce: [u8; 32] = noise.fill(32).as_slice().try_into()?;
    let mut consensus_header = Vec::new();
    consensus_header.extend(version.to_le_bytes());
    consensus_header.extend(encode_internal_block_hash(parent_hash));
    consensus_header.extend(merkle_root_hash);
    consensus_header.extend(commitment_bytes);
    consensus_header.extend(block_time.to_le_bytes());
    consensus_header.extend(bits.to_le_bytes());
    consensus_header.extend(nonce);
    match solution_len {
        36 => consensus_header.push(36),
        1344 => consensus_header.extend([253, 64, 5]),
        _ => return Err("unsupported solution length".into()),
    }
    consensus_header.extend(noise.fill(solution_len));
    let hash = BlockHash::from_bytes(Sha256::digest(Sha256::digest(&consensus_header)).into());

    let mut raw_bytes = consensus_header.clone();
    raw_bytes.push(u8::try_from(tx_lengths.len())?);
    let mut tx_slices = Vec::with_capacity(tx_lengths.len());
    for &tx_len in tx_lengths {
        let offset = u32::try_from(raw_bytes.len())?;
        raw_bytes.extend(noise.fill(tx_len));
        tx_slices.push(RawBlockTransactionSlice::new(
            offset,
            u32::try_from(tx_len)?,
        ));
    }
    let header = BlockHeaderArtifact::new(
        BlockHeight::new(height),
        hash,
        parent_hash,
        merkle_root_hash,
        commitment_bytes,
        i64::from(block_time),
        bits,
        nonce,
        version,
        u64::try_from(raw_bytes.len())?,
    );
    Ok(HeaderFixture {
        block: FixtureBlock {
            id: BlockId::new(BlockHeight::new(height), hash),
            parent_hash,
            raw_bytes,
            tx_slices,
        },
        header,
        consensus_header,
    })
}

/// Heights 1-3: a small block, a 36-byte-solution block, and a block whose
/// incompressible body makes every frame longer than its header prefix.
fn header_fixtures() -> TestOutcome<Vec<HeaderFixture>> {
    let first = header_fixture(1, block_hash(0), 1344, &[64, 200])?;
    let second = header_fixture(2, first.block.id.hash, 36, &[96])?;
    let third = header_fixture(3, second.block.id.hash, 1344, &[LARGE_TX_LEN])?;
    Ok(vec![first, second, third])
}

fn write_header_segment(
    dir: &Path,
    name: &str,
    codec: RawBlockCodec,
    fixtures: &[HeaderFixture],
) -> TestOutcome<(std::path::PathBuf, RawBlockSegmentIdentity)> {
    let blocks: Vec<FixtureBlock> = fixtures
        .iter()
        .map(|fixture| FixtureBlock {
            id: fixture.block.id,
            parent_hash: fixture.block.parent_hash,
            raw_bytes: fixture.block.raw_bytes.clone(),
            tx_slices: fixture.block.tx_slices.clone(),
        })
        .collect();
    let (path, identity) = write_segment(dir, name, codec, &blocks)?;
    Ok((
        path,
        RawBlockSegmentIdentity {
            fs_verity_sha256: None,
            ..identity
        },
    ))
}

fn open_reader(
    path: &Path,
    identity: &RawBlockSegmentIdentity,
) -> TestOutcome<SettledRawBlockSegmentReader> {
    Ok(SettledRawBlockSegmentReader::open(
        path,
        identity,
        SettledRawBlockSegmentOpenOptions::default(),
    )?)
}

fn row_state<S: crate::positional_source::PositionalByteSource>(
    reader: &SettledRawBlockSegmentReader<S>,
    height: u32,
) -> Option<u8> {
    let start = reader.identity().start_height.value();
    usize::try_from(height - start)
        .ok()
        .and_then(|row_idx| reader.index().row_validation_state(row_idx))
}

fn flip_file_bytes(path: &Path, offsets: std::ops::Range<u64>) -> TestOutcome {
    let file = OpenOptions::new().read(true).write(true).open(path)?;
    for offset in offsets {
        let mut byte = [0_u8; 1];
        file.read_exact_at(&mut byte, offset)?;
        file.write_all_at(&[byte[0] ^ 0x5a], offset)?;
    }
    file.sync_all()?;
    Ok(())
}

#[test]
fn consensus_header_reads_bounded_prefix_without_verifying_body_for_both_codecs() -> TestOutcome {
    let dir = TempDir::new()?;
    let fixtures = header_fixtures()?;
    for (codec, header_limit) in [(RawBlockCodec::None, 1491), (RawBlockCodec::Zstd, 131_104)] {
        let (path, identity) = write_header_segment(dir.path(), codec.name(), codec, &fixtures)?;
        let reader = open_reader(&path, &identity)?;

        let large = reader.index().plan_block_read(BlockHeight::new(3))?;
        let range = reader.index().consensus_header_range(&large);
        assert_eq!(range.offset, large.slab_byte_range().offset);
        assert_eq!(range.len, header_limit);
        assert!(range.len < large.slab_byte_range().len);
        let small = reader.index().plan_block_read(BlockHeight::new(2))?;
        assert!(reader.index().consensus_header_range(&small).len <= small.slab_byte_range().len);

        for fixture in &fixtures {
            let height = fixture.header.height.value();
            assert_eq!(
                reader.read_consensus_header(&fixture.header)?,
                fixture.consensus_header
            );
            assert_eq!(row_state(&reader, height), Some(VALIDATION_UNVALIDATED));
        }
        for fixture in &fixtures {
            let height = fixture.header.height.value();
            assert_eq!(
                reader.read_raw_block(fixture.header.height)?,
                fixture.block.raw_bytes
            );
            assert_eq!(row_state(&reader, height), Some(VALIDATION_VALID));
            assert_eq!(
                reader.read_consensus_header(&fixture.header)?,
                fixture.consensus_header
            );
            assert_eq!(row_state(&reader, height), Some(VALIDATION_VALID));
        }
    }
    Ok(())
}

#[test]
fn consensus_header_leaves_unread_tail_tamper_to_body_verification() -> TestOutcome {
    let dir = TempDir::new()?;
    let fixtures = header_fixtures()?;
    for codec in [RawBlockCodec::None, RawBlockCodec::Zstd] {
        let (path, identity) = write_header_segment(dir.path(), codec.name(), codec, &fixtures)?;
        let reader = open_reader(&path, &identity)?;
        let frame = reader
            .index()
            .plan_block_read(BlockHeight::new(3))?
            .slab_byte_range();
        let frame_end = frame.offset + u64::try_from(frame.len)?;
        flip_file_bytes(&path, frame_end - 1..frame_end)?;

        assert_eq!(
            reader.read_consensus_header(&fixtures[2].header)?,
            fixtures[2].consensus_header
        );
        assert_eq!(row_state(&reader, 3), Some(VALIDATION_UNVALIDATED));
        assert!(matches!(
            reader.read_raw_block(BlockHeight::new(3)),
            Err(SettledRawBlockSegmentError::PayloadIntegrity(_))
        ));
        assert_eq!(row_state(&reader, 3), Some(VALIDATION_INVALID));
        assert!(matches!(
            reader.read_consensus_header(&fixtures[2].header),
            Err(SettledRawBlockSegmentError::PayloadIntegrity(_))
        ));
    }
    Ok(())
}

#[test]
fn consensus_header_tamper_inside_prefix_latches_invalid_for_both_codecs() -> TestOutcome {
    let dir = TempDir::new()?;
    let fixtures = header_fixtures()?;
    for codec in [RawBlockCodec::None, RawBlockCodec::Zstd] {
        let (path, identity) = write_header_segment(dir.path(), codec.name(), codec, &fixtures)?;
        let reader = open_reader(&path, &identity)?;
        for fixture in &fixtures {
            let height = fixture.header.height.value();
            let frame = reader
                .index()
                .plan_block_read(fixture.header.height)?
                .slab_byte_range();
            let payload = frame.offset + u64::try_from(FRAME_PREFIX_LEN)?;
            flip_file_bytes(&path, payload + 40..payload + 80)?;

            assert!(matches!(
                reader.read_consensus_header(&fixture.header),
                Err(SettledRawBlockSegmentError::PayloadIntegrity(_))
            ));
            assert_eq!(row_state(&reader, height), Some(VALIDATION_INVALID));
            assert!(matches!(
                reader.read_raw_block(fixture.header.height),
                Err(SettledRawBlockSegmentError::PayloadIntegrity(_))
            ));
        }
    }
    Ok(())
}

#[test]
fn consensus_header_refuses_mismatched_requests_without_latching() -> TestOutcome {
    let dir = TempDir::new()?;
    let fixtures = header_fixtures()?;
    let (path, identity) =
        write_header_segment(dir.path(), "requests", RawBlockCodec::Zstd, &fixtures)?;
    let reader = open_reader(&path, &identity)?;

    let other_block = BlockHeaderArtifact {
        block_hash: block_hash(99),
        ..fixtures[0].header
    };
    assert!(matches!(
        reader.read_consensus_header(&other_block),
        Err(SettledRawBlockSegmentError::ChainLinkage(_))
    ));
    let other_height = BlockHeaderArtifact {
        height: BlockHeight::new(2),
        ..fixtures[0].header
    };
    assert!(matches!(
        reader.read_consensus_header(&other_height),
        Err(SettledRawBlockSegmentError::ChainLinkage(_))
    ));
    let outside = BlockHeaderArtifact {
        height: BlockHeight::new(4),
        ..fixtures[0].header
    };
    assert!(matches!(
        reader.read_consensus_header(&outside),
        Err(SettledRawBlockSegmentError::HeightOutOfRange { .. })
    ));
    assert_eq!(row_state(&reader, 1), Some(VALIDATION_UNVALIDATED));
    assert_eq!(row_state(&reader, 2), Some(VALIDATION_UNVALIDATED));

    let wrong_facts = BlockHeaderArtifact {
        bits: fixtures[0].header.bits ^ 1,
        ..fixtures[0].header
    };
    assert!(matches!(
        reader.read_consensus_header(&wrong_facts),
        Err(SettledRawBlockSegmentError::ChainLinkage(_))
    ));
    assert_eq!(row_state(&reader, 1), Some(VALIDATION_UNVALIDATED));
    assert_eq!(
        reader.read_raw_block(wrong_facts.height)?,
        fixtures[0].block.raw_bytes
    );
    assert_eq!(
        reader.read_consensus_header(&fixtures[0].header)?,
        fixtures[0].consensus_header
    );
    Ok(())
}

#[test]
fn consensus_header_prefix_refuses_foreign_plan_and_short_prefix_without_latching() -> TestOutcome {
    let dir = TempDir::new()?;
    let fixtures = header_fixtures()?;
    let (path, identity) =
        write_header_segment(dir.path(), "prefix", RawBlockCodec::Zstd, &fixtures)?;
    let reader = open_reader(&path, &identity)?;
    let raw_segment = fs::read(&path)?;
    let index = reader.index();
    let plan = index.plan_block_read(BlockHeight::new(1))?;
    let rows_range = plan.row_index_byte_range();
    let rows_start = usize::try_from(rows_range.offset)?;
    let verified_rows = index.authenticate_row_index_slice(RawBlockRowIndexSlice::new(
        rows_range.offset,
        &raw_segment[rows_start..rows_start + rows_range.len],
    ))?;
    let range = index.consensus_header_range(&plan);
    let prefix_start = usize::try_from(range.offset)?;
    let prefix = &raw_segment[prefix_start..prefix_start + range.len];
    assert!(matches!(
        index.verify_consensus_header_prefix(
            &plan,
            verified_rows,
            &prefix[..prefix.len() - 1],
            &fixtures[0].header,
        ),
        Err(zinder_segments::SettledRawBlockSegmentError::InvalidFormat(
            _
        ))
    ));
    assert_eq!(row_state(&reader, 1), Some(VALIDATION_UNVALIDATED));
    assert_eq!(
        index.verify_consensus_header_prefix(&plan, verified_rows, prefix, &fixtures[0].header)?,
        Some(fixtures[0].consensus_header.clone())
    );

    let (other_path, other_identity) =
        write_header_segment(dir.path(), "other", RawBlockCodec::None, &fixtures)?;
    let other_reader = open_reader(&other_path, &other_identity)?;
    let foreign_plan = other_reader.index().plan_block_read(BlockHeight::new(1))?;
    assert!(matches!(
        index.verify_consensus_header_prefix(
            &foreign_plan,
            verified_rows,
            prefix,
            &fixtures[0].header,
        ),
        Err(zinder_segments::SettledRawBlockSegmentError::InvalidFormat(
            _
        ))
    ));
    assert_eq!(row_state(&reader, 1), Some(VALIDATION_UNVALIDATED));
    Ok(())
}

#[test]
fn consensus_header_latches_truncated_segment_io_error() -> TestOutcome {
    let dir = TempDir::new()?;
    let fixtures = header_fixtures()?;
    let (path, identity) =
        write_header_segment(dir.path(), "truncated", RawBlockCodec::None, &fixtures)?;
    let reader = open_reader(&path, &identity)?;
    let file = OpenOptions::new().write(true).open(&path)?;
    file.set_len(u64::try_from(HEADER_LEN + FRAME_PREFIX_LEN + 100)?)?;
    file.sync_all()?;
    drop(file);

    assert!(matches!(
        reader.read_consensus_header(&fixtures[0].header),
        Err(SettledRawBlockSegmentError::Io(_))
    ));
    assert_eq!(row_state(&reader, 1), Some(VALIDATION_INVALID));
    assert!(matches!(
        reader.read_consensus_header(&fixtures[0].header),
        Err(SettledRawBlockSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

/// A valid zstd frame whose first block starts past the bounded header prefix:
/// a run of empty raw blocks, then the whole block as one raw block.
fn late_content_zstd_frame(raw_block: &[u8]) -> TestOutcome<Vec<u8>> {
    let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x38];
    for _ in 0..44_000 {
        frame.extend([0, 0, 0]);
    }
    let last_raw_block_header = (u32::try_from(raw_block.len())? << 3) | 1;
    frame.extend(&last_raw_block_header.to_le_bytes()[..3]);
    frame.extend(raw_block);
    Ok(frame)
}

fn forge_single_block_zstd_segment(
    fixture: &HeaderFixture,
    payload: &[u8],
) -> TestOutcome<(Vec<u8>, RawBlockSegmentIdentity)> {
    let raw = &fixture.block.raw_bytes;
    let mut slab = u32::try_from(payload.len())?.to_be_bytes().to_vec();
    slab.extend(payload);
    let mut tx_table = Vec::new();
    for slice in &fixture.block.tx_slices {
        let start = usize::try_from(slice.offset)?;
        let tx = &raw[start..start + usize::try_from(slice.len)?];
        tx_table.extend(
            TxSliceEntry {
                offset: slice.offset,
                len: slice.len,
                sha256: Sha256::digest(tx).into(),
            }
            .encode(),
        );
    }
    let row_index = DecodedRowIndexEntry {
        block_hash_wire: encode_internal_block_hash(fixture.block.id.hash),
        payload_sha256: Sha256::digest(payload).into(),
        uncompressed_sha256: Sha256::digest(raw).into(),
        slab_rel_offset: 0,
        uncompressed_len: u32::try_from(raw.len())?,
        tx_start_index: 0,
        tx_count: u32::try_from(fixture.block.tx_slices.len())?,
    }
    .encode();
    let tx_table_offset = u64::try_from(HEADER_LEN + slab.len())?;
    let header = RawBlockSegmentHeader::new(RawBlockSegmentHeaderFields {
        network_tag: TEST_NETWORK.id(),
        segment_flags: 0,
        codec_id: RawBlockCodec::Zstd.id(),
        start_height: fixture.block.id.height.value(),
        block_count: 1,
        first_prev_hash_wire: encode_internal_block_hash(fixture.block.parent_hash),
        last_block_hash_wire: encode_internal_block_hash(fixture.block.id.hash),
        slab_offset: u64::try_from(HEADER_LEN)?,
        tx_table_offset,
        row_index_offset: tx_table_offset + u64::try_from(tx_table.len())?,
    })?
    .encode();
    let mut segment = header.to_vec();
    segment.extend(&slab);
    segment.extend(&tx_table);
    segment.extend(row_index);
    let sha256: [u8; 32] = Sha256::digest(&segment).into();
    segment.extend(sha256);
    let mut index_hasher = Sha256::new();
    index_hasher.update(header);
    index_hasher.update(&tx_table);
    index_hasher.update(row_index);
    index_hasher.update(sha256);
    let identity = RawBlockSegmentIdentity {
        network: TEST_NETWORK,
        codec: RawBlockCodec::Zstd,
        start_height: fixture.block.id.height,
        end_block: fixture.block.id,
        sha256,
        index_sha256: index_hasher.finalize().into(),
        fs_verity_sha256: None,
    };
    Ok((segment, identity))
}

#[test]
fn consensus_header_rejects_nonstandard_or_oversized_zstd_windows_before_decode() -> TestOutcome {
    use std::io::Write as _;

    let fixture = header_fixture(1, block_hash(0), 1344, &[64, 200])?;
    let frame = |window_log| -> TestOutcome<Vec<u8>> {
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 1)?;
        encoder.window_log(window_log)?;
        encoder.include_contentsize(false)?;
        encoder.write_all(&fixture.block.raw_bytes)?;
        encoder.flush()?;
        Ok(encoder.finish()?)
    };
    let open = |payload: &[u8]| -> TestOutcome<SettledRawBlockSegmentReader<Bytes>> {
        let (segment, identity) = forge_single_block_zstd_segment(&fixture, payload)?;
        Ok(SettledRawBlockSegmentReader::open_source(
            Bytes::from(segment),
            &identity,
            SettledRawBlockSegmentOpenOptions::default(),
        )?)
    };
    assert_eq!(
        open(&frame(24)?)?.read_consensus_header(&fixture.header)?,
        fixture.consensus_header
    );
    let skippable = vec![0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0];
    for payload in [
        frame(25)?,
        skippable,
        vec![0x28, 0xb5, 0x2f, 0xfd],
        vec![0; 8],
    ] {
        let reader = open(&payload)?;
        assert!(matches!(
            reader.read_consensus_header(&fixture.header),
            Err(SettledRawBlockSegmentError::PayloadIntegrity(reason))
                if reason.contains("zstd frame header")
        ));
        assert_eq!(row_state(&reader, 1), Some(VALIDATION_INVALID));
    }
    Ok(())
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "test verifies raw zstd test payloads directly"
)]
fn consensus_header_falls_back_to_verified_frame_when_prefix_is_insufficient() -> TestOutcome {
    let fixture = header_fixture(1, block_hash(0), 1344, &[64, 200])?;
    let payload = late_content_zstd_frame(&fixture.block.raw_bytes)?;
    assert_eq!(
        zstd::bulk::decompress(&payload, fixture.block.raw_bytes.len())?,
        fixture.block.raw_bytes
    );
    let (segment, identity) = forge_single_block_zstd_segment(&fixture, &payload)?;
    let reader = SettledRawBlockSegmentReader::open_source(
        Bytes::from(segment.clone()),
        &identity,
        SettledRawBlockSegmentOpenOptions::default(),
    )?;

    let index = reader.index();
    let plan = index.plan_block_read(BlockHeight::new(1))?;
    let range = index.consensus_header_range(&plan);
    assert!(range.len < plan.slab_byte_range().len);
    let rows_range = plan.row_index_byte_range();
    let rows_start = usize::try_from(rows_range.offset)?;
    let verified_rows = index.authenticate_row_index_slice(RawBlockRowIndexSlice::new(
        rows_range.offset,
        &segment[rows_start..rows_start + rows_range.len],
    ))?;
    let prefix_start = usize::try_from(range.offset)?;
    assert_eq!(
        index.verify_consensus_header_prefix(
            &plan,
            verified_rows,
            &segment[prefix_start..prefix_start + range.len],
            &fixture.header,
        )?,
        None
    );
    assert_eq!(row_state(&reader, 1), Some(VALIDATION_UNVALIDATED));

    let wrong_facts = BlockHeaderArtifact {
        block_time: i64::MAX,
        ..fixture.header
    };
    assert!(matches!(
        reader.read_consensus_header(&wrong_facts),
        Err(SettledRawBlockSegmentError::ChainLinkage(_))
    ));
    assert_eq!(row_state(&reader, 1), Some(VALIDATION_VALID));
    assert_eq!(
        reader.read_raw_block(fixture.header.height)?,
        fixture.block.raw_bytes
    );
    assert_eq!(
        reader.read_consensus_header(&fixture.header)?,
        fixture.consensus_header
    );
    assert_eq!(row_state(&reader, 1), Some(VALIDATION_VALID));
    Ok(())
}
