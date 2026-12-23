//! T0 unit tests for canonical settled segments layout, manifests, live-tail
//! records, aligned sealing, `.staging/` recovery, pinned snapshots, and LRU cache.

use std::{
    fs, io,
    num::NonZeroU64,
    path::Path,
    sync::Arc,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use parking_lot::{Condvar, Mutex};
use sha2::{Digest as _, Sha256};
use tempfile::{NamedTempFile, TempDir};
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalTransactionFacts, SerializedBytesDigest,
};
use zinder_core::{
    AuthDigest, BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId,
    CompactBlock, CompactChainMetadata, CompactSaplingOutput, CompactSaplingSpend,
    CompactShieldedAction, CompactTransaction, CompactTransactionData, CompactTransparentInput,
    CompactTransparentOutput, ConsensusBranchId, LockTime, Network, PrivacyShape,
    TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
    TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentOutPoint,
    TransparentOutputFact, UnsupportedSection, Wtxid,
};

use zinder_segments::{
    raw_block::RAW_FRAME_PREFIX_LEN,
    shielded::{
        SHIELDED_FRAME_PREFIX_LEN, SHIELDED_HEADER_LEN, SHIELDED_ROW_INDEX_ENTRY_LEN,
        SHIELDED_TRAILER_LEN,
    },
    supplement::{SUPPLEMENT_CHUNK_INDEX_ENTRY_LEN, SUPPLEMENT_ROW_INDEX_ENTRY_LEN},
};

use crate::{
    HeightOrder,
    settled_raw_block_segment::{
        RAW_HEADER_LEN, RAW_ROW_INDEX_ENTRY_LEN, RAW_TRAILER_LEN, RAW_TX_SLICE_ENTRY_LEN,
        RawBlockCodec, RawBlockSegmentIdentity, RawBlockTransactionSlice,
        SettledRawBlockSegmentOpenOptions, SettledRawBlockSegmentReader,
        SettledRawBlockSegmentWriter,
    },
    settled_shielded_segment::{
        PoolPresenceMask, SettledShieldedSegmentError, SettledShieldedSegmentOpenOptions,
        SettledShieldedSegmentReader,
    },
    settled_supplement_segment::{
        CompactBlockSpliceSelection, SUPPLEMENT_HEADER_LEN, SUPPLEMENT_TRAILER_LEN,
        SettledSupplementSegmentOpenOptions, SettledSupplementSegmentReader,
        SettledSupplementSegmentWriteOptions,
    },
};

use super::super::CanonicalSequenceCheckpoint;
use super::super::live_tail::{
    LIVE_TAIL_RAW_BLOCK_VERSION, LIVE_TAIL_RECORD_VERSION, LiveTailBlockRecord, LiveTailRawBlock,
    LiveTailRawTxSlice, encode_default_shielded_payload,
    encode_default_shielded_payload_with_options,
};
use super::{
    SettledSegmentsError, VerifiedDir,
    cache::{
        DEFAULT_SETTLED_SEGMENT_READER_CACHE_CAPACITY, SettledSegmentReaderCache,
        SharedSettledSegmentReaders,
    },
    layout::{
        CanonicalSegmentsManifest, SEGMENTS_DIR_NAME, SEGMENTS_MANIFEST_FILE_NAME,
        SEGMENTS_STAGING_DIR_NAME, SETTLED_SEGMENT_INDEX_FORMAT_V1, SettledSegmentFilePaths,
        SettledSegmentIndexEntry, SettledSegmentKind, SettledSegmentModules,
        aligned_segment_end_height, is_aligned_segment_end_height, parse_segment_filename,
        read_segments_manifest, segment_dir_path, segment_file_path, segment_staging_dir_path,
        segments_root_dir, write_segments_manifest_atomic,
        write_segments_manifest_atomic_in_dir_with_limit,
    },
    replace_segment_file,
    sealer::{
        DEFAULT_MAX_SETTLED_SEGMENT_BYTES, SettledSegmentBlockInput, SettledSegmentSealer,
        SettledSegmentSealerConfig, cleanup_stale_staging_files,
    },
    snapshot::{
        snapshot_pinned_segments, snapshot_pinned_segments_with_linker,
        verify_pinned_manifest_and_segments, verify_pinned_segments,
    },
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const TEST_SCHEMA_VERSION: u16 = 7;

#[test]
fn layout_paths_filenames_and_aligned_strides_validate_strictly() -> TestResult {
    let root = Path::new("/var/zinder/store");
    assert_eq!(segments_root_dir(root), root.join("segments"));
    assert_eq!(
        segment_staging_dir_path(root),
        root.join("segments").join(".staging")
    );
    assert_eq!(
        segment_dir_path(root, SettledSegmentKind::Shielded),
        root.join("segments").join("shielded")
    );
    assert_eq!(
        segment_dir_path(root, SettledSegmentKind::Supplement),
        root.join("segments").join("supplement")
    );
    assert_eq!(
        segment_dir_path(root, SettledSegmentKind::RawBlock),
        root.join("segments").join("raw_block")
    );

    let shielded_path = segment_file_path(
        root,
        SettledSegmentKind::Shielded,
        BlockHeight::new(1),
        BlockHeight::new(4096),
    )?;
    assert_eq!(
        shielded_path,
        root.join("segments")
            .join("shielded")
            .join("0000000001-0000004096.zshrng01")
    );

    assert_eq!(
        parse_segment_filename(
            SettledSegmentKind::Shielded,
            "0000000001-0000004096.zshrng01",
        )?,
        (BlockHeight::new(1), BlockHeight::new(4096))
    );
    assert_eq!(
        parse_segment_filename(
            SettledSegmentKind::Supplement,
            "0000004097-0000008192.zstsup01",
        )?,
        (BlockHeight::new(4097), BlockHeight::new(8192))
    );
    assert_eq!(
        parse_segment_filename(
            SettledSegmentKind::RawBlock,
            "0000004097-0000008192.zsblkb01",
        )?,
        (BlockHeight::new(4097), BlockHeight::new(8192))
    );

    check_invalid_filenames();
    check_aligned_stride_math()?;
    Ok(())
}

fn check_invalid_filenames() {
    let bad_cases = [
        (SettledSegmentKind::Shielded, "1-4.zshrng01"),
        (
            SettledSegmentKind::Shielded,
            "00000000001-0000000004.zshrng01",
        ),
        (
            SettledSegmentKind::Shielded,
            "0000000005-0000000004.zshrng01",
        ),
        (
            SettledSegmentKind::Shielded,
            "0000000001-0000000004.ZSHRNG01",
        ),
        (
            SettledSegmentKind::Shielded,
            "0000000001-0000000004.zstsup01",
        ),
        (
            SettledSegmentKind::Supplement,
            "../0000000001-0000000004.zstsup01",
        ),
        (SettledSegmentKind::RawBlock, ""),
    ];
    for (kind, name) in bad_cases {
        assert!(
            parse_segment_filename(kind, name).is_err(),
            "expected failure for filename {name:?}"
        );
    }
    for utf8_name in [
        "000000000é-0000000004.zshrng0",
        "0000000001-0000000004.zshrn🦀",
    ] {
        let outcome = parse_segment_filename(SettledSegmentKind::Shielded, utf8_name);
        assert!(
            matches!(outcome, Err(SettledSegmentsError::InvalidLayout(_))),
            "expected InvalidLayout for non-ASCII filename {utf8_name:?}"
        );
    }
}

fn check_aligned_stride_math() -> TestResult {
    assert_eq!(
        aligned_segment_end_height(BlockHeight::new(0), 4)?,
        BlockHeight::new(0)
    );
    assert_eq!(
        aligned_segment_end_height(BlockHeight::new(1), 4)?,
        BlockHeight::new(4)
    );
    assert_eq!(
        aligned_segment_end_height(BlockHeight::new(3), 4)?,
        BlockHeight::new(4)
    );
    assert_eq!(
        aligned_segment_end_height(BlockHeight::new(5), 4)?,
        BlockHeight::new(8)
    );
    assert!(is_aligned_segment_end_height(BlockHeight::new(4), 4));
    assert!(!is_aligned_segment_end_height(BlockHeight::new(3), 4));
    assert!(!is_aligned_segment_end_height(BlockHeight::new(4), 0));
    assert!(aligned_segment_end_height(BlockHeight::new(1), 0).is_err());
    assert!(aligned_segment_end_height(BlockHeight::new(u32::MAX), 4).is_err());
    Ok(())
}

#[test]
fn index_entry_binary_v1_round_trip_and_fail_closed_checks() -> TestResult {
    let dir = TempDir::new()?;
    let modules_all = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let entry_full = seal_test_stride(dir.path(), 1..=4, 4, modules_all, None)?;
    let encoded_full = entry_full.encode_v1()?;
    let decoded_full = SettledSegmentIndexEntry::decode_v1(&encoded_full)?;
    assert_eq!(decoded_full, entry_full);

    let modules_shielded = SettledSegmentModules {
        supplement: false,
        raw_bodies: false,
    };
    let dir_shielded = TempDir::new()?;
    let entry_shielded = seal_test_stride(dir_shielded.path(), 1..=4, 4, modules_shielded, None)?;
    let encoded_shielded = entry_shielded.encode_v1()?;
    let decoded_shielded = SettledSegmentIndexEntry::decode_v1(&encoded_shielded)?;
    assert_eq!(decoded_shielded, entry_shielded);

    assert_index_corruption_failures(&entry_full, &encoded_full, &encoded_shielded);
    Ok(())
}

fn assert_index_corruption_failures(
    entry_full: &SettledSegmentIndexEntry,
    encoded_full: &[u8],
    encoded_shielded: &[u8],
) {
    for cut in 0..encoded_full.len() {
        assert!(SettledSegmentIndexEntry::decode_v1(&encoded_full[..cut]).is_err());
    }

    let mut with_trailing = encoded_full.to_vec();
    with_trailing.push(0x00);
    assert!(SettledSegmentIndexEntry::decode_v1(&with_trailing).is_err());

    let mut bad_version = encoded_full.to_vec();
    let bad_ver = (SETTLED_SEGMENT_INDEX_FORMAT_V1 + 1).to_be_bytes();
    bad_version[0..2].copy_from_slice(&bad_ver);
    assert!(SettledSegmentIndexEntry::decode_v1(&bad_version).is_err());

    let mut bad_flags = encoded_full.to_vec();
    bad_flags[2] |= 0x80;
    assert!(SettledSegmentIndexEntry::decode_v1(&bad_flags).is_err());

    let mut bad_reserved = encoded_full.to_vec();
    bad_reserved[3] = 0x01;
    assert!(SettledSegmentIndexEntry::decode_v1(&bad_reserved).is_err());

    let mut claimed_sup_but_absent = encoded_shielded.to_vec();
    claimed_sup_but_absent[2] |= 0x01;
    assert!(SettledSegmentIndexEntry::decode_v1(&claimed_sup_but_absent).is_err());

    let mut missing_sup = entry_full.clone();
    missing_sup.supplement_identity = None;
    assert!(missing_sup.validate().is_err());
}

#[test]
fn manifest_json_atomic_round_trip_and_validation() -> TestResult {
    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: false,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    let entry_1 = push_synthetic_range(&mut sealer, 1..=4, false)?.ok_or("expected stride 1")?;
    let entry_2 = push_synthetic_range(&mut sealer, 5..=8, false)?.ok_or("expected stride 2")?;

    let manifest = CanonicalSegmentsManifest::from_entries(
        Network::ZcashRegtest,
        vec![entry_1.clone(), entry_2.clone()],
    )?;
    write_segments_manifest_atomic(dir.path(), &manifest)?;
    let reloaded = read_segments_manifest(dir.path())?;
    assert_eq!(reloaded, manifest);

    assert_manifest_rejections(&manifest, &entry_1, &entry_2)?;
    Ok(())
}

fn assert_manifest_rejections(
    manifest: &CanonicalSegmentsManifest,
    entry_1: &SettledSegmentIndexEntry,
    entry_2: &SettledSegmentIndexEntry,
) -> TestResult {
    let wrong_net = CanonicalSegmentsManifest {
        network: Network::ZcashTestnet,
        ..manifest.clone()
    };
    assert!(wrong_net.validate().is_err());

    let wrong_tip = CanonicalSegmentsManifest {
        sealed_tip: Some(entry_1.end_block),
        ..manifest.clone()
    };
    assert!(wrong_tip.validate().is_err());

    let mut gap_entry = entry_2.clone();
    gap_entry.start_height = BlockHeight::new(6);
    gap_entry.shielded_identity.start_height = BlockHeight::new(6);
    let non_contiguous = CanonicalSegmentsManifest {
        entries: vec![entry_1.clone(), gap_entry],
        ..manifest.clone()
    };
    assert!(non_contiguous.validate().is_err());

    let bad_dir = TempDir::new()?;
    let manifest_path = bad_dir.path().join(SEGMENTS_MANIFEST_FILE_NAME);
    write_segments_manifest_atomic(bad_dir.path(), manifest)?;
    let json_text = fs::read_to_string(&manifest_path)?;
    let with_unknown = json_text.replacen(
        "\"schema_version\": 1,",
        "\"schema_version\": 1,\n  \"extra_unknown\": true,",
        1,
    );
    fs::write(&manifest_path, with_unknown)?;
    assert!(read_segments_manifest(bad_dir.path()).is_err());

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        let sym_dir = TempDir::new()?;
        let real_manifest = sym_dir.path().join("other.json");
        fs::write(&real_manifest, json_text)?;
        symlink(
            &real_manifest,
            sym_dir.path().join(SEGMENTS_MANIFEST_FILE_NAME),
        )?;
        assert!(read_segments_manifest(sym_dir.path()).is_err());
    }
    Ok(())
}

#[test]
fn live_tail_v1_round_trip_and_tamper_fail_closed() -> TestResult {
    assert_eq!(LIVE_TAIL_RECORD_VERSION, 1);
    let fixture = build_block_fixture(9);
    let (expected_payload, expected_mask) =
        encode_default_shielded_payload(&fixture.compact_block)?;
    assert!(!expected_mask.is_empty());

    let record_full = LiveTailBlockRecord::from_compact_block(
        &fixture.compact_block,
        true,
        Some(fixture.canonical_facts.clone()),
    )?;
    assert_eq!(record_full.shielded_payload, expected_payload);
    assert_eq!(record_full.pool_presence, expected_mask);
    assert_eq!(
        record_full.reconstruct_compact_block()?,
        fixture.compact_block
    );

    let framed_full = record_full.splice_compact_block(CompactBlockSpliceSelection::FULL_BLOCK)?;
    assert!(!framed_full.as_length_prefixed().is_empty());
    let sliced_tx0 = fixture.raw_block.read_verified_raw_transaction(0)?;
    assert_eq!(sliced_tx0, fixture.tx0_raw);

    let encoded = record_full.encode_v1()?;
    let decoded = LiveTailBlockRecord::decode_v1(&encoded)?;
    assert_eq!(decoded, record_full);

    let record_shielded_only =
        LiveTailBlockRecord::from_compact_block(&fixture.compact_block, false, None)?;
    assert!(
        record_shielded_only
            .splice_compact_block(CompactBlockSpliceSelection::FULL_BLOCK)
            .is_err()
    );
    let encoded_minimal = record_shielded_only.encode_v1()?;
    assert_eq!(
        LiveTailBlockRecord::decode_v1(&encoded_minimal)?,
        record_shielded_only
    );

    assert_live_tail_rejections(&encoded, &record_full, &fixture);
    Ok(())
}

fn assert_live_tail_rejections(
    encoded: &[u8],
    record_full: &LiveTailBlockRecord,
    fixture: &SyntheticBlockFixture,
) {
    for cut in [0, 8, 32, encoded.len() / 2, encoded.len() - 1] {
        assert!(LiveTailBlockRecord::decode_v1(&encoded[..cut]).is_err());
    }

    let mut trailing = encoded.to_vec();
    trailing.push(0xaa);
    assert!(LiveTailBlockRecord::decode_v1(&trailing).is_err());

    let mut bit_flip = encoded.to_vec();
    bit_flip[40] ^= 0x01;
    assert!(LiveTailBlockRecord::decode_v1(&bit_flip).is_err());

    assert_live_tail_header_field_rejections(encoded);

    let mut bad_raw = fixture.raw_block.clone();
    bad_raw.tx_slices[0].sha256[0] ^= 0xff;
    assert!(bad_raw.validate().is_err());

    let mut wrong_mask = record_full.clone();
    wrong_mask.pool_presence = PoolPresenceMask::EMPTY;
    assert!(wrong_mask.validate().is_err());

    let mut bad_replay = record_full.clone();
    if let Some(facts) = bad_replay.canonical_facts.as_mut() {
        facts.serialized_bytes_digest = SerializedBytesDigest::from_bytes([0xee; 32]);
    }
    assert!(bad_replay.validate().is_err());
}

fn assert_live_tail_header_field_rejections(encoded: &[u8]) {
    for bad_version in [0_u16, 2_u16, 3_u16] {
        let mut bad_ver = encoded.to_vec();
        bad_ver[8..10].copy_from_slice(&bad_version.to_be_bytes());
        recompute_live_tail_trailer(&mut bad_ver);
        assert!(LiveTailBlockRecord::decode_v1(&bad_ver).is_err());
    }

    let mut bad_flags = encoded.to_vec();
    bad_flags[10] |= 0x80;
    recompute_live_tail_trailer(&mut bad_flags);
    assert!(LiveTailBlockRecord::decode_v1(&bad_flags).is_err());

    let mut bad_reserved = encoded.to_vec();
    bad_reserved[11] = 0x01;
    recompute_live_tail_trailer(&mut bad_reserved);
    assert!(LiveTailBlockRecord::decode_v1(&bad_reserved).is_err());
}

fn recompute_live_tail_trailer(bytes: &mut [u8]) {
    let split_idx = bytes.len() - 32;
    let digest: [u8; 32] = Sha256::digest(&bytes[..split_idx]).into();
    bytes[split_idx..].copy_from_slice(&digest);
}

#[test]
fn live_tail_v1_rejects_oversize_limits_and_matches_boundary() -> TestResult {
    let fixture = build_block_fixture(11);
    let mut record = LiveTailBlockRecord::from_compact_block(
        &fixture.compact_block,
        true,
        Some(fixture.canonical_facts),
    )?;
    record.canonical_facts = None;
    let one_mib = 1024 * 1024;
    if let Some(sup) = record.supplement.as_mut() {
        sup.transparent_transactions[0].transparent_outputs[0].script_pub_key = vec![0xaa; one_mib];
        if let Some(meta) = sup.canonical_metadata.as_mut() {
            meta.transactions[0].public_facts.unsupported_sections =
                vec![UnsupportedSection::FutureVersionHeader; 64];
        }
    }
    record.validate()?;
    let encoded_ok = record.encode_v1()?;
    let decoded_ok = LiveTailBlockRecord::decode_v1(&encoded_ok)?;
    assert_eq!(decoded_ok, record);

    let mut script_too_big = record.clone();
    if let Some(sup) = script_too_big.supplement.as_mut() {
        sup.transparent_transactions[0].transparent_outputs[0]
            .script_pub_key
            .push(0xbb);
    }
    assert!(script_too_big.validate().is_err());
    assert!(script_too_big.encode_v1().is_err());

    let mut too_many_sections = record.clone();
    if let Some(sup) = too_many_sections.supplement.as_mut()
        && let Some(meta) = sup.canonical_metadata.as_mut()
    {
        meta.transactions[0]
            .public_facts
            .unsupported_sections
            .push(UnsupportedSection::FutureShieldedProtocol);
    }
    assert!(too_many_sections.validate().is_err());
    assert!(too_many_sections.encode_v1().is_err());

    let mut anchor_mismatch = record.clone();
    if let Some(sup) = anchor_mismatch.supplement.as_mut()
        && let Some(meta) = sup.canonical_metadata.as_mut()
    {
        meta.transactions[0].shielded_anchors.orchard = None;
    }
    assert!(anchor_mismatch.validate().is_err());
    assert!(anchor_mismatch.encode_v1().is_err());

    assert_live_tail_total_byte_budget_rejection(&record, one_mib);
    Ok(())
}

fn assert_live_tail_total_byte_budget_rejection(record: &LiveTailBlockRecord, one_mib: usize) {
    let mut oversized_total = record.clone();
    if let Some(sup) = oversized_total.supplement.as_mut() {
        sup.transparent_transactions[0].transparent_outputs = vec![
            CompactTransparentOutput {
                value_zat: 1,
                script_pub_key: vec![0xaa; one_mib],
            };
            65
        ];
    }
    assert!(oversized_total.validate().is_err());
    assert!(oversized_total.encode_v1().is_err());
}

#[test]
fn live_tail_raw_slices_reject_empty_oob_overlapping_and_out_of_order() -> TestResult {
    let raw_bytes = b"0123456789abcdef".to_vec();
    for bad in [
        vec![RawBlockTransactionSlice::new(0, 0)],
        vec![RawBlockTransactionSlice::new(12, 5)],
        vec![RawBlockTransactionSlice::new(u32::MAX, 2)],
        vec![
            RawBlockTransactionSlice::new(0, 6),
            RawBlockTransactionSlice::new(5, 4),
        ],
        vec![
            RawBlockTransactionSlice::new(8, 4),
            RawBlockTransactionSlice::new(2, 4),
        ],
    ] {
        assert!(LiveTailRawBlock::from_bytes_and_slices(raw_bytes.clone(), &bad).is_err());
    }

    let valid_raw = LiveTailRawBlock::from_bytes_and_slices(
        raw_bytes,
        &[
            RawBlockTransactionSlice::new(0, 6),
            RawBlockTransactionSlice::new(6, 10),
        ],
    )?;
    let valid_encoded = valid_raw.encode_v1()?;
    assert_eq!(LiveTailRawBlock::decode_v1(&valid_encoded)?, valid_raw);

    let mut bad_validate = valid_raw;
    bad_validate.tx_slices.swap(0, 1);
    assert!(bad_validate.validate().is_err());

    let mut forged_empty_slice = valid_encoded.clone();
    let second_len_pos = forged_empty_slice.len() - 32 - 36;
    forged_empty_slice[second_len_pos..second_len_pos + 4].copy_from_slice(&0_u32.to_be_bytes());
    recompute_live_tail_trailer(&mut forged_empty_slice);
    assert!(LiveTailRawBlock::decode_v1(&forged_empty_slice).is_err());

    let mut forged_overlap = valid_encoded;
    let second_off_pos = forged_overlap.len() - 32 - 40;
    forged_overlap[second_off_pos..second_off_pos + 4].copy_from_slice(&4_u32.to_be_bytes());
    recompute_live_tail_trailer(&mut forged_overlap);
    assert!(LiveTailRawBlock::decode_v1(&forged_overlap).is_err());
    Ok(())
}

#[test]
fn sealer_multi_stride_covers_all_three_module_combinations() -> TestResult {
    for modules in [
        SettledSegmentModules {
            supplement: false,
            raw_bodies: false,
        },
        SettledSegmentModules {
            supplement: true,
            raw_bodies: false,
        },
        SettledSegmentModules {
            supplement: true,
            raw_bodies: true,
        },
    ] {
        verify_sealer_for_modules(modules)?;
    }
    Ok(())
}

fn verify_sealer_for_modules(modules: SettledSegmentModules) -> TestResult {
    let dir = TempDir::new()?;
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    assert_eq!(sealer.pending_len(), 0);
    assert!(sealer.prior_checkpoint().is_none());

    for height in 1..=3_u32 {
        let input = build_block_input(height, modules.raw_bodies);
        assert_eq!(sealer.push_block(input)?.entries, Vec::new());
        assert_eq!(sealer.pending_len(), usize::try_from(height)?);
    }
    let batch_1 = sealer.push_block(build_block_input(4, modules.raw_bodies))?;
    let entry_1 = expect_single_entry(batch_1.entries, "stride 1 should seal at height 4")?;
    let raw_1 = batch_1.raw_block_entries;
    assert_eq!(sealer.pending_len(), 0);
    assert_eq!(entry_1.start_height, BlockHeight::new(1));
    assert_eq!(entry_1.end_block.height, BlockHeight::new(4));
    assert_eq!(entry_1.end_sequence_checkpoint.retained_block_count(), 4);

    let mut resumed_sealer =
        SettledSegmentSealer::new(dir.path(), config, Some(entry_1.end_sequence_checkpoint))?;
    for height in 5..=7_u32 {
        let input = build_block_input(height, modules.raw_bodies);
        assert_eq!(resumed_sealer.push_block(input)?.entries, Vec::new());
    }
    let batch_2 = resumed_sealer.push_block(build_block_input(8, modules.raw_bodies))?;
    let entry_2 = expect_single_entry(batch_2.entries, "stride 2 should seal at height 8")?;
    let mut raw_entries = raw_1;
    raw_entries.extend(batch_2.raw_block_entries);
    assert_eq!(entry_2.start_height, BlockHeight::new(5));
    assert_eq!(entry_2.end_block.height, BlockHeight::new(8));
    assert_eq!(entry_2.end_sequence_checkpoint.retained_block_count(), 8);
    assert!(
        entry_2.end_sequence_checkpoint.logical_replay_bytes()
            > entry_1.end_sequence_checkpoint.logical_replay_bytes()
    );

    assert_sealed_files_and_contents(dir.path(), &entry_1, &entry_2, &raw_entries, modules)?;
    Ok(())
}

fn assert_sealed_files_and_contents(
    store_root: &Path,
    entry_1: &SettledSegmentIndexEntry,
    entry_2: &SettledSegmentIndexEntry,
    raw_entries: &[RawBlockSegmentIdentity],
    modules: SettledSegmentModules,
) -> TestResult {
    let staging_dir = segment_staging_dir_path(store_root);
    assert_eq!(fs::read_dir(&staging_dir)?.count(), 0);
    verify_pinned_segments(
        store_root,
        &[entry_1.clone(), entry_2.clone()],
        raw_entries,
        false,
    )?;

    let paths_1 = SettledSegmentFilePaths::for_entry(store_root, entry_1)?;
    assert_eq!(paths_1.supplement.is_some(), modules.supplement);
    assert_eq!(!raw_entries.is_empty(), modules.raw_bodies);

    if !modules.supplement {
        assert!(!segment_dir_path(store_root, SettledSegmentKind::Supplement).exists());
    }
    if !modules.raw_bodies {
        assert!(!segment_dir_path(store_root, SettledSegmentKind::RawBlock).exists());
    }

    let shielded_reader = SettledShieldedSegmentReader::open(
        &paths_1.shielded,
        &entry_1.shielded_identity,
        SettledShieldedSegmentOpenOptions::default(),
    )?;
    let frames = shielded_reader.read_default_range(
        BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(4)),
        HeightOrder::Ascending,
    )?;
    assert_eq!(frames.len(), 4);

    if let (Some(sup_path), Some(sup_id)) = (
        paths_1.supplement.as_deref(),
        entry_1.supplement_identity.as_ref(),
    ) {
        let sup_reader = SettledSupplementSegmentReader::open(
            sup_path,
            sup_id,
            SettledSupplementSegmentOpenOptions::default(),
        )?;
        let sup_rec = sup_reader.read_block(BlockHeight::new(2))?;
        assert_ne!(sup_rec.transparent_transactions.len(), 0);
        assert!(sup_rec.canonical_metadata.is_some());
    }

    if let Some(raw_id) = raw_entries.first() {
        let raw_path = segment_file_path(
            store_root,
            SettledSegmentKind::RawBlock,
            raw_id.start_height,
            raw_id.end_block.height,
        )?;
        let raw_reader = SettledRawBlockSegmentReader::open(
            &raw_path,
            raw_id,
            SettledRawBlockSegmentOpenOptions::default(),
        )?;
        let fixture = build_block_fixture(3);
        assert_eq!(
            raw_reader.read_raw_block(BlockHeight::new(3))?,
            fixture.raw_block.raw_block_bytes
        );
        assert_eq!(
            raw_reader.read_raw_transaction(BlockHeight::new(3), 0)?,
            fixture.tx0_raw
        );
    }
    Ok(())
}

#[test]
fn sealer_rejects_gaps_wrong_parents_and_missing_raw_bodies() -> TestResult {
    let dir = TempDir::new()?;
    let config = SettledSegmentSealerConfig::new(
        Network::ZcashRegtest,
        TEST_SCHEMA_VERSION,
        SettledSegmentModules {
            supplement: true,
            raw_bodies: true,
        },
    )
    .with_segment_blocks(4);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;

    let mut missing_raw = build_block_input(1, true);
    missing_raw.raw_block = None;
    assert!(sealer.push_block(missing_raw).is_err());

    assert_eq!(
        sealer.push_block(build_block_input(1, true))?.entries,
        Vec::new()
    );
    assert!(sealer.push_block(build_block_input(3, true)).is_err());

    let mut wrong_parent = build_block_fixture(2);
    let wrong_hash = BlockHash::from_bytes([0xfe; 32]);
    let parts = wrong_parent.compact_block.into_parts();
    wrong_parent.compact_block = CompactBlock::new(
        parts.block_id,
        wrong_hash,
        parts.time,
        parts.transactions,
        parts.chain_metadata,
    )?;
    wrong_parent.canonical_facts.block_header.parent_hash = wrong_hash;
    let bad_input = SettledSegmentBlockInput {
        compact_block: wrong_parent.compact_block,
        native_bytes: 512,
        canonical_facts: wrong_parent.canonical_facts,
        raw_block: Some(wrong_parent.raw_block),
    };
    assert!(sealer.push_block(bad_input).is_err());

    let mut bad_tx_digest = build_block_input(2, true);
    bad_tx_digest.canonical_facts.transactions[0].serialized_bytes_digest =
        SerializedBytesDigest::from_bytes([0xde; 32]);
    assert!(sealer.push_block(bad_tx_digest).is_err());
    Ok(())
}

#[test]
fn sealer_spools_to_staging_with_budget_and_cleans_up_on_drop_or_error() -> TestResult {
    let dir = TempDir::new()?;
    let config = SettledSegmentSealerConfig::new(
        Network::ZcashRegtest,
        TEST_SCHEMA_VERSION,
        SettledSegmentModules {
            supplement: true,
            raw_bodies: false,
        },
    )
    .with_segment_blocks(4);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    let staging_dir = segment_staging_dir_path(dir.path());
    for height in 1..=3_u32 {
        assert_eq!(
            sealer.push_block(build_block_input(height, false))?.entries,
            Vec::new()
        );
    }
    assert_eq!(sealer.pending_len(), 3);
    assert_eq!(fs::read_dir(&staging_dir)?.count(), 1);
    drop(sealer);
    assert_eq!(fs::read_dir(&staging_dir)?.count(), 0);

    let tiny_budget = TempDir::new()?;
    let budgeted_config = SettledSegmentSealerConfig::new(
        Network::ZcashRegtest,
        TEST_SCHEMA_VERSION,
        SettledSegmentModules::default(),
    )
    .with_segment_blocks(4)
    .with_max_spool_bytes(128);
    let mut budgeted_sealer = SettledSegmentSealer::new(tiny_budget.path(), budgeted_config, None)?;
    assert!(
        budgeted_sealer
            .push_block(build_block_input(1, false))
            .is_err()
    );
    assert_eq!(budgeted_sealer.pending_len(), 0);
    assert!(!budgeted_sealer.is_poisoned());
    assert!(!segment_staging_dir_path(tiny_budget.path()).exists());
    Ok(())
}

#[test]
fn sealer_rejects_compact_tx_alignment_even_without_supplement() -> TestResult {
    let dir = TempDir::new()?;
    let config = SettledSegmentSealerConfig::new(
        Network::ZcashRegtest,
        TEST_SCHEMA_VERSION,
        SettledSegmentModules {
            supplement: false,
            raw_bodies: false,
        },
    )
    .with_segment_blocks(4);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;

    let mut wrong_txid = build_block_input(1, false);
    wrong_txid.canonical_facts.transactions[0]
        .public_facts
        .transaction_id = TransactionId::from_bytes([0xcc; 32]);
    assert!(matches!(
        sealer.push_block(wrong_txid),
        Err(SettledSegmentsError::ChainLinkage(_))
    ));

    let mut bad_idx_input = build_block_input(1, false);
    let parts = bad_idx_input.compact_block.into_parts();
    let mut shifted_txs = parts.transactions;
    shifted_txs[1].index = 99;
    bad_idx_input.compact_block = CompactBlock::new(
        parts.block_id,
        parts.previous_block_hash,
        parts.time,
        shifted_txs,
        parts.chain_metadata,
    )?;
    assert!(matches!(
        sealer.push_block(bad_idx_input),
        Err(SettledSegmentsError::ChainLinkage(_))
    ));

    let mut extra_tx_input = build_block_input(1, false);
    extra_tx_input.canonical_facts.transactions.pop();
    assert!(matches!(
        sealer.push_block(extra_tx_input),
        Err(SettledSegmentsError::ChainLinkage(_))
    ));
    Ok(())
}

#[test]
fn sealer_restart_idempotent_promotion_reuses_identical_and_rejects_tamper() -> TestResult {
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let full_dir = TempDir::new()?;
    let expected = seal_test_stride(full_dir.path(), 1..=4, 4, modules, None)?;
    let full_paths = SettledSegmentFilePaths::for_entry(full_dir.path(), &expected)?;

    let partial_dir = TempDir::new()?;
    let partial_paths = SettledSegmentFilePaths::for_entry(partial_dir.path(), &expected)?;
    if let Some(parent) = partial_paths.shielded.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::copy(&full_paths.shielded, &partial_paths.shielded)?;
    let reused = seal_test_stride(partial_dir.path(), 1..=4, 4, modules, None)?;
    assert_eq!(reused, expected);
    assert_eq!(
        fs::read_dir(segment_staging_dir_path(partial_dir.path()))?.count(),
        0
    );
    verify_pinned_segments(partial_dir.path(), &[reused], &[], false)?;

    let tampered_dir = TempDir::new()?;
    let tampered_paths = SettledSegmentFilePaths::for_entry(tampered_dir.path(), &expected)?;
    let tampered_sup = tampered_paths.supplement.ok_or("missing sup path")?;
    if let Some(parent) = tampered_sup.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::copy(
        full_paths.supplement.as_ref().ok_or("missing src sup")?,
        &tampered_sup,
    )?;
    strip_verity_by_replace(&tampered_sup, true)?;
    let original_tamper = fs::read(&tampered_sup)?;
    assert!(matches!(
        seal_test_stride(tampered_dir.path(), 1..=4, 4, modules, None),
        Err(SettledSegmentsError::Integrity(_))
    ));
    assert_eq!(fs::read(&tampered_sup)?, original_tamper);

    assert_promotion_rejects_non_regular_destination(&expected, modules)
}

fn assert_promotion_rejects_non_regular_destination(
    expected: &SettledSegmentIndexEntry,
    modules: SettledSegmentModules,
) -> TestResult {
    let dir_conflict = TempDir::new()?;
    let conflict_raw = segment_file_path(
        dir_conflict.path(),
        SettledSegmentKind::RawBlock,
        expected.start_height,
        expected.end_block.height,
    )?;
    fs::create_dir_all(&conflict_raw)?;
    assert!(matches!(
        seal_test_stride(dir_conflict.path(), 1..=4, 4, modules, None),
        Err(SettledSegmentsError::InvalidLayout(_))
    ));

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        let sym_conflict = TempDir::new()?;
        let outside = sym_conflict.path().join("outside-target");
        fs::write(&outside, b"untouched")?;
        let sym_raw = segment_file_path(
            sym_conflict.path(),
            SettledSegmentKind::RawBlock,
            expected.start_height,
            expected.end_block.height,
        )?;
        if let Some(parent) = sym_raw.parent() {
            fs::create_dir_all(parent)?;
        }
        symlink(&outside, &sym_raw)?;
        assert!(matches!(
            seal_test_stride(sym_conflict.path(), 1..=4, 4, modules, None),
            Err(SettledSegmentsError::InvalidLayout(_))
        ));
        assert_eq!(fs::read(&outside)?, b"untouched");
    }
    Ok(())
}

#[test]
fn cleanup_stale_staging_files_recovers_orphans_and_refuses_symlinks() -> TestResult {
    let dir = TempDir::new()?;
    assert_eq!(cleanup_stale_staging_files(dir.path())?, 0);

    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: false,
    };
    let entry = seal_test_stride(dir.path(), 1..=4, 4, modules, None)?;
    let staging_dir = segment_staging_dir_path(dir.path());
    fs::write(staging_dir.join(".tmp-orphan-1"), b"partial shielded")?;
    fs::write(staging_dir.join("staged-partial.zstsup01"), b"partial sup")?;

    let removed = cleanup_stale_staging_files(dir.path())?;
    assert_eq!(removed, 2);
    assert_eq!(fs::read_dir(&staging_dir)?.count(), 0);
    verify_pinned_segments(dir.path(), &[entry], &[], false)?;

    fs::create_dir(staging_dir.join("nested-dir"))?;
    assert!(cleanup_stale_staging_files(dir.path()).is_err());

    #[cfg(unix)]
    assert_staging_symlink_refusal()?;
    Ok(())
}

#[cfg(unix)]
fn assert_staging_symlink_refusal() -> TestResult {
    use std::os::unix::fs::symlink;

    let sym_dir = TempDir::new()?;
    let target_file = sym_dir.path().join("outside.txt");
    fs::write(&target_file, b"keep")?;
    let staging = segment_staging_dir_path(sym_dir.path());
    fs::create_dir_all(&staging)?;
    symlink(&target_file, staging.join("escape-link"))?;
    assert!(cleanup_stale_staging_files(sym_dir.path()).is_err());
    assert!(target_file.exists());

    let sym_parent_dir = TempDir::new()?;
    let real_other = sym_parent_dir.path().join("real-other");
    fs::create_dir(&real_other)?;
    let seg_dir = sym_parent_dir.path().join(SEGMENTS_DIR_NAME);
    fs::create_dir(&seg_dir)?;
    symlink(&real_other, seg_dir.join(SEGMENTS_STAGING_DIR_NAME))?;
    assert!(cleanup_stale_staging_files(sym_parent_dir.path()).is_err());
    Ok(())
}

#[test]
fn snapshot_pins_prefix_ignores_unpinned_supports_exdev_and_detects_tamper() -> TestResult {
    let source = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4);
    let mut sealer = SettledSegmentSealer::new(source.path(), config, None)?;
    let entry_1 = push_synthetic_range(&mut sealer, 1..=4, true)?.ok_or("entry 1")?;
    let entry_2 = push_synthetic_range(&mut sealer, 5..=8, true)?.ok_or("entry 2")?;
    let entry_3 = push_synthetic_range(&mut sealer, 9..=12, true)?.ok_or("entry 3")?;

    let unsealed_tmp = segment_staging_dir_path(source.path()).join("in-flight.tmp");
    fs::write(&unsealed_tmp, b"unsealed")?;

    let hardlink_snap = TempDir::new()?;
    let pinned = vec![entry_1.clone(), entry_2.clone()];
    let manifest = snapshot_pinned_segments(source.path(), hardlink_snap.path(), &pinned, &[])?;
    assert_eq!(manifest.sealed_tip, Some(entry_2.end_block));
    let verified = verify_pinned_manifest_and_segments(hardlink_snap.path(), false)?;
    assert_eq!(verified, manifest);

    let unpinned_paths = SettledSegmentFilePaths::for_entry(hardlink_snap.path(), &entry_3)?;
    assert!(!unpinned_paths.shielded.exists());
    let snap_inflight = segment_staging_dir_path(hardlink_snap.path()).join("in-flight.tmp");
    assert!(!snap_inflight.exists());
    assert_hardlink_inode_match(source.path(), hardlink_snap.path(), &entry_1)?;

    let copy_snap = TempDir::new()?;
    let copied_manifest = snapshot_pinned_segments_with_linker(
        source.path(),
        copy_snap.path(),
        &pinned,
        &[],
        |_src, _dst| Err(io::Error::from(io::ErrorKind::CrossesDevices)),
    )?;
    assert_eq!(copied_manifest, manifest);
    verify_pinned_manifest_and_segments(copy_snap.path(), false)?;

    assert_pinned_tamper_and_verity_failures(modules)?;
    Ok(())
}

#[cfg(unix)]
fn assert_hardlink_inode_match(
    source_root: &Path,
    snap_root: &Path,
    entry: &SettledSegmentIndexEntry,
) -> TestResult {
    use std::os::unix::fs::MetadataExt as _;

    let src_paths = SettledSegmentFilePaths::for_entry(source_root, entry)?;
    let dst_paths = SettledSegmentFilePaths::for_entry(snap_root, entry)?;
    assert_eq!(
        fs::metadata(&src_paths.shielded)?.ino(),
        fs::metadata(&dst_paths.shielded)?.ino()
    );
    Ok(())
}

#[cfg(not(unix))]
fn assert_hardlink_inode_match(
    _source_root: &Path,
    _snap_root: &Path,
    _entry: &SettledSegmentIndexEntry,
) -> TestResult {
    Ok(())
}

fn assert_pinned_tamper_and_verity_failures(modules: SettledSegmentModules) -> TestResult {
    let target_kinds = [
        SettledSegmentKind::Shielded,
        SettledSegmentKind::Supplement,
        SettledSegmentKind::RawBlock,
    ];
    for kind in target_kinds {
        let base = TempDir::new()?;
        let source = TempDir::new()?;
        let (e1, raw1) = seal_test_stride_with_raw(source.path(), 1..=4, 4, modules)?;
        let raw_entries: Vec<_> = raw1.into_iter().collect();
        snapshot_pinned_segments_with_linker(
            source.path(),
            base.path(),
            std::slice::from_ref(&e1),
            &raw_entries,
            |_src, _dst| Err(io::Error::from(io::ErrorKind::CrossesDevices)),
        )?;
        let paths = SettledSegmentFilePaths::for_entry(base.path(), &e1)?;
        let victim = match kind {
            SettledSegmentKind::Shielded => paths.shielded,
            SettledSegmentKind::Supplement => paths.supplement.ok_or("missing sup")?,
            SettledSegmentKind::RawBlock => {
                let raw = raw_entries.first().ok_or("missing raw")?;
                segment_file_path(
                    base.path(),
                    SettledSegmentKind::RawBlock,
                    raw.start_height,
                    raw.end_block.height,
                )?
            }
        };
        strip_verity_by_replace(&victim, false)?;
        let single = std::slice::from_ref(&e1);
        assert!(verify_pinned_segments(base.path(), single, &raw_entries, true).is_err());

        strip_verity_by_replace(&victim, true)?;
        assert!(verify_pinned_segments(base.path(), single, &raw_entries, false).is_err());
    }
    Ok(())
}

#[test]
fn verify_pinned_segments_rejects_mixed_fork_cross_stride_and_cross_module() -> TestResult {
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4);
    let main_dir = TempDir::new()?;
    let mut main_sealer = SettledSegmentSealer::new(main_dir.path(), config, None)?;
    let main_e1 = push_synthetic_range(&mut main_sealer, 1..=4, true)?.ok_or("main e1")?;
    let main_e2 = push_synthetic_range(&mut main_sealer, 5..=8, true)?.ok_or("main e2")?;

    assert_mixed_stride_fork_rejection(main_dir.path(), config, &main_e1)?;
    assert_cross_module_fork_rejection(main_dir.path(), config, &main_e2)
}

fn assert_mixed_stride_fork_rejection(
    main_dir: &Path,
    config: SettledSegmentSealerConfig,
    main_e1: &SettledSegmentIndexEntry,
) -> TestResult {
    let fork_dir = TempDir::new()?;
    let mut fork_sealer = SettledSegmentSealer::new(fork_dir.path(), config, None)?;
    for height in 1..=3_u32 {
        assert_eq!(
            fork_sealer
                .push_block(build_block_input(height, true))?
                .entries,
            Vec::new()
        );
    }
    let fork_hash4 = BlockHash::from_bytes([0xef; 32]);
    let mut fork_b4 = build_block_input(4, true);
    let parts4 = fork_b4.compact_block.into_parts();
    fork_b4.compact_block = CompactBlock::new(
        BlockId::new(BlockHeight::new(4), fork_hash4),
        parts4.previous_block_hash,
        parts4.time,
        parts4.transactions,
        parts4.chain_metadata,
    )?;
    fork_b4.canonical_facts.block_header.block_hash = fork_hash4;
    let fork_entry1 = expect_single_entry(fork_sealer.push_block(fork_b4)?.entries, "fork e1")?;

    let mut fork_b5 = build_block_input(5, true);
    let parts5 = fork_b5.compact_block.into_parts();
    fork_b5.compact_block = CompactBlock::new(
        parts5.block_id,
        fork_hash4,
        parts5.time,
        parts5.transactions,
        parts5.chain_metadata,
    )?;
    fork_b5.canonical_facts.block_header.parent_hash = fork_hash4;
    assert_eq!(fork_sealer.push_block(fork_b5)?.entries, Vec::new());
    let fork_entry2 = push_synthetic_range(&mut fork_sealer, 6..=8, true)?.ok_or("fork e2")?;
    assert_ne!(fork_entry1.end_block.hash, main_e1.end_block.hash);

    let mixed_dir = TempDir::new()?;
    copy_entry_segment_files(main_dir, mixed_dir.path(), main_e1)?;
    copy_entry_segment_files(fork_dir.path(), mixed_dir.path(), &fork_entry2)?;
    assert!(matches!(
        verify_pinned_segments(
            mixed_dir.path(),
            &[main_e1.clone(), fork_entry2],
            &[],
            false
        ),
        Err(SettledSegmentsError::ChainLinkage(_))
    ));
    Ok(())
}

fn assert_cross_module_fork_rejection(
    main_dir: &Path,
    config: SettledSegmentSealerConfig,
    main_e2: &SettledSegmentIndexEntry,
) -> TestResult {
    let alt_dir = TempDir::new()?;
    let mut alt_sealer = SettledSegmentSealer::new(alt_dir.path(), config, None)?;
    let alt_prev = BlockHash::from_bytes([0xaa; 32]);
    let mut alt_b5 = build_block_input(5, true);
    let parts5 = alt_b5.compact_block.into_parts();
    alt_b5.compact_block = CompactBlock::new(
        parts5.block_id,
        alt_prev,
        parts5.time,
        parts5.transactions,
        parts5.chain_metadata,
    )?;
    alt_b5.canonical_facts.block_header.parent_hash = alt_prev;
    assert_eq!(alt_sealer.push_block(alt_b5)?.entries, Vec::new());
    let alt_entry2 = push_synthetic_range(&mut alt_sealer, 6..=8, true)?.ok_or("alt e2")?;
    assert_eq!(alt_entry2.end_block, main_e2.end_block);

    let sup_swap_dir = TempDir::new()?;
    copy_entry_segment_files(main_dir, sup_swap_dir.path(), main_e2)?;
    let alt_paths = SettledSegmentFilePaths::for_entry(alt_dir.path(), &alt_entry2)?;
    let sup_swap_paths = SettledSegmentFilePaths::for_entry(sup_swap_dir.path(), main_e2)?;
    fs::copy(
        alt_paths.supplement.as_ref().ok_or("alt sup")?,
        sup_swap_paths.supplement.as_ref().ok_or("swap sup")?,
    )?;
    let mut sup_swapped_entry = main_e2.clone();
    sup_swapped_entry.supplement_identity = alt_entry2.supplement_identity;
    assert!(matches!(
        verify_pinned_segments(sup_swap_dir.path(), &[sup_swapped_entry], &[], false),
        Err(SettledSegmentsError::ChainLinkage(_))
    ));
    Ok(())
}

fn copy_entry_segment_files(
    src_root: &Path,
    dst_root: &Path,
    entry: &SettledSegmentIndexEntry,
) -> TestResult {
    let src = SettledSegmentFilePaths::for_entry(src_root, entry)?;
    let dst = SettledSegmentFilePaths::for_entry(dst_root, entry)?;
    if let Some(parent) = dst.shielded.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::copy(&src.shielded, &dst.shielded)?;
    if let (Some(src_sup), Some(dst_sup)) = (&src.supplement, &dst.supplement) {
        if let Some(parent) = dst_sup.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(src_sup, dst_sup)?;
    }
    Ok(())
}

fn replace_file_from(src: &Path, dst: &Path) -> TestResult {
    let replaced = dst.with_extension("replaced");
    fs::copy(src, &replaced)?;
    fs::rename(&replaced, dst)?;
    Ok(())
}

fn strip_verity_by_replace(path: &Path, flip_last_byte: bool) -> TestResult {
    let mut bytes = fs::read(path)?;
    if flip_last_byte {
        let last = bytes.last_mut().ok_or("empty segment file")?;
        *last ^= 0xff;
    }
    replace_segment_file(path, &bytes)?;
    Ok(())
}

/// A kernel-verified read skips the first-read payload digest only for a file
/// an admission vouched for, and admission refuses a pinned file whose
/// payload disagrees with its own index.
#[cfg(target_os = "linux")]
#[test]
fn kernel_verified_reads_skip_the_payload_digest_only_for_vouched_files() -> TestResult {
    use std::io::Write as _;

    use super::verification_record::FileStamp;

    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: false,
        raw_bodies: false,
    };
    let mut entry = seal_test_stride(dir.path(), 1..=4, 4, modules, None)?;
    let path = SettledSegmentFilePaths::for_entry(dir.path(), &entry)?.shielded;
    let mut bytes = fs::read(&path)?;
    // Height 2's Sapling ciphertext: an interior row that boundary checks do
    // not read, in bytes that wire validation does not interpret.
    let ciphertext = [5_u8; 52];
    let at = bytes
        .windows(ciphertext.len())
        .position(|window| window == ciphertext)
        .ok_or("missing height 2 ciphertext")?;
    bytes[at + 10] ^= 0xff;
    let trailer_at = bytes.len() - 32;
    let trailer: [u8; 32] = Sha256::digest(&bytes[..trailer_at]).into();
    bytes[trailer_at..].copy_from_slice(&trailer);
    let mut index_digest = Sha256::new();
    index_digest.update(&bytes[..128]);
    index_digest.update(&bytes[trailer_at - 4 * 80..]);
    let mut verity = fs_verity::new_dyn(fs_verity::InnerHashAlgorithm::Sha256);
    verity.write_all(&bytes)?;
    let pin: [u8; 32] = verity.finalize().as_ref().try_into()?;
    entry.shielded_identity.sha256 = trailer;
    entry.shielded_identity.index_sha256 = index_digest.finalize().into();
    entry.shielded_identity.fs_verity_sha256 = Some(pin);
    let replaced = path.with_extension("replaced");
    fs::write(&replaced, &bytes)?;
    fs::rename(&replaced, &path)?;
    let height_2 = BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(2));

    let portable = SettledSegmentReaderCache::new(dir.path(), 4, false)?;
    assert!(matches!(
        portable
            .get_or_open_shielded(&entry)?
            .read_default_range(height_2, HeightOrder::Ascending),
        Err(SettledShieldedSegmentError::PayloadIntegrity(_))
    ));

    let file = fs::File::open(&path)?;
    let _verity = crate::segment_verity::simulated::SimulatedVerity::new(&file, pin)?;
    let unvouched = SettledSegmentReaderCache::new(dir.path(), 4, false)?;
    let reader = unvouched.get_or_open_shielded(&entry)?;
    assert!(reader.kernel_verified());
    assert!(matches!(
        reader.read_default_range(height_2, HeightOrder::Ascending),
        Err(SettledShieldedSegmentError::PayloadIntegrity(_))
    ));

    let vouched = SettledSegmentReaderCache::new(dir.path(), 4, false)?;
    let stamp = FileStamp::of(&file).ok_or("the segment file has no stamp")?;
    vouched.vouch_for_payloads(&entry, stamp);
    assert_eq!(
        vouched
            .get_or_open_shielded(&entry)?
            .read_default_range(height_2, HeightOrder::Ascending)?
            .len(),
        1
    );
    let refusal = verify_pinned_segments(dir.path(), &[entry], &[], false)
        .err()
        .ok_or("admission accepted a payload its index does not digest")?;
    assert!(
        refusal
            .to_string()
            .contains("streamed slab frame disagrees with row index"),
        "{refusal}"
    );
    Ok(())
}

#[test]
fn reader_cache_enforces_lru_eviction_and_identity_checks() -> TestResult {
    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    let mut entries = Vec::new();
    let mut raw_entries = Vec::new();
    for height in 1..=12_u32 {
        let batch = sealer.push_block(build_block_input(height, true))?;
        entries.extend(batch.entries);
        raw_entries.extend(batch.raw_block_entries);
    }
    let [entry_1, entry_2, entry_3]: [SettledSegmentIndexEntry; 3] =
        entries.try_into().map_err(|_| "expected 3 core entries")?;
    let raw_2 = raw_entries.get(1).ok_or("expected raw entry 2")?;

    assert!(SettledSegmentReaderCache::new(dir.path(), 0, false).is_err());
    let cache = SettledSegmentReaderCache::new(dir.path(), 2, false)?;
    assert_eq!(cache.capacity(), 2);
    assert!(cache.is_empty());

    let r1_first = cache.get_or_open(&entry_1)?;
    let _r2_first = cache.get_or_open(&entry_2)?;
    assert_eq!(cache.len(), 2);

    let r1_hit = cache.get_or_open(&entry_1)?;
    assert!(Arc::ptr_eq(&r1_first.shielded, &r1_hit.shielded));

    let _r3 = cache.get_or_open(&entry_3)?;
    assert_eq!(cache.len(), 2);
    assert!(cache.contains_start_height(entry_1.start_height));
    assert!(cache.contains_start_height(entry_3.start_height));
    assert!(!cache.contains_start_height(entry_2.start_height));

    assert_cache_identity_rejections(&cache, &entry_1);

    let _r2_reopened = cache.get_or_open(&entry_2)?;
    assert!(!cache.contains_start_height(entry_1.start_height));
    let raw_reader = cache.get_or_open_raw_block(raw_2)?;
    assert_eq!(
        raw_reader.read_raw_block(BlockHeight::new(6))?,
        build_block_fixture(6).raw_block.raw_block_bytes
    );

    assert!(cache.evict(entry_2.start_height));
    assert!(!cache.evict(entry_2.start_height));
    cache.clear();
    assert!(cache.is_empty());
    Ok(())
}

#[test]
fn shared_readers_pin_even_unopened_strides() -> TestResult {
    let dir = TempDir::new()?;
    let entries = seal_multi_test_strides(dir.path(), 2, 4, SettledSegmentModules::default())?;
    let shared = SharedSettledSegmentReaders::default();
    let key = [1; 32];
    let first = shared.admit(dir.path(), &key, &entries, &[])?;
    let mut changed = entries.clone();
    let checkpoint = entries[0].end_sequence_checkpoint;
    changed[0].end_sequence_checkpoint = CanonicalSequenceCheckpoint::from_admitted_parts(
        checkpoint.through(),
        checkpoint.retained_block_count(),
        checkpoint.sequence_digest(),
        checkpoint.logical_replay_bytes() + 1,
    );
    let second = shared.admit(dir.path(), &key, &changed, &[])?;
    assert!(!Arc::ptr_eq(&first, &second));
    for (cache, entry) in [(&first, &entries[0]), (&second, &changed[0])] {
        let reader = cache.get_or_open_shielded(entry)?;
        let range = BlockHeightRange::inclusive(entry.start_height, entry.end_block.height);
        assert_eq!(
            reader
                .read_default_range(range, HeightOrder::Ascending)?
                .len(),
            4
        );
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_shorter_unread_corpus_keeps_the_longer_cache_in_the_shared_slot() -> TestResult {
    let dir = TempDir::new()?;
    let entries = seal_multi_test_strides(dir.path(), 2, 4, SettledSegmentModules::default())?;
    let shared = SharedSettledSegmentReaders::default();
    let key = [1; 32];
    let first = shared.admit(dir.path(), &key, &entries, &[])?;
    let shorter = shared.admit(dir.path(), &key, &entries[..1], &[])?;
    assert!(!Arc::ptr_eq(&first, &shorter));
    assert!(Arc::ptr_eq(
        &first,
        &shared.admit(dir.path(), &key, &entries, &[])?
    ));
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_shorter_corpus_of_another_store_takes_the_shared_slot() -> TestResult {
    let dir = TempDir::new()?;
    let entries = seal_multi_test_strides(dir.path(), 2, 4, SettledSegmentModules::default())?;
    let shared = SharedSettledSegmentReaders::default();
    shared.admit(dir.path(), &[1; 32], &entries, &[])?;
    let rebuilt = shared.admit(dir.path(), &[2; 32], &entries[..1], &[])?;
    assert!(Arc::ptr_eq(
        &rebuilt,
        &shared.admit(dir.path(), &[2; 32], &entries[..1], &[])?
    ));
    Ok(())
}

#[test]
fn corpus_growth_rechecks_strides_another_generation_counted() -> TestResult {
    let dir = TempDir::new()?;
    let entries = seal_multi_test_strides(dir.path(), 2, 4, SettledSegmentModules::default())?;
    let cache = SettledSegmentReaderCache::with_admitted_corpus(dir.path(), &entries, &[])?;
    cache.prepare_corpus_growth(&entries[1..], &[])?;

    let mut changed = entries[1].clone();
    changed.shielded_identity.sha256[0] ^= 0x01;
    assert!(matches!(
        cache.prepare_corpus_growth(std::slice::from_ref(&changed), &[]),
        Err(SettledSegmentsError::ChainLinkage(_))
    ));

    fs::remove_file(SettledSegmentFilePaths::for_entry(dir.path(), &entries[1])?.shielded)?;
    assert!(matches!(
        cache.prepare_corpus_growth(&entries[1..], &[]),
        Err(SettledSegmentsError::InvalidLayout(_))
    ));
    Ok(())
}

#[test]
fn shared_readers_resample_the_budget_in_both_directions() -> TestResult {
    let dir = TempDir::new()?;
    let entries = seal_multi_test_strides(dir.path(), 1, 4, SettledSegmentModules::default())?;
    let shared = SharedSettledSegmentReaders::default();
    let admit = |budget| -> Result<_, SettledSegmentsError> {
        let mut cache =
            SettledSegmentReaderCache::with_corpus_budget(dir.path(), &entries, &[], budget)?;
        shared.commit(
            &[1; 32],
            &mut cache,
            crate::StoreRole::CanonicalSecondary,
            true,
        );
        Ok(cache)
    };
    let initial = admit(None)?;
    let constrained = admit(NonZeroU64::new(1))?;
    let restored = admit(None)?;
    assert!(!initial.constrained());
    assert!(constrained.constrained());
    assert!(!restored.constrained());
    assert!(!Arc::ptr_eq(&initial, &constrained));
    assert!(!Arc::ptr_eq(&constrained, &restored));
    Ok(())
}

#[cfg(unix)]
#[test]
fn shared_readers_serve_a_generation_only_the_strides_it_admits() -> TestResult {
    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    let entry_1 = push_synthetic_range(&mut sealer, 1..=4, true)?.ok_or("entry 1")?;
    let entry_2 = push_synthetic_range(&mut sealer, 5..=8, true)?.ok_or("entry 2")?;
    let both = [entry_1.clone(), entry_2.clone()];
    let shared = SharedSettledSegmentReaders::default();
    let store_key = [1_u8; 32];

    let first = shared.admit(dir.path(), &store_key, std::slice::from_ref(&entry_1), &[])?;
    let reader = first.get_or_open_shielded(&entry_1)?;
    // A later generation of the same store that admits more strides reads
    // through the readers the first one opened.
    let grown = shared.admit(dir.path(), &store_key, &both, &[])?;
    assert!(Arc::ptr_eq(&first, &grown));
    assert!(Arc::ptr_eq(&reader, &grown.get_or_open_shielded(&entry_1)?));
    assert_eq!(grown.open_count(SettledSegmentKind::Shielded), 1);

    // A replaced stride gets a new cache, so its old reader is never served for it.
    let mut replaced = entry_1.clone();
    replaced.shielded_identity.sha256[0] ^= 0x01;
    let after_replace = shared.admit(
        dir.path(),
        &store_key,
        &[replaced.clone(), entry_2.clone()],
        &[],
    )?;
    assert!(!Arc::ptr_eq(&first, &after_replace));
    assert!(!after_replace.contains_module(entry_1.start_height, SettledSegmentKind::Shielded));
    assert!(after_replace.get_or_open_shielded(&replaced).is_err());
    // The generation that admitted the old stride keeps its reader.
    assert!(Arc::ptr_eq(&reader, &first.get_or_open_shielded(&entry_1)?));

    // A removed stride also gets a new cache.
    let current = shared.admit(dir.path(), &store_key, &both, &[])?;
    current.get_or_open_shielded(&entry_2)?;
    let after_remove = shared.admit(dir.path(), &store_key, std::slice::from_ref(&entry_1), &[])?;
    assert!(!Arc::ptr_eq(&current, &after_remove));
    assert!(!after_remove.contains_module(entry_2.start_height, SettledSegmentKind::Shielded));

    // Another store at the same path gets a new cache.
    let other_store = shared.admit(dir.path(), &[2_u8; 32], std::slice::from_ref(&entry_1), &[])?;
    assert!(!Arc::ptr_eq(&after_remove, &other_store));
    Ok(())
}

#[test]
fn an_older_corpus_growth_admitted_last_keeps_the_newer_gauges() -> TestResult {
    let dir = TempDir::new()?;
    let entries = seal_multi_test_strides(
        dir.path(),
        3,
        4,
        SettledSegmentModules {
            supplement: true,
            raw_bodies: true,
        },
    )?;
    let mut corpus_bytes = 0;
    for entry in &entries {
        let paths = SettledSegmentFilePaths::for_entry(dir.path(), entry)?;
        for path in [Some(paths.shielded), paths.supplement]
            .into_iter()
            .flatten()
        {
            corpus_bytes += fs::metadata(path)?.len();
        }
    }
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let cache = SettledSegmentReaderCache::with_corpus_budget(
        dir.path(),
        &entries[..1],
        &[],
        NonZeroU64::new(1),
    )?;
    // Two generations prepare growth from the same corpus, and the one that
    // saw fewer strides is admitted last.
    let older = cache.prepare_corpus_growth(&entries[1..2], &[])?;
    let newer = cache.prepare_corpus_growth(&entries[1..], &[])?;
    cache.admit_corpus_growth(newer, crate::StoreRole::CanonicalSecondary);
    cache.admit_corpus_growth(older, crate::StoreRole::CanonicalSecondary);
    let metrics = recorder.handle().render();
    for metric in ["corpus_bytes", "corpus_to_budget_ratio"] {
        let expected = format!(
            "zinder_store_settled_segment_{metric}{{store_role=\"canonical_secondary\"}} {corpus_bytes}"
        );
        assert!(
            metrics.lines().any(|line| line == expected),
            "missing {expected} in {metrics}"
        );
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn shared_readers_do_not_serve_a_store_replaced_at_the_same_path() -> TestResult {
    fn copy_tree(from: &Path, to: &Path) -> io::Result<()> {
        fs::create_dir(to)?;
        for child in fs::read_dir(from)? {
            let child = child?;
            let target = to.join(child.file_name());
            if child.file_type()?.is_dir() {
                copy_tree(&child.path(), &target)?;
            } else {
                fs::copy(child.path(), target)?;
            }
        }
        Ok(())
    }

    let dir = TempDir::new()?;
    let source = dir.path().join("source");
    let primary = dir.path().join("primary");
    fs::create_dir(&source)?;
    let entries = seal_multi_test_strides(
        &source,
        2,
        4,
        SettledSegmentModules {
            supplement: true,
            raw_bodies: true,
        },
    )?;
    let [entry_1, entry_2] = entries.as_slice() else {
        return Err("expected two strides".into());
    };
    // The store first holds only the first stride.
    copy_tree(&source, &primary)?;
    let paths_2 = SettledSegmentFilePaths::for_entry(&primary, entry_2)?;
    for path in [Some(paths_2.shielded), paths_2.supplement]
        .into_iter()
        .flatten()
    {
        fs::remove_file(path)?;
    }
    let shared = SharedSettledSegmentReaders::default();
    let store_key = [1_u8; 32];
    let first = shared.admit(&primary, &store_key, std::slice::from_ref(entry_1), &[])?;
    let reader = first.get_or_open_shielded(entry_1)?;

    // A copy that keeps the store key, and so the same strides and key,
    // replaces it at the same path and adds the second stride.
    fs::rename(&primary, dir.path().join("retired"))?;
    copy_tree(&source, &primary)?;
    let replaced = shared.admit(&primary, &store_key, &entries, &[])?;
    assert!(!Arc::ptr_eq(&first, &replaced));
    assert!(!Arc::ptr_eq(
        &reader,
        &replaced.get_or_open_shielded(entry_1)?
    ));
    replaced.get_or_open_shielded(entry_2)?;
    // The generation on the old store keeps its reader.
    assert!(Arc::ptr_eq(&reader, &first.get_or_open_shielded(entry_1)?));
    Ok(())
}

fn assert_cache_identity_rejections(
    cache: &SettledSegmentReaderCache,
    entry_1: &SettledSegmentIndexEntry,
) {
    let mut wrong_sha = entry_1.clone();
    wrong_sha.shielded_identity.sha256[0] ^= 0x01;
    assert!(cache.get_or_open(&wrong_sha).is_err());

    let mut wrong_modules = entry_1.clone();
    wrong_modules.has_supplement = false;
    wrong_modules.supplement_identity = None;
    assert!(cache.get_or_open(&wrong_modules).is_err());

    let mut wrong_end = entry_1.clone();
    wrong_end.end_block.hash = BlockHash::from_bytes([0xde; 32]);
    wrong_end.shielded_identity.end_block = wrong_end.end_block;
    assert!(cache.get_or_open(&wrong_end).is_err());
}

struct SyntheticBlockFixture {
    compact_block: CompactBlock,
    canonical_facts: CanonicalBlockFacts,
    raw_block: LiveTailRawBlock,
    tx0_raw: Vec<u8>,
}

fn seal_test_stride_with_raw(
    store_root: &Path,
    heights: std::ops::RangeInclusive<u32>,
    stride: u32,
    modules: SettledSegmentModules,
) -> Result<(SettledSegmentIndexEntry, Option<RawBlockSegmentIdentity>), SettledSegmentsError> {
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(stride)
            .with_supplement_options(SettledSupplementSegmentWriteOptions::default())
            .with_raw_block_codec(RawBlockCodec::Zstd);
    let mut sealer = SettledSegmentSealer::new(store_root, config, None)?;
    let mut tail_entry = None;
    let mut tail_raw = None;
    for height in heights {
        let input = build_block_input(height, modules.raw_bodies);
        let batch = sealer.push_block(input)?;
        if let Some(entry) = batch.entries.into_iter().last() {
            tail_entry = Some(entry);
        }
        if let Some(raw) = batch.raw_block_entries.into_iter().last() {
            tail_raw = Some(raw);
        }
    }
    let entry = tail_entry
        .ok_or_else(|| SettledSegmentsError::ChainLinkage("stride did not seal".to_owned()))?;
    Ok((entry, tail_raw))
}

fn seal_test_stride(
    store_root: &Path,
    heights: std::ops::RangeInclusive<u32>,
    stride: u32,
    modules: SettledSegmentModules,
    prior: Option<CanonicalSequenceCheckpoint>,
) -> Result<SettledSegmentIndexEntry, SettledSegmentsError> {
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(stride)
            .with_supplement_options(SettledSupplementSegmentWriteOptions::default())
            .with_raw_block_codec(RawBlockCodec::Zstd);
    let mut sealer = SettledSegmentSealer::new(store_root, config, prior)?;
    push_synthetic_range(&mut sealer, heights, modules.raw_bodies)?
        .ok_or_else(|| SettledSegmentsError::ChainLinkage("stride did not seal".to_owned()))
}

fn expect_single_entry(
    entries: Vec<SettledSegmentIndexEntry>,
    message: &str,
) -> Result<SettledSegmentIndexEntry, Box<dyn std::error::Error>> {
    let [entry]: [SettledSegmentIndexEntry; 1] =
        entries.try_into().map_err(|_| message.to_owned())?;
    Ok(entry)
}

fn push_synthetic_range(
    sealer: &mut SettledSegmentSealer,
    heights: std::ops::RangeInclusive<u32>,
    include_raw: bool,
) -> Result<Option<SettledSegmentIndexEntry>, SettledSegmentsError> {
    let mut tail_entry = None;
    for height in heights {
        let input = build_block_input(height, include_raw);
        let batch = sealer.push_block(input)?;
        if !batch.entries.is_empty() {
            tail_entry = batch.entries.into_iter().last();
        }
    }
    Ok(tail_entry)
}

fn build_block_input(height: u32, include_raw: bool) -> SettledSegmentBlockInput {
    let fixture = build_block_fixture(height);
    SettledSegmentBlockInput {
        compact_block: fixture.compact_block,
        native_bytes: 1_024 + usize::try_from(height).unwrap_or(0),
        canonical_facts: fixture.canonical_facts,
        raw_block: include_raw.then_some(fixture.raw_block),
    }
}

fn deterministic_hash(tag: u8, height: u32) -> [u8; 32] {
    let mut out = [0_u8; 32];
    out[0] = tag;
    out[1..5].copy_from_slice(&height.to_be_bytes());
    out
}

fn build_block_fixture(height: u32) -> SyntheticBlockFixture {
    let block_hash = BlockHash::from_bytes(deterministic_hash(0xa1, height));
    let prev_hash = if height == 0 {
        BlockHash::from_bytes([0_u8; 32])
    } else {
        BlockHash::from_bytes(deterministic_hash(0xa1, height - 1))
    };
    let tx0_id = TransactionId::from_bytes(deterministic_hash(0xb0, height));
    let tx1_id = TransactionId::from_bytes(deterministic_hash(0xb1, height));
    let (raw_bytes, raw_block, tx0_raw, tx1_raw) = build_raw_block_and_slices(height);

    let block_time = 1_700_000_000_u32 + height;
    let compact_txs = build_compact_txs(height, tx0_id, tx1_id);
    let metadata = CompactChainMetadata {
        sapling_commitment_tree_size: 10 + height,
        orchard_commitment_tree_size: 20 + height,
        ironwood_commitment_tree_size: 30 + height,
    };
    let block_id = BlockId::new(BlockHeight::new(height), block_hash);
    let compact_block = CompactBlock::new(block_id, prev_hash, block_time, compact_txs, metadata)
        .unwrap_or_else(|_| CompactBlock::empty(block_id, prev_hash, block_time, metadata));

    let tx_facts = vec![
        build_tx_facts(tx0_id, &tx0_raw, height, true),
        build_tx_facts(tx1_id, &tx1_raw, height, false),
    ];
    let canonical_facts = CanonicalBlockFacts {
        block_header: BlockHeaderArtifact::new(
            BlockHeight::new(height),
            block_hash,
            prev_hash,
            [0x33; 32],
            [0x44; 32],
            i64::from(block_time),
            0x1f07_ffff,
            [0x55; 32],
            4,
            u64::try_from(raw_bytes.len()).unwrap_or(0),
        ),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&raw_bytes),
        transactions: tx_facts,
    };
    SyntheticBlockFixture {
        compact_block,
        canonical_facts,
        raw_block,
        tx0_raw,
    }
}

fn build_raw_block_and_slices(height: u32) -> (Vec<u8>, LiveTailRawBlock, Vec<u8>, Vec<u8>) {
    let tx0_raw = format!("raw-tx0-height-{height}").into_bytes();
    let tx1_raw = format!("raw-tx1-height-{height}").into_bytes();
    let mut raw_bytes = format!("hdr-{height}:").into_bytes();
    let tx0_off = u32::try_from(raw_bytes.len()).unwrap_or(0);
    let tx0_len = u32::try_from(tx0_raw.len()).unwrap_or(0);
    raw_bytes.extend_from_slice(&tx0_raw);
    let tx1_off = u32::try_from(raw_bytes.len()).unwrap_or(0);
    let tx1_len = u32::try_from(tx1_raw.len()).unwrap_or(0);
    raw_bytes.extend_from_slice(&tx1_raw);

    let slices = [
        RawBlockTransactionSlice::new(tx0_off, tx0_len),
        RawBlockTransactionSlice::new(tx1_off, tx1_len),
    ];
    let raw_block = LiveTailRawBlock::from_bytes_and_slices(raw_bytes.clone(), &slices)
        .unwrap_or_else(|_| LiveTailRawBlock {
            raw_block_bytes: Vec::new(),
            tx_slices: Vec::new(),
        });
    (raw_bytes, raw_block, tx0_raw, tx1_raw)
}

fn build_compact_txs(
    height: u32,
    tx0_id: TransactionId,
    tx1_id: TransactionId,
) -> Vec<CompactTransaction> {
    let seed = u8::try_from(height % 200).unwrap_or(1);
    vec![
        CompactTransaction {
            index: 0,
            transaction_id: tx0_id,
            data: CompactTransactionData {
                fee_zat: Some(1_000),
                sapling_spends: vec![CompactSaplingSpend {
                    nullifier: [seed; 32],
                }],
                sapling_outputs: vec![CompactSaplingOutput {
                    commitment: [seed + 1; 32],
                    ephemeral_key: [seed + 2; 32],
                    ciphertext: [seed + 3; 52],
                }],
                orchard_actions: vec![CompactShieldedAction {
                    nullifier: [seed + 4; 32],
                    commitment: [seed + 5; 32],
                    ephemeral_key: [seed + 6; 32],
                    ciphertext: [seed + 7; 52],
                }],
                ironwood_actions: vec![CompactShieldedAction {
                    nullifier: [seed + 8; 32],
                    commitment: [seed + 9; 32],
                    ephemeral_key: [seed + 10; 32],
                    ciphertext: [seed + 11; 52],
                }],
                transparent_inputs: vec![CompactTransparentInput {
                    previous_transaction_id: TransactionId::from_bytes([0x99; 32]),
                    previous_output_index: 1,
                }],
                transparent_outputs: vec![CompactTransparentOutput {
                    value_zat: 50_000,
                    script_pub_key: vec![0x76, 0xa9, 0x14],
                }],
                ..CompactTransactionData::default()
            },
        },
        CompactTransaction {
            index: 1,
            transaction_id: tx1_id,
            data: CompactTransactionData {
                fee_zat: None,
                sapling_spends: Vec::new(),
                sapling_outputs: Vec::new(),
                orchard_actions: Vec::new(),
                ironwood_actions: Vec::new(),
                transparent_inputs: Vec::new(),
                transparent_outputs: vec![CompactTransparentOutput {
                    value_zat: 25_000,
                    script_pub_key: vec![0x51],
                }],
                ..CompactTransactionData::default()
            },
        },
    ]
}

fn build_tx_facts(
    txid: TransactionId,
    raw_tx: &[u8],
    height: u32,
    shielded: bool,
) -> CanonicalTransactionFacts {
    let counts = if shielded {
        TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 1,
            sapling_spend_count: 1,
            sapling_output_count: 1,
            orchard_action_count: 1,
            ironwood_action_count: 1,
            sprout_joinsplit_count: 0,
            transparent_legacy_input_size_bytes: 148,
            transparent_pq_input_size_bytes: 0,
            transparent_output_size_bytes: 11,
        }
    } else {
        TransactionComponentCounts {
            transparent_input_count: 0,
            transparent_output_count: 1,
            sapling_spend_count: 0,
            sapling_output_count: 0,
            orchard_action_count: 0,
            ironwood_action_count: 0,
            sprout_joinsplit_count: 0,
            transparent_legacy_input_size_bytes: 0,
            transparent_pq_input_size_bytes: 0,
            transparent_output_size_bytes: 11,
        }
    };
    let anchor = shielded.then_some([0x64; 32]);
    let tx_size = u32::try_from(raw_tx.len()).unwrap_or(0);
    CanonicalTransactionFacts {
        public_facts: TransactionPublicFacts {
            transaction_id: txid,
            auth_digest: Some(AuthDigest::from_bytes([0x62; 32])),
            wtxid: Some(Wtxid::from_bytes([0x63; 64])),
            version: TransactionVersion::V6,
            consensus_branch_id: Some(ConsensusBranchId::new(0x1234_5678)),
            lock_time: LockTime::Height(BlockHeight::new(height)),
            expiry_height: Some(BlockHeight::new(height + 20)),
            size_bytes: tx_size,
            counts,
            orchard_value_balance_zat: shielded.then_some(-10),
            orchard_anchor: anchor,
            ironwood_value_balance_zat: shielded.then_some(0),
            privacy_shape: if shielded {
                PrivacyShape::Mixed
            } else {
                PrivacyShape::Coinbase
            },
            is_coinbase: !shielded,
            unsupported_sections: if shielded {
                vec![UnsupportedSection::FutureVersionHeader]
            } else {
                Vec::new()
            },
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        },
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(raw_tx),
        intrinsic_value_balances: TransactionIntrinsicValueBalances::new(0, 0, -10, 0),
        transparent_inputs: if shielded {
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::new(TransactionId::from_bytes([0x99; 32]), 1),
            )]
        } else {
            Vec::new()
        },
        transparent_outputs: vec![TransparentOutputFact::script(
            0,
            if shielded { 50_000 } else { 25_000 },
            vec![0x76, 0xa9],
        )],
        post_quantum_inputs: Vec::new(),
        lockbox_deposits: Vec::new(),
    }
}

#[test]
fn sealer_rolls_over_before_raw_slab_limit_under_uncompressed_codec() -> TestResult {
    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let sample_raw_len = build_block_input(1, true)
        .raw_block
        .as_ref()
        .ok_or("missing raw block fixture")?
        .raw_block_bytes
        .len();
    let per_block_frame = u64::try_from(RAW_FRAME_PREFIX_LEN + sample_raw_len)?;
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(6)
            .with_raw_block_codec(RawBlockCodec::None)
            .with_max_raw_segment_bytes(
                u64::try_from(
                    RAW_HEADER_LEN
                        + RAW_TRAILER_LEN
                        + 2 * RAW_ROW_INDEX_ENTRY_LEN
                        + 4 * RAW_TX_SLICE_ENTRY_LEN,
                )? + per_block_frame * 2
                    + 4,
            );
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;

    let mut sealed_entries = Vec::new();
    let mut raw_entries = Vec::new();
    for height in 1..=6_u32 {
        let batch = sealer.push_block(build_block_input(height, true))?;
        sealed_entries.extend(batch.entries);
        raw_entries.extend(batch.raw_block_entries);
    }
    assert_eq!(
        sealed_entries
            .iter()
            .map(|entry| (entry.start_height.value(), entry.end_block.height.value()))
            .collect::<Vec<_>>(),
        vec![(1, 6)]
    );
    assert_eq!(raw_entries.len(), 3);
    assert_eq!(
        raw_entries
            .iter()
            .map(|entry| (entry.start_height.value(), entry.end_block.height.value()))
            .collect::<Vec<_>>(),
        vec![(1, 2), (3, 4), (5, 6)]
    );
    assert_eq!(sealer.pending_len(), 0);
    verify_pinned_segments(dir.path(), &sealed_entries, &raw_entries, false)?;
    Ok(())
}

fn build_componentless_and_wide_fee_input(
    wide_fee: u64,
) -> Result<SettledSegmentBlockInput, Box<dyn std::error::Error>> {
    let mut block_input = build_block_input(1, true);
    let parts = block_input.compact_block.into_parts();
    let tx2_id = TransactionId::from_bytes(deterministic_hash(0xb2, 1));
    let mut compact_txs = parts.transactions;
    compact_txs[0].data.fee_zat = Some(wide_fee);
    compact_txs.push(CompactTransaction {
        index: 2,
        transaction_id: tx2_id,
        data: CompactTransactionData {
            fee_zat: None,
            sapling_spends: Vec::new(),
            sapling_outputs: Vec::new(),
            orchard_actions: Vec::new(),
            ironwood_actions: Vec::new(),
            transparent_inputs: Vec::new(),
            transparent_outputs: Vec::new(),
            ..CompactTransactionData::default()
        },
    });
    block_input.compact_block = CompactBlock::new(
        parts.block_id,
        parts.previous_block_hash,
        parts.time,
        compact_txs,
        parts.chain_metadata,
    )?;

    let tx2_raw = b"raw-tx2-componentless".to_vec();
    let mut raw_bytes = block_input
        .raw_block
        .as_ref()
        .ok_or("missing raw block")?
        .raw_block_bytes
        .clone();
    let mut tx_slices = block_input
        .raw_block
        .as_ref()
        .ok_or("missing raw slices")?
        .raw_slices();
    let tx2_off = u32::try_from(raw_bytes.len())?;
    let tx2_len = u32::try_from(tx2_raw.len())?;
    raw_bytes.extend_from_slice(&tx2_raw);
    tx_slices.push(RawBlockTransactionSlice::new(tx2_off, tx2_len));
    block_input.raw_block = Some(LiveTailRawBlock::from_bytes_and_slices(
        raw_bytes.clone(),
        &tx_slices,
    )?);
    block_input.canonical_facts.serialized_bytes_digest =
        SerializedBytesDigest::from_serialized_bytes(&raw_bytes);
    let mut tx2_facts = build_tx_facts(tx2_id, &tx2_raw, 1, false);
    tx2_facts.public_facts.counts.transparent_output_count = 0;
    tx2_facts.public_facts.counts.transparent_output_size_bytes = 0;
    tx2_facts.transparent_outputs.clear();
    tx2_facts.public_facts.is_coinbase = false;
    block_input.canonical_facts.transactions.push(tx2_facts);
    Ok(block_input)
}

#[test]
fn sealer_preserves_all_componentless_compact_transactions_with_supplement() -> TestResult {
    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let wide_fee = u64::from(u32::MAX) + 77;
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(1);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    let block_input = build_componentless_and_wide_fee_input(wide_fee)?;
    let expected_block = block_input.compact_block.clone();
    let batch = sealer.push_block(block_input)?;
    let entry = expect_single_entry(batch.entries, "segment size 1 should seal immediately")?;
    verify_pinned_segments(
        dir.path(),
        std::slice::from_ref(&entry),
        &batch.raw_block_entries,
        false,
    )?;

    let paths = SettledSegmentFilePaths::for_entry(dir.path(), &entry)?;
    let shielded_reader = SettledShieldedSegmentReader::open(
        &paths.shielded,
        &entry.shielded_identity,
        SettledShieldedSegmentOpenOptions::default(),
    )?;
    let wire_blocks = shielded_reader.read_default_range_for_reconstruction(
        BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(1)),
        HeightOrder::Ascending,
    )?;
    let sup_reader = SettledSupplementSegmentReader::open(
        paths.supplement.as_deref().ok_or("missing supplement")?,
        entry.supplement_identity.as_ref().ok_or("missing sup id")?,
        SettledSupplementSegmentOpenOptions::default(),
    )?;
    let reconstructed =
        sup_reader.reconstruct_block(BlockHeight::new(1), &wire_blocks[0].payload())?;
    assert_eq!(reconstructed.transactions().len(), 3);
    assert_eq!(reconstructed.transactions()[0].data.fee_zat, Some(wide_fee));
    assert_eq!(
        reconstructed.transactions()[2],
        expected_block.transactions()[2]
    );

    let mut tail_record = LiveTailBlockRecord::from_compact_block(&expected_block, true, None)?;
    assert!(
        tail_record
            .splice_compact_block(CompactBlockSpliceSelection::default())
            .is_err()
    );
    let sup = tail_record.supplement.as_mut().ok_or("missing tail sup")?;
    sup.transparent_transactions[0].transparent_inputs.clear();
    sup.transparent_transactions[0].transparent_outputs.clear();
    sup.transparent_transactions[0].fee_zat = None;
    assert!(tail_record.validate().is_err());
    Ok(())
}

#[cfg(unix)]
#[test]
fn verified_dir_blocks_symlink_swap_outside_store() -> TestResult {
    let main_dir = TempDir::new()?;
    let ext_dir = TempDir::new()?;
    let snap_dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let entry = seal_test_stride(main_dir.path(), 1..=4, 4, modules, None)?;
    copy_entry_segment_files(main_dir.path(), ext_dir.path(), &entry)?;

    let main_paths = SettledSegmentFilePaths::for_entry(main_dir.path(), &entry)?;
    let ext_paths = SettledSegmentFilePaths::for_entry(ext_dir.path(), &entry)?;
    fs::remove_file(&main_paths.shielded)?;
    std::os::unix::fs::symlink(&ext_paths.shielded, &main_paths.shielded)?;

    assert!(
        verify_pinned_segments(main_dir.path(), std::slice::from_ref(&entry), &[], false).is_err()
    );
    assert!(
        snapshot_pinned_segments(
            main_dir.path(),
            snap_dir.path(),
            std::slice::from_ref(&entry),
            &[],
        )
        .is_err()
    );
    let cache = SettledSegmentReaderCache::new(main_dir.path(), 4, false)?;
    assert!(cache.get_or_open(&entry).is_err());

    fs::remove_file(&main_paths.shielded)?;
    fs::copy(&ext_paths.shielded, &main_paths.shielded)?;
    let main_shielded_dir = segment_dir_path(main_dir.path(), SettledSegmentKind::Shielded);
    let ext_shielded_dir = segment_dir_path(ext_dir.path(), SettledSegmentKind::Shielded);
    fs::remove_dir_all(&main_shielded_dir)?;
    std::os::unix::fs::symlink(&ext_shielded_dir, &main_shielded_dir)?;
    assert!(verify_pinned_segments(main_dir.path(), &[entry], &[], false).is_err());
    Ok(())
}

#[test]
fn snapshot_rejects_raw_block_segment_integrity_mismatch() -> TestResult {
    let main_dir = TempDir::new()?;
    let alt_dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let (main_entry, main_raw) = seal_test_stride_with_raw(main_dir.path(), 1..=4, 4, modules)?;
    let main_raw = main_raw.ok_or("expected raw block identity")?;
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4)
            .with_raw_block_codec(RawBlockCodec::Zstd);
    let mut alt_sealer = SettledSegmentSealer::new(alt_dir.path(), config, None)?;
    assert_eq!(
        alt_sealer.push_block(build_block_input(1, true))?.entries,
        Vec::new()
    );

    let mut alt_b2 = build_block_input(2, true);
    let modified_raw = b"hdr-2:interior-tx0interior-tx1".to_vec();
    let alt_slices = [
        RawBlockTransactionSlice::new(6, 12),
        RawBlockTransactionSlice::new(18, 12),
    ];
    alt_b2.raw_block = Some(LiveTailRawBlock::from_bytes_and_slices(
        modified_raw.clone(),
        &alt_slices,
    )?);
    alt_b2.canonical_facts.serialized_bytes_digest =
        SerializedBytesDigest::from_serialized_bytes(&modified_raw);
    alt_b2.canonical_facts.transactions[0].serialized_bytes_digest =
        SerializedBytesDigest::from_serialized_bytes(&modified_raw[6..18]);
    alt_b2.canonical_facts.transactions[1].serialized_bytes_digest =
        SerializedBytesDigest::from_serialized_bytes(&modified_raw[18..30]);
    assert_eq!(alt_sealer.push_block(alt_b2)?.entries, Vec::new());
    assert_eq!(
        alt_sealer.push_block(build_block_input(3, true))?.entries,
        Vec::new()
    );
    let alt_batch = alt_sealer.push_block(build_block_input(4, true))?;
    let alt_raw = alt_batch
        .raw_block_entries
        .first()
        .ok_or("alt stride should seal raw block at height 4")?;

    let main_raw_path = segment_file_path(
        main_dir.path(),
        SettledSegmentKind::RawBlock,
        main_raw.start_height,
        main_raw.end_block.height,
    )?;
    let alt_raw_path = segment_file_path(
        alt_dir.path(),
        SettledSegmentKind::RawBlock,
        alt_raw.start_height,
        alt_raw.end_block.height,
    )?;
    replace_file_from(&alt_raw_path, &main_raw_path)?;
    assert!(matches!(
        verify_pinned_segments(
            main_dir.path(),
            std::slice::from_ref(&main_entry),
            std::slice::from_ref(&main_raw),
            false,
        ),
        Err(SettledSegmentsError::RawBlock(_))
    ));
    Ok(())
}

#[test]
fn sealer_rolls_over_before_shielded_slab_and_raw_tx_caps() -> TestResult {
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let sample_shielded =
        encode_default_shielded_payload(&build_block_input(1, true).compact_block)?;
    let shielded_frame_len = u64::try_from(SHIELDED_FRAME_PREFIX_LEN + sample_shielded.0.len())?;
    let shielded_dir = TempDir::new()?;
    let shielded_cfg =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4)
            .with_max_shielded_segment_bytes(
                u64::try_from(
                    SHIELDED_HEADER_LEN + SHIELDED_TRAILER_LEN + 2 * SHIELDED_ROW_INDEX_ENTRY_LEN,
                )? + shielded_frame_len * 2
                    + 8,
            );
    let mut shielded_sealer = SettledSegmentSealer::new(shielded_dir.path(), shielded_cfg, None)?;
    let mut shielded_entries = Vec::new();
    let mut shielded_raw_entries = Vec::new();
    for height in 1..=4_u32 {
        let batch = shielded_sealer.push_block(build_block_input(height, true))?;
        shielded_entries.extend(batch.entries);
        shielded_raw_entries.extend(batch.raw_block_entries);
    }
    assert_eq!(
        shielded_entries
            .iter()
            .map(|entry| (entry.start_height.value(), entry.end_block.height.value()))
            .collect::<Vec<_>>(),
        vec![(1, 2), (3, 4)]
    );
    verify_pinned_segments(
        shielded_dir.path(),
        &shielded_entries,
        &shielded_raw_entries,
        false,
    )?;

    let tx_cap_dir = TempDir::new()?;
    let tx_cap_cfg =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4)
            .with_max_raw_tx_entries(3);
    let mut tx_cap_sealer = SettledSegmentSealer::new(tx_cap_dir.path(), tx_cap_cfg, None)?;
    let mut tx_cap_core_entries = Vec::new();
    let mut tx_cap_raw_entries = Vec::new();
    for height in 1..=4_u32 {
        let batch = tx_cap_sealer.push_block(build_block_input(height, true))?;
        tx_cap_core_entries.extend(batch.entries);
        tx_cap_raw_entries.extend(batch.raw_block_entries);
    }
    assert_eq!(
        tx_cap_core_entries
            .iter()
            .map(|entry| (entry.start_height.value(), entry.end_block.height.value()))
            .collect::<Vec<_>>(),
        vec![(1, 4)]
    );
    assert_eq!(
        tx_cap_raw_entries
            .iter()
            .map(|entry| (entry.start_height.value(), entry.end_block.height.value()))
            .collect::<Vec<_>>(),
        vec![(1, 1), (2, 2), (3, 3), (4, 4)]
    );
    verify_pinned_segments(
        tx_cap_dir.path(),
        &tx_cap_core_entries,
        &tx_cap_raw_entries,
        false,
    )?;
    Ok(())
}

#[test]
fn encode_default_shielded_payload_validates_omitted_wide_fees_in_strict_mode() -> TestResult {
    let wide_fee = Some(u64::from(u32::MAX) + 1);
    let metadata = CompactChainMetadata {
        sapling_commitment_tree_size: 0,
        orchard_commitment_tree_size: 0,
        ironwood_commitment_tree_size: 0,
    };
    let cases = [
        (
            21_u32,
            CompactTransactionData {
                fee_zat: wide_fee,
                transparent_outputs: vec![CompactTransparentOutput {
                    value_zat: 1_000,
                    script_pub_key: vec![0x51],
                }],
                ..CompactTransactionData::default()
            },
        ),
        (
            22_u32,
            CompactTransactionData {
                fee_zat: wide_fee,
                ..CompactTransactionData::default()
            },
        ),
    ];
    for (height, tx_scan) in cases {
        let block = CompactBlock::new(
            BlockId::new(BlockHeight::new(height), BlockHash::from_bytes([0x41; 32])),
            BlockHash::from_bytes([0x40; 32]),
            1_700_000_000 + height,
            vec![CompactTransaction {
                index: 0,
                transaction_id: TransactionId::from_bytes([0x51; 32]),
                data: tx_scan,
            }],
            metadata,
        )?;
        assert!(matches!(
            encode_default_shielded_payload(&block),
            Err(SettledSegmentsError::InvalidFormat(_))
        ));
        let (payload, presence) = encode_default_shielded_payload_with_options(&block, true)?;
        assert_eq!(presence, PoolPresenceMask::EMPTY);
        assert_ne!(payload.len(), 0);
    }
    Ok(())
}

#[test]
fn manifest_writer_rejects_serialized_manifest_exceeding_byte_limit() -> TestResult {
    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: false,
        raw_bodies: false,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    let entry = push_synthetic_range(&mut sealer, 1..=4, false)?.ok_or("expected entry")?;
    let manifest = CanonicalSegmentsManifest::from_entries(Network::ZcashRegtest, vec![entry])?;

    write_segments_manifest_atomic(dir.path(), &manifest)?;
    let manifest_path = dir.path().join(SEGMENTS_MANIFEST_FILE_NAME);
    let exact_len = usize::try_from(fs::metadata(&manifest_path)?.len())?;
    let root_dir = VerifiedDir::open_existing(dir.path(), &[])?;

    assert!(matches!(
        write_segments_manifest_atomic_in_dir_with_limit(&root_dir, &manifest, exact_len - 1),
        Err(SettledSegmentsError::InvalidFormat(_))
    ));
    assert_eq!(read_segments_manifest(dir.path())?, manifest);

    write_segments_manifest_atomic_in_dir_with_limit(&root_dir, &manifest, exact_len)?;
    assert_eq!(read_segments_manifest(dir.path())?, manifest);
    Ok(())
}

#[cfg(unix)]
#[test]
fn snapshot_manifest_publication_uses_pinned_target_dir_across_ancestor_swap() -> TestResult {
    use std::os::unix::fs::symlink;

    let root = TempDir::new()?;
    let source = root.path().join("source");
    let real_parent = root.path().join("real-parent");
    let moved_parent = root.path().join("moved-parent");
    let evil_parent = root.path().join("evil-parent");
    let target_snap = real_parent.join("snap");
    let evil_snap = evil_parent.join("snap");
    fs::create_dir_all(&source)?;
    fs::create_dir_all(&target_snap)?;
    fs::create_dir_all(&evil_snap)?;
    let evil_manifest = evil_snap.join(SEGMENTS_MANIFEST_FILE_NAME);
    fs::write(&evil_manifest, b"sentinel")?;

    let modules = SettledSegmentModules {
        supplement: false,
        raw_bodies: false,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4);
    let mut sealer = SettledSegmentSealer::new(&source, config, None)?;
    let entry = push_synthetic_range(&mut sealer, 1..=4, false)?.ok_or("expected entry")?;

    let mut swapped = false;
    let manifest = snapshot_pinned_segments_with_linker(
        &source,
        &target_snap,
        std::slice::from_ref(&entry),
        &[],
        |src, dst| {
            fs::hard_link(src, dst)?;
            if !swapped {
                swapped = true;
                fs::rename(&real_parent, &moved_parent)?;
                symlink(&evil_parent, &real_parent)?;
            }
            Ok(())
        },
    )?;

    assert_eq!(fs::read(&evil_manifest)?, b"sentinel");
    assert_eq!(
        read_segments_manifest(&moved_parent.join("snap"))?,
        manifest
    );
    Ok(())
}

#[test]
fn snapshot_rejects_raw_slice_table_tamper_with_unchanged_block_bytes() -> TestResult {
    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let (entry, orig_raw_id) = seal_test_stride_with_raw(dir.path(), 1..=4, 4, modules)?;
    let orig_raw_id = orig_raw_id.ok_or("missing raw identity")?;
    let raw_path = segment_file_path(
        dir.path(),
        SettledSegmentKind::RawBlock,
        orig_raw_id.start_height,
        orig_raw_id.end_block.height,
    )?;

    let span = RawBlockSegmentIdentity::span(
        orig_raw_id.network,
        orig_raw_id.codec,
        orig_raw_id.start_height,
        orig_raw_id.end_block,
    );
    let tampered_path = dir.path().join("tampered.zsblkb01");
    let mut writer = SettledRawBlockSegmentWriter::create(
        &tampered_path,
        NamedTempFile::new_in(dir.path())?,
        span,
    )?;
    for height in 1..=4_u32 {
        let block = build_block_input(height, true);
        let raw_block = block.raw_block.ok_or("missing raw block")?;
        let mut slices: Vec<RawBlockTransactionSlice> = raw_block
            .tx_slices
            .iter()
            .map(|slice| RawBlockTransactionSlice::new(slice.offset, slice.len))
            .collect();
        if height == 2 {
            slices[0].len -= 1;
        }
        writer.push(
            BlockId::new(
                BlockHeight::new(height),
                block.canonical_facts.block_header.block_hash,
            ),
            block.canonical_facts.block_header.parent_hash,
            &raw_block.raw_block_bytes,
            &slices,
        )?;
    }
    let tampered_raw_id = writer.finish()?;
    fs::rename(&tampered_path, &raw_path)?;
    let reader = SettledRawBlockSegmentReader::open(
        &raw_path,
        &tampered_raw_id,
        SettledRawBlockSegmentOpenOptions::default(),
    )?;
    assert_eq!(
        reader.uncompressed_digest_at(BlockHeight::new(2))?,
        build_block_input(2, true)
            .canonical_facts
            .serialized_bytes_digest
    );

    assert!(matches!(
        verify_pinned_segments(dir.path(), &[entry], &[orig_raw_id], false),
        Err(SettledSegmentsError::RawBlock(_))
    ));
    Ok(())
}

#[test]
fn sealer_rejects_oversized_single_block_spool_before_rollover_seal() -> TestResult {
    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let b1 = build_block_input(1, true);
    let rec1 = LiveTailBlockRecord::from_compact_block(
        &b1.compact_block,
        true,
        Some(b1.canonical_facts.clone()),
    )?;
    let encoded_b1 = rec1.encode_v1()?;
    let encoded_b1_raw = b1
        .raw_block
        .as_ref()
        .ok_or("missing raw block")?
        .encode_v1()?;
    let b1_spool_bytes = u64::try_from(16 + encoded_b1.len() + encoded_b1_raw.len())?;
    let max_spool_bytes = b1_spool_bytes * 3;
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(2)
            .with_max_spool_bytes(max_spool_bytes);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    assert_eq!(sealer.push_block(b1)?.entries, Vec::new());
    assert_eq!(sealer.pending_len(), 1);

    let mut oversized_b2 = build_block_input(2, true);
    let raw2 = oversized_b2
        .raw_block
        .as_ref()
        .ok_or("expected full raw block")?;
    let padding_len = usize::try_from(max_spool_bytes)? + 512;
    let mut padded_bytes = raw2.raw_block_bytes.clone();
    padded_bytes.extend(vec![0xab; padding_len]);
    let raw2_slices: Vec<_> = raw2
        .tx_slices
        .iter()
        .copied()
        .map(LiveTailRawTxSlice::as_raw_slice)
        .collect();
    oversized_b2.raw_block = Some(LiveTailRawBlock::from_bytes_and_slices(
        padded_bytes.clone(),
        &raw2_slices,
    )?);
    oversized_b2.canonical_facts.serialized_bytes_digest =
        SerializedBytesDigest::from_serialized_bytes(&padded_bytes);
    assert!(matches!(
        sealer.push_block(oversized_b2),
        Err(SettledSegmentsError::InvalidFormat(_))
    ));
    assert_eq!(sealer.pending_len(), 1);
    assert!(sealer.prior_checkpoint().is_none());
    assert!(!sealer.is_poisoned());
    assert_eq!(
        fs::read_dir(segment_dir_path(dir.path(), SettledSegmentKind::Shielded))?.count(),
        0
    );

    let batch = sealer.push_block(build_block_input(2, true))?;
    assert_eq!(batch.entries.len(), 1);
    assert_eq!(batch.entries[0].start_height.value(), 1);
    assert_eq!(batch.entries[0].end_block.height.value(), 2);
    assert_eq!(sealer.pending_len(), 0);
    assert!(!sealer.is_poisoned());
    verify_pinned_segments(dir.path(), &batch.entries, &batch.raw_block_entries, false)?;
    Ok(())
}

#[test]
fn sealer_poisons_handle_when_append_fails_after_rollover_seal() -> TestResult {
    let dir = TempDir::new()?;
    let b1 = build_block_fixture(1);
    let rec1 = LiveTailBlockRecord::from_compact_block(&b1.compact_block, false, None)?;
    let shielded_frame_len = u64::try_from(5 + rec1.shielded_payload.len())?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: false,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4)
            .with_max_shielded_segment_bytes(
                u64::try_from(
                    SHIELDED_HEADER_LEN + SHIELDED_TRAILER_LEN + SHIELDED_ROW_INDEX_ENTRY_LEN,
                )? + shielded_frame_len
                    + 8,
            );
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    assert_eq!(
        sealer.push_block(build_block_input(1, false))?.entries,
        Vec::new()
    );
    assert_eq!(sealer.pending_len(), 1);

    assert!(matches!(
        sealer.push_block_with_injected_append_failure(build_block_input(2, false)),
        Err(SettledSegmentsError::Io(_))
    ));
    assert_eq!(
        fs::read_dir(segment_dir_path(dir.path(), SettledSegmentKind::Shielded))?.count(),
        1
    );
    assert_eq!(
        fs::read_dir(segment_staging_dir_path(dir.path()))?.count(),
        0
    );
    assert!(sealer.prior_checkpoint().is_some());
    assert_eq!(sealer.pending_len(), 0);
    assert!(sealer.is_poisoned());

    assert!(matches!(
        sealer.push_block(build_block_input(2, false)),
        Err(SettledSegmentsError::ChainLinkage(_))
    ));
    assert!(matches!(
        sealer.push_block(build_block_input(3, false)),
        Err(SettledSegmentsError::ChainLinkage(_))
    ));

    let mut recovered = SettledSegmentSealer::new(dir.path(), config, None)?;
    let mut recovered_entries = Vec::new();
    for height in 1..=4_u32 {
        recovered_entries.extend(
            recovered
                .push_block(build_block_input(height, false))?
                .entries,
        );
    }
    assert_eq!(recovered.pending_len(), 0);
    assert_eq!(recovered_entries[0].start_height.value(), 1);
    assert_eq!(recovered_entries[0].end_block.height.value(), 1);
    assert_eq!(recovered_entries[1].start_height.value(), 2);
    assert_eq!(
        recovered_entries
            .last()
            .ok_or("expected recovered entry")?
            .end_block
            .height
            .value(),
        4
    );
    super::layout::validate_contiguous_index_entries(&recovered_entries)?;
    verify_pinned_segments(dir.path(), &recovered_entries, &[], false)?;
    Ok(())
}

#[test]
fn sealer_rejects_when_cumulative_spool_exceeds_budget() -> TestResult {
    let dir = TempDir::new()?;
    let b1 = build_block_fixture(1);
    let mut rec1 =
        LiveTailBlockRecord::from_compact_block(&b1.compact_block, true, Some(b1.canonical_facts))?;
    rec1.canonical_facts = None;
    let single_frame_bytes = u64::try_from(16 + rec1.encode_v1()?.len())?;
    let max_spool_bytes = single_frame_bytes + single_frame_bytes / 2;

    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4)
            .with_max_spool_bytes(max_spool_bytes);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;

    assert_eq!(
        sealer.push_block(build_block_input(1, true))?.entries,
        Vec::new()
    );
    assert_eq!(sealer.pending_len(), 1);

    // Spool budget overflow is a hard error and never alters split boundaries.
    assert!(matches!(
        sealer.push_block(build_block_input(2, true)),
        Err(SettledSegmentsError::InvalidFormat(_))
    ));
    assert_eq!(sealer.pending_len(), 1);
    assert!(!sealer.is_poisoned());
    Ok(())
}

#[test]
fn live_tail_predicted_encoded_len_matches_actual_with_and_without_transparent_inputs() -> TestResult
{
    let fixture_with_inputs = build_block_fixture(1);
    let mut parts_with_inputs = fixture_with_inputs.compact_block.into_parts();
    parts_with_inputs.transactions.truncate(1);
    let compact_with_inputs = CompactBlock::new(
        parts_with_inputs.block_id,
        parts_with_inputs.previous_block_hash,
        parts_with_inputs.time,
        parts_with_inputs.transactions,
        parts_with_inputs.chain_metadata,
    )?;
    let mut facts_with_inputs = fixture_with_inputs.canonical_facts;
    facts_with_inputs.transactions.truncate(1);
    let record_with_inputs = LiveTailBlockRecord::from_compact_block(
        &compact_with_inputs,
        true,
        Some(facts_with_inputs),
    )?;
    let meta_with_inputs = record_with_inputs
        .supplement
        .as_ref()
        .and_then(|sup| sup.canonical_metadata.as_ref())
        .ok_or("missing canonical_metadata for the transaction with inputs")?;
    assert!(
        meta_with_inputs.transactions[0]
            .public_facts
            .counts
            .has_transparent_input()
    );
    assert_eq!(
        record_with_inputs.predict_encoded_v1_len()?,
        record_with_inputs.encode_v1()?.len()
    );

    let fixture_without_inputs = build_block_fixture(1);
    let mut parts_without_inputs = fixture_without_inputs.compact_block.into_parts();
    let mut tx_without_inputs = parts_without_inputs
        .transactions
        .pop()
        .ok_or("missing second tx in fixture")?;
    tx_without_inputs.index = 0;
    let compact_without_inputs = CompactBlock::new(
        parts_without_inputs.block_id,
        parts_without_inputs.previous_block_hash,
        parts_without_inputs.time,
        vec![tx_without_inputs],
        parts_without_inputs.chain_metadata,
    )?;
    let mut facts_without_inputs = fixture_without_inputs.canonical_facts;
    let kept_tx_facts = facts_without_inputs
        .transactions
        .pop()
        .ok_or("missing second tx fact in fixture")?;
    facts_without_inputs.transactions = vec![kept_tx_facts];
    let record_without_inputs = LiveTailBlockRecord::from_compact_block(
        &compact_without_inputs,
        true,
        Some(facts_without_inputs),
    )?;
    let meta_without_inputs = record_without_inputs
        .supplement
        .as_ref()
        .and_then(|sup| sup.canonical_metadata.as_ref())
        .ok_or("missing canonical_metadata for the transaction without inputs")?;
    assert!(
        !meta_without_inputs.transactions[0]
            .public_facts
            .counts
            .has_transparent_input()
    );
    assert_eq!(
        record_without_inputs.predict_encoded_v1_len()?,
        record_without_inputs.encode_v1()?.len()
    );
    Ok(())
}

#[test]
fn live_tail_raw_block_split_codec_round_trip_and_unknown_flag_rejection() -> TestResult {
    assert_eq!(LIVE_TAIL_RAW_BLOCK_VERSION, 1);
    let fixture = build_block_fixture(19);
    let encoded_raw = fixture.raw_block.encode_v1()?;
    let decoded_raw = LiveTailRawBlock::decode_v1(&encoded_raw)?;
    assert_eq!(decoded_raw, fixture.raw_block);
    assert_eq!(
        decoded_raw.read_verified_raw_transaction(0)?,
        fixture.tx0_raw
    );
    assert_eq!(
        decoded_raw.serialized_bytes_digest(),
        fixture.canonical_facts.serialized_bytes_digest
    );

    assert_live_tail_raw_rejections(&encoded_raw);

    let record = LiveTailBlockRecord::from_compact_block(
        &fixture.compact_block,
        true,
        Some(fixture.canonical_facts),
    )?;
    let mut unknown_flagged = record.encode_v1()?;
    unknown_flagged[10] |= 0x10;
    recompute_live_tail_trailer(&mut unknown_flagged);
    assert!(matches!(
        LiveTailBlockRecord::decode_v1(&unknown_flagged),
        Err(SettledSegmentsError::InvalidFormat(_))
    ));
    Ok(())
}

fn assert_live_tail_raw_rejections(encoded_raw: &[u8]) {
    for cut in [0, 8, 32, encoded_raw.len() - 1] {
        assert!(LiveTailRawBlock::decode_v1(&encoded_raw[..cut]).is_err());
    }

    let mut trailing = encoded_raw.to_vec();
    trailing.push(0xaa);
    assert!(LiveTailRawBlock::decode_v1(&trailing).is_err());

    let mut tampered = encoded_raw.to_vec();
    tampered[20] ^= 0x01;
    assert!(LiveTailRawBlock::decode_v1(&tampered).is_err());

    let mut bad_ver = encoded_raw.to_vec();
    bad_ver[8..10].copy_from_slice(&2_u16.to_be_bytes());
    recompute_live_tail_trailer(&mut bad_ver);
    assert!(LiveTailRawBlock::decode_v1(&bad_ver).is_err());

    let mut bad_flags = encoded_raw.to_vec();
    bad_flags[10] = 0x01;
    recompute_live_tail_trailer(&mut bad_flags);
    assert!(LiveTailRawBlock::decode_v1(&bad_flags).is_err());

    let mut bad_reserved = encoded_raw.to_vec();
    bad_reserved[11] = 0x01;
    recompute_live_tail_trailer(&mut bad_reserved);
    assert!(LiveTailRawBlock::decode_v1(&bad_reserved).is_err());
}

fn build_padded_block_input(
    height: u32,
    extra_script_bytes: usize,
) -> Result<SettledSegmentBlockInput, Box<dyn std::error::Error>> {
    let mut input = build_block_input(height, true);
    let mut pattern = Vec::with_capacity(extra_script_bytes);
    for idx in 0..extra_script_bytes {
        pattern.push(u8::try_from(
            (idx.wrapping_mul(31).wrapping_add(height as usize)) & 0xff,
        )?);
    }
    let tx_facts = &mut input.canonical_facts.transactions[0];
    if let Some(zinder_core::TransparentLock::Script { script_pub_key, .. }) = tx_facts
        .transparent_outputs
        .first_mut()
        .map(|first_out| &mut first_out.lock)
    {
        *script_pub_key = pattern.clone();
    }
    let parts = input.compact_block.into_parts();
    let mut txs = parts.transactions;
    if let Some(first_out) = txs[0].data.transparent_outputs.first_mut() {
        first_out.script_pub_key = pattern;
    }
    input.compact_block = CompactBlock::new(
        parts.block_id,
        parts.previous_block_hash,
        parts.time,
        txs,
        parts.chain_metadata,
    )?;
    Ok(input)
}

#[test]
fn sealer_enforces_128_mib_default_cap_and_presplits_all_three_segment_types() -> TestResult {
    assert_eq!(DEFAULT_MAX_SETTLED_SEGMENT_BYTES, 128 * 1024 * 1024);
    assert_eq!(
        zinder_segments::HARD_MAX_SETTLED_SEGMENT_BYTES,
        256 * 1024 * 1024
    );
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let defaults =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules);
    assert_eq!(
        defaults.max_shielded_segment_bytes,
        DEFAULT_MAX_SETTLED_SEGMENT_BYTES
    );
    assert_eq!(
        defaults.max_supplement_segment_bytes,
        DEFAULT_MAX_SETTLED_SEGMENT_BYTES
    );
    assert_eq!(
        defaults.max_raw_segment_bytes,
        DEFAULT_MAX_SETTLED_SEGMENT_BYTES
    );

    assert_shielded_file_cap_presplit(modules)?;
    assert_supplement_file_cap_presplit(modules)?;
    assert_raw_file_cap_presplit(modules)?;
    Ok(())
}

fn assert_shielded_file_cap_presplit(modules: SettledSegmentModules) -> TestResult {
    let dir = TempDir::new()?;
    let sample = encode_default_shielded_payload(&build_block_input(1, true).compact_block)?;
    let frame_len = u64::try_from(SHIELDED_FRAME_PREFIX_LEN + sample.0.len())?;
    let cap = u64::try_from(
        SHIELDED_HEADER_LEN + SHIELDED_TRAILER_LEN + 2 * SHIELDED_ROW_INDEX_ENTRY_LEN,
    )? + frame_len * 2
        + 8;
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4)
            .with_max_shielded_segment_bytes(cap);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    let mut entries = Vec::new();
    let mut raw_entries = Vec::new();
    for height in 1..=4_u32 {
        let batch = sealer.push_block(build_block_input(height, true))?;
        entries.extend(batch.entries);
        raw_entries.extend(batch.raw_block_entries);
    }
    assert_eq!(entries.len(), 2);
    for entry in &entries {
        let paths = SettledSegmentFilePaths::for_entry(dir.path(), entry)?;
        assert!(fs::metadata(&paths.shielded)?.len() <= cap);
    }
    verify_pinned_segments(dir.path(), &entries, &raw_entries, false)?;
    Ok(())
}

fn assert_supplement_file_cap_presplit(modules: SettledSegmentModules) -> TestResult {
    let dir = TempDir::new()?;
    let sup_cap = u64::try_from(
        SUPPLEMENT_HEADER_LEN
            + SUPPLEMENT_TRAILER_LEN
            + SUPPLEMENT_CHUNK_INDEX_ENTRY_LEN
            + 64
            + SUPPLEMENT_ROW_INDEX_ENTRY_LEN
            + 4_400,
    )?;
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4)
            .with_max_supplement_segment_bytes(sup_cap);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    let mut entries = Vec::new();
    let mut raw_entries = Vec::new();
    for height in 1..=4_u32 {
        let batch = sealer.push_block(build_padded_block_input(height, 2_400)?)?;
        entries.extend(batch.entries);
        raw_entries.extend(batch.raw_block_entries);
    }
    assert_eq!(entries.len(), 4);
    assert_eq!(sealer.pending_len(), 0);
    for entry in &entries {
        let sup_path = SettledSegmentFilePaths::for_entry(dir.path(), entry)?
            .supplement
            .ok_or("missing supplement path")?;
        assert!(fs::metadata(&sup_path)?.len() <= sup_cap);
    }
    verify_pinned_segments(dir.path(), &entries, &raw_entries, false)?;

    // Single block exceeding supplement cap fails before rollover without poisoning.
    assert_eq!(
        sealer
            .push_block(build_padded_block_input(5, 2_400)?)?
            .entries,
        Vec::new()
    );
    assert!(matches!(
        sealer.push_block(build_padded_block_input(6, 4_096)?),
        Err(SettledSegmentsError::InvalidFormat(_))
    ));
    assert!(!sealer.is_poisoned());
    assert_eq!(sealer.pending_len(), 1);
    Ok(())
}

fn assert_raw_file_cap_presplit(modules: SettledSegmentModules) -> TestResult {
    let dir = TempDir::new()?;
    let sample_raw = build_block_input(1, true)
        .raw_block
        .ok_or("missing raw")?
        .raw_block_bytes
        .len();
    let per_block_frame = u64::try_from(RAW_FRAME_PREFIX_LEN + sample_raw)?;
    let cap = u64::try_from(
        RAW_HEADER_LEN + RAW_TRAILER_LEN + 2 * RAW_ROW_INDEX_ENTRY_LEN + 4 * RAW_TX_SLICE_ENTRY_LEN,
    )? + per_block_frame * 2
        + 8;
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(4)
            .with_raw_block_codec(RawBlockCodec::None)
            .with_max_raw_segment_bytes(cap);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    let mut entries = Vec::new();
    let mut raw_entries = Vec::new();
    for height in 1..=4_u32 {
        let batch = sealer.push_block(build_block_input(height, true))?;
        entries.extend(batch.entries);
        raw_entries.extend(batch.raw_block_entries);
    }
    assert_eq!(entries.len(), 1);
    assert_eq!(raw_entries.len(), 2);
    for raw in &raw_entries {
        let raw_path = segment_file_path(
            dir.path(),
            SettledSegmentKind::RawBlock,
            raw.start_height,
            raw.end_block.height,
        )?;
        assert!(fs::metadata(&raw_path)?.len() <= cap);
    }
    verify_pinned_segments(dir.path(), &entries, &raw_entries, false)?;
    Ok(())
}

const PAGE_RELEASE_BLOCKS: u32 = 512;

/// Seals one segment with every module and uncompressed 16-block supplement chunks.
fn seal_page_release_segment(
    root: &Path,
) -> Result<(SettledSegmentIndexEntry, RawBlockSegmentIdentity), Box<dyn std::error::Error>> {
    let config = SettledSegmentSealerConfig::new(
        Network::ZcashRegtest,
        TEST_SCHEMA_VERSION,
        SettledSegmentModules {
            supplement: true,
            raw_bodies: true,
        },
    )
    .with_segment_blocks(PAGE_RELEASE_BLOCKS)
    .with_supplement_options(SettledSupplementSegmentWriteOptions {
        codec: crate::settled_supplement_segment::SupplementCompressionCodec::None,
        chunk_blocks: 16,
    })
    .with_raw_block_codec(RawBlockCodec::None);
    let mut sealer = SettledSegmentSealer::new(root, config, None)?;
    let mut tail_entry = None;
    let mut tail_raw = None;
    for height in 1..=PAGE_RELEASE_BLOCKS {
        let batch = sealer.push_block(build_block_input(height, true))?;
        if let Some(entry) = batch.entries.into_iter().last() {
            tail_entry = Some(entry);
        }
        if let Some(raw) = batch.raw_block_entries.into_iter().last() {
            tail_raw = Some(raw);
        }
    }
    Ok((
        tail_entry.ok_or("expected sealed stride")?,
        tail_raw.ok_or("expected sealed raw stride")?,
    ))
}

fn released_pages(capture: &zinder_testkit::LogCapture) -> bool {
    capture.any(|event| event.field("event") == Some("settled_scan_discard_pages"))
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "test inspects or mutates raw RocksDB state outside the bounded production open path"
)]
fn constrained_readers_keep_the_pages_of_served_reads() -> TestResult {
    use super::store_access::{
        SegmentReplayReaders, SegmentStoreContext, read_raw_blocks_in_range_split,
        reconstruct_segment_compact_range,
    };

    let dir = TempDir::new()?;
    let (entry, raw_entry) = seal_page_release_segment(dir.path())?;
    let entries = std::slice::from_ref(&entry);
    let raw_entries = std::slice::from_ref(&raw_entry);
    let range = BlockHeightRange::inclusive(entry.start_height, entry.end_block.height);
    let expected: Vec<_> = (1..=PAGE_RELEASE_BLOCKS)
        .map(|height| build_block_input(height, false).compact_block)
        .collect();
    let db = rust_rocksdb::DB::open_default(dir.path().join("empty.rocksdb"))?;
    let stored =
        super::super::CanonicalStoredSet::new(crate::RawBlobRetention::All, BlockHeight::new(0));
    for budget in [NonZeroU64::new(1), None] {
        let served = SettledSegmentReaderCache::with_corpus_budget(
            dir.path(),
            entries,
            raw_entries,
            budget,
        )?;
        let readers = served.get_or_open(&entry)?;
        let supplement = readers.supplement.ok_or("missing cached supplement")?;
        let replay_readers = SegmentReplayReaders {
            shielded: readers.shielded,
            supplement: Some(Arc::clone(&supplement)),
        };
        let ctx = SegmentStoreContext {
            db: &db,
            segment_cache: Some(&served),
            sealed_segments: Some(entries),
            sealed_raw_block_segments: Some(raw_entries),
            snapshot: None,
        };
        let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
        for _ in 0..2 {
            assert_eq!(
                reconstruct_segment_compact_range(&replay_readers, range)?,
                expected
            );
            assert_eq!(
                supplement.read_range(range.start, range.end)?.len(),
                expected.len()
            );
            let raw = read_raw_blocks_in_range_split(ctx, stored, range)?;
            assert!(raw.iter().all(Option::is_some));
        }
        assert!(!released_pages(&capture), "served reads released pages");
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn constrained_readers_release_the_pages_of_canonical_replay() -> TestResult {
    use std::os::unix::fs::MetadataExt as _;

    let dir = TempDir::new()?;
    let (entry, raw_entry) = seal_page_release_segment(dir.path())?;
    let entries = std::slice::from_ref(&entry);
    let raw_entries = std::slice::from_ref(&raw_entry);
    let supplement_path = SettledSegmentFilePaths::for_entry(dir.path(), &entry)?.supplement;
    let supplement_inode = fs::metadata(supplement_path.ok_or("missing supplement path")?)?
        .ino()
        .to_string();
    let headers: Vec<_> = (1..=PAGE_RELEASE_BLOCKS)
        .map(|height| build_block_fixture(height).canonical_facts.block_header)
        .collect();
    for budget in [NonZeroU64::new(1), None] {
        // A new reader starts with an empty decompressed-chunk cache, so replay reads the file.
        let replay = SettledSegmentReaderCache::with_corpus_budget(
            dir.path(),
            entries,
            raw_entries,
            budget,
        )?;
        let supplement = replay
            .get_or_open_supplement(&entry)?
            .ok_or("missing replay supplement")?;
        let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
        assert_eq!(
            supplement.read_range_for_headers(&headers)?.len(),
            headers.len()
        );
        assert_eq!(
            capture.any(|event| {
                event.field("event") == Some("settled_scan_discard_pages")
                    && event.field("inode") == Some(supplement_inode.as_str())
            }),
            budget.is_some()
        );
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn seal_uncompressed_portable_stride(
    root: &Path,
    blocks: u32,
) -> Result<(SettledSegmentIndexEntry, RawBlockSegmentIdentity), Box<dyn std::error::Error>> {
    let config = SettledSegmentSealerConfig::new(
        Network::ZcashRegtest,
        TEST_SCHEMA_VERSION,
        SettledSegmentModules {
            supplement: true,
            raw_bodies: true,
        },
    )
    .with_segment_blocks(blocks)
    .with_supplement_options(SettledSupplementSegmentWriteOptions {
        codec: crate::settled_supplement_segment::SupplementCompressionCodec::None,
        ..SettledSupplementSegmentWriteOptions::default()
    })
    .with_raw_block_codec(RawBlockCodec::None);
    let mut sealer = SettledSegmentSealer::new(root, config, None)?;
    let mut tail_entry = None;
    let mut tail_raw = None;
    for height in 1..=blocks {
        let batch = sealer.push_block(build_block_input(height, true))?;
        if let Some(entry) = batch.entries.into_iter().last() {
            tail_entry = Some(entry);
        }
        if let Some(raw) = batch.raw_block_entries.into_iter().last() {
            tail_raw = Some(raw);
        }
    }
    Ok((
        tail_entry.ok_or("expected sealed stride")?,
        tail_raw.ok_or("expected sealed raw stride")?,
    ))
}

#[cfg(target_os = "linux")]
#[test]
fn portable_cold_admission_discards_verified_payload_but_keeps_indexes_when_constrained()
-> TestResult {
    const BLOCKS: u32 = 2_048;
    let dir = TempDir::new()?;
    let (entry, raw_entry) = seal_uncompressed_portable_stride(dir.path(), BLOCKS)?;
    let paths = SettledSegmentFilePaths::for_entry(dir.path(), &entry)?;
    let raw_path = segment_file_path(
        dir.path(),
        SettledSegmentKind::RawBlock,
        raw_entry.start_height,
        raw_entry.end_block.height,
    )?;
    let files = [
        (paths.shielded.as_path(), SHIELDED_HEADER_LEN),
        (
            paths.supplement.as_deref().ok_or("missing supplement")?,
            SUPPLEMENT_HEADER_LEN,
        ),
        (raw_path.as_path(), RAW_HEADER_LEN),
    ];
    for (path, _) in files {
        strip_verity_by_replace(path, false)?;
    }

    let entries = std::slice::from_ref(&entry);
    let raw_entries = std::slice::from_ref(&raw_entry);
    for budget in [NonZeroU64::new(1), None] {
        let cache = SettledSegmentReaderCache::with_corpus_budget(
            dir.path(),
            entries,
            raw_entries,
            budget,
        )?;
        let admission = zinder_testkit::LogCapture::install_for_target("zinder::store");
        super::snapshot::verify_pinned_segments_into_cache(entries, raw_entries, false, &cache)?;
        let readers = cache.get_or_open(&entry)?;
        let supplement = readers.supplement.ok_or("missing cached supplement")?;
        let raw = cache.get_or_open_raw_block(&raw_entry)?;
        assert!(!readers.shielded.kernel_verified());
        assert!(!supplement.kernel_verified());
        assert!(!raw.kernel_verified());
        let supplement_plan = supplement
            .index()
            .plan_block_range(entry.start_height, entry.end_block.height)?;
        let supplement_end = supplement_plan
            .chunks()
            .last()
            .and_then(|step| step.compressed_range().end())
            .ok_or("missing supplement payload end")?;
        let full_payload = zinder_testkit::LogCapture::install_for_target("zinder::store");
        readers.shielded.verify_full_payload()?;
        supplement.verify_full_payload()?;
        raw.verify_full_payload()?;
        for ((path, header), payload_end) in files.into_iter().zip([
            readers.shielded.index().index_offset(),
            supplement_end,
            raw.index().tx_table_offset(),
        ]) {
            for capture in [&admission, &full_payload] {
                assert_cold_discard_ranges(capture, path, header, payload_end, budget.is_some())?;
            }
        }
    }
    assert_corrupt_cold_payloads_are_rejected(dir.path(), entries, raw_entries, files)
}

#[cfg(target_os = "linux")]
fn assert_cold_discard_ranges(
    capture: &zinder_testkit::LogCapture,
    path: &Path,
    header: usize,
    payload_end: u64,
    constrained: bool,
) -> TestResult {
    use std::os::unix::fs::MetadataExt as _;

    let meta = fs::metadata(path)?;
    let inode = meta.ino().to_string();
    let page_size = u64::try_from(rustix::param::page_size())?;
    let mut advised_payload = false;
    let mut advised_index = false;
    for event in capture.events().iter().filter(|event| {
        event.field("event") == Some("settled_scan_discard_pages")
            && event.field("inode") == Some(inode.as_str())
    }) {
        let offset = event
            .field("offset")
            .ok_or("missing advice offset")?
            .parse::<u64>()?;
        let len = event
            .field("len")
            .ok_or("missing advice length")?
            .parse::<u64>()?;
        assert!(constrained, "unexpected advice for {}", path.display());
        assert_eq!((offset % page_size, len % page_size), (0, 0));
        assert!(offset >= u64::try_from(header)? && len > 0 && offset + len <= meta.len());
        advised_payload |= offset + page_size <= payload_end;
        advised_index |= offset + len >= payload_end.next_multiple_of(page_size) + page_size;
    }
    assert_eq!(
        (advised_payload, advised_index),
        (constrained, false),
        "{}",
        path.display()
    );
    Ok(())
}

#[cfg(target_os = "linux")]
fn assert_corrupt_cold_payloads_are_rejected(
    root: &Path,
    entries: &[SettledSegmentIndexEntry],
    raw_entries: &[RawBlockSegmentIdentity],
    files: [(&Path, usize); 3],
) -> TestResult {
    for (path, header) in files {
        let mut bytes = fs::read(path)?;
        bytes[header + 8] ^= 0xff;
        fs::write(path, &bytes)?;
        let cache = SettledSegmentReaderCache::with_corpus_budget(
            root,
            entries,
            raw_entries,
            NonZeroU64::new(1),
        )?;
        let err =
            super::snapshot::verify_pinned_segments_into_cache(entries, raw_entries, false, &cache)
                .err()
                .ok_or("cold verification accepted a corrupt payload")?;
        assert!(
            matches!(
                err,
                SettledSegmentsError::Shielded(SettledShieldedSegmentError::PayloadIntegrity(_))
                    | SettledSegmentsError::Supplement(
                        crate::SettledSupplementSegmentError::PayloadIntegrity(_)
                    )
                    | SettledSegmentsError::RawBlock(
                        crate::SettledRawBlockSegmentError::PayloadIntegrity(_)
                    )
            ),
            "{}: {err}",
            path.display()
        );
        assert!(cache.is_empty());
        bytes[header + 8] ^= 0xff;
        fs::write(path, bytes)?;
    }
    Ok(())
}

fn seal_multi_test_strides(
    store_root: &Path,
    stride_count: u32,
    stride: u32,
    modules: SettledSegmentModules,
) -> Result<Vec<SettledSegmentIndexEntry>, SettledSegmentsError> {
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(stride);
    let mut sealer = SettledSegmentSealer::new(store_root, config, None)?;
    let mut entries = Vec::new();
    for height in 1..=(stride_count * stride) {
        entries.extend(
            sealer
                .push_block(build_block_input(height, modules.raw_bodies))?
                .entries,
        );
    }
    Ok(entries)
}

#[test]
fn settled_corpus_admission_reports_exact_bytes_and_warns_only_below_budget() -> TestResult {
    let dir = TempDir::new()?;
    let entries = seal_multi_test_strides(
        dir.path(),
        2,
        4,
        SettledSegmentModules {
            supplement: true,
            raw_bodies: true,
        },
    )?;
    let mut corpus_bytes = 0;
    for entry in &entries {
        let paths = SettledSegmentFilePaths::for_entry(dir.path(), entry)?;
        for path in [Some(paths.shielded), paths.supplement]
            .into_iter()
            .flatten()
        {
            corpus_bytes += fs::metadata(path)?.len();
        }
    }
    let orphan = SettledSegmentFilePaths::for_entry(dir.path(), &entries[0])?
        .shielded
        .with_file_name("unpublished-segment");
    fs::write(orphan, b"excluded from corpus")?;
    for (budget, exposed_budget, ratio, constrained) in [
        (NonZeroU64::new(1), "1".to_owned(), corpus_bytes, true),
        (
            NonZeroU64::new(corpus_bytes),
            corpus_bytes.to_string(),
            1,
            false,
        ),
        (None, "inf".to_owned(), 0, false),
    ] {
        let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let cache =
            SettledSegmentReaderCache::with_corpus_budget(dir.path(), &entries, &[], budget)?;
        cache.record_corpus_admission(crate::StoreRole::CanonicalSecondary);
        let corpus = corpus_bytes.to_string();
        assert_eq!(
            capture.any(|event| {
                event.level == tracing::Level::WARN
                    && event.field("event") == Some("settled_segment_corpus_exceeds_memory_budget")
                    && event.field("store_role") == Some("canonical_secondary")
                    && event.field("corpus_bytes") == Some(corpus.as_str())
                    && event.field("memory_budget_bytes") == Some("1")
            }),
            constrained
        );
        assert_eq!(capture.events().len(), usize::from(constrained));
        let metrics = recorder.handle().render();
        for (metric, sample) in [
            ("corpus_bytes", corpus),
            ("memory_budget_bytes", exposed_budget),
            ("corpus_to_budget_ratio", ratio.to_string()),
        ] {
            let expected = format!(
                "zinder_store_settled_segment_{metric}{{store_role=\"canonical_secondary\"}} {sample}"
            );
            assert!(
                metrics
                    .lines()
                    .any(|line| line.eq_ignore_ascii_case(&expected)),
                "missing {expected} in {metrics}"
            );
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
use crate::payload_page_probe;

const SCAN_STREAMS: usize = 4;
const SCAN_ROUNDS: usize = 3;
const SCAN_ROUND_TIMEOUT: Duration = Duration::from_secs(30);

struct ScanRound {
    elapsed: std::time::Duration,
    matches_baseline: bool,
    #[cfg(target_os = "linux")]
    discard_hints: Vec<std::ops::Range<usize>>,
}

type ScanRoundResult = Result<ScanRound, Box<dyn std::error::Error + Send + Sync>>;
type ScanWorkerResult = Result<Vec<ScanRound>, Box<dyn std::error::Error + Send + Sync>>;

#[test]
fn constrained_and_unbounded_readers_keep_concurrently_reread_ranges_resident() -> TestResult {
    let dir = TempDir::new()?;
    let entry = seal_dense_scan_segment(dir.path())?;
    let path = SettledSegmentFilePaths::for_entry(dir.path(), &entry)?.shielded;
    let meta = fs::metadata(&path)?;
    assert!(meta.len() > 4 * 1024 * 1024);
    let range = BlockHeightRange::inclusive(entry.start_height, entry.end_block.height);
    let entries = std::slice::from_ref(&entry);
    let baseline_reader =
        SettledSegmentReaderCache::with_corpus_budget(dir.path(), entries, &[], None)?
            .get_or_open_shielded(&entry)?;
    let baseline = Arc::new(baseline_reader.read_default_range(range, HeightOrder::Ascending)?);
    #[cfg(target_os = "linux")]
    let (probe, inode) = {
        use std::os::unix::fs::MetadataExt as _;

        let probe = payload_page_probe::PayloadPageProbe::open(
            &path,
            SHIELDED_HEADER_LEN,
            baseline_reader.index().index_offset(),
        )?;
        (probe, meta.ino().to_string())
    };

    for budget in [NonZeroU64::new(1024 * 1024), None] {
        #[cfg(target_os = "linux")]
        let calibration = {
            probe.evict()?;
            probe.sample()?
        };
        #[cfg(target_os = "linux")]
        let mut residency = Vec::with_capacity(SCAN_ROUNDS);

        let cache =
            SettledSegmentReaderCache::with_corpus_budget(dir.path(), entries, &[], budget)?;
        let scan_cache = Arc::clone(&cache);
        let entry = entry.clone();
        let baseline = Arc::clone(&baseline);
        #[cfg(target_os = "linux")]
        let inode = inode.clone();
        let streams = run_concurrent_scan_rounds(
            SCAN_ROUND_TIMEOUT,
            move || {
                #[cfg(target_os = "linux")]
                let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
                let start = Instant::now();
                let reader = scan_cache.get_or_open_shielded(&entry)?;
                let blocks = reader.read_default_range(range, HeightOrder::Ascending)?;
                Ok(ScanRound {
                    elapsed: start.elapsed(),
                    matches_baseline: blocks.len() == baseline.len()
                        && blocks
                            .iter()
                            .zip(baseline.iter())
                            .all(|(block, expected)| block.payload() == expected.payload()),
                    #[cfg(target_os = "linux")]
                    discard_hints: shielded_scan_hints(&capture, &inode)?,
                })
            },
            || {
                #[cfg(target_os = "linux")]
                residency.push(probe.sample());
            },
        )?;
        assert_eq!(cache.open_count(SettledSegmentKind::Shielded), 1);
        for (tid, rounds) in streams.iter().enumerate() {
            assert_eq!(rounds.len(), SCAN_ROUNDS, "stream {tid} did not finish");
            for (round, stats) in rounds.iter().enumerate() {
                assert!(
                    stats.matches_baseline,
                    "stream {tid} round {round} payloads differ"
                );
                assert!(
                    stats.elapsed < SCAN_ROUND_TIMEOUT,
                    "stream {tid} round {round} exceeded the progress budget: {:?}",
                    stats.elapsed
                );
            }
        }
        #[cfg(target_os = "linux")]
        assert_concurrent_scan_residency(calibration, &streams, residency, budget)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum ScanAbort {
    Worker(usize),
    Timeout(usize),
    Coordinator,
}

#[derive(Default)]
struct ScanRoundState {
    round: usize,
    finished: usize,
    aborted: Option<ScanAbort>,
}

#[derive(Default)]
struct ScanRendezvous {
    state: Mutex<ScanRoundState>,
    changed: Condvar,
}

impl ScanRendezvous {
    fn start_and_wait(&self, round: usize, timeout: Duration) -> Result<(), ScanAbort> {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock();
        state.round = round;
        state.finished = 0;
        self.changed.notify_all();
        loop {
            if let Some(reason) = state.aborted {
                return Err(reason);
            }
            if state.finished == SCAN_STREAMS {
                return Ok(());
            }
            if self.changed.wait_until(&mut state, deadline).timed_out()
                && state.finished < SCAN_STREAMS
                && state.aborted.is_none()
            {
                let reason = ScanAbort::Timeout(round);
                state.aborted = Some(reason);
                drop(state);
                self.changed.notify_all();
                return Err(reason);
            }
        }
    }

    fn wait_for_start(&self, round: usize) -> bool {
        let mut state = self.state.lock();
        while state.round < round && state.aborted.is_none() {
            self.changed.wait(&mut state);
        }
        state.aborted.is_none()
    }

    fn finish(&self) {
        self.state.lock().finished += 1;
        self.changed.notify_all();
    }
}

struct AbortOnDrop<'a> {
    rendezvous: &'a ScanRendezvous,
    reason: Option<ScanAbort>,
}

impl Drop for AbortOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(reason) = self.reason {
            self.rendezvous.state.lock().aborted.get_or_insert(reason);
            self.rendezvous.changed.notify_all();
        }
    }
}

fn run_concurrent_scan_rounds(
    round_timeout: Duration,
    scan: impl Fn() -> ScanRoundResult + Send + Sync + 'static,
    mut after_round: impl FnMut(),
) -> Result<Vec<Vec<ScanRound>>, Box<dyn std::error::Error>> {
    let rendezvous = Arc::new(ScanRendezvous::default());
    let scan = Arc::new(scan);
    let mut coordinator = AbortOnDrop {
        rendezvous: &rendezvous,
        reason: Some(ScanAbort::Coordinator),
    };
    let mut workers: Vec<_> = (0..SCAN_STREAMS)
        .map(|id| {
            let rendezvous = Arc::clone(&rendezvous);
            let scan = Arc::clone(&scan);
            thread::spawn(move || {
                let mut abort = AbortOnDrop {
                    rendezvous: &rendezvous,
                    reason: Some(ScanAbort::Worker(id)),
                };
                let mut rounds = Vec::with_capacity(SCAN_ROUNDS);
                for round in 1..=SCAN_ROUNDS {
                    if !rendezvous.wait_for_start(round) {
                        break;
                    }
                    rounds.push(scan()?);
                    rendezvous.finish();
                }
                abort.reason = None;
                Ok(rounds)
            })
        })
        .collect();

    for round in 1..=SCAN_ROUNDS {
        match rendezvous.start_and_wait(round, round_timeout) {
            Ok(()) => after_round(),
            Err(ScanAbort::Worker(id)) => {
                join_scan_worker(workers.swap_remove(id))?;
                return Err("scan worker exited before finishing its round".into());
            }
            // Dropping the join handles lets the coordinator return even if a
            // worker is still blocked in a synchronous read.
            Err(ScanAbort::Timeout(round)) => {
                return Err(format!("scan round {round} timed out after {round_timeout:?}").into());
            }
            Err(ScanAbort::Coordinator) => return Err("scan coordinator aborted".into()),
        }
    }
    coordinator.reason = None;
    workers.into_iter().map(join_scan_worker).collect()
}

fn join_scan_worker(
    worker: JoinHandle<ScanWorkerResult>,
) -> Result<Vec<ScanRound>, Box<dyn std::error::Error>> {
    worker
        .join()
        .map_err(|_| "scan worker panicked")?
        .map_err(|error| error as Box<dyn std::error::Error>)
}

#[test]
fn concurrent_scan_rounds_abort_cleanly_when_a_worker_panics() -> TestResult {
    use std::sync::atomic::{AtomicBool, Ordering};

    let first_scan = AtomicBool::new(true);
    let started = Instant::now();
    let outcome = run_concurrent_scan_rounds(
        SCAN_ROUND_TIMEOUT,
        move || {
            if first_scan.swap(false, Ordering::Relaxed) {
                std::panic::resume_unwind(Box::new("injected scan panic"));
            }
            Ok(ScanRound {
                elapsed: Duration::ZERO,
                matches_baseline: true,
                #[cfg(target_os = "linux")]
                discard_hints: Vec::new(),
            })
        },
        || {},
    );
    let error = outcome.err().ok_or("scan worker panic was lost")?;
    assert_eq!(error.to_string(), "scan worker panicked");
    assert!(started.elapsed() < Duration::from_secs(5));
    Ok(())
}

#[test]
fn concurrent_scan_rounds_report_timeout_while_workers_are_blocked() -> TestResult {
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Mutex::new(released);
    let started = Instant::now();
    let outcome = run_concurrent_scan_rounds(
        Duration::from_millis(100),
        move || {
            released.lock().recv_timeout(Duration::from_secs(3))?;
            Err("blocked scan unexpectedly released".into())
        },
        || {},
    );
    drop(release);
    let error = outcome.err().ok_or("blocked scan did not time out")?;
    assert_eq!(error.to_string(), "scan round 1 timed out after 100ms");
    assert!(started.elapsed() < Duration::from_secs(3));
    Ok(())
}

#[cfg(target_os = "linux")]
fn shielded_scan_hints(
    capture: &zinder_testkit::LogCapture,
    inode: &str,
) -> Result<Vec<std::ops::Range<usize>>, Box<dyn std::error::Error + Send + Sync>> {
    capture
        .events()
        .iter()
        .filter(|event| {
            event.field("event") == Some("settled_scan_discard_pages")
                && event.field("inode") == Some(inode)
        })
        .map(|event| {
            let offset = event
                .field("offset")
                .ok_or("missing discard offset")?
                .parse::<usize>()?;
            let len = event
                .field("len")
                .ok_or("missing discard length")?
                .parse::<usize>()?;
            Ok(offset..offset + len)
        })
        .collect()
}

#[cfg(target_os = "linux")]
fn assert_concurrent_scan_residency(
    calibration: Option<payload_page_probe::PageResidency>,
    streams: &[Vec<ScanRound>],
    residency: Vec<io::Result<Option<payload_page_probe::PageResidency>>>,
    budget: Option<NonZeroU64>,
) -> TestResult {
    let calibrated = calibration.is_some_and(payload_page_probe::PageResidency::confirms_eviction);
    for (round, sample) in residency.into_iter().enumerate() {
        let sample = sample?;
        let elapsed_us: Vec<_> = streams
            .iter()
            .map(|s| s[round].elapsed.as_micros())
            .collect();
        let hints: Vec<_> = streams
            .iter()
            .flat_map(|s| s[round].discard_hints.iter())
            .collect();
        #[allow(
            clippy::print_stderr,
            reason = "reports measured scan progress and page residency"
        )]
        {
            eprintln!(
                "settled_concurrent_scan budget={budget:?} round={round} calibration={calibration:?} calibrated={calibrated} residency={sample:?} elapsed_us={elapsed_us:?} discard_hints={}",
                hints.len()
            );
        }
        assert!(
            hints.is_empty(),
            "served reads under budget {budget:?} released {hints:?}"
        );
        if calibrated {
            let measured = sample.ok_or("residency probe stopped working after calibration")?;
            assert!(
                measured.mostly_resident(),
                "reread range under budget {budget:?} retained {measured:?}"
            );
        }
    }
    Ok(())
}

fn seal_dense_scan_segment(
    root: &Path,
) -> Result<SettledSegmentIndexEntry, Box<dyn std::error::Error>> {
    const BLOCKS: u32 = 256;
    let config = SettledSegmentSealerConfig::new(
        Network::ZcashRegtest,
        TEST_SCHEMA_VERSION,
        SettledSegmentModules {
            supplement: false,
            raw_bodies: false,
        },
    )
    .with_segment_blocks(BLOCKS);
    let mut sealer = SettledSegmentSealer::new(root, config, None)?;
    let mut entries = Vec::new();
    for height in 1..=BLOCKS {
        let mut block = build_block_input(height, false);
        let parts = block.compact_block.into_parts();
        let mut transactions = parts.transactions;
        let first_tx = &mut transactions[0].data;
        let action = first_tx.orchard_actions[0].clone();
        first_tx.orchard_actions.resize(128, action);
        block.canonical_facts.transactions[0]
            .public_facts
            .counts
            .orchard_action_count = 128;
        block.compact_block = CompactBlock::new(
            parts.block_id,
            parts.previous_block_hash,
            parts.time,
            transactions,
            parts.chain_metadata,
        )?;
        entries.extend(sealer.push_block(block)?.entries);
    }
    let [entry] = <[_; 1]>::try_from(entries).map_err(|_| "expected one dense scan segment")?;
    Ok(entry)
}

#[test]
fn reader_cache_opens_modules_lazily_and_never_touches_raw_or_supplement_on_shielded_reads()
-> TestResult {
    assert_eq!(DEFAULT_SETTLED_SEGMENT_READER_CACHE_CAPACITY, 1_024);
    let dir = TempDir::new()?;
    let modules_full = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules_full)
            .with_segment_blocks(4);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    let mut entries = Vec::new();
    let mut raw_entries = Vec::new();
    for height in 1..=8_u32 {
        let batch = sealer.push_block(build_block_input(height, true))?;
        entries.extend(batch.entries);
        raw_entries.extend(batch.raw_block_entries);
    }
    let entry_broken_aux = &entries[0];
    let entry_lazy = &entries[1];
    let raw_broken = &raw_entries[0];
    let raw_lazy = &raw_entries[1];

    let paths_broken = SettledSegmentFilePaths::for_entry(dir.path(), entry_broken_aux)?;
    replace_segment_file(
        paths_broken.supplement.as_ref().ok_or("missing sup")?,
        b"corrupted",
    )?;
    fs::remove_file(segment_file_path(
        dir.path(),
        SettledSegmentKind::RawBlock,
        raw_broken.start_height,
        raw_broken.end_block.height,
    )?)?;

    let cache = SettledSegmentReaderCache::with_default_capacity(dir.path(), false)?;
    assert_eq!(
        cache.capacity(),
        DEFAULT_SETTLED_SEGMENT_READER_CACHE_CAPACITY
    );

    let shielded = cache.get_or_open_shielded(entry_broken_aux)?;
    assert_eq!(shielded.identity(), entry_broken_aux.shielded_identity);
    assert!(cache.contains_module(entry_broken_aux.start_height, SettledSegmentKind::Shielded));
    assert!(!cache.contains_module(
        entry_broken_aux.start_height,
        SettledSegmentKind::Supplement
    ));
    assert!(!cache.contains_module(entry_broken_aux.start_height, SettledSegmentKind::RawBlock));
    assert_eq!(cache.open_count(SettledSegmentKind::Shielded), 1);
    assert_eq!(cache.open_count(SettledSegmentKind::Supplement), 0);
    assert_eq!(cache.open_count(SettledSegmentKind::RawBlock), 0);

    let _ = cache.get_or_open_shielded(entry_lazy)?;
    assert_eq!(cache.open_count(SettledSegmentKind::Shielded), 2);
    assert_eq!(cache.open_count(SettledSegmentKind::Supplement), 0);
    assert_eq!(cache.open_count(SettledSegmentKind::RawBlock), 0);

    assert!(cache.get_or_open_supplement(entry_lazy)?.is_some());
    assert_eq!(cache.open_count(SettledSegmentKind::Supplement), 1);
    assert_eq!(cache.open_count(SettledSegmentKind::RawBlock), 0);

    let _ = cache.get_or_open_raw_block(raw_lazy)?;
    assert_eq!(cache.open_count(SettledSegmentKind::RawBlock), 1);

    let min_dir = TempDir::new()?;
    let min_entry = seal_test_stride(
        min_dir.path(),
        1..=4,
        4,
        SettledSegmentModules {
            supplement: false,
            raw_bodies: false,
        },
        None,
    )?;
    let min_cache = SettledSegmentReaderCache::with_default_capacity(min_dir.path(), false)?;
    assert!(min_cache.get_or_open_supplement(&min_entry)?.is_none());
    assert_eq!(min_cache.open_count(SettledSegmentKind::Supplement), 0);
    assert_eq!(min_cache.open_count(SettledSegmentKind::RawBlock), 0);
    Ok(())
}

#[test]
fn reader_cache_deduplicates_concurrent_cold_misses_via_singleflight() -> TestResult {
    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let (entry, raw_entry) = seal_test_stride_with_raw(dir.path(), 1..=4, 4, modules)?;
    let raw_entry = raw_entry.ok_or("expected raw block identity")?;
    let cache = SettledSegmentReaderCache::with_default_capacity(dir.path(), false)?;
    cache.set_on_disk_open_hook(Some(Arc::new(|_| {
        std::thread::sleep(std::time::Duration::from_millis(25));
    })));

    assert_singleflight_module(16, || cache.get_or_open_shielded(&entry))?;
    assert_eq!(cache.open_count(SettledSegmentKind::Shielded), 1);

    let sup_first = assert_singleflight_module(16, || {
        cache
            .get_or_open_supplement(&entry)?
            .ok_or_else(|| SettledSegmentsError::InvalidFormat("expected supplement".to_owned()))
    })?;
    assert!(Arc::strong_count(&sup_first) >= 1);
    assert_eq!(cache.open_count(SettledSegmentKind::Supplement), 1);

    assert_singleflight_module(16, || cache.get_or_open_raw_block(&raw_entry))?;
    assert_eq!(cache.open_count(SettledSegmentKind::RawBlock), 1);

    let mut wrong_pin = entry.clone();
    wrong_pin.shielded_identity.sha256[0] ^= 0xff;
    assert!(matches!(
        cache.get_or_open_shielded(&wrong_pin),
        Err(SettledSegmentsError::ChainLinkage(_))
    ));

    assert_singleflight_error_recovery(&cache, dir.path(), &entry)?;
    Ok(())
}

/// A reader whose admission fails, because another identity took its slot
/// while it opened, records no open; the next successful open records one.
#[test]
fn a_reader_open_that_fails_admission_records_no_open() -> TestResult {
    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: false,
        raw_bodies: false,
    };
    let entry = seal_test_stride(dir.path(), 1..=4, 4, modules, None)?;
    let conflicting_reader = SettledSegmentReaderCache::with_default_capacity(dir.path(), false)?
        .get_or_open_shielded(&entry)?;
    let integrity = if conflicting_reader.kernel_verified() {
        "integrity=\"kernel\""
    } else {
        "integrity=\"portable\""
    };
    let mut conflicting = entry.clone();
    conflicting.shielded_identity.sha256[0] ^= 0xff;
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let rendered = recorder.handle();
    let opens = || {
        rendered
            .render()
            .lines()
            .find(|line| {
                line.starts_with("zinder_store_settled_segment_reader_open_duration_seconds_count{")
                    && line.contains("kind=\"shielded\"")
                    && line.contains(integrity)
            })
            .and_then(|line| line.rsplit_once(' '))
            .and_then(|(_, count)| count.parse::<u64>().ok())
    };
    metrics::with_local_recorder(&recorder, || -> TestResult {
        let cache = SettledSegmentReaderCache::with_default_capacity(dir.path(), false)?;
        let hook_cache = Arc::clone(&cache);
        cache.set_on_disk_open_hook(Some(Arc::new(move |_| {
            let _ = hook_cache.insert_verified_readers(
                &conflicting,
                Arc::clone(&conflicting_reader),
                None,
            );
        })));
        let refused = cache.get_or_open_shielded(&entry);
        cache.set_on_disk_open_hook(None);
        assert!(matches!(
            refused,
            Err(SettledSegmentsError::ChainLinkage(_))
        ));
        assert_eq!(opens(), Some(0), "a refused admission records no open");

        assert!(cache.evict(entry.start_height));
        cache.get_or_open_shielded(&entry)?;
        assert_eq!(opens(), Some(1));
        Ok(())
    })
}

fn assert_singleflight_module<T, F>(
    threads: usize,
    fetch: F,
) -> Result<Arc<T>, Box<dyn std::error::Error>>
where
    T: Send + Sync,
    F: Fn() -> Result<Arc<T>, SettledSegmentsError> + Sync,
{
    let barrier = std::sync::Barrier::new(threads);
    let handles: Vec<Arc<T>> = std::thread::scope(|scope| {
        let mut joined = Vec::with_capacity(threads);
        for _ in 0..threads {
            joined.push(scope.spawn(|| {
                barrier.wait();
                fetch()
            }));
        }
        let mut outputs = Vec::with_capacity(threads);
        for handle in joined {
            outputs.push(handle.join().map_err(|_| {
                SettledSegmentsError::InvalidFormat("thread panicked".to_owned())
            })??);
        }
        Ok::<_, SettledSegmentsError>(outputs)
    })?;
    let first = handles.first().ok_or("empty handle set")?.clone();
    for candidate in &handles[1..] {
        assert!(Arc::ptr_eq(&first, candidate));
    }
    Ok(first)
}

fn assert_singleflight_error_recovery(
    cache: &SettledSegmentReaderCache,
    store_root: &Path,
    entry: &SettledSegmentIndexEntry,
) -> TestResult {
    let paths = SettledSegmentFilePaths::for_entry(store_root, entry)?;
    let backup = fs::read(&paths.shielded)?;
    replace_segment_file(&paths.shielded, b"corrupt")?;
    assert!(cache.evict(entry.start_height));

    let barrier = std::sync::Barrier::new(8);
    let errors: Vec<SettledSegmentsError> = std::thread::scope(|scope| {
        let mut joined = Vec::with_capacity(8);
        for _ in 0..8 {
            joined.push(scope.spawn(|| {
                barrier.wait();
                cache.get_or_open_shielded(entry)
            }));
        }
        let mut collected = Vec::with_capacity(8);
        for handle in joined {
            let outcome = handle
                .join()
                .map_err(|_| SettledSegmentsError::InvalidFormat("thread panicked".to_owned()))?;
            assert!(outcome.is_err());
            if let Err(err) = outcome {
                collected.push(err);
            }
        }
        Ok::<_, SettledSegmentsError>(collected)
    })?;
    assert_eq!(errors.len(), 8);

    replace_segment_file(&paths.shielded, &backup)?;
    let recovered = cache.get_or_open_shielded(entry)?;
    assert_eq!(recovered.identity(), entry.shielded_identity);
    Ok(())
}

#[test]
fn verify_pinned_segments_verifies_multi_stride_in_parallel_and_reports_earliest_failure()
-> TestResult {
    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let entries = seal_multi_test_strides(dir.path(), 8, 2, modules)?;
    assert_eq!(entries.len(), 8);
    verify_pinned_segments(dir.path(), &entries, &[], false)?;

    // Truncate stride 5 (InvalidFormat) and flip trailer of stride 2 (Integrity).
    // Lowest index (stride 2) must win deterministically.
    let paths_5 = SettledSegmentFilePaths::for_entry(dir.path(), &entries[5])?;
    replace_segment_file(&paths_5.shielded, b"short")?;
    let paths_2 = SettledSegmentFilePaths::for_entry(dir.path(), &entries[2])?;
    strip_verity_by_replace(&paths_2.shielded, true)?;

    let err = verify_pinned_segments(dir.path(), &entries, &[], false)
        .err()
        .ok_or("expected verification failure")?;
    assert!(matches!(
        err,
        SettledSegmentsError::Shielded(SettledShieldedSegmentError::PayloadIntegrity(_))
    ));
    Ok(())
}

#[test]
fn manifest_uses_standardized_segments_manifest_json_filename() -> TestResult {
    assert_eq!(SEGMENTS_MANIFEST_FILE_NAME, "segments-manifest.json");
    let root = TempDir::new()?;
    let src_dir = root.path().join("src");
    let snap_dir = root.path().join("snap");
    fs::create_dir_all(&src_dir)?;
    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let entry = seal_test_stride(&src_dir, 1..=4, 4, modules, None)?;

    snapshot_pinned_segments(&src_dir, &snap_dir, std::slice::from_ref(&entry), &[])?;
    assert!(snap_dir.join("segments-manifest.json").exists());
    verify_pinned_manifest_and_segments(&snap_dir, false)?;
    Ok(())
}

#[test]
fn cleanup_unreferenced_segment_files_removes_orphans_and_keeps_admitted() -> TestResult {
    use super::sealer::cleanup_unreferenced_segment_files;

    let dir = TempDir::new()?;
    assert_eq!(cleanup_unreferenced_segment_files(dir.path(), &[], &[])?, 0);

    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(2);
    let mut sealer = SettledSegmentSealer::new(dir.path(), config, None)?;
    assert_eq!(
        sealer.push_block(build_block_input(1, true))?.entries,
        Vec::new()
    );
    let batch_1 = sealer.push_block(build_block_input(2, true))?;
    let [entry_1] = <[_; 1]>::try_from(batch_1.entries).map_err(|_| "expected entry 1")?;
    let [raw_1] =
        <[_; 1]>::try_from(batch_1.raw_block_entries).map_err(|_| "expected raw entry 1")?;
    assert_eq!(
        sealer.push_block(build_block_input(3, true))?.entries,
        Vec::new()
    );
    let batch_2 = sealer.push_block(build_block_input(4, true))?;
    let [_entry_2] = <[_; 1]>::try_from(batch_2.entries).map_err(|_| "expected entry 2")?;

    for kind in [
        SettledSegmentKind::Shielded,
        SettledSegmentKind::Supplement,
        SettledSegmentKind::RawBlock,
    ] {
        let orphan = segment_dir_path(dir.path(), kind).join("orphan-file");
        fs::write(orphan, b"stale")?;
    }

    let removed = cleanup_unreferenced_segment_files(
        dir.path(),
        std::slice::from_ref(&entry_1),
        std::slice::from_ref(&raw_1),
    )?;
    assert_eq!(removed, 6);
    verify_pinned_segments(
        dir.path(),
        std::slice::from_ref(&entry_1),
        std::slice::from_ref(&raw_1),
        false,
    )?;
    assert_eq!(
        fs::read_dir(segment_dir_path(dir.path(), SettledSegmentKind::Shielded))?.count(),
        1
    );

    let nested = segment_dir_path(dir.path(), SettledSegmentKind::Shielded).join("nested");
    fs::create_dir(nested)?;
    assert!(
        cleanup_unreferenced_segment_files(
            dir.path(),
            std::slice::from_ref(&entry_1),
            std::slice::from_ref(&raw_1),
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn bulk_sealer_seals_multiple_strides_in_parallel_preserving_order() -> TestResult {
    use super::sealer::BulkSegmentSealer;

    let modules = SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(2);

    let serial_dir = TempDir::new()?;
    let mut serial = SettledSegmentSealer::new(serial_dir.path(), config, None)?;
    let mut serial_entries = Vec::new();
    let mut serial_raw = Vec::new();
    for height in 1..=8_u32 {
        let batch = serial.push_block(build_block_input(height, true))?;
        serial_entries.extend(batch.entries);
        serial_raw.extend(batch.raw_block_entries);
    }

    let bulk_dir = TempDir::new()?;
    let mut bulk = BulkSegmentSealer::new_with_worker_count(bulk_dir.path(), config, None, 3)?;
    assert!((2..=4).contains(&bulk.worker_count()));
    let mut bulk_entries = Vec::new();
    let mut bulk_raw = Vec::new();
    for height in 1..=8_u32 {
        let batch = bulk.push_block(build_block_input(height, true))?;
        bulk_entries.extend(batch.entries);
        bulk_raw.extend(batch.raw_block_entries);
    }
    let final_batch = bulk.finish()?;
    bulk_entries.extend(final_batch.entries);
    bulk_raw.extend(final_batch.raw_block_entries);

    assert_eq!(bulk_entries.len(), serial_entries.len());
    assert_eq!(bulk_entries, serial_entries);
    assert_eq!(bulk_raw, serial_raw);
    super::layout::validate_contiguous_index_entries(&bulk_entries)?;
    verify_pinned_segments(bulk_dir.path(), &bulk_entries, &bulk_raw, false)?;
    Ok(())
}

#[test]
fn bulk_sealer_joins_idle_workers_on_an_invalid_input_block() -> TestResult {
    use super::sealer::BulkSegmentSealer;

    let dir = TempDir::new()?;
    let config = SettledSegmentSealerConfig::new(
        Network::ZcashRegtest,
        TEST_SCHEMA_VERSION,
        SettledSegmentModules::default(),
    );
    let mut bulk = BulkSegmentSealer::new_with_worker_count(dir.path(), config, None, 2)?;
    bulk.push_block(build_block_input(1, false))?;
    assert!(matches!(
        bulk.push_block(build_block_input(3, false)),
        Err(SettledSegmentsError::ChainLinkage(reason)) if reason.contains("non-contiguous block 3")
    ));
    assert_eq!(bulk.worker_count(), 0);
    Ok(())
}

#[test]
fn bulk_sealer_propagates_earliest_stride_error_deterministically() -> TestResult {
    use super::{layout::format_segment_filename, sealer::BulkSegmentSealer};

    let dir = TempDir::new()?;
    let modules = SettledSegmentModules {
        supplement: false,
        raw_bodies: false,
    };
    let config =
        SettledSegmentSealerConfig::new(Network::ZcashRegtest, TEST_SCHEMA_VERSION, modules)
            .with_segment_blocks(2);

    let mut bulk = BulkSegmentSealer::new_with_worker_count(dir.path(), config, None, 2)?;
    let shielded_dir = segment_dir_path(dir.path(), SettledSegmentKind::Shielded);
    let stride0_conflict = format_segment_filename(
        SettledSegmentKind::Shielded,
        BlockHeight::new(1),
        BlockHeight::new(2),
    )?;
    let stride1_conflict = format_segment_filename(
        SettledSegmentKind::Shielded,
        BlockHeight::new(3),
        BlockHeight::new(4),
    )?;
    fs::create_dir_all(shielded_dir.join(&stride0_conflict))?;
    fs::create_dir_all(shielded_dir.join(&stride1_conflict))?;

    let mut collected_err = None;
    for height in 1..=4_u32 {
        let padded = if height <= 2 {
            build_padded_block_input(height, 16_384)?
        } else {
            build_block_input(height, false)
        };
        if let Err(err) = bulk.push_block(padded) {
            collected_err = Some(err);
            break;
        }
    }
    let err = if let Some(err) = collected_err {
        err
    } else {
        bulk.finish()
            .err()
            .ok_or("expected earliest stride collision error")?
    };
    assert!(
        matches!(err, SettledSegmentsError::InvalidLayout(ref msg) if msg.contains(&stride0_conflict)),
        "expected stride 0 conflict error for {stride0_conflict}, got: {err}"
    );
    Ok(())
}

#[cfg(unix)]
const RECORD_TEST_DATABASE: &[u8] = b"record-test-database";

#[cfg(unix)]
fn all_modules() -> SettledSegmentModules {
    SettledSegmentModules {
        supplement: true,
        raw_bodies: true,
    }
}

#[cfg(unix)]
fn admit_primary_segments(
    root: &Path,
    entries: &[SettledSegmentIndexEntry],
) -> Result<super::verification_record::PrimarySegmentAdmission, SettledSegmentsError> {
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root, entries, &[])?;
    super::verification_record::verify_primary_segments_into_cache(
        RECORD_TEST_DATABASE,
        entries,
        &[],
        &cache,
        super::verification_record::UnvouchedPayloads::Stream,
    )
    .map(|(admission, _)| admission)
}

/// Admits `entries` as the canonical writer does, deferring the payloads of
/// kernel-verified strides the record does not vouch for.
#[cfg(target_os = "linux")]
fn admit_deferring(
    entries: &[SettledSegmentIndexEntry],
    cache: &Arc<SettledSegmentReaderCache>,
) -> Result<
    (
        super::verification_record::PrimarySegmentAdmission,
        Option<super::deferred_payload_scan::DeferredPayloadScan>,
    ),
    SettledSegmentsError,
> {
    super::verification_record::verify_primary_segments_into_cache(
        RECORD_TEST_DATABASE,
        entries,
        &[],
        cache,
        super::verification_record::UnvouchedPayloads::DeferKernelVerified,
    )
}

#[cfg(unix)]
/// Flips one payload byte of the second block in `entry`'s shielded file in
/// place, away from the boundary blocks admission always reads, and returns
/// the file's modification time before the write.
fn flip_interior_shielded_payload_byte(
    root: &Path,
    entry: &SettledSegmentIndexEntry,
) -> Result<std::time::SystemTime, Box<dyn std::error::Error>> {
    use std::{
        io::{Seek as _, SeekFrom, Write as _},
        os::unix::fs::FileExt as _,
    };

    let path = SettledSegmentFilePaths::for_entry(root, entry)?.shielded;
    let reader = SettledShieldedSegmentReader::open_file(
        fs::File::open(&path)?,
        &entry.shielded_identity,
        SettledShieldedSegmentOpenOptions::default(),
    )?;
    let (rel_offset, _frame_len) = reader.index().row_frame_span(1)?;
    // Past the 5-byte gRPC frame prefix, inside the block's payload.
    let offset = reader.index().slab_offset() + u64::from(rel_offset) + 6;
    drop(reader);
    let mut file = fs::OpenOptions::new().read(true).write(true).open(&path)?;
    let modified = file.metadata()?.modified()?;
    let mut byte = [0_u8; 1];
    file.read_exact_at(&mut byte, offset)?;
    byte[0] ^= 0x01;
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(&byte)?;
    file.sync_all()?;
    Ok(modified)
}

#[cfg(unix)]
#[test]
fn a_reopen_skips_the_payload_stream_of_strides_unchanged_since_a_recorded_verification()
-> TestResult {
    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 3, 4, all_modules())?;
    assert_eq!(entries.len(), 3);

    let first = admit_primary_segments(root.path(), &entries)?;
    assert_eq!((first.strides, first.streamed, first.rolling), (3, 3, 0));
    assert!(
        root.path()
            .join(super::verification_record::SEGMENT_VERIFICATION_RECORD_FILE_NAME)
            .is_file()
    );

    // Only the rolling share, one stride of three, streams again.
    let second = admit_primary_segments(root.path(), &entries)?;
    assert_eq!((second.strides, second.streamed, second.rolling), (3, 1, 1));

    // A record written for another database vouches for nothing.
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), &entries, &[])?;
    let (other, _) = super::verification_record::verify_primary_segments_into_cache(
        b"another-database",
        &entries,
        &[],
        &cache,
        super::verification_record::UnvouchedPayloads::Stream,
    )?;
    assert_eq!(other.streamed, 3);
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_segment_rewritten_after_a_recorded_verification_is_streamed_and_refused_on_reopen()
-> TestResult {
    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 3, 4, all_modules())?;
    let victim = &entries[2];
    // A file sealed with fs-verity cannot be opened for writing, so the
    // victim becomes an identical plain file before the record stamps it.
    strip_verity_by_replace(
        &SettledSegmentFilePaths::for_entry(root.path(), victim)?.shielded,
        false,
    )?;
    admit_primary_segments(root.path(), &entries)?;
    admit_primary_segments(root.path(), &entries)?;

    // Leave the coarse filesystem clock time to move past the last write.
    thread::sleep(Duration::from_millis(50));
    flip_interior_shielded_payload_byte(root.path(), victim)?;

    let refused = admit_primary_segments(root.path(), &entries);
    assert!(
        matches!(refused, Err(SettledSegmentsError::Shielded(_))),
        "rewritten segment was admitted: {refused:?}"
    );
    // A refused admission writes no record, so every reopen streams and refuses.
    assert!(admit_primary_segments(root.path(), &entries).is_err());
    Ok(())
}

#[cfg(unix)]
#[test]
fn damage_that_keeps_the_file_stamp_fails_its_reads_and_the_rolling_reverification() -> TestResult {
    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 3, 4, all_modules())?;
    let victim = &entries[2];
    let path = SettledSegmentFilePaths::for_entry(root.path(), victim)?.shielded;
    // A file sealed with fs-verity cannot be opened for writing, so the
    // victim becomes an identical plain file before the record stamps it.
    strip_verity_by_replace(&path, false)?;
    // Admission 1 streams everything and admission 2 rolls stride 0.
    admit_primary_segments(root.path(), &entries)?;
    admit_primary_segments(root.path(), &entries)?;

    // Damage that leaves the length, inode, and modification time alone, as
    // media corruption would.
    let modified = flip_interior_shielded_payload_byte(root.path(), victim)?;
    fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_modified(modified)?;

    // Admission 3 rolls stride 1 and skips the damaged stride's payloads, so
    // it admits the store, but a read of the damaged block fails.
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), &entries, &[])?;
    let (third, _) = super::verification_record::verify_primary_segments_into_cache(
        RECORD_TEST_DATABASE,
        &entries,
        &[],
        &cache,
        super::verification_record::UnvouchedPayloads::Stream,
    )?;
    assert_eq!((third.streamed, third.rolling), (1, 1));
    let damaged_height = BlockHeight::new(victim.start_height.value() + 1);
    let read = cache.get_or_open_shielded(victim)?.read_default_range(
        BlockHeightRange::inclusive(damaged_height, damaged_height),
        HeightOrder::Ascending,
    );
    assert!(
        matches!(read, Err(SettledShieldedSegmentError::PayloadIntegrity(_))),
        "damaged block was served: {read:?}"
    );

    assert!(matches!(
        verify_pinned_segments(root.path(), &entries, &[], false),
        Err(SettledSegmentsError::Shielded(_))
    ));

    // Admission 4 rolls the damaged stride and refuses the store.
    let refused = admit_primary_segments(root.path(), &entries);
    assert!(
        matches!(refused, Err(SettledSegmentsError::Shielded(_))),
        "damaged segment was admitted: {refused:?}"
    );
    Ok(())
}

#[cfg(unix)]
fn record_path(root: &Path) -> std::path::PathBuf {
    root.join(super::verification_record::SEGMENT_VERIFICATION_RECORD_FILE_NAME)
}

/// A change of a file's mode or owner keeps the recorded verification.
///
/// Such a change moves only the inode change time, as a recursive ownership
/// change on mount does to every file. The record keys on what a block-level
/// copy of the volume preserves, so it still vouches for the unchanged bytes.
#[cfg(unix)]
#[test]
fn a_metadata_only_change_keeps_the_recorded_verification() -> TestResult {
    use std::os::unix::fs::PermissionsExt as _;

    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 3, 4, all_modules())?;
    admit_primary_segments(root.path(), &entries)?;
    for entry in &entries {
        let path = SettledSegmentFilePaths::for_entry(root.path(), entry)?.shielded;
        let mode = fs::metadata(&path)?.permissions().mode();
        fs::set_permissions(&path, fs::Permissions::from_mode(mode ^ 0o040))?;
        fs::set_permissions(&path, fs::Permissions::from_mode(mode))?;
    }

    let reopened = admit_primary_segments(root.path(), &entries)?;
    assert_eq!(
        (reopened.strides, reopened.streamed, reopened.rolling),
        (3, 1, 1)
    );
    Ok(())
}

/// A record with inconsistent admission counters is ignored.
///
/// A stride that claims a later admission than the record counts could stay
/// out of the rolling share indefinitely.
#[cfg(unix)]
#[test]
fn a_record_with_inconsistent_admission_counters_streams_every_stride() -> TestResult {
    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 3, 4, all_modules())?;
    admit_primary_segments(root.path(), &entries)?;
    admit_primary_segments(root.path(), &entries)?;
    let path = record_path(root.path());

    let mut record: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
    let admissions = record["admissions"]
        .as_u64()
        .ok_or("record has no admission count")?;
    record["strides"][2]["verified_in_admission"] = (admissions + 1_000).into();
    fs::write(&path, serde_json::to_vec(&record)?)?;
    let future_stride = admit_primary_segments(root.path(), &entries)?;
    assert_eq!(future_stride.streamed, 3);

    let mut record: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
    record["admissions"] = u64::MAX.into();
    fs::write(&path, serde_json::to_vec(&record)?)?;
    let exhausted = admit_primary_segments(root.path(), &entries)?;
    assert_eq!(exhausted.streamed, 3);
    Ok(())
}

#[cfg(unix)]
fn injected_record_failure() -> SettledSegmentsError {
    SettledSegmentsError::Io(io::Error::other("injected record failure"))
}

#[cfg(unix)]
fn admit_primary_segments_with_record_io(
    root: &Path,
    entries: &[SettledSegmentIndexEntry],
    record_io: super::verification_record::RecordIo,
) -> Result<super::verification_record::PrimarySegmentAdmission, SettledSegmentsError> {
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root, entries, &[])?;
    super::verification_record::verify_primary_segments_with_record_io(
        RECORD_TEST_DATABASE,
        (entries, &[]),
        &cache,
        super::verification_record::UnvouchedPayloads::Stream,
        record_io,
    )
    .map(|(admission, _)| admission)
}

/// A record that admission cannot remove vouches for nothing.
///
/// Regression: when an admission could neither replace nor remove the
/// record, the old record stayed readable, and every later admission skipped
/// all strides but the same rolling share.
#[cfg(unix)]
#[test]
fn admission_fails_when_the_record_cannot_be_replaced_or_removed() -> TestResult {
    use super::verification_record::RecordIo;

    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 3, 4, all_modules())?;
    admit_primary_segments(root.path(), &entries)?;
    let stuck = RecordIo {
        remove: |_| Err(injected_record_failure()),
        write: |_, _| Err(injected_record_failure()),
        ..RecordIo::FILESYSTEM
    };

    for _ in 0..3 {
        assert!(matches!(
            admit_primary_segments_with_record_io(root.path(), &entries, stuck),
            Err(SettledSegmentsError::StaleVerificationRecord { .. })
        ));
        assert!(record_path(root.path()).is_file());
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_failed_record_write_leaves_no_record() -> TestResult {
    use super::verification_record::RecordIo;

    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 3, 4, all_modules())?;
    admit_primary_segments(root.path(), &entries)?;
    let unwritable = RecordIo {
        write: |_, _| Err(injected_record_failure()),
        ..RecordIo::FILESYSTEM
    };

    let skipping = admit_primary_segments_with_record_io(root.path(), &entries, unwritable)?;
    assert_eq!((skipping.streamed, skipping.rolling), (1, 1));
    assert!(!record_path(root.path()).exists());
    let after_failure = admit_primary_segments(root.path(), &entries)?;
    assert_eq!(after_failure.streamed, 3);
    assert!(record_path(root.path()).is_file());
    Ok(())
}

#[cfg(unix)]
#[test]
fn rolling_plans_reverify_every_unchanged_stride_within_32_admissions() -> TestResult {
    use super::verification_record::{
        SegmentScanPlan, SegmentVerificationRecord, StrideFileStamps, StridePayloads,
        StrideVerification,
    };
    let root = TempDir::new()?;
    let template = seal_test_stride(
        root.path(),
        1..=4,
        4,
        SettledSegmentModules {
            supplement: false,
            raw_bodies: false,
        },
        None,
    )?;
    let file =
        fs::File::open(SettledSegmentFilePaths::for_entry(root.path(), &template)?.shielded)?;
    let stamps = StrideFileStamps::of([&file]);
    let entries: Vec<_> = (0..33)
        .map(|index| {
            let mut entry = template.clone();
            entry.start_height = BlockHeight::new(index * 4 + 1);
            entry.end_block.height = BlockHeight::new(index * 4 + 4);
            entry.shielded_identity.start_height = entry.start_height;
            entry.shielded_identity.end_block = entry.end_block;
            entry.end_sequence_checkpoint.through = entry.end_block;
            entry
        })
        .collect();
    for (count, share) in [(32, 1), (33, 2)] {
        let entries = &entries[..count];
        let mut record = None;
        let mut last_scan = vec![0; count];
        for admission in 0..=64 {
            let plan = SegmentScanPlan::from_record(
                record,
                entries,
                super::verification_record::UnvouchedPayloads::DeferKernelVerified,
            );
            if admission > 0 {
                assert_eq!(plan.rolling_len(), share);
            }
            let mut outcomes = Vec::new();
            for (index, entry) in entries.iter().enumerate() {
                // These files are not kernel-verified, so admission streams
                // every stride the record does not vouch for.
                let payloads = plan.payload_scan(entry, &stamps, false);
                if payloads == StridePayloads::Streamed {
                    last_scan[index] = admission;
                }
                assert!(
                    admission - last_scan[index] < 32,
                    "stride {index} overdue at admission {admission}"
                );
                outcomes.push(StrideVerification {
                    stamps: stamps.clone(),
                    payloads,
                });
            }
            assert_eq!(
                outcomes
                    .iter()
                    .filter(|scan| scan.payloads == StridePayloads::Streamed)
                    .count(),
                if admission == 0 { count } else { share }
            );
            let (next, deferred) = SegmentVerificationRecord::after_admission(
                RECORD_TEST_DATABASE,
                entries,
                outcomes,
                &plan,
            );
            assert!(deferred.is_empty());
            record = Some(next);
        }
    }
    Ok(())
}

/// Damage that keeps the file stamp of the stride the rolling share reaches
/// last is refused within `ROLLING_REVERIFICATION_DIVISOR` reopens.
#[cfg(unix)]
#[test]
fn stamp_preserving_damage_is_refused_within_the_rolling_bound() -> TestResult {
    use super::verification_record::ROLLING_REVERIFICATION_DIVISOR;

    let bound = u32::try_from(ROLLING_REVERIFICATION_DIVISOR)?;
    for (stride_count, refused_on_reopen) in [(bound, bound), (bound + 1, bound / 2 + 1)] {
        let root = TempDir::new()?;
        let entries = seal_multi_test_strides(root.path(), stride_count, 4, all_modules())?;
        // The rolling share takes strides in height order among equals, so
        // the highest stride is reached last.
        let victim = entries.last().ok_or("no strides")?;
        let path = SettledSegmentFilePaths::for_entry(root.path(), victim)?.shielded;
        strip_verity_by_replace(&path, false)?;
        admit_primary_segments(root.path(), &entries)?;

        let modified = flip_interior_shielded_payload_byte(root.path(), victim)?;
        fs::OpenOptions::new()
            .write(true)
            .open(&path)?
            .set_modified(modified)?;

        let mut refused = None;
        for reopen in 1..=bound {
            if admit_primary_segments(root.path(), &entries).is_err() {
                refused = Some(reopen);
                break;
            }
        }
        assert_eq!(refused, Some(refused_on_reopen), "{stride_count} strides");
    }
    Ok(())
}

/// Makes the simulated kernel verify every file of `entries` under its
/// sealed `fs-verity` pin, as on a filesystem with `fs-verity` enabled.
#[cfg(target_os = "linux")]
fn simulate_kernel_verity(
    root: &Path,
    entries: &[SettledSegmentIndexEntry],
) -> Result<Vec<crate::segment_verity::simulated::SimulatedVerity>, Box<dyn std::error::Error>> {
    let mut guards = Vec::new();
    for entry in entries {
        let paths = SettledSegmentFilePaths::for_entry(root, entry)?;
        let files = [
            (
                Some(paths.shielded),
                entry.shielded_identity.fs_verity_sha256,
            ),
            (
                paths.supplement,
                entry
                    .supplement_identity
                    .as_ref()
                    .and_then(|identity| identity.fs_verity_sha256),
            ),
        ];
        for (path, pin) in files {
            let Some(path) = path else {
                continue;
            };
            let pin = pin.ok_or("a sealed segment has no fs-verity pin")?;
            guards.push(crate::segment_verity::simulated::SimulatedVerity::new(
                &fs::File::open(path)?,
                pin,
            )?);
        }
    }
    Ok(guards)
}

#[cfg(target_os = "linux")]
fn recorded_verification(root: &Path) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    Ok(serde_json::from_slice(&fs::read(record_path(root))?)?)
}

#[cfg(target_os = "linux")]
fn recorded_stride_count(root: &Path) -> Result<usize, Box<dyn std::error::Error>> {
    Ok(recorded_verification(root)?["strides"]
        .as_array()
        .ok_or("record strides is not an array")?
        .len())
}

#[cfg(target_os = "linux")]
#[test]
fn the_writer_defers_a_sealed_stride_only_with_native_verity() -> TestResult {
    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 1, 4, all_modules())?;
    let paths = SettledSegmentFilePaths::for_entry(root.path(), &entries[0])?;
    let mut protected = true;
    for path in std::iter::once(paths.shielded).chain(paths.supplement) {
        protected &= crate::segment_verity::measure(&fs::File::open(path)?)?.is_some();
    }
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), &entries, &[])?;
    let (admission, scan) = admit_deferring(&entries, &cache)?;
    assert_eq!(admission.deferred, usize::from(protected));
    assert_eq!(admission.streamed, usize::from(!protected));
    assert_eq!(scan.is_some(), protected);
    if let Some(scan) = scan {
        assert_eq!(recorded_stride_count(root.path())?, 0);
        scan.start().finish();
    }
    assert_eq!(recorded_stride_count(root.path())?, 1);
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn a_writer_streams_the_whole_stride_if_any_file_lacks_kernel_verification() -> TestResult {
    for kind in [SettledSegmentKind::Shielded, SettledSegmentKind::Supplement] {
        let root = TempDir::new()?;
        let entries = seal_multi_test_strides(root.path(), 2, 4, all_modules())?;
        let _verity = simulate_kernel_verity(root.path(), &entries)?;
        let first = &entries[0];
        let path = segment_file_path(
            root.path(),
            kind,
            first.start_height,
            first.end_block.height,
        )?;
        strip_verity_by_replace(&path, false)?;
        let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), &entries, &[])?;
        let (admission, scan) = admit_deferring(&entries, &cache)?;
        assert_eq!((admission.streamed, admission.deferred), (1, 1), "{kind:?}");
        let record = recorded_verification(root.path())?;
        assert_eq!(
            record["strides"][0]["start_height"],
            first.start_height.value()
        );
        scan.ok_or("second stride was not deferred")?
            .start()
            .finish();
        let completed = recorded_verification(root.path())?;
        assert_eq!(recorded_stride_count(root.path())?, 2);
        assert_eq!(completed["strides"][0], record["strides"][0]);
        assert_eq!(
            completed["strides"][1]["start_height"],
            entries[1].start_height.value()
        );
    }
    Ok(())
}

/// A first admission leaves kernel-verified payloads to a background scan.
///
/// The scan streams and records the strides no record vouched for, so the
/// next admission streams only the rolling share.
#[cfg(target_os = "linux")]
#[test]
fn a_first_admission_defers_kernel_verified_payloads_to_a_recording_background_scan() -> TestResult
{
    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 3, 4, all_modules())?;
    let _verity = simulate_kernel_verity(root.path(), &entries)?;

    let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), &entries, &[])?;
    let (first, scan) = admit_deferring(&entries, &cache)?;
    assert_eq!(
        (first.strides, first.streamed, first.rolling, first.deferred),
        (3, 0, 0, 3)
    );
    assert_eq!(recorded_stride_count(root.path())?, 0);

    scan.ok_or("admission deferred no scan")?.start().finish();
    assert_eq!(recorded_stride_count(root.path())?, 3);
    assert!(!scan_failure_marked(root.path()));
    assert!(capture.any(|event| {
        event.field("event") == Some("settled_segment_payload_verification_finished")
            && event.field("vouched") == Some("3")
            && event.field("failed") == Some("0")
    }));

    let second = admit_primary_segments(root.path(), &entries)?;
    assert_eq!(
        (second.streamed, second.rolling, second.deferred),
        (1, 1, 0)
    );
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn a_deferred_scan_preserves_the_readers_and_lru_order_chosen_by_requests() -> TestResult {
    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 3, 4, all_modules())?;
    let _verity = simulate_kernel_verity(root.path(), &entries)?;
    let cache = Arc::new(SettledSegmentReaderCache::new(root.path(), 2, false)?);
    let (_, scan) = admit_deferring(&entries, &cache)?;
    for entry in &entries {
        cache.evict(entry.start_height);
    }
    cache.get_or_open_shielded(&entries[0])?;
    let supplement = cache
        .get_or_open_supplement(&entries[1])?
        .ok_or("missing supplement")?;
    scan.ok_or("admission deferred no scan")?.start().finish();

    assert_eq!(recorded_stride_count(root.path())?, 3);
    assert!(cache.contains_module(entries[0].start_height, SettledSegmentKind::Shielded));
    assert!(!cache.contains_module(entries[1].start_height, SettledSegmentKind::Shielded));
    assert!(!cache.contains_start_height(entries[2].start_height));
    cache.get_or_open_shielded(&entries[2])?;
    assert!(!cache.contains_start_height(entries[0].start_height));
    let resident = cache
        .get_or_open_supplement(&entries[1])?
        .ok_or("lost supplement")?;
    assert!(Arc::ptr_eq(&supplement, &resident));
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn a_deferred_scan_stays_with_the_admitted_store_after_a_rename() -> TestResult {
    let parent = TempDir::new()?;
    let current = parent.path().join("current");
    let previous = parent.path().join("previous");
    fs::create_dir(&current)?;
    let entries = seal_multi_test_strides(&current, 1, 4, all_modules())?;
    let _verity = simulate_kernel_verity(&current, &entries)?;
    let cache = SettledSegmentReaderCache::with_admitted_corpus(&current, &entries, &[])?;
    let (_, scan) = admit_deferring(&entries, &cache)?;

    fs::rename(&current, &previous)?;
    fs::create_dir(&current)?;
    let replacement = seal_multi_test_strides(&current, 2, 4, all_modules())?;
    admit_primary_segments(&current, &replacement)?;
    let original_record = fs::read(record_path(&current))?;
    scan.ok_or("admission deferred no scan")?.start().finish();

    assert_eq!(recorded_stride_count(&current)?, 2);
    assert_eq!(fs::read(record_path(&current))?, original_record);
    assert_eq!(recorded_stride_count(&previous)?, 1);
    Ok(())
}

/// Three sealed test strides, the second damaged under its own pin.
///
/// That stride's shielded payload disagrees with its own index under the pin
/// of its sealed bytes, as on a volume whose kernel-verified segment was
/// re-pinned over inconsistent contents.
#[cfg(target_os = "linux")]
struct RepinnedDamage {
    entries: Vec<SettledSegmentIndexEntry>,
    _verity: Vec<crate::segment_verity::simulated::SimulatedVerity>,
}

#[cfg(target_os = "linux")]
impl RepinnedDamage {
    fn seal(root: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        let entries = seal_multi_test_strides(root, 3, 4, all_modules())?;
        let victim = entries.get(1).ok_or("missing stride 2")?;
        // A file sealed with native fs-verity cannot be opened for writing,
        // so the victim becomes an identical plain file first. The in-place
        // write then keeps the simulated kernel verifying it under the pin of
        // its sealed bytes.
        strip_verity_by_replace(
            &SettledSegmentFilePaths::for_entry(root, victim)?.shielded,
            false,
        )?;
        flip_interior_shielded_payload_byte(root, victim)?;
        let verity = simulate_kernel_verity(root, &entries)?;
        Ok(Self {
            entries,
            _verity: verity,
        })
    }

    fn victim(&self) -> &SettledSegmentIndexEntry {
        &self.entries[1]
    }
}

#[cfg(target_os = "linux")]
fn scan_failure_marked(root: &Path) -> bool {
    root.join(super::verification_record::PAYLOAD_SCAN_FAILED_FILE_NAME)
        .is_file()
}

/// A stride whose pinned payload disagrees with its own index is admitted
/// unvouched, its reads refuse the damaged row, the background scan marks
/// the failure, and the next admission refuses the store.
#[cfg(target_os = "linux")]
#[test]
fn a_failed_background_scan_is_recorded_and_refuses_the_next_admission() -> TestResult {
    let root = TempDir::new()?;
    let damage = RepinnedDamage::seal(root.path())?;
    let (entries, victim) = (&damage.entries, damage.victim());

    let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), entries, &[])?;
    let (first, scan) = admit_deferring(entries, &cache)?;
    assert_eq!((first.streamed, first.deferred), (0, 3));
    let damaged_height = BlockHeight::new(victim.start_height.value() + 1);
    assert!(matches!(
        cache.get_or_open_shielded(victim)?.read_default_range(
            BlockHeightRange::inclusive(damaged_height, damaged_height),
            HeightOrder::Ascending,
        ),
        Err(SettledShieldedSegmentError::PayloadIntegrity(_))
    ));

    scan.ok_or("admission deferred no scan")?.start().finish();
    let victim_start = victim.start_height.value().to_string();
    assert!(capture.any(|event| {
        event.field("event") == Some("settled_segment_payload_verification_failed")
            && event.field("start_height") == Some(victim_start.as_str())
    }));
    assert!(scan_failure_marked(root.path()));
    assert_eq!(recorded_stride_count(root.path())?, 2);

    // The writer's next admission streams the unvouched stride instead of
    // deferring it again, and refuses the store.
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), entries, &[])?;
    assert!(
        admit_deferring(entries, &cache).is_err(),
        "the next admission accepted a stride the background scan failed"
    );
    assert!(scan_failure_marked(root.path()));
    Ok(())
}

/// Admits `entries` as the canonical writer does, through `record_io`.
#[cfg(target_os = "linux")]
fn admit_deferring_with_record_io(
    entries: &[SettledSegmentIndexEntry],
    cache: &Arc<SettledSegmentReaderCache>,
    record_io: super::verification_record::RecordIo,
) -> Result<
    (
        super::verification_record::PrimarySegmentAdmission,
        Option<super::deferred_payload_scan::DeferredPayloadScan>,
    ),
    SettledSegmentsError,
> {
    super::verification_record::verify_primary_segments_with_record_io(
        RECORD_TEST_DATABASE,
        (entries, &[]),
        cache,
        super::verification_record::UnvouchedPayloads::DeferKernelVerified,
        record_io,
    )
}

/// A failed background scan refuses the next admission even when no record
/// write succeeds, as on a full disk.
///
/// The failure marker is an empty file, which needs no data blocks.
#[cfg(target_os = "linux")]
#[test]
fn a_failed_background_scan_refuses_the_next_admission_without_a_record_write() -> TestResult {
    use super::verification_record::RecordIo;

    let root = TempDir::new()?;
    let damage = RepinnedDamage::seal(root.path())?;
    let entries = &damage.entries;
    let full_disk = RecordIo {
        write: |_, _| Err(injected_record_failure()),
        ..RecordIo::FILESYSTEM
    };

    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), entries, &[])?;
    let (first, scan) = admit_deferring_with_record_io(entries, &cache, full_disk)?;
    assert_eq!(first.deferred, 3);
    scan.ok_or("admission deferred no scan")?.start().finish();
    assert!(!record_path(root.path()).exists());
    assert!(scan_failure_marked(root.path()));

    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), entries, &[])?;
    assert!(
        admit_deferring(entries, &cache).is_err(),
        "the next admission deferred a stride the background scan failed"
    );
    Ok(())
}

/// The scan retries a failure marker it could not create after each later
/// stride.
#[cfg(target_os = "linux")]
#[test]
fn the_background_scan_retries_its_failure_marker() -> TestResult {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::verification_record::RecordIo;

    static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
    let root = TempDir::new()?;
    let damage = RepinnedDamage::seal(root.path())?;
    let entries = &damage.entries;
    let transient = RecordIo {
        mark_scan_failed: |dir| {
            if ATTEMPTS.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(injected_record_failure());
            }
            (RecordIo::FILESYSTEM.mark_scan_failed)(dir)
        },
        ..RecordIo::FILESYSTEM
    };

    let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), entries, &[])?;
    let (_, scan) = admit_deferring_with_record_io(entries, &cache, transient)?;
    scan.ok_or("admission deferred no scan")?.start().finish();
    assert_eq!(ATTEMPTS.load(Ordering::SeqCst), 2);
    assert!(scan_failure_marked(root.path()));
    assert_eq!(
        capture
            .events()
            .into_iter()
            .filter(|event| event.field("event")
                == Some("settled_segment_payload_verification_failure_not_recorded"))
            .count(),
        1
    );
    Ok(())
}

/// While the failure marker exists, the writer's admission streams every
/// stride the record does not vouch for, and a successful admission removes
/// the marker.
#[cfg(target_os = "linux")]
#[test]
fn a_successful_admission_clears_the_failure_marker() -> TestResult {
    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 3, 4, all_modules())?;
    let _verity = simulate_kernel_verity(root.path(), &entries)?;
    fs::File::create(
        root.path()
            .join(super::verification_record::PAYLOAD_SCAN_FAILED_FILE_NAME),
    )?;

    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), &entries, &[])?;
    let (admission, scan) = admit_deferring(&entries, &cache)?;
    assert_eq!((admission.streamed, admission.deferred), (3, 0));
    assert!(scan.is_none());
    assert!(!scan_failure_marked(root.path()));
    Ok(())
}

/// The record keeps the layout `v0.40.0` wrote and read, so a store that
/// release verified keeps its vouchers.
#[cfg(target_os = "linux")]
#[test]
fn the_record_keeps_the_v1_layout() -> TestResult {
    use std::collections::BTreeSet;

    let keys = |value: &serde_json::Value| -> Result<BTreeSet<String>, Box<dyn std::error::Error>> {
        Ok(value
            .as_object()
            .ok_or("not an object")?
            .keys()
            .cloned()
            .collect())
    };
    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 3, 4, all_modules())?;
    admit_primary_segments(root.path(), &entries)?;
    let record = recorded_verification(root.path())?;
    assert_eq!(
        keys(&record)?,
        BTreeSet::from(
            [
                "admissions",
                "database_identity_sha256",
                "strides",
                "version"
            ]
            .map(String::from)
        )
    );
    assert_eq!(record["version"], 1);
    for stride in record["strides"]
        .as_array()
        .ok_or("strides is not an array")?
    {
        assert_eq!(
            keys(stride)?,
            BTreeSet::from(
                [
                    "entry_sha256",
                    "files",
                    "start_height",
                    "verified_in_admission"
                ]
                .map(String::from)
            )
        );
    }

    let _verity = simulate_kernel_verity(root.path(), &entries)?;
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), &entries, &[])?;
    let (second, scan) = admit_deferring(&entries, &cache)?;
    assert_eq!(
        (second.streamed, second.rolling, second.deferred),
        (1, 1, 0)
    );
    assert!(scan.is_none());
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn a_failed_scan_without_progress_leaves_the_record_untouched() -> TestResult {
    use super::verification_record::record_file_stamp;

    let root = TempDir::new()?;
    let damage = RepinnedDamage::seal(root.path())?;
    let entries = std::slice::from_ref(damage.victim());
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), entries, &[])?;
    let (_, scan) = admit_deferring(entries, &cache)?;
    let before = record_file_stamp(root.path()).ok_or("missing admission record")?;
    scan.ok_or("admission deferred no scan")?.start().finish();
    assert!(scan_failure_marked(root.path()));
    assert_eq!(record_file_stamp(root.path()), Some(before));
    Ok(())
}

#[cfg(unix)]
#[test]
fn secondaries_cache_a_record_stamp_only_after_reading_the_file() -> TestResult {
    use super::verification_record::{MAX_RECORD_BYTES, PayloadVouchers, record_file_stamp};

    let root = TempDir::new()?;
    let path = record_path(root.path());
    let directory = VerifiedDir::open_existing(root.path(), &[])?;
    let load = || PayloadVouchers::recorded(&directory, RECORD_TEST_DATABASE);
    fs::File::create(&path)?.set_len(u64::try_from(MAX_RECORD_BYTES)? + 1)?;
    assert!(record_file_stamp(root.path()).is_some());
    assert_eq!(load().record_stamp(), None);

    fs::write(&path, b"invalid JSON")?;
    assert_eq!(load().record_stamp(), record_file_stamp(root.path()));
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn unverified_strides_stay_visible_until_verified_or_the_store_closes() -> TestResult {
    let root = TempDir::new()?;
    let damage = RepinnedDamage::seal(root.path())?;
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), &damage.entries, &[])?;
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let rendered = recorder.handle();
    let unverified = || {
        rendered.render().lines().find_map(|line| {
            line.strip_prefix("zinder_store_settled_segment_deferred_payload_strides ")?
                .parse::<usize>()
                .ok()
        })
    };
    let (_, scan) =
        metrics::with_local_recorder(&recorder, || admit_deferring(&damage.entries, &cache))?;
    assert_eq!(unverified(), Some(3));
    drop(scan);
    assert_eq!(unverified(), Some(0));

    let (_, scan) =
        metrics::with_local_recorder(&recorder, || admit_deferring(&damage.entries, &cache))?;
    let mut handle = scan.ok_or("admission deferred no scan")?.start();
    handle.finish();
    assert_eq!(unverified(), Some(1));
    drop(handle);
    assert_eq!(unverified(), Some(0));
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn a_scan_that_cannot_open_its_directories_reports_no_completed_work() -> TestResult {
    let root = TempDir::new()?;
    let entries = seal_multi_test_strides(root.path(), 1, 4, all_modules())?;
    let _verity = simulate_kernel_verity(root.path(), &entries)?;
    let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), &entries, &[])?;
    let (_, scan) = admit_deferring(&entries, &cache)?;
    let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
    fs::rename(segments_root_dir(root.path()), root.path().join("offline"))?;
    scan.ok_or("admission deferred no scan")?.start().finish();
    assert!(capture.any(|event| {
        event.field("event") == Some("settled_segment_payload_verification_not_started")
            && event.field("strides") == Some("1")
    }));
    assert!(!capture.any(|event| {
        event.field("event") == Some("settled_segment_payload_verification_finished")
    }));
    assert_eq!(recorded_stride_count(root.path())?, 0);
    assert!(!scan_failure_marked(root.path()));
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn dropping_the_background_scan_preserves_only_completed_strides() -> TestResult {
    use super::verification_record::record_file_stamp;

    for (frame, completed) in [(1, 0), (5, 1)] {
        let root = TempDir::new()?;
        let entries = seal_multi_test_strides(root.path(), 2, 4, all_modules())?;
        let _verity = simulate_kernel_verity(root.path(), &entries)?;
        let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
        let cache = SettledSegmentReaderCache::with_admitted_corpus(root.path(), &entries, &[])?;
        let (_, scan) = admit_deferring(&entries, &cache)?;
        let before = record_file_stamp(root.path());
        let mut scan = scan.ok_or("admission deferred no scan")?;
        let (started, in_progress) = std::sync::mpsc::channel();
        scan.pause_on_frame = Some((frame, started));
        let handle = scan.start();
        in_progress.recv_timeout(Duration::from_secs(5))?;
        drop(handle);

        assert!(!scan_failure_marked(root.path()));
        assert_eq!(recorded_stride_count(root.path())?, completed);
        if completed == 0 {
            assert_eq!(record_file_stamp(root.path()), before);
        }
        let finished = capture
            .events()
            .into_iter()
            .find(|event| {
                event.field("event") == Some("settled_segment_payload_verification_finished")
            })
            .ok_or("the scan did not finish when its handle dropped")?;
        assert_eq!(
            finished.field("vouched"),
            Some(completed.to_string().as_str())
        );
        assert_eq!(finished.field("failed"), Some("0"));
        assert_eq!(
            finished.field("remaining"),
            Some((2 - completed).to_string().as_str())
        );
        let (next, scan) = admit_deferring(&entries, &cache)?;
        assert_eq!((next.rolling, next.deferred), (completed, 2 - completed));
        scan.ok_or("interrupted stride was not retried")?
            .start()
            .finish();
        assert_eq!(recorded_stride_count(root.path())?, 2);
    }
    Ok(())
}
