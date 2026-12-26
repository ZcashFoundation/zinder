//! Store-level tamper checks for every settled segment file format.
//!
//! One byte of a sealed `ZSHRNG01`, `ZSTSUP01`, or `ZSBLKB01` file is flipped in a
//! built store. Cold certification, READY admission, and cold checkpoint
//! admission must each refuse the store with a typed settled-segment error, and
//! must admit it again once the original bytes are restored. A secondary reading
//! a kernel-verified file whose payload disagrees with its index must refuse the
//! row by its payload digest unless the primary's verification record vouches
//! for that file. A store whose `settled_segment_index` lost a sealed stride
//! that its manifest or its immutable segment files still record is refused
//! by every admission path.

use std::io;

use super::*;
use crate::canonical_store::settled_segments::{
    layout::{SettledSegmentKind, segment_file_path},
    replace_segment_file,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const TIP_HEIGHT: u32 = 4_104;
const REORG_WINDOW: u32 = 8;
const SETTLED_HEIGHT: u32 = TIP_HEIGHT - REORG_WINDOW;

const SEGMENT_FORMATS: [(SettledSegmentKind, &str); 3] = [
    (
        SettledSegmentKind::Shielded,
        "settled shielded segment error",
    ),
    (
        SettledSegmentKind::Supplement,
        "settled supplement segment error",
    ),
    (
        SettledSegmentKind::RawBlock,
        "settled raw block segment error",
    ),
];

#[derive(Clone, Copy, Debug)]
enum FlippedByte {
    First,
    Middle,
    Last,
}

const FLIPPED_BYTES: [FlippedByte; 3] =
    [FlippedByte::First, FlippedByte::Middle, FlippedByte::Last];

impl FlippedByte {
    /// The middle position lands in block payload bytes. A `ZSBLKB01` file
    /// spends most of its length on the row index, so its middle position is
    /// the last byte of `Slab 0`, which belongs to the final block's payload
    /// rather than to a frame length prefix. The header's `slab_offset` and
    /// `tx_table_offset` fields bound the slab.
    fn index(
        self,
        kind: SettledSegmentKind,
        bytes: &[u8],
    ) -> Result<usize, Box<dyn std::error::Error>> {
        Ok(match (self, kind) {
            (Self::First, _) => 0,
            (Self::Middle, SettledSegmentKind::RawBlock) => {
                let slab_offset = header_offset(bytes, 88)?;
                let tx_table_offset = header_offset(bytes, 96)?;
                if tx_table_offset <= slab_offset {
                    return Err("raw block segment has an empty slab".into());
                }
                tx_table_offset - 1
            }
            (Self::Middle, _) => bytes.len() / 2,
            (Self::Last, _) => bytes.len().saturating_sub(1),
        })
    }

    /// The first byte is the format magic; every later byte is covered by the
    /// pinned identity digests.
    const fn refusal_fragment(self) -> &'static str {
        match self {
            Self::First => "magic mismatch",
            Self::Middle | Self::Last => "payload integrity error",
        }
    }
}

/// Reads a big-endian `u64` offset from a `ZSBLKB01` header field.
fn header_offset(bytes: &[u8], start: usize) -> Result<usize, Box<dyn std::error::Error>> {
    let field = bytes
        .get(start..start + 8)
        .ok_or("raw block segment header is truncated")?;
    Ok(usize::try_from(u64::from_be_bytes(field.try_into()?))?)
}

fn sealed_hash(height: u32) -> [u8; 32] {
    let mut hash = [0_u8; 32];
    hash[..4].copy_from_slice(&height.to_be_bytes());
    hash[4] = 0xa7;
    hash
}

fn sealed_block_id(height: u32) -> BlockId {
    BlockId::new(
        BlockHeight::new(height),
        BlockHash::from_bytes(sealed_hash(height)),
    )
}

fn sealed_chain()
-> Result<Vec<Result<crate::CanonicalBuildBlock, io::Error>>, Box<dyn std::error::Error>> {
    let mut blocks = Vec::new();
    let mut parent = Network::ZcashTestnet.genesis_hash().as_bytes();
    for height in 1..=TIP_HEIGHT {
        let hash = sealed_hash(height);
        let mut block = canonical_build_block_with_block_blob(
            BlockHeight::new(height),
            hash,
            parent,
            height.to_be_bytes().to_vec(),
        )?;
        if height == TIP_HEIGHT || height.is_multiple_of(crate::TREE_STATE_CHECKPOINT_STRIDE) {
            add_tree_state_checkpoint(&mut block)?;
        }
        blocks.push(Ok(block));
        parent = hash;
    }
    Ok(blocks)
}

/// A complete full-blocks build whose first 4096 blocks are sealed into one
/// segment of every format, loaded but not yet cold-certified.
fn loaded_sealed_builder(
    store_path: &Path,
) -> Result<RocksDbCanonicalBuilder, Box<dyn std::error::Error>> {
    let activations = testnet_activations()?;
    let build_plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        sealed_block_id(TIP_HEIGHT),
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
    )?;
    let mut builder = RocksDbCanonicalBuilder::create_fresh(
        store_path,
        build_plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    builder.bulk_load_blocks(&activations, sealed_chain()?)?;
    builder.load_subtree_roots(std::iter::empty())?;
    builder.confirm_source_tip_checkpoint(&zinder_core::CommitmentTreeCheckpoint::new(
        sealed_block_id(TIP_HEIGHT),
        TIP_HEIGHT,
        crate::canonical_store::test_checkpoint_frontiers(
            &activations,
            BlockHeight::new(TIP_HEIGHT),
        )?,
    ))?;
    Ok(builder)
}

fn published_sealed_store(
    store_path: &Path,
) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    let validated = loaded_sealed_builder(store_path)?.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
        sealed_block_id(SETTLED_HEIGHT),
        UnixTimestampMillis::new(1_750_000_000_000),
    ))?;
    Ok(validated.publish_baseline(publication)?)
}

fn open_ready_sealed_store(
    store_path: &Path,
) -> Result<Result<RocksDbCanonicalStore, CanonicalStoreError>, Box<dyn std::error::Error>> {
    let activations =
        crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
    Ok(RocksDbCanonicalStore::open_ready(
        store_path,
        &activations,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
        RocksDbResourceBudget::for_local_tests(),
    ))
}

/// The single sealed segment covers blocks 1 through 4096.
fn sealed_segment_file(
    store_root: &Path,
    kind: SettledSegmentKind,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    Ok(segment_file_path(
        store_root,
        kind,
        BlockHeight::new(1),
        BlockHeight::new(SETTLED_HEIGHT),
    )?)
}

/// Replaces `path` with a copy whose byte at `position` is inverted, so a
/// hard-linked twin of the file keeps its original bytes.
fn flip_byte(
    path: &Path,
    kind: SettledSegmentKind,
    position: FlippedByte,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let original = fs::read(path)?;
    let mut tampered = original.clone();
    let index = position.index(kind, &original)?;
    let byte = tampered.get_mut(index).ok_or("segment file is empty")?;
    *byte ^= 0xff;
    replace_segment_file(path, &tampered)?;
    Ok(original)
}

fn assert_segment_refusal<Admitted>(
    outcome: Result<Admitted, CanonicalStoreError>,
    label: &str,
    (format_prefix, fragment): (&str, &str),
) -> Result<(), Box<dyn std::error::Error>> {
    match outcome.err() {
        Some(CanonicalStoreError::SettledSegment { reason })
            if reason.starts_with(format_prefix) && reason.contains(fragment) =>
        {
            Ok(())
        }
        Some(other) => Err(format!("{label}: refused with the wrong error: {other:?}").into()),
        None => Err(format!("{label}: tampered segment was admitted").into()),
    }
}

#[test]
fn cold_certification_refuses_a_tampered_segment_of_every_format() -> TestResult {
    for (kind, format_prefix) in SEGMENT_FORMATS {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let builder = loaded_sealed_builder(&store_path)?;
        let segment = sealed_segment_file(&store_path, kind)?;
        flip_byte(&segment, kind, FlippedByte::Middle)?;
        assert_segment_refusal(
            builder.prepare_cold_certified_publication(),
            &format!("cold certification of a tampered {kind:?} segment"),
            (format_prefix, FlippedByte::Middle.refusal_fragment()),
        )?;
    }
    Ok(())
}

#[test]
fn ready_and_checkpoint_admission_refuse_a_tampered_segment_of_every_format() -> TestResult {
    for (kind, format_prefix) in SEGMENT_FORMATS {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let checkpoint_path = temporary.path().join("checkpoint");
        let mut published = published_sealed_store(&store_path)?;
        let admission = published.create_owner_checkpoint_physical(&checkpoint_path)?;
        drop(published);

        for position in FLIPPED_BYTES {
            let label = format!("{kind:?} segment with its {position:?} byte flipped");
            let expected = (format_prefix, position.refusal_fragment());

            let checkpoint_segment = sealed_segment_file(&checkpoint_path, kind)?;
            let original = flip_byte(&checkpoint_segment, kind, position)?;
            assert_segment_refusal(
                RocksDbCanonicalStore::cold_admit_owner_checkpoint(
                    &checkpoint_path,
                    &admission,
                    RocksDbResourceBudget::for_local_tests(),
                ),
                &format!("cold checkpoint admission of a {label}"),
                expected,
            )?;
            replace_segment_file(&checkpoint_segment, &original)?;

            let primary_segment = sealed_segment_file(&store_path, kind)?;
            let original = flip_byte(&primary_segment, kind, position)?;
            assert_segment_refusal(
                open_ready_sealed_store(&store_path)?,
                &format!("READY admission of a {label}"),
                expected,
            )?;
            replace_segment_file(&primary_segment, &original)?;
        }

        RocksDbCanonicalStore::cold_admit_owner_checkpoint(
            &checkpoint_path,
            &admission,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        open_ready_sealed_store(&store_path)??;
    }
    Ok(())
}

/// READY admission records the segments it verified, and a later admission
/// still refuses a segment rewritten in place after that record.
#[cfg(unix)]
#[test]
fn ready_admission_records_its_segment_verification_and_refuses_a_later_rewrite() -> TestResult {
    use std::os::unix::fs::FileExt as _;

    let temporary = TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    drop(published_sealed_store(&store_path)?);
    // A file sealed with fs-verity cannot be opened for writing, so each
    // segment becomes an identical plain file before the record stamps it.
    for (kind, _) in SEGMENT_FORMATS {
        let segment = sealed_segment_file(&store_path, kind)?;
        replace_segment_file(&segment, &fs::read(&segment)?)?;
    }
    let record = store_path.join(
        crate::canonical_store::settled_segments::verification_record::SEGMENT_VERIFICATION_RECORD_FILE_NAME,
    );

    let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
    drop(open_ready_sealed_store(&store_path)??);
    assert!(
        record.is_file(),
        "READY admission wrote no verification record"
    );
    assert!(capture.any(|event| {
        event.field("event") == Some("settled_segment_admission_verified")
            && event.field("strides") == Some("1")
    }));
    drop(capture);

    for (kind, format_prefix) in SEGMENT_FORMATS {
        // Leave the coarse filesystem clock time to move past the last write.
        std::thread::sleep(std::time::Duration::from_millis(50));
        let segment = sealed_segment_file(&store_path, kind)?;
        let original = fs::read(&segment)?;
        let index = FlippedByte::Middle.index(kind, &original)?;
        let file = fs::OpenOptions::new().write(true).open(&segment)?;
        let byte = original.get(index).ok_or("segment file is empty")? ^ 0xff;
        file.write_all_at(&[byte], u64::try_from(index)?)?;
        file.sync_all()?;
        assert_segment_refusal(
            open_ready_sealed_store(&store_path)?,
            &format!("READY admission of a {kind:?} segment rewritten in place"),
            (format_prefix, FlippedByte::Middle.refusal_fragment()),
        )?;
        file.write_all_at(&original[index..=index], u64::try_from(index)?)?;
        file.sync_all()?;
        drop(open_ready_sealed_store(&store_path)??);
    }
    Ok(())
}

/// Reads the sealed stride through a new secondary, so every row read is a
/// first read.
#[cfg(target_os = "linux")]
fn first_secondary_read(
    store_path: &Path,
    secondary_path: PathBuf,
) -> Result<Result<Vec<CompactBlock>, CanonicalStoreError>, Box<dyn std::error::Error>> {
    let activations =
        crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
    let secondary = crate::RocksDbCanonicalSecondary::open_ready(
        store_path,
        secondary_path,
        &activations,
        crate::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    Ok(
        secondary.compact_blocks_in_range(zinder_core::BlockHeightRange::inclusive(
            BlockHeight::new(1),
            BlockHeight::new(SETTLED_HEIGHT),
        )),
    )
}

#[cfg(target_os = "linux")]
fn refused_by_the_payload_digest(outcome: &Result<Vec<CompactBlock>, CanonicalStoreError>) -> bool {
    matches!(
        outcome,
        Err(CanonicalStoreError::ArtifactCorrupt { reason, .. })
            if reason.contains("payload SHA-256 mismatch on read")
    )
}

#[cfg(target_os = "linux")]
fn edited_record(
    record: &[u8],
    field: &str,
    value: serde_json::Value,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let mut parsed: serde_json::Value = serde_json::from_slice(record)?;
    parsed
        .as_object_mut()
        .ok_or("verification record is not an object")?
        .insert(field.to_owned(), value);
    Ok(serde_json::to_vec(&parsed)?)
}

/// A secondary skips a kernel-verified first read's payload digest only for
/// files the primary's verification record vouches for.
///
/// It has no admission of its own, so the record must name the stride under
/// the same pinned entry and file stamp.
#[cfg(target_os = "linux")]
#[test]
fn a_secondary_skips_the_payload_digest_only_for_files_the_record_vouches_for() -> TestResult {
    use std::{io::Write as _, os::unix::fs::FileExt as _};

    use crate::{
        canonical_store::settled_segments::verification_record::SEGMENT_VERIFICATION_RECORD_FILE_NAME,
        segment_verity::simulated::SimulatedVerity,
    };

    let temporary = TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    drop(published_sealed_store(&store_path)?);
    let shielded = sealed_segment_file(&store_path, SettledSegmentKind::Shielded)?;
    let original = fs::read(&shielded)?;
    // A file sealed with fs-verity cannot be opened for writing.
    replace_segment_file(&shielded, &original)?;
    drop(open_ready_sealed_store(&store_path)??);
    let record_path = store_path.join(SEGMENT_VERIFICATION_RECORD_FILE_NAME);
    let record = fs::read(&record_path)?;

    // A payload byte flipped in place keeps the stamp the record holds, and
    // the simulated kernel accepts the file under the pin of its original
    // bytes: a pinned file whose payload disagrees with its own index.
    let modified = fs::metadata(&shielded)?.modified()?;
    let index = FlippedByte::Middle.index(SettledSegmentKind::Shielded, &original)?;
    let byte = original.get(index).ok_or("segment file is empty")? ^ 0xff;
    let file = fs::OpenOptions::new().write(true).open(&shielded)?;
    file.write_all_at(&[byte], u64::try_from(index)?)?;
    file.set_modified(modified)?;
    file.sync_all()?;
    drop(file);
    let mut verity = fs_verity::new_dyn(fs_verity::InnerHashAlgorithm::Sha256);
    verity.write_all(&original)?;
    let pin: [u8; 32] = verity.finalize().as_ref().try_into()?;
    let _verity = SimulatedVerity::new(&fs::File::open(&shielded)?, pin)?;

    // Wire validation still runs on a first read. The flipped byte lands in
    // a block's previous hash, so the vouched read refuses the row there
    // instead of at its payload digest.
    let vouched = first_secondary_read(&store_path, temporary.path().join("vouched"))?;
    assert!(
        matches!(
            &vouched,
            Err(CanonicalStoreError::ArtifactCorrupt { reason, .. })
                if reason.contains("prev_hash disagrees with row index")
        ),
        "a vouched file was not read past its payload digest: {:?}",
        vouched.as_ref().map(Vec::len)
    );

    // A record without the stride stands for a stride sealed after the
    // primary's last admission.
    for (label, replacement) in [
        (
            "version-0",
            Some(edited_record(&record, "version", 0.into())?),
        ),
        (
            "version-2",
            Some(edited_record(&record, "version", 2.into())?),
        ),
        (
            "stride-less",
            Some(edited_record(
                &record,
                "strides",
                serde_json::Value::Array(Vec::new()),
            )?),
        ),
        ("missing", None),
    ] {
        match replacement {
            Some(bytes) => fs::write(&record_path, bytes)?,
            None => fs::remove_file(&record_path)?,
        }
        let outcome = first_secondary_read(&store_path, temporary.path().join(label))?;
        assert!(
            refused_by_the_payload_digest(&outcome),
            "a secondary with a {label} record served the row without its digest: {:?}",
            outcome.as_ref().map(Vec::len)
        );
    }

    // A replacement keeps the bytes and the pin but not the inode.
    fs::write(&record_path, &record)?;
    replace_segment_file(&shielded, &fs::read(&shielded)?)?;
    let _replaced_verity = SimulatedVerity::new(&fs::File::open(&shielded)?, pin)?;
    let replaced = first_secondary_read(&store_path, temporary.path().join("replaced"))?;
    assert!(
        refused_by_the_payload_digest(&replaced),
        "a secondary vouched for a replaced file: {:?}",
        replaced.as_ref().map(Vec::len)
    );
    Ok(())
}

/// A catch-up publishes new verification to both generations sharing the
/// cache even when the writer has sealed no new strides.
#[cfg(target_os = "linux")]
#[test]
fn shared_secondaries_pick_up_a_completed_scan_without_corpus_growth() -> TestResult {
    check_shared_verification(|secondary| {
        secondary.try_catch_up()?;
        Ok(())
    })
}

#[cfg(target_os = "linux")]
#[test]
fn a_pinned_secondary_picks_up_verification_without_advancing_its_fence() -> TestResult {
    check_shared_verification(|secondary| {
        let before = secondary.event_fence();
        secondary.refresh_segment_verification();
        assert_eq!(secondary.event_fence(), before);
        Ok(())
    })
}

#[cfg(target_os = "linux")]
fn check_shared_verification(
    refresh: impl FnOnce(&mut crate::RocksDbCanonicalSecondary) -> TestResult,
) -> TestResult {
    let temporary = TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    drop(published_sealed_store(&store_path)?);
    fs::remove_file(
        store_path.join(
            crate::canonical_store::settled_segments::verification_record::SEGMENT_VERIFICATION_RECORD_FILE_NAME,
        ),
    )?;
    let shielded = sealed_segment_file(&store_path, SettledSegmentKind::Shielded)?;
    replace_segment_file(&shielded, &fs::read(&shielded)?)?;
    let _verity = simulate_sealed_stride_verity(&store_path)?;
    let mut writer = open_writer_sealed_store(&store_path)??;
    let activations =
        crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
    let shared = crate::SharedSecondaryResources::new(RocksDbResourceBudget::for_local_tests());
    let reorg_policy = CanonicalReorgPolicy::new(REORG_WINDOW)?;
    let open = |name| {
        crate::RocksDbCanonicalSecondary::open_ready(
            &store_path,
            temporary.path().join(name),
            &activations,
            crate::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
            reorg_policy,
            &shared,
        )
    };
    let mut secondary = open("first")?;
    let observer = open("second")?;
    writer.accept_admission();
    writer.finish_deferred_payload_scan();

    // Under the simulated pin the flipped row reaches wire validation
    // only if the reader picked up the writer's verified file stamp.
    toggle_shielded_payload_byte(&store_path)?;
    refresh(&mut secondary)?;
    let read = observer.compact_blocks_in_range(zinder_core::BlockHeightRange::inclusive(
        BlockHeight::new(1),
        BlockHeight::new(SETTLED_HEIGHT),
    ));
    assert!(
        matches!(
            &read,
            Err(CanonicalStoreError::ArtifactCorrupt { reason, .. })
                if reason.contains("prev_hash disagrees with row index")
        ),
        "the secondary did not pick up the new record: {:?}",
        read.as_ref().map(Vec::len)
    );
    Ok(())
}

/// The `fs-verity` digest of `bytes`, as the kernel measures a file sealed
/// with the store's default parameters.
#[cfg(target_os = "linux")]
fn verity_pin(bytes: &[u8]) -> Result<[u8; 32], Box<dyn std::error::Error>> {
    use std::io::Write as _;

    let mut verity = fs_verity::new_dyn(fs_verity::InnerHashAlgorithm::Sha256);
    verity.write_all(bytes)?;
    Ok(verity.finalize().as_ref().try_into()?)
}

/// Makes the simulated kernel verify every file of the sealed stride under
/// the pin of its current bytes.
#[cfg(target_os = "linux")]
fn simulate_sealed_stride_verity(
    store_root: &Path,
) -> Result<Vec<crate::segment_verity::simulated::SimulatedVerity>, Box<dyn std::error::Error>> {
    let mut guards = Vec::new();
    for (kind, _) in SEGMENT_FORMATS {
        let path = sealed_segment_file(store_root, kind)?;
        guards.push(crate::segment_verity::simulated::SimulatedVerity::new(
            &fs::File::open(&path)?,
            verity_pin(&fs::read(&path)?)?,
        )?);
    }
    Ok(guards)
}

/// Inverts the middle byte of the sealed shielded file in place, keeping its
/// stamp and its simulated pin. Calling it twice restores the file.
#[cfg(target_os = "linux")]
fn toggle_shielded_payload_byte(store_root: &Path) -> TestResult {
    use std::os::unix::fs::FileExt as _;

    let shielded = sealed_segment_file(store_root, SettledSegmentKind::Shielded)?;
    let bytes = fs::read(&shielded)?;
    let index = FlippedByte::Middle.index(SettledSegmentKind::Shielded, &bytes)?;
    let byte = bytes.get(index).ok_or("segment file is empty")? ^ 0xff;
    let modified = fs::metadata(&shielded)?.modified()?;
    let file = fs::OpenOptions::new().write(true).open(&shielded)?;
    file.write_all_at(&[byte], u64::try_from(index)?)?;
    file.set_modified(modified)?;
    file.sync_all()?;
    Ok(())
}

/// Opens the store as the canonical writer does, which defers the payloads
/// of kernel-verified strides no record vouches for.
#[cfg(target_os = "linux")]
fn open_writer_sealed_store(
    store_path: &Path,
) -> Result<Result<RocksDbCanonicalStore, CanonicalStoreError>, Box<dyn std::error::Error>> {
    let activations =
        crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
    Ok(
        RocksDbCanonicalStore::open_ready_with_network_upgrade_schedule(
            store_path,
            &activations,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(REORG_WINDOW)?,
            RocksDbResourceBudget::for_local_tests(),
        ),
    )
}

#[cfg(target_os = "linux")]
fn read_sealed_stride(
    store: &RocksDbCanonicalStore,
) -> Result<Vec<CompactBlock>, CanonicalStoreError> {
    store.compact_blocks_in_range(zinder_core::BlockHeightRange::inclusive(
        BlockHeight::new(1),
        BlockHeight::new(SETTLED_HEIGHT),
    ))
}

#[cfg(target_os = "linux")]
fn logged(capture: &zinder_testkit::LogCapture, event: &str) -> bool {
    capture.any(|logged| logged.field("event") == Some(event))
}

/// The writer's admission defers a kernel-verified stride no record vouches
/// for, and the background scan starts only once the writer accepts the
/// store.
///
/// Until the scan vouches for the stride, its reads check every payload
/// digest. Afterwards they trust the kernel's verification.
#[cfg(target_os = "linux")]
#[test]
fn the_writer_scans_deferred_payloads_only_after_it_accepts_the_store() -> TestResult {
    let temporary = TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    drop(published_sealed_store(&store_path)?);
    fs::remove_file(
        store_path.join(
            crate::canonical_store::settled_segments::verification_record::SEGMENT_VERIFICATION_RECORD_FILE_NAME,
        ),
    )?;
    let shielded = sealed_segment_file(&store_path, SettledSegmentKind::Shielded)?;
    // A file sealed with native fs-verity cannot be opened for writing.
    replace_segment_file(&shielded, &fs::read(&shielded)?)?;
    let _verity = simulate_sealed_stride_verity(&store_path)?;

    let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
    let mut store = open_writer_sealed_store(&store_path)??;
    assert!(capture.any(|event| {
        event.field("event") == Some("settled_segment_admission_verified")
            && event.field("deferred") == Some("1")
    }));
    toggle_shielded_payload_byte(&store_path)?;
    let unvouched = read_sealed_stride(&store);
    assert!(
        refused_by_the_payload_digest(&unvouched),
        "a deferred stride was read past its payload digest: {:?}",
        unvouched.as_ref().map(Vec::len)
    );
    toggle_shielded_payload_byte(&store_path)?;
    assert!(
        !logged(&capture, "settled_segment_payload_verification_started"),
        "the scan started before the writer accepted the store"
    );

    store.accept_admission();
    store.accept_admission();
    store.finish_deferred_payload_scan();
    assert_eq!(
        capture
            .events()
            .iter()
            .filter(|event| {
                event.field("event") == Some("settled_segment_payload_verification_started")
            })
            .count(),
        1
    );
    assert!(capture.any(|event| {
        event.field("event") == Some("settled_segment_payload_verification_finished")
            && event.field("vouched") == Some("1")
    }));
    toggle_shielded_payload_byte(&store_path)?;
    let vouched = read_sealed_stride(&store);
    assert!(
        !refused_by_the_payload_digest(&vouched),
        "a vouched stride's read still checked its payload digest"
    );
    toggle_shielded_payload_byte(&store_path)?;
    Ok(())
}

/// Dropping the writer stops its background scan and waits for the scan's
/// last record write before `RocksDB` releases the store, so the store can
/// reopen at once.
#[cfg(target_os = "linux")]
#[test]
fn dropping_the_writer_joins_its_background_scan_before_releasing_the_store() -> TestResult {
    let temporary = TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    drop(published_sealed_store(&store_path)?);
    fs::remove_file(
        store_path.join(
            crate::canonical_store::settled_segments::verification_record::SEGMENT_VERIFICATION_RECORD_FILE_NAME,
        ),
    )?;
    let _verity = simulate_sealed_stride_verity(&store_path)?;

    let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
    let mut store = open_writer_sealed_store(&store_path)??;
    store.accept_admission();
    drop(store);
    assert!(
        logged(&capture, "settled_segment_payload_verification_finished"),
        "the store dropped before its background scan finished"
    );
    drop(open_writer_sealed_store(&store_path)??);
    Ok(())
}

/// Baseline publication records constructed settled strides.
///
/// The first writer reopen defers zero strides and skips the background
/// payload scan, while a post-build rewrite is still refused.
#[cfg(target_os = "linux")]
#[test]
fn published_store_records_constructed_segments_so_first_writer_reopen_defers_none() -> TestResult {
    let temporary = TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    drop(published_sealed_store(&store_path)?);
    let record_path = store_path.join(
        crate::canonical_store::settled_segments::verification_record::SEGMENT_VERIFICATION_RECORD_FILE_NAME,
    );
    assert!(
        record_path.is_file(),
        "baseline publication wrote no verification record"
    );

    let shielded = sealed_segment_file(&store_path, SettledSegmentKind::Shielded)?;
    let _verity = simulate_sealed_stride_verity(&store_path)?;
    let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
    let mut store = open_writer_sealed_store(&store_path)??;
    assert!(capture.any(|event| {
        event.field("event") == Some("settled_segment_admission_verified")
            && event.field("strides") == Some("1")
            && event.field("deferred") == Some("0")
    }));
    store.accept_admission();
    drop(store);
    assert!(
        !logged(&capture, "settled_segment_payload_verification_started"),
        "first writer reopen started a deferred payload scan for a freshly published store"
    );

    flip_byte(&shielded, SettledSegmentKind::Shielded, FlippedByte::Middle)?;
    assert_segment_refusal(
        open_writer_sealed_store(&store_path)?,
        "first writer reopen after rewriting a constructed shielded segment",
        (
            "settled shielded segment error",
            FlippedByte::Middle.refusal_fragment(),
        ),
    )?;
    Ok(())
}

/// A secondary that cannot read the primary's database identity vouches for
/// nothing and rereads the record on its next catch-up.
#[cfg(target_os = "linux")]
#[test]
fn a_secondary_rereads_the_record_after_failing_to_read_the_database_identity() -> TestResult {
    let temporary = TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    drop(published_sealed_store(&store_path)?);
    let shielded = sealed_segment_file(&store_path, SettledSegmentKind::Shielded)?;
    // A file sealed with native fs-verity cannot be opened for writing.
    replace_segment_file(&shielded, &fs::read(&shielded)?)?;

    let activations =
        crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
    let mut secondary = crate::RocksDbCanonicalSecondary::open_ready(
        &store_path,
        temporary.path().join("secondary"),
        &activations,
        crate::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    drop(open_ready_sealed_store(&store_path)??);

    let identity = store_path.join("IDENTITY");
    let hidden = store_path.join("IDENTITY.hidden");
    fs::rename(&identity, &hidden)?;
    let capture = zinder_testkit::LogCapture::install_for_target("zinder::store");
    secondary.try_catch_up()?;
    assert!(logged(&capture, "segment_verification_record_ignored"));
    fs::rename(&hidden, &identity)?;

    // As above, a vouched first read gets past the payload digest of this
    // in-place flip and refuses the row at wire validation.
    let _verity = crate::segment_verity::simulated::SimulatedVerity::new(
        &fs::File::open(&shielded)?,
        verity_pin(&fs::read(&shielded)?)?,
    )?;
    toggle_shielded_payload_byte(&store_path)?;
    secondary.try_catch_up()?;
    let read = secondary.compact_blocks_in_range(zinder_core::BlockHeightRange::inclusive(
        BlockHeight::new(1),
        BlockHeight::new(SETTLED_HEIGHT),
    ));
    assert!(
        matches!(
            &read,
            Err(CanonicalStoreError::ArtifactCorrupt { reason, .. })
                if reason.contains("prev_hash disagrees with row index")
        ),
        "the secondary kept the vouchers of a failed identity read: {:?}",
        read.as_ref().map(Vec::len)
    );
    Ok(())
}

fn sealed_index_family(
    store: &RocksDbCanonicalStore,
) -> Result<std::sync::Arc<rust_rocksdb::BoundColumnFamily<'_>>, Box<dyn std::error::Error>> {
    Ok(store
        .bounded_open
        .db
        .cf_handle(crate::canonical_store::rocksdb::SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
        .ok_or("settled_segment_index family is absent")?)
}

/// Asserts a refusal names the lost stride `1..=4096`, recorded by `evidence`,
/// above `indexed_through`.
fn assert_not_indexed<Admitted>(
    outcome: Result<Admitted, CanonicalStoreError>,
    label: &str,
    evidence: &Path,
    (start, end, indexed_through): (u32, u32, Option<u32>),
) -> TestResult {
    match outcome.err() {
        Some(CanonicalStoreError::SealedSegmentNotIndexed {
            path,
            start_height,
            end_height,
            indexed_through: observed_through,
        }) if path == evidence
            && start_height == BlockHeight::new(start)
            && end_height == BlockHeight::new(end)
            && observed_through == indexed_through.map(BlockHeight::new) =>
        {
            Ok(())
        }
        Some(other) => Err(format!("{label}: refused with the wrong error: {other:?}").into()),
        None => Err(format!("{label}: a store that lost its final stride was admitted").into()),
    }
}

/// Every open refuses an index that lost the stride its manifest records.
///
/// A primary, a secondary, and a read-only probe each refuse the store while
/// the manifest and segment files remain, and leave that evidence in place.
/// Restoring the row admits the store.
#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "test inspects or mutates raw RocksDB column families outside the bounded production open path"
)]
fn every_open_refuses_an_index_that_lost_its_final_sealed_stride() -> TestResult {
    let temporary = TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    let published = published_sealed_store(&store_path)?;
    let index_key = encode_block_position(BlockHeight::new(1));
    let index_row = {
        let family = sealed_index_family(&published)?;
        let row = published
            .bounded_open
            .db
            .get_cf(&family, index_key)?
            .ok_or("sealed stride 1..=4096 has no index row")?;
        published.bounded_open.db.delete_cf(&family, index_key)?;
        row
    };
    drop(published);

    let manifest = store_path.join(crate::SEGMENTS_MANIFEST_FILE_NAME);
    let manifest_bytes = fs::read(&manifest)?;
    let lost = (1, SETTLED_HEIGHT, None);
    assert_not_indexed(
        open_ready_sealed_store(&store_path)?,
        "READY admission",
        &manifest,
        lost,
    )?;
    for (kind, _) in SEGMENT_FORMATS {
        assert!(sealed_segment_file(&store_path, kind)?.is_file());
    }
    assert_eq!(fs::read(&manifest)?, manifest_bytes);

    let activations =
        crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
    assert_not_indexed(
        crate::RocksDbCanonicalSecondary::open_ready(
            &store_path,
            temporary.path().join("secondary"),
            &activations,
            crate::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
            CanonicalReorgPolicy::new(REORG_WINDOW)?,
            RocksDbResourceBudget::for_local_tests(),
        ),
        "secondary admission",
        &manifest,
        lost,
    )?;
    assert_not_indexed(
        RocksDbCanonicalStore::probe_ready_tip(
            &store_path,
            &activations,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(REORG_WINDOW)?,
            RocksDbResourceBudget::for_local_tests(),
            false,
        ),
        "read-only probe",
        &manifest,
        lost,
    )?;

    let raw = rust_rocksdb::DB::open_cf(
        &rust_rocksdb::Options::default(),
        &store_path,
        rust_rocksdb::DB::list_cf(&rust_rocksdb::Options::default(), &store_path)?,
    )?;
    raw.put_cf(
        &raw.cf_handle(crate::canonical_store::rocksdb::SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)
            .ok_or("settled_segment_index family is absent")?,
        index_key,
        index_row,
    )?;
    drop(raw);
    drop(open_ready_sealed_store(&store_path)??);
    Ok(())
}

/// Cold checkpoint admission refuses a segment file its index omits.
///
/// No writer could have promoted a file still awaiting its index row. A file
/// that is not named like a segment is left alone.
#[test]
fn cold_checkpoint_admission_refuses_a_segment_file_its_index_omits() -> TestResult {
    let temporary = TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    let checkpoint_path = temporary.path().join("checkpoint");
    let mut published = published_sealed_store(&store_path)?;
    let admission = published.create_owner_checkpoint_physical(&checkpoint_path)?;
    drop(published);

    let unrelated = sealed_segment_file(&checkpoint_path, SettledSegmentKind::Shielded)?
        .with_file_name("operator-notes.txt");
    fs::write(&unrelated, b"not a segment")?;
    for (kind, _) in SEGMENT_FORMATS {
        let stray = segment_file_path(
            &checkpoint_path,
            kind,
            BlockHeight::new(SETTLED_HEIGHT + 1),
            BlockHeight::new(2 * SETTLED_HEIGHT),
        )?;
        fs::write(&stray, b"unindexed stride")?;
        assert_not_indexed(
            RocksDbCanonicalStore::cold_admit_owner_checkpoint(
                &checkpoint_path,
                &admission,
                RocksDbResourceBudget::for_local_tests(),
            ),
            &format!("cold checkpoint admission with an unindexed {kind:?} file"),
            &stray,
            (SETTLED_HEIGHT + 1, 2 * SETTLED_HEIGHT, Some(SETTLED_HEIGHT)),
        )?;
        fs::remove_file(&stray)?;
    }
    RocksDbCanonicalStore::cold_admit_owner_checkpoint(
        &checkpoint_path,
        &admission,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    Ok(())
}
