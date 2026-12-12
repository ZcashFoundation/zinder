//! Store-level tamper checks for every settled segment file format.
//!
//! One byte of a sealed `ZSHRNG02`, `ZSTSUP01`, or `ZSBLKB01` file is flipped in a
//! built store. Cold certification, READY admission, and cold checkpoint
//! admission must each refuse the store with a typed settled-segment error, and
//! must admit it again once the original bytes are restored. A secondary reading
//! a kernel-verified file whose payload disagrees with its index must refuse the
//! row by its payload digest unless the primary's verification record vouches
//! for that file.

use std::io;

use super::*;
use crate::canonical_store::settled_segments::layout::{SettledSegmentKind, segment_file_path};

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
    replace_file(path, &tampered)?;
    Ok(original)
}

fn replace_file(path: &Path, bytes: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
    let replacement = path.with_extension("replacement");
    fs::write(&replacement, bytes)?;
    fs::rename(&replacement, path)?;
    Ok(())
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
            replace_file(&checkpoint_segment, &original)?;

            let primary_segment = sealed_segment_file(&store_path, kind)?;
            let original = flip_byte(&primary_segment, kind, position)?;
            assert_segment_refusal(
                open_ready_sealed_store(&store_path)?,
                &format!("READY admission of a {label}"),
                expected,
            )?;
            replace_file(&primary_segment, &original)?;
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

#[cfg(unix)]
#[test]
fn migration_links_sealed_segments_and_preserves_rollback() -> TestResult {
    use crate::{RocksDbMigration, canonical_store::migration::test_migration};
    use std::os::unix::fs::MetadataExt as _;
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_sealed_store(&root)?);
    let alias = temp.path().join("alias");
    std::os::unix::fs::symlink(&root, &alias)?;
    RocksDbCanonicalStore::migrate(&alias, Network::ZcashTestnet, RocksDbMigration::Verify)?;
    test_migration(&alias, RocksDbMigration::Apply)?;
    let target = RocksDbCanonicalStore::active_path(&root)?;
    for (kind, _) in SEGMENT_FORMATS {
        assert_eq!(
            sealed_segment_file(&root, kind)?.metadata()?.ino(),
            sealed_segment_file(&target, kind)?.metadata()?.ino()
        );
    }
    test_migration(&alias, RocksDbMigration::Prune)?;
    assert!(alias.is_symlink());
    assert!(!root.join("CURRENT").exists());
    test_migration(&alias, RocksDbMigration::Verify)?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn migration_refuses_a_changed_settled_nonce_in_the_unpublished_sibling() -> TestResult {
    use crate::{
        RocksDbMigration, RocksDbOpenRole,
        canonical_store::{
            block_load::encode_block_header, migration::test_migration,
            reader::decode_block_header, rocksdb::canonical_column_family_descriptors,
        },
        generation, open_bounded_rocksdb,
    };
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    let before = published_sealed_store(&root)?.ready_evidence();
    process_crash::run_crash_child(
        "canonical_store::builder::tests::migration::migration_crash_child",
        &root,
        "migration.verify",
    )?;
    let selected = generation::ActiveSet::read(&root)?;
    let target = generation::path(&root, selected.migration.ok_or("no staged sibling")?.target)?;
    {
        let sibling = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path: &target },
            RocksDbResourceBudget::for_local_tests(),
            canonical_column_family_descriptors,
        )?;
        let db = &sibling.db;
        let family = db
            .cf_handle(BLOCK_HEADER_COLUMN_FAMILY)
            .ok_or("missing header family")?;
        let height = BlockHeight::new(2);
        let key = encode_block_position(height);
        let bytes = db.get_cf(&family, key)?.ok_or("missing settled header")?;
        let mut header = decode_block_header(height, &bytes)?;
        // Keep the stored hashes and parent links intact so only the digest changes.
        header.nonce[0] ^= 1;
        db.put_cf(&family, key, encode_block_header(&header))?;
    }
    let failure = test_migration(&root, RocksDbMigration::Apply)
        .err()
        .ok_or("published a damaged sibling")?;
    assert!(
        matches!(
            &failure,
            CanonicalStoreError::BlockReplaySequenceInvalid { reason }
                if reason.contains("sequence digest does not match READY")
        ),
        "{failure}"
    );
    assert!(generation::ActiveSet::read(&root)? == selected);
    assert!(target.join("CURRENT").is_file());
    test_migration(&root, RocksDbMigration::Abort)?;
    assert!(!target.try_exists()?);
    assert_eq!(RocksDbCanonicalStore::active_path(&root)?, root);
    RocksDbCanonicalStore::migrate(&root, Network::ZcashTestnet, RocksDbMigration::Verify)?;
    assert_eq!(open_ready_sealed_store(&root)??.ready_evidence(), before);
    Ok(())
}

#[test]
fn migration_will_not_prune_after_a_settled_header_changes() -> TestResult {
    use crate::{RocksDbMigration, canonical_store::migration::test_migration};
    let temp = TempDir::new()?;
    let root = temp.path().join("canonical");
    drop(published_sealed_store(&root)?);
    test_migration(&root, RocksDbMigration::Apply)?;
    let store = open_ready_sealed_store(&root)??;
    let db = &store.bounded_open.db;
    let family = db
        .cf_handle(BLOCK_HEADER_COLUMN_FAMILY)
        .ok_or("missing header family")?;
    let key = encode_block_position(BlockHeight::new(2));
    let mut header = db.get_cf(&family, key)?.ok_or("missing settled header")?;
    header[0] ^= 1;
    db.put_cf(&family, key, header)?;
    drop(family);
    drop(store);
    assert!(test_migration(&root, RocksDbMigration::Verify).is_err());
    assert!(test_migration(&root, RocksDbMigration::Prune).is_err());
    assert_eq!(
        test_migration(&root, RocksDbMigration::Status)?.retained_generations,
        1
    );
    assert!(root.join("CURRENT").is_file());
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
        replace_file(&segment, &fs::read(&segment)?)?;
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
) -> Result<Result<Vec<CompactBlockArtifact>, CanonicalStoreError>, Box<dyn std::error::Error>> {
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
fn refused_by_the_payload_digest(
    outcome: &Result<Vec<CompactBlockArtifact>, CanonicalStoreError>,
) -> bool {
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
    replace_file(&shielded, &original)?;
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
            "version-1",
            Some(edited_record(&record, "version", 1.into())?),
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
    replace_file(&shielded, &fs::read(&shielded)?)?;
    let _replaced_verity = SimulatedVerity::new(&fs::File::open(&shielded)?, pin)?;
    let replaced = first_secondary_read(&store_path, temporary.path().join("replaced"))?;
    assert!(
        refused_by_the_payload_digest(&replaced),
        "a secondary vouched for a replaced file: {:?}",
        replaced.as_ref().map(Vec::len)
    );
    Ok(())
}
