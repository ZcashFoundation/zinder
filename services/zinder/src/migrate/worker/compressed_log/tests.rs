//! The leading-record walk, on hand-built blocks and on logs a real
//! `RocksDB` writer leaves.

use std::{
    fs,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
};

use rust_rocksdb::{DB, DBCompressionType, Options};
use rustix::fs::{CWD, FileType, Mode, mknodat};

use super::{
    BLOCK_BYTES, HEADER_BYTES, Lead, LogRefusal, RECYCLABLE_HEADER_BYTES, is_log_name, lead,
    refuse_compressed_logs,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// A physical record with a 7-byte header; the checksum is not read.
fn record(kind: u8, payload: &[u8]) -> Vec<u8> {
    let length = u16::try_from(payload.len())
        .unwrap_or(u16::MAX)
        .to_le_bytes();
    let mut bytes = vec![0, 0, 0, 0, length[0], length[1], kind];
    bytes.extend_from_slice(payload);
    bytes
}

/// A physical record with the 11-byte recyclable header.
fn recyclable(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = record(kind, payload);
    let log_number = 7_u32.to_le_bytes();
    bytes.splice(7..7, log_number);
    bytes
}

/// Skipped timestamp-size records that fill exactly `bytes`, which must be
/// zero or at least one header.
fn skipped(bytes: usize) -> Vec<u8> {
    let mut filler = Vec::with_capacity(bytes);
    while bytes - filler.len() > 2 * HEADER_BYTES + 1000 {
        filler.extend(record(10, &[0; 1000]));
    }
    if bytes > filler.len() {
        filler.extend(record(10, &vec![0; bytes - filler.len() - HEADER_BYTES]));
    }
    filler
}

const ZSTD: [u8; 4] = [7, 0, 0, 0];

#[test]
fn a_marker_before_any_data_is_compressed() {
    assert_eq!(lead(&record(9, &ZSTD), false), Lead::Compressed);
    let after_skipped = [
        record(10, &[0; 6]),
        record(130, &[0; 20]),
        recyclable(11, &[0; 6]),
        recyclable(131, &[0; 20]),
        record(200, &[1, 2, 3]),
        record(9, &ZSTD),
    ]
    .concat();
    assert_eq!(lead(&after_skipped, true), Lead::Compressed);
}

#[test]
fn a_complete_full_record_first_is_plain() {
    let legacy = [record(1, &[0; 12]), record(9, &ZSTD)].concat();
    assert_eq!(lead(&legacy, true), Lead::Plain);
    let recycled = [recyclable(5, &[0; 12]), record(9, &ZSTD)].concat();
    assert_eq!(lead(&recycled, true), Lead::Plain);
    // A legacy record needs only 7 bytes, even at the end of the block.
    let at_end = [skipped(BLOCK_BYTES - HEADER_BYTES), record(1, &[])].concat();
    assert_eq!(lead(&at_end, true), Lead::Plain);
    assert_eq!(lead(&[], false), Lead::Plain);
    assert_eq!(lead(&[0, 0, 0], false), Lead::Plain);
}

/// The reader drops 7 to 10 bytes that start a recyclable header as the
/// block's trailer, so they are not a data record.
#[test]
fn a_recyclable_record_needs_its_whole_header() {
    for remainder in HEADER_BYTES..RECYCLABLE_HEADER_BYTES {
        let mut block = skipped(BLOCK_BYTES - remainder);
        block.extend(recyclable(5, &[0; 20]).get(..remainder).unwrap_or_default());
        assert_eq!(block.len(), BLOCK_BYTES);
        assert_eq!(lead(&block, true), Lead::Unclassified, "{remainder} bytes");
        assert_eq!(lead(&block, false), Lead::Plain, "{remainder} bytes");
    }
    let torn = recyclable(5, &[0; 20]);
    assert_eq!(lead(torn.get(..9).unwrap_or_default(), false), Lead::Plain);
}

/// The uncompressed writer extends a first fragment to the end of the
/// block, so the record completes in a later block.
#[test]
fn a_first_fragment_that_fills_the_block_is_plain() {
    assert_eq!(
        lead(&record(2, &vec![0; BLOCK_BYTES - HEADER_BYTES]), true),
        Lead::Plain
    );
    assert_eq!(
        lead(
            &recyclable(6, &vec![0; BLOCK_BYTES - RECYCLABLE_HEADER_BYTES]),
            true
        ),
        Lead::Plain
    );
    let after_skipped = [
        skipped(100),
        record(2, &vec![0; BLOCK_BYTES - 100 - HEADER_BYTES]),
    ]
    .concat();
    assert_eq!(lead(&after_skipped, true), Lead::Plain);
    // Fewer bytes than a header after it are the block's trailer.
    for trailer in 1..HEADER_BYTES {
        let mut block = record(2, &vec![0; BLOCK_BYTES - HEADER_BYTES - trailer]);
        block.resize(BLOCK_BYTES, 0);
        assert_eq!(lead(&block, true), Lead::Plain, "{trailer} bytes");
    }
}

/// No uncompressed writer leaves room for a marker after a first fragment.
#[test]
fn a_first_fragment_with_room_for_a_header_is_unclassified() {
    for first in [
        record(2, &vec![0; BLOCK_BYTES - 2 * HEADER_BYTES]),
        recyclable(
            6,
            &vec![0; BLOCK_BYTES - RECYCLABLE_HEADER_BYTES - HEADER_BYTES],
        ),
    ] {
        let mut block = first.clone();
        block.resize(BLOCK_BYTES, 0);
        assert_eq!(lead(&block, true), Lead::Unclassified);
        let hidden = [first, record(9, &[])].concat();
        assert_eq!(lead(&hidden, true), Lead::Unclassified);
    }
    let marker_after = [record(2, &[0; 12]), record(9, &ZSTD), record(4, &[0; 12])].concat();
    assert_eq!(lead(&marker_after, false), Lead::Unclassified);
}

#[test]
fn a_middle_or_last_fragment_first_is_unclassified() {
    for kind in [3, 4] {
        assert_eq!(lead(&record(kind, &[0; 12]), false), Lead::Unclassified);
    }
    for kind in [7, 8] {
        assert_eq!(lead(&recyclable(kind, &[0; 12]), false), Lead::Unclassified);
    }
}

#[test]
fn a_block_without_data_is_plain_only_at_the_end_of_the_log() {
    let empty_preallocated = record(0, &[]);
    assert_eq!(lead(&empty_preallocated, false), Lead::Plain);
    assert_eq!(lead(&empty_preallocated, true), Lead::Unclassified);
    // Skipped records that fill the block leave only a trailer.
    let mut filled = Vec::new();
    while filled.len() + 7 + 1000 <= BLOCK_BYTES {
        filled.extend(record(10, &[0; 1000]));
    }
    filled.resize(BLOCK_BYTES, 0);
    assert_eq!(lead(&filled, true), Lead::Unclassified);
    assert_eq!(lead(&filled, false), Lead::Plain);
    // A record cut short by the end of the log is a torn tail.
    for kind in [1, 2, 10] {
        let torn = record(kind, &[0; 100]);
        assert_eq!(lead(torn.get(..50).unwrap_or_default(), false), Lead::Plain);
        assert_eq!(
            lead(torn.get(..50).unwrap_or_default(), true),
            Lead::Unclassified
        );
    }
}

#[test]
fn an_unknown_type_is_unclassified() {
    assert_eq!(lead(&record(12, &[0; 4]), false), Lead::Unclassified);
    assert_eq!(lead(&record(0, &[0; 4]), false), Lead::Unclassified);
}

#[test]
fn only_rocksdb_log_names_are_read() {
    assert!(is_log_name("000012.log"));
    assert!(is_log_name("1.log"));
    for name in [
        ".log",
        "a12.log",
        "000012.log.bak",
        "LOG",
        "MANIFEST-000005",
        "000012.sst",
    ] {
        assert!(!is_log_name(name), "{name}");
    }
}

fn store_with(wal_compression: DBCompressionType, store: &Path) -> TestResult {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.set_wal_compression_type(wal_compression);
    let db = DB::open(&options, store)?;
    db.put(b"migration_journal", [1; 64])?;
    drop(db);
    Ok(())
}

/// The one non-empty log a closed writer left in `store`, with the type of
/// its first record and its first block.
fn only_log(store: &Path) -> Result<(u8, Vec<u8>, bool), Box<dyn std::error::Error>> {
    let mut logs = Vec::new();
    for entry in fs::read_dir(store)? {
        let path: PathBuf = entry?.path();
        let named = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(is_log_name);
        if named && fs::metadata(&path)?.len() > 0 {
            logs.push(fs::read(&path)?);
        }
    }
    let [mut contents] = <[Vec<u8>; 1]>::try_from(logs)
        .map_err(|logs| format!("expected one non-empty log, found {}", logs.len()))?;
    let kind = *contents.get(6).ok_or("the log has no header")?;
    let continues = contents.len() > BLOCK_BYTES;
    contents.truncate(BLOCK_BYTES);
    Ok((kind, contents, continues))
}

/// Logs that a real writer spreads over many blocks, as large batches and
/// many small writes do, read as uncompressed.
#[test]
fn real_multi_block_uncompressed_logs_are_plain() -> TestResult {
    let directory = tempfile::tempdir()?;
    for (recycled, first_kind) in [(false, 2), (true, 6)] {
        let store = directory.path().join(format!("large-{recycled}"));
        let mut options = Options::default();
        options.create_if_missing(true);
        if recycled {
            options.set_recycle_log_file_num(1);
        }
        let db = DB::open(&options, &store)?;
        db.put(b"large", vec![7; 5 * BLOCK_BYTES])?;
        for index in 0_u32..200 {
            db.put(index.to_be_bytes(), [1; 1000])?;
        }
        drop(db);
        let (kind, block, continues) = only_log(&store)?;
        assert_eq!(kind, first_kind, "recycled: {recycled}");
        assert!(continues, "recycled: {recycled}");
        assert_eq!(lead(&block, continues), Lead::Plain, "recycled: {recycled}");
        refuse_compressed_logs(&store)?;
    }
    let small = directory.path().join("small");
    let mut options = Options::default();
    options.create_if_missing(true);
    let db = DB::open(&options, &small)?;
    for index in 0_u32..200 {
        db.put(index.to_be_bytes(), [1; 1000])?;
    }
    drop(db);
    let (kind, block, continues) = only_log(&small)?;
    assert_eq!(kind, 1);
    assert!(continues);
    assert_eq!(lead(&block, continues), Lead::Plain);
    refuse_compressed_logs(&small)?;
    Ok(())
}

#[test]
fn a_real_compressed_multi_block_log_is_compressed() -> TestResult {
    let directory = tempfile::tempdir()?;
    let mut options = Options::default();
    options.create_if_missing(true);
    options.set_wal_compression_type(DBCompressionType::Zstd);
    let db = DB::open(&options, directory.path())?;
    let incompressible: Vec<u8> = (0..5 * BLOCK_BYTES)
        .map(|index| u8::try_from(index * 7919 % 251).unwrap_or_default())
        .collect();
    db.put(b"large", incompressible)?;
    drop(db);
    let (kind, block, continues) = only_log(directory.path())?;
    assert_eq!(kind, 9);
    assert_eq!(lead(&block, continues), Lead::Compressed);
    Ok(())
}

#[test]
fn a_real_compressed_log_is_refused_and_a_plain_one_is_not() -> TestResult {
    let directory = tempfile::tempdir()?;
    let plain = directory.path().join("plain");
    store_with(DBCompressionType::None, &plain)?;
    refuse_compressed_logs(&plain)?;
    let compressed = directory.path().join("compressed");
    store_with(DBCompressionType::Zstd, &compressed)?;
    let outcome = refuse_compressed_logs(&compressed);
    assert!(
        matches!(&outcome, Err(LogRefusal::Compressed(name)) if is_log_name(name)),
        "{outcome:?}"
    );
    Ok(())
}

#[test]
fn logs_are_read_through_links_and_must_be_regular_files() -> TestResult {
    let directory = tempfile::tempdir()?;
    refuse_compressed_logs(&directory.path().join("missing"))?;
    let store = directory.path().join("store");
    fs::create_dir(&store)?;
    fs::write(store.join("MANIFEST-000001"), record(9, &ZSTD))?;
    fs::write(store.join("000001.log.old"), record(9, &ZSTD))?;
    symlink(directory.path().join("gone"), store.join("000002.log"))?;
    refuse_compressed_logs(&store)?;

    let target = directory.path().join("elsewhere");
    fs::write(&target, record(9, &ZSTD))?;
    symlink(&target, store.join("000003.log"))?;
    let outcome = refuse_compressed_logs(&store);
    assert!(
        matches!(&outcome, Err(LogRefusal::Compressed(name)) if name == "000003.log"),
        "{outcome:?}"
    );
    fs::remove_file(store.join("000003.log"))?;

    // A FIFO would block an ordinary read; it is refused without one.
    mknodat(
        CWD,
        store.join("000004.log"),
        FileType::Fifo,
        Mode::RUSR | Mode::WUSR,
        0,
    )?;
    let outcome = refuse_compressed_logs(&store);
    assert!(
        matches!(&outcome, Err(LogRefusal::NotRegular(name)) if name == "000004.log"),
        "{outcome:?}"
    );
    Ok(())
}
