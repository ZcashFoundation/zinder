//! The location guards of the public probe entry points that `RocksDB` reads
//! a store through outside an observation: [`RocksDbSchemaProbe::open`] and
//! [`rocksdb_column_families`].
//!
//! The manifest checks of the public open are covered beside the probe, in
//! its `manifest_tests`.
//!
//! Every call runs on its own thread with a ten-second bound, so a regression
//! to a blocking open of a FIFO fails instead of hanging, and counts the real
//! column-family listings that thread made. The guards exist only on Unix,
//! so these tests run there.

use std::{
    collections::BTreeMap,
    io::ErrorKind,
    os::unix::fs::{FileTypeExt, symlink},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use rust_rocksdb::{DB, Options};
use tempfile::TempDir;

use crate::{
    kv::column_family_listings,
    rocksdb_schema_probe::{RocksDbSchemaProbe, RocksDbSchemaProbeError, rocksdb_column_families},
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const ROWS: &str = "rows";

/// What one guarded entry point returned: the families it listed, and how
/// many real listings its thread made.
type Bounded = (Result<Vec<String>, RocksDbSchemaProbeError>, u64);

/// One entry's recorded state, and a regular file's mtime.
type EntryState = (Vec<u8>, Option<SystemTime>);

/// The public entry points, each reduced to the families it saw.
#[derive(Clone, Copy, Debug)]
enum Entry {
    Open,
    List,
}

impl Entry {
    fn call(self, path: &Path) -> Result<Vec<String>, RocksDbSchemaProbeError> {
        match self {
            Self::Open => RocksDbSchemaProbe::open(path, &[ROWS]).map(|probe| {
                probe
                    .column_families()
                    .map_or_else(Vec::new, <[String]>::to_vec)
            }),
            Self::List => rocksdb_column_families(path),
        }
    }
}

/// Calls `entry` on `path` on its own thread and requires an answer within
/// ten seconds, and that nothing under `path`'s parent changed, so no
/// directory was created either.
fn bounded(entry: Entry, path: &Path) -> TestResult<Bounded> {
    bounded_within(entry, path.parent().ok_or("no parent")?, path)
}

/// [`bounded`], requiring that nothing under `watched` changed.
fn bounded_within(entry: Entry, watched: &Path, path: &Path) -> TestResult<Bounded> {
    let before = snapshot(watched)?;
    let (sender, receiver) = std::sync::mpsc::channel();
    let probe_path = path.to_path_buf();
    std::thread::spawn(move || {
        let listings = column_family_listings();
        let outcome = entry.call(&probe_path);
        // The receiver is gone only when the test already failed.
        let _ignored = sender.send((outcome, column_family_listings() - listings));
    });
    let outcome = receiver
        .recv_timeout(Duration::from_secs(10))
        .map_err(|_| format!("{entry:?} of {} blocked", path.display()))?;
    assert_eq!(
        snapshot(watched)?,
        before,
        "{entry:?} changed {}",
        path.display()
    );
    Ok(outcome)
}

/// Requires a permanent invalid-data refusal naming `failed`, made before
/// any listing.
fn assert_refused(outcome: Bounded, failed: &Path, case: &str) {
    let (outcome, listings) = outcome;
    assert!(
        matches!(&outcome, Err(RocksDbSchemaProbeError::PathUnavailable { path, source })
            if path == failed && source.kind() == ErrorKind::InvalidData),
        "{case}: {outcome:?}"
    );
    if let Err(error) = &outcome {
        assert!(!error.is_transient_read_failure(), "{case}: {error:?}");
    }
    assert_eq!(listings, 0, "{case}: the engine listed a refused location");
}

/// Requires the engine's own read error after exactly one listing.
fn assert_engine_error(outcome: Bounded, case: &str) {
    let (outcome, listings) = outcome;
    assert!(
        matches!(&outcome, Err(RocksDbSchemaProbeError::RocksDb { .. })),
        "{case}: {outcome:?}"
    );
    assert_eq!(listings, 1, "{case}");
}

/// Requires a transient not-found path error naming `failed`, made before
/// any listing.
fn assert_transient_not_found(outcome: Bounded, failed: &Path, case: &str) {
    let (outcome, listings) = outcome;
    assert!(
        matches!(&outcome, Err(RocksDbSchemaProbeError::PathUnavailable { path, source })
            if path == failed && source.kind() == ErrorKind::NotFound),
        "{case}: {outcome:?}"
    );
    if let Err(error) = &outcome {
        assert!(error.is_transient_read_failure(), "{case}: {error:?}");
    }
    assert_eq!(listings, 0, "{case}: the engine listed a dangling location");
}

/// Every entry under `path`, by kind: a regular file's bytes and mtime, a
/// link's target, or the file type of anything else. A FIFO is never opened.
fn snapshot(path: &Path) -> TestResult<BTreeMap<PathBuf, EntryState>> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![path.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory)? {
            let entry = entry?;
            // `DirEntry::metadata` does not follow a symbolic link.
            let metadata = entry.metadata()?;
            let state = if metadata.is_dir() {
                pending.push(entry.path());
                (b"directory".to_vec(), None)
            } else if metadata.is_symlink() {
                let target = std::fs::read_link(entry.path())?;
                (target.as_os_str().as_encoded_bytes().to_vec(), None)
            } else if metadata.is_file() {
                (std::fs::read(entry.path())?, Some(metadata.modified()?))
            } else {
                (format!("{:?}", metadata.file_type()).into_bytes(), None)
            };
            entries.insert(entry.path(), state);
        }
    }
    Ok(entries)
}

/// Makes a FIFO at `path`, failing the test when `mkfifo` cannot, so no FIFO
/// case is skipped.
fn make_fifo(path: &Path) -> TestResult {
    let status = std::process::Command::new("mkfifo").arg(path).status()?;
    if !status.success() {
        return Err(format!("mkfifo {} failed: {status}", path.display()).into());
    }
    if !std::fs::symlink_metadata(path)?.file_type().is_fifo() {
        return Err(format!("mkfifo made no FIFO at {}", path.display()).into());
    }
    Ok(())
}

/// Creates a closed store at `path` with `default` and `rows`, whose last
/// write is only in its write-ahead log, and returns its manifest.
fn seed(path: &Path) -> TestResult<PathBuf> {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    let db = DB::open_cf(&options, path, [ROWS])?;
    db.put(b"flushed", b"1")?;
    db.flush()?;
    db.put(b"logged", b"1")?;
    drop(db);
    let current = std::fs::read_to_string(path.join("CURRENT"))?;
    Ok(path.join(current.trim_end()))
}

fn families() -> Vec<String> {
    vec!["default".to_owned(), ROWS.to_owned()]
}

#[test]
fn public_entries_refuse_special_current_and_manifest_before_the_engine() -> TestResult {
    let temporary = TempDir::new()?;
    let elsewhere = temporary.path().join("elsewhere");
    std::fs::create_dir(&elsewhere)?;
    for entry in [Entry::Open, Entry::List] {
        let case = |name: &str| temporary.path().join(format!("{entry:?}-{name}"));

        // A FIFO `CURRENT` beside the store's files, directly or linked.
        let path = case("fifo-current");
        seed(&path)?;
        std::fs::remove_file(path.join("CURRENT"))?;
        make_fifo(&path.join("CURRENT"))?;
        assert_refused(
            bounded(entry, &path)?,
            &path.join("CURRENT"),
            "fifo CURRENT",
        );

        let path = case("linked-fifo-current");
        seed(&path)?;
        std::fs::remove_file(path.join("CURRENT"))?;
        let fifo = elsewhere.join(format!("{entry:?}-current"));
        make_fifo(&fifo)?;
        symlink(&fifo, path.join("CURRENT"))?;
        assert_refused(
            bounded(entry, &path)?,
            &path.join("CURRENT"),
            "linked CURRENT",
        );

        // An observation calls this directory unrecognized, but the engine
        // would still open its `CURRENT`.
        let path = case("lone-fifo-current");
        std::fs::create_dir(&path)?;
        make_fifo(&path.join("CURRENT"))?;
        assert_refused(
            bounded(entry, &path)?,
            &path.join("CURRENT"),
            "lone CURRENT",
        );

        // A manifest that is a FIFO, a link to one, or a directory.
        for (name, linked, directory) in [
            ("fifo-manifest", false, false),
            ("linked-fifo-manifest", true, false),
            ("directory-manifest", false, true),
        ] {
            let path = case(name);
            let manifest = seed(&path)?;
            std::fs::remove_file(&manifest)?;
            if directory {
                std::fs::create_dir(&manifest)?;
            } else if linked {
                let fifo = elsewhere.join(format!("{entry:?}-{name}"));
                make_fifo(&fifo)?;
                symlink(&fifo, &manifest)?;
            } else {
                make_fifo(&manifest)?;
            }
            assert_refused(bounded(entry, &path)?, &manifest, name);
        }
    }
    Ok(())
}

#[test]
fn the_public_open_refuses_special_logs_that_a_listing_never_replays() -> TestResult {
    let temporary = TempDir::new()?;
    let elsewhere = temporary.path().join("elsewhere");
    std::fs::create_dir(&elsewhere)?;
    for (case, name, linked) in [
        ("direct", "999999.log", false),
        ("linked", "999999.log", true),
        ("leading-zeros", "0000000000000000000000999999.log", false),
    ] {
        let path = temporary.path().join(case);
        seed(&path)?;
        let log = path.join(name);
        if linked {
            let fifo = elsewhere.join(case);
            make_fifo(&fifo)?;
            symlink(&fifo, &log)?;
        } else {
            make_fifo(&log)?;
        }
        assert_refused(bounded(Entry::Open, &path)?, &log, case);
        // Listing reads only `CURRENT` and the manifest, so the log is not
        // its concern and it makes one explicit listing.
        let (listed, listings) = bounded(Entry::List, &path)?;
        assert_eq!(listed?, families(), "{case}");
        assert_eq!(listings, 1, "{case}");
    }

    let path = temporary.path().join("directory-log");
    seed(&path)?;
    std::fs::create_dir(path.join("999999.log"))?;
    assert_refused(
        bounded(Entry::Open, &path)?,
        &path.join("999999.log"),
        "directory log",
    );

    // Names the open never replays as a live log are not checked.
    let path = temporary.path().join("unrelated");
    seed(&path)?;
    std::fs::create_dir(path.join("archive"))?;
    for unrelated in [
        "archive/999999.log",
        "99999999999999999999999.log",
        "999999.log.tmp",
        ".log",
    ] {
        make_fifo(&path.join(unrelated))?;
    }
    for entry in [Entry::Open, Entry::List] {
        let (listed, listings) = bounded(entry, &path)?;
        assert_eq!(listed?, families(), "{entry:?}");
        assert_eq!(listings, 1, "{entry:?}");
    }
    Ok(())
}

#[test]
fn the_public_open_refuses_special_tables_and_identity_that_a_listing_never_reads() -> TestResult {
    let temporary = TempDir::new()?;
    let elsewhere = temporary.path().join("elsewhere");
    std::fs::create_dir(&elsewhere)?;
    for (case, kind) in [
        ("table", "fifo"),
        ("linked-table", "linked-fifo"),
        ("leveldb-table", "fifo"),
        ("blob", "fifo"),
        ("table-directory", "directory"),
        ("identity", "fifo"),
        ("linked-identity", "linked-fifo"),
    ] {
        let path = temporary.path().join(case);
        seed(&path)?;
        let table = std::fs::read_dir(&path)?
            .filter_map(Result::ok)
            .map(|found| found.path())
            .find(|found| {
                found
                    .extension()
                    .is_some_and(|extension| extension == "sst")
            })
            .ok_or("the seeded store has no table")?;
        let special = match case {
            "table" | "linked-table" => {
                std::fs::remove_file(&table)?;
                table
            }
            "leveldb-table" => {
                std::fs::remove_file(&table)?;
                table.with_extension("ldb")
            }
            "blob" => path.join("000999.blob"),
            "table-directory" => path.join("000999.sst"),
            _ => {
                std::fs::remove_file(path.join("IDENTITY"))?;
                path.join("IDENTITY")
            }
        };
        match kind {
            "directory" => std::fs::create_dir(&special)?,
            "linked-fifo" => {
                let fifo = elsewhere.join(case);
                make_fifo(&fifo)?;
                symlink(&fifo, &special)?;
            }
            _ => make_fifo(&special)?,
        }
        assert_refused(bounded(Entry::Open, &path)?, &special, case);
        // Listing reads only `CURRENT` and the manifest, so the file is not
        // its concern and it makes one explicit listing.
        let (listed, listings) = bounded(Entry::List, &path)?;
        assert_eq!(listed?, families(), "{case}");
        assert_eq!(listings, 1, "{case}");
    }
    Ok(())
}

#[test]
fn public_entries_keep_their_engine_errors_and_live_logs() -> TestResult {
    let temporary = TempDir::new()?;
    for entry in [Entry::Open, Entry::List] {
        let case = |name: &str| temporary.path().join(format!("{entry:?}-{name}"));

        // A missing path, an empty directory, and a directory with no
        // `RocksDB` file go to the listing, which fails and creates nothing.
        let missing = case("missing");
        assert_engine_error(bounded(entry, &missing)?, "missing");
        assert!(!missing.exists(), "{entry:?} created {}", missing.display());
        let empty = case("empty");
        std::fs::create_dir(&empty)?;
        assert_engine_error(bounded(entry, &empty)?, "empty");
        let other = case("other");
        std::fs::create_dir(&other)?;
        std::fs::write(other.join("notes.txt"), b"not a store")?;
        assert_engine_error(bounded(entry, &other)?, "other");

        // A manifest that `CURRENT` names but a live writer deleted is a
        // transient engine error, not a refusal.
        let path = case("rotated-manifest");
        let manifest = seed(&path)?;
        std::fs::remove_file(&manifest)?;
        let (outcome, listings) = bounded(entry, &path)?;
        let Err(error) = outcome else {
            return Err(format!("{entry:?}: a missing manifest must not list").into());
        };
        assert!(error.is_transient_read_failure(), "{entry:?}: {error:?}");
        assert_eq!(listings, 0, "{entry:?}");

        // A regular log moved elsewhere and linked back is read through the
        // link.
        let path = case("linked-log");
        seed(&path)?;
        let log = std::fs::read_dir(&path)?
            .filter_map(Result::ok)
            .map(|found| found.path())
            .find(|found| {
                found
                    .extension()
                    .is_some_and(|extension| extension == "log")
            })
            .ok_or("the seeded store has no log")?;
        let moved = temporary.path().join(format!("{entry:?}-moved.log"));
        std::fs::rename(&log, &moved)?;
        symlink(&moved, &log)?;
        let (listed, listings) = bounded(entry, &path)?;
        assert_eq!(listed?, families(), "{entry:?}");
        assert_eq!(listings, 1, "{entry:?}");
    }

    // A dangling log link is left to the open, which reports it as
    // transient.
    let path = temporary.path().join("dangling-log");
    seed(&path)?;
    symlink(temporary.path().join("gone"), path.join("999999.log"))?;
    let (outcome, listings) = bounded(Entry::Open, &path)?;
    let Err(error) = outcome else {
        return Err("a dangling log must not open".into());
    };
    assert!(
        matches!(&error, RocksDbSchemaProbeError::RocksDb { .. }),
        "{error:?}"
    );
    assert!(error.is_transient_read_failure(), "{error:?}");
    assert_eq!(listings, 1);

    // Beside a live writer, whose log rotates as it flushes, the open reads
    // the store each time.
    let path = temporary.path().join("live");
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    let writer = DB::open_cf(&options, &path, [ROWS])?;
    for round in 0..3_u8 {
        writer.put([round], b"1")?;
        let probe = RocksDbSchemaProbe::open(&path, &[ROWS])?;
        assert_eq!(probe.column_families(), Some(families().as_slice()));
        writer.flush()?;
    }
    drop(writer);
    Ok(())
}

/// A direct listing or open judges a missing or special `CURRENT` without
/// scanning the directory for numbered files.
///
/// Numbered files beside such a `CURRENT`, even dangling links, never change
/// the outcome: the engine's permanent error for a missing
/// `CURRENT`, or the permanent refusal of a special one. A dangling link in
/// the store path itself, or in its parent, is still a transient not-found
/// error, because a volume may not be mounted yet.
#[test]
fn public_entries_judge_a_missing_or_special_current_without_numbered_files() -> TestResult {
    let temporary = TempDir::new()?;
    let gone = temporary.path().join("gone");
    for entry in [Entry::Open, Entry::List] {
        let case = |name: &str| temporary.path().join(format!("{entry:?}-{name}"));
        for numbered in ["000001.log", "000001.sst"] {
            let path = case(&format!("without-current-{numbered}"));
            seed(&path)?;
            std::fs::remove_file(path.join("CURRENT"))?;
            symlink(&gone, path.join(numbered))?;
            let outcome = bounded(entry, &path)?;
            if let Err(error) = &outcome.0 {
                assert!(!error.is_transient_read_failure(), "{numbered}: {error:?}");
            }
            assert_engine_error(outcome, &format!("missing CURRENT beside {numbered}"));

            let path = case(&format!("fifo-current-{numbered}"));
            std::fs::create_dir(&path)?;
            make_fifo(&path.join("CURRENT"))?;
            symlink(&gone, path.join(numbered))?;
            assert_refused(
                bounded(entry, &path)?,
                &path.join("CURRENT"),
                &format!("FIFO CURRENT beside {numbered}"),
            );
        }

        let store = case("dangling-store");
        symlink(&gone, &store)?;
        assert_transient_not_found(bounded(entry, &store)?, &store, "dangling store");

        let volume = case("volume");
        symlink(&gone, &volume)?;
        let path = volume.join("canonical");
        assert_transient_not_found(
            bounded_within(entry, temporary.path(), &path)?,
            &path,
            "dangling parent",
        );
    }
    assert!(!gone.exists(), "a probe created the link target");
    Ok(())
}
