//! A fresh-only primary open creates a store or fails.
//!
//! It refuses a directory that holds any entry before the engine runs, every direct or
//! buffered attempt sets `error_if_exists`, and the buffered fallback runs
//! only while the directory is still empty.

use std::{
    cell::RefCell,
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use super::*;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Every top-level file of `path` with its bytes.
fn files(path: &Path) -> TestResult<BTreeMap<String, Vec<u8>>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            let name = entry.file_name().into_string().map_err(|_| "file name")?;
            files.insert(name, fs::read(entry.path())?);
        }
    }
    Ok(files)
}

/// Every top-level entry name of `path`, sorted.
fn names(path: &Path) -> TestResult<Vec<PathBuf>> {
    let mut names = fs::read_dir(path)?
        .map(|entry| entry.map(|entry| PathBuf::from(entry.file_name())))
        .collect::<Result<Vec<_>, _>>()?;
    names.sort_unstable();
    Ok(names)
}

/// Files a refused open must leave unchanged: all but `RocksDB`'s info logs.
fn without_info_logs(files: &BTreeMap<String, Vec<u8>>) -> BTreeMap<String, Vec<u8>> {
    files
        .iter()
        .filter(|(name, _)| !name.starts_with("LOG"))
        .map(|(name, bytes)| (name.clone(), bytes.clone()))
        .collect()
}

/// Writes a plain store with one flushed record at `path`.
fn existing_store(path: &Path) -> TestResult {
    let db = DB::open_default(path)?;
    db.put(b"foreign", b"record")?;
    db.flush()?;
    Ok(())
}

fn no_families(_: &Cache, _: RocksDbResourceBudget) -> Vec<ColumnFamilyDescriptor> {
    Vec::new()
}

/// A real engine error, to stand in for a failed attempt.
fn engine_error(root: &Path) -> TestResult<rust_rocksdb::Error> {
    DB::open_for_read_only(&Options::default(), root.join("missing"), false)
        .err()
        .ok_or_else(|| "a read-only open of a missing path opened".into())
}

#[test]
fn every_fresh_attempt_refuses_an_existing_store_and_leaves_its_data_files() -> TestResult {
    for io_mode in [RocksDbIoMode::Direct, RocksDbIoMode::Buffered] {
        let root = tempfile::tempdir()?;
        let path = root.path().join("store");
        existing_store(&path)?;
        let before = files(&path)?;
        let budget = RocksDbResourceBudget::for_local_tests();
        let block_cache = build_block_cache(budget.block_cache_bytes);
        let write_buffer_manager = build_write_buffer_manager(budget.memtable_budget_bytes);
        // The attempt itself, without the emptiness check that precedes it,
        // as when a store appears between that check and the open.
        let attempt = BoundedRocksDbOpenAttempt {
            role: RocksDbOpenRole::Primary { path: &path },
            secondary_options: None,
            rocksdb_resource_budget: budget,
            block_cache: &block_cache,
            write_buffer_manager: &write_buffer_manager,
            build_column_families: &no_families,
            schema_inspection: false,
            fresh_only: true,
        };
        let error = open_bounded_rocksdb_once(&attempt, io_mode)
            .err()
            .ok_or_else(|| format!("{io_mode:?}: a fresh attempt opened an existing store"))?;
        assert_eq!(
            error.kind(),
            rust_rocksdb::ErrorKind::InvalidArgument,
            "{io_mode:?}: {error}"
        );
        let after = files(&path)?;
        assert_eq!(
            without_info_logs(&after),
            without_info_logs(&before),
            "{io_mode:?}"
        );
        // RocksDB's own side effect of the refused open, observed here
        // rather than assumed away: it rotated the info log before it found
        // `CURRENT`.
        assert!(
            after.keys().any(|name| name.starts_with("LOG.old.")),
            "{io_mode:?}: {:?}",
            after.keys()
        );
        let db = DB::open_for_read_only(&Options::default(), &path, false)?;
        assert_eq!(db.get(b"foreign")?, Some(b"record".to_vec()), "{io_mode:?}");
    }
    Ok(())
}

#[test]
fn a_fresh_open_refuses_any_entry_before_the_engine_runs() -> TestResult {
    let root = tempfile::tempdir()?;
    let stray = root.path().join("stray");
    fs::create_dir(&stray)?;
    fs::write(stray.join("notes.txt"), b"not a store")?;
    let store = root.path().join("store");
    existing_store(&store)?;
    let empty_default = root.path().join("empty-default");
    drop(DB::open_default(&empty_default)?);
    for path in [&stray, &store, &empty_default] {
        let before = files(path)?;
        let entries = names(path)?;
        let outcome = open_bounded_rocksdb_fresh_primary(
            path,
            RocksDbResourceBudget::for_local_tests(),
            no_families,
        );
        assert!(
            matches!(outcome, Err(FreshRocksDbOpenError::NotEmpty { .. })),
            "{}",
            path.display()
        );
        // The engine never ran, so not even its info log or lock changed.
        assert_eq!(files(path)?, before, "{}", path.display());
        assert_eq!(names(path)?, entries, "{}", path.display());
    }

    let missing = root.path().join("missing");
    assert!(matches!(
        open_bounded_rocksdb_fresh_primary(
            &missing,
            RocksDbResourceBudget::for_local_tests(),
            no_families
        ),
        Err(FreshRocksDbOpenError::Unlisted { source, .. })
            if source.kind() == std::io::ErrorKind::NotFound
    ));
    assert!(!missing.exists());

    // An empty directory opens in the mode its filesystem supports, since
    // the temporary directory may be on one that refuses direct I/O. The
    // Linux test below refuses it deliberately.
    let fresh = root.path().join("fresh");
    fs::create_dir(&fresh)?;
    let opened = open_bounded_rocksdb_fresh_primary(
        &fresh,
        RocksDbResourceBudget::for_local_tests(),
        no_families,
    )?;
    #[cfg(target_os = "linux")]
    assert_eq!(opened.io_mode, filesystem_io_mode(root.path())?);
    opened.db.put(b"key", b"record")?;
    opened.db.flush()?;
    Ok(())
}

/// The mode a direct preference resolves to on the filesystem of `root`,
/// asked of the kernel without the check under test: `Direct` only when a
/// file there opens with `O_DIRECT`.
#[cfg(target_os = "linux")]
fn filesystem_io_mode(root: &Path) -> TestResult<RocksDbIoMode> {
    use rustix::fs::{Mode, OFlags, open};

    let file = root.join("direct-io-support");
    fs::write(&file, b"")?;
    let supported = match open(
        &file,
        OFlags::RDONLY | OFlags::DIRECT | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(_) => true,
        Err(rustix::io::Errno::INVAL) => false,
        Err(errno) => return Err(std::io::Error::from(errno).into()),
    };
    fs::remove_file(&file)?;
    Ok(if supported {
        RocksDbIoMode::Direct
    } else {
        RocksDbIoMode::Buffered
    })
}

#[test]
fn a_failed_direct_attempt_falls_back_only_while_the_directory_is_still_empty() -> TestResult {
    let root = tempfile::tempdir()?;

    // A direct attempt that fails before creating anything falls back.
    let untouched = root.path().join("untouched");
    fs::create_dir(&untouched)?;
    let modes = RefCell::new(Vec::new());
    let failure = engine_error(root.path())?;
    let ((), io_mode) =
        open_fresh_with_preferred_io_mode(&untouched, RocksDbIoMode::Direct, |io_mode| {
            modes.borrow_mut().push(io_mode);
            match io_mode {
                RocksDbIoMode::Direct => Err(failure.clone()),
                RocksDbIoMode::Buffered => Ok(()),
            }
        })?;
    assert_eq!(io_mode, RocksDbIoMode::Buffered);
    assert_eq!(
        modes.take(),
        [RocksDbIoMode::Direct, RocksDbIoMode::Buffered]
    );

    // A direct attempt that fails after creating an entry, as `RocksDB`
    // does on a filesystem without direct I/O once it has written `CURRENT`
    // and the first manifest, is reported without a buffered attempt, and
    // its entry stays.
    let left = root.path().join("left");
    fs::create_dir(&left)?;
    let outcome = open_fresh_with_preferred_io_mode(&left, RocksDbIoMode::Direct, |io_mode| {
        modes.borrow_mut().push(io_mode);
        match fs::write(left.join("CURRENT"), b"MANIFEST-000001\n") {
            Ok(()) => Err::<(), _>(failure.clone()),
            Err(_) => Ok(()),
        }
    });
    assert!(matches!(
        outcome,
        Err(FreshRocksDbOpenError::DirectAttemptLeftEntries { .. })
    ));
    assert_eq!(modes.take(), [RocksDbIoMode::Direct]);
    assert_eq!(names(&left)?, [PathBuf::from("CURRENT")]);

    // A buffered preference makes only the buffered attempt.
    let buffered = root.path().join("buffered");
    fs::create_dir(&buffered)?;
    let ((), io_mode) =
        open_fresh_with_preferred_io_mode(&buffered, RocksDbIoMode::Buffered, |io_mode| {
            modes.borrow_mut().push(io_mode);
            Ok::<_, rust_rocksdb::Error>(())
        })?;
    assert_eq!(io_mode, RocksDbIoMode::Buffered);
    assert_eq!(modes.take(), [RocksDbIoMode::Buffered]);
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn a_filesystem_that_refuses_direct_io_gets_a_buffered_store_before_the_engine_runs() -> TestResult
{
    let root = tempfile::tempdir()?;
    let budget = RocksDbResourceBudget::for_local_tests();
    assert_eq!(budget.preferred_io_mode, RocksDbIoMode::Direct);

    // The real check leaves the directory as it found it, whatever the
    // filesystem answers.
    let checked = root.path().join("checked");
    fs::create_dir(&checked)?;
    assert_eq!(
        fresh_directory_io_mode(&checked, RocksDbIoMode::Direct)?,
        filesystem_io_mode(root.path())?
    );
    assert_eq!(names(&checked)?, [] as [PathBuf; 0]);

    let _refusal = direct_io_refusal::refuse();
    // A buffered preference makes no check and creates nothing.
    assert_eq!(
        fresh_directory_io_mode(&checked, RocksDbIoMode::Buffered)?,
        RocksDbIoMode::Buffered
    );
    assert_eq!(names(&checked)?, [] as [PathBuf; 0]);
    // A refused check selects buffered I/O and removes its own file.
    assert!(matches!(
        probe_direct_io(&checked)?,
        Err(error) if error.raw_os_error() == Some(rustix::io::Errno::INVAL.raw_os_error())
    ));
    assert_eq!(names(&checked)?, [] as [PathBuf; 0]);

    // The same budget creates a valid store in one buffered attempt.
    let fresh = root.path().join("fresh");
    fs::create_dir(&fresh)?;
    let opened = open_bounded_rocksdb_fresh_primary(&fresh, budget, no_families)?;
    assert_eq!(opened.io_mode, RocksDbIoMode::Buffered);
    opened.db.put(b"key", b"record")?;
    opened.db.flush()?;
    drop(opened);
    assert!(!fresh.join(DIRECT_IO_PROBE_FILE_NAME).exists());
    let db = DB::open_default(&fresh)?;
    assert_eq!(db.get(b"key")?, Some(b"record".to_vec()));
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn the_direct_io_check_never_touches_a_file_it_did_not_create() -> TestResult {
    let root = tempfile::tempdir()?;

    // A file already at the check's name refuses the directory as not
    // fresh and keeps its bytes.
    let taken = root.path().join("taken");
    fs::create_dir(&taken)?;
    fs::write(taken.join(DIRECT_IO_PROBE_FILE_NAME), b"someone else's")?;
    assert!(matches!(
        probe_direct_io(&taken),
        Err(FreshRocksDbOpenError::NotEmpty { .. })
    ));
    assert_eq!(
        fs::read(taken.join(DIRECT_IO_PROBE_FILE_NAME))?,
        b"someone else's"
    );

    // A check file another actor replaced is left in place. The
    // replacement exists alongside the original before the rename, so the
    // two never share an inode.
    let replaced = root.path().join("replaced");
    fs::create_dir(&replaced)?;
    let probe_path = replaced.join(DIRECT_IO_PROBE_FILE_NAME);
    fs::write(&probe_path, b"")?;
    let created = fs::metadata(&probe_path)?;
    let replacement = replaced.join("replacement");
    fs::write(&replacement, b"replacement")?;
    fs::rename(&replacement, &probe_path)?;
    assert!(remove_own_probe_file(&probe_path, &created).is_err());
    assert_eq!(fs::read(&probe_path)?, b"replacement");

    // Its own file is removed.
    let own = root.path().join("own");
    fs::create_dir(&own)?;
    let own_probe = own.join(DIRECT_IO_PROBE_FILE_NAME);
    fs::write(&own_probe, b"")?;
    remove_own_probe_file(&own_probe, &fs::metadata(&own_probe)?)?;
    assert_eq!(names(&own)?, [] as [PathBuf; 0]);
    Ok(())
}
