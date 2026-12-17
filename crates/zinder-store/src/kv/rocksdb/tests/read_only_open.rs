//! A read-only open never creates a database, and a bounded probe never
//! creates the directory it opens, whatever happens to the store or its
//! parent while the probe runs.

use std::{cell::Cell, path::PathBuf};

use super::*;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Every path under `root`, relative to it and sorted, directories included.
fn tree(root: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let path = entry.path();
            if entry.file_type()?.is_dir() {
                pending.push(path.clone());
            }
            let relative = path.strip_prefix(root).map_err(std::io::Error::other)?;
            paths.push(relative.to_path_buf());
        }
    }
    paths.sort_unstable();
    Ok(paths)
}

/// Resources of a read-only probe, with or without a schema inspection.
fn probe_resources(schema_inspection: bool) -> RocksDbOpenResources {
    let budget = RocksDbResourceBudget::read_only_probe_defaults();
    if schema_inspection {
        RocksDbOpenResources::for_schema_inspection(budget)
    } else {
        RocksDbOpenResources::from(budget)
    }
}

/// The store a test probes, at `root/parent/store`.
fn store_under(root: &Path) -> PathBuf {
    root.join("parent").join("store")
}

/// Creates a store at `path` whose `rows` family holds `fill`.
fn seed_rows(path: &Path, fill: u8) -> TestResult {
    write_row(&open_rows_primary(path)?, fill)
}

/// A change to the store path that a probe races.
#[derive(Clone, Copy, Debug)]
enum PathChange {
    RemoveStore,
    RenameStore,
    RemoveParent,
    RenameParent,
}

impl PathChange {
    const ALL: [Self; 4] = [
        Self::RemoveStore,
        Self::RenameStore,
        Self::RemoveParent,
        Self::RenameParent,
    ];

    fn apply(self, root: &Path) -> std::io::Result<()> {
        let parent = root.join("parent");
        match self {
            Self::RemoveStore => fs::remove_dir_all(store_under(root)),
            Self::RenameStore => fs::rename(store_under(root), root.join("moved-store")),
            Self::RemoveParent => fs::remove_dir_all(parent),
            Self::RenameParent => fs::rename(parent, root.join("moved-parent")),
        }
    }
}

/// A bounded probe of `root/parent/store` that applied a [`PathChange`].
struct ChangedProbe {
    outcome: Result<BoundedRocksDbOpen, rust_rocksdb::Error>,
    attempts: u8,
    /// Every path under the root right after the change.
    tree_after_change: Vec<PathBuf>,
}

/// Probes `root/parent/store`, applying `change` just before open attempt `at`.
///
/// The change runs from the family callback, after the probe checked the
/// path and before the engine opens it. Attempts before `at` fail on a
/// family the store lacks, so a direct-I/O attempt falls back to a buffered
/// one.
fn probe_across(
    root: &Path,
    resources: RocksDbOpenResources,
    change: PathChange,
    at: u8,
) -> TestResult<ChangedProbe> {
    let store = store_under(root);
    let attempts = Cell::new(0_u8);
    let observed = Cell::new(None);
    let outcome = open_bounded_rocksdb(
        RocksDbOpenRole::ReadOnlyProbe { path: &store },
        resources,
        |cache, budget| {
            let attempt = attempts.get();
            attempts.set(attempt + 1);
            let mut families = rows_family(cache, budget);
            if attempt == at {
                observed.set(Some(change.apply(root).and_then(|()| tree(root))));
            } else if attempt < at {
                families.push(ColumnFamilyDescriptor::new("absent", Options::default()));
            }
            families
        },
    );
    let tree_after_change = observed.take().ok_or("the change never ran")??;
    Ok(ChangedProbe {
        outcome,
        attempts: attempts.get(),
        tree_after_change,
    })
}

/// Checks that a read-only probe recreates nothing after any [`PathChange`]
/// just before open attempt `at`.
///
/// Each change runs with and without a schema inspection. Both attempts
/// run, and the probe fails with the error a read-only open of the missing
/// store reports, naming the requested path.
fn assert_never_recreated(at: u8) -> TestResult {
    for schema_inspection in [false, true] {
        for change in PathChange::ALL {
            let case = format!("{change:?} before attempt {at}, inspection {schema_inspection}");
            let root = tempfile::tempdir()?;
            let store = store_under(root.path());
            seed_rows(&store, 1)?;
            let probe = probe_across(root.path(), probe_resources(schema_inspection), change, at)?;
            let error = probe
                .outcome
                .err()
                .ok_or_else(|| format!("{case}: opened"))?;
            assert_eq!(probe.attempts, 2, "{case}");
            assert_eq!(tree(root.path())?, probe.tree_after_change, "{case}");
            let missing = DB::open_for_read_only(&Options::default(), &store, false)
                .err()
                .ok_or_else(|| format!("{case}: the missing store opened"))?;
            assert_eq!(error.to_string(), missing.to_string(), "{case}");
            let current = store.join("CURRENT");
            assert!(
                error.as_ref().contains(&*current.to_string_lossy()),
                "{case}: {error}"
            );
            assert_eq!(tree(root.path())?, probe.tree_after_change, "{case}");
        }
    }
    Ok(())
}

/// A store or its parent removed or renamed after the probe checks the
/// path and before its direct-I/O attempt is never recreated by either
/// attempt.
#[test]
fn a_read_only_probe_never_recreates_a_path_changed_before_the_direct_attempt() -> TestResult {
    assert_never_recreated(0)
}

/// A store or its parent removed or renamed after a failed direct-I/O
/// attempt and before the buffered retry is never recreated by the retry.
#[test]
fn a_read_only_probe_never_recreates_a_path_changed_before_the_buffered_retry() -> TestResult {
    assert_never_recreated(1)
}

/// A read-only probe that succeeds reads the store at the path it was
/// given, reports that path, and changes nothing there.
#[test]
fn a_read_only_probe_opens_and_reports_the_requested_path() -> TestResult {
    for schema_inspection in [false, true] {
        let root = tempfile::tempdir()?;
        let store = store_under(root.path());
        seed_rows(&store, 2)?;
        let before = tree(root.path())?;
        let probe = open_bounded_rocksdb(
            RocksDbOpenRole::ReadOnlyProbe { path: &store },
            probe_resources(schema_inspection),
            rows_family,
        )?;
        assert_eq!(probe.db.path(), store.as_path());
        assert_eq!(
            read_row(&probe)??.and_then(|row| row.first().copied()),
            Some(2)
        );
        drop(probe);
        assert_eq!(tree(root.path())?, before);
    }
    Ok(())
}

/// A read-only open through the engine wrapper itself.
type ReadOnlyOpen = fn(&Options, &Path) -> Result<DB, rust_rocksdb::Error>;

/// Every public read-only open of the wrapper.
const READ_ONLY_OPENS: [(&str, ReadOnlyOpen); 4] = [
    ("open_for_read_only", |options, path| {
        DB::open_for_read_only(options, path, false)
    }),
    ("open_cf_for_read_only", |options, path| {
        DB::open_cf_for_read_only(options, path, [DEFAULT_COLUMN_FAMILY_NAME], false)
    }),
    ("open_cf_with_opts_for_read_only", |options, path| {
        DB::open_cf_with_opts_for_read_only(
            options,
            path,
            [(DEFAULT_COLUMN_FAMILY_NAME, Options::default())],
            false,
        )
    }),
    ("open_cf_descriptors_read_only", |options, path| {
        DB::open_cf_descriptors_read_only(options, path, Vec::new(), false)
    }),
];

/// Every public read-only open of a missing path fails and leaves its
/// missing parent missing, with or without `create_if_missing`.
#[test]
fn a_read_only_open_creates_no_directory() -> TestResult {
    let root = tempfile::tempdir()?;
    let path = root.path().join("missing").join("db");
    for create_if_missing in [false, true] {
        let mut options = Options::default();
        options.create_if_missing(create_if_missing);
        for (name, open) in READ_ONLY_OPENS {
            assert!(open(&options, &path).is_err(), "{name} opened");
            assert_eq!(
                tree(root.path())?,
                Vec::<PathBuf>::new(),
                "{name}, create_if_missing {create_if_missing}"
            );
        }
    }
    Ok(())
}

/// A read-only open never creates a database.
///
/// Under an existing parent it creates nothing with `create_if_missing` off,
/// and with it set the engine creates only the empty last path component
/// before the open fails.
#[test]
fn a_read_only_open_creates_no_database() -> TestResult {
    for create_if_missing in [false, true] {
        let root = tempfile::tempdir()?;
        let path = root.path().join("db");
        let mut options = Options::default();
        options.create_if_missing(create_if_missing);
        for (name, open) in READ_ONLY_OPENS {
            assert!(open(&options, &path).is_err(), "{name} opened");
            let expected = if create_if_missing {
                vec![PathBuf::from("db")]
            } else {
                Vec::new()
            };
            assert_eq!(
                tree(root.path())?,
                expected,
                "{name}, create_if_missing {create_if_missing}"
            );
        }
    }
    Ok(())
}

/// Read-write and secondary opens still create the directory they open.
///
/// A read-write open creates a missing store with its parents, and a
/// secondary open of a missing primary leaves the primary's directory.
#[test]
fn read_write_and_secondary_opens_still_create_the_directory() -> TestResult {
    let root = tempfile::tempdir()?;
    let primary = root.path().join("missing-primary").join("db");
    let mut options = Options::default();
    options.create_if_missing(true);
    drop(DB::open(&options, &primary)?);
    assert!(primary.join("CURRENT").is_file());

    let absent_primary = root.path().join("absent-primary").join("db");
    let secondary = root.path().join("secondary");
    assert!(DB::open_as_secondary(&Options::default(), &absent_primary, &secondary).is_err());
    assert!(absent_primary.is_dir());
    assert_eq!(tree(&absent_primary)?, Vec::<PathBuf>::new());
    Ok(())
}
