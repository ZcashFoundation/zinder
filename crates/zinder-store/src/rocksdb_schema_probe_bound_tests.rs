//! The probe's own bounds, reached on real stores: each
//! [`ProbeScanBounds`] field of [`RocksDbSchemaProbe::scan_prefix`], and the
//! family count and name length every listing enforces.
//!
//! Each bound is checked at its exact limit and one past it. A scan that
//! stops must not pass the offending entry to the visitor, and a refused
//! listing must leave the store unchanged.

use std::{collections::BTreeMap, path::Path};

use rust_rocksdb::{DB, Options};
use tempfile::TempDir;

use super::{
    MAXIMUM_PROBED_COLUMN_FAMILIES, MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES, ProbeScan,
    ProbeScanBounds, RocksDbSchemaLayout, RocksDbSchemaProbe, RocksDbSchemaProbeError,
    observe_rocksdb_schema, rocksdb_column_families,
};
use crate::schema_admission::{StoreContents, StoreIdentity, StoreObservation};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// What a scan returned, with every suffix and value it visited.
type Scanned = (ProbeScan, Vec<(Vec<u8>, Vec<u8>)>);

/// Bounds no fixture reaches, so a case changes one field at a time.
const OPEN: ProbeScanBounds = ProbeScanBounds {
    entries: usize::MAX,
    key_bytes: usize::MAX,
    value_bytes: usize::MAX,
    total_bytes: usize::MAX,
};

/// A family every store of [`REQUIRES_FIRST`] holds.
const FIRST_FAMILY: &str = "f0000";

/// Recognizes any store whose listing holds [`FIRST_FAMILY`].
#[expect(
    clippy::unnecessary_wraps,
    reason = "a layout's recognizer has the fallible signature"
)]
fn lists_first(probe: &RocksDbSchemaProbe) -> Result<bool, RocksDbSchemaProbeError> {
    Ok(probe.has_family(FIRST_FAMILY) == Some(true))
}

/// A layout whose 0.x recognition lists the store.
const REQUIRES_FIRST: RocksDbSchemaLayout = RocksDbSchemaLayout {
    identity: StoreIdentity::Wallet,
    pre_baseline_families: &[FIRST_FAMILY],
    pre_baseline_reads: &[],
    recognize_pre_baseline: lists_first,
};

/// Opens or creates the store at `path` with `default` and `families`,
/// writes `records` to `default` in one batch, and closes it.
fn write_store(path: &Path, families: &[String], records: &[(&[u8], &[u8])]) -> TestResult {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    let db = DB::open_cf(&options, path, families)?;
    let mut batch = rust_rocksdb::WriteBatch::default();
    for (key, record) in records {
        batch.put(key, record);
    }
    db.write(&batch)?;
    db.flush()?;
    Ok(())
}

/// Scans `prefix` of `default` with `bounds`, recording each visit.
fn scan(path: &Path, prefix: &[u8], bounds: ProbeScanBounds) -> TestResult<Scanned> {
    let probe = RocksDbSchemaProbe::open(path, &[])?;
    let mut visited = Vec::new();
    let end = probe.scan_prefix("default", prefix, bounds, |suffix, record| {
        visited.push((suffix.to_vec(), record.to_vec()));
    })?;
    Ok((end, visited))
}

/// The suffixes and values a scan should visit.
type Visits<'a> = &'a [(&'a [u8], &'a [u8])];

fn visits(entries: Visits<'_>) -> Vec<(Vec<u8>, Vec<u8>)> {
    entries
        .iter()
        .map(|(suffix, record)| (suffix.to_vec(), record.to_vec()))
        .collect()
}

const fn complete(entries: usize) -> ProbeScan {
    ProbeScan::Complete { entries }
}

const fn entries(limit: usize) -> ProbeScanBounds {
    ProbeScanBounds {
        entries: limit,
        ..OPEN
    }
}

const fn key_bytes(limit: usize) -> ProbeScanBounds {
    ProbeScanBounds {
        key_bytes: limit,
        ..OPEN
    }
}

const fn value_bytes(limit: usize) -> ProbeScanBounds {
    ProbeScanBounds {
        value_bytes: limit,
        ..OPEN
    }
}

const fn total_bytes(limit: usize) -> ProbeScanBounds {
    ProbeScanBounds {
        total_bytes: limit,
        ..OPEN
    }
}

/// One scan case: its name, the prefix, the bounds, how the scan ends, and
/// what it visits.
type ScanCase<'a> = (&'a str, &'a [u8], ProbeScanBounds, ProbeScan, Visits<'a>);

/// Writes the scan fixture under `temporary` and runs `cases` against it.
///
/// Each prefix holds its own case, and no key outside it starts with it.
/// `key:abc` and its value are eight bytes in all. Each `many:` entry is six
/// key bytes and two value bytes, eight in all, 24 for the three.
fn assert_scans(cases: &[ScanCase<'_>]) -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("store");
    write_store(
        &path,
        &[],
        &[
            (b"key:abc", b"v"),
            (b"val:a", b"1234"),
            (b"e", b""),
            (b"many:a", b"12"),
            (b"many:b", b"34"),
            (b"many:c", b"56"),
        ],
    )?;
    for (case, prefix, bounds, end, visited) in cases {
        assert_eq!(
            scan(&path, prefix, *bounds)?,
            (*end, visits(visited)),
            "{case}"
        );
    }
    Ok(())
}

const ONE_KEY: Visits<'static> = &[(b"abc", b"v")];
const FIRST_TWO: Visits<'static> = &[(b"a", b"12"), (b"b", b"34")];
const ALL_THREE: Visits<'static> = &[(b"a", b"12"), (b"b", b"34"), (b"c", b"56")];
const STOPPED: ProbeScan = ProbeScan::Exceeded;

#[test]
fn each_entry_bound_admits_its_limit_and_stops_before_one_more() -> TestResult {
    assert_scans(&[
        (
            "key suffix at its limit",
            b"key:",
            key_bytes(3),
            complete(1),
            ONE_KEY,
        ),
        ("key suffix one over", b"key:", key_bytes(2), STOPPED, &[]),
        (
            "value at its limit",
            b"val:",
            value_bytes(4),
            complete(1),
            &[(b"a", b"1234")],
        ),
        ("value one over", b"val:", value_bytes(3), STOPPED, &[]),
        (
            "entries at their limit",
            b"many:",
            entries(3),
            complete(3),
            ALL_THREE,
        ),
        (
            "one entry more than the limit",
            b"many:",
            entries(2),
            STOPPED,
            FIRST_TWO,
        ),
    ])
}

#[test]
fn the_total_bound_counts_whole_keys_and_values() -> TestResult {
    assert_scans(&[
        (
            "a prefix-only key counts its prefix",
            b"e",
            total_bytes(1),
            complete(1),
            &[(b"", b"")],
        ),
        (
            "a prefix-only key exceeds a zero total",
            b"e",
            total_bytes(0),
            STOPPED,
            &[],
        ),
        (
            "a whole entry at the total",
            b"key:",
            total_bytes(8),
            complete(1),
            ONE_KEY,
        ),
        (
            "a whole entry one over the total",
            b"key:",
            total_bytes(7),
            STOPPED,
            &[],
        ),
        (
            "cumulative total at its limit",
            b"many:",
            total_bytes(24),
            complete(3),
            ALL_THREE,
        ),
        (
            "cumulative total one under",
            b"many:",
            total_bytes(23),
            STOPPED,
            FIRST_TWO,
        ),
    ])
}

/// Every regular file under `path`, by name, with its bytes.
fn snapshot(path: &Path) -> TestResult<BTreeMap<String, Vec<u8>>> {
    let mut files = BTreeMap::new();
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        if entry.metadata()?.is_file() {
            let name = entry.file_name().to_string_lossy().into_owned();
            files.insert(name, std::fs::read(entry.path())?);
        }
    }
    Ok(files)
}

/// What every listing entry point saw at `path`: the public listing, the
/// public open's listing, and an observation whose layout lists the store.
fn listed_by_every_entry(path: &Path) -> TestResult<ListingOutcomes> {
    Ok(ListingOutcomes {
        listing: rocksdb_column_families(path).map(|families| families.len()),
        open: RocksDbSchemaProbe::open(path, &[])
            .map(|probe| probe.column_families().map_or(0, <[String]>::len)),
        observation: observe_rocksdb_schema(path, &REQUIRES_FIRST)?,
    })
}

#[derive(Debug)]
struct ListingOutcomes {
    listing: Result<usize, RocksDbSchemaProbeError>,
    open: Result<usize, RocksDbSchemaProbeError>,
    observation: StoreObservation,
}

/// Requires that the store at `path`, which lists `families` families, is
/// admitted by every entry point, as a 0.x store by a layout that lists it.
fn assert_within_bounds(path: &Path, families: usize, case: &str) -> TestResult {
    let outcomes = listed_by_every_entry(path)?;
    assert!(
        matches!(outcomes.listing, Ok(found) if found == families),
        "{case}: {outcomes:?}"
    );
    assert!(
        matches!(outcomes.open, Ok(found) if found == families),
        "{case}: {outcomes:?}"
    );
    assert_eq!(
        outcomes.observation,
        StoreObservation::new(StoreContents::PreBaseline),
        "{case}"
    );
    Ok(())
}

/// Requires that every public entry point refuses the store at `path`
/// permanently for `bound`, that an observation whose layout lists it does
/// not recognize it, and that none of them changes it.
fn assert_refused_unchanged(path: &Path, bound: &str, case: &str) -> TestResult {
    let before = snapshot(path)?;
    let outcomes = listed_by_every_entry(path)?;
    for refusal in [&outcomes.listing, &outcomes.open] {
        match refusal {
            Err(error @ RocksDbSchemaProbeError::BoundExceeded { bound: found }) => {
                assert_eq!(*found, bound, "{case}");
                assert!(!error.is_transient_read_failure(), "{case}");
            }
            other => return Err(format!("{case}: expected {bound}, found {other:?}").into()),
        }
    }
    assert_eq!(
        outcomes.observation,
        StoreObservation::new(StoreContents::Unrecognized),
        "{case}"
    );
    assert_eq!(snapshot(path)?, before, "{case}: the store changed");
    Ok(())
}

#[test]
fn the_family_count_bound_includes_default_and_refuses_one_more() -> TestResult {
    assert_eq!(MAXIMUM_PROBED_COLUMN_FAMILIES, 1024);
    let temporary = TempDir::new()?;
    let path = temporary.path().join("store");
    // `default` is the first of the families the bound counts.
    let mut families: Vec<String> = (0..MAXIMUM_PROBED_COLUMN_FAMILIES - 1)
        .map(|index| format!("f{index:04}"))
        .collect();
    write_store(&path, &families, &[])?;
    assert_within_bounds(&path, MAXIMUM_PROBED_COLUMN_FAMILIES, "1024 families")?;
    families.push("one-more".to_owned());
    write_store(&path, &families, &[])?;
    assert_refused_unchanged(&path, "column family count", "1025 families")
}

#[test]
fn the_family_name_bound_admits_its_limit_and_refuses_one_more_byte() -> TestResult {
    assert_eq!(MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES, 255);
    let temporary = TempDir::new()?;
    let path = temporary.path().join("store");
    let mut families = vec![
        FIRST_FAMILY.to_owned(),
        "a".repeat(MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES),
    ];
    write_store(&path, &families, &[])?;
    assert_within_bounds(&path, 3, "a 255-byte name")?;
    families.push("b".repeat(MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES + 1));
    write_store(&path, &families, &[])?;
    assert_refused_unchanged(&path, "column family name length", "a 256-byte name")
}
