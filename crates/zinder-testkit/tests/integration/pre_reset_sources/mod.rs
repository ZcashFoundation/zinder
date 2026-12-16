//! Pre-reset source fixtures for the format admission work in issue #1106.
//!
//! Each fixture is a logical copy of an artifact that the pre-reset writers
//! produce: every `RocksDB` row in bytewise key order and every file the store
//! keeps beside its engine files. Logical rows, unlike table files, carry no
//! engine session identifiers, so the copies are small, reviewable text, and a
//! migration can restore them into a fresh directory.
//!
//! Three kinds of check guard each fixture:
//!
//! - frozen source: the checked-in bytes match `provenance.json`, which
//!   records the source versions, the identity bytes a classifier reads, and
//!   every version the bytes embed. These checks read the frozen bytes with
//!   their own parsers and literals, never the live decoders or constants;
//! - writer equivalence: the current writer still produces these bytes,
//!   apart from the byte ranges the writer fills with fresh randomness;
//! - reader admission: the current production reader admits the restored copy.
//!
//! Writer equivalence and reader admission hold only until the format
//! changes. The change that resets a format replaces them with the admission
//! decision for the recognized legacy source. The frozen-source checks stay.
//!
//! Set `ZINDER_TEST_WRITE_PRE_RESET_FIXTURES=1` to capture missing fixtures.
//! Capture never overwrites an existing fixture.

mod canonical;
mod checkpoints;
mod scenario;
mod views;
mod wallet;

use std::{
    collections::BTreeMap,
    fs,
    path::{Component, Path, PathBuf},
};

use eyre::{Result, WrapErr as _, ensure, eyre};
use rust_rocksdb::{DB, IteratorMode, Options};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

/// Fixture directory relative to the crate, where nextest runs each binary.
const FIXTURE_DIRECTORY: &str = "tests/fixtures/pre-reset";
const PROVENANCE_FILE: &str = "provenance.json";

/// Files `RocksDB` owns. Everything else in a store directory is a store file.
const ENGINE_FILE_PREFIXES: [&str; 6] = [
    "CURRENT",
    "IDENTITY",
    "LOCK",
    "LOG",
    "MANIFEST-",
    "OPTIONS-",
];
const ENGINE_FILE_SUFFIXES: [&str; 3] = [".sst", ".log", ".blob"];

pub(super) fn fixture_path(file: &str) -> PathBuf {
    Path::new(FIXTURE_DIRECTORY).join(file)
}

fn capturing() -> bool {
    std::env::var("ZINDER_TEST_WRITE_PRE_RESET_FIXTURES").as_deref() == Ok("1")
}

/// Every row and store file of one `RocksDB` store, hex encoded.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RocksDbSource {
    /// Rows of each column family as `[key, stored]` pairs in bytewise key order.
    pub(super) families: BTreeMap<String, Vec<(String, String)>>,
    /// Files beside the engine files, by path relative to the store root.
    pub(super) files: BTreeMap<String, String>,
}

impl RocksDbSource {
    /// Reads every family and store file without opening the store for writes.
    pub(super) fn capture(store: &Path) -> Result<Self> {
        let names = DB::list_cf(&Options::default(), store)?;
        let db = DB::open_cf_for_read_only(&Options::default(), store, &names, false)?;
        let mut families = BTreeMap::new();
        for name in names {
            let family = db
                .cf_handle(&name)
                .ok_or_else(|| eyre!("missing family {name}"))?;
            let mut rows = Vec::new();
            for row in db.iterator_cf(&family, IteratorMode::Start) {
                let (key, stored) = row?;
                rows.push((hex::encode(key), hex::encode(stored)));
            }
            families.insert(name, rows);
        }
        let mut files = BTreeMap::new();
        capture_store_files(store, store, &mut files)?;
        Ok(Self { families, files })
    }

    /// Writes the rows into a new store and copies the store files beside it.
    pub(super) fn restore(&self, destination: &Path) -> Result<()> {
        ensure!(
            !destination.try_exists()?,
            "{} already exists",
            destination.display()
        );
        let mut options = Options::default();
        options.create_if_missing(true);
        options.create_missing_column_families(true);
        let db = DB::open_cf(&options, destination, self.families.keys())?;
        for (name, rows) in &self.families {
            let family = db
                .cf_handle(name)
                .ok_or_else(|| eyre!("missing family {name}"))?;
            for (key, stored) in rows {
                db.put_cf(&family, hex::decode(key)?, hex::decode(stored)?)?;
            }
            db.flush_cf(&family)?;
        }
        drop(db);
        for (file, encoded) in &self.files {
            let relative = Path::new(file);
            ensure!(
                relative
                    .components()
                    .all(|part| matches!(part, Component::Normal(_))),
                "store file {file} escapes the store"
            );
            let target = destination.join(relative);
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(target, hex::decode(encoded)?)?;
        }
        Ok(())
    }

    /// Returns the decoded row stored under `key` in `family`.
    pub(super) fn row(&self, family: &str, key: &[u8]) -> Result<Vec<u8>> {
        let key = hex::encode(key);
        let rows = self
            .families
            .get(family)
            .ok_or_else(|| eyre!("missing family {family}"))?;
        let (_, stored) = rows
            .iter()
            .find(|(row_key, _)| *row_key == key)
            .ok_or_else(|| eyre!("{family} has no row {key}"))?;
        Ok(hex::decode(stored)?)
    }

    /// Returns the decoded store file at `file`.
    pub(super) fn file(&self, file: &str) -> Result<Vec<u8>> {
        let encoded = self
            .files
            .get(file)
            .ok_or_else(|| eyre!("missing store file {file}"))?;
        Ok(hex::decode(encoded)?)
    }

    /// Names the families the writer left without a row.
    pub(super) fn empty_families(&self) -> Vec<&str> {
        self.families
            .iter()
            .filter(|(_, rows)| rows.is_empty())
            .map(|(name, _)| name.as_str())
            .collect()
    }

    fn entries(&self) -> Result<BTreeMap<String, Vec<u8>>> {
        let rows = self.families.iter().flat_map(|(name, rows)| {
            rows.iter()
                .map(move |(key, stored)| (format!("{name}/{key}"), stored))
        });
        let files = self
            .files
            .iter()
            .map(|(file, encoded)| (format!("file:{file}"), encoded));
        rows.chain(files)
            .map(|(entry, encoded)| Ok((entry, hex::decode(encoded)?)))
            .collect()
    }
}

/// Whether `name` is a file `RocksDB` owns, whose number or contents change
/// from one engine session to the next.
pub(super) fn is_engine_file(name: &str) -> bool {
    ENGINE_FILE_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
        || ENGINE_FILE_SUFFIXES
            .iter()
            .any(|suffix| name.ends_with(suffix))
}

fn capture_store_files(
    root: &Path,
    directory: &Path,
    files: &mut BTreeMap<String, String>,
) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or_else(|| eyre!("non-UTF-8 file name in {}", directory.display()))?;
        if entry.file_type()?.is_dir() {
            capture_store_files(root, &path, files)?;
        } else if !is_engine_file(name) {
            let relative = path
                .strip_prefix(root)?
                .to_str()
                .ok_or_else(|| eyre!("non-UTF-8 path"))?
                .to_owned();
            files.insert(relative, hex::encode(fs::read(&path)?));
        }
    }
    Ok(())
}

/// Byte ranges, as `[start, end)`, that differ between two writer runs.
pub(super) type VolatileRanges = BTreeMap<String, Vec<(usize, usize)>>;

/// Finds the bytes the writer fills with fresh randomness by comparing two
/// independent runs. Both runs must agree on every row key, file name, and
/// length, so only fixed-width random fields can vary.
pub(super) fn volatile_ranges(
    first: &RocksDbSource,
    second: &RocksDbSource,
) -> Result<VolatileRanges> {
    ensure!(
        first.families.keys().eq(second.families.keys()),
        "two writer runs produced different column families"
    );
    let first = first.entries()?;
    let second = second.entries()?;
    ensure!(
        first.keys().eq(second.keys()),
        "two writer runs produced different rows or files"
    );
    let mut ranges = VolatileRanges::new();
    for (entry, left) in &first {
        let right = &second[entry];
        ensure!(
            left.len() == right.len(),
            "{entry}: two writer runs produced different lengths"
        );
        let differing = differing_ranges(left, right);
        if !differing.is_empty() {
            ranges.insert(entry.clone(), differing);
        }
    }
    Ok(ranges)
}

fn differing_ranges(left: &[u8], right: &[u8]) -> Vec<(usize, usize)> {
    let mut ranges: Vec<(usize, usize)> = Vec::new();
    for (offset, (a, b)) in left.iter().zip(right).enumerate() {
        if a == b {
            continue;
        }
        match ranges.last_mut() {
            Some((_, end)) if *end == offset => *end += 1,
            _ => ranges.push((offset, offset + 1)),
        }
    }
    ranges
}

/// Widens each run of differing bytes to the field the writer randomizes.
///
/// Two random fields agree on a byte with probability 1/256, which can split
/// one field into several runs. Gaps shorter than eight bytes are merged.
pub(super) fn merge_close_ranges(ranges: &mut VolatileRanges) {
    for spans in ranges.values_mut() {
        let mut merged: Vec<(usize, usize)> = Vec::new();
        for &(start, end) in spans.iter() {
            match merged.last_mut() {
                Some((_, previous_end)) if start <= *previous_end + 8 => *previous_end = end,
                _ => merged.push((start, end)),
            }
        }
        *spans = merged;
    }
}

/// Checks that `fresh` equals `frozen` outside the recorded volatile ranges.
pub(super) fn require_equal_outside(
    artifact: &str,
    frozen: &RocksDbSource,
    fresh: &RocksDbSource,
    volatile: &VolatileRanges,
) -> Result<()> {
    // Flattening keeps rows only, so compare the family names first: an
    // added or removed family without a row leaves every row unchanged.
    ensure!(
        frozen.families.keys().eq(fresh.families.keys()),
        "{artifact}: the writer's column families changed from {:?} to {:?}. \
         Keep the frozen source and replace this check with the admission decision for it.",
        frozen.families.keys().collect::<Vec<_>>(),
        fresh.families.keys().collect::<Vec<_>>()
    );
    let frozen = frozen.entries()?;
    let fresh = fresh.entries()?;
    let missing: Vec<_> = frozen
        .keys()
        .filter(|key| !fresh.contains_key(*key))
        .collect();
    let added: Vec<_> = fresh
        .keys()
        .filter(|key| !frozen.contains_key(*key))
        .collect();
    ensure!(
        missing.is_empty() && added.is_empty(),
        "{artifact}: the writer no longer produces the pre-reset rows; missing {missing:?}, added {added:?}. \
         Keep the frozen source and replace this check with the admission decision for it."
    );
    for (entry, expected) in &frozen {
        let produced = &fresh[entry];
        let mut expected = expected.clone();
        let mut produced = produced.clone();
        ensure!(
            expected.len() == produced.len(),
            "{artifact}: {entry} changed length from {} to {} bytes",
            expected.len(),
            produced.len()
        );
        for &(start, end) in volatile.get(entry).map_or(&[][..], Vec::as_slice) {
            ensure!(
                end <= expected.len(),
                "{artifact}: {entry} volatile range exceeds its bytes"
            );
            expected[start..end].fill(0);
            produced[start..end].fill(0);
        }
        ensure!(
            expected == produced,
            "{artifact}: {entry} changed outside its volatile ranges. \
             Keep the frozen source and replace this check with the admission decision for it."
        );
    }
    Ok(())
}

/// Source versions and identity bytes recorded for each fixture.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Provenance {
    /// Whether the fixtures were captured from a release or a candidate build.
    pub(super) evidence: String,
    /// What the evidence label means for these fixtures.
    pub(super) evidence_scope: String,
    /// Commit whose writers produced the fixtures.
    pub(super) source_commit: String,
    /// Newest release tag the source commit descends from.
    pub(super) source_release_ancestor: String,
    /// Workspace package version of the source commit.
    pub(super) workspace_version: String,
    /// Command that captures missing fixtures.
    pub(super) capture_command: String,
    /// One entry for each fixture file.
    pub(super) artifacts: BTreeMap<String, ArtifactProvenance>,
}

/// One fixture file and the versions it was written under.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ArtifactProvenance {
    /// Fixture file relative to the fixture directory.
    pub(super) file: String,
    /// SHA-256 of the fixture file bytes.
    pub(super) sha256: String,
    /// Each version constant the writer stamped, by its Rust name.
    pub(super) source_versions: BTreeMap<String, u64>,
    /// How a classifier recognizes this source before decoding any record.
    pub(super) identity: String,
    /// Byte ranges the writer randomizes, by row or file.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) volatile: VolatileRanges,
    /// Families the scenario cannot populate through a public writer path.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) empty_families: Vec<String>,
    /// Version numbers the frozen bytes carry, by where they are read. The
    /// identity checks read each one from the frozen source, not from code.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) embedded_versions: BTreeMap<String, u64>,
}

pub(super) fn provenance() -> Result<Provenance> {
    let path = fixture_path(PROVENANCE_FILE);
    let encoded = fs::read(&path).wrap_err_with(|| format!("reading {}", path.display()))?;
    Ok(serde_json::from_slice(&encoded)?)
}

pub(super) fn artifact_provenance(artifact: &str) -> Result<ArtifactProvenance> {
    provenance()?
        .artifacts
        .remove(artifact)
        .ok_or_else(|| eyre!("provenance.json has no entry for {artifact}"))
}

pub(super) fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Reads a frozen fixture and checks it against its recorded digest.
pub(super) fn read_frozen(artifact: &str) -> Result<Vec<u8>> {
    let recorded = artifact_provenance(artifact)?;
    let path = fixture_path(&recorded.file);
    let bytes = fs::read(&path).wrap_err_with(|| format!("reading {}", path.display()))?;
    ensure!(
        sha256_hex(&bytes) == recorded.sha256,
        "{artifact}: {} differs from its recorded digest; pre-reset sources are immutable",
        recorded.file
    );
    Ok(bytes)
}

/// Checks the versions read from the frozen bytes against the recorded ones.
///
/// Both maps must match exactly, so a missing field, an unread record, or a
/// changed number fails, rather than two absent fields comparing equal.
pub(super) fn require_embedded_versions(
    artifact: &str,
    read: &BTreeMap<String, u64>,
    recorded: &ArtifactProvenance,
) -> Result<()> {
    ensure!(
        !recorded.embedded_versions.is_empty(),
        "{artifact}: provenance.json records no embedded versions"
    );
    ensure!(
        *read == recorded.embedded_versions,
        "{artifact}: frozen bytes carry versions {read:?}, provenance.json records {:?}",
        recorded.embedded_versions
    );
    Ok(())
}

/// Reads the unsigned integer at a JSON pointer, refusing an absent field.
pub(super) fn json_u64(document: &serde_json::Value, pointer: &str) -> Result<u64> {
    document
        .pointer(pointer)
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| eyre!("{pointer} is absent or not an unsigned integer"))
}

/// Writes a fixture during capture when it does not exist yet, then returns
/// the checked-in bytes.
pub(super) fn capture_or_read(file: &str, encoded: &[u8]) -> Result<Vec<u8>> {
    let path = fixture_path(file);
    if capturing() && !path.try_exists()? {
        fs::create_dir_all(FIXTURE_DIRECTORY)?;
        fs::write(&path, encoded)?;
    }
    fs::read(&path).wrap_err_with(|| {
        format!(
            "reading {}; capture with ZINDER_TEST_WRITE_PRE_RESET_FIXTURES=1",
            path.display()
        )
    })
}

/// Records what capture observed for one artifact in the ignored `.tmp`
/// directory, so the reviewed `provenance.json` entry starts from evidence.
pub(super) fn draft_provenance(artifact: &str, draft: &ArtifactProvenance) -> Result<()> {
    if !capturing() {
        return Ok(());
    }
    let directory = Path::new("../../.tmp/pre-reset-provenance");
    fs::create_dir_all(directory)?;
    fs::write(
        directory.join(format!("{artifact}.json")),
        encode_json(draft)?,
    )?;
    Ok(())
}

/// Serializes a source as pretty JSON with a trailing newline.
pub(super) fn encode_json(source: &impl Serialize) -> Result<Vec<u8>> {
    let mut encoded = serde_json::to_vec_pretty(source)?;
    encoded.push(b'\n');
    Ok(encoded)
}

#[test]
fn provenance_covers_every_fixture_and_labels_its_evidence() -> Result<()> {
    let provenance = provenance()?;
    ensure!(
        provenance.evidence == "candidate",
        "only a capture from a published release binary may claim release evidence"
    );
    ensure!(
        provenance.source_commit.len() == 40,
        "record the full source commit"
    );
    let mut recorded: Vec<_> = provenance
        .artifacts
        .values()
        .map(|artifact| artifact.file.clone())
        .collect();
    recorded.push(PROVENANCE_FILE.to_owned());
    recorded.push("README.md".to_owned());
    recorded.sort();
    let mut present = Vec::new();
    for entry in fs::read_dir(FIXTURE_DIRECTORY)? {
        let name = entry?.file_name();
        present.push(
            name.to_str()
                .ok_or_else(|| eyre!("non-UTF-8 fixture name"))?
                .to_owned(),
        );
    }
    present.sort();
    ensure!(
        recorded == present,
        "fixture directory {present:?} differs from provenance.json {recorded:?}"
    );
    for (artifact, entry) in &provenance.artifacts {
        let bytes = fs::read(fixture_path(&entry.file))?;
        ensure!(
            sha256_hex(&bytes) == entry.sha256,
            "{artifact}: {} differs from its recorded digest",
            entry.file
        );
        ensure!(
            !entry.source_versions.is_empty() && !entry.identity.is_empty(),
            "{artifact}: record its source versions and identity"
        );
    }
    Ok(())
}

fn synthetic_source() -> RocksDbSource {
    RocksDbSource {
        families: BTreeMap::from([
            (
                "default".to_owned(),
                vec![("6b6579".to_owned(), "00112233".to_owned())],
            ),
            ("light_client_proof".to_owned(), Vec::new()),
        ]),
        files: BTreeMap::from([("manifest.json".to_owned(), "7b7d".to_owned())]),
    }
}

#[test]
fn writer_equivalence_refuses_any_change_outside_the_volatile_ranges() -> Result<()> {
    let frozen = synthetic_source();
    let volatile = VolatileRanges::from([("default/6b6579".to_owned(), vec![(1, 2)])]);
    require_equal_outside("synthetic", &frozen, &frozen.clone(), &volatile)?;
    let mut inside = frozen.clone();
    inside.families.insert(
        "default".to_owned(),
        vec![("6b6579".to_owned(), "00ff2233".to_owned())],
    );
    require_equal_outside("synthetic", &frozen, &inside, &volatile)?;
    let mut without_empty_family = frozen.clone();
    without_empty_family.families.remove("light_client_proof");
    let mut with_extra_empty_family = frozen.clone();
    with_extra_empty_family
        .families
        .insert("chain_event".to_owned(), Vec::new());
    let mut outside = frozen.clone();
    outside.families.insert(
        "default".to_owned(),
        vec![("6b6579".to_owned(), "00112234".to_owned())],
    );
    let mut changed_file = frozen.clone();
    changed_file
        .files
        .insert("manifest.json".to_owned(), "5b5d".to_owned());
    let mut extra_row = frozen.clone();
    extra_row.families.insert(
        "light_client_proof".to_owned(),
        vec![("00".to_owned(), String::new())],
    );
    for (description, fresh) in [
        ("a removed empty family", without_empty_family),
        ("an added empty family", with_extra_empty_family),
        ("a byte outside the volatile range", outside),
        ("a changed store file", changed_file),
        ("an added row", extra_row),
    ] {
        ensure!(
            require_equal_outside("synthetic", &frozen, &fresh, &volatile).is_err(),
            "writer equivalence accepted {description}"
        );
    }
    Ok(())
}
