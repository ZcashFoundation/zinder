//! Pre-reset `RocksDB` canonical store source.

use std::{collections::BTreeMap, ops::Range, path::Path};

use eyre::{Result, ensure, eyre};
use serde_json::Value;
use tempfile::TempDir;
use zinder_core::{BlockHeight, CanonicalReplayContract, Network};
use zinder_store::{
    CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION, CANONICAL_STORE_SCHEMA_VERSION,
    CanonicalReorgPolicy, CanonicalStoreRequirements, RawBlobRetention, RocksDbCanonicalSecondary,
    RocksDbResourceBudget,
};
use zinder_testkit::CanonicalWriterFixture;

use sha2::{Digest as _, Sha256};

use super::{
    ArtifactProvenance, RocksDbSource, VolatileRanges, artifact_provenance, capture_or_read,
    draft_provenance, encode_json, json_u64, merge_close_ranges, read_frozen,
    require_embedded_versions, require_equal_outside, scenario, sha256_hex, volatile_ranges,
};

pub(super) const ARTIFACT: &str = "canonical-rocksdb";
const FILE: &str = "canonical-rocksdb.json";
const STORE_CONTROL_KEY: &[u8] = b"store_control";
const CONSTRUCTION_MANIFEST: &str = "canonical-construction-manifest.v2.json";
const SEGMENTS_MANIFEST: &str = "segments-manifest.json";
/// Where the construction manifest's staged SST list starts, in its exact bytes.
const STAGED_SSTS_FIELD: &[u8] = b"\"staged_ssts\":[";
/// The field of a staged SST's size, in the manifest's exact bytes.
const STAGED_SIZE_FIELD: &[u8] = b"\"file_bytes\":";
/// The most a staged SST's size moves between two hosts. A host name is at
/// most 255 bytes, and its length prefix grows by at most one byte.
pub(super) const MAX_HOST_SIZE_SHIFT: i64 = 256;
/// The identity the pre-reset writer stamps, frozen here rather than read
/// from the live constant a reset may change.
const FROZEN_IDENTITY: &[u8] = b"canonical";
/// Domain of the construction manifest digest that `store_control` binds.
const CONSTRUCTION_MANIFEST_DIGEST_DOMAIN: &[u8] =
    b"zinder.canonical.construction-manifest.file.v2\0";
/// Version fields of the construction manifest.
const CONSTRUCTION_MANIFEST_VERSIONS: [&str; 6] = [
    "/format_version",
    "/build_plan/network_upgrade_activations_fingerprint_version",
    "/block_evidence/replay_format_version",
    "/block_evidence/block_digest_version",
    "/block_evidence/sequence_digest_version",
    "/subtree_evidence/sequence_digest_version",
];
/// Version fields of each settled segment in the segments manifest.
const SEGMENT_ENTRY_VERSIONS: [&str; 3] = [
    "/shielded_identity/artifact_schema_version",
    "/supplement_identity/artifact_schema_version",
    "/end_sequence_checkpoint/sequence_digest_version",
];

/// A closed canonical primary written by the scenario, kept with its directory.
pub(super) struct WrittenCanonical {
    pub(super) writer: CanonicalWriterFixture,
}

impl WrittenCanonical {
    pub(super) fn path(&self) -> &Path {
        self.writer.canonical_primary_path()
    }
}

/// Runs the scenario through the production writer and records spent outputs.
pub(super) fn write_canonical() -> Result<WrittenCanonical> {
    let writer = scenario::regtest_writer()?;
    writer.record_spent_outputs()?;
    Ok(WrittenCanonical { writer })
}

/// Captures a fresh store after closing its primary, so no write is pending.
pub(super) fn capture_closed(
    mut written: WrittenCanonical,
) -> Result<(RocksDbSource, WrittenCanonical)> {
    drop(written.writer.take_canonical_primary()?);
    let source = RocksDbSource::capture(written.path())?;
    Ok((source, written))
}

pub(super) fn frozen() -> Result<RocksDbSource> {
    Ok(serde_json::from_slice(&read_frozen(ARTIFACT)?)?)
}

/// The compiled versions a reader of this source must match.
pub(super) fn compiled_versions() -> BTreeMap<String, u64> {
    let contract = CanonicalReplayContract::CURRENT;
    BTreeMap::from([
        (
            "CANONICAL_STORE_SCHEMA_VERSION".to_owned(),
            u64::from(CANONICAL_STORE_SCHEMA_VERSION),
        ),
        (
            "CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION".to_owned(),
            u64::from(CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION),
        ),
        (
            "CanonicalBlockReplayFormatVersion".to_owned(),
            u64::from(contract.replay_format_version()),
        ),
        (
            "CanonicalBlockFactsDigestVersion".to_owned(),
            u64::from(contract.block_digest_version()),
        ),
        (
            "CanonicalBlockFactsSequenceDigestVersion".to_owned(),
            u64::from(contract.sequence_digest_version()),
        ),
    ])
}

/// Two independent runs locate the bytes the writer randomizes.
pub(super) fn fresh_with_volatile() -> Result<(RocksDbSource, VolatileRanges, WrittenCanonical)> {
    let (first, written) = capture_closed(write_canonical()?)?;
    let (second, _) = capture_closed(write_canonical()?)?;
    let mut volatile = volatile_ranges(&first, &second)?;
    merge_close_ranges(&mut volatile);
    Ok((first, volatile, written))
}

/// Reads every version number the frozen canonical source carries, without
/// the production decoders, keyed as `provenance.json` records them.
///
/// The edge snapshot payload is the same store format, so it reuses this.
pub(super) fn embedded_versions(source: &RocksDbSource) -> Result<BTreeMap<String, u64>> {
    let mut versions = BTreeMap::new();
    let control = source.row("default", STORE_CONTROL_KEY)?;
    ensure!(
        control.starts_with(FROZEN_IDENTITY),
        "store_control lost its identity prefix"
    );
    let schema = control
        .get(FROZEN_IDENTITY.len()..FROZEN_IDENTITY.len() + 2)
        .ok_or_else(|| eyre!("store_control ends before its schema version"))?;
    versions.insert(
        "default/store_control#schema_version".to_owned(),
        u64::from(u16::from_le_bytes([schema[0], schema[1]])),
    );
    let construction: Value = serde_json::from_slice(&source.file(CONSTRUCTION_MANIFEST)?)?;
    for pointer in CONSTRUCTION_MANIFEST_VERSIONS {
        versions.insert(
            format!("file:{CONSTRUCTION_MANIFEST}#{pointer}"),
            json_u64(&construction, pointer)?,
        );
    }
    let segments: Value = serde_json::from_slice(&source.file(SEGMENTS_MANIFEST)?)?;
    versions.insert(
        format!("file:{SEGMENTS_MANIFEST}#/schema_version"),
        json_u64(&segments, "/schema_version")?,
    );
    let entries = segments["entries"]
        .as_array()
        .ok_or_else(|| eyre!("{SEGMENTS_MANIFEST} has no entries"))?;
    for index in 0..entries.len() {
        for field in SEGMENT_ENTRY_VERSIONS {
            let pointer = format!("/entries/{index}{field}");
            versions.insert(
                format!("file:{SEGMENTS_MANIFEST}#{pointer}"),
                json_u64(&segments, &pointer)?,
            );
        }
    }
    Ok(versions)
}

#[test]
fn canonical_rocksdb_source_carries_its_pre_reset_identity_bytes() -> Result<()> {
    let source = frozen()?;
    let recorded = artifact_provenance(ARTIFACT)?;
    // Parse the frozen bytes without the production decoders: the identity,
    // then the little-endian schema version, then each manifest's versions.
    let versions = embedded_versions(&source)?;
    require_embedded_versions(ARTIFACT, &versions, &recorded)?;
    let schema = versions
        .get("default/store_control#schema_version")
        .copied()
        .unwrap_or_default();
    ensure!(
        Some(&schema)
            == recorded
                .source_versions
                .get("CANONICAL_STORE_SCHEMA_VERSION"),
        "store_control schema {schema} differs from provenance.json"
    );
    // A frozen version 1 header and this source both start with the
    // identity, so the pre-reset schema must never read as version 1.
    ensure!(
        schema > 1,
        "pre-reset schema {schema} collides with a reset version"
    );
    // store_control binds the frozen construction manifest bytes, so neither
    // can change without the other.
    bound_construction_digest(ARTIFACT, &source)?;
    let empty = source.empty_families();
    ensure!(
        empty == recorded.empty_families,
        "families without a row changed to {empty:?}"
    );
    Ok(())
}

#[test]
fn frozen_construction_binding_refuses_an_unbound_manifest_or_store_control() -> Result<()> {
    let source = frozen()?;
    let mut manifest = source.clone();
    let mut bytes = manifest.file(CONSTRUCTION_MANIFEST)?;
    bytes.push(b'\n');
    manifest
        .files
        .insert(CONSTRUCTION_MANIFEST.to_owned(), hex::encode(bytes));
    let mut control = source.clone();
    let range = bound_construction_digest(ARTIFACT, &source)?;
    let key = hex::encode(STORE_CONTROL_KEY);
    for (row_key, stored) in control.families.get_mut("default").into_iter().flatten() {
        if *row_key == key {
            let mut bytes = hex::decode(&*stored)?;
            bytes[range.start] ^= 1;
            *stored = hex::encode(bytes);
        }
    }
    for (description, changed) in [
        ("a changed construction manifest", manifest),
        ("a store_control bound to another digest", control),
    ] {
        ensure!(
            bound_construction_digest(ARTIFACT, &changed).is_err(),
            "the frozen binding accepted {description}"
        );
    }
    Ok(())
}

#[test]
fn canonical_rocksdb_writer_still_produces_the_pre_reset_source() -> Result<()> {
    let (fresh, volatile, _written) = fresh_with_volatile()?;
    let frozen = capture_or_read(FILE, &encode_json(&fresh)?)?;
    draft_provenance(
        ARTIFACT,
        &ArtifactProvenance {
            file: FILE.to_owned(),
            sha256: sha256_hex(&frozen),
            source_versions: compiled_versions(),
            identity: String::new(),
            volatile: volatile.clone(),
            empty_families: fresh
                .empty_families()
                .into_iter()
                .map(str::to_owned)
                .collect(),
            embedded_versions: BTreeMap::new(),
        },
    )?;
    let frozen: RocksDbSource = serde_json::from_slice(&frozen)?;
    let recorded = artifact_provenance(ARTIFACT)?;
    ensure!(
        recorded.source_versions == compiled_versions(),
        "{ARTIFACT}: compiled versions {:?} differ from the pre-reset source. \
         Keep the frozen source and replace this check with its admission decision.",
        compiled_versions()
    );
    require_within(&volatile, &recorded.volatile)?;
    let fresh = without_host_dependent_bytes(ARTIFACT, &frozen, &fresh)?;
    require_equal_outside(ARTIFACT, &frozen, &fresh, &recorded.volatile)
}

fn construction_manifest_digest(manifest: &[u8]) -> [u8; 32] {
    Sha256::new()
        .chain_update(CONSTRUCTION_MANIFEST_DIGEST_DOMAIN)
        .chain_update(manifest)
        .finalize()
        .into()
}

/// Reads the staged SST sizes the construction manifest records, in order.
fn staged_sst_sizes(manifest: &[u8]) -> Result<Vec<u64>> {
    let manifest: Value = serde_json::from_slice(manifest)?;
    let staged = manifest
        .get("staged_ssts")
        .and_then(Value::as_array)
        .filter(|staged| !staged.is_empty())
        .ok_or_else(|| eyre!("{CONSTRUCTION_MANIFEST} has no staged SSTs"))?;
    staged
        .iter()
        .map(|sst| {
            sst.get("file_bytes")
                .and_then(Value::as_u64)
                .ok_or_else(|| eyre!("a staged SST has no file size"))
        })
        .collect()
}

/// Offsets where `needle` starts in `bytes`.
fn occurrences(bytes: &[u8], needle: &[u8]) -> Vec<usize> {
    bytes
        .windows(needle.len())
        .enumerate()
        .filter(|(_, window)| *window == needle)
        .map(|(offset, _)| offset)
        .collect()
}

/// Locates the decimal literal of each staged SST size in the exact manifest
/// bytes, refusing a `file_bytes` field anywhere else.
fn staged_size_literals(manifest: &[u8]) -> Result<Vec<Range<usize>>> {
    let sizes = staged_sst_sizes(manifest)?;
    let staged = occurrences(manifest, STAGED_SSTS_FIELD);
    ensure!(
        staged.len() == 1,
        "{CONSTRUCTION_MANIFEST} names its staged SSTs {} times",
        staged.len()
    );
    let mut literals = Vec::with_capacity(sizes.len());
    let mut read = Vec::with_capacity(sizes.len());
    for field in occurrences(manifest, STAGED_SIZE_FIELD) {
        let start = field + STAGED_SIZE_FIELD.len();
        let digits = manifest[start..]
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        ensure!(
            field > staged[0] && digits > 0,
            "{CONSTRUCTION_MANIFEST} has a file size outside its staged SSTs"
        );
        read.push(std::str::from_utf8(&manifest[start..start + digits])?.parse::<u64>()?);
        literals.push(start..start + digits);
    }
    ensure!(
        read == sizes,
        "{CONSTRUCTION_MANIFEST} file sizes {read:?} are not its staged SST sizes {sizes:?}"
    );
    Ok(literals)
}

/// Returns the exact manifest bytes with every staged SST size moved by
/// `shift`, changing no other byte. Each size must be nonzero before and after.
pub(super) fn shift_staged_sizes(manifest: &[u8], shift: i64) -> Result<Vec<u8>> {
    let mut shifted = Vec::with_capacity(manifest.len());
    let mut copied = 0;
    for literal in staged_size_literals(manifest)? {
        let size: u64 = std::str::from_utf8(&manifest[literal.clone()])?.parse()?;
        let moved = i128::from(size) + i128::from(shift);
        ensure!(
            size > 0 && moved > 0,
            "a staged SST of {size} bytes cannot move by {shift}"
        );
        shifted.extend_from_slice(&manifest[copied..literal.start]);
        shifted.extend_from_slice(moved.to_string().as_bytes());
        copied = literal.end;
    }
    shifted.extend_from_slice(&manifest[copied..]);
    Ok(shifted)
}

/// Locates where `store_control` binds the store's own construction manifest.
///
/// The digest is SHA-256 over the frozen domain and the exact manifest bytes,
/// computed here rather than by the production code, and it must occur in
/// `store_control` exactly once.
pub(super) fn bound_construction_digest(
    artifact: &str,
    source: &RocksDbSource,
) -> Result<Range<usize>> {
    let digest = construction_manifest_digest(&source.file(CONSTRUCTION_MANIFEST)?);
    let control = source.row("default", STORE_CONTROL_KEY)?;
    let bound = occurrences(&control, &digest);
    let [offset] = bound[..] else {
        return Err(eyre!(
            "{artifact}: store_control binds its {CONSTRUCTION_MANIFEST} digest {} times",
            bound.len()
        ));
    };
    Ok(offset..offset + digest.len())
}

/// Replaces the bytes of `fresh` that depend on the host with the frozen
/// ones, after checking that only the host explains the difference.
///
/// `RocksDB` writes the host name into each table file's properties, so a
/// staged SST's size depends on the host name's length. The construction
/// manifest records those sizes, and `store_control` binds the manifest's
/// digest. Moving every fresh staged size back by the first one's shift must
/// reproduce the frozen manifest bytes exactly, the shift must fit a host
/// name, and the fresh `store_control` must bind the fresh manifest where the
/// frozen one binds the frozen one.
pub(super) fn without_host_dependent_bytes(
    artifact: &str,
    frozen: &RocksDbSource,
    fresh: &RocksDbSource,
) -> Result<RocksDbSource> {
    let frozen_manifest = frozen.file(CONSTRUCTION_MANIFEST)?;
    let fresh_manifest = fresh.file(CONSTRUCTION_MANIFEST)?;
    let shift = i128::from(staged_sst_sizes(&fresh_manifest)?[0])
        - i128::from(staged_sst_sizes(&frozen_manifest)?[0]);
    ensure!(
        shift.abs() <= i128::from(MAX_HOST_SIZE_SHIFT),
        "{artifact}: staged SST sizes moved by {shift} bytes, more than a host name explains"
    );
    ensure!(
        shift_staged_sizes(&fresh_manifest, i64::try_from(-shift)?)? == frozen_manifest,
        "{artifact}: {CONSTRUCTION_MANIFEST} differs from the frozen bytes by more than one \
         host-name shift of its staged SST sizes. \
         Keep the frozen source and replace this check with the admission decision for it."
    );
    let frozen_digest = construction_manifest_digest(&frozen_manifest);
    let digest_range = bound_construction_digest(artifact, frozen)?;
    let mut fresh_control = fresh.row("default", STORE_CONTROL_KEY)?;
    ensure!(
        fresh_control.get(digest_range.clone())
            == Some(&construction_manifest_digest(&fresh_manifest)[..]),
        "{artifact}: the fresh store_control does not bind the fresh {CONSTRUCTION_MANIFEST}"
    );
    fresh_control[digest_range].copy_from_slice(&frozen_digest);
    let mut normalized = fresh.clone();
    normalized.files.insert(
        CONSTRUCTION_MANIFEST.to_owned(),
        hex::encode(&frozen_manifest),
    );
    let key = hex::encode(STORE_CONTROL_KEY);
    let control = normalized
        .families
        .get_mut("default")
        .and_then(|rows| rows.iter_mut().find(|(row_key, _)| *row_key == key))
        .ok_or_else(|| eyre!("{artifact}: missing store_control"))?;
    control.1 = hex::encode(fresh_control);
    Ok(normalized)
}

/// Rewrites `source` as a writer on a host whose name is `shift` bytes
/// longer would produce it.
///
/// The manifest keeps its exact formatting. `change` then edits its bytes,
/// and `store_control` is rebound to the result.
pub(super) fn from_another_host(
    mut source: RocksDbSource,
    shift: i64,
    change: impl FnOnce(&mut Vec<u8>) -> Result<()>,
) -> Result<RocksDbSource> {
    let manifest = source.file(CONSTRUCTION_MANIFEST)?;
    let mut moved = shift_staged_sizes(&manifest, shift)?;
    change(&mut moved)?;
    let old_digest = construction_manifest_digest(&manifest);
    let new_digest = construction_manifest_digest(&moved);
    source
        .files
        .insert(CONSTRUCTION_MANIFEST.to_owned(), hex::encode(&moved));
    let key = hex::encode(STORE_CONTROL_KEY);
    for (row_key, stored) in source
        .families
        .get_mut("default")
        .ok_or_else(|| eyre!("no default family"))?
    {
        if *row_key == key {
            *stored = stored.replace(&hex::encode(old_digest), &hex::encode(new_digest));
        }
    }
    Ok(source)
}

fn compare_with_frozen(fresh: &RocksDbSource) -> Result<()> {
    let frozen = frozen()?;
    let recorded = artifact_provenance(ARTIFACT)?;
    let fresh = without_host_dependent_bytes(ARTIFACT, &frozen, fresh)?;
    require_equal_outside(ARTIFACT, &frozen, &fresh, &recorded.volatile)
}

/// Replaces the one occurrence of `from` in `bytes` with `to`.
fn replace_once(bytes: &mut Vec<u8>, from: &[u8], to: &[u8]) -> Result<()> {
    let found = occurrences(bytes, from);
    let [offset] = found[..] else {
        return Err(eyre!("expected one {:?}", String::from_utf8_lossy(from)));
    };
    bytes.splice(offset..offset + from.len(), to.iter().copied());
    Ok(())
}

#[test]
fn canonical_writer_equivalence_accepts_another_host_name_length() -> Result<()> {
    for shift in [0, 17, -5, MAX_HOST_SIZE_SHIFT, -MAX_HOST_SIZE_SHIFT] {
        compare_with_frozen(&from_another_host(frozen()?, shift, |_| Ok(()))?)?;
    }
    Ok(())
}

#[test]
fn canonical_writer_equivalence_refuses_changes_a_host_cannot_explain() -> Result<()> {
    let refused = |description: &str, fresh: Result<RocksDbSource>| -> Result<()> {
        ensure!(
            compare_with_frozen(&fresh?).is_err(),
            "writer equivalence accepted {description}"
        );
        Ok(())
    };
    refused(
        "a shift longer than any host name",
        from_another_host(frozen()?, MAX_HOST_SIZE_SHIFT + 1, |_| Ok(())),
    )?;
    refused(
        "a changed staged SST entry count",
        from_another_host(frozen()?, 17, |manifest| {
            let field = b"\"entry_count\":";
            let offset = occurrences(manifest, field)
                .first()
                .copied()
                .ok_or_else(|| eyre!("no entry count"))?;
            let digit = offset + field.len();
            manifest[digit] = if manifest[digit] == b'9' { b'8' } else { b'9' };
            Ok(())
        }),
    )?;
    refused(
        "one staged SST moving alone",
        from_another_host(frozen()?, 17, |manifest| {
            let literal = staged_size_literals(manifest)?
                .pop()
                .ok_or_else(|| eyre!("no staged SST"))?;
            let size: u64 = std::str::from_utf8(&manifest[literal.clone()])?.parse()?;
            manifest.splice(literal, (size + 1).to_string().into_bytes());
            Ok(())
        }),
    )?;
    refused(
        "a changed logical byte count",
        from_another_host(frozen()?, 0, |manifest| {
            let evidence: Value = serde_json::from_slice(manifest)?;
            let logical = json_u64(&evidence, "/block_evidence/logical_bytes")?;
            let from = format!("\"logical_bytes\":{logical},");
            let to = format!("\"logical_bytes\":{},", logical + 1);
            replace_once(manifest, from.as_bytes(), to.as_bytes())
        }),
    )?;
    Ok(())
}

#[test]
fn canonical_writer_equivalence_refuses_reformatted_manifest_bytes() -> Result<()> {
    // Each change rebinds store_control, so only the exact bytes refuse it.
    let refused = |description: &str, fresh: Result<RocksDbSource>| -> Result<()> {
        ensure!(
            compare_with_frozen(&fresh?).is_err(),
            "writer equivalence accepted {description}"
        );
        Ok(())
    };
    refused(
        "a pretty-printed manifest",
        from_another_host(frozen()?, 17, |manifest| {
            *manifest = serde_json::to_vec_pretty(&serde_json::from_slice::<Value>(manifest)?)?;
            Ok(())
        }),
    )?;
    refused(
        "a manifest with reordered fields",
        from_another_host(frozen()?, 17, |manifest| {
            let reordered: BTreeMap<String, Value> = serde_json::from_slice(manifest)?;
            *manifest = serde_json::to_vec(&reordered)?;
            Ok(())
        }),
    )?;
    refused(
        "a trailing newline",
        from_another_host(frozen()?, 17, |manifest| {
            manifest.push(b'\n');
            Ok(())
        }),
    )?;
    refused(
        "a file size outside the staged SSTs",
        from_another_host(frozen()?, 17, |manifest| {
            replace_once(
                manifest,
                b"{\"format_version\":2,",
                b"{\"file_bytes\":1,\"format_version\":2,",
            )
        }),
    )
}

#[test]
fn canonical_writer_equivalence_refuses_an_unbound_store_control() -> Result<()> {
    let refused = |description: &str, fresh: RocksDbSource| -> Result<()> {
        ensure!(
            compare_with_frozen(&fresh).is_err(),
            "writer equivalence accepted {description}"
        );
        Ok(())
    };
    let mut unbound = from_another_host(frozen()?, 17, |_| Ok(()))?;
    unbound.files.insert(
        CONSTRUCTION_MANIFEST.to_owned(),
        hex::encode(from_another_host(frozen()?, 18, |_| Ok(()))?.file(CONSTRUCTION_MANIFEST)?),
    );
    refused("a store_control bound to another manifest", unbound)?;
    let mut flipped = from_another_host(frozen()?, 17, |_| Ok(()))?;
    let key = hex::encode(STORE_CONTROL_KEY);
    for (row_key, stored) in flipped
        .families
        .get_mut("default")
        .ok_or_else(|| eyre!("no default family"))?
    {
        if *row_key == key {
            let mut bytes = hex::decode(&*stored)?;
            let last = bytes.len() - 1;
            bytes[last] ^= 1;
            *stored = hex::encode(bytes);
        }
    }
    refused("a store_control byte outside the bound digest", flipped)
}

/// Every byte two runs disagree on must lie in a recorded volatile range.
pub(super) fn require_within(observed: &VolatileRanges, recorded: &VolatileRanges) -> Result<()> {
    for (entry, spans) in observed {
        let allowed = recorded.get(entry).map_or(&[][..], Vec::as_slice);
        for &(start, end) in spans {
            ensure!(
                allowed.iter().any(|&(from, to)| from <= start && end <= to),
                "{entry}: bytes {start}..{end} vary between writer runs but are not recorded as volatile"
            );
        }
    }
    Ok(())
}

#[test]
fn canonical_rocksdb_source_is_admitted_by_the_pre_reset_reader() -> Result<()> {
    let directory = TempDir::new()?;
    let restored = directory.path().join("canonical");
    frozen()?.restore(&restored)?;
    let written = write_canonical()?;
    let (_, written) = capture_closed(written)?;
    let open = |primary: &Path, secondary: &str| {
        RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
            primary,
            directory.path().join(secondary),
            Network::ZcashRegtest,
            CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
            CanonicalReorgPolicy::new(scenario::REORG_WINDOW_BLOCKS)?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .map_err(eyre::Report::from)
    };
    let from_fixture = open(&restored, "fixture-secondary")?;
    let from_writer = open(written.path(), "writer-secondary")?;
    let tip = from_fixture.event_fence().visible_tip();
    ensure!(tip.height == scenario::TIP, "restored tip is {tip:?}");
    ensure!(
        format!("{:?}", from_fixture.event_fence()) == format!("{:?}", from_writer.event_fence()),
        "restored fence differs from the writer's"
    );
    ensure!(
        from_fixture.sealed_segment_ends() == from_writer.sealed_segment_ends()
            && !from_fixture.sealed_segment_ends().is_empty(),
        "restored store lost its sealed segment"
    );
    for height in scenario::FIRST_RETAINED.value()..=tip.height.value() {
        let height = BlockHeight::new(height);
        ensure!(
            from_fixture.block_header_at(height)? == from_writer.block_header_at(height)?,
            "header at {height:?} differs"
        );
    }
    let replay = |reader: &RocksDbCanonicalSecondary| -> Result<Vec<String>> {
        reader
            .scan_canonical_replay()?
            .map(|block| Ok(format!("{:?}", block?)))
            .collect()
    };
    let replayed = replay(&from_fixture)?;
    ensure!(!replayed.is_empty(), "restored store replays no block");
    ensure!(replayed == replay(&from_writer)?, "restored replay differs");
    Ok(())
}
