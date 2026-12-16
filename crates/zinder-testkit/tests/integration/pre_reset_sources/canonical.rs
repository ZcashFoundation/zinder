//! Pre-reset `RocksDB` canonical store source.

use std::{collections::BTreeMap, path::Path};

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
/// The identity the pre-reset writer stamps, frozen here rather than read
/// from the live constant a reset may change.
const FROZEN_IDENTITY: &[u8] = b"canonical";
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
    let empty = source.empty_families();
    ensure!(
        empty == recorded.empty_families,
        "families without a row changed to {empty:?}"
    );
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
    require_equal_outside(ARTIFACT, &frozen, &fresh, &recorded.volatile)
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
