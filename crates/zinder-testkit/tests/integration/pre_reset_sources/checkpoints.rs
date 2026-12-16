//! Pre-reset signed edge snapshot.
//!
//! An edge snapshot is a signed `manifest.v1.json`, its detached signature,
//! and a physical checkpoint of a canonical store. The checkpoint's table
//! files carry engine session identifiers, so this fixture keeps the exact
//! manifest and signature bytes and a logical copy of the checkpoint. The
//! manifest's engine file digests therefore describe the original physical
//! files, not a restored copy; its other store files are frozen exactly.

use std::{collections::BTreeMap, fs, path::Path};

use eyre::{Result, ensure, eyre};
use ring::signature::{Ed25519KeyPair, KeyPair as _};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tempfile::TempDir;
use zinder_core::{BlockHeight, Network};
use zinder_store::{
    CANONICAL_STORE_SCHEMA_VERSION, CanonicalReorgPolicy, CanonicalStoreRequirements,
    RawBlobRetention, RocksDbCanonicalSecondary, RocksDbResourceBudget,
    edge_snapshot::{
        EdgeSnapshotManifest, EdgeSnapshotStoreConfig, MANIFEST_FILE, SIGNATURE_FILE,
        export_edge_snapshot,
    },
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, sample_regtest_upgrade_activations,
};

use super::{
    ArtifactProvenance, RocksDbSource, artifact_provenance, canonical, capture_or_read,
    draft_provenance, encode_json, is_engine_file, json_u64, merge_close_ranges, read_frozen,
    require_embedded_versions, require_equal_outside, sha256_hex, volatile_ranges,
};

const ARTIFACT: &str = "edge-snapshot";
const FILE: &str = "edge-snapshot.json";
const PAYLOAD_DIRECTORY: &str = "canonical-rocksdb";
const SNAPSHOT_HEIGHT: u32 = 4096;
const FORMAT: &str = "zinder-edge-snapshot.v1";
/// Ed25519 PKCS#8 v1 prefix for a bare 32-byte seed.
const PKCS8_V1_SEED_PREFIX: [u8; 16] = [
    0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20,
];
/// Public test seed, so the signature over a given manifest is reproducible.
const SIGNING_SEED: [u8; 32] = [0x5a; 32];

/// The signed manifest, its signature, and a logical copy of the checkpoint.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct EdgeSnapshotSource {
    /// Exact `manifest.v1.json` bytes as UTF-8.
    manifest: String,
    /// Detached signature over the manifest, hex encoded.
    signature: String,
    /// Public key that verifies the signature, hex encoded.
    trusted_key: String,
    /// Rows and store files of the exported canonical checkpoint.
    payload: RocksDbSource,
}

fn signing_key_pkcs8() -> Vec<u8> {
    [&PKCS8_V1_SEED_PREFIX[..], &SIGNING_SEED].concat()
}

fn trusted_key() -> Result<[u8; 32]> {
    let pair = Ed25519KeyPair::from_pkcs8_maybe_unchecked(&signing_key_pkcs8())
        .map_err(|_| eyre!("invalid test signing key"))?;
    Ok(pair.public_key().as_ref().try_into()?)
}

/// Publishes one settled, segment-aligned block and exports it.
fn export(directory: &Path) -> Result<EdgeSnapshotSource> {
    fs::create_dir_all(directory)?;
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(SNAPSHOT_HEIGHT);
    let baseline = CanonicalBaseline::new(&chain)
        .with_history_floor(BlockHeight::new(SNAPSHOT_HEIGHT - 1))
        .with_reorg_policy(CanonicalReorgPolicy::new(
            super::scenario::REORG_WINDOW_BLOCKS,
        )?);
    let mut writer =
        CanonicalWriterFixture::publish(&baseline, &sample_regtest_upgrade_activations())?;
    let mut owner = writer.take_canonical_primary()?;
    let key = directory.join("signer.der");
    fs::write(&key, signing_key_pkcs8())?;
    let bundle = directory.join("bundle");
    export_edge_snapshot(&mut owner, &bundle, &key)?;
    Ok(EdgeSnapshotSource {
        manifest: String::from_utf8(fs::read(bundle.join(MANIFEST_FILE))?)?,
        signature: hex::encode(fs::read(bundle.join(SIGNATURE_FILE))?),
        trusted_key: hex::encode(trusted_key()?),
        payload: RocksDbSource::capture(&bundle.join(PAYLOAD_DIRECTORY))?,
    })
}

fn frozen() -> Result<EdgeSnapshotSource> {
    Ok(serde_json::from_slice(&read_frozen(ARTIFACT)?)?)
}

fn compiled_versions() -> BTreeMap<String, u64> {
    BTreeMap::from([(
        "CANONICAL_STORE_SCHEMA_VERSION".to_owned(),
        u64::from(CANONICAL_STORE_SCHEMA_VERSION),
    )])
}

/// Drops the engine files from the manifest's inventory.
///
/// `RocksDB` numbers its table, log, `MANIFEST`, and `OPTIONS` files per
/// session, so their names and digests vary between exports. The files the
/// store keeps beside them keep their exact path, size, and digest.
fn stable_manifest(manifest: &str) -> Result<Value> {
    let mut manifest: Value = serde_json::from_str(manifest)?;
    let files = manifest
        .get_mut("files")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| eyre!("manifest has no file inventory"))?;
    let mut kept = Vec::new();
    for file in files.drain(..) {
        let path = file["path"]
            .as_str()
            .ok_or_else(|| eyre!("manifest file entry has no path"))?;
        let name = path.rsplit('/').next().unwrap_or(path);
        if !is_engine_file(name) {
            kept.push(file);
        }
    }
    ensure!(!kept.is_empty(), "manifest lists no store file");
    *files = kept;
    Ok(manifest)
}

#[test]
fn edge_snapshot_source_carries_its_legacy_version_1_identity() -> Result<()> {
    let source = frozen()?;
    let recorded = artifact_provenance(ARTIFACT)?;
    // Parse the frozen manifest without the production decoder. Its file
    // name, format string, and signature domain all say "v1" although no
    // frozen header exists, so a classifier must read the embedded canonical
    // schema to tell it from a reset version 1 snapshot.
    let manifest: Value = serde_json::from_str(&source.manifest)?;
    ensure!(manifest["format"] == FORMAT, "edge snapshot format changed");
    let mut versions = canonical::embedded_versions(&source.payload)?;
    let schema = json_u64(&manifest, "/anchors/canonical_schema_version")?;
    versions.insert(
        format!("{MANIFEST_FILE}#/anchors/canonical_schema_version"),
        schema,
    );
    require_embedded_versions(ARTIFACT, &versions, &recorded)?;
    ensure!(
        Some(&schema)
            == recorded
                .source_versions
                .get("CANONICAL_STORE_SCHEMA_VERSION"),
        "anchored canonical schema {schema} differs from provenance.json"
    );
    ensure!(
        schema > 1,
        "anchored schema {schema} collides with a reset version"
    );
    // Every store file the signed manifest lists is frozen with the same
    // bytes; only the engine files are left to the logical rows.
    let mut listed = Vec::new();
    for file in stable_manifest(&source.manifest)?["files"]
        .as_array()
        .ok_or_else(|| eyre!("manifest has no file inventory"))?
    {
        let path = file["path"]
            .as_str()
            .ok_or_else(|| eyre!("manifest file entry has no path"))?;
        let relative = path
            .strip_prefix(&format!("{PAYLOAD_DIRECTORY}/"))
            .ok_or_else(|| eyre!("{path} left the {PAYLOAD_DIRECTORY} directory"))?;
        let bytes = source.payload.file(relative)?;
        let digest: Vec<u8> = serde_json::from_value(file["sha256"].clone())?;
        ensure!(
            file["bytes"].as_u64() == Some(u64::try_from(bytes.len())?)
                && hex::encode(digest) == sha256_hex(&bytes),
            "{path} differs from the signed manifest"
        );
        listed.push(relative.to_owned());
    }
    ensure!(
        listed.iter().eq(source.payload.files.keys()),
        "frozen store files {:?} differ from the signed manifest {listed:?}",
        source.payload.files.keys().collect::<Vec<_>>()
    );
    ensure!(
        source.payload.empty_families() == recorded.empty_families,
        "families without a row changed to {:?}",
        source.payload.empty_families()
    );
    Ok(())
}

#[test]
fn edge_snapshot_exporter_still_produces_the_pre_reset_source() -> Result<()> {
    let directory = TempDir::new()?;
    let first = export(&directory.path().join("first"))?;
    let second = export(&directory.path().join("second"))?;
    let mut volatile = volatile_ranges(&first.payload, &second.payload)?;
    merge_close_ranges(&mut volatile);
    let frozen = capture_or_read(FILE, &encode_json(&first)?)?;
    draft_provenance(
        ARTIFACT,
        &ArtifactProvenance {
            file: FILE.to_owned(),
            sha256: sha256_hex(&frozen),
            source_versions: compiled_versions(),
            identity: String::new(),
            volatile: volatile.clone(),
            empty_families: first
                .payload
                .empty_families()
                .into_iter()
                .map(str::to_owned)
                .collect(),
            embedded_versions: BTreeMap::new(),
        },
    )?;
    let frozen: EdgeSnapshotSource = serde_json::from_slice(&frozen)?;
    let recorded = artifact_provenance(ARTIFACT)?;
    ensure!(
        recorded.source_versions == compiled_versions(),
        "{ARTIFACT}: compiled versions {:?} differ from the pre-reset source. \
         Keep the frozen source and replace this check with its admission decision.",
        compiled_versions()
    );
    ensure!(
        stable_manifest(&frozen.manifest)? == stable_manifest(&first.manifest)?,
        "{ARTIFACT}: the exporter's manifest anchors or inventory changed"
    );
    canonical::require_within(&volatile, &recorded.volatile)?;
    require_equal_outside(
        ARTIFACT,
        &frozen.payload,
        &first.payload,
        &recorded.volatile,
    )
}

#[test]
fn edge_snapshot_source_is_verified_and_admitted_by_the_pre_reset_reader() -> Result<()> {
    let source = frozen()?;
    let trusted: [u8; 32] = hex::decode(&source.trusted_key)?.as_slice().try_into()?;
    let manifest = EdgeSnapshotManifest::verify(
        source.manifest.as_bytes(),
        &hex::decode(&source.signature)?,
        &[trusted],
    )?;
    let activations = sample_regtest_upgrade_activations();
    let reorg_policy = CanonicalReorgPolicy::new(super::scenario::REORG_WINDOW_BLOCKS)?;
    manifest.validate_store_config(&EdgeSnapshotStoreConfig {
        activations: &activations,
        raw_blob_retention: RawBlobRetention::None,
        light_client_proofs: false,
        reorg_policy,
        required_first_available_height: BlockHeight::new(SNAPSHOT_HEIGHT),
        resource_budget: RocksDbResourceBudget::for_local_tests(),
    })?;
    let mut tampered = source.manifest.clone().into_bytes();
    let last = tampered
        .iter()
        .rposition(u8::is_ascii_digit)
        .ok_or_else(|| eyre!("manifest has no digit"))?;
    tampered[last] = if tampered[last] == b'0' { b'1' } else { b'0' };
    ensure!(
        EdgeSnapshotManifest::verify(&tampered, &hex::decode(&source.signature)?, &[trusted])
            .is_err(),
        "a changed manifest kept its signature"
    );
    let directory = TempDir::new()?;
    let restored = directory.path().join(PAYLOAD_DIRECTORY);
    source.payload.restore(&restored)?;
    let reader = RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
        &restored,
        directory.path().join("secondary"),
        Network::ZcashRegtest,
        CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
        reorg_policy,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let tip = reader.event_fence().visible_tip();
    let anchored: Value = serde_json::from_str(&source.manifest)?;
    ensure!(
        u64::from(tip.height.value())
            == anchored["anchors"]["snapshot"]["height"]
                .as_u64()
                .unwrap_or_default()
            && tip.height == BlockHeight::new(SNAPSHOT_HEIGHT),
        "restored payload tip {tip:?} differs from the signed anchor"
    );
    Ok(())
}
