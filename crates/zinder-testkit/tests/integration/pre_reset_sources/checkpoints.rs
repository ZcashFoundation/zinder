//! Pre-reset signed edge snapshot.
//!
//! An edge snapshot is a signed `manifest.v1.json`, its detached signature,
//! and a physical checkpoint of a canonical store. The checkpoint's table
//! files carry engine session identifiers, so this fixture keeps the exact
//! manifest and signature bytes and a logical copy of the checkpoint. The
//! manifest's engine file digests therefore describe the original physical
//! files, not a restored copy; its other store files are frozen exactly.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Component, Path},
};

use eyre::{Result, ensure, eyre};
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair as _, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use zinder_core::{BlockHeight, Network};
use zinder_store::{
    CANONICAL_STORE_SCHEMA_VERSION, CanonicalReorgPolicy, CanonicalStoreRequirements,
    RawBlobRetention, RocksDbCanonicalSecondary, RocksDbResourceBudget,
    edge_snapshot::{EdgeSnapshotManifest, EdgeSnapshotStoreConfig, export_edge_snapshot},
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
/// The manifest file name the pre-reset exporter writes, frozen here rather
/// than read from the live constant a reset may rename.
const FROZEN_MANIFEST_FILE: &str = "manifest.v1.json";
/// The detached signature file name the pre-reset exporter writes, frozen
/// here rather than read from the live constant a reset may rename.
const FROZEN_SIGNATURE_FILE: &str = "manifest.v1.sig";
/// Every entry the pre-reset exporter leaves in a bundle directory, in order.
const FROZEN_BUNDLE_ENTRIES: [&str; 3] = [
    PAYLOAD_DIRECTORY,
    FROZEN_MANIFEST_FILE,
    FROZEN_SIGNATURE_FILE,
];
/// Ed25519 PKCS#8 v1 prefix for a bare 32-byte seed.
const PKCS8_V1_SEED_PREFIX: [u8; 16] = [
    0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20,
];
/// Public test seed, so the signature over a given manifest is reproducible.
const SIGNING_SEED: [u8; 32] = [0x5a; 32];
/// The domain the pre-reset exporter signs ahead of the manifest bytes,
/// frozen here rather than read from the exporter a reset may change.
const FROZEN_SIGNATURE_DOMAIN: &[u8] = b"zinder-edge-snapshot.v1\0";
/// The fields of each inventory entry the pre-reset exporter writes.
const INVENTORY_FIELDS: [&str; 3] = ["bytes", "path", "sha256"];
/// Store files whose size and digest follow the host name.
///
/// The construction manifest records the staged SST sizes. The canonical
/// check verifies its bytes, so the layout leaves out only its size and digest.
const HOST_DEPENDENT_FILES: [&str; 1] = ["canonical-construction-manifest.v2.json"];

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

/// The test key, derived from the bare seed rather than the PKCS#8 document
/// the exporter reads, so a wrong encoding cannot agree with itself.
fn seed_key(seed: &[u8; 32]) -> Result<Ed25519KeyPair> {
    Ed25519KeyPair::from_seed_unchecked(seed).map_err(|_| eyre!("invalid test seed"))
}

/// Signs `manifest` under `domain` with the key from `seed`, hex encoded.
fn sign_with(seed: &[u8; 32], domain: &[u8], manifest: &str) -> Result<String> {
    let message = [domain, manifest.as_bytes()].concat();
    Ok(hex::encode(seed_key(seed)?.sign(&message)))
}

/// Checks an export's signature without the production verifier.
///
/// The exported key must be the test seed's, and the detached signature must
/// verify under it over the frozen domain followed by the exact manifest bytes.
fn require_signed(source: &EdgeSnapshotSource) -> Result<()> {
    let expected = seed_key(&SIGNING_SEED)?;
    ensure!(
        hex::decode(&source.trusted_key)? == expected.public_key().as_ref(),
        "{ARTIFACT}: exported key {} is not the test seed's",
        source.trusted_key
    );
    let message = [FROZEN_SIGNATURE_DOMAIN, source.manifest.as_bytes()].concat();
    UnparsedPublicKey::new(&ED25519, expected.public_key().as_ref())
        .verify(&message, &hex::decode(&source.signature)?)
        .map_err(|_| eyre!("{ARTIFACT}: the signature does not verify the manifest bytes"))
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
    read_bundle(&bundle)
}

/// Reads an exported bundle by the frozen file names, after checking that
/// the bundle holds exactly those entries.
fn read_bundle(bundle: &Path) -> Result<EdgeSnapshotSource> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(bundle)? {
        let name = entry?.file_name();
        entries.push(
            name.to_str()
                .ok_or_else(|| eyre!("non-UTF-8 bundle entry"))?
                .to_owned(),
        );
    }
    entries.sort();
    ensure!(
        entries.iter().map(String::as_str).eq(FROZEN_BUNDLE_ENTRIES),
        "{ARTIFACT}: the exporter wrote {entries:?}, not the pre-reset {FROZEN_BUNDLE_ENTRIES:?}. \
         Keep the frozen source and replace this check with its admission decision."
    );
    ensure!(
        bundle.join(FROZEN_MANIFEST_FILE).is_file()
            && bundle.join(FROZEN_SIGNATURE_FILE).is_file()
            && bundle.join(PAYLOAD_DIRECTORY).is_dir(),
        "{ARTIFACT}: a bundle entry has the wrong file type"
    );
    Ok(EdgeSnapshotSource {
        manifest: String::from_utf8(fs::read(bundle.join(FROZEN_MANIFEST_FILE))?)?,
        signature: hex::encode(fs::read(bundle.join(FROZEN_SIGNATURE_FILE))?),
        trusted_key: hex::encode(trusted_key()?),
        payload: RocksDbSource::capture(&bundle.join(PAYLOAD_DIRECTORY))?,
    })
}

/// Writes `source` as a bundle directory under the given file names.
fn write_bundle(
    source: &EdgeSnapshotSource,
    bundle: &Path,
    manifest_file: &str,
    signature_file: &str,
) -> Result<()> {
    fs::create_dir_all(bundle)?;
    fs::write(bundle.join(manifest_file), &source.manifest)?;
    fs::write(bundle.join(signature_file), hex::decode(&source.signature)?)?;
    source.payload.restore(&bundle.join(PAYLOAD_DIRECTORY))
}

#[test]
fn edge_snapshot_bundle_reader_requires_the_pre_reset_file_names() -> Result<()> {
    let source = frozen()?;
    let directory = TempDir::new()?;
    let bundle = directory.path().join("frozen-names");
    write_bundle(
        &source,
        &bundle,
        FROZEN_MANIFEST_FILE,
        FROZEN_SIGNATURE_FILE,
    )?;
    let read = read_bundle(&bundle)?;
    ensure!(
        read.manifest == source.manifest && read.signature == source.signature,
        "the bundle reader changed the frozen manifest or signature bytes"
    );
    require_signed(&read)?;
    for (description, manifest_file, signature_file) in [
        (
            "a renamed manifest",
            "manifest.v2.json",
            FROZEN_SIGNATURE_FILE,
        ),
        (
            "a renamed signature",
            FROZEN_MANIFEST_FILE,
            "manifest.v2.sig",
        ),
        ("both files renamed", "manifest.json", "manifest.sig"),
    ] {
        let bundle = directory.path().join(description.replace(' ', "-"));
        write_bundle(&source, &bundle, manifest_file, signature_file)?;
        ensure!(
            read_bundle(&bundle).is_err(),
            "the bundle reader accepted {description}"
        );
    }
    let extra = directory.path().join("extra-entry");
    write_bundle(&source, &extra, FROZEN_MANIFEST_FILE, FROZEN_SIGNATURE_FILE)?;
    fs::write(extra.join("manifest.v2.json"), &source.manifest)?;
    ensure!(
        read_bundle(&extra).is_err(),
        "the bundle reader accepted an extra manifest"
    );
    Ok(())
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

/// Reads the manifest's file inventory, checking every entry, engine files
/// included, before any is left out: exactly a unique path inside the
/// payload directory, a byte count, and a 32-byte digest.
fn inventory(manifest: &Value) -> Result<&[Value]> {
    let files = manifest
        .get("files")
        .and_then(Value::as_array)
        .filter(|files| !files.is_empty())
        .ok_or_else(|| eyre!("manifest has no file inventory"))?;
    let mut paths = BTreeSet::new();
    for file in files {
        let fields = file
            .as_object()
            .ok_or_else(|| eyre!("an inventory entry is not an object"))?;
        ensure!(
            fields.keys().map(String::as_str).collect::<BTreeSet<_>>()
                == BTreeSet::from(INVENTORY_FIELDS),
            "an inventory entry has fields {:?}",
            fields.keys().collect::<Vec<_>>()
        );
        let path = fields["path"]
            .as_str()
            .ok_or_else(|| eyre!("an inventory path is not a string"))?;
        let relative = path
            .strip_prefix(&format!("{PAYLOAD_DIRECTORY}/"))
            .ok_or_else(|| eyre!("{path} left the {PAYLOAD_DIRECTORY} directory"))?;
        ensure!(
            !relative.is_empty()
                && Path::new(relative)
                    .components()
                    .all(|part| matches!(part, Component::Normal(_)))
                && paths.insert(path),
            "{path} is not a unique payload path"
        );
        ensure!(
            fields["bytes"].is_u64(),
            "{path} has no unsigned byte count"
        );
        let digest = fields["sha256"]
            .as_array()
            .ok_or_else(|| eyre!("{path} has no digest"))?;
        ensure!(
            digest.len() == 32
                && digest
                    .iter()
                    .all(|byte| byte.as_u64().is_some_and(|byte| byte <= 255)),
            "{path} digest is not 32 bytes"
        );
    }
    Ok(files)
}

/// The file name at the end of an inventory path.
fn file_name(file: &Value) -> &str {
    let path = file["path"].as_str().unwrap_or_default();
    path.rsplit('/').next().unwrap_or(path)
}

/// The manifest with its engine files left out of the inventory, after
/// [`inventory`] checks every entry.
///
/// `RocksDB` numbers its table, log, `MANIFEST`, and `OPTIONS` files per
/// session, so their names and digests vary between exports.
fn stable_manifest(manifest: &str) -> Result<Value> {
    let mut manifest: Value = serde_json::from_str(manifest)?;
    let kept: Vec<Value> = inventory(&manifest)?
        .iter()
        .filter(|file| !is_engine_file(file_name(file)))
        .cloned()
        .collect();
    ensure!(!kept.is_empty(), "manifest lists no store file");
    manifest["files"] = Value::from(kept);
    Ok(manifest)
}

/// The manifest's anchors and store files, without the size and digest of
/// the files the host name changes.
///
/// Callers first bind each listed size and digest to the payload's bytes with
/// [`require_listed_files_match`], and the payloads are compared through the
/// canonical check, which verifies those files' bytes.
fn manifest_layout(manifest: &str) -> Result<Value> {
    let mut manifest = stable_manifest(manifest)?;
    for file in manifest["files"]
        .as_array_mut()
        .ok_or_else(|| eyre!("manifest has no file inventory"))?
    {
        if HOST_DEPENDENT_FILES.contains(&file_name(file)) {
            let fields = file
                .as_object_mut()
                .ok_or_else(|| eyre!("an inventory entry is not an object"))?;
            fields.remove("bytes");
            fields.remove("sha256");
        }
    }
    Ok(manifest)
}

/// Checks that each store file the manifest lists has the size and digest of
/// the payload's bytes, and that the manifest lists every payload store file.
fn require_listed_files_match(manifest: &str, payload: &RocksDbSource) -> Result<()> {
    let mut listed = Vec::new();
    for file in stable_manifest(manifest)?["files"]
        .as_array()
        .ok_or_else(|| eyre!("manifest has no file inventory"))?
    {
        let path = file["path"].as_str().unwrap_or_default();
        let relative = path
            .strip_prefix(&format!("{PAYLOAD_DIRECTORY}/"))
            .unwrap_or(path);
        let bytes = payload.file(relative)?;
        let digest: Vec<u8> = serde_json::from_value(file["sha256"].clone())?;
        ensure!(
            file["bytes"].as_u64() == Some(u64::try_from(bytes.len())?)
                && hex::encode(digest) == sha256_hex(&bytes),
            "{path} differs from the signed manifest"
        );
        listed.push(relative.to_owned());
    }
    listed.sort();
    ensure!(
        listed.iter().eq(payload.files.keys()),
        "store files {:?} differ from the signed manifest {listed:?}",
        payload.files.keys().collect::<Vec<_>>()
    );
    Ok(())
}

/// Checks that a fresh export equals the frozen one, apart from the recorded
/// volatile ranges and the bytes the host name changes.
fn require_export_equivalent(
    frozen: &EdgeSnapshotSource,
    fresh: &EdgeSnapshotSource,
    volatile: &super::VolatileRanges,
) -> Result<()> {
    require_signed(fresh)?;
    require_listed_files_match(&fresh.manifest, &fresh.payload)?;
    ensure!(
        manifest_layout(&frozen.manifest)? == manifest_layout(&fresh.manifest)?,
        "{ARTIFACT}: the exporter's manifest anchors or inventory changed"
    );
    let payload =
        canonical::without_host_dependent_bytes(ARTIFACT, &frozen.payload, &fresh.payload)?;
    require_equal_outside(ARTIFACT, &frozen.payload, &payload, volatile)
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
        format!("{FROZEN_MANIFEST_FILE}#/anchors/canonical_schema_version"),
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
    require_signed(&source)?;
    // Every store file the signed manifest lists is frozen with the same
    // bytes; only the engine files are left to the logical rows.
    require_listed_files_match(&source.manifest, &source.payload)?;
    // The signed construction manifest is the one the payload's store_control
    // binds, so the signature reaches the frozen control row.
    canonical::bound_construction_digest(ARTIFACT, &source.payload)?;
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
    require_signed(&second)?;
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
    canonical::require_within(&volatile, &recorded.volatile)?;
    require_export_equivalent(&frozen, &first, &recorded.volatile)
}

/// Sets each listed store file's size and digest to the payload's bytes.
fn bind_listed_files(manifest: &mut Value, payload: &RocksDbSource) -> Result<()> {
    for file in manifest["files"]
        .as_array_mut()
        .ok_or_else(|| eyre!("manifest has no file inventory"))?
    {
        let path = file["path"]
            .as_str()
            .ok_or_else(|| eyre!("manifest file entry has no path"))?;
        let relative = path.strip_prefix(&format!("{PAYLOAD_DIRECTORY}/"));
        if let Some(bytes) = relative.and_then(|relative| payload.file(relative).ok()) {
            file["bytes"] = Value::from(bytes.len());
            file["sha256"] = serde_json::to_value(Sha256::digest(&bytes).as_slice())?;
        }
    }
    Ok(())
}

/// Rewrites the frozen export as an exporter on a host whose name is `shift`
/// bytes longer would produce it.
///
/// Applies `change` to the manifest and payload, then signs the result with
/// the test key, as the exporter would.
fn export_from_another_host(
    shift: i64,
    change: impl FnOnce(&mut Value, &mut RocksDbSource) -> Result<()>,
) -> Result<EdgeSnapshotSource> {
    let source = frozen()?;
    let mut payload = canonical::from_another_host(source.payload, shift, |_| Ok(()))?;
    let mut manifest: Value = serde_json::from_str(&source.manifest)?;
    bind_listed_files(&mut manifest, &payload)?;
    change(&mut manifest, &mut payload)?;
    let manifest = serde_json::to_string(&manifest)?;
    Ok(EdgeSnapshotSource {
        signature: sign_with(&SIGNING_SEED, FROZEN_SIGNATURE_DOMAIN, &manifest)?,
        manifest,
        trusted_key: source.trusted_key,
        payload,
    })
}

/// The inventory entry at `path`, for a test to change.
fn listed<'a>(manifest: &'a mut Value, path: &str) -> Result<&'a mut Value> {
    manifest["files"]
        .as_array_mut()
        .and_then(|files| files.iter_mut().find(|file| file["path"] == path))
        .ok_or_else(|| eyre!("manifest does not list {path}"))
}

#[test]
fn edge_snapshot_equivalence_accepts_another_host_name_length() -> Result<()> {
    let frozen = frozen()?;
    let volatile = artifact_provenance(ARTIFACT)?.volatile;
    for shift in [0, 17, -5] {
        require_export_equivalent(
            &frozen,
            &export_from_another_host(shift, |_, _| Ok(()))?,
            &volatile,
        )?;
    }
    Ok(())
}

/// A change a test applies to an export from another host.
type ExportChange = Box<dyn FnOnce(&mut Value, &mut RocksDbSource) -> Result<()>>;

const SEGMENTS: &str = "canonical-rocksdb/segments-manifest.json";
const ENGINE: &str = "canonical-rocksdb/CURRENT";

/// Checks that export equivalence refuses each changed export.
fn require_refused<const N: usize>(cases: [(&str, ExportChange); N]) -> Result<()> {
    let frozen = frozen()?;
    let volatile = artifact_provenance(ARTIFACT)?.volatile;
    for (description, change) in cases {
        let fresh = export_from_another_host(17, change)?;
        require_signed(&fresh)?;
        ensure!(
            require_export_equivalent(&frozen, &fresh, &volatile).is_err(),
            "export equivalence accepted {description}"
        );
    }
    Ok(())
}

#[test]
fn edge_snapshot_equivalence_refuses_changed_anchors_or_unbound_files() -> Result<()> {
    require_refused([
        (
            "a changed anchor",
            Box::new(|manifest, _| {
                manifest["anchors"]["reorg_window_blocks"] = Value::from(3);
                Ok(())
            }),
        ),
        (
            "an unlisted store file",
            Box::new(|manifest, _| {
                manifest["files"]
                    .as_array_mut()
                    .ok_or_else(|| eyre!("manifest has no file inventory"))?
                    .retain(|file| file["path"] != SEGMENTS);
                Ok(())
            }),
        ),
        (
            "a listed size the payload does not have",
            Box::new(|manifest, _| {
                listed(manifest, SEGMENTS)?["bytes"] = Value::from(1);
                Ok(())
            }),
        ),
        (
            "a changed segments manifest listed with its own size and digest",
            Box::new(|manifest, payload| {
                let mut segments = payload.file("segments-manifest.json")?;
                segments.push(b'\n');
                payload
                    .files
                    .insert("segments-manifest.json".to_owned(), hex::encode(segments));
                bind_listed_files(manifest, payload)
            }),
        ),
    ])
}

#[test]
fn edge_snapshot_equivalence_refuses_malformed_engine_entries() -> Result<()> {
    require_refused([
        (
            "an extra field on an engine file",
            Box::new(|manifest, _| {
                listed(manifest, ENGINE)?["mode"] = Value::from(420);
                Ok(())
            }),
        ),
        (
            "an engine file without a digest",
            Box::new(|manifest, _| {
                listed(manifest, ENGINE)?
                    .as_object_mut()
                    .and_then(|fields| fields.remove("sha256"))
                    .map(|_| ())
                    .ok_or_else(|| eyre!("no digest"))
            }),
        ),
        (
            "an engine file with a short digest",
            Box::new(|manifest, _| {
                listed(manifest, ENGINE)?["sha256"] = Value::from(vec![0_u8; 31]);
                Ok(())
            }),
        ),
        (
            "an engine file with a string size",
            Box::new(|manifest, _| {
                listed(manifest, ENGINE)?["bytes"] = Value::from("16");
                Ok(())
            }),
        ),
        (
            "an engine file outside the payload",
            Box::new(|manifest, _| {
                listed(manifest, ENGINE)?["path"] = Value::from("elsewhere/CURRENT");
                Ok(())
            }),
        ),
        (
            "an engine file listed twice",
            Box::new(|manifest, _| {
                let duplicate = listed(manifest, ENGINE)?.clone();
                manifest["files"]
                    .as_array_mut()
                    .ok_or_else(|| eyre!("manifest has no file inventory"))?
                    .push(duplicate);
                Ok(())
            }),
        ),
    ])
}

/// A change a test applies to a signed export from another host.
type SignatureChange = Box<dyn FnOnce(&mut EdgeSnapshotSource) -> Result<()>>;

/// A public seed other than the test seed.
const OTHER_SEED: [u8; 32] = [0xa5; 32];

#[test]
fn edge_snapshot_equivalence_refuses_unverified_signatures() -> Result<()> {
    let frozen = frozen()?;
    let volatile = artifact_provenance(ARTIFACT)?.volatile;
    let cases: [(&str, SignatureChange); 7] = [
        (
            "an empty signature",
            Box::new(|fresh| {
                fresh.signature.clear();
                Ok(())
            }),
        ),
        (
            "a corrupt signature",
            Box::new(|fresh| {
                let mut signature = hex::decode(&fresh.signature)?;
                let first = signature
                    .first_mut()
                    .ok_or_else(|| eyre!("empty signature"))?;
                *first ^= 1;
                fresh.signature = hex::encode(signature);
                Ok(())
            }),
        ),
        (
            "a signature over another domain",
            Box::new(|fresh| {
                fresh.signature =
                    sign_with(&SIGNING_SEED, b"zinder-edge-snapshot.v2\0", &fresh.manifest)?;
                Ok(())
            }),
        ),
        (
            "a signature over the domain without its NUL",
            Box::new(|fresh| {
                fresh.signature =
                    sign_with(&SIGNING_SEED, b"zinder-edge-snapshot.v1", &fresh.manifest)?;
                Ok(())
            }),
        ),
        (
            "manifest bytes changed after signing",
            Box::new(|fresh| {
                fresh.manifest.push(' ');
                Ok(())
            }),
        ),
        (
            "a signature by another key",
            Box::new(|fresh| {
                fresh.signature = sign_with(&OTHER_SEED, FROZEN_SIGNATURE_DOMAIN, &fresh.manifest)?;
                Ok(())
            }),
        ),
        (
            "another key that verifies its own signature",
            Box::new(|fresh| {
                fresh.signature = sign_with(&OTHER_SEED, FROZEN_SIGNATURE_DOMAIN, &fresh.manifest)?;
                fresh.trusted_key = hex::encode(seed_key(&OTHER_SEED)?.public_key());
                Ok(())
            }),
        ),
    ];
    for (description, change) in cases {
        let mut fresh = export_from_another_host(17, |_, _| Ok(()))?;
        require_export_equivalent(&frozen, &fresh, &volatile)?;
        change(&mut fresh)?;
        ensure!(
            require_signed(&fresh).is_err()
                && require_export_equivalent(&frozen, &fresh, &volatile).is_err(),
            "export equivalence accepted {description}"
        );
    }
    Ok(())
}

#[test]
fn edge_snapshot_layout_keeps_deterministic_sizes_and_digests() -> Result<()> {
    let frozen = frozen()?;
    let layout = manifest_layout(&frozen.manifest)?;
    for (path, host_dependent) in [
        (
            "canonical-rocksdb/canonical-construction-manifest.v2.json",
            true,
        ),
        ("canonical-rocksdb/segments-manifest.json", false),
    ] {
        let mut manifest: Value = serde_json::from_str(&frozen.manifest)?;
        listed(&mut manifest, path)?["bytes"] = Value::from(1);
        let changed = manifest_layout(&serde_json::to_string(&manifest)?)? != layout;
        ensure!(
            changed != host_dependent,
            "the layout of {path} does not follow whether the host changes it"
        );
    }
    Ok(())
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
