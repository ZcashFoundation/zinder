//! Pre-reset state-bundle and recovery-archive manifests for issue #1106.
//!
//! A private backup is a recovery-archive manifest over a state bundle, whose
//! manifest binds a canonical and a wallet checkpoint. The checkpoints are
//! physical table files with engine session identifiers, so this fixture
//! freezes only the exact manifest bytes. The checkpoint formats are frozen
//! as logical sources beside it; that directory's README describes the checks.
//!
//! The identity check reads the frozen bytes against `provenance.json` and
//! literals in this file, so it holds after the format reset. The decoder
//! admission and fresh writer checks use the current code, and the reset
//! replaces them with its admission decision.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    ops::Range,
    path::Path,
};

use eyre::{Result, WrapErr as _, ensure, eyre};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use zinder_projector::{
    recovery_archive::{RECOVERY_ARCHIVE_FORMAT_VERSION, RecoveryArchiveManifest},
    state_bundle::{STATE_BUNDLE_FORMAT_VERSION, StateBundleManifest},
};
use zinder_store::CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION;

const ARTIFACT: &str = "recovery-archive";
const FILE: &str = "recovery-archive.json";
const FIXTURE_DIRECTORY: &str = "../../crates/zinder-testkit/tests/fixtures/pre-reset";
/// File names the pre-reset backup writes, frozen here.
const STATE_BUNDLE_FILE: &str = "state-bundle.json";
const RECOVERY_ARCHIVE_FILE: &str = "recovery-archive.json";
/// Version fields of the frozen state-bundle manifest.
const STATE_BUNDLE_VERSIONS: [&str; 12] = [
    "/format_version",
    "/fence/sequence_digest/version",
    "/fence/network_upgrade_schedule/fingerprint_version",
    "/canonical_checkpoint/schema_version",
    "/canonical_checkpoint/construction_manifest_version",
    "/canonical_checkpoint/build_plan/activation_fingerprint_version",
    "/canonical_checkpoint/block_digest_version",
    "/canonical_checkpoint/replay_format_version",
    "/canonical_checkpoint/settled_sequence_digest/version",
    "/wallet_checkpoint/schema_version",
    "/wallet_checkpoint/source_sequence_digest/version",
    "/wallet_checkpoint/utxo_commitment_scheme",
];
/// Version fields of the frozen recovery-archive manifest.
const RECOVERY_ARCHIVE_VERSIONS: [&str; 2] = [
    "/format_version",
    "/canonical_construction_manifest_version",
];
/// State-bundle fields that differ between two backups of the same chain.
/// A fresh backup must reproduce every other field exactly.
///
/// Each checkpoint has a new `RocksDB` database identity. The construction
/// manifest records the physical size of each staged table file, which
/// depends on the host name `RocksDB` writes into it, so its digest varies by
/// host.
const STATE_BUNDLE_VOLATILE_FIELDS: [&str; 3] = [
    "/canonical_checkpoint/database_identity_sha256",
    "/canonical_checkpoint/construction_manifest_sha256",
    "/wallet_checkpoint/database_identity_sha256",
];
/// Recovery-archive fields that differ between two backups of the same chain.
///
/// They are digests of the state bundle and checkpoints above, and the
/// inventory of physical files, whose numbers and bytes change every session.
const RECOVERY_ARCHIVE_VOLATILE_FIELDS: [&str; 8] = [
    "/source_state_bundle_manifest_sha256",
    "/canonical_construction_manifest_sha256",
    "/canonical_checkpoint_database_identity_sha256",
    "/wallet_checkpoint_database_identity_sha256",
    "/payload_file_count",
    "/payload_byte_length",
    "/payload_sha256",
    "/payload_files",
];

/// Store files the canonical checkpoint keeps beside its engine files, by
/// payload path. The backup must copy both.
const CONSTRUCTION_SIDECAR: &str = "canonical.rocksdb/canonical-construction-manifest.v2.json";
const SEGMENTS_SIDECAR: &str = "canonical.rocksdb/segments-manifest.json";
/// Domain of the construction manifest digest both manifests bind.
const CONSTRUCTION_MANIFEST_DIGEST_DOMAIN: &[u8] =
    b"zinder.canonical.construction-manifest.file.v2\0";
/// Domain of the recovery archive's payload inventory digest.
const PAYLOAD_DIGEST_DOMAIN: &[u8] = b"zinder-recovery-archive-payload-v1\0";
/// The fields of each payload inventory entry.
const PAYLOAD_FILE_FIELDS: [&str; 3] = ["byte_length", "path", "sha256"];
/// Files `RocksDB` owns, whose names and bytes change every session.
const ENGINE_FILE_PREFIXES: [&str; 6] = [
    "CURRENT",
    "IDENTITY",
    "LOCK",
    "LOG",
    "MANIFEST-",
    "OPTIONS-",
];
const ENGINE_FILE_SUFFIXES: [&str; 3] = [".sst", ".log", ".blob"];
/// Where the construction manifest's staged SST list starts, in its exact bytes.
const STAGED_SSTS_FIELD: &[u8] = b"\"staged_ssts\":[";
/// The field of a staged SST's size, in the construction manifest's exact bytes.
const STAGED_SIZE_FIELD: &[u8] = b"\"file_bytes\":";
/// The most a staged SST's size moves between two hosts. A host name is at
/// most 255 bytes, and its length prefix grows by at most one byte.
const MAX_HOST_SIZE_SHIFT: i64 = 256;

/// Exact manifest bytes of one private backup.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RecoveryManifests {
    /// The `state-bundle.json` bytes as UTF-8.
    state_bundle_manifest: String,
    /// The `recovery-archive.json` bytes as UTF-8.
    recovery_archive_manifest: String,
}

fn fixture_path(file: &str) -> std::path::PathBuf {
    Path::new(FIXTURE_DIRECTORY).join(file)
}

fn compiled_versions() -> BTreeMap<String, u64> {
    BTreeMap::from([
        (
            "STATE_BUNDLE_FORMAT_VERSION".to_owned(),
            u64::from(STATE_BUNDLE_FORMAT_VERSION),
        ),
        (
            "RECOVERY_ARCHIVE_FORMAT_VERSION".to_owned(),
            u64::from(RECOVERY_ARCHIVE_FORMAT_VERSION),
        ),
        (
            "CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION".to_owned(),
            u64::from(CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION),
        ),
    ])
}

fn recorded() -> Result<Value> {
    let path = fixture_path("provenance.json");
    let provenance: Value = serde_json::from_slice(
        &fs::read(&path).wrap_err_with(|| format!("reading {}", path.display()))?,
    )?;
    provenance["artifacts"]
        .get(ARTIFACT)
        .cloned()
        .ok_or_else(|| eyre!("provenance.json has no entry for {ARTIFACT}"))
}

fn recorded_numbers(field: &str) -> Result<BTreeMap<String, u64>> {
    Ok(serde_json::from_value(recorded()?[field].clone())?)
}

fn frozen() -> Result<RecoveryManifests> {
    let bytes = fs::read(fixture_path(FILE))?;
    ensure!(
        recorded()?["sha256"].as_str() == Some(&hex::encode(Sha256::digest(&bytes))),
        "{FILE} differs from its recorded digest; pre-reset sources are immutable"
    );
    Ok(serde_json::from_slice(&bytes)?)
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Reads the field at `pointer`, refusing an absent one.
fn field<'a>(manifest: &'a Value, pointer: &str) -> Result<&'a Value> {
    manifest
        .pointer(pointer)
        .ok_or_else(|| eyre!("manifest has no {pointer}"))
}

fn field_u64(manifest: &Value, pointer: &str) -> Result<u64> {
    field(manifest, pointer)?
        .as_u64()
        .ok_or_else(|| eyre!("{pointer} is not an unsigned integer"))
}

fn field_str<'a>(manifest: &'a Value, pointer: &str) -> Result<&'a str> {
    field(manifest, pointer)?
        .as_str()
        .ok_or_else(|| eyre!("{pointer} is not a string"))
}

/// Reads every version number both manifests carry, keyed by file and JSON
/// pointer as `provenance.json` records them.
fn embedded_versions(bundle: &Value, archive: &Value) -> Result<BTreeMap<String, u64>> {
    let mut versions = BTreeMap::new();
    for (file, manifest, pointers) in [
        (STATE_BUNDLE_FILE, bundle, &STATE_BUNDLE_VERSIONS[..]),
        (
            RECOVERY_ARCHIVE_FILE,
            archive,
            &RECOVERY_ARCHIVE_VERSIONS[..],
        ),
    ] {
        for pointer in pointers {
            versions.insert(format!("{file}#{pointer}"), field_u64(manifest, pointer)?);
        }
    }
    Ok(versions)
}

/// Checks that the field at `pointer` is 32 bytes of lowercase hexadecimal,
/// the only encoding the writer produces.
fn require_lower_hex_32(manifest: &Value, pointer: &str) -> Result<()> {
    let encoded = field_str(manifest, pointer)?;
    ensure!(
        encoded.len() == 64
            && encoded
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "{pointer} is not 32-byte lowercase hexadecimal"
    );
    Ok(())
}

/// Checks every payload inventory entry, then returns them by path.
fn payload_files(archive: &Value) -> Result<BTreeMap<&str, &Value>> {
    let files = field(archive, "/payload_files")?
        .as_array()
        .ok_or_else(|| eyre!("payload_files is not an array"))?;
    let mut by_path = BTreeMap::new();
    for file in files {
        let fields = file
            .as_object()
            .ok_or_else(|| eyre!("a payload file entry is not an object"))?;
        ensure!(
            fields.keys().map(String::as_str).collect::<BTreeSet<_>>()
                == BTreeSet::from(PAYLOAD_FILE_FIELDS),
            "a payload file entry has fields {:?}",
            fields.keys().collect::<Vec<_>>()
        );
        let path = field_str(file, "/path")?;
        field_u64(file, "/byte_length")?;
        require_lower_hex_32(file, "/sha256")?;
        ensure!(
            by_path.insert(path, file).is_none(),
            "{path} is listed twice"
        );
    }
    Ok(by_path)
}

/// The writer's digest over the payload inventory, in listed order.
fn payload_digest(archive: &Value) -> Result<String> {
    let mut digest = Sha256::new();
    digest.update(PAYLOAD_DIGEST_DOMAIN);
    for file in field(archive, "/payload_files")?
        .as_array()
        .ok_or_else(|| eyre!("payload_files is not an array"))?
    {
        digest.update(field_str(file, "/path")?.as_bytes());
        digest.update([0]);
        digest.update(field_u64(file, "/byte_length")?.to_be_bytes());
        digest.update(field_str(file, "/sha256")?.as_bytes());
    }
    Ok(hex::encode(digest.finalize()))
}

/// Checks the digests, encodings, and counts the recovery archive binds,
/// using only the manifest bytes.
fn require_archive_bindings(
    manifests: &RecoveryManifests,
    bundle: &Value,
    archive: &Value,
) -> Result<()> {
    for pointer in STATE_BUNDLE_VOLATILE_FIELDS {
        require_lower_hex_32(bundle, pointer)?;
    }
    for pointer in RECOVERY_ARCHIVE_VOLATILE_FIELDS
        .iter()
        .filter(|pointer| pointer.ends_with("_sha256"))
    {
        require_lower_hex_32(archive, pointer)?;
    }
    let bundle_digest = sha256_hex(manifests.state_bundle_manifest.as_bytes());
    ensure!(
        field_str(archive, "/source_state_bundle_manifest_sha256")? == bundle_digest,
        "the archive does not bind the state-bundle bytes"
    );
    for (archive_field, bundle_field) in [
        (
            "/canonical_construction_manifest_sha256",
            "/canonical_checkpoint/construction_manifest_sha256",
        ),
        (
            "/canonical_checkpoint_database_identity_sha256",
            "/canonical_checkpoint/database_identity_sha256",
        ),
        (
            "/wallet_checkpoint_database_identity_sha256",
            "/wallet_checkpoint/database_identity_sha256",
        ),
    ] {
        ensure!(
            field_str(archive, archive_field)? == field_str(bundle, bundle_field)?,
            "{archive_field} does not bind the state bundle's {bundle_field}"
        );
    }
    let by_path = payload_files(archive)?;
    let mut byte_length = 0;
    for file in by_path.values() {
        byte_length += field_u64(file, "/byte_length")?;
    }
    ensure!(
        field_u64(archive, "/payload_file_count")? == u64::try_from(by_path.len())?
            && field_u64(archive, "/payload_byte_length")? == byte_length
            && field_str(archive, "/payload_sha256")? == payload_digest(archive)?,
        "the archive's payload count, length, or digest differs from its inventory"
    );
    let state_bundle = by_path
        .get(STATE_BUNDLE_FILE)
        .ok_or_else(|| eyre!("the payload inventory has no {STATE_BUNDLE_FILE}"))?;
    ensure!(
        field_str(state_bundle, "/sha256")? == bundle_digest
            && field_u64(state_bundle, "/byte_length")?
                == u64::try_from(manifests.state_bundle_manifest.len())?,
        "the payload inventory does not bind the state-bundle bytes"
    );
    let canonical = field_str(bundle, "/canonical_checkpoint/directory")?;
    let wallet = field_str(bundle, "/wallet_checkpoint/directory")?;
    for (directory, identity) in [
        (canonical, "/canonical_checkpoint/database_identity_sha256"),
        (wallet, "/wallet_checkpoint/database_identity_sha256"),
    ] {
        let listed = by_path
            .get(format!("{directory}/IDENTITY").as_str())
            .ok_or_else(|| eyre!("the payload inventory has no {directory}/IDENTITY"))?;
        ensure!(
            field_str(listed, "/sha256")? == field_str(bundle, identity)?,
            "{identity} is not the digest of {directory}/IDENTITY"
        );
    }
    ensure!(
        by_path.keys().all(|path| *path == STATE_BUNDLE_FILE
            || path.starts_with(&format!("{canonical}/"))
            || path.starts_with(&format!("{wallet}/"))),
        "a payload file lies outside the two checkpoints"
    );
    Ok(())
}

#[test]
fn recovery_archive_source_carries_its_pre_reset_identity() -> Result<()> {
    let frozen = frozen()?;
    let bundle: Value = serde_json::from_str(&frozen.state_bundle_manifest)?;
    let archive: Value = serde_json::from_str(&frozen.recovery_archive_manifest)?;
    // Read the frozen bytes without the production decoders or constants.
    for (manifest, pointer, expected) in [
        (&bundle, "/identity", "state-bundle"),
        (&bundle, "/topology", "rocksdb"),
        (&bundle, "/canonical_checkpoint/store_identity", "canonical"),
        (&bundle, "/wallet_checkpoint/store_identity", "wallet"),
        (&archive, "/identity", "zinder-recovery-archive"),
    ] {
        ensure!(
            field_str(manifest, pointer)? == expected,
            "{pointer} is not {expected:?}"
        );
    }
    let versions = embedded_versions(&bundle, &archive)?;
    ensure!(
        versions == recorded_numbers("embedded_versions")?,
        "frozen manifests carry versions {versions:?}, which differ from provenance.json"
    );
    let source_versions = recorded_numbers("source_versions")?;
    for (constant, embedded) in [
        (
            "STATE_BUNDLE_FORMAT_VERSION",
            format!("{STATE_BUNDLE_FILE}#/format_version"),
        ),
        (
            "RECOVERY_ARCHIVE_FORMAT_VERSION",
            format!("{RECOVERY_ARCHIVE_FILE}#/format_version"),
        ),
        (
            "CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION",
            format!("{RECOVERY_ARCHIVE_FILE}#/canonical_construction_manifest_version"),
        ),
        (
            "CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION",
            format!("{STATE_BUNDLE_FILE}#/canonical_checkpoint/construction_manifest_version"),
        ),
    ] {
        ensure!(
            source_versions.contains_key(constant)
                && source_versions.get(constant) == versions.get(&embedded),
            "{embedded} differs from {constant} in provenance.json"
        );
    }
    require_archive_bindings(&frozen, &bundle, &archive)
}

#[test]
fn recovery_archive_source_is_decoded_by_the_pre_reset_reader() -> Result<()> {
    let frozen = frozen()?;
    // The current decoders refuse unknown fields; re-encoding what they read
    // shows they kept every frozen field and value.
    let bundle: StateBundleManifest = serde_json::from_str(&frozen.state_bundle_manifest)?;
    let archive: RecoveryArchiveManifest = serde_json::from_str(&frozen.recovery_archive_manifest)?;
    ensure!(
        serde_json::to_value(&bundle)?
            == serde_json::from_str::<Value>(&frozen.state_bundle_manifest)?
            && serde_json::to_value(&archive)?
                == serde_json::from_str::<Value>(&frozen.recovery_archive_manifest)?,
        "the current decoders changed a frozen manifest field"
    );
    Ok(())
}

/// Replaces every leaf with its JSON type and each array with the distinct
/// shapes of its elements.
///
/// A renamed, added, or retyped field in any element changes the shape, and
/// the number of elements does not.
fn shape(manifest: &Value) -> Value {
    match manifest {
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(name, field)| (name.clone(), shape(field)))
                .collect(),
        ),
        Value::Array(entries) => {
            let mut shapes = Vec::new();
            for entry in entries.iter().map(shape) {
                if !shapes.contains(&entry) {
                    shapes.push(entry);
                }
            }
            Value::Array(shapes)
        }
        Value::String(_) => Value::from("string"),
        Value::Number(_) => Value::from("number"),
        Value::Bool(_) => Value::from("bool"),
        Value::Null => Value::Null,
    }
}

/// Writes the manifests a fresh backup produced when capturing and the
/// fixture is missing, with a draft provenance entry.
fn capture_if_missing(fresh: &RecoveryManifests) -> Result<()> {
    if std::env::var("ZINDER_TEST_WRITE_PRE_RESET_FIXTURES").as_deref() != Ok("1") {
        return Ok(());
    }
    let path = fixture_path(FILE);
    if !path.try_exists()? {
        let mut encoded = serde_json::to_vec_pretty(fresh)?;
        encoded.push(b'\n');
        fs::write(&path, encoded)?;
    }
    let bundle: Value = serde_json::from_str(&fresh.state_bundle_manifest)?;
    let archive: Value = serde_json::from_str(&fresh.recovery_archive_manifest)?;
    let draft = serde_json::json!({
        "file": FILE,
        "sha256": sha256_hex(&fs::read(&path)?),
        "source_versions": compiled_versions(),
        "identity": "",
        "embedded_versions": embedded_versions(&bundle, &archive)?,
    });
    let directory = Path::new("../../.tmp/pre-reset-provenance");
    fs::create_dir_all(directory)?;
    fs::write(
        directory.join(format!("{ARTIFACT}.json")),
        serde_json::to_vec_pretty(&draft)?,
    )?;
    Ok(())
}

/// A fresh backup's manifests and the store files its canonical checkpoint
/// keeps beside its engine files, read from the backup directory.
struct FreshBackup {
    manifests: RecoveryManifests,
    /// Exact bytes of each sidecar, by payload path.
    sidecars: BTreeMap<String, Vec<u8>>,
}

/// Takes a private backup through the owner endpoint and reads it back.
async fn fresh_backup() -> Result<FreshBackup> {
    let scratch = tempfile::tempdir()?;
    let (archive, _pin) = super::capture_backup(scratch.path()).await?;
    read_backup(&archive)
}

/// Reads a backup directory by the file names the pre-reset backup writes,
/// so a writer that renames either manifest fails here.
fn read_backup(archive: &Path) -> Result<FreshBackup> {
    let read_manifest = |name: &str| -> Result<String> {
        let bytes = fs::read(archive.join(name))
            .wrap_err_with(|| format!("{ARTIFACT}: the backup has no {name}"))?;
        Ok(String::from_utf8(bytes)?)
    };
    let manifests = RecoveryManifests {
        state_bundle_manifest: read_manifest(STATE_BUNDLE_FILE)?,
        recovery_archive_manifest: read_manifest(RECOVERY_ARCHIVE_FILE)?,
    };
    let mut sidecars = BTreeMap::new();
    for path in [CONSTRUCTION_SIDECAR, SEGMENTS_SIDECAR] {
        sidecars.insert(path.to_owned(), fs::read(archive.join(path))?);
    }
    Ok(FreshBackup {
        manifests,
        sidecars,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backup_writer_still_produces_the_pre_reset_manifests() -> Result<()> {
    let fresh = fresh_backup().await?;
    capture_if_missing(&fresh.manifests)?;
    let frozen = frozen()?;
    ensure!(
        recorded_numbers("source_versions")? == compiled_versions(),
        "{ARTIFACT}: compiled versions {:?} differ from the pre-reset source. \
         Keep the frozen source and replace this check with its admission decision.",
        compiled_versions()
    );
    require_backup_equivalent(&frozen, &fresh)
}

/// Removes the field at each pointer, refusing an absent one, so the rest of
/// the manifest can be compared whole.
fn without_fields(manifest: &str, pointers: &[&str]) -> Result<Value> {
    let mut manifest: Value = serde_json::from_str(manifest)?;
    for pointer in pointers {
        let (parent, name) = pointer
            .rsplit_once('/')
            .ok_or_else(|| eyre!("{pointer} is not a JSON pointer"))?;
        manifest
            .pointer_mut(parent)
            .and_then(Value::as_object_mut)
            .and_then(|fields| fields.remove(name))
            .ok_or_else(|| eyre!("manifest has no {pointer}"))?;
    }
    Ok(manifest)
}

fn construction_manifest_digest(manifest: &[u8]) -> String {
    hex::encode(
        Sha256::new()
            .chain_update(CONSTRUCTION_MANIFEST_DIGEST_DOMAIN)
            .chain_update(manifest)
            .finalize(),
    )
}

fn is_engine_file(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    ENGINE_FILE_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
        || ENGINE_FILE_SUFFIXES
            .iter()
            .any(|suffix| name.ends_with(suffix))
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

/// Locates the decimal literal of each staged SST size in the exact
/// construction manifest bytes, with its value, refusing a `file_bytes`
/// field anywhere else.
fn staged_size_literals(manifest: &[u8]) -> Result<Vec<(Range<usize>, u64)>> {
    let parsed: Value = serde_json::from_slice(manifest)?;
    let sizes = parsed
        .get("staged_ssts")
        .and_then(Value::as_array)
        .filter(|staged| !staged.is_empty())
        .ok_or_else(|| eyre!("the construction manifest has no staged SSTs"))?
        .iter()
        .map(|sst| field_u64(sst, "/file_bytes"))
        .collect::<Result<Vec<_>>>()?;
    let staged = occurrences(manifest, STAGED_SSTS_FIELD);
    ensure!(
        staged.len() == 1,
        "the construction manifest names its staged SSTs {} times",
        staged.len()
    );
    let mut literals = Vec::with_capacity(sizes.len());
    for found in occurrences(manifest, STAGED_SIZE_FIELD) {
        let start = found + STAGED_SIZE_FIELD.len();
        let digits = manifest[start..]
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        ensure!(
            found > staged[0] && digits > 0,
            "the construction manifest has a file size outside its staged SSTs"
        );
        let size = std::str::from_utf8(&manifest[start..start + digits])?.parse::<u64>()?;
        ensure!(size > 0, "a staged SST has no bytes");
        literals.push((start..start + digits, size));
    }
    ensure!(
        literals
            .iter()
            .map(|(_, size)| *size)
            .eq(sizes.iter().copied()),
        "the construction manifest's file sizes are not its staged SST sizes"
    );
    Ok(literals)
}

/// Returns the exact manifest bytes with every staged SST size moved by
/// `shift`, or `None` when a size would not stay positive.
fn shift_staged_sizes(
    manifest: &[u8],
    literals: &[(Range<usize>, u64)],
    shift: i64,
) -> Option<Vec<u8>> {
    let mut shifted = Vec::with_capacity(manifest.len());
    let mut copied = 0;
    for (literal, size) in literals {
        let moved = i128::from(*size) + i128::from(shift);
        if moved <= 0 {
            return None;
        }
        shifted.extend_from_slice(&manifest[copied..literal.start]);
        shifted.extend_from_slice(moved.to_string().as_bytes());
        copied = literal.end;
    }
    shifted.extend_from_slice(&manifest[copied..]);
    Some(shifted)
}

/// Finds the host-name shift that reproduces the frozen construction manifest.
///
/// The shift is at most a host name's length. Applied to every staged SST
/// size in `construction` and to no other byte, it must reproduce the frozen
/// size, file digest, and construction digest.
fn frozen_construction_shift(frozen: (&Value, &Value), construction: &[u8]) -> Result<Option<i64>> {
    let (frozen_bundle, frozen_archive) = frozen;
    let frozen_files = payload_files(frozen_archive)?;
    let listed = frozen_files
        .get(CONSTRUCTION_SIDECAR)
        .ok_or_else(|| eyre!("the frozen inventory has no {CONSTRUCTION_SIDECAR}"))?;
    let frozen_length = usize::try_from(field_u64(listed, "/byte_length")?)?;
    let frozen_sha256 = field_str(listed, "/sha256")?;
    let frozen_digest = field_str(
        frozen_bundle,
        "/canonical_checkpoint/construction_manifest_sha256",
    )?;
    let literals = staged_size_literals(construction)?;
    Ok((-MAX_HOST_SIZE_SHIFT..=MAX_HOST_SIZE_SHIFT).find(|shift| {
        shift_staged_sizes(construction, &literals, *shift).is_some_and(|candidate| {
            candidate.len() == frozen_length
                && sha256_hex(&candidate) == frozen_sha256
                && construction_manifest_digest(&candidate) == frozen_digest
        })
    }))
}

/// Checks the fresh sidecar bytes against the fresh inventory and both
/// manifests' construction digests, then against the frozen backup.
///
/// The segments manifest does not depend on the host, so its inventory entry
/// must equal the frozen one. The construction manifest records each staged
/// SST's size, which depends on the host name's length. The frozen backup
/// keeps only its size and digests, so one shift within a host name's length,
/// applied to every staged size and to no other byte, must reproduce the
/// frozen size, file digest, and construction digest.
fn require_sidecars(
    frozen: (&Value, &Value),
    fresh: (&Value, &Value),
    sidecars: &BTreeMap<String, Vec<u8>>,
) -> Result<()> {
    let (frozen_bundle, frozen_archive) = frozen;
    let (fresh_bundle, fresh_archive) = fresh;
    let frozen_files = payload_files(frozen_archive)?;
    let fresh_files = payload_files(fresh_archive)?;
    let store_files = |files: &BTreeMap<&str, &Value>| -> Vec<String> {
        files
            .keys()
            .filter(|path| !is_engine_file(path))
            .map(|path| (*path).to_owned())
            .collect()
    };
    ensure!(
        store_files(&frozen_files) == store_files(&fresh_files)
            && sidecars
                .keys()
                .map(String::as_str)
                .eq([CONSTRUCTION_SIDECAR, SEGMENTS_SIDECAR]),
        "the backup's store files changed from {:?} to {:?}",
        store_files(&frozen_files),
        store_files(&fresh_files)
    );
    let listed = |files: &BTreeMap<&str, &'_ Value>, path: &str| -> Result<Value> {
        files
            .get(path)
            .map(|file| (*file).clone())
            .ok_or_else(|| eyre!("the payload inventory has no {path}"))
    };
    for (path, bytes) in sidecars {
        let listed = listed(&fresh_files, path)?;
        ensure!(
            field_u64(&listed, "/byte_length")? == u64::try_from(bytes.len())?
                && field_str(&listed, "/sha256")? == sha256_hex(bytes),
            "{path} differs from the fresh payload inventory"
        );
    }
    let construction = &sidecars[CONSTRUCTION_SIDECAR];
    let digest = construction_manifest_digest(construction);
    ensure!(
        field_str(
            fresh_bundle,
            "/canonical_checkpoint/construction_manifest_sha256"
        )? == digest
            && field_str(fresh_archive, "/canonical_construction_manifest_sha256")? == digest,
        "the fresh manifests do not bind the fresh construction manifest"
    );
    ensure!(
        listed(&frozen_files, SEGMENTS_SIDECAR)? == listed(&fresh_files, SEGMENTS_SIDECAR)?,
        "{ARTIFACT}: {SEGMENTS_SIDECAR} changed from the pre-reset source"
    );
    let reproduced = frozen_construction_shift((frozen_bundle, frozen_archive), construction)?;
    ensure!(
        reproduced.is_some(),
        "{ARTIFACT}: no host-name shift of the staged SST sizes reproduces the frozen \
         construction manifest. \
         Keep the frozen source and replace this check with its admission decision."
    );
    Ok(())
}

/// Checks that a fresh backup binds its own manifests and sidecars, keeps
/// the frozen layout, and matches the frozen backup in every field outside
/// the volatile lists.
fn require_backup_equivalent(frozen: &RecoveryManifests, fresh: &FreshBackup) -> Result<()> {
    let frozen_bundle: Value = serde_json::from_str(&frozen.state_bundle_manifest)?;
    let frozen_archive: Value = serde_json::from_str(&frozen.recovery_archive_manifest)?;
    let fresh_bundle: Value = serde_json::from_str(&fresh.manifests.state_bundle_manifest)?;
    let fresh_archive: Value = serde_json::from_str(&fresh.manifests.recovery_archive_manifest)?;
    // Check the volatile values bind each other before leaving them out.
    require_archive_bindings(frozen, &frozen_bundle, &frozen_archive)?;
    require_archive_bindings(&fresh.manifests, &fresh_bundle, &fresh_archive)?;
    require_sidecars(
        (&frozen_bundle, &frozen_archive),
        (&fresh_bundle, &fresh_archive),
        &fresh.sidecars,
    )?;
    for (frozen_manifest, fresh_manifest, volatile) in [
        (
            &frozen.state_bundle_manifest,
            &fresh.manifests.state_bundle_manifest,
            &STATE_BUNDLE_VOLATILE_FIELDS[..],
        ),
        (
            &frozen.recovery_archive_manifest,
            &fresh.manifests.recovery_archive_manifest,
            &RECOVERY_ARCHIVE_VOLATILE_FIELDS[..],
        ),
    ] {
        ensure!(
            shape(&serde_json::from_str(frozen_manifest)?)
                == shape(&serde_json::from_str(fresh_manifest)?),
            "{ARTIFACT}: the backup manifest layout changed. \
             Keep the frozen source and replace this check with its admission decision."
        );
        let frozen_manifest = without_fields(frozen_manifest, volatile)?;
        let fresh_manifest = without_fields(fresh_manifest, volatile)?;
        ensure!(
            frozen_manifest == fresh_manifest,
            "{ARTIFACT}: a deterministic backup field changed from the pre-reset source. \
             Keep the frozen source and replace this check with its admission decision."
        );
    }
    Ok(())
}

/// Binds a changed backup the way the writer binds one.
///
/// It sets both construction digests, the archive's copies of the bundle
/// digests, the state-bundle, `IDENTITY`, and sidecar inventory entries, and
/// the payload count, length, and digest.
fn rebind(
    bundle: &mut Value,
    archive: &mut Value,
    sidecars: &BTreeMap<String, Vec<u8>>,
) -> Result<()> {
    let construction = construction_manifest_digest(&sidecars[CONSTRUCTION_SIDECAR]);
    bundle["canonical_checkpoint"]["construction_manifest_sha256"] = Value::from(construction);
    let encoded = serde_json::to_string_pretty(bundle)?;
    let mut listed = BTreeMap::from([(
        STATE_BUNDLE_FILE.to_owned(),
        (encoded.len(), sha256_hex(encoded.as_bytes())),
    )]);
    for (path, bytes) in sidecars {
        listed.insert(path.clone(), (bytes.len(), sha256_hex(bytes)));
    }
    for (archive_field, bundle_field) in [
        (
            "canonical_construction_manifest_sha256",
            "/canonical_checkpoint/construction_manifest_sha256",
        ),
        (
            "canonical_checkpoint_database_identity_sha256",
            "/canonical_checkpoint/database_identity_sha256",
        ),
        (
            "wallet_checkpoint_database_identity_sha256",
            "/wallet_checkpoint/database_identity_sha256",
        ),
    ] {
        archive[archive_field] = field(bundle, bundle_field)?.clone();
    }
    archive["source_state_bundle_manifest_sha256"] = Value::from(sha256_hex(encoded.as_bytes()));
    let identities = [
        ("canonical_checkpoint", "canonical.rocksdb/IDENTITY"),
        ("wallet_checkpoint", "wallet.rocksdb/IDENTITY"),
    ];
    let files = archive["payload_files"]
        .as_array_mut()
        .ok_or_else(|| eyre!("payload_files is not an array"))?;
    for file in files.iter_mut() {
        let path = field_str(file, "/path")?.to_owned();
        if let Some((length, sha256)) = listed.get(&path) {
            file["byte_length"] = Value::from(*length);
            file["sha256"] = Value::from(sha256.clone());
        }
        for (checkpoint, identity) in identities {
            // A malformed identity stays out of the inventory, so the check
            // refuses the identity rather than this helper.
            if let Some(digest) = bundle[checkpoint]["database_identity_sha256"].as_str()
                && path == identity
            {
                file["sha256"] = Value::from(digest);
            }
        }
    }
    recount_payload(archive)
}

/// Sets the payload count, length, and digest from the inventory.
fn recount_payload(archive: &mut Value) -> Result<()> {
    let files = archive["payload_files"]
        .as_array()
        .ok_or_else(|| eyre!("payload_files is not an array"))?;
    let count = files.len();
    let byte_length: u64 = files
        .iter()
        .map(|file| file["byte_length"].as_u64().unwrap_or_default())
        .sum();
    archive["payload_file_count"] = Value::from(count);
    archive["payload_byte_length"] = Value::from(byte_length);
    archive["payload_sha256"] = Value::from(payload_digest(archive)?);
    Ok(())
}

/// A change to the bundle and sidecars of a backup before it is rebound.
type BeforeRebind = Box<dyn FnOnce(&mut Value, &mut BTreeMap<String, Vec<u8>>) -> Result<()>>;
/// A change to the bundle and archive after the backup is rebound.
type AfterRebind = Box<dyn FnOnce(&mut Value, &mut Value) -> Result<()>>;

/// Applies `before`, rebinds the backup, then applies `after`.
fn changed(base: &FreshBackup, before: BeforeRebind, after: AfterRebind) -> Result<FreshBackup> {
    let mut bundle: Value = serde_json::from_str(&base.manifests.state_bundle_manifest)?;
    let mut archive: Value = serde_json::from_str(&base.manifests.recovery_archive_manifest)?;
    let mut sidecars = base.sidecars.clone();
    before(&mut bundle, &mut sidecars)?;
    rebind(&mut bundle, &mut archive, &sidecars)?;
    after(&mut bundle, &mut archive)?;
    Ok(FreshBackup {
        manifests: RecoveryManifests {
            state_bundle_manifest: serde_json::to_string_pretty(&bundle)?,
            recovery_archive_manifest: serde_json::to_string_pretty(&archive)?,
        },
        sidecars,
    })
}

fn unchanged() -> AfterRebind {
    Box::new(|_, _| Ok(()))
}

fn bundle_field(pointer: &'static str, changed: Value) -> BeforeRebind {
    Box::new(move |bundle, _| {
        *bundle
            .pointer_mut(pointer)
            .ok_or_else(|| eyre!("manifest has no {pointer}"))? = changed;
        Ok(())
    })
}

fn archive_field(pointer: &'static str, changed: Value) -> AfterRebind {
    Box::new(move |_, archive| {
        *archive
            .pointer_mut(pointer)
            .ok_or_else(|| eyre!("manifest has no {pointer}"))? = changed;
        Ok(())
    })
}

fn construction(change: impl FnOnce(&mut Vec<u8>) -> Result<()> + 'static) -> BeforeRebind {
    Box::new(move |_, sidecars| {
        change(
            sidecars
                .get_mut(CONSTRUCTION_SIDECAR)
                .ok_or_else(|| eyre!("no construction manifest"))?,
        )
    })
}

/// Moves every staged SST size in the construction manifest by `shift`.
fn shift_construction(shift: i64) -> impl FnOnce(&mut Vec<u8>) -> Result<()> {
    move |manifest| {
        let literals = staged_size_literals(manifest)?;
        *manifest = shift_staged_sizes(manifest, &literals, shift)
            .ok_or_else(|| eyre!("a staged SST would have no bytes"))?;
        Ok(())
    }
}

fn require_accepted(
    frozen: &RecoveryManifests,
    base: &FreshBackup,
    cases: Vec<(&str, BeforeRebind, AfterRebind)>,
) -> Result<()> {
    for (description, before, after) in cases {
        require_backup_equivalent(frozen, &changed(base, before, after)?)
            .wrap_err_with(|| format!("backup equivalence refused {description}"))?;
    }
    Ok(())
}

fn require_refused(
    frozen: &RecoveryManifests,
    base: &FreshBackup,
    cases: Vec<(&str, BeforeRebind, AfterRebind)>,
) -> Result<()> {
    for (description, before, after) in cases {
        ensure!(
            require_backup_equivalent(frozen, &changed(base, before, after)?).is_err(),
            "backup equivalence accepted {description}"
        );
    }
    Ok(())
}

/// Changes to the volatile fields that the writer could produce.
fn rebound_volatile_changes() -> Vec<(&'static str, BeforeRebind, AfterRebind)> {
    vec![
        ("an unchanged backup", Box::new(|_, _| Ok(())), unchanged()),
        (
            "new database identities",
            Box::new(|bundle, _| {
                bundle["canonical_checkpoint"]["database_identity_sha256"] =
                    Value::from("11".repeat(32));
                bundle["wallet_checkpoint"]["database_identity_sha256"] =
                    Value::from("22".repeat(32));
                Ok(())
            }),
            unchanged(),
        ),
        (
            "staged SSTs from a host with a longer name",
            construction(shift_construction(17)),
            unchanged(),
        ),
        (
            "staged SSTs from a host with a shorter name",
            construction(shift_construction(-5)),
            unchanged(),
        ),
    ]
}

/// Volatile values that are unbound, malformed, or miscounted.
fn unbound_volatile_changes() -> Vec<(&'static str, BeforeRebind, AfterRebind)> {
    let identity = "/canonical_checkpoint/database_identity_sha256";
    vec![
        (
            "a state bundle the archive does not bind",
            Box::new(|_, _| Ok(())),
            Box::new(move |bundle, _| {
                *bundle
                    .pointer_mut(identity)
                    .ok_or_else(|| eyre!("no identity"))? = Value::from("33".repeat(32));
                Ok(())
            }),
        ),
        (
            "a short identity digest",
            bundle_field(identity, Value::from("00")),
            unchanged(),
        ),
        (
            "an uppercase identity digest",
            bundle_field(identity, Value::from("AB".repeat(32))),
            unchanged(),
        ),
        (
            "a numeric identity digest",
            bundle_field(identity, Value::from(7)),
            unchanged(),
        ),
        (
            "an extra field on the last payload entry",
            Box::new(|_, _| Ok(())),
            Box::new(|_, archive| {
                last_payload_entry(archive)?["mode"] = Value::from(420);
                Ok(())
            }),
        ),
        (
            "a string length on the last payload entry",
            Box::new(|_, _| Ok(())),
            Box::new(|_, archive| {
                let entry = last_payload_entry(archive)?;
                entry["byte_length"] = Value::from(entry["byte_length"].to_string());
                Ok(())
            }),
        ),
        (
            "an uppercase digest on the last payload entry",
            Box::new(|_, _| Ok(())),
            Box::new(|_, archive| {
                let entry = last_payload_entry(archive)?;
                entry["sha256"] = Value::from(entry["sha256"].as_str().map(str::to_uppercase));
                Ok(())
            }),
        ),
        (
            "a miscounted payload",
            Box::new(|_, _| Ok(())),
            archive_field("/payload_file_count", Value::from(1)),
        ),
        (
            "a mismeasured payload",
            Box::new(|_, _| Ok(())),
            archive_field("/payload_byte_length", Value::from(1)),
        ),
        (
            "a payload digest over another inventory",
            Box::new(|_, _| Ok(())),
            archive_field("/payload_sha256", Value::from("44".repeat(32))),
        ),
    ]
}

/// The last payload inventory entry, which a check of only the first misses.
fn last_payload_entry(archive: &mut Value) -> Result<&mut Value> {
    archive["payload_files"]
        .as_array_mut()
        .and_then(|files| files.last_mut())
        .ok_or_else(|| eyre!("payload_files is empty"))
}

/// Sidecar and store file changes no host explains, each rebound.
///
/// `frozen_shift` moves the fresh staged SST sizes to the frozen ones, which
/// depends on the host running the test.
fn sidecar_changes(frozen_shift: i64) -> Vec<(&'static str, BeforeRebind, AfterRebind)> {
    vec![
        (
            "a staged SST moving alone",
            construction(|manifest| {
                let (literal, size) = staged_size_literals(manifest)?
                    .pop()
                    .ok_or_else(|| eyre!("no staged SST"))?;
                manifest.splice(literal, (size + 1).to_string().into_bytes());
                Ok(())
            }),
            unchanged(),
        ),
        (
            "a shift longer than any host name",
            construction(shift_construction(frozen_shift - MAX_HOST_SIZE_SHIFT - 1)),
            unchanged(),
        ),
        (
            "a construction manifest with a trailing newline",
            construction(|manifest| {
                manifest.push(b'\n');
                Ok(())
            }),
            unchanged(),
        ),
        (
            "a changed segments manifest",
            Box::new(|_, sidecars| {
                sidecars
                    .get_mut(SEGMENTS_SIDECAR)
                    .ok_or_else(|| eyre!("no segments manifest"))?
                    .push(b'\n');
                Ok(())
            }),
            unchanged(),
        ),
        (
            "sidecar bytes the inventory does not list",
            Box::new(|_, _| Ok(())),
            Box::new(|_, archive| {
                for file in archive["payload_files"]
                    .as_array_mut()
                    .into_iter()
                    .flatten()
                {
                    if file["path"] == SEGMENTS_SIDECAR {
                        file["sha256"] = Value::from("55".repeat(32));
                    }
                }
                archive["payload_sha256"] = Value::from(payload_digest(archive)?);
                Ok(())
            }),
        ),
        (
            "an added store file",
            Box::new(|_, sidecars| {
                sidecars.insert("canonical.rocksdb/extra.json".to_owned(), b"{}".to_vec());
                Ok(())
            }),
            Box::new(|_, archive| {
                let files = archive["payload_files"]
                    .as_array_mut()
                    .ok_or_else(|| eyre!("payload_files is not an array"))?;
                files.push(serde_json::json!({
                    "path": "canonical.rocksdb/extra.json",
                    "byte_length": 2,
                    "sha256": sha256_hex(b"{}"),
                }));
                recount_payload(archive)
            }),
        ),
    ]
}

/// Deterministic fields the writer must reproduce, each changed and rebound.
fn deterministic_changes() -> Vec<(&'static str, BeforeRebind, AfterRebind)> {
    let mut cases: Vec<(&'static str, BeforeRebind, AfterRebind)> = [
        (
            "/canonical_checkpoint/visible_logical_replay_bytes",
            Value::from(1),
        ),
        (
            "/wallet_checkpoint/projection_accumulator_sha256",
            Value::from("66".repeat(32)),
        ),
        ("/wallet_checkpoint/total_value_zat", Value::from(1)),
        ("/canonical_checkpoint/cold_admitted", Value::from(false)),
        ("/wallet_checkpoint/utxo_count", Value::from(1)),
    ]
    .into_iter()
    .map(|(pointer, changed)| (pointer, bundle_field(pointer, changed), unchanged()))
    .collect();
    cases.push((
        "/candidate_id",
        Box::new(|_, _| Ok(())),
        archive_field("/candidate_id", Value::from("another-backup")),
    ));
    cases
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backup_equivalence_refuses_unbound_or_changed_backups() -> Result<()> {
    let frozen = frozen()?;
    let base = fresh_backup().await?;
    require_accepted(&frozen, &base, rebound_volatile_changes())?;
    require_refused(&frozen, &base, unbound_volatile_changes())?;
    let frozen_shift = frozen_construction_shift(
        (
            &serde_json::from_str(&frozen.state_bundle_manifest)?,
            &serde_json::from_str(&frozen.recovery_archive_manifest)?,
        ),
        &base.sidecars[CONSTRUCTION_SIDECAR],
    )?
    .ok_or_else(|| eyre!("no host-name shift reproduces the frozen construction manifest"))?;
    require_refused(&frozen, &base, sidecar_changes(frozen_shift))?;
    require_refused(&frozen, &base, deterministic_changes())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fresh_backup_refuses_renamed_manifest_files() -> Result<()> {
    let scratch = tempfile::tempdir()?;
    let (archive, _pin) = super::capture_backup(scratch.path()).await?;
    read_backup(&archive).wrap_err("the unchanged backup must read")?;
    for (frozen_name, renamed) in [
        (STATE_BUNDLE_FILE, "state-bundle.v2.json"),
        (RECOVERY_ARCHIVE_FILE, "recovery-archive.v2.json"),
    ] {
        fs::rename(archive.join(frozen_name), archive.join(renamed))?;
        ensure!(
            read_backup(&archive).is_err(),
            "{ARTIFACT}: a backup whose {frozen_name} was renamed to {renamed} still reads"
        );
        fs::rename(archive.join(renamed), archive.join(frozen_name))?;
    }
    read_backup(&archive).wrap_err("the restored backup must read")?;
    Ok(())
}
