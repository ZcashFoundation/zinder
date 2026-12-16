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

use std::{collections::BTreeMap, fs, path::Path};

use eyre::{Result, WrapErr as _, ensure, eyre};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use zinder_projector::{
    recovery_archive::{
        RECOVERY_ARCHIVE_FORMAT_VERSION, RECOVERY_ARCHIVE_MANIFEST_FILE_NAME,
        RecoveryArchiveManifest,
    },
    state_bundle::{
        STATE_BUNDLE_FORMAT_VERSION, STATE_BUNDLE_MANIFEST_FILE_NAME, StateBundleManifest,
    },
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
/// State-bundle fields a fresh backup of the same chain must reproduce.
/// Database identities and digests over physical files differ every run.
const STATE_BUNDLE_REQUIRED_FIELDS: [&str; 24] = [
    "/identity",
    "/format_version",
    "/topology",
    "/network",
    "/candidate_id",
    "/fence",
    "/canonical_checkpoint/directory",
    "/canonical_checkpoint/store_identity",
    "/canonical_checkpoint/schema_version",
    "/canonical_checkpoint/construction_manifest_version",
    "/canonical_checkpoint/build_plan",
    "/canonical_checkpoint/first_retained_block",
    "/canonical_checkpoint/block_digest_version",
    "/canonical_checkpoint/replay_format_version",
    "/canonical_checkpoint/settled_sequence_digest",
    "/wallet_checkpoint/directory",
    "/wallet_checkpoint/store_identity",
    "/wallet_checkpoint/schema_version",
    "/wallet_checkpoint/event_cursor",
    "/wallet_checkpoint/source_sequence_digest",
    "/wallet_checkpoint/projection_digest",
    "/wallet_checkpoint/row_counts",
    "/wallet_checkpoint/utxo_commitment_scheme",
    "/wallet_checkpoint/utxo_commitment_sha256",
];
/// Recovery-archive fields a fresh backup of the same chain must reproduce.
const RECOVERY_ARCHIVE_REQUIRED_FIELDS: [&str; 5] = [
    "/identity",
    "/format_version",
    "/network",
    "/candidate_id",
    "/canonical_construction_manifest_version",
];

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

/// Checks the digests and counts the recovery archive binds, using only the
/// frozen bytes.
fn require_archive_bindings(
    frozen: &RecoveryManifests,
    bundle: &Value,
    archive: &Value,
) -> Result<()> {
    let bundle_digest = sha256_hex(frozen.state_bundle_manifest.as_bytes());
    ensure!(
        field_str(archive, "/source_state_bundle_manifest_sha256")? == bundle_digest,
        "the archive does not bind the frozen state-bundle bytes"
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
    let files = field(archive, "/payload_files")?
        .as_array()
        .ok_or_else(|| eyre!("payload_files is not an array"))?;
    let mut byte_length = 0;
    let mut by_path = BTreeMap::new();
    for file in files {
        byte_length += field_u64(file, "/byte_length")?;
        by_path.insert(field_str(file, "/path")?, field_str(file, "/sha256")?);
    }
    ensure!(
        field_u64(archive, "/payload_file_count")? == u64::try_from(files.len())?
            && by_path.len() == files.len()
            && field_u64(archive, "/payload_byte_length")? == byte_length,
        "the archive's payload count or length differs from its inventory"
    );
    ensure!(
        by_path.get(STATE_BUNDLE_FILE) == Some(&bundle_digest.as_str()),
        "the payload inventory does not bind the frozen state-bundle bytes"
    );
    let canonical = field_str(bundle, "/canonical_checkpoint/directory")?;
    let wallet = field_str(bundle, "/wallet_checkpoint/directory")?;
    for (directory, identity) in [
        (canonical, "/canonical_checkpoint/database_identity_sha256"),
        (wallet, "/wallet_checkpoint/database_identity_sha256"),
    ] {
        ensure!(
            by_path.get(format!("{directory}/IDENTITY").as_str())
                == Some(&field_str(bundle, identity)?),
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

/// Replaces every leaf with its JSON type and each array with its first
/// element's shape, so a renamed, added, or retyped field changes the shape.
fn shape(manifest: &Value) -> Value {
    match manifest {
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(name, field)| (name.clone(), shape(field)))
                .collect(),
        ),
        Value::Array(entries) => Value::Array(entries.first().map(shape).into_iter().collect()),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backup_writer_still_produces_the_pre_reset_manifests() -> Result<()> {
    let scratch = tempfile::tempdir()?;
    let (archive, _pin) = super::capture_backup(scratch.path()).await?;
    let fresh = RecoveryManifests {
        state_bundle_manifest: String::from_utf8(fs::read(
            archive.join(STATE_BUNDLE_MANIFEST_FILE_NAME),
        )?)?,
        recovery_archive_manifest: String::from_utf8(fs::read(
            archive.join(RECOVERY_ARCHIVE_MANIFEST_FILE_NAME),
        )?)?,
    };
    capture_if_missing(&fresh)?;
    let frozen = frozen()?;
    ensure!(
        recorded_numbers("source_versions")? == compiled_versions(),
        "{ARTIFACT}: compiled versions {:?} differ from the pre-reset source. \
         Keep the frozen source and replace this check with its admission decision.",
        compiled_versions()
    );
    for (frozen_manifest, fresh_manifest, required) in [
        (
            &frozen.state_bundle_manifest,
            &fresh.state_bundle_manifest,
            &STATE_BUNDLE_REQUIRED_FIELDS[..],
        ),
        (
            &frozen.recovery_archive_manifest,
            &fresh.recovery_archive_manifest,
            &RECOVERY_ARCHIVE_REQUIRED_FIELDS[..],
        ),
    ] {
        let frozen_manifest: Value = serde_json::from_str(frozen_manifest)?;
        let fresh_manifest: Value = serde_json::from_str(fresh_manifest)?;
        ensure!(
            shape(&frozen_manifest) == shape(&fresh_manifest),
            "{ARTIFACT}: the backup manifest layout changed. \
             Keep the frozen source and replace this check with its admission decision."
        );
        for pointer in required {
            ensure!(
                field(&frozen_manifest, pointer)? == field(&fresh_manifest, pointer)?,
                "{ARTIFACT}: {pointer} changed from the pre-reset source. \
                 Keep the frozen source and replace this check with its admission decision."
            );
        }
    }
    Ok(())
}
