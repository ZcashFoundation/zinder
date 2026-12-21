//! Public settled-segment pool checkpoint manifests, `ring` Ed25519 availability
//! bindings, persisted anti-rollback trust state, and direct-to-stage pool bootstrap.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    future::Future,
    io::{self, Read, Write},
    num::NonZeroU32,
    path::{Path, PathBuf},
};

use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zinder_core::{BlockId, Network, NetworkUpgradeActivationsFingerprintVersion};
use zinder_segments::{
    AvailabilityArtifactRef, AvailabilityEnvelopeV1, AvailabilitySignatureV1, PoolCatalogV1,
    PoolCoreSegmentEntry, PoolRawBlockSegmentEntry, PoolSegmentPin, SegmentCodec, SegmentKind,
    SupplementSegmentHeader, VerifiedAvailability, availability_signing_message,
    pool_catalog_relative_path, pool_checkpoint_file_relative_path, pool_object_relative_path,
};

use super::{
    CANONICAL, CANONICAL_CONSTRUCTION_MANIFEST_FILE_NAME, CANONICAL_STORE_SCHEMA_VERSION,
    EdgeSnapshotAttestation, EdgeSnapshotDestination, EdgeSnapshotError, EdgeSnapshotStoreConfig,
    MAX_MANIFEST_BYTES, MAX_SNAPSHOT_ENTRIES, ManifestAnchors, PinnedBootstrap,
    SEGMENTS_MANIFEST_FILE_NAME, STORE_HEADER_FILE_NAME, Workspace, checkpoint_file,
    commit_bootstrap, create_private_dir, inventory, open_regular, parent, read_bounded, refused,
    require_disjoint, resolve_destination, sibling_path, sync_tree, sync_tree_at, transfer,
    valid_component,
};
use crate::{
    RocksDbResourceBudget,
    canonical_store::{
        RocksDbCanonicalStore,
        settled_segments::layout::{
            SettledSegmentIndexEntry, SettledSegmentKind, read_segments_manifest, segment_file_path,
        },
    },
};

/// Format identifier emitted in [`PoolCheckpointManifestV1`] JSON documents.
pub const POOL_CHECKPOINT_MANIFEST_FORMAT: &str = "zinder-pool-checkpoint.v1";
/// Filename of the checkpoint manifest inside `v1/checkpoints/<shard>/<sha256>/`.
pub const POOL_CHECKPOINT_MANIFEST_FILE: &str = "checkpoint.v1.json";
/// Filename of the persisted anti-rollback trust state sidecar outside staging.
pub const POOL_TRUST_STATE_FILE: &str = "canonical.pool-trust.v1.json";

const POOL_TRUST_STATE_FORMAT: &str = "zinder-pool-trust-state.v1";
const MAX_TRUST_STATE_BYTES: u64 = 1024 * 1024;

/// One checkpoint file pinned inside [`PoolCheckpointManifestV1`].
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PoolCheckpointFile {
    /// Slash-separated relative path under `canonical-rocksdb/` (e.g. `canonical-rocksdb/CURRENT`).
    pub path: String,
    /// Exact byte length of the file.
    pub bytes: u64,
    /// Exact SHA-256 digest of the file.
    pub sha256: [u8; 32],
}

/// Checkpoint manifest binding a `RocksDB` checkpoint to a [`PoolCatalogV1`] digest.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PoolCheckpointManifestV1 {
    format: String,
    catalog_sha256: String,
    anchors: ManifestAnchors,
    checkpoint_files: Vec<PoolCheckpointFile>,
}

impl PoolCheckpointManifestV1 {
    /// Parses and validates a [`PoolCheckpointManifestV1`] from JSON bytes.
    pub fn from_json_slice(bytes: &[u8]) -> Result<Self, EdgeSnapshotError> {
        if bytes.len() as u64 > MAX_MANIFEST_BYTES {
            return Err(refused("pool checkpoint manifest exceeds the size limit"));
        }
        let decoded: Self = serde_json::from_slice(bytes)?;
        decoded.validate_inventory()?;
        Ok(decoded)
    }

    /// Serializes this validated checkpoint manifest to deterministic JSON bytes.
    pub fn to_json_vec(&self) -> Result<Vec<u8>, EdgeSnapshotError> {
        self.validate_inventory()?;
        let encoded = serde_json::to_vec_pretty(self)?;
        if encoded.len() as u64 > MAX_MANIFEST_BYTES {
            return Err(refused("pool checkpoint manifest exceeds the size limit"));
        }
        Ok(encoded)
    }

    /// Returns the SHA-256 digest of the [`PoolCatalogV1`] bound by this checkpoint.
    pub fn catalog_sha256(&self) -> Result<[u8; 32], EdgeSnapshotError> {
        decode_hex_32(&self.catalog_sha256, "catalog_sha256")
    }

    /// Iterates over `(relative_path, byte_len, sha256)` for every checkpoint file.
    pub fn files(&self) -> impl Iterator<Item = (&str, u64, [u8; 32])> {
        self.checkpoint_files
            .iter()
            .map(|entry| (entry.path.as_str(), entry.bytes, entry.sha256))
    }

    /// Validates that this checkpoint matches the receiver's store configuration,
    /// explicitly refusing missing `light_client_proofs`.
    pub fn validate_store_config(
        &self,
        config: &EdgeSnapshotStoreConfig<'_>,
    ) -> Result<(), EdgeSnapshotError> {
        let network = config.activations.network();
        let fingerprint = config
            .activations
            .fingerprint(NetworkUpgradeActivationsFingerprintVersion::CURRENT);
        let anchors = &self.anchors;
        if config.light_client_proofs && !anchors.light_client_proofs {
            return Err(refused(
                "pool checkpoint is missing required light_client_proofs",
            ));
        }
        if anchors.network_id != network.id()
            || anchors.genesis_hash != network.genesis_hash().as_bytes()
            || anchors.activation_fingerprint != fingerprint.as_bytes()
            || anchors.raw_blob_retention != config.raw_blob_retention
            || anchors.light_client_proofs != config.light_client_proofs
            || anchors.reorg_window_blocks != config.reorg_policy.reorg_window_blocks()
        {
            return Err(refused(
                "pool checkpoint store identity differs from the receiver configuration",
            ));
        }
        if anchors.history_floor.height > config.required_first_available_height.value() {
            return Err(refused(
                "pool checkpoint history starts above the height the receiver requires",
            ));
        }
        Ok(())
    }

    fn validate_inventory(&self) -> Result<(), EdgeSnapshotError> {
        if self.format != POOL_CHECKPOINT_MANIFEST_FORMAT
            || self.anchors.canonical_schema_version != CANONICAL_STORE_SCHEMA_VERSION
        {
            return Err(refused("unsupported pool checkpoint manifest format"));
        }
        let _ = self.catalog_sha256()?;
        if self.checkpoint_files.len() > MAX_SNAPSHOT_ENTRIES {
            return Err(refused("pool checkpoint inventory exceeds the entry limit"));
        }
        let mut paths = BTreeSet::new();
        for entry in &self.checkpoint_files {
            let components = entry.path.split('/').collect::<Vec<_>>();
            let valid = matches!(
                components.as_slice(),
                [CANONICAL, name] if valid_component(name) && checkpoint_file(name)
            );
            if !valid || !paths.insert(entry.path.as_str()) {
                return Err(refused(
                    "unsafe, unexpected, or duplicate pool checkpoint path",
                ));
            }
        }
        let required_manifest = format!("{CANONICAL}/{CANONICAL_CONSTRUCTION_MANIFEST_FILE_NAME}");
        let required_segments = format!("{CANONICAL}/{SEGMENTS_MANIFEST_FILE_NAME}");
        let required_header = format!("{CANONICAL}/{STORE_HEADER_FILE_NAME}");
        if !paths.contains("canonical-rocksdb/CURRENT")
            || !paths.contains(required_manifest.as_str())
            || !paths.contains(required_segments.as_str())
            || !paths.contains(required_header.as_str())
            || !paths
                .iter()
                .any(|path| path.starts_with("canonical-rocksdb/MANIFEST-"))
        {
            return Err(refused("incomplete pool checkpoint inventory"));
        }
        Ok(())
    }
}

/// Persisted anti-rollback state for one publication track.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PoolTrackTrustRecord {
    /// Highest accepted availability revision for this track.
    pub max_revision: u64,
    /// Lowercase hex SHA-256 of the exact signed payload at `max_revision`.
    pub payload_sha256: String,
}

/// Anti-rollback and anti-equivocation trust state persisted outside disposable staging
/// at `<parent(target)>/canonical.pool-trust.v1.json`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PoolTrustState {
    format: String,
    tracks: BTreeMap<String, PoolTrackTrustRecord>,
}

impl Default for PoolTrustState {
    fn default() -> Self {
        Self {
            format: POOL_TRUST_STATE_FORMAT.to_owned(),
            tracks: BTreeMap::new(),
        }
    }
}

impl PoolTrustState {
    /// Returns the canonical sidecar path `<parent(target)>/canonical.pool-trust.v1.json`.
    #[must_use]
    pub fn path_for_target(target: &Path) -> PathBuf {
        parent(target).join(POOL_TRUST_STATE_FILE)
    }

    /// Loads an existing trust-state sidecar, or returns an empty state if absent.
    pub fn load_or_default(path: &Path) -> Result<Self, EdgeSnapshotError> {
        let file = match open_regular(path) {
            Ok(file) => file,
            Err(EdgeSnapshotError::Io(err)) if err.kind() == io::ErrorKind::NotFound => {
                return Ok(Self::default());
            }
            Err(err) => return Err(err),
        };
        let bytes = read_bounded(file, MAX_TRUST_STATE_BYTES)?;
        let decoded: Self = serde_json::from_slice(&bytes)?;
        if decoded.format != POOL_TRUST_STATE_FORMAT {
            return Err(refused("unsupported pool trust-state format"));
        }
        for record in decoded.tracks.values() {
            let _ = decode_hex_32(&record.payload_sha256, "trust state payload_sha256")?;
        }
        Ok(decoded)
    }

    /// Verifies that `(track_id, revision, payload_sha256)` does not regress below
    /// `min_revision` or previously persisted state, and does not equivocate at the same revision.
    pub fn check_candidate(
        &self,
        track_id: &str,
        revision: u64,
        payload_sha256: [u8; 32],
        min_revision: Option<u64>,
    ) -> Result<(), EdgeSnapshotError> {
        if let Some(floor) = min_revision
            && revision < floor
        {
            return Err(refused(format!(
                "availability track '{track_id}' revision {revision} is below --min-revision {floor}"
            )));
        }
        if let Some(existing) = self.tracks.get(track_id) {
            if revision < existing.max_revision {
                return Err(refused(format!(
                    "availability track '{track_id}' revision {revision} regresses below persisted revision {}",
                    existing.max_revision
                )));
            }
            let expected_hex = encode_lower_hex(&payload_sha256);
            if revision == existing.max_revision && existing.payload_sha256 != expected_hex {
                return Err(refused(format!(
                    "availability track '{track_id}' revision {revision} payload differs from persisted digest"
                )));
            }
        }
        Ok(())
    }

    /// Records `(track_id, revision, payload_sha256)` and atomically persists the sidecar.
    pub fn record_and_persist(
        &mut self,
        path: &Path,
        track_id: &str,
        revision: u64,
        payload_sha256: [u8; 32],
    ) -> Result<(), EdgeSnapshotError> {
        self.check_candidate(track_id, revision, payload_sha256, None)?;
        self.tracks.insert(
            track_id.to_owned(),
            PoolTrackTrustRecord {
                max_revision: revision,
                payload_sha256: encode_lower_hex(&payload_sha256),
            },
        );
        let encoded = serde_json::to_vec_pretty(self)?;
        let parent_dir = parent(path);
        fs::create_dir_all(parent_dir)?;
        let staging = sibling_path(path, ".tmp")?;
        let mut temp = File::create(&staging)?;
        temp.write_all(&encoded)?;
        temp.sync_all()?;
        drop(temp);
        fs::rename(&staging, path)?;
        File::open(parent_dir)?.sync_all()?;
        Ok(())
    }
}

/// Verifies an [`AvailabilityEnvelopeV1`] using `ring::signature::ED25519` against
/// `trusted_keys` and enforces lifetime and expiration against `now_unix_s`.
pub fn verify_pool_availability_envelope(
    envelope_bytes: &[u8],
    trusted_keys: &[[u8; 32]],
    now_unix_s: u64,
) -> Result<VerifiedAvailability, EdgeSnapshotError> {
    if trusted_keys.is_empty() {
        return Err(refused(
            "at least one trusted Ed25519 public key is required",
        ));
    }
    let envelope = AvailabilityEnvelopeV1::from_json_slice(envelope_bytes)
        .map_err(|err| refused(err.to_string()))?;
    envelope
        .verify_with(now_unix_s, |_key_id, message, sig| {
            trusted_keys.iter().any(|public_key| {
                UnparsedPublicKey::new(&ED25519, public_key)
                    .verify(message, sig)
                    .is_ok()
            })
        })
        .map_err(|err| refused(err.to_string()))
}

/// Signs exact `payload_bytes` using a PKCS#8 Ed25519 signing key file and
/// `ring::signature::Ed25519KeyPair`, returning an [`AvailabilitySignatureV1`].
pub fn sign_availability_payload_with_key_file(
    payload_bytes: &[u8],
    signing_key_path: &Path,
) -> Result<AvailabilitySignatureV1, EdgeSnapshotError> {
    let key_file = open_regular(&signing_key_path.canonicalize()?)?;
    let key = Ed25519KeyPair::from_pkcs8_maybe_unchecked(&read_bounded(&key_file, 1024)?)
        .map_err(|_| refused("invalid Ed25519 PKCS#8 signing key"))?;
    let pub_digest: [u8; 32] = Sha256::digest(key.public_key().as_ref()).into();
    let key_id = encode_lower_hex(&pub_digest[..8]);
    let message = availability_signing_message(payload_bytes);
    let signature = key.sign(&message);
    Ok(AvailabilitySignatureV1 {
        key_id,
        ed25519_sig_hex: encode_lower_hex(signature.as_ref()),
    })
}

/// Summary of an exported public pool snapshot layout.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolExportSummary {
    /// Network of the exported canonical store.
    pub network: Network,
    /// First retained block identity.
    pub history_floor: BlockId,
    /// Settled snapshot boundary block identity.
    pub settled_tip: BlockId,
    /// Reference to `v1/catalogs/<shard>/<sha256>.json`.
    pub catalog_ref: AvailabilityArtifactRef,
    /// Reference to `v1/checkpoints/<shard>/<sha256>/checkpoint.v1.json`.
    pub checkpoint_manifest_ref: AvailabilityArtifactRef,
    /// Number of settled `.zseg` objects written under `v1/objects/`.
    pub segment_count: usize,
    /// Number of checkpoint files written under `v1/checkpoints/`.
    pub checkpoint_file_count: usize,
}

/// Exports a settled, 4,096-aligned canonical store into the public v1 pool layout
/// (`v1/objects/`, `v1/catalogs/`, and `v1/checkpoints/`).
pub fn export_pool_snapshot(
    store: &mut RocksDbCanonicalStore,
    output_dir: &Path,
) -> Result<PoolExportSummary, EdgeSnapshotError> {
    let source = store.path().canonicalize()?;
    let output = resolve_destination(output_dir)?;
    let stage = sibling_path(&output, ".pool-export.staging")?;
    require_disjoint(&[&source, &output, &stage])?;

    let attestation = EdgeSnapshotAttestation::read(store)?;
    let anchors = attestation.manifest_anchors(store)?;
    let network = store.network();
    let history_floor = attestation.history_floor;
    let settled_tip = attestation.checkpoint.block_id;

    let work = Workspace::create(stage)?;
    let clean_canonical = prepare_clean_checkpoint(store, &work.path, &anchors)?;
    let pool_root = work.path.join("pool");
    create_private_dir(&pool_root)?;

    let (catalog, segment_count) =
        export_pool_segments(&clean_canonical, &pool_root, history_floor)?;
    let catalog_bytes = catalog
        .to_json_vec()
        .map_err(|err| refused(err.to_string()))?;
    let catalog_sha256 = PoolCatalogV1::sha256_of_bytes(&catalog_bytes);
    let catalog_rel = pool_catalog_relative_path(catalog_sha256);
    write_relative_file(&pool_root, &catalog_rel, &catalog_bytes)?;

    let (checkpoint_manifest_ref, checkpoint_file_count) =
        export_pool_checkpoint_files(&clean_canonical, &pool_root, anchors, catalog_sha256)?;

    sync_tree(&pool_root)?;
    super::publish(&pool_root, &output)?;
    Ok(PoolExportSummary {
        network,
        history_floor,
        settled_tip,
        catalog_ref: AvailabilityArtifactRef {
            sha256: catalog_sha256,
            byte_len: catalog_bytes.len() as u64,
            path: catalog_rel,
        },
        checkpoint_manifest_ref,
        segment_count,
        checkpoint_file_count,
    })
}

fn prepare_clean_checkpoint(
    store: &mut RocksDbCanonicalStore,
    work_path: &Path,
    expected_anchors: &ManifestAnchors,
) -> Result<PathBuf, EdgeSnapshotError> {
    let working_copy = work_path.join("working-copy");
    store.create_owner_checkpoint_physical(&working_copy)?;
    let config = EdgeSnapshotStoreConfig {
        activations: store
            .network_upgrade_activations()
            .ok_or_else(|| refused("missing admitted schedule"))?,
        raw_blob_retention: store.raw_blob_retention(),
        light_client_proofs: store.light_client_proofs(),
        reorg_policy: store.reorg_policy(),
        required_first_available_height: store.ready_evidence().first_retained_block.height,
        resource_budget: RocksDbResourceBudget::read_only_probe_defaults(),
    };
    let copy = config.open(&working_copy)?;
    copy.reset_restored_local_state()?;
    drop(copy);
    let mut copy = config.open(&working_copy)?;
    if EdgeSnapshotAttestation::read(&copy)?.manifest_anchors(&copy)? != *expected_anchors {
        return Err(refused("checkpoint anchors changed during pool export"));
    }
    let clean_bundle = work_path.join("clean-bundle");
    create_private_dir(&clean_bundle)?;
    let clean_canonical = clean_bundle.join(CANONICAL);
    copy.create_owner_checkpoint_physical(&clean_canonical)?;
    drop(copy);
    Ok(clean_canonical)
}

fn export_pool_segments(
    clean_canonical: &Path,
    pool_root: &Path,
    history_floor: BlockId,
) -> Result<(PoolCatalogV1, usize), EdgeSnapshotError> {
    let manifest = read_segments_manifest(clean_canonical)
        .map_err(|err| refused(format!("failed to read segments-manifest.json: {err}")))?;
    let catalog_sealed_tip = manifest
        .sealed_tip
        .ok_or_else(|| refused("canonical store has no sealed segments to export into pool"))?;
    let mut core_entries = Vec::with_capacity(manifest.entries.len());
    let mut raw_entries = Vec::with_capacity(manifest.raw_block_entries.len());
    let mut segment_count = 0_usize;

    for entry in &manifest.entries {
        let shielded =
            export_core_shielded_pin(clean_canonical, pool_root, entry, &mut segment_count)?;
        let supplement =
            export_core_supplement_pin(clean_canonical, pool_root, entry, &mut segment_count)?;
        core_entries.push(PoolCoreSegmentEntry {
            start_height: entry.start_height,
            end_block: entry.end_block,
            shielded,
            supplement,
        });
    }
    for raw_id in &manifest.raw_block_entries {
        let source_path = segment_file_path(
            clean_canonical,
            SettledSegmentKind::RawBlock,
            raw_id.start_height,
            raw_id.end_block.height,
        )
        .map_err(|err| refused(err.to_string()))?;
        let (byte_len, content_sha256) = copy_to_pool_object(&source_path, pool_root)?;
        segment_count = segment_count.saturating_add(1);
        raw_entries.push(PoolRawBlockSegmentEntry {
            start_height: raw_id.start_height,
            end_block: raw_id.end_block,
            raw_block: PoolSegmentPin {
                kind: SegmentKind::RawBlock,
                start_height: raw_id.start_height,
                end_block: raw_id.end_block,
                byte_len,
                content_sha256,
                file_sha256: raw_id.sha256,
                index_sha256: raw_id.index_sha256,
                artifact_schema_version: 0,
                codec: Some(SegmentCodec::from(raw_id.codec)),
                chunk_blocks: None,
            },
        });
    }
    let catalog = PoolCatalogV1 {
        network: manifest.network,
        history_floor,
        settled_tip: catalog_sealed_tip,
        entries: core_entries,
        raw_block_entries: raw_entries,
    };
    catalog.validate().map_err(|err| refused(err.to_string()))?;
    Ok((catalog, segment_count))
}

fn export_core_shielded_pin(
    clean_canonical: &Path,
    pool_root: &Path,
    entry: &SettledSegmentIndexEntry,
    segment_count: &mut usize,
) -> Result<PoolSegmentPin, EdgeSnapshotError> {
    let path = segment_file_path(
        clean_canonical,
        SettledSegmentKind::Shielded,
        entry.start_height,
        entry.end_block.height,
    )
    .map_err(|err| refused(err.to_string()))?;
    let (byte_len, content_sha256) = copy_to_pool_object(&path, pool_root)?;
    *segment_count = segment_count.saturating_add(1);
    Ok(PoolSegmentPin {
        kind: SegmentKind::Shielded,
        start_height: entry.start_height,
        end_block: entry.end_block,
        byte_len,
        content_sha256,
        file_sha256: entry.shielded_identity.sha256,
        index_sha256: entry.shielded_identity.index_sha256,
        artifact_schema_version: entry.shielded_identity.artifact_schema_version,
        codec: None,
        chunk_blocks: None,
    })
}

fn export_core_supplement_pin(
    clean_canonical: &Path,
    pool_root: &Path,
    entry: &SettledSegmentIndexEntry,
    segment_count: &mut usize,
) -> Result<Option<PoolSegmentPin>, EdgeSnapshotError> {
    let Some(sup_id) = &entry.supplement_identity else {
        return Ok(None);
    };
    let path = segment_file_path(
        clean_canonical,
        SettledSegmentKind::Supplement,
        entry.start_height,
        entry.end_block.height,
    )
    .map_err(|err| refused(err.to_string()))?;
    let (byte_len, content_sha256) = copy_to_pool_object(&path, pool_root)?;
    let header = read_supplement_header(&path, sup_id, byte_len)?;
    *segment_count = segment_count.saturating_add(1);
    Ok(Some(PoolSegmentPin {
        kind: SegmentKind::Supplement,
        start_height: entry.start_height,
        end_block: entry.end_block,
        byte_len,
        content_sha256,
        file_sha256: sup_id.sha256,
        index_sha256: sup_id.index_sha256,
        artifact_schema_version: sup_id.artifact_schema_version,
        codec: Some(SegmentCodec::from(
            header.codec().map_err(|err| refused(err.to_string()))?,
        )),
        chunk_blocks: Some(header.chunk_blocks()),
    }))
}

fn read_supplement_header(
    path: &Path,
    sup_id: &crate::settled_supplement_segment::SupplementSegmentIdentity,
    byte_len: u64,
) -> Result<SupplementSegmentHeader, EdgeSnapshotError> {
    let mut file = open_regular(path)?;
    let mut header_bytes = [0_u8; 128];
    file.read_exact(&mut header_bytes)?;
    let seg_id = zinder_segments::SupplementSegmentIdentity {
        network: sup_id.network,
        artifact_schema_version: sup_id.artifact_schema_version,
        start_height: sup_id.start_height,
        end_block: sup_id.end_block,
        sha256: sup_id.sha256,
        index_sha256: sup_id.index_sha256,
    };
    SupplementSegmentHeader::decode(&header_bytes, &seg_id, byte_len)
        .map_err(|err| refused(err.to_string()))
}

fn copy_to_pool_object(
    source_path: &Path,
    pool_root: &Path,
) -> Result<(u64, [u8; 32]), EdgeSnapshotError> {
    let (byte_len, content_sha256) = transfer(source_path, None, None)?;
    let rel_path = pool_object_relative_path(content_sha256);
    let dest = pool_root.join(&rel_path);
    if !dest.exists() {
        fs::create_dir_all(parent(&dest))?;
        let copied = transfer(source_path, Some(&dest), Some(byte_len))?;
        if copied != (byte_len, content_sha256) {
            return Err(refused("segment file changed during pool export"));
        }
    }
    Ok((byte_len, content_sha256))
}

fn export_pool_checkpoint_files(
    clean_canonical: &Path,
    pool_root: &Path,
    anchors: ManifestAnchors,
    catalog_sha256: [u8; 32],
) -> Result<(AvailabilityArtifactRef, usize), EdgeSnapshotError> {
    let bundle_root = parent(clean_canonical);
    let mut checkpoint_files = Vec::new();
    let mut staged_files = Vec::new();
    for (relative, full_path) in inventory(bundle_root)? {
        let components = relative.split('/').collect::<Vec<_>>();
        if !matches!(components.as_slice(), [CANONICAL, name] if checkpoint_file(name)) {
            continue;
        }
        let (bytes, sha256) = transfer(&full_path, None, None)?;
        if Path::new(&relative).extension() == Some(std::ffi::OsStr::new("log")) && bytes != 0 {
            return Err(refused("exported pool checkpoint contains a nonempty WAL"));
        }
        staged_files.push((relative.clone(), full_path, bytes, sha256));
        checkpoint_files.push(PoolCheckpointFile {
            path: relative,
            bytes,
            sha256,
        });
    }
    let manifest = PoolCheckpointManifestV1 {
        format: POOL_CHECKPOINT_MANIFEST_FORMAT.to_owned(),
        catalog_sha256: encode_lower_hex(&catalog_sha256),
        anchors,
        checkpoint_files,
    };
    let manifest_bytes = manifest.to_json_vec()?;
    let manifest_sha256: [u8; 32] = Sha256::digest(&manifest_bytes).into();
    for (relative, full_path, bytes, sha256) in &staged_files {
        let pool_rel = pool_checkpoint_file_relative_path(manifest_sha256, relative)
            .map_err(|err| refused(err.to_string()))?;
        let dest = pool_root.join(&pool_rel);
        fs::create_dir_all(parent(&dest))?;
        if transfer(full_path, Some(&dest), Some(*bytes))? != (*bytes, *sha256) {
            return Err(refused("checkpoint file changed during pool export"));
        }
    }
    let manifest_rel =
        pool_checkpoint_file_relative_path(manifest_sha256, POOL_CHECKPOINT_MANIFEST_FILE)
            .map_err(|err| refused(err.to_string()))?;
    write_relative_file(pool_root, &manifest_rel, &manifest_bytes)?;
    Ok((
        AvailabilityArtifactRef {
            sha256: manifest_sha256,
            byte_len: manifest_bytes.len() as u64,
            path: manifest_rel,
        },
        staged_files.len(),
    ))
}

fn write_relative_file(
    root: &Path,
    relative: &str,
    content: &[u8],
) -> Result<(), EdgeSnapshotError> {
    let dest = root.join(relative);
    fs::create_dir_all(parent(&dest))?;
    let mut file = File::create_new(&dest)?;
    file.write_all(content)?;
    file.sync_all()?;
    Ok(())
}

/// Admits, verifies, attests, and atomically publishes a direct-to-stage pool checkpoint.
///
/// Verifies `CURRENT` and anchors, samples retained blocks, calls
/// `reset_restored_local_state()`, runs validator attestation and pre-publication
/// availability revalidation, and atomically publishes `<target>`.
pub async fn finalize_bootstrapped_pool_store<F, E>(
    mut destination: EdgeSnapshotDestination,
    manifest: &PoolCheckpointManifestV1,
    config: EdgeSnapshotStoreConfig<'_>,
    spot_check_blocks: NonZeroU32,
    attest_and_revalidate: impl FnOnce(EdgeSnapshotAttestation) -> F,
) -> Result<(), E>
where
    F: Future<Output = Result<(), E>>,
    E: From<EdgeSnapshotError>,
{
    let stage = destination.stage_path().to_path_buf();
    let canonical = stage.join(CANONICAL);
    verify_staged_current(&canonical, manifest)?;
    let staged_store = config.open(&canonical)?;
    let mut evidence = EdgeSnapshotAttestation::read(&staged_store)?;
    if evidence.manifest_anchors(&staged_store)? != manifest.anchors {
        return Err(refused("signed pool checkpoint anchors disagree with staged store").into());
    }
    evidence.sample(&staged_store, spot_check_blocks)?;
    staged_store
        .reset_restored_local_state()
        .map_err(EdgeSnapshotError::from)?;
    drop(staged_store);
    drop(config.open(&canonical)?);
    let staged = PinnedBootstrap::open(&destination)?;
    attest_and_revalidate(evidence).await?;
    staged.verify(&destination)?;
    rustix::fs::fchmod(&staged.canonical.directory, rustix::fs::Mode::RWXU)
        .map_err(io::Error::from)
        .map_err(EdgeSnapshotError::from)?;
    sync_tree_at(&staged.canonical.directory)?;
    destination.set_preserve_stage_on_drop(false);
    commit_bootstrap(&destination, &staged)?;
    Ok(())
}

fn verify_staged_current(
    canonical_dir: &Path,
    manifest: &PoolCheckpointManifestV1,
) -> Result<(), EdgeSnapshotError> {
    let current = read_bounded(open_regular(&canonical_dir.join("CURRENT"))?, 255)?;
    let name = std::str::from_utf8(&current)
        .ok()
        .and_then(|line| line.strip_suffix('\n'));
    if !name.is_some_and(|manifest_name| {
        manifest_name.starts_with("MANIFEST-")
            && checkpoint_file(manifest_name)
            && manifest
                .files()
                .any(|(path, _, _)| path.strip_prefix("canonical-rocksdb/") == Some(manifest_name))
    }) {
        return Err(refused(
            "pool checkpoint CURRENT must name a manifest file in checkpoint_files",
        ));
    }
    Ok(())
}

fn encode_lower_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    for &byte in bytes {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
}

fn decode_hex_32(encoded: &str, label: &str) -> Result<[u8; 32], EdgeSnapshotError> {
    if encoded.len() != 64 {
        return Err(refused(format!(
            "{label} must be 64 lowercase hexadecimal characters"
        )));
    }
    let mut out = [0_u8; 32];
    let (pairs, _) = encoded.as_bytes().as_chunks::<2>();
    for (slot, chunk) in out.iter_mut().zip(pairs) {
        let high = decode_hex_nibble(chunk[0], label)?;
        let low = decode_hex_nibble(chunk[1], label)?;
        *slot = (high << 4) | low;
    }
    Ok(out)
}

fn decode_hex_nibble(byte: u8, label: &str) -> Result<u8, EdgeSnapshotError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(refused(format!(
            "{label} must be 64 lowercase hexadecimal characters"
        ))),
    }
}
