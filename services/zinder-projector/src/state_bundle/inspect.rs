//! Read-only inspection of a state-bundle manifest before admission.
//!
//! Inspection keeps three facts apart: the bundle's own format, the physical
//! schema of each store it captured, and the canonical source it binds. It
//! reports them with the refusal that admission would return, so a caller can
//! tell an unsupported bundle format from a supported bundle of an
//! unsupported store. It reads the manifest and lists the bundle root, and
//! never opens, converts, or changes either checkpoint.

use std::path::Path;

use serde::Deserialize;
use zinder_core::{CanonicalReplayContract, Network};
use zinder_store::{
    CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION, CANONICAL_STORE_SCHEMA_VERSION,
};
use zinder_wallet_rocksdb::WALLET_ROCKSDB_SCHEMA_VERSION;

use super::{
    BundleRoot, STATE_BUNDLE_FORMAT_VERSION, STATE_BUNDLE_IDENTITY, StateBundleError,
    StateBundleManifest, parse_network, read_manifest_bytes,
};
use crate::recovery_archive::{InnerAdmissionRefusal, RecoveryArchiveError};

/// What a state-bundle manifest records, before admission.
#[derive(Debug)]
#[non_exhaustive]
pub enum StateBundleInspection {
    /// The manifest uses this release's format.
    Decoded(Box<StateBundleFacts>),
    /// The manifest is a state bundle in a format this release cannot decode.
    ///
    /// The format is reported by its identifier, `state-bundle`, and this
    /// version number. Format numbers from before and after a format reset can coincide, so
    /// the number alone does not order this format against the current one.
    #[non_exhaustive]
    UnsupportedFormat {
        /// Format version the manifest records.
        format_version: u16,
        /// What authenticated the manifest bytes this report comes from.
        attestation: StateBundleAttestation,
    },
}

impl StateBundleInspection {
    /// What authenticated the manifest bytes this report comes from.
    #[must_use]
    pub const fn attestation(&self) -> StateBundleAttestation {
        match self {
            Self::Decoded(facts) => facts.attestation,
            Self::UnsupportedFormat { attestation, .. } => *attestation,
        }
    }
}

/// What authenticated the state-bundle manifest bytes an inspection read.
///
/// It covers the manifest bytes only. Neither variant says anything about the
/// checkpoint payloads, which inspection never reads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum StateBundleAttestation {
    /// The manifest was read on its own, as [`StateBundleManifest::inspect`]
    /// reads a bare bundle: no outer record authenticates its bytes.
    Unattested,
    /// The manifest bytes match the SHA-256 that a private backup's outer
    /// manifest commits, and that outer manifest matched this independently
    /// retained SHA-256 before it was decoded.
    RetainedBackupManifest {
        /// Retained SHA-256 of the outer backup manifest.
        outer_manifest_sha256: [u8; 32],
    },
}

/// Facts of a decoded state-bundle manifest, kept apart from its admission.
#[derive(Debug)]
pub struct StateBundleFacts {
    manifest: StateBundleManifest,
    attestation: StateBundleAttestation,
    /// The admission refusal, wrapped once when inspected so a private
    /// backup holding this bundle reports the same value as its own.
    refusal: Option<InnerAdmissionRefusal>,
}

impl StateBundleFacts {
    /// What authenticated the manifest bytes these facts come from.
    #[must_use]
    pub const fn attestation(&self) -> StateBundleAttestation {
        self.attestation
    }

    /// Canonical store schema the bundle captured.
    #[must_use]
    pub const fn canonical_schema_version(&self) -> u16 {
        self.manifest.canonical_checkpoint.schema_version
    }

    /// Whether this release opens the captured canonical schema.
    #[must_use]
    pub const fn is_current_canonical_schema(&self) -> bool {
        self.canonical_schema_version() == CANONICAL_STORE_SCHEMA_VERSION
    }

    /// Construction-manifest format of the captured canonical store.
    #[must_use]
    pub const fn canonical_construction_manifest_version(&self) -> u16 {
        self.manifest
            .canonical_checkpoint
            .construction_manifest_version
    }

    /// Whether this release reads the captured construction-manifest format.
    #[must_use]
    pub const fn is_current_canonical_construction_manifest(&self) -> bool {
        self.canonical_construction_manifest_version()
            == CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION
    }

    /// Wallet store schema the bundle captured.
    #[must_use]
    pub const fn wallet_schema_version(&self) -> u16 {
        self.manifest.wallet_checkpoint.schema_version
    }

    /// Whether this release opens the captured wallet schema.
    #[must_use]
    pub const fn is_current_wallet_schema(&self) -> bool {
        self.wallet_schema_version() == WALLET_ROCKSDB_SCHEMA_VERSION
    }

    /// Network the manifest names, or `None` for an unknown spelling.
    ///
    /// [`Self::network_name`] reports the spelling itself.
    #[must_use]
    pub fn network(&self) -> Option<Network> {
        parse_network(&self.manifest.network)
    }

    /// Exact network name the manifest records, byte for byte.
    ///
    /// It is reported whatever it holds: an unknown spelling, for which
    /// [`Self::network`] is `None`, and a name that differs from the expected
    /// network are both returned unchanged, even when [`Self::refusal`]
    /// reports an earlier refusal.
    ///
    /// ```
    /// use zinder_projector::state_bundle::StateBundleFacts;
    ///
    /// fn recorded_network_name(facts: &StateBundleFacts) -> &str {
    ///     facts.network_name()
    /// }
    /// ```
    #[must_use]
    pub fn network_name(&self) -> &str {
        &self.manifest.network
    }

    /// SHA-256 identity of the captured canonical checkpoint, in lower-case hex.
    #[must_use]
    pub fn canonical_database_identity_sha256(&self) -> &str {
        &self.manifest.canonical_checkpoint.database_identity_sha256
    }

    /// Canonical contract identity the captured canonical store records.
    #[must_use]
    pub fn canonical_contract_identity(&self) -> &str {
        &self.manifest.canonical_checkpoint.store_identity
    }

    /// Canonical block replay format the wallet checkpoint was projected from.
    #[must_use]
    pub const fn replay_format_version(&self) -> u32 {
        self.manifest.canonical_checkpoint.replay_format_version
    }

    /// Canonical block-facts digest version the sequence digest folds.
    #[must_use]
    pub const fn block_digest_version(&self) -> u16 {
        self.manifest.canonical_checkpoint.block_digest_version
    }

    /// Whether the bundle records every field of this release's
    /// [`CanonicalReplayContract::CURRENT`]: the canonical contract identity,
    /// the replay format, the block digest version, and the sequence digest
    /// version of the fence, the canonical settled digest, and the wallet's
    /// source digest.
    #[must_use]
    pub fn is_current_replay_contract(&self) -> bool {
        let current = CanonicalReplayContract::CURRENT;
        let sequence_digest_versions = [
            self.sequence_digest_version(),
            self.canonical_settled_sequence_digest_version(),
            self.wallet_source_sequence_digest_version(),
        ];
        (
            self.canonical_contract_identity(),
            self.replay_format_version(),
            self.block_digest_version(),
        ) == (
            current.contract_identity(),
            current.replay_format_version(),
            current.block_digest_version(),
        ) && sequence_digest_versions
            .iter()
            .all(|version| *version == current.sequence_digest_version())
    }

    /// Version of the shared canonical sequence digest at the bundle fence.
    #[must_use]
    pub const fn sequence_digest_version(&self) -> u16 {
        self.manifest.fence.sequence_digest.version
    }

    /// Version of the sequence digest over the canonical checkpoint's
    /// settled blocks.
    #[must_use]
    pub const fn canonical_settled_sequence_digest_version(&self) -> u16 {
        self.manifest
            .canonical_checkpoint
            .settled_sequence_digest
            .version
    }

    /// Version of the canonical sequence digest the wallet checkpoint records
    /// for its source.
    #[must_use]
    pub const fn wallet_source_sequence_digest_version(&self) -> u16 {
        self.manifest
            .wallet_checkpoint
            .source_sequence_digest
            .version
    }

    /// Visible blocks the shared canonical sequence digest covers.
    #[must_use]
    pub const fn sequence_digest_block_count(&self) -> u64 {
        self.manifest.fence.sequence_digest.block_count
    }

    /// Shared canonical sequence digest at the bundle fence, in lower-case hex.
    #[must_use]
    pub fn sequence_digest_sha256(&self) -> &str {
        &self.manifest.fence.sequence_digest.sha256
    }

    /// First refusal that manifest admission returns for this bundle, if any.
    ///
    /// It covers the manifest fields and the bundle root's top-level entries
    /// only. `None` does not admit the bundle: it does not check checkpoint
    /// payload bytes, the receiving deployment's configuration, or cold
    /// admission of either database. [`Self::attestation`] says whether an
    /// outer record authenticated the manifest bytes.
    #[must_use]
    pub const fn refusal(&self) -> Option<&StateBundleError> {
        match &self.refusal {
            Some(refusal) => refusal.state_bundle(),
            None => None,
        }
    }

    /// Decoded manifest these facts report.
    pub(crate) const fn manifest(&self) -> &StateBundleManifest {
        &self.manifest
    }

    /// [`Self::refusal`] as the refusal of a private backup that holds this
    /// bundle, so the backup never decides the bundle's admission a second
    /// time.
    pub(crate) const fn backup_refusal(&self) -> Option<&RecoveryArchiveError> {
        match &self.refusal {
            Some(refusal) => Some(refusal.backup()),
            None => None,
        }
    }
}

/// Reads only the identity and format, so they decode before the rest of the shape.
#[derive(Deserialize)]
struct ManifestFormatProbe {
    identity: String,
    format_version: u16,
}

/// Decodes `T` only from a JSON object.
///
/// A derived struct also decodes from a positional array, which no manifest
/// format writes, so a format probe and admission both refuse an array before
/// they read a field.
pub(crate) struct JsonObject<T>(pub(crate) T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for JsonObject<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor<T>(std::marker::PhantomData<T>);

        impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for ObjectVisitor<T> {
            type Value = T;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a manifest object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
                T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
            }
        }

        deserializer
            .deserialize_map(ObjectVisitor(std::marker::PhantomData))
            .map(Self)
    }
}

impl StateBundleManifest {
    /// Reports what a complete bundle records without admitting it.
    ///
    /// The manifest's identity and format are read from its top-level JSON
    /// object before the rest of it; a manifest that is not an object, such
    /// as a positional array, is a decode error whatever version it holds. A
    /// state bundle in a format this release cannot decode is reported as
    /// [`StateBundleInspection::UnsupportedFormat`] with nothing else. A
    /// decoded manifest reports its captured stores and canonical binding
    /// with the refusal [`Self::read`] returns for `expected_network`. No
    /// outer record authenticates a bare bundle, so the report's attestation
    /// is [`StateBundleAttestation::Unattested`].
    ///
    /// # Errors
    ///
    /// Returns an error when the root or manifest cannot be read within the
    /// fixed byte limit, when the manifest is not a state bundle, or when it
    /// is not exact JSON for this release's format.
    pub fn inspect(
        root: impl AsRef<Path>,
        expected_network: Network,
    ) -> Result<StateBundleInspection, StateBundleError> {
        let (root, manifest_path, encoded) = read_manifest_bytes(root.as_ref())?;
        inspect_manifest_bytes(
            &ManifestBytes {
                root: &root,
                manifest_path: &manifest_path,
                encoded: &encoded,
                attestation: StateBundleAttestation::Unattested,
            },
            expected_network,
            &[],
        )
    }
}

/// Manifest bytes a caller already read from `manifest_path` inside the
/// retained `root`, with what authenticated them.
pub(crate) struct ManifestBytes<'a> {
    pub(crate) root: &'a BundleRoot,
    pub(crate) manifest_path: &'a Path,
    pub(crate) encoded: &'a [u8],
    pub(crate) attestation: StateBundleAttestation,
}

/// Inspects manifest bytes without reading the manifest again.
///
/// The additional entries are compile-time names another projector boundary
/// places beside the bundle, never caller-selected paths.
pub(crate) fn inspect_manifest_bytes(
    bytes: &ManifestBytes<'_>,
    expected_network: Network,
    additional_root_entries: &[&str],
) -> Result<StateBundleInspection, StateBundleError> {
    let ManifestBytes {
        root,
        manifest_path,
        encoded,
        attestation,
    } = *bytes;
    let decode_error = |source| StateBundleError::ManifestDecode {
        path: manifest_path.to_path_buf(),
        source,
    };
    let JsonObject(probe): JsonObject<ManifestFormatProbe> =
        serde_json::from_slice(encoded).map_err(decode_error)?;
    if probe.identity != STATE_BUNDLE_IDENTITY {
        return Err(StateBundleError::manifest_contract(
            "identity must be exactly state-bundle",
        ));
    }
    if probe.format_version != STATE_BUNDLE_FORMAT_VERSION {
        return Ok(StateBundleInspection::UnsupportedFormat {
            format_version: probe.format_version,
            attestation,
        });
    }
    let manifest: StateBundleManifest = serde_json::from_slice(encoded).map_err(decode_error)?;
    let refusal = manifest
        .validate_admission(root, expected_network, additional_root_entries)
        .err()
        .map(InnerAdmissionRefusal::new);
    Ok(StateBundleInspection::Decoded(Box::new(StateBundleFacts {
        manifest,
        attestation,
        refusal,
    })))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        collections::BTreeMap,
        fs,
        path::{Path, PathBuf},
    };

    use serde_json::Value;
    use tempfile::TempDir;
    use zinder_core::Network;

    use super::*;
    use crate::state_bundle::{
        CANONICAL_CHECKPOINT_DIRECTORY_NAME, STATE_BUNDLE_MANIFEST_FILE_NAME,
        WALLET_CHECKPOINT_DIRECTORY_NAME, tests::sample_manifest,
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    /// One entry of a tree, recorded without following a link.
    #[derive(Debug, PartialEq, Eq)]
    pub(crate) enum TreeEntry {
        /// A directory; its entries are recorded separately.
        Directory,
        /// A regular file with its bytes and link count.
        File { bytes: Vec<u8>, links: u64 },
        /// A symlink, dangling or not, with the target it names.
        Symlink(PathBuf),
        /// Any other file type.
        Other,
    }

    /// Every entry below `root`, recorded without following any link, so a
    /// dangling symlink is recorded and a change to a hard link count shows.
    pub(crate) fn tree_contents(root: &Path) -> TestResult<BTreeMap<PathBuf, TreeEntry>> {
        let mut contents = BTreeMap::new();
        let mut pending = vec![root.to_path_buf()];
        while let Some(directory) = pending.pop() {
            for entry in fs::read_dir(&directory)? {
                let path = entry?.path();
                let relative = path.strip_prefix(root)?.to_path_buf();
                let metadata = fs::symlink_metadata(&path)?;
                let file_type = metadata.file_type();
                let recorded = if file_type.is_symlink() {
                    TreeEntry::Symlink(fs::read_link(&path)?)
                } else if file_type.is_dir() {
                    pending.push(path);
                    TreeEntry::Directory
                } else if file_type.is_file() {
                    TreeEntry::File {
                        bytes: fs::read(&path)?,
                        links: link_count(&metadata),
                    }
                } else {
                    TreeEntry::Other
                };
                contents.insert(relative, recorded);
            }
        }
        Ok(contents)
    }

    #[cfg(unix)]
    fn link_count(metadata: &fs::Metadata) -> u64 {
        std::os::unix::fs::MetadataExt::nlink(metadata)
    }

    #[cfg(not(unix))]
    fn link_count(_metadata: &fs::Metadata) -> u64 {
        1
    }

    /// Encodes `manifest` as the positional array of its top-level fields in
    /// declared order: the complete shape a derived struct also decodes.
    pub(crate) fn positional_array(manifest: &impl serde::Serialize) -> TestResult<Vec<u8>> {
        struct FieldValues(Vec<Value>);

        impl<'de> Deserialize<'de> for FieldValues {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct InOrder;

                impl<'de> serde::de::Visitor<'de> for InOrder {
                    type Value = FieldValues;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        formatter.write_str("a manifest object")
                    }

                    fn visit_map<A: serde::de::MapAccess<'de>>(
                        self,
                        mut fields: A,
                    ) -> Result<FieldValues, A::Error> {
                        let mut values = Vec::new();
                        while let Some((_, field)) = fields.next_entry::<String, Value>()? {
                            values.push(field);
                        }
                        Ok(FieldValues(values))
                    }
                }

                deserializer.deserialize_map(InOrder)
            }
        }

        let FieldValues(values) = serde_json::from_slice(&serde_json::to_vec(manifest)?)?;
        Ok(serde_json::to_vec(&values)?)
    }

    fn bundle_with(temporary: &TempDir, manifest: &Value) -> TestResult<PathBuf> {
        bundle_at(&temporary.path().join("bundle-a"), manifest)
    }

    fn bundle_at(root: &Path, manifest: &Value) -> TestResult<PathBuf> {
        let root = root.to_path_buf();
        fs::create_dir(&root)?;
        fs::create_dir(root.join(CANONICAL_CHECKPOINT_DIRECTORY_NAME))?;
        fs::create_dir(root.join(WALLET_CHECKPOINT_DIRECTORY_NAME))?;
        fs::write(
            root.join(STATE_BUNDLE_MANIFEST_FILE_NAME),
            serde_json::to_vec_pretty(manifest)?,
        )?;
        Ok(root)
    }

    fn mutated(pointer: &str, replacement: Value) -> TestResult<Value> {
        let mut manifest = serde_json::to_value(sample_manifest()?)?;
        *manifest
            .pointer_mut(pointer)
            .ok_or("test mutation pointer must resolve")? = replacement;
        Ok(manifest)
    }

    /// Inspects `manifest` in a fresh bundle and checks that nothing changed.
    fn inspect_unchanged(
        manifest: &Value,
        network: Network,
    ) -> TestResult<Result<StateBundleInspection, StateBundleError>> {
        let temporary = TempDir::new()?;
        let root = bundle_with(&temporary, manifest)?;
        let before = tree_contents(temporary.path())?;
        let inspection = StateBundleManifest::inspect(&root, network);
        assert_eq!(tree_contents(temporary.path())?, before);
        Ok(inspection)
    }

    fn decoded(manifest: &Value, network: Network) -> TestResult<Box<StateBundleFacts>> {
        match inspect_unchanged(manifest, network)?? {
            StateBundleInspection::Decoded(facts) => Ok(facts),
            StateBundleInspection::UnsupportedFormat { format_version, .. } => {
                Err(format!("format {format_version} was not decoded").into())
            }
        }
    }

    #[test]
    fn current_bundle_reports_current_stores_and_its_canonical_binding() -> TestResult {
        let manifest = serde_json::to_value(sample_manifest()?)?;
        let facts = decoded(&manifest, Network::ZcashRegtest)?;
        assert!(facts.refusal().is_none(), "{facts:?}");
        assert_eq!(facts.attestation(), StateBundleAttestation::Unattested);
        assert!(facts.is_current_canonical_schema());
        assert!(facts.is_current_canonical_construction_manifest());
        assert!(facts.is_current_wallet_schema());
        assert!(facts.is_current_replay_contract());
        assert_eq!(
            facts.canonical_contract_identity(),
            CanonicalReplayContract::CURRENT.contract_identity()
        );
        assert_eq!(facts.network(), Some(Network::ZcashRegtest));
        assert_eq!(facts.sequence_digest_version(), 1);
        assert_eq!(facts.canonical_settled_sequence_digest_version(), 1);
        assert_eq!(facts.wallet_source_sequence_digest_version(), 1);
        assert_eq!(facts.sequence_digest_block_count(), 7);
        let admitted = sample_manifest()?;
        assert_eq!(
            facts.canonical_database_identity_sha256(),
            admitted.canonical_checkpoint_database_identity_sha256()
        );
        assert_eq!(
            facts.sequence_digest_sha256(),
            admitted.fence.sequence_digest.sha256
        );
        Ok(())
    }

    #[test]
    fn each_captured_store_is_reported_apart_from_the_bundle_format() -> TestResult {
        let canonical = CANONICAL_STORE_SCHEMA_VERSION + 1;
        let wallet_older = WALLET_ROCKSDB_SCHEMA_VERSION - 1;
        let wallet_newer = WALLET_ROCKSDB_SCHEMA_VERSION + 1;
        let current = CanonicalReplayContract::CURRENT;
        let replay = current.replay_format_version() + 1;
        let block_digest = current.block_digest_version() + 1;
        let sequence_digest = current.sequence_digest_version() + 1;
        // Expected (canonical schema, wallet schema, replay contract) currency.
        for (pointer, replacement, expected) in [
            (
                "/canonical_checkpoint/schema_version",
                Value::from(canonical),
                (false, true, true),
            ),
            (
                "/wallet_checkpoint/schema_version",
                Value::from(wallet_older),
                (true, false, true),
            ),
            (
                "/wallet_checkpoint/schema_version",
                Value::from(wallet_newer),
                (true, false, true),
            ),
            // Each field of the replay contract is checked on its own.
            (
                "/canonical_checkpoint/store_identity",
                Value::from("canonical-next"),
                (true, true, false),
            ),
            (
                "/canonical_checkpoint/replay_format_version",
                Value::from(replay),
                (true, true, false),
            ),
            (
                "/canonical_checkpoint/block_digest_version",
                Value::from(block_digest),
                (true, true, false),
            ),
            (
                "/fence/sequence_digest/version",
                Value::from(sequence_digest),
                (true, true, false),
            ),
            (
                "/canonical_checkpoint/settled_sequence_digest/version",
                Value::from(sequence_digest),
                (true, true, false),
            ),
            (
                "/wallet_checkpoint/source_sequence_digest/version",
                Value::from(sequence_digest),
                (true, true, false),
            ),
        ] {
            let manifest = mutated(pointer, replacement)?;
            let facts = decoded(&manifest, Network::ZcashRegtest)?;
            assert_eq!(
                (
                    facts.is_current_canonical_schema(),
                    facts.is_current_wallet_schema(),
                    facts.is_current_replay_contract(),
                ),
                expected,
                "{pointer}"
            );
            let refusal = facts.refusal().ok_or("a foreign store was admissible")?;
            let admitted = serde_json::from_value::<StateBundleManifest>(manifest)?
                .validate(Network::ZcashRegtest)
                .err()
                .ok_or("admission accepted a foreign store")?;
            assert_eq!(refusal.to_string(), admitted.to_string());
        }
        Ok(())
    }

    #[test]
    fn every_recorded_sequence_digest_version_is_reported_despite_an_earlier_refusal() -> TestResult
    {
        let current = CanonicalReplayContract::CURRENT.sequence_digest_version();
        let mut manifest = mutated(
            "/canonical_checkpoint/schema_version",
            Value::from(CANONICAL_STORE_SCHEMA_VERSION + 1),
        )?;
        for (pointer, version) in [
            ("/fence/sequence_digest/version", current + 1),
            (
                "/canonical_checkpoint/settled_sequence_digest/version",
                current + 2,
            ),
            (
                "/wallet_checkpoint/source_sequence_digest/version",
                current + 3,
            ),
        ] {
            *manifest
                .pointer_mut(pointer)
                .ok_or("test mutation pointer must resolve")? = Value::from(version);
        }
        // The foreign canonical schema and the other network both refuse
        // the bundle before its digest versions are compared.
        for network in [Network::ZcashRegtest, Network::ZcashTestnet] {
            let facts = decoded(&manifest, network)?;
            assert!(facts.refusal().is_some(), "{facts:?}");
            assert_eq!(
                (
                    facts.sequence_digest_version(),
                    facts.canonical_settled_sequence_digest_version(),
                    facts.wallet_source_sequence_digest_version(),
                ),
                (current + 1, current + 2, current + 3)
            );
            assert!(!facts.is_current_replay_contract());
        }
        Ok(())
    }

    #[test]
    fn wrong_network_is_reported_and_refused() -> TestResult {
        let manifest = serde_json::to_value(sample_manifest()?)?;
        let facts = decoded(&manifest, Network::ZcashTestnet)?;
        assert_eq!(facts.network(), Some(Network::ZcashRegtest));
        assert!(matches!(
            facts.refusal(),
            Some(StateBundleError::ManifestContract { reason })
                if reason == "manifest network does not match"
        ));
        Ok(())
    }

    #[test]
    fn recorded_network_name_is_reported_exactly_whatever_it_holds() -> TestResult {
        let regtest = zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest);
        let manifest = serde_json::to_value(sample_manifest()?)?;
        let facts = decoded(&manifest, Network::ZcashTestnet)?;
        assert_eq!(facts.network_name(), regtest);

        // An unknown spelling has no typed network but keeps its exact bytes,
        // and is the refusal when nothing earlier refuses the bundle.
        let unknown = "Zcash-Regtest ";
        let manifest = mutated("/network", unknown.into())?;
        let facts = decoded(&manifest, Network::ZcashRegtest)?;
        assert_eq!(facts.network(), None);
        assert_eq!(facts.network_name(), unknown);
        assert!(matches!(
            facts.refusal(),
            Some(StateBundleError::ManifestContract { reason })
                if reason.contains("is not a supported exact spelling")
        ));

        // An earlier refusal keeps its place, and the name is still reported.
        let mut manifest = mutated("/topology", "lmdb".into())?;
        *manifest
            .pointer_mut("/network")
            .ok_or("test mutation pointer must resolve")? = unknown.into();
        let facts = decoded(&manifest, Network::ZcashRegtest)?;
        assert_eq!(facts.network(), None);
        assert_eq!(facts.network_name(), unknown);
        assert!(matches!(
            facts.refusal(),
            Some(StateBundleError::ManifestContract { reason })
                if reason == "topology must be exactly rocksdb"
        ));
        Ok(())
    }

    #[test]
    fn another_bundle_format_is_reported_without_decoding_its_shape() -> TestResult {
        for format_version in [0_u16, 1, 3] {
            // A different format may lay out every other field differently.
            let manifest = serde_json::json!({
                "identity": STATE_BUNDLE_IDENTITY,
                "format_version": format_version,
                "header": {"schema": 1},
            });
            let inspection = inspect_unchanged(&manifest, Network::ZcashRegtest)??;
            assert_eq!(inspection.attestation(), StateBundleAttestation::Unattested);
            assert!(matches!(
                inspection,
                StateBundleInspection::UnsupportedFormat { format_version: observed, .. }
                    if observed == format_version
            ));
            let temporary = TempDir::new()?;
            let root = bundle_with(&temporary, &manifest)?;
            assert!(StateBundleManifest::read(&root, Network::ZcashRegtest).is_err());
        }
        Ok(())
    }

    #[test]
    fn foreign_malformed_and_incomplete_manifests_are_refused_unchanged() -> TestResult {
        let mut missing_wallet = serde_json::to_value(sample_manifest()?)?;
        missing_wallet
            .as_object_mut()
            .ok_or("manifest is an object")?
            .remove("wallet_checkpoint");
        for (manifest, foreign) in [
            (mutated("/identity", "state_bundle".into())?, true),
            (serde_json::json!({"format_version": 2}), false),
            // A positional array is no manifest object, whatever version it
            // holds.
            (serde_json::json!(["state-bundle", 2]), false),
            (serde_json::json!(["state-bundle", 0]), false),
            (serde_json::json!(["state-bundle", 3]), false),
            (missing_wallet, false),
            (mutated("/fence/chain_epoch_id", "one".into())?, false),
        ] {
            let error = inspect_unchanged(&manifest, Network::ZcashRegtest)?
                .err()
                .ok_or("a malformed manifest was inspected")?;
            if foreign {
                assert!(
                    matches!(error, StateBundleError::ManifestContract { .. }),
                    "{error}"
                );
            } else {
                assert!(
                    matches!(error, StateBundleError::ManifestDecode { .. }),
                    "{error}"
                );
            }
        }

        // A repeated field stays a decode error.
        let temporary = TempDir::new()?;
        let root = bundle_with(&temporary, &serde_json::json!({}))?;
        fs::write(
            root.join(STATE_BUNDLE_MANIFEST_FILE_NAME),
            br#"{"identity":"state-bundle","format_version":3,"format_version":3}"#,
        )?;
        assert!(matches!(
            StateBundleManifest::inspect(&root, Network::ZcashRegtest),
            Err(StateBundleError::ManifestDecode { .. })
        ));

        let temporary = TempDir::new()?;
        let root = temporary.path().join("bundle-a");
        fs::create_dir(&root)?;
        let before = tree_contents(temporary.path())?;
        assert!(StateBundleManifest::inspect(&root, Network::ZcashRegtest).is_err());
        assert_eq!(tree_contents(temporary.path())?, before);
        Ok(())
    }

    #[test]
    fn positional_array_manifest_is_refused_by_admission_and_inspection() -> TestResult {
        let manifest = sample_manifest()?;
        let temporary = TempDir::new()?;
        let root = bundle_with(&temporary, &serde_json::to_value(&manifest)?)?;
        assert_eq!(
            StateBundleManifest::read(&root, Network::ZcashRegtest)?,
            manifest
        );

        // The same manifest as a complete positional array, which a derived
        // struct decodes to the same value.
        let array = positional_array(&manifest)?;
        assert!(array.starts_with(b"[\""));
        assert_eq!(
            serde_json::from_slice::<StateBundleManifest>(&array)?,
            manifest
        );
        fs::write(root.join(STATE_BUNDLE_MANIFEST_FILE_NAME), &array)?;
        let before = tree_contents(temporary.path())?;
        assert!(matches!(
            StateBundleManifest::read(&root, Network::ZcashRegtest),
            Err(StateBundleError::ManifestDecode { .. })
        ));
        assert!(matches!(
            StateBundleManifest::inspect(&root, Network::ZcashRegtest),
            Err(StateBundleError::ManifestDecode { .. })
        ));
        assert_eq!(tree_contents(temporary.path())?, before);
        Ok(())
    }

    #[test]
    fn incomplete_layout_is_reported_as_the_admission_refusal() -> TestResult {
        let temporary = TempDir::new()?;
        let manifest = serde_json::to_value(sample_manifest()?)?;
        let root = bundle_with(&temporary, &manifest)?;
        fs::remove_dir(root.join(WALLET_CHECKPOINT_DIRECTORY_NAME))?;
        let before = tree_contents(temporary.path())?;
        let StateBundleInspection::Decoded(facts) =
            StateBundleManifest::inspect(&root, Network::ZcashRegtest)?
        else {
            return Err("a current manifest was not decoded".into());
        };
        assert_eq!(tree_contents(temporary.path())?, before);
        let refusal = facts
            .refusal()
            .ok_or("an incomplete bundle was admissible")?;
        let admitted = StateBundleManifest::read(&root, Network::ZcashRegtest)
            .err()
            .ok_or("admission accepted an incomplete bundle")?;
        assert_eq!(refusal.to_string(), admitted.to_string());
        // A bare bundle prints its refusal as admission gives it.
        assert!(
            format!("{facts:?}").contains(&format!("refusal: Some({admitted:?})")),
            "{facts:?}"
        );
        assert!(facts.backup_refusal().is_some_and(|backup| matches!(
            backup,
            RecoveryArchiveError::StateBundle { source } if std::ptr::eq(source, refusal)
        )));
        Ok(())
    }

    /// Renames the bundle at `root` away and puts a decoy at its path: a
    /// symlink to a decoy directory, or a real one. The decoy holds a forged
    /// manifest, an extra root entry, and no wallet checkpoint.
    #[cfg(unix)]
    fn replace_bundle(root: &Path, scratch: &Path, symlink: bool) -> TestResult {
        fs::rename(root, scratch.join("moved"))?;
        let decoy = if symlink {
            scratch.join("decoy")
        } else {
            root.to_path_buf()
        };
        fs::create_dir(&decoy)?;
        fs::create_dir(decoy.join(CANONICAL_CHECKPOINT_DIRECTORY_NAME))?;
        fs::write(decoy.join(STATE_BUNDLE_MANIFEST_FILE_NAME), b"forged")?;
        fs::write(decoy.join("decoy-entry"), b"")?;
        if symlink {
            std::os::unix::fs::symlink(&decoy, root)?;
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn bare_inspection_reports_only_the_root_opened_first() -> TestResult {
        let manifest = serde_json::to_value(sample_manifest()?)?;
        // The root is replaced before the manifest read or after it.
        for replace_before_read in [true, false] {
            for symlink in [true, false] {
                let temporary = TempDir::new()?;
                let root = bundle_with(&temporary, &manifest)?;
                let baseline = StateBundleManifest::inspect(&root, Network::ZcashRegtest)?;
                let StateBundleInspection::Decoded(facts) = &baseline else {
                    return Err("a current manifest was not decoded".into());
                };
                assert!(facts.refusal().is_none(), "{facts:?}");
                let case = format!("symlink {symlink}, before read {replace_before_read}");

                let opened = BundleRoot::open(&root, "state-bundle root")?;
                if replace_before_read {
                    replace_bundle(&root, temporary.path(), symlink)?;
                }
                let (manifest_path, encoded) = opened.read_manifest()?;
                if !replace_before_read {
                    replace_bundle(&root, temporary.path(), symlink)?;
                }
                let before = tree_contents(temporary.path())?;
                let bytes = ManifestBytes {
                    root: &opened,
                    manifest_path: &manifest_path,
                    encoded: &encoded,
                    attestation: StateBundleAttestation::Unattested,
                };
                let inspected = inspect_manifest_bytes(&bytes, Network::ZcashRegtest, &[])?;
                StateBundleManifest::admit_manifest_bytes(
                    &opened,
                    &manifest_path,
                    &encoded,
                    Network::ZcashRegtest,
                    &[],
                )
                .map_err(|error| format!("{case}: {error}"))?;
                assert_eq!(tree_contents(temporary.path())?, before, "{case}");
                assert_eq!(format!("{inspected:?}"), format!("{baseline:?}"), "{case}");
                // The replacement is effective: reading the path again refuses it.
                assert!(
                    StateBundleManifest::read(&root, Network::ZcashRegtest).is_err(),
                    "{case}"
                );
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn bare_reads_still_accept_a_hard_linked_manifest() -> TestResult {
        let temporary = TempDir::new()?;
        let manifest = serde_json::to_value(sample_manifest()?)?;
        let root = bundle_with(&temporary, &manifest)?;
        fs::hard_link(
            root.join(STATE_BUNDLE_MANIFEST_FILE_NAME),
            temporary.path().join("manifest-alias"),
        )?;
        StateBundleManifest::read(&root, Network::ZcashRegtest)?;
        let StateBundleInspection::Decoded(facts) =
            StateBundleManifest::inspect(&root, Network::ZcashRegtest)?
        else {
            return Err("a current manifest was not decoded".into());
        };
        assert!(facts.refusal().is_none(), "{facts:?}");
        Ok(())
    }

    /// Leaves `directory` with search permission only, as another user's
    /// `0711` directory is to this process, and restores owner access on drop.
    #[cfg(unix)]
    pub(crate) struct SearchOnlyDirectory<'a>(&'a Path);

    #[cfg(unix)]
    impl<'a> SearchOnlyDirectory<'a> {
        /// Returns `None` when this process can still list `directory`, such
        /// as when it runs as root, so the caller's check would prove nothing.
        pub(crate) fn restrict(directory: &'a Path) -> TestResult<Option<Self>> {
            use std::os::unix::fs::PermissionsExt;

            fs::set_permissions(directory, fs::Permissions::from_mode(0o111))?;
            let restricted = Self(directory);
            if fs::read_dir(directory).is_ok() {
                return Ok(None);
            }
            Ok(Some(restricted))
        }
    }

    #[cfg(unix)]
    impl Drop for SearchOnlyDirectory<'_> {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt;

            let restored = fs::set_permissions(self.0, fs::Permissions::from_mode(0o700));
            debug_assert!(restored.is_ok(), "{restored:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn bare_reads_need_only_search_permission_on_the_parent() -> TestResult {
        let manifest = serde_json::to_value(sample_manifest()?)?;
        let temporary = TempDir::new()?;
        let parent = temporary.path().join("search-only");
        fs::create_dir(&parent)?;
        let root = bundle_at(&parent.join("bundle-a"), &manifest)?;
        let alias = temporary.path().join("alias");
        std::os::unix::fs::symlink(&parent, &alias)?;
        let Some(_restricted) = SearchOnlyDirectory::restrict(&parent)? else {
            return Ok(());
        };
        for named in [root, alias.join("bundle-a")] {
            for suffix in ROOT_SUFFIXES {
                let named = with_suffix(&named, suffix);
                StateBundleManifest::read(&named, Network::ZcashRegtest)
                    .map_err(|error| format!("read {}: {error}", named.display()))?;
                let StateBundleInspection::Decoded(facts) =
                    StateBundleManifest::inspect(&named, Network::ZcashRegtest)
                        .map_err(|error| format!("inspect {}: {error}", named.display()))?
                else {
                    return Err(format!("{}: manifest was not decoded", named.display()).into());
                };
                assert!(facts.refusal().is_none(), "{}: {facts:?}", named.display());
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn bare_reads_refuse_a_symlinked_root_beneath_a_search_only_parent() -> TestResult {
        let manifest = serde_json::to_value(sample_manifest()?)?;
        let temporary = TempDir::new()?;
        let target = bundle_with(&temporary, &manifest)?;
        let parent = temporary.path().join("search-only");
        fs::create_dir(&parent)?;
        let link = parent.join("link");
        std::os::unix::fs::symlink(&target, &link)?;
        let missing = parent.join("missing");
        let Some(_restricted) = SearchOnlyDirectory::restrict(&parent)? else {
            return Ok(());
        };
        for suffix in ROOT_SUFFIXES {
            let named = with_suffix(&link, suffix);
            assert_refused_as_symlink(
                StateBundleManifest::read(&named, Network::ZcashRegtest)
                    .err()
                    .as_ref(),
                &format!("read {}", named.display()),
            );
            let named = with_suffix(&missing, suffix);
            let error = StateBundleManifest::inspect(&named, Network::ZcashRegtest).err();
            assert!(
                matches!(error, Some(StateBundleError::Io { .. })),
                "{}: {error:?}",
                named.display()
            );
        }
        Ok(())
    }

    /// `path` with `suffix` appended to its bytes, such as a trailing `/`.
    #[cfg(unix)]
    pub(crate) fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
        let mut named = path.as_os_str().to_os_string();
        named.push(suffix);
        PathBuf::from(named)
    }

    /// Every suffix a root path can carry without naming another entry.
    #[cfg(unix)]
    pub(crate) const ROOT_SUFFIXES: [&str; 5] = ["", "/", "//", "/.", "/./"];

    /// Places a root at `path` that is not a real directory: a dangling
    /// symlink, a looping symlink, a symlink to a regular file, or a regular
    /// file.
    #[cfg(unix)]
    #[derive(Clone, Copy, Debug)]
    pub(crate) enum NonDirectoryRoot {
        DanglingSymlink,
        LoopingSymlink,
        FileSymlink,
        RegularFile,
    }

    #[cfg(unix)]
    impl NonDirectoryRoot {
        pub(crate) const ALL: [Self; 4] = [
            Self::DanglingSymlink,
            Self::LoopingSymlink,
            Self::FileSymlink,
            Self::RegularFile,
        ];

        pub(crate) fn place(self, path: &Path) -> TestResult {
            use std::os::unix::fs::symlink;

            match self {
                Self::DanglingSymlink => symlink(path.with_extension("absent"), path)?,
                Self::LoopingSymlink => symlink(path, path)?,
                Self::FileSymlink => {
                    let file = path.with_extension("file");
                    fs::write(&file, b"not a directory")?;
                    symlink(&file, path)?;
                }
                Self::RegularFile => fs::write(path, b"not a directory")?,
            }
            Ok(())
        }
    }

    #[cfg(unix)]
    fn assert_refused_as_symlink(error: Option<&StateBundleError>, case: &str) {
        assert!(
            matches!(
                error,
                Some(StateBundleError::UnsafePath { reason, .. }) if reason.contains("real directory")
            ),
            "{case}: {error:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn bare_reads_refuse_a_symlinked_root_whatever_separators_follow_it() -> TestResult {
        let manifest = serde_json::to_value(sample_manifest()?)?;
        let temporary = TempDir::new()?;
        let target = bundle_with(&temporary, &manifest)?;
        let link = temporary.path().join("link");
        std::os::unix::fs::symlink(&target, &link)?;
        for suffix in ["", "/", "//", "/.", "/./"] {
            let named = with_suffix(&link, suffix);
            assert_refused_as_symlink(
                StateBundleManifest::read(&named, Network::ZcashRegtest)
                    .err()
                    .as_ref(),
                &format!("read {}", named.display()),
            );
            assert_refused_as_symlink(
                StateBundleManifest::inspect(&named, Network::ZcashRegtest)
                    .err()
                    .as_ref(),
                &format!("inspect {}", named.display()),
            );
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn bare_reads_refuse_a_root_that_is_not_a_directory_whatever_separators_follow_it() -> TestResult
    {
        for kind in NonDirectoryRoot::ALL {
            let temporary = TempDir::new()?;
            let root = temporary.path().join("bundle-a");
            kind.place(&root)?;
            for suffix in ROOT_SUFFIXES {
                let named = with_suffix(&root, suffix);
                assert_refused_as_symlink(
                    StateBundleManifest::read(&named, Network::ZcashRegtest)
                        .err()
                        .as_ref(),
                    &format!("{kind:?}: read {}", named.display()),
                );
                assert_refused_as_symlink(
                    StateBundleManifest::inspect(&named, Network::ZcashRegtest)
                        .err()
                        .as_ref(),
                    &format!("{kind:?}: inspect {}", named.display()),
                );
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn bare_reads_report_a_missing_root_as_an_io_error() -> TestResult {
        let temporary = TempDir::new()?;
        let root = temporary.path().join("bundle-a");
        for suffix in ROOT_SUFFIXES {
            let named = with_suffix(&root, suffix);
            for error in [
                StateBundleManifest::read(&named, Network::ZcashRegtest).err(),
                StateBundleManifest::inspect(&named, Network::ZcashRegtest).err(),
            ] {
                assert!(
                    matches!(error, Some(StateBundleError::Io { .. })),
                    "{}: {error:?}",
                    named.display()
                );
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn bare_reads_follow_a_symlinked_ancestor_and_keep_the_opened_root() -> TestResult {
        let manifest = serde_json::to_value(sample_manifest()?)?;
        let temporary = TempDir::new()?;
        let real = temporary.path().join("real");
        fs::create_dir(&real)?;
        let target = bundle_at(&real.join("bundle-a"), &manifest)?;
        let alias = temporary.path().join("alias");
        std::os::unix::fs::symlink(&real, &alias)?;
        let expected = fs::read(target.join(STATE_BUNDLE_MANIFEST_FILE_NAME))?;

        for suffix in ["", "/", "/."] {
            let named = with_suffix(&alias.join("bundle-a"), suffix);
            let inspected = StateBundleManifest::inspect(&named, Network::ZcashRegtest)?;
            let StateBundleInspection::Decoded(facts) = &inspected else {
                return Err(format!("{}: manifest was not decoded", named.display()).into());
            };
            assert!(facts.refusal().is_none(), "{}: {facts:?}", named.display());
            StateBundleManifest::read(&named, Network::ZcashRegtest)?;
        }

        // The opened root keeps naming and reading the directory it opened
        // after its path is replaced.
        let opened = BundleRoot::open(&alias.join("bundle-a"), "state-bundle root")?;
        assert_eq!(opened.path(), fs::canonicalize(&target)?);
        replace_bundle(&target, &real, true)?;
        let (_, encoded) = opened.read_manifest()?;
        assert_eq!(encoded, expected);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn bare_root_open_never_follows_a_root_swapped_in_after_its_parent_opened() -> TestResult {
        let manifest = serde_json::to_value(sample_manifest()?)?;
        for symlink in [true, false] {
            for suffix in ["", "/", "//", "/."] {
                let temporary = TempDir::new()?;
                let root = bundle_with(&temporary, &manifest)?;
                let named = with_suffix(&root, suffix);
                let case = format!("symlink {symlink}, {}", named.display());
                let mut replaced = None;
                let opened = BundleRoot::open_observed(&named, "state-bundle root", || {
                    replaced = Some(replace_bundle(&root, temporary.path(), symlink));
                });
                replaced.ok_or("the root was opened without opening its parent")??;
                if symlink {
                    assert_refused_as_symlink(opened.err().as_ref(), &case);
                } else {
                    // A real directory in place when the root is opened is the root.
                    let opened = opened?;
                    assert_eq!(opened.path(), fs::canonicalize(&root)?, "{case}");
                    let (_, encoded) = opened.read_manifest()?;
                    assert_eq!(encoded, b"forged", "{case}");
                }
            }
        }
        Ok(())
    }
}
