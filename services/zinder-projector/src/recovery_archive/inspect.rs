//! Read-only inspection of a private backup before verification or restore.

use std::path::{Path, PathBuf};

use serde::Deserialize;
use sha2::{Digest, Sha256};
use zinder_core::Network;
use zinder_store::CanonicalConstructionManifestBinding;

use crate::state_bundle::{
    BundleRoot, JsonObject, ManifestBytes, STATE_BUNDLE_MANIFEST_MAX_BYTES, StateBundleAttestation,
    StateBundleError, StateBundleInspection, StateBundleManifest, inspect_manifest_bytes,
};

use super::{
    CANONICAL_CHECKPOINT_DIRECTORY_NAME, MAX_RECOVERY_ARCHIVE_MANIFEST_BYTES,
    RECOVERY_ARCHIVE_FORMAT_VERSION, RECOVERY_ARCHIVE_IDENTITY,
    RECOVERY_ARCHIVE_MANIFEST_FILE_NAME, RecoveryArchiveError, RecoveryArchiveManifest,
    STATE_BUNDLE_MANIFEST_FILE_NAME, bind_checkpoint_database_identities, bind_inner_manifest,
    require_construction_manifest_binding, require_construction_manifest_sha256,
    require_inner_manifest_digest, require_trusted_manifest_digest, validate_decoded_manifest,
};

const ARCHIVE_ROOT_PURPOSE: &str = "private backup";
const OUTER_MANIFEST_PURPOSE: &str = "recovery archive manifest";
const INNER_MANIFEST_PURPOSE: &str = "recovery archive inner state-bundle manifest";
const CONSTRUCTION_MANIFEST_PURPOSE: &str = "canonical construction-manifest sidecar";
/// Entries a backup places beside the inner state bundle.
const ROOT_ENTRIES: [&str; 1] = [RECOVERY_ARCHIVE_MANIFEST_FILE_NAME];

/// What a private backup's manifests record, before verification.
#[derive(Debug)]
#[non_exhaustive]
pub enum RecoveryArchiveInspection {
    /// The outer manifest uses this release's format.
    Decoded(Box<RecoveryArchiveFacts>),
    /// The outer manifest is a recovery archive in a format this release
    /// cannot decode.
    ///
    /// The format is reported by its identifier, `zinder-recovery-archive`,
    /// and this version number. Format numbers from before and after a format reset can coincide, so
    /// the number alone does not order this format against the current one.
    UnsupportedFormat {
        /// Format version the outer manifest records.
        format_version: u16,
    },
}

/// Facts of a decoded private backup, kept apart from its admission.
///
/// The outer archive format, the inner state bundle with the stores it
/// captured, and the binding between them are separate facts. The inner
/// facts are reported only after the trusted outer manifest authenticates
/// the inner manifest bytes.
pub struct RecoveryArchiveFacts {
    payload_file_count: u64,
    payload_byte_length: u64,
    state_bundle: Option<StateBundleInspection>,
    /// A refusal of the backup itself, or of a binding between its
    /// manifests. An inner admission refusal is held by the decoded inner
    /// report instead.
    archive_refusal: Option<RecoveryArchiveError>,
}

/// Prints the refusal [`RecoveryArchiveFacts::refusal`] reports.
#[allow(
    clippy::missing_fields_in_debug,
    reason = "`refusal` prints `archive_refusal`, or the inner refusal it falls back to"
)]
impl std::fmt::Debug for RecoveryArchiveFacts {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RecoveryArchiveFacts")
            .field("payload_file_count", &self.payload_file_count)
            .field("payload_byte_length", &self.payload_byte_length)
            .field("state_bundle", &self.state_bundle)
            .field("refusal", &self.refusal())
            .finish()
    }
}

/// An inner state-bundle refusal wrapped once as the backup's own refusal.
///
/// The decoded inner report owns it, so [`RecoveryArchiveFacts::refusal`] and
/// the inner [`crate::state_bundle::StateBundleFacts::refusal`] report the
/// same value instead of two admissions of the same bytes.
pub(crate) struct InnerAdmissionRefusal(RecoveryArchiveError);

impl InnerAdmissionRefusal {
    /// Wraps an inner admission refusal; this is the only constructor.
    pub(crate) const fn new(source: StateBundleError) -> Self {
        Self(RecoveryArchiveError::StateBundle { source })
    }

    /// The refusal as the backup reports it.
    pub(crate) const fn backup(&self) -> &RecoveryArchiveError {
        &self.0
    }

    /// The refusal as the inner report gives it; [`Self::new`] makes it
    /// always present.
    pub(crate) const fn state_bundle(&self) -> Option<&StateBundleError> {
        let RecoveryArchiveError::StateBundle { source } = &self.0 else {
            return None;
        };
        Some(source)
    }
}

/// Prints the inner refusal, as the inner report gives it.
impl std::fmt::Debug for InnerAdmissionRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.state_bundle() {
            Some(source) => source.fmt(formatter),
            None => self.0.fmt(formatter),
        }
    }
}

impl RecoveryArchiveFacts {
    /// Regular payload files the outer manifest commits.
    #[must_use]
    pub const fn payload_file_count(&self) -> u64 {
        self.payload_file_count
    }

    /// Payload bytes a restore copies.
    #[must_use]
    pub const fn payload_byte_length(&self) -> u64 {
        self.payload_byte_length
    }

    /// Inner state bundle the outer manifest authenticates.
    ///
    /// Its [`StateBundleInspection::attestation`] is
    /// [`StateBundleAttestation::RetainedBackupManifest`]: the inner manifest
    /// bytes match the outer manifest's commitment, which says nothing about
    /// payload bytes. It is `None` only when the outer manifest is refused
    /// and the inner manifest could not be read, authenticated, or decoded;
    /// [`Self::refusal`] then reports the outer refusal.
    #[must_use]
    pub const fn state_bundle(&self) -> Option<&StateBundleInspection> {
        self.state_bundle.as_ref()
    }

    /// First refusal the manifests give before any payload byte is read.
    ///
    /// It is the first refusal in verification order: the outer manifest
    /// before the inner one. It covers the outer manifest, the inner state-bundle manifest, the
    /// bindings between them and the canonical construction-manifest sidecar,
    /// and the archive's top-level entries. The sidecar is refused on its
    /// committed digest before it is decoded, so a sidecar that is both
    /// uncommitted and undecodable is refused on its digest, where
    /// verification refuses it as undecodable. `None` does not admit the
    /// backup: it does not check payload bytes or the receiving deployment's
    /// configuration, and [`super::verify_private_backup`] still checks every
    /// payload byte and cold-admits both databases.
    ///
    /// An inner admission refusal is reported as
    /// [`RecoveryArchiveError::StateBundle`] holding the same value the
    /// inner report's [`crate::state_bundle::StateBundleFacts::refusal`]
    /// gives, so the two never disagree.
    #[must_use]
    pub const fn refusal(&self) -> Option<&RecoveryArchiveError> {
        match (&self.archive_refusal, &self.state_bundle) {
            (Some(refusal), _) => Some(refusal),
            (None, Some(StateBundleInspection::Decoded(inner))) => inner.backup_refusal(),
            (None, Some(StateBundleInspection::UnsupportedFormat { .. }) | None) => None,
        }
    }
}

/// Reads only the identity and format, so they decode before the rest of the shape.
#[derive(Deserialize)]
struct ManifestFormatProbe {
    identity: String,
    format_version: u16,
}

/// Reports what a private backup's manifests record, without verifying or
/// restoring it.
///
/// Like [`super::verify_private_backup`], the exact outer manifest must match
/// the independently retained `expected_sha256` before it is decoded. The
/// outer identity and format are read from the manifest's top-level JSON
/// object before the rest of it, and a format this release cannot decode is
/// reported with nothing else. A decoded backup's outer manifest is validated
/// first, as verification validates it.
/// Inspection then reads the inner state-bundle manifest once, as a regular
/// unlinked file within its byte limit, and checks those bytes against the
/// SHA-256 the outer manifest commits before decoding them. The inner facts
/// and the refusal both come from those exact bytes. The inner fields and the
/// archive's top-level entries are validated once, and the backup reports
/// that one result, so a later change to those entries is not seen. When the
/// outer manifest is refused, a missing, unreadable, unauthenticated, or
/// malformed inner manifest leaves [`RecoveryArchiveFacts::state_bundle`]
/// empty and the outer refusal is reported. When no earlier check refuses
/// the backup, inspection reads the canonical construction-manifest sidecar
/// once, under the same file rules and the sidecar's byte limit, and checks
/// its domain-separated SHA-256 against the digest the inner manifest
/// commits before decoding those bytes. Inspection reads only the two manifests and
/// that sidecar, and never walks, copies, or opens the payload.
///
/// On Unix, inspection opens the archive directory once and holds it open
/// until it returns. The archive's parent is resolved first, following any
/// symlinked ancestor, and the archive's own name is then opened beneath it
/// without following it, so an archive that is a symlink or not a directory
/// is refused whatever separators follow its name. The parent needs only
/// search permission, so an archive beneath another user's `0711` directory
/// can be inspected; the archive itself must be readable. Both manifests are
/// read relative to the archive handle, the checkpoint directories and
/// top-level entries are checked through it, and the checkpoint directory
/// that holds the sidecar is opened relative to it. Renaming or replacing the
/// archive path during inspection therefore cannot redirect a read or mix two
/// directories into one report. [`super::verify_private_backup`] and
/// [`super::restore_private_backup`] admit the archive path by the same open.
///
/// # Errors
///
/// Returns an error when the archive path contains a `..` component or does
/// not name a real directory, when the outer manifest is a symlink, a hard link, or
/// another file type, or cannot be read within its byte limit, when its bytes
/// differ from `expected_sha256`, or when it is not this release's exact
/// encoding of its declared identity. When the outer manifest is not refused,
/// the same conditions on the inner manifest, and an outer manifest that does
/// not commit the inner bytes, are errors too.
pub fn inspect_private_backup(
    archive: &Path,
    network: Network,
    expected_sha256: &[u8; 32],
) -> Result<RecoveryArchiveInspection, RecoveryArchiveError> {
    let archive = open_archive_root(archive)?;
    inspect_opened_archive(&archive, network, expected_sha256)
}

/// Checks the archive path once and, on Unix, opens the archive directory
/// beneath its parent without following it.
///
/// A relative path is made absolute first. Symlinks in the path's ancestors,
/// such as a symlinked temporary directory, are followed; the archive
/// directory itself must not be one, whatever separators follow its name.
/// The returned root's path is the resolved parent joined with the archive's
/// own name, which is the archive's canonical path. Inspection, verification,
/// and restore all admit the archive path here.
pub(super) fn open_archive_root(archive: &Path) -> Result<BundleRoot, RecoveryArchiveError> {
    #[cfg(unix)]
    {
        open_archive_root_observed(archive, || ())
    }
    #[cfg(not(unix))]
    {
        let absolute = std::path::absolute(archive)
            .map_err(|source| RecoveryArchiveError::io(archive, source))?;
        Ok(BundleRoot::from_resolved(
            super::resolve_existing_directory(&absolute, ARCHIVE_ROOT_PURPOSE)?,
        ))
    }
}

/// [`open_archive_root`], calling `after_parent_open` once the parent is
/// resolved and before the archive directory is opened, so tests can replace
/// it there.
#[cfg(unix)]
fn open_archive_root_observed(
    archive: &Path,
    after_parent_open: impl FnOnce(),
) -> Result<BundleRoot, RecoveryArchiveError> {
    use crate::state_bundle::{
        DIRECTORY_REFUSAL, DirectoryLeafError, open_directory_leaf_nofollow,
    };

    let absolute =
        std::path::absolute(archive).map_err(|source| RecoveryArchiveError::io(archive, source))?;
    // Only the lexical checks run first: any metadata read of the archive
    // path itself would follow a symlinked archive named with a trailing `/`
    // or `/.`. The open below decides what the archive root is.
    super::validate_absolute_lexical_path(&absolute, ARCHIVE_ROOT_PURPOSE)?;
    let (opened, directory) = open_directory_leaf_nofollow(&absolute, after_parent_open).map_err(
        |error| match error {
            DirectoryLeafError::NotRealDirectory { path } => RecoveryArchiveError::UnsafePath {
                path,
                purpose: ARCHIVE_ROOT_PURPOSE,
                reason: DIRECTORY_REFUSAL,
            },
            DirectoryLeafError::Io { path, source } => RecoveryArchiveError::io(&path, source),
        },
    )?;
    Ok(BundleRoot::from_opened(opened, directory))
}

/// Inspects an archive whose root is already open, reading nothing through
/// its path again.
fn inspect_opened_archive(
    archive: &BundleRoot,
    network: Network,
    expected_sha256: &[u8; 32],
) -> Result<RecoveryArchiveInspection, RecoveryArchiveError> {
    inspect_opened_archive_observed(archive, network, expected_sha256, || ())
}

/// [`inspect_opened_archive`], calling `after_inner_inspection` once the
/// inner manifest is decoded and validated, so tests can change the archive
/// there.
fn inspect_opened_archive_observed(
    archive: &BundleRoot,
    network: Network,
    expected_sha256: &[u8; 32],
    after_inner_inspection: impl FnOnce(),
) -> Result<RecoveryArchiveInspection, RecoveryArchiveError> {
    let (manifest_path, encoded) = read_archive_entry(
        archive,
        RECOVERY_ARCHIVE_MANIFEST_FILE_NAME,
        OUTER_MANIFEST_PURPOSE,
        MAX_RECOVERY_ARCHIVE_MANIFEST_BYTES,
    )?;
    require_trusted_manifest_digest(&encoded, expected_sha256)?;
    let decode_error = |source| RecoveryArchiveError::ManifestDecode {
        path: manifest_path.clone(),
        source,
    };
    let JsonObject(probe): JsonObject<ManifestFormatProbe> =
        serde_json::from_slice(&encoded).map_err(decode_error)?;
    if probe.identity != RECOVERY_ARCHIVE_IDENTITY {
        return Err(RecoveryArchiveError::contract(
            "recovery archive identity must be exactly zinder-recovery-archive",
        ));
    }
    if probe.format_version != RECOVERY_ARCHIVE_FORMAT_VERSION {
        return Ok(RecoveryArchiveInspection::UnsupportedFormat {
            format_version: probe.format_version,
        });
    }
    let manifest: RecoveryArchiveManifest =
        serde_json::from_slice(&encoded).map_err(decode_error)?;
    let outer_refusal = validate_decoded_manifest(&manifest, None, network).err();
    let facts = |state_bundle, archive_refusal| {
        Ok(RecoveryArchiveInspection::Decoded(Box::new(
            RecoveryArchiveFacts {
                payload_file_count: manifest.payload_file_count,
                payload_byte_length: manifest.payload_byte_length,
                state_bundle,
                archive_refusal,
            },
        )))
    };
    let inner = match inspect_inner_manifest(archive, &manifest, network, expected_sha256) {
        Ok(inner) => inner,
        Err(error) => {
            // The outer refusal comes first; the inner error stands alone.
            return outer_refusal.map_or(Err(error), |outer| facts(None, Some(outer)));
        }
    };
    after_inner_inspection();
    let archive_refusal =
        outer_refusal.or_else(|| bind_inspected_inner(archive, &manifest, &inner, network).err());
    facts(Some(inner.inspection), archive_refusal)
}

/// Binds the inspected inner manifest to the outer manifest, returning the
/// first refusal the backup itself owns.
///
/// A decoded inner manifest was already validated, with the archive's
/// top-level entries, when it was inspected, and that one decision is
/// reused. A refused one is not bound: the inner report holds its refusal
/// already wrapped as the backup's own, and [`RecoveryArchiveFacts::refusal`]
/// reports it from there. An admitted one is bound as decoded, so the backup
/// and inner reports cannot disagree however the archive changes in between.
/// Only an inner manifest in a format inspection does not decode is admitted
/// here, from the same bytes.
fn bind_inspected_inner(
    archive: &BundleRoot,
    manifest: &RecoveryArchiveManifest,
    inner: &InnerManifest,
    network: Network,
) -> Result<(), RecoveryArchiveError> {
    match &inner.inspection {
        StateBundleInspection::Decoded(facts) if facts.refusal().is_some() => Ok(()),
        StateBundleInspection::Decoded(facts) => {
            bind_admitted_inner(archive, manifest, facts.manifest())
        }
        StateBundleInspection::UnsupportedFormat { .. } => {
            StateBundleManifest::admit_manifest_bytes(
                archive,
                &inner.path,
                &inner.encoded,
                network,
                &ROOT_ENTRIES,
            )
            .map_err(RecoveryArchiveError::from)
            .and_then(|admitted| bind_admitted_inner(archive, manifest, &admitted))
        }
    }
}

/// Binds an admitted inner manifest to the outer manifest, the committed
/// construction-manifest sidecar, and the checkpoint database identities,
/// in verification order.
fn bind_admitted_inner(
    archive: &BundleRoot,
    manifest: &RecoveryArchiveManifest,
    admitted: &StateBundleManifest,
) -> Result<(), RecoveryArchiveError> {
    bind_inner_manifest(manifest, admitted)?;
    bind_committed_construction_manifest(archive, admitted)?;
    bind_checkpoint_database_identities(manifest, admitted)
}

/// Inner manifest bytes the outer manifest authenticated, with their report.
struct InnerManifest {
    path: PathBuf,
    encoded: Vec<u8>,
    inspection: StateBundleInspection,
}

/// Reads one fixed manifest `name` of the archive root as a regular file
/// with exactly one link, within `maximum_bytes`.
///
/// On Unix the entry is checked and opened relative to the retained root
/// handle. Outside Unix the hard-link check refuses it before it is opened.
fn read_archive_entry(
    archive: &BundleRoot,
    name: &'static str,
    purpose: &'static str,
    maximum_bytes: u64,
) -> Result<(PathBuf, Vec<u8>), RecoveryArchiveError> {
    let path = archive.path().join(name);
    #[cfg(unix)]
    let encoded = super::read_bounded_regular_file_at(
        archive.directory(),
        &path,
        name,
        purpose,
        maximum_bytes,
    )?;
    #[cfg(not(unix))]
    let encoded = super::read_bounded_regular_file(&path, purpose, maximum_bytes)?;
    Ok((path, encoded))
}

/// Reads the inner manifest once and checks it against the outer manifest's
/// commitment before decoding it.
fn inspect_inner_manifest(
    archive: &BundleRoot,
    manifest: &RecoveryArchiveManifest,
    network: Network,
    outer_manifest_sha256: &[u8; 32],
) -> Result<InnerManifest, RecoveryArchiveError> {
    let (path, encoded) = read_archive_entry(
        archive,
        STATE_BUNDLE_MANIFEST_FILE_NAME,
        INNER_MANIFEST_PURPOSE,
        STATE_BUNDLE_MANIFEST_MAX_BYTES,
    )?;
    require_inner_manifest_digest(manifest, Sha256::digest(&encoded).into())?;
    let inspection = inspect_manifest_bytes(
        &ManifestBytes {
            root: archive,
            manifest_path: &path,
            encoded: &encoded,
            attestation: StateBundleAttestation::RetainedBackupManifest {
                outer_manifest_sha256: *outer_manifest_sha256,
            },
        },
        network,
        &ROOT_ENTRIES,
    )?;
    Ok(InnerManifest {
        path,
        encoded,
        inspection,
    })
}

/// Binds the canonical construction-manifest sidecar to an inner manifest
/// that is already bound to the outer manifest, authenticating before
/// decoding.
///
/// The sidecar is read once, within its byte limit, as a regular file that
/// is neither a symlink nor a hard link, in a checkpoint directory that is
/// not a symlink. Its domain-separated SHA-256 must match the digest
/// the inner manifest commits before those exact bytes are decoded, so a
/// sidecar that differs from the committed one is refused on its digest
/// whatever it holds.
fn bind_committed_construction_manifest(
    archive: &BundleRoot,
    state_bundle: &StateBundleManifest,
) -> Result<(), RecoveryArchiveError> {
    let encoded = read_committed_construction_manifest(archive)?;
    require_construction_manifest_sha256(
        state_bundle,
        CanonicalConstructionManifestBinding::sha256_of(&encoded),
    )?;
    let binding = CanonicalConstructionManifestBinding::decode(&encoded)
        .map_err(RecoveryArchiveError::ConstructionManifest)?;
    require_construction_manifest_binding(state_bundle, binding)
}

/// Reads the sidecar bytes through a checkpoint directory handle opened once.
///
/// [`open_checkpoint_directory`] opens the checkpoint directory relative to
/// the retained archive root with `O_NOFOLLOW`. The sidecar is checked and
/// opened relative to the checkpoint handle, so renaming or replacing either
/// directory's path cannot redirect the read.
#[cfg(unix)]
fn read_committed_construction_manifest(
    archive: &BundleRoot,
) -> Result<Vec<u8>, RecoveryArchiveError> {
    use rustix::fd::AsFd;

    let checkpoint = open_checkpoint_directory(archive)?;
    read_construction_manifest_at(checkpoint.as_fd(), archive.path())
}

/// The hard-link check refuses the sidecar before opening it on non-Unix platforms.
#[cfg(not(unix))]
fn read_committed_construction_manifest(
    archive: &BundleRoot,
) -> Result<Vec<u8>, RecoveryArchiveError> {
    let checkpoint = archive.path().join(CANONICAL_CHECKPOINT_DIRECTORY_NAME);
    super::verify_directory_nofollow(&checkpoint, "canonical checkpoint directory")?;
    super::read_bounded_regular_file(
        &checkpoint.join(CanonicalConstructionManifestBinding::FILE_NAME),
        CONSTRUCTION_MANIFEST_PURPOSE,
        CanonicalConstructionManifestBinding::MAX_BYTES,
    )
}

/// Opens the checkpoint directory relative to the retained archive root,
/// without following a symlink.
#[cfg(unix)]
fn open_checkpoint_directory(
    archive: &BundleRoot,
) -> Result<rustix::fd::OwnedFd, RecoveryArchiveError> {
    super::open_child_directory_nofollow(
        archive.directory(),
        &archive.path().join(CANONICAL_CHECKPOINT_DIRECTORY_NAME),
        CANONICAL_CHECKPOINT_DIRECTORY_NAME,
        "canonical checkpoint directory",
    )
}

/// Reads the sidecar relative to a retained checkpoint directory handle.
#[cfg(unix)]
fn read_construction_manifest_at(
    checkpoint: rustix::fd::BorrowedFd<'_>,
    archive: &Path,
) -> Result<Vec<u8>, RecoveryArchiveError> {
    super::read_bounded_regular_file_at(
        checkpoint,
        &archive
            .join(CANONICAL_CHECKPOINT_DIRECTORY_NAME)
            .join(CanonicalConstructionManifestBinding::FILE_NAME),
        CanonicalConstructionManifestBinding::FILE_NAME,
        CONSTRUCTION_MANIFEST_PURPOSE,
        CanonicalConstructionManifestBinding::MAX_BYTES,
    )
}

#[cfg(all(test, unix))]
mod tests {
    use std::{
        fs,
        path::{Path, PathBuf},
        process::Command,
    };

    use rustix::fd::AsFd;
    use tempfile::TempDir;

    use super::*;
    use crate::state_bundle::inspect::tests::{
        NonDirectoryRoot, ROOT_SUFFIXES, SearchOnlyDirectory, tree_contents, with_suffix,
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    const SIDECAR: &str = CanonicalConstructionManifestBinding::FILE_NAME;

    fn archive_with_sidecar(contents: &[u8]) -> TestResult<TempDir> {
        let archive = TempDir::new()?;
        let checkpoint = archive.path().join(CANONICAL_CHECKPOINT_DIRECTORY_NAME);
        fs::create_dir(&checkpoint)?;
        fs::write(checkpoint.join(SIDECAR), contents)?;
        Ok(archive)
    }

    fn make_fifo(path: &Path) -> TestResult {
        let status = Command::new("mkfifo").arg(path).status()?;
        if status.success() {
            Ok(())
        } else {
            Err(format!("mkfifo {} failed: {status}", path.display()).into())
        }
    }

    fn assert_unsafe_path(error: &RecoveryArchiveError, reason_fragment: &str) {
        assert!(
            matches!(
                error,
                RecoveryArchiveError::UnsafePath { reason, .. } if reason.contains(reason_fragment)
            ),
            "unexpected error: {error:?}"
        );
    }

    #[test]
    fn sidecar_read_stays_in_the_checkpoint_directory_opened_first() -> TestResult {
        let archive = archive_with_sidecar(b"committed")?;
        let root = fs::canonicalize(archive.path())?;
        let checkpoint = root.join(CANONICAL_CHECKPOINT_DIRECTORY_NAME);
        let retained = open_checkpoint_directory(&open_archive_root(&root)?)?;

        // Replace the checkpoint path after its handle was opened: rename the
        // checked directory away and put a symlink to a forged one in its place.
        let moved = root.join("moved");
        fs::rename(&checkpoint, &moved)?;
        let forged = TempDir::new()?;
        fs::write(forged.path().join(SIDECAR), b"forged")?;
        std::os::unix::fs::symlink(forged.path(), &checkpoint)?;

        assert_eq!(
            read_construction_manifest_at(retained.as_fd(), &root)?,
            b"committed"
        );
        let error = read_committed_construction_manifest(&open_archive_root(&root)?)
            .err()
            .ok_or("a fresh read must refuse the symlinked checkpoint directory")?;
        assert_unsafe_path(&error, "real directory");
        Ok(())
    }

    #[test]
    fn sidecar_read_refuses_a_fifo_without_waiting_for_a_writer() -> TestResult {
        let archive = archive_with_sidecar(b"")?;
        let root = fs::canonicalize(archive.path())?;
        let sidecar = root.join(CANONICAL_CHECKPOINT_DIRECTORY_NAME).join(SIDECAR);
        fs::remove_file(&sidecar)?;
        make_fifo(&sidecar)?;

        let error = read_committed_construction_manifest(&open_archive_root(&root)?)
            .err()
            .ok_or("a FIFO sidecar must be refused")?;
        assert_unsafe_path(&error, "regular file");
        Ok(())
    }

    #[test]
    fn sidecar_read_refuses_symlinked_and_hard_linked_entries() -> TestResult {
        let archive = archive_with_sidecar(b"committed")?;
        let root = fs::canonicalize(archive.path())?;
        let sidecar = root.join(CANONICAL_CHECKPOINT_DIRECTORY_NAME).join(SIDECAR);
        let outside = root.join("outside");
        fs::rename(&sidecar, &outside)?;
        std::os::unix::fs::symlink(&outside, &sidecar)?;
        let error = read_committed_construction_manifest(&open_archive_root(&root)?)
            .err()
            .ok_or("a symlinked sidecar must be refused")?;
        assert_unsafe_path(&error, "regular file");

        fs::remove_file(&sidecar)?;
        fs::hard_link(&outside, &sidecar)?;
        let error = read_committed_construction_manifest(&open_archive_root(&root)?)
            .err()
            .ok_or("a hard-linked sidecar must be refused")?;
        assert_unsafe_path(&error, "hard-linked");
        Ok(())
    }

    /// Committed sidecar bytes: authentic, but not a construction manifest,
    /// so inspection refuses them only after their digest matches.
    const COMMITTED_SIDECAR: &[u8] = br#"{"format_version":2}"#;
    /// Entry only a decoy root holds; listing it would refuse the backup.
    const DECOY_ENTRY: &str = "decoy-entry";

    /// How a test replaces the inspected archive path after its root is open.
    #[derive(Clone, Copy, Debug)]
    enum Replacement {
        /// A symlink to a decoy archive.
        Symlink,
        /// A real decoy directory.
        Directory,
    }

    /// Writes a decoy archive: forged manifests and sidecar, an extra root
    /// entry, and no wallet checkpoint.
    fn write_decoy(decoy: &Path) -> TestResult {
        fs::create_dir(decoy)?;
        fs::create_dir(decoy.join(CANONICAL_CHECKPOINT_DIRECTORY_NAME))?;
        fs::write(
            decoy.join(RECOVERY_ARCHIVE_MANIFEST_FILE_NAME),
            b"forged outer",
        )?;
        fs::write(decoy.join(STATE_BUNDLE_MANIFEST_FILE_NAME), b"forged inner")?;
        fs::write(
            decoy
                .join(CANONICAL_CHECKPOINT_DIRECTORY_NAME)
                .join(SIDECAR),
            b"forged sidecar",
        )?;
        fs::write(decoy.join(DECOY_ENTRY), b"")?;
        Ok(())
    }

    /// Renames the archive at `root` away and puts a decoy at its path.
    fn replace_archive(root: &Path, scratch: &Path, replacement: Replacement) -> TestResult {
        fs::rename(root, scratch.join("moved"))?;
        match replacement {
            Replacement::Symlink => {
                let decoy = scratch.join("decoy");
                write_decoy(&decoy)?;
                std::os::unix::fs::symlink(&decoy, root)?;
            }
            Replacement::Directory => write_decoy(root)?,
        }
        Ok(())
    }

    /// Writes an authentic backup under `scratch` whose sidecar is the
    /// committed one and returns its path and trusted outer SHA-256.
    fn committed_backup(scratch: &Path) -> TestResult<(PathBuf, [u8; 32])> {
        let archive = scratch.join("backup");
        let expected = super::super::tests::backup_committing_sidecar(
            &archive,
            COMMITTED_SIDECAR,
            COMMITTED_SIDECAR,
        )?;
        Ok((archive, expected))
    }

    #[test]
    fn inspection_reports_only_the_archive_root_opened_first() -> TestResult {
        for replacement in [Replacement::Symlink, Replacement::Directory] {
            let scratch = TempDir::new()?;
            let (archive, expected) = committed_backup(scratch.path())?;
            let baseline = inspect_private_backup(&archive, Network::ZcashRegtest, &expected)?;
            // The committed sidecar was authenticated and then refused as
            // undecodable; a forged one would be refused on its digest.
            let RecoveryArchiveInspection::Decoded(facts) = &baseline else {
                return Err("the authentic backup was not decoded".into());
            };
            assert!(
                matches!(
                    facts.refusal(),
                    Some(RecoveryArchiveError::ConstructionManifest(_))
                ),
                "{facts:?}"
            );

            let root = open_archive_root(&archive)?;
            replace_archive(&archive, scratch.path(), replacement)?;
            let before = tree_contents(scratch.path())?;
            let inspected = inspect_opened_archive(&root, Network::ZcashRegtest, &expected)?;
            assert_eq!(
                tree_contents(scratch.path())?,
                before,
                "inspection changed an archive"
            );
            assert_eq!(
                format!("{inspected:?}"),
                format!("{baseline:?}"),
                "{replacement:?}"
            );

            // The replacement is effective: inspecting the path again refuses it.
            let fresh = inspect_private_backup(&archive, Network::ZcashRegtest, &expected);
            assert!(fresh.is_err(), "{replacement:?}: {fresh:?}");
        }
        Ok(())
    }

    #[test]
    fn every_inspection_read_after_a_replacement_stays_in_the_opened_root() -> TestResult {
        // The archive path is replaced right after the root is opened, after
        // the outer read, after the inner read, or after the layout checks.
        for replace_after in 0..4 {
            for replacement in [Replacement::Symlink, Replacement::Directory] {
                let scratch = TempDir::new()?;
                let (archive, _) = committed_backup(scratch.path())?;
                let outer = fs::read(archive.join(RECOVERY_ARCHIVE_MANIFEST_FILE_NAME))?;
                let inner = fs::read(archive.join(STATE_BUNDLE_MANIFEST_FILE_NAME))?;
                let root = open_archive_root(&archive)?;
                let replace_at = |stage: usize| {
                    if stage == replace_after {
                        replace_archive(&archive, scratch.path(), replacement)
                    } else {
                        Ok(())
                    }
                };
                let case = format!("{replacement:?} after stage {replace_after}");

                replace_at(0)?;
                let (_, read_outer) = read_archive_entry(
                    &root,
                    RECOVERY_ARCHIVE_MANIFEST_FILE_NAME,
                    OUTER_MANIFEST_PURPOSE,
                    MAX_RECOVERY_ARCHIVE_MANIFEST_BYTES,
                )?;
                assert_eq!(read_outer, outer, "{case}");
                replace_at(1)?;
                let (inner_path, read_inner) = read_archive_entry(
                    &root,
                    STATE_BUNDLE_MANIFEST_FILE_NAME,
                    INNER_MANIFEST_PURPOSE,
                    STATE_BUNDLE_MANIFEST_MAX_BYTES,
                )?;
                assert_eq!(read_inner, inner, "{case}");
                replace_at(2)?;
                // The decoy's extra entry and missing wallet checkpoint are not seen.
                let admitted = StateBundleManifest::admit_manifest_bytes(
                    &root,
                    &inner_path,
                    &read_inner,
                    Network::ZcashRegtest,
                    &ROOT_ENTRIES,
                )
                .map_err(|error| format!("{case}: {error}"))?;
                assert_eq!(
                    admitted.canonical_construction_manifest_sha256(),
                    hex::encode(CanonicalConstructionManifestBinding::sha256_of(
                        COMMITTED_SIDECAR
                    )),
                    "{case}"
                );
                replace_at(3)?;
                assert_eq!(
                    read_committed_construction_manifest(&root)?,
                    COMMITTED_SIDECAR,
                    "{case}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn layout_checks_through_the_opened_root_refuse_changes_inside_it() -> TestResult {
        let scratch = TempDir::new()?;
        let (archive, _) = committed_backup(scratch.path())?;
        let root = open_archive_root(&archive)?;
        let (inner_path, inner) = read_archive_entry(
            &root,
            STATE_BUNDLE_MANIFEST_FILE_NAME,
            INNER_MANIFEST_PURPOSE,
            STATE_BUNDLE_MANIFEST_MAX_BYTES,
        )?;
        let admit = || {
            StateBundleManifest::admit_manifest_bytes(
                &root,
                &inner_path,
                &inner,
                Network::ZcashRegtest,
                &ROOT_ENTRIES,
            )
        };
        assert!(admit().is_ok());

        // A symlinked wallet checkpoint inside the opened root is refused.
        let wallet = root
            .path()
            .join(crate::state_bundle::WALLET_CHECKPOINT_DIRECTORY_NAME);
        let moved = scratch.path().join("wallet-elsewhere");
        fs::rename(&wallet, &moved)?;
        std::os::unix::fs::symlink(&moved, &wallet)?;
        let error = admit()
            .err()
            .ok_or("a symlinked wallet checkpoint was admitted")?;
        assert!(
            matches!(
                &error,
                crate::state_bundle::StateBundleError::UnsafePath { reason, .. }
                    if reason.contains("real directory")
            ),
            "{error:?}"
        );
        fs::remove_file(&wallet)?;
        fs::rename(&moved, &wallet)?;

        // An extra entry inside the opened root is refused by name.
        fs::write(root.path().join(DECOY_ENTRY), b"")?;
        let error = admit().err().ok_or("an extra root entry was admitted")?;
        assert!(
            matches!(
                &error,
                crate::state_bundle::StateBundleError::UnexpectedEntry { entry, .. }
                    if entry == DECOY_ENTRY
            ),
            "{error:?}"
        );
        Ok(())
    }

    /// Inspects `archive`, letting `change` alter it once the inner manifest
    /// is decoded and validated, and returns the backup's refusal with the
    /// inner manifest's own.
    fn inspect_changing_entries(
        archive: &Path,
        expected: &[u8; 32],
        change: impl FnOnce() -> std::io::Result<()>,
    ) -> TestResult<Box<RecoveryArchiveFacts>> {
        let root = open_archive_root(archive)?;
        let mut changed = None;
        let inspected =
            inspect_opened_archive_observed(&root, Network::ZcashRegtest, expected, || {
                changed = Some(change());
            })?;
        changed.ok_or("the inner manifest was not inspected")??;
        match inspected {
            RecoveryArchiveInspection::Decoded(facts) => Ok(facts),
            RecoveryArchiveInspection::UnsupportedFormat { .. } => {
                Err("the authentic backup was not decoded".into())
            }
        }
    }

    /// The inner manifest's own refusal in `facts`.
    fn inner_refusal(
        facts: &RecoveryArchiveFacts,
    ) -> TestResult<Option<&crate::state_bundle::StateBundleError>> {
        match facts.state_bundle() {
            Some(StateBundleInspection::Decoded(inner)) => Ok(inner.refusal()),
            other => Err(format!("the inner manifest was not decoded: {other:?}").into()),
        }
    }

    #[test]
    fn inspection_decides_the_inner_layout_once_when_entries_change_afterwards() -> TestResult {
        // An entry added after the inner layout was admitted is not seen: the
        // backup is refused on its committed sidecar, as the inner report says.
        let scratch = TempDir::new()?;
        let (archive, expected) = committed_backup(scratch.path())?;
        let facts = inspect_changing_entries(&archive, &expected, || {
            fs::write(archive.join(DECOY_ENTRY), b"")
        })?;
        assert!(inner_refusal(&facts)?.is_none(), "{facts:?}");
        assert!(
            matches!(
                facts.refusal(),
                Some(RecoveryArchiveError::ConstructionManifest(_))
            ),
            "{facts:?}"
        );

        // An entry removed after the inner layout was refused is still
        // refused: the backup reports the inner refusal itself.
        let scratch = TempDir::new()?;
        let (archive, expected) = committed_backup(scratch.path())?;
        fs::write(archive.join(DECOY_ENTRY), b"")?;
        let facts = inspect_changing_entries(&archive, &expected, || {
            fs::remove_file(archive.join(DECOY_ENTRY))
        })?;
        let inner = inner_refusal(&facts)?.ok_or("the extra entry was admitted")?;
        assert!(
            matches!(
                inner,
                crate::state_bundle::StateBundleError::UnexpectedEntry { entry, .. }
                    if entry == DECOY_ENTRY
            ),
            "{facts:?}"
        );
        let Some(RecoveryArchiveError::StateBundle { source }) = facts.refusal() else {
            return Err(format!("the backup did not report the inner refusal: {facts:?}").into());
        };
        assert!(
            std::ptr::eq(source, inner),
            "the backup and inner reports hold two refusals: {facts:?}"
        );
        Ok(())
    }

    #[test]
    fn inspection_reports_the_outer_refusal_before_a_refused_inner_manifest() -> TestResult {
        let scratch = TempDir::new()?;
        let (archive, expected) = committed_backup(scratch.path())?;
        fs::write(archive.join(DECOY_ENTRY), b"")?;
        let RecoveryArchiveInspection::Decoded(facts) =
            inspect_private_backup(&archive, Network::ZcashTestnet, &expected)?
        else {
            return Err("the authentic backup was not decoded".into());
        };
        // The inner manifest is refused and still reported, but the backup
        // reports the outer refusal, which comes first.
        assert!(inner_refusal(&facts)?.is_some(), "{facts:?}");
        assert!(
            matches!(
                facts.refusal(),
                Some(RecoveryArchiveError::Contract { reason })
                    if reason == "recovery archive network does not match"
            ),
            "{facts:?}"
        );
        assert!(
            format!("{facts:?}").contains("refusal: Some(Contract"),
            "{facts:?}"
        );
        Ok(())
    }

    #[test]
    fn opened_descriptor_check_refuses_a_fifo_opened_without_blocking() -> TestResult {
        let directory = TempDir::new()?;
        let fifo = directory.path().join("manifest");
        make_fifo(&fifo)?;
        let opened = crate::state_bundle::open_read_nofollow_nonblocking(&fifo)?;

        let error = super::super::read_opened_bounded_file(&fifo, opened, "test manifest", 16)
            .err()
            .ok_or("a FIFO descriptor must be refused before any read")?;
        assert!(
            error
                .to_string()
                .contains("changed while admission opened it")
        );
        Ok(())
    }

    #[test]
    fn inspection_refuses_a_symlinked_archive_whatever_separators_follow_it() -> TestResult {
        let scratch = TempDir::new()?;
        let (archive, expected) = committed_backup(scratch.path())?;
        let link = scratch.path().join("link");
        std::os::unix::fs::symlink(&archive, &link)?;
        for suffix in ["/", "//", "/.", "/./"] {
            let named = with_suffix(&link, suffix);
            let error = inspect_private_backup(&named, Network::ZcashRegtest, &expected)
                .err()
                .ok_or_else(|| format!("{}: a symlinked archive was inspected", named.display()))?;
            assert_unsafe_path(&error, "real directory");
        }
        Ok(())
    }

    #[test]
    fn inspection_refuses_an_archive_that_is_not_a_directory_whatever_separators_follow_it()
    -> TestResult {
        for kind in NonDirectoryRoot::ALL {
            let scratch = TempDir::new()?;
            let archive = scratch.path().join("backup");
            kind.place(&archive)?;
            for suffix in ROOT_SUFFIXES {
                let named = with_suffix(&archive, suffix);
                let error = inspect_private_backup(&named, Network::ZcashRegtest, &[0; 32])
                    .err()
                    .ok_or_else(|| format!("{kind:?}: {} was inspected", named.display()))?;
                assert!(
                    matches!(
                        &error,
                        RecoveryArchiveError::UnsafePath { reason, .. } if reason.contains("real directory")
                    ),
                    "{kind:?}, {}: {error:?}",
                    named.display()
                );
            }
        }
        Ok(())
    }

    #[test]
    fn inspection_reports_a_missing_archive_as_an_io_error() -> TestResult {
        let scratch = TempDir::new()?;
        let archive = scratch.path().join("backup");
        for suffix in ROOT_SUFFIXES {
            let named = with_suffix(&archive, suffix);
            let error = inspect_private_backup(&named, Network::ZcashRegtest, &[0; 32]).err();
            assert!(
                matches!(error, Some(RecoveryArchiveError::Io { .. })),
                "{}: {error:?}",
                named.display()
            );
        }
        Ok(())
    }

    #[test]
    fn inspection_follows_a_symlinked_ancestor_and_keeps_the_opened_root() -> TestResult {
        let scratch = TempDir::new()?;
        let real = scratch.path().join("real");
        fs::create_dir(&real)?;
        let (archive, expected) = committed_backup(&real)?;
        let alias = scratch.path().join("alias");
        std::os::unix::fs::symlink(&real, &alias)?;
        let baseline = inspect_private_backup(&archive, Network::ZcashRegtest, &expected)?;

        for suffix in ["", "/", "/."] {
            let named = with_suffix(&alias.join("backup"), suffix);
            let inspected = inspect_private_backup(&named, Network::ZcashRegtest, &expected)?;
            assert_eq!(
                format!("{inspected:?}"),
                format!("{baseline:?}"),
                "{}",
                named.display()
            );
        }

        // The opened root keeps naming and reading the archive it opened
        // after its path is replaced.
        let root = open_archive_root(&alias.join("backup"))?;
        assert_eq!(root.path(), fs::canonicalize(&archive)?);
        replace_archive(&archive, &real, Replacement::Symlink)?;
        let inspected = inspect_opened_archive(&root, Network::ZcashRegtest, &expected)?;
        assert_eq!(format!("{inspected:?}"), format!("{baseline:?}"));
        Ok(())
    }

    #[test]
    fn inspection_needs_only_search_permission_on_the_archive_parent() -> TestResult {
        let scratch = TempDir::new()?;
        let parent = scratch.path().join("search-only");
        fs::create_dir(&parent)?;
        let (archive, expected) = committed_backup(&parent)?;
        let baseline = inspect_private_backup(&archive, Network::ZcashRegtest, &expected)?;
        let alias = scratch.path().join("alias");
        std::os::unix::fs::symlink(&parent, &alias)?;
        let link = parent.join("link");
        std::os::unix::fs::symlink(&archive, &link)?;
        let Some(_restricted) = SearchOnlyDirectory::restrict(&parent)? else {
            return Ok(());
        };
        for named in [archive, alias.join("backup")] {
            for suffix in ROOT_SUFFIXES {
                let named = with_suffix(&named, suffix);
                let inspected = inspect_private_backup(&named, Network::ZcashRegtest, &expected)
                    .map_err(|error| format!("{}: {error}", named.display()))?;
                assert_eq!(
                    format!("{inspected:?}"),
                    format!("{baseline:?}"),
                    "{}",
                    named.display()
                );
            }
        }
        for suffix in ROOT_SUFFIXES {
            let named = with_suffix(&link, suffix);
            let error = inspect_private_backup(&named, Network::ZcashRegtest, &expected)
                .err()
                .ok_or_else(|| format!("{}: a symlinked archive was inspected", named.display()))?;
            assert_unsafe_path(&error, "real directory");
        }
        Ok(())
    }

    #[test]
    fn archive_root_open_never_follows_a_root_swapped_in_after_its_parent_opened() -> TestResult {
        for replacement in [Replacement::Symlink, Replacement::Directory] {
            for suffix in ["", "/", "//", "/."] {
                let scratch = TempDir::new()?;
                let (archive, _) = committed_backup(scratch.path())?;
                let named = with_suffix(&archive, suffix);
                let case = format!("{replacement:?}, {}", named.display());
                let mut replaced = None;
                let opened = open_archive_root_observed(&named, || {
                    replaced = Some(replace_archive(&archive, scratch.path(), replacement));
                });
                replaced.ok_or("the archive was opened without opening its parent")??;
                match replacement {
                    Replacement::Symlink => {
                        let error = opened
                            .err()
                            .ok_or_else(|| format!("{case}: a swapped-in symlink was opened"))?;
                        assert_unsafe_path(&error, "real directory");
                    }
                    Replacement::Directory => {
                        // A real directory in place when the root is opened is the root.
                        let opened = opened?;
                        assert_eq!(opened.path(), fs::canonicalize(&archive)?, "{case}");
                        let (_, outer) = read_archive_entry(
                            &opened,
                            RECOVERY_ARCHIVE_MANIFEST_FILE_NAME,
                            OUTER_MANIFEST_PURPOSE,
                            MAX_RECOVERY_ARCHIVE_MANIFEST_BYTES,
                        )?;
                        assert_eq!(outer, b"forged outer", "{case}");
                    }
                }
            }
        }
        Ok(())
    }
}
