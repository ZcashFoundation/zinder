//! Read-only inspection of a private backup before verification or restore.

use std::path::{Path, PathBuf};

use serde::Deserialize;
use sha2::{Digest, Sha256};
use zinder_core::Network;
use zinder_store::CanonicalConstructionManifestBinding;

use crate::state_bundle::{
    JsonObject, ManifestBytes, STATE_BUNDLE_MANIFEST_MAX_BYTES, StateBundleAttestation,
    StateBundleInspection, StateBundleManifest, inspect_manifest_bytes,
};

use super::{
    CANONICAL_CHECKPOINT_DIRECTORY_NAME, RECOVERY_ARCHIVE_FORMAT_VERSION,
    RECOVERY_ARCHIVE_IDENTITY, RECOVERY_ARCHIVE_MANIFEST_FILE_NAME, RecoveryArchiveError,
    RecoveryArchiveManifest, STATE_BUNDLE_MANIFEST_FILE_NAME, bind_checkpoint_database_identities,
    bind_inner_manifest, read_archive_manifest_bytes, read_bounded_regular_file,
    require_construction_manifest_binding, require_construction_manifest_sha256,
    require_inner_manifest_digest, resolve_existing_directory, validate_decoded_manifest,
};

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
#[derive(Debug)]
pub struct RecoveryArchiveFacts {
    payload_file_count: u64,
    payload_byte_length: u64,
    state_bundle: Option<StateBundleInspection>,
    refusal: Option<RecoveryArchiveError>,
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
    #[must_use]
    pub const fn refusal(&self) -> Option<&RecoveryArchiveError> {
        self.refusal.as_ref()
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
/// and the refusal both come from those exact bytes. When the outer manifest
/// is refused, a missing, unreadable, unauthenticated, or malformed inner
/// manifest leaves [`RecoveryArchiveFacts::state_bundle`] empty and the outer
/// refusal is reported. When no earlier check refuses the backup,
/// inspection reads the canonical construction-manifest sidecar once, under
/// the same file rules and the sidecar's byte limit, and checks its
/// domain-separated SHA-256 against the digest the inner manifest commits
/// before decoding those bytes. Inspection reads only the two manifests and
/// that sidecar, and never walks, copies, or opens the payload.
///
/// # Errors
///
/// Returns an error when the outer manifest is a symlink, a hard link, or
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
    let absolute =
        std::path::absolute(archive).map_err(|source| RecoveryArchiveError::io(archive, source))?;
    let archive = resolve_existing_directory(&absolute, "private backup")?;
    let (manifest_path, encoded) = read_archive_manifest_bytes(&archive, Some(expected_sha256))?;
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
    let facts = |state_bundle, refusal| {
        Ok(RecoveryArchiveInspection::Decoded(Box::new(
            RecoveryArchiveFacts {
                payload_file_count: manifest.payload_file_count,
                payload_byte_length: manifest.payload_byte_length,
                state_bundle,
                refusal,
            },
        )))
    };
    let inner = match inspect_inner_manifest(&archive, &manifest, network, expected_sha256) {
        Ok(inner) => inner,
        Err(error) => {
            // The outer refusal comes first; the inner error stands alone.
            return outer_refusal.map_or(Err(error), |outer| facts(None, Some(outer)));
        }
    };
    let refusal = outer_refusal.or_else(|| {
        StateBundleManifest::admit_manifest_bytes(
            &archive,
            &inner.path,
            &inner.encoded,
            network,
            &ROOT_ENTRIES,
        )
        .map_err(RecoveryArchiveError::from)
        .and_then(|admitted| {
            bind_inner_manifest(&manifest, &admitted)?;
            bind_committed_construction_manifest(&archive, &admitted)?;
            bind_checkpoint_database_identities(&manifest, &admitted)
        })
        .err()
    });
    facts(Some(inner.inspection), refusal)
}

/// Inner manifest bytes the outer manifest authenticated, with their report.
struct InnerManifest {
    path: PathBuf,
    encoded: Vec<u8>,
    inspection: StateBundleInspection,
}

/// Reads the inner manifest once and checks it against the outer manifest's
/// commitment before decoding it.
fn inspect_inner_manifest(
    archive: &Path,
    manifest: &RecoveryArchiveManifest,
    network: Network,
    outer_manifest_sha256: &[u8; 32],
) -> Result<InnerManifest, RecoveryArchiveError> {
    let path = archive.join(STATE_BUNDLE_MANIFEST_FILE_NAME);
    let encoded = read_bounded_regular_file(
        &path,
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
    archive: &Path,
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
/// [`open_checkpoint_directory`] opens the archive directory and the
/// checkpoint directory relative to it, both with `O_NOFOLLOW`, and returns
/// only the checkpoint handle; the archive handle is closed once the
/// checkpoint is open. The sidecar is checked and opened relative to the
/// checkpoint handle, so renaming or replacing either directory's path after
/// the checkpoint is opened cannot redirect the read.
#[cfg(unix)]
fn read_committed_construction_manifest(archive: &Path) -> Result<Vec<u8>, RecoveryArchiveError> {
    use rustix::fd::AsFd;

    let checkpoint = open_checkpoint_directory(archive)?;
    read_construction_manifest_at(checkpoint.as_fd(), archive)
}

/// The hard-link check refuses the sidecar before opening it on non-Unix platforms.
#[cfg(not(unix))]
fn read_committed_construction_manifest(archive: &Path) -> Result<Vec<u8>, RecoveryArchiveError> {
    let checkpoint = archive.join(CANONICAL_CHECKPOINT_DIRECTORY_NAME);
    super::verify_directory_nofollow(&checkpoint, "canonical checkpoint directory")?;
    read_bounded_regular_file(
        &checkpoint.join(CanonicalConstructionManifestBinding::FILE_NAME),
        CONSTRUCTION_MANIFEST_PURPOSE,
        CanonicalConstructionManifestBinding::MAX_BYTES,
    )
}

/// Opens the archive directory, then its checkpoint directory relative to
/// it, both without following a symlink.
///
/// Only the checkpoint handle is returned. The archive handle is dropped on
/// return, and the checkpoint handle stays valid without it.
#[cfg(unix)]
fn open_checkpoint_directory(archive: &Path) -> Result<rustix::fd::OwnedFd, RecoveryArchiveError> {
    use rustix::fd::AsFd;

    let archive_directory = super::open_directory_nofollow(archive, "private backup")?;
    super::open_child_directory_nofollow(
        archive_directory.as_fd(),
        &archive.join(CANONICAL_CHECKPOINT_DIRECTORY_NAME),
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
    use std::{fs, path::Path, process::Command};

    use rustix::fd::AsFd;
    use tempfile::TempDir;

    use super::*;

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
        let retained = open_checkpoint_directory(&root)?;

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
        let error = read_committed_construction_manifest(&root)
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

        let error = read_committed_construction_manifest(&root)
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
        let error = read_committed_construction_manifest(&root)
            .err()
            .ok_or("a symlinked sidecar must be refused")?;
        assert_unsafe_path(&error, "regular file");

        fs::remove_file(&sidecar)?;
        fs::hard_link(&outside, &sidecar)?;
        let error = read_committed_construction_manifest(&root)
            .err()
            .ok_or("a hard-linked sidecar must be refused")?;
        assert_unsafe_path(&error, "hard-linked");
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
}
