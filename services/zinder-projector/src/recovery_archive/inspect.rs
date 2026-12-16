//! Read-only inspection of a private backup before verification or restore.

use std::path::Path;

use serde::Deserialize;
use sha2::{Digest, Sha256};
use zinder_core::Network;

use crate::state_bundle::{
    STATE_BUNDLE_MANIFEST_MAX_BYTES, StateBundleInspection, StateBundleManifest,
    inspect_manifest_bytes,
};

use super::{
    RECOVERY_ARCHIVE_FORMAT_VERSION, RECOVERY_ARCHIVE_IDENTITY,
    RECOVERY_ARCHIVE_MANIFEST_FILE_NAME, RecoveryArchiveError, RecoveryArchiveManifest,
    STATE_BUNDLE_MANIFEST_FILE_NAME, bind_checkpoint_identities, bind_inner_manifest,
    read_archive_manifest_bytes, read_bounded_regular_file, require_inner_manifest_digest,
    resolve_existing_directory, validate_decoded_manifest,
};

const INNER_MANIFEST_PURPOSE: &str = "recovery archive inner state-bundle manifest";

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
    state_bundle: StateBundleInspection,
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
    #[must_use]
    pub const fn state_bundle(&self) -> &StateBundleInspection {
        &self.state_bundle
    }

    /// First refusal the manifests give before any payload byte is read.
    ///
    /// It covers the outer manifest, the inner state-bundle manifest, the
    /// bindings between them and the canonical construction-manifest sidecar,
    /// and the archive's top-level entries. `None` does not admit the backup:
    /// it does not check payload bytes or the receiving deployment's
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
/// outer identity and format are read before the rest of the manifest, and a
/// format this release cannot decode is reported with nothing else. A decoded
/// backup reads the inner state-bundle manifest once, as a regular unlinked
/// file within its byte limit, and checks those bytes against the SHA-256 the
/// outer manifest commits before decoding them. The inner facts and the
/// refusal both come from those exact bytes. Inspection reads the two
/// manifests and the canonical construction-manifest sidecar, and never
/// walks, copies, or opens the payload.
///
/// # Errors
///
/// Returns an error when a manifest is a symlink, a hard link, or another
/// file type, or cannot be read within its byte limit, when the outer bytes
/// differ from `expected_sha256`, when the outer manifest does not commit the
/// inner manifest bytes, or when either manifest is not this release's exact
/// encoding of its declared identity.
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
    let probe: ManifestFormatProbe = serde_json::from_slice(&encoded).map_err(decode_error)?;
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
    let inner_path = archive.join(STATE_BUNDLE_MANIFEST_FILE_NAME);
    let inner = read_bounded_regular_file(
        &inner_path,
        INNER_MANIFEST_PURPOSE,
        STATE_BUNDLE_MANIFEST_MAX_BYTES,
    )?;
    require_inner_manifest_digest(&manifest, Sha256::digest(&inner).into())?;
    let root_entries = [RECOVERY_ARCHIVE_MANIFEST_FILE_NAME];
    let state_bundle =
        inspect_manifest_bytes(&archive, &inner_path, &inner, network, &root_entries)?;
    let refusal = validate_decoded_manifest(&manifest, None, network)
        .and_then(|()| {
            let admitted = StateBundleManifest::admit_manifest_bytes(
                &archive,
                &inner_path,
                &inner,
                network,
                &root_entries,
            )?;
            bind_inner_manifest(&manifest, &admitted)?;
            bind_checkpoint_identities(&archive, &manifest, &admitted)
        })
        .err();
    Ok(RecoveryArchiveInspection::Decoded(Box::new(
        RecoveryArchiveFacts {
            payload_file_count: manifest.payload_file_count,
            payload_byte_length: manifest.payload_byte_length,
            state_bundle,
            refusal,
        },
    )))
}
