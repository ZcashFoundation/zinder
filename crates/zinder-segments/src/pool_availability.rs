//! Atomic signed availability envelope (`zinder-pool-availability-envelope.v1`)
//! and record (`zinder-pool-availability.v1`) for the public settled-segment pool.
//!
//! Pure sans-I/O and `wasm32-unknown-unknown --no-default-features` clean:
//! Ed25519 signature verification is injected via a caller-supplied callback.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use zinder_core::{
    Network,
    wire::{decode_zinder_native_chain_name, encode_zinder_native_chain_name},
};

use crate::pool_catalog::{decode_lower_hex_32, validate_safe_relative_path, validate_track_id};

/// Format identifier emitted in [`AvailabilityEnvelopeV1`] JSON documents.
pub const POOL_AVAILABILITY_ENVELOPE_FORMAT: &str = "zinder-pool-availability-envelope.v1";
/// Format identifier emitted in [`AvailabilityRecordV1`] payload JSON documents.
pub const POOL_AVAILABILITY_RECORD_FORMAT: &str = "zinder-pool-availability.v1";
/// Domain separator prepended before exact `payload_bytes` when signing or verifying.
pub const POOL_AVAILABILITY_SIGNATURE_DOMAIN: &[u8] = b"zinder-pool-availability.v1\0";
/// Maximum accepted byte length of a serialized [`AvailabilityEnvelopeV1`] document (`64 KiB`).
pub const MAX_AVAILABILITY_ENVELOPE_BYTES: usize = 64 * 1024;
/// Default operator publication TTL (`24 hours`, renewed periodically).
pub const DEFAULT_AVAILABILITY_TTL_SECONDS: u64 = 86_400;
/// Maximum permitted availability lifetime (`30 days`).
pub const MAX_AVAILABILITY_LIFETIME_SECONDS: u64 = 30 * 24 * 60 * 60;
/// Maximum permitted future clock skew on `issued_at_unix_s` (`5 minutes`).
pub const MAX_AVAILABILITY_CLOCK_SKEW_SECONDS: u64 = 5 * 60;

const MAX_AVAILABILITY_SIGNATURES: usize = 16;
const MAX_KEY_ID_LEN: usize = 128;
const MAX_WITHDRAWAL_REASON_LEN: usize = 512;

/// Errors returned while constructing, decoding, or verifying pool availability records.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PoolAvailabilityError {
    /// Envelope exceeds the `64 KiB` limit.
    #[error("availability envelope size {actual} exceeds {max} bytes")]
    Oversized {
        /// Observed envelope size in bytes.
        actual: usize,
        /// Maximum permitted size in bytes.
        max: usize,
    },
    /// Malformed JSON, base64, hex, or contract field violation.
    #[error("invalid availability record or envelope: {0}")]
    InvalidFormat(String),
    /// Signed lifetime is zero or exceeds the 30-day maximum.
    #[error(
        "invalid availability lifetime: issued_at={issued_at_unix_s}, expires_at={expires_at_unix_s}"
    )]
    InvalidLifetime {
        /// Signed issuance timestamp (Unix seconds).
        issued_at_unix_s: u64,
        /// Signed expiration timestamp (Unix seconds).
        expires_at_unix_s: u64,
    },
    /// Record issuance timestamp is more than 5 minutes in the future.
    #[error(
        "availability record issued_at {issued_at_unix_s} exceeds clock skew window for now {now_unix_s}"
    )]
    FutureIssuedAt {
        /// Signed issuance timestamp (Unix seconds).
        issued_at_unix_s: u64,
        /// Verifier wall-clock time (Unix seconds).
        now_unix_s: u64,
    },
    /// Record has reached or passed `expires_at_unix_s`.
    #[error("availability record expired at {expires_at_unix_s} (now {now_unix_s})")]
    Expired {
        /// Signed expiration timestamp (Unix seconds).
        expires_at_unix_s: u64,
        /// Verifier wall-clock time (Unix seconds).
        now_unix_s: u64,
    },
    /// Track has been explicitly withdrawn by the publisher.
    #[error("availability track '{track_id}' revision {revision} is withdrawn")]
    Withdrawn {
        /// Track identifier.
        track_id: String,
        /// Withdrawn revision number.
        revision: u64,
        /// Optional operator-supplied withdrawal reason.
        reason: Option<String>,
    },
    /// No signature in the envelope verified against any trusted key.
    #[error("availability envelope signature verification failed")]
    SignatureVerificationFailed,
}

/// Publication state of an [`AvailabilityRecordV1`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AvailabilityStatus {
    /// Track is active and names a valid catalog and checkpoint manifest.
    Active,
    /// Track has been withdrawn; new bootstrap admissions must be refused.
    Withdrawn,
}

/// Content-addressed reference to a catalog or checkpoint manifest under the pool root.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AvailabilityArtifactRef {
    /// Exact SHA-256 digest of the referenced JSON document.
    pub sha256: [u8; 32],
    /// Exact byte length of the referenced JSON document.
    pub byte_len: u64,
    /// Relative path under the pool root (for example `v1/catalogs/<shard>/<sha256>.json`).
    pub path: String,
}

impl AvailabilityArtifactRef {
    /// Validates non-zero length and safe relative path.
    pub fn validate(&self) -> Result<(), PoolAvailabilityError> {
        if self.byte_len == 0 {
            return Err(PoolAvailabilityError::InvalidFormat(
                "availability artifact reference byte_len must be positive".to_owned(),
            ));
        }
        validate_safe_relative_path(&self.path)
            .map_err(|err| PoolAvailabilityError::InvalidFormat(err.to_string()))?;
        Ok(())
    }
}

/// Signed availability payload (`zinder-pool-availability.v1`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AvailabilityRecordV1 {
    /// Track identifier (matches `v1/tracks/<track_id>/availability.v1.json`).
    pub track_id: String,
    /// Zcash network for this publication track.
    pub network: Network,
    /// Active publication or explicit withdrawal.
    pub status: AvailabilityStatus,
    /// Monotonically increasing revision number (`>= 1`).
    pub revision: u64,
    /// Unix timestamp in seconds when this record was issued.
    pub issued_at_unix_s: u64,
    /// Unix timestamp in seconds when this record expires.
    pub expires_at_unix_s: u64,
    /// Referenced [`PoolCatalogV1`](crate::PoolCatalogV1) (required when `Active`).
    pub catalog: Option<AvailabilityArtifactRef>,
    /// Referenced checkpoint manifest (required when `Active`).
    pub checkpoint_manifest: Option<AvailabilityArtifactRef>,
    /// Optional human-readable withdrawal reason when `status == Withdrawn`.
    pub withdrawal_reason: Option<String>,
}

impl AvailabilityRecordV1 {
    /// Validates static record invariants (excluding wall-clock comparison).
    pub fn validate_static(&self) -> Result<(), PoolAvailabilityError> {
        validate_track_id(&self.track_id)
            .map_err(|err| PoolAvailabilityError::InvalidFormat(err.to_string()))?;
        if self.revision == 0 {
            return Err(PoolAvailabilityError::InvalidFormat(
                "availability revision must be >= 1".to_owned(),
            ));
        }
        let lifetime = self.expires_at_unix_s.checked_sub(self.issued_at_unix_s);
        if !lifetime.is_some_and(|secs| secs > 0 && secs <= MAX_AVAILABILITY_LIFETIME_SECONDS) {
            return Err(PoolAvailabilityError::InvalidLifetime {
                issued_at_unix_s: self.issued_at_unix_s,
                expires_at_unix_s: self.expires_at_unix_s,
            });
        }
        if let Some(reason) = &self.withdrawal_reason
            && reason.len() > MAX_WITHDRAWAL_REASON_LEN
        {
            return Err(PoolAvailabilityError::InvalidFormat(
                "withdrawal_reason exceeds 512 bytes".to_owned(),
            ));
        }
        match self.status {
            AvailabilityStatus::Active => {
                let catalog = self.catalog.as_ref().ok_or_else(|| {
                    PoolAvailabilityError::InvalidFormat(
                        "active availability record requires catalog reference".to_owned(),
                    )
                })?;
                let checkpoint = self.checkpoint_manifest.as_ref().ok_or_else(|| {
                    PoolAvailabilityError::InvalidFormat(
                        "active availability record requires checkpoint_manifest reference"
                            .to_owned(),
                    )
                })?;
                catalog.validate()?;
                checkpoint.validate()?;
            }
            AvailabilityStatus::Withdrawn => {
                if self.catalog.is_some() || self.checkpoint_manifest.is_some() {
                    return Err(PoolAvailabilityError::InvalidFormat(
                        "withdrawn availability record must omit catalog and checkpoint_manifest"
                            .to_owned(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Validates this record against `now_unix_s` (`issued_at <= now + 5 min`, `now < expires_at`).
    pub fn validate_at(&self, now_unix_s: u64) -> Result<(), PoolAvailabilityError> {
        self.validate_static()?;
        let max_issued = now_unix_s.saturating_add(MAX_AVAILABILITY_CLOCK_SKEW_SECONDS);
        if self.issued_at_unix_s > max_issued {
            return Err(PoolAvailabilityError::FutureIssuedAt {
                issued_at_unix_s: self.issued_at_unix_s,
                now_unix_s,
            });
        }
        if now_unix_s >= self.expires_at_unix_s {
            return Err(PoolAvailabilityError::Expired {
                expires_at_unix_s: self.expires_at_unix_s,
                now_unix_s,
            });
        }
        Ok(())
    }

    /// Serializes this validated record into deterministic UTF-8 JSON bytes for signing.
    pub fn to_payload_bytes(&self) -> Result<Vec<u8>, PoolAvailabilityError> {
        self.validate_static()?;
        let wire = AvailabilityRecordWire::from_domain(self);
        serde_json::to_vec(&wire)
            .map_err(|err| PoolAvailabilityError::InvalidFormat(err.to_string()))
    }

    /// Parses and statically validates a record from exact payload JSON bytes.
    pub fn from_payload_bytes(bytes: &[u8]) -> Result<Self, PoolAvailabilityError> {
        let wire: AvailabilityRecordWire = serde_json::from_slice(bytes)
            .map_err(|err| PoolAvailabilityError::InvalidFormat(err.to_string()))?;
        let record = wire.into_domain()?;
        record.validate_static()?;
        Ok(record)
    }
}

/// One detached Ed25519 signature attached to [`AvailabilityEnvelopeV1`].
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AvailabilitySignatureV1 {
    /// Operator-assigned or derived key identifier.
    pub key_id: String,
    /// Lowercase 128-character hex encoding of the 64-byte Ed25519 signature.
    pub ed25519_sig_hex: String,
}

impl AvailabilitySignatureV1 {
    /// Validates `key_id` and decodes the 64-byte Ed25519 signature.
    pub fn decode_signature(&self) -> Result<[u8; 64], PoolAvailabilityError> {
        if self.key_id.is_empty()
            || self.key_id.len() > MAX_KEY_ID_LEN
            || !self
                .key_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        {
            return Err(PoolAvailabilityError::InvalidFormat(format!(
                "invalid signature key_id '{}'",
                self.key_id
            )));
        }
        if self.ed25519_sig_hex.len() != 128
            || !self
                .ed25519_sig_hex
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(PoolAvailabilityError::InvalidFormat(
                "ed25519_sig_hex must be 128 lowercase hexadecimal characters".to_owned(),
            ));
        }
        let mut sig = [0_u8; 64];
        hex::decode_to_slice(&self.ed25519_sig_hex, &mut sig)
            .map_err(|err| PoolAvailabilityError::InvalidFormat(err.to_string()))?;
        Ok(sig)
    }
}

/// Atomic signed availability envelope (`zinder-pool-availability-envelope.v1`, `<= 64 KiB`).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AvailabilityEnvelopeV1 {
    /// Must equal [`POOL_AVAILABILITY_ENVELOPE_FORMAT`].
    pub format: String,
    /// Standard base64 encoding of the exact signed `AvailabilityRecordV1` payload bytes.
    pub payload_b64: String,
    /// One or more detached Ed25519 signatures over `b"zinder-pool-availability.v1\0" || payload_bytes`.
    pub signatures: Vec<AvailabilitySignatureV1>,
}

/// Result of authenticating an [`AvailabilityEnvelopeV1`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedAvailability {
    /// Decoded and time-validated availability record.
    pub record: AvailabilityRecordV1,
    /// Exact payload bytes covered by the verified signature.
    pub payload_bytes: Vec<u8>,
    /// SHA-256 digest of `payload_bytes` (for anti-equivocation persistence).
    pub payload_sha256: [u8; 32],
    /// Key identifier of the signature that verified.
    pub matched_key_id: String,
}

impl VerifiedAvailability {
    /// Fails closed with [`PoolAvailabilityError::Withdrawn`] if `status == Withdrawn`.
    pub fn require_active(&self) -> Result<(), PoolAvailabilityError> {
        match self.record.status {
            AvailabilityStatus::Active => Ok(()),
            AvailabilityStatus::Withdrawn => Err(PoolAvailabilityError::Withdrawn {
                track_id: self.record.track_id.clone(),
                revision: self.record.revision,
                reason: self.record.withdrawal_reason.clone(),
            }),
        }
    }
}

/// Builds the domain-separated signing message `b"zinder-pool-availability.v1\0" || payload_bytes`.
#[must_use]
pub fn availability_signing_message(payload_bytes: &[u8]) -> Vec<u8> {
    let mut message = Vec::with_capacity(
        POOL_AVAILABILITY_SIGNATURE_DOMAIN
            .len()
            .saturating_add(payload_bytes.len()),
    );
    message.extend_from_slice(POOL_AVAILABILITY_SIGNATURE_DOMAIN);
    message.extend_from_slice(payload_bytes);
    message
}

impl AvailabilityEnvelopeV1 {
    /// Assembles a validated envelope from exact `payload_bytes` and one or more signatures.
    pub fn assemble(
        payload_bytes: &[u8],
        signatures: Vec<AvailabilitySignatureV1>,
    ) -> Result<Self, PoolAvailabilityError> {
        let _ = AvailabilityRecordV1::from_payload_bytes(payload_bytes)?;
        validate_signature_list(&signatures)?;
        let envelope = Self {
            format: POOL_AVAILABILITY_ENVELOPE_FORMAT.to_owned(),
            payload_b64: BASE64_STANDARD.encode(payload_bytes),
            signatures,
        };
        let encoded = envelope.to_json_vec()?;
        if encoded.len() > MAX_AVAILABILITY_ENVELOPE_BYTES {
            return Err(PoolAvailabilityError::Oversized {
                actual: encoded.len(),
                max: MAX_AVAILABILITY_ENVELOPE_BYTES,
            });
        }
        Ok(envelope)
    }

    /// Parses an [`AvailabilityEnvelopeV1`] from JSON bytes, enforcing the `64 KiB` ceiling.
    pub fn from_json_slice(bytes: &[u8]) -> Result<Self, PoolAvailabilityError> {
        if bytes.len() > MAX_AVAILABILITY_ENVELOPE_BYTES {
            return Err(PoolAvailabilityError::Oversized {
                actual: bytes.len(),
                max: MAX_AVAILABILITY_ENVELOPE_BYTES,
            });
        }
        let envelope: Self = serde_json::from_slice(bytes)
            .map_err(|err| PoolAvailabilityError::InvalidFormat(err.to_string()))?;
        if envelope.format != POOL_AVAILABILITY_ENVELOPE_FORMAT {
            return Err(PoolAvailabilityError::InvalidFormat(format!(
                "unsupported availability envelope format '{}'",
                envelope.format
            )));
        }
        validate_signature_list(&envelope.signatures)?;
        Ok(envelope)
    }

    /// Serializes this envelope to deterministic JSON bytes, enforcing `<= 64 KiB`.
    pub fn to_json_vec(&self) -> Result<Vec<u8>, PoolAvailabilityError> {
        if self.format != POOL_AVAILABILITY_ENVELOPE_FORMAT {
            return Err(PoolAvailabilityError::InvalidFormat(format!(
                "unsupported availability envelope format '{}'",
                self.format
            )));
        }
        validate_signature_list(&self.signatures)?;
        let encoded = serde_json::to_vec_pretty(self)
            .map_err(|err| PoolAvailabilityError::InvalidFormat(err.to_string()))?;
        if encoded.len() > MAX_AVAILABILITY_ENVELOPE_BYTES {
            return Err(PoolAvailabilityError::Oversized {
                actual: encoded.len(),
                max: MAX_AVAILABILITY_ENVELOPE_BYTES,
            });
        }
        Ok(encoded)
    }

    /// Verifies this envelope using a caller-supplied Ed25519 verification callback
    /// and validates lifetime and expiration against `now_unix_s`.
    ///
    /// The callback receives `(key_id, domain_separated_message, signature_bytes)`
    /// and returns `true` iff any trusted key verifies the signature.
    pub fn verify_with<F>(
        &self,
        now_unix_s: u64,
        mut verify_signature: F,
    ) -> Result<VerifiedAvailability, PoolAvailabilityError>
    where
        F: FnMut(&str, &[u8], &[u8; 64]) -> bool,
    {
        if self.format != POOL_AVAILABILITY_ENVELOPE_FORMAT {
            return Err(PoolAvailabilityError::InvalidFormat(format!(
                "unsupported availability envelope format '{}'",
                self.format
            )));
        }
        validate_signature_list(&self.signatures)?;
        let payload_bytes = BASE64_STANDARD
            .decode(self.payload_b64.as_bytes())
            .map_err(|err| PoolAvailabilityError::InvalidFormat(format!("payload_b64: {err}")))?;
        let message = availability_signing_message(&payload_bytes);
        let mut matched_key_id = None;
        for entry in &self.signatures {
            let sig_bytes = entry.decode_signature()?;
            if verify_signature(&entry.key_id, &message, &sig_bytes) {
                matched_key_id = Some(entry.key_id.clone());
                break;
            }
        }
        let matched_key_id =
            matched_key_id.ok_or(PoolAvailabilityError::SignatureVerificationFailed)?;
        let record = AvailabilityRecordV1::from_payload_bytes(&payload_bytes)?;
        record.validate_at(now_unix_s)?;
        let payload_sha256: [u8; 32] = Sha256::digest(&payload_bytes).into();
        Ok(VerifiedAvailability {
            record,
            payload_bytes,
            payload_sha256,
            matched_key_id,
        })
    }
}

fn validate_signature_list(
    signatures: &[AvailabilitySignatureV1],
) -> Result<(), PoolAvailabilityError> {
    if signatures.is_empty() || signatures.len() > MAX_AVAILABILITY_SIGNATURES {
        return Err(PoolAvailabilityError::InvalidFormat(format!(
            "availability envelope must carry 1..={MAX_AVAILABILITY_SIGNATURES} signatures"
        )));
    }
    for entry in signatures {
        let _ = entry.decode_signature()?;
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AvailabilityRecordWire {
    format: String,
    track_id: String,
    network: String,
    status: String,
    revision: u64,
    issued_at_unix_s: u64,
    expires_at_unix_s: u64,
    catalog: Option<AvailabilityArtifactRefWire>,
    checkpoint_manifest: Option<AvailabilityArtifactRefWire>,
    withdrawal_reason: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AvailabilityArtifactRefWire {
    sha256: String,
    byte_len: u64,
    path: String,
}

impl AvailabilityRecordWire {
    fn from_domain(record: &AvailabilityRecordV1) -> Self {
        Self {
            format: POOL_AVAILABILITY_RECORD_FORMAT.to_owned(),
            track_id: record.track_id.clone(),
            network: encode_zinder_native_chain_name(record.network).to_owned(),
            status: match record.status {
                AvailabilityStatus::Active => "active".to_owned(),
                AvailabilityStatus::Withdrawn => "withdrawn".to_owned(),
            },
            revision: record.revision,
            issued_at_unix_s: record.issued_at_unix_s,
            expires_at_unix_s: record.expires_at_unix_s,
            catalog: record
                .catalog
                .as_ref()
                .map(AvailabilityArtifactRefWire::from_domain),
            checkpoint_manifest: record
                .checkpoint_manifest
                .as_ref()
                .map(AvailabilityArtifactRefWire::from_domain),
            withdrawal_reason: record.withdrawal_reason.clone(),
        }
    }

    fn into_domain(self) -> Result<AvailabilityRecordV1, PoolAvailabilityError> {
        if self.format != POOL_AVAILABILITY_RECORD_FORMAT {
            return Err(PoolAvailabilityError::InvalidFormat(format!(
                "unsupported availability record format '{}'",
                self.format
            )));
        }
        let network = decode_zinder_native_chain_name(&self.network)
            .map_err(|err| PoolAvailabilityError::InvalidFormat(err.to_string()))?;
        let status = match self.status.as_str() {
            "active" => AvailabilityStatus::Active,
            "withdrawn" => AvailabilityStatus::Withdrawn,
            other => {
                return Err(PoolAvailabilityError::InvalidFormat(format!(
                    "unsupported availability status '{other}'"
                )));
            }
        };
        Ok(AvailabilityRecordV1 {
            track_id: self.track_id,
            network,
            status,
            revision: self.revision,
            issued_at_unix_s: self.issued_at_unix_s,
            expires_at_unix_s: self.expires_at_unix_s,
            catalog: self
                .catalog
                .map(AvailabilityArtifactRefWire::into_domain)
                .transpose()?,
            checkpoint_manifest: self
                .checkpoint_manifest
                .map(AvailabilityArtifactRefWire::into_domain)
                .transpose()?,
            withdrawal_reason: self.withdrawal_reason,
        })
    }
}

impl AvailabilityArtifactRefWire {
    fn from_domain(artifact: &AvailabilityArtifactRef) -> Self {
        Self {
            sha256: hex::encode(artifact.sha256),
            byte_len: artifact.byte_len,
            path: artifact.path.clone(),
        }
    }

    fn into_domain(self) -> Result<AvailabilityArtifactRef, PoolAvailabilityError> {
        let sha256 = decode_lower_hex_32(&self.sha256, "artifact sha256")
            .map_err(|err| PoolAvailabilityError::InvalidFormat(err.to_string()))?;
        Ok(AvailabilityArtifactRef {
            sha256,
            byte_len: self.byte_len,
            path: self.path,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_active_record(issued: u64, expires: u64) -> AvailabilityRecordV1 {
        AvailabilityRecordV1 {
            track_id: "mainnet-wallet-v1".to_owned(),
            network: Network::ZcashMainnet,
            status: AvailabilityStatus::Active,
            revision: 7,
            issued_at_unix_s: issued,
            expires_at_unix_s: expires,
            catalog: Some(AvailabilityArtifactRef {
                sha256: [0xaa; 32],
                byte_len: 1024,
                path: format!("v1/catalogs/aa/{}.json", hex::encode([0xaa; 32])),
            }),
            checkpoint_manifest: Some(AvailabilityArtifactRef {
                sha256: [0xbb; 32],
                byte_len: 2048,
                path: format!(
                    "v1/checkpoints/bb/{}/checkpoint.v1.json",
                    hex::encode([0xbb; 32])
                ),
            }),
            withdrawal_reason: None,
        }
    }

    #[test]
    fn availability_envelope_verifies_and_enforces_time_bounds()
    -> Result<(), Box<dyn std::error::Error>> {
        let record = sample_active_record(1_700_000_000, 1_700_086_400);
        let payload = record.to_payload_bytes()?;
        let envelope = AvailabilityEnvelopeV1::assemble(
            &payload,
            vec![AvailabilitySignatureV1 {
                key_id: "key-a".to_owned(),
                ed25519_sig_hex: hex::encode([0x42; 64]),
            }],
        )?;
        let encoded = envelope.to_json_vec()?;
        let parsed = AvailabilityEnvelopeV1::from_json_slice(&encoded)?;

        let verified = parsed.verify_with(1_700_000_100, |key_id, msg, sig| {
            key_id == "key-a"
                && msg.starts_with(POOL_AVAILABILITY_SIGNATURE_DOMAIN)
                && sig == &[0x42; 64]
        })?;
        verified.require_active()?;
        assert_eq!(verified.record, record);

        // Expired at exact boundary
        assert!(matches!(
            parsed.verify_with(1_700_086_400, |_, _, _| true),
            Err(PoolAvailabilityError::Expired { .. })
        ));
        // Future issued_at beyond 5-minute skew
        assert!(matches!(
            parsed.verify_with(1_700_000_000 - 301, |_, _, _| true),
            Err(PoolAvailabilityError::FutureIssuedAt { .. })
        ));
        // Within 5-minute skew succeeds
        assert!(
            parsed
                .verify_with(1_700_000_000 - 300, |_, _, _| true)
                .is_ok()
        );
        Ok(())
    }

    #[test]
    fn availability_rejects_excessive_lifetime_and_oversized_envelope() {
        let too_long = sample_active_record(1_000, 1_000 + MAX_AVAILABILITY_LIFETIME_SECONDS + 1);
        assert!(matches!(
            too_long.validate_static(),
            Err(PoolAvailabilityError::InvalidLifetime { .. })
        ));
        let zero_len = sample_active_record(1_000, 1_000);
        assert!(matches!(
            zero_len.validate_static(),
            Err(PoolAvailabilityError::InvalidLifetime { .. })
        ));
        let huge = vec![b' '; MAX_AVAILABILITY_ENVELOPE_BYTES + 1];
        assert!(matches!(
            AvailabilityEnvelopeV1::from_json_slice(&huge),
            Err(PoolAvailabilityError::Oversized { .. })
        ));
    }

    #[test]
    fn availability_withdrawn_record_refuses_active_requirement()
    -> Result<(), Box<dyn std::error::Error>> {
        let withdrawn = AvailabilityRecordV1 {
            track_id: "mainnet-wallet-v1".to_owned(),
            network: Network::ZcashMainnet,
            status: AvailabilityStatus::Withdrawn,
            revision: 8,
            issued_at_unix_s: 1_700_000_000,
            expires_at_unix_s: 1_700_086_400,
            catalog: None,
            checkpoint_manifest: None,
            withdrawal_reason: Some("emergency withdrawal".to_owned()),
        };
        let payload = withdrawn.to_payload_bytes()?;
        let envelope = AvailabilityEnvelopeV1::assemble(
            &payload,
            vec![AvailabilitySignatureV1 {
                key_id: "key-a".to_owned(),
                ed25519_sig_hex: hex::encode([0x11; 64]),
            }],
        )?;
        let verified = envelope.verify_with(1_700_000_010, |_, _, _| true)?;
        assert!(matches!(
            verified.require_active(),
            Err(PoolAvailabilityError::Withdrawn { revision: 8, .. })
        ));
        Ok(())
    }
}
