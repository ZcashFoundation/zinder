//! Classifies a version 7 transaction that `zebra-chain` refused.
//!
//! `zebra-chain` reports every refusal as a parse error string. The upgrade
//! park needs to know whether a refused transaction uses a protocol a later
//! build decodes, so this module rereads the refused bytes with the ZIP 248
//! byte layer and maps its typed validation errors to [`DecodeError`]. It runs
//! only after a refusal, so a transaction that decodes pays nothing for it.

use std::{
    collections::BTreeMap,
    io::{Cursor, Read as _},
};

use zcash_primitives::transaction::{
    V7ConsensusError, V7ValidationError,
    bytes::{
        PqOutputBytes, TransactionBytes, TransparentEffectsBytes, V7EffectBundleBytes,
        V7TransactionBodyBytes, ValuePoolDeltaBytes,
    },
    zip248::{BundleType, BundleVariant},
};
use zcash_protocol::constants::V7_TX_VERSION;
use zcash_transparent::bundle::pq;
use zebra_chain::block::MAX_BLOCK_BYTES;

use super::{
    DecodeError,
    error::{admits_transaction_version, decodes_consensus_branch, read_u32_le},
    transaction::within_block_byte_limit,
};

/// Version group ID of a version 7 transaction, which ZIP 248 assigns.
pub(super) const V7_VERSION_GROUP_ID: u32 = zcash_protocol::constants::V7_VERSION_GROUP_ID;

/// Header field of an overwintered version 7 transaction.
pub(super) const V7_HEADER: u32 = 0x8000_0007;

/// Bytes of a transparent output's value.
const OUTPUT_VALUE_SIZE: usize = 8;

/// Fixed wire size of a ZIP 248 version 7 header: version header, version
/// group ID, consensus branch ID, and expiry height.
const V7_HEADER_SIZE: usize = 16;

/// Consensus `compactSize` ceiling (32 MiB) enforced by ZIP 248 framing.
const MAX_COMPACT_SIZE: u64 = 0x0200_0000;

/// Classifies the refusal of the version 7 transaction at the start of
/// `transaction_bytes`, which `zebra-chain` refused for `reason`.
///
/// Like the decoder, the classifier reads no further than `MAX_BLOCK_BYTES`.
/// Bytes it accepts although `zebra-chain` refused them are malformed.
pub(super) fn classify_v7_refusal(transaction_bytes: &[u8], reason: String) -> DecodeError {
    let parsed_bytes = match TransactionBytes::read(within_block_byte_limit(transaction_bytes)) {
        Ok(parsed_bytes) => parsed_bytes,
        Err(error) if read_u32_le(transaction_bytes, 4) == Some(V7_VERSION_GROUP_ID) => {
            return v7_envelope_refusal(transaction_bytes, error.to_string());
        }
        Err(error) => {
            return DecodeError::from_transaction_refusal(transaction_bytes, error.to_string());
        }
    };
    match parsed_bytes.validate_v7() {
        Ok(_) => DecodeError::Malformed { reason },
        Err(error) => v7_refusal(&parsed_bytes, &error),
    }
}

/// Outer ZIP 248 framing fields needed to classify a refused v7 transaction
/// without parsing recognized bundle payloads.
struct V7OuterEnvelope {
    consensus_branch_id: u32,
    bundles: Vec<(BundleType, BundleVariant)>,
}

/// Classifies a byte-layer refusal under the decoded v7 version group by
/// checking the bounded outer ZIP 248 envelope with opaque bundle payloads.
///
/// A fully framed transaction on an unknown consensus branch, or on a
/// recognized branch that admits version 7 with an undecoded bundle type or
/// variant, keeps its newer-protocol refusal even when a recognized bundle
/// payload fails to parse under today's encoding. Truncated or oversized
/// envelopes, broken outer framing, recognized branches that do not admit
/// version 7, and invalid payloads under a fully understood protocol remain
/// [`DecodeError::Malformed`].
fn v7_envelope_refusal(transaction_bytes: &[u8], reason: String) -> DecodeError {
    let Some(envelope) = read_v7_outer_envelope(transaction_bytes) else {
        return DecodeError::Malformed { reason };
    };
    if !decodes_consensus_branch(envelope.consensus_branch_id) {
        return DecodeError::UnknownConsensusBranch {
            branch_id: envelope.consensus_branch_id,
            reason,
        };
    }
    if !admits_transaction_version(envelope.consensus_branch_id, V7_TX_VERSION) {
        return DecodeError::Malformed { reason };
    }
    for (bundle_type, bundle_variant) in envelope.bundles {
        if let Some(error) = undecoded_v7_bundle(bundle_type, bundle_variant, &reason) {
            return error;
        }
    }
    DecodeError::Malformed { reason }
}

/// Names a ZIP 248 bundle type or variant this build does not decode, or
/// returns `None` when both are recognized.
fn undecoded_v7_bundle(
    bundle_type: BundleType,
    bundle_variant: BundleVariant,
    reason: &str,
) -> Option<DecodeError> {
    if !bundle_type.is_known() {
        return Some(u32::try_from(bundle_type.to_u64()).map_or_else(
            |_| DecodeError::Malformed {
                reason: reason.to_owned(),
            },
            |bundle_type| DecodeError::UnsupportedBundleType {
                bundle_type,
                reason: reason.to_owned(),
            },
        ));
    }
    if !bundle_variant.is_known() {
        return Some(
            match (
                u32::try_from(bundle_type.to_u64()),
                u32::try_from(bundle_variant.to_u64()),
            ) {
                (Ok(bundle_type), Ok(variant)) => DecodeError::UnsupportedBundleVariant {
                    bundle_type,
                    variant,
                    reason: reason.to_owned(),
                },
                _ => DecodeError::Malformed {
                    reason: reason.to_owned(),
                },
            },
        );
    }
    None
}

/// Reads the bounded outer ZIP 248 envelope of `transaction_bytes` without
/// decoding bundle payloads.
///
/// Enforces the `MAX_BLOCK_BYTES` size limit, nonzero consensus branch ID,
/// canonical `compactSize` integers, strictly increasing `bundleType` order per
/// map, single consistent variant per `bundleType`, nonzero value pool deltas,
/// and auth-implies-effect correspondence.
fn read_v7_outer_envelope(transaction_bytes: &[u8]) -> Option<V7OuterEnvelope> {
    let bounded = within_block_byte_limit(transaction_bytes);
    if read_u32_le(bounded, 0) != Some(V7_HEADER)
        || read_u32_le(bounded, 4) != Some(V7_VERSION_GROUP_ID)
    {
        return None;
    }
    let consensus_branch_id = read_u32_le(bounded, 8)?;
    if consensus_branch_id == 0 {
        return None;
    }
    read_u32_le(bounded, 12)?;

    let mut cursor = Cursor::new(bounded);
    cursor.set_position(u64::try_from(V7_HEADER_SIZE).ok()?);

    let mut variants: BTreeMap<BundleType, BundleVariant> = BTreeMap::new();
    let mut bundles = Vec::new();

    let delta_count = usize::try_from(read_compact_size(&mut cursor)?).ok()?;
    let mut last_delta_type: Option<BundleType> = None;
    for _ in 0..delta_count {
        let entry = ValuePoolDeltaBytes::read(&mut cursor).ok()?;
        let bundle_type = entry.bundle_type();
        let bundle_variant = entry.bundle_variant();
        if last_delta_type.is_some_and(|previous| bundle_type <= previous) {
            return None;
        }
        last_delta_type = Some(bundle_type);
        record_bundle_variant(&mut variants, bundle_type, bundle_variant)?;
        bundles.push((bundle_type, bundle_variant));
    }

    let effect_variants =
        read_v7_bundle_map(&mut cursor, bounded.len(), &mut variants, &mut bundles)?;
    let auth_variants =
        read_v7_bundle_map(&mut cursor, bounded.len(), &mut variants, &mut bundles)?;
    for (bundle_type, bundle_variant) in auth_variants {
        if effect_variants.get(&bundle_type) != Some(&bundle_variant) {
            return None;
        }
    }

    Some(V7OuterEnvelope {
        consensus_branch_id,
        bundles,
    })
}

/// Reads one bounded ZIP 248 TLV bundle map (`mEffectBundles` or
/// `mAuthBundles`), skipping opaque payload bytes without copying them while
/// recording observed bundle identifiers and variants.
fn read_v7_bundle_map(
    cursor: &mut Cursor<&[u8]>,
    bounded_len: usize,
    variants: &mut BTreeMap<BundleType, BundleVariant>,
    bundles: &mut Vec<(BundleType, BundleVariant)>,
) -> Option<BTreeMap<BundleType, BundleVariant>> {
    let count = usize::try_from(read_compact_size(cursor)?).ok()?;
    let bounded_len = u64::try_from(bounded_len).ok()?;
    let mut map = BTreeMap::new();
    let mut last_type: Option<BundleType> = None;
    for _ in 0..count {
        let bundle_type = BundleType::new(read_compact_size(cursor)?)?;
        let bundle_variant = BundleVariant::new(read_compact_size(cursor)?)?;
        if last_type.is_some_and(|previous| bundle_type <= previous) {
            return None;
        }
        last_type = Some(bundle_type);
        record_bundle_variant(variants, bundle_type, bundle_variant)?;
        let payload_len = read_compact_size(cursor)?;
        if payload_len > MAX_BLOCK_BYTES {
            return None;
        }
        let next_pos = cursor.position().checked_add(payload_len)?;
        if next_pos > bounded_len {
            return None;
        }
        cursor.set_position(next_pos);
        map.insert(bundle_type, bundle_variant);
        bundles.push((bundle_type, bundle_variant));
    }
    Some(map)
}

/// Records `bundle_variant` for `bundle_type`, returning `None` on conflict.
fn record_bundle_variant(
    variants: &mut BTreeMap<BundleType, BundleVariant>,
    bundle_type: BundleType,
    bundle_variant: BundleVariant,
) -> Option<()> {
    match variants.get(&bundle_type) {
        Some(&existing) if existing != bundle_variant => None,
        Some(_) | None => {
            variants.insert(bundle_type, bundle_variant);
            Some(())
        }
    }
}

/// Reads a canonical `compactSize` integer up to [`MAX_COMPACT_SIZE`].
fn read_compact_size(cursor: &mut Cursor<&[u8]>) -> Option<u64> {
    let mut tag = [0_u8; 1];
    cursor.read_exact(&mut tag).ok()?;
    let parsed = match tag[0] {
        0..=0xFC => u64::from(tag[0]),
        0xFD => {
            let mut buf = [0_u8; 2];
            cursor.read_exact(&mut buf).ok()?;
            let number = u64::from(u16::from_le_bytes(buf));
            (number >= 0xFD).then_some(number)?
        }
        0xFE => {
            let mut buf = [0_u8; 4];
            cursor.read_exact(&mut buf).ok()?;
            let number = u64::from(u32::from_le_bytes(buf));
            (number >= 0x1_0000).then_some(number)?
        }
        0xFF => {
            let mut buf = [0_u8; 8];
            cursor.read_exact(&mut buf).ok()?;
            let number = u64::from_le_bytes(buf);
            (number >= 0x1_0000_0000).then_some(number)?
        }
    };
    (parsed <= MAX_COMPACT_SIZE).then_some(parsed)
}

/// Classifies a typed ZIP 248 validation failure into [`DecodeError`].
///
/// Unrecognized consensus branches, unregistered or reserved bundle types,
/// unregistered bundle variants, and undefined post-quantum output pairs in
/// transactions that otherwise validate are reported as newer-protocol
/// refusals. Every other violation is reported as malformed bytes.
#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "V7ValidationError and V7ConsensusError are non-exhaustive; every other violation is malformed bytes"
)]
fn v7_refusal(parsed_bytes: &TransactionBytes, error: &V7ValidationError) -> DecodeError {
    let reason = error.to_string();
    match *error {
        V7ValidationError::UnrecognizedBranchId { branch_id } => {
            DecodeError::UnknownConsensusBranch { branch_id, reason }
        }
        V7ValidationError::UnknownBundleType { bundle_type }
        | V7ValidationError::ReservedBundleType { bundle_type } => {
            match u32::try_from(bundle_type.to_u64()) {
                Ok(bundle_type) => DecodeError::UnsupportedBundleType {
                    bundle_type,
                    reason,
                },
                Err(_) => DecodeError::Malformed { reason },
            }
        }
        V7ValidationError::UnknownBundleVariant {
            bundle_type,
            bundle_variant,
        } => match (
            u32::try_from(bundle_type.to_u64()),
            u32::try_from(bundle_variant.to_u64()),
        ) {
            (Ok(bundle_type), Ok(variant)) => DecodeError::UnsupportedBundleVariant {
                bundle_type,
                variant,
                reason,
            },
            _ => DecodeError::Malformed { reason },
        },
        V7ValidationError::Consensus(V7ConsensusError::UndefinedPqOutputProtocol {
            format,
            scheme,
            ..
        }) => {
            if validates_with_defined_post_quantum_outputs(parsed_bytes) {
                DecodeError::UnsupportedPostQuantumScheme {
                    format: format.to_byte(),
                    scheme: scheme.to_byte(),
                    reason,
                }
            } else {
                DecodeError::Malformed {
                    reason: format!("version 7 transaction breaks a ZIP 248 rule: {reason}"),
                }
            }
        }
        _ => DecodeError::Malformed {
            reason: format!("version 7 transaction breaks a ZIP 248 rule: {reason}"),
        },
    }
}

/// Returns whether `parsed_bytes` validates once every post-quantum output uses
/// format 0, scheme 1.
///
/// Bytes that stay refused after that replacement are malformed rather than an
/// unsupported post-quantum scheme.
fn validates_with_defined_post_quantum_outputs(parsed_bytes: &TransactionBytes) -> bool {
    let Some(branch_id) = parsed_bytes.raw_consensus_branch_id() else {
        return false;
    };
    let Some(body) = parsed_bytes.body().as_v7() else {
        return false;
    };
    let mut effects = body.effect_bundles().to_vec();
    let Some(V7EffectBundleBytes::Transparent(transparent)) = effects
        .iter_mut()
        .find(|bundle| matches!(bundle, V7EffectBundleBytes::Transparent(_)))
    else {
        return false;
    };
    let mut defined_outputs = Vec::with_capacity(transparent.pq_outputs().len());
    for output in transparent.pq_outputs() {
        let mut encoded = Vec::with_capacity(pq::OUTPUT_BYTES);
        if output.write(&mut encoded).is_err() {
            return false;
        }
        let Some(pair) = encoded.get_mut(OUTPUT_VALUE_SIZE..OUTPUT_VALUE_SIZE + 2) else {
            return false;
        };
        pair.copy_from_slice(&[pq::Format::V0.to_byte(), pq::Scheme::BONSAI.to_byte()]);
        let Ok(defined) = PqOutputBytes::read(Cursor::new(encoded)) else {
            return false;
        };
        defined_outputs.push(defined);
    }
    *transparent = TransparentEffectsBytes::from_parts(
        transparent.inputs().to_vec(),
        transparent.outputs().to_vec(),
        transparent.pq_inputs().to_vec(),
        defined_outputs,
        transparent.lock_time(),
    );
    let Ok(rewritten_body) = V7TransactionBodyBytes::from_parts(
        body.value_pool_deltas().to_vec(),
        effects,
        body.auth_bundles().to_vec(),
    ) else {
        return false;
    };
    let Ok(rewritten) =
        TransactionBytes::from_v7_parts(branch_id, parsed_bytes.expiry_height(), rewritten_body)
    else {
        return false;
    };
    rewritten.validate_v7().is_ok()
}
