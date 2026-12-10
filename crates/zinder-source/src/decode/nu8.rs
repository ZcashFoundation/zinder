//! The librustzcash NU8 pre-release backend: transactions that `zebra-chain`
//! cannot name yet.
//!
//! [`backend_for`] applies the selection rule the module documentation of
//! [`decode`](super) states. Every function here reads a
//! `zcash_primitives` NU8 pre-release transaction and answers with
//! `zinder-core` values.

use std::{
    collections::BTreeMap,
    io::{Cursor, Read},
    sync::Arc,
};

use zcash_primitives_nu8::transaction::{
    Transaction as Nu8LibraryTransaction, TxVersion as Nu8TransactionVersion, V7ConsensusError,
    V7ValidationError,
    bytes::{
        PqOutputBytes, TransactionBytes, TransparentEffectsBytes, V7EffectBundleBytes,
        V7TransactionBodyBytes, ValuePoolDeltaBytes,
    },
    coinbase::is_coinbase as is_nu8_coinbase,
    components::transparent::{script_serialized_size, write_txin},
    zip248::{BundleType, BundleVariant},
};
use zcash_protocol::consensus::BranchId as LibrustzcashBranchId;
use zcash_protocol_nu8::{
    consensus::BranchId as Nu8BranchId,
    constants::{V3_TX_VERSION, V4_TX_VERSION, V5_TX_VERSION, V6_TX_VERSION, V7_TX_VERSION},
};
use zebra_chain::{
    block::MAX_BLOCK_BYTES, serialization::ZcashDeserialize as _,
    transaction::MIN_TRANSPARENT_TX_SIZE, transparent::Input as ZebraTransparentInput,
};
use zinder_core::{
    AuthDigest, BlockHeight, CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction,
    CompactTransactionData, CompactTransparentInput, CompactTransparentOutput, ConsensusBranchId,
    LockTime, LockboxDeposit, PostQuantumOutput, PostQuantumTransparentFacts,
    TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
    TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentOutPoint,
    TransparentOutputFact, Wtxid, classify_privacy_shape,
};

use super::{
    DecodeError,
    error::read_u32_le,
    transaction::{TransactionPublicFactSet, compact_note_ciphertext_prefix},
};

/// A transaction the librustzcash NU8 pre-release library decoded.
///
/// Kept as an opaque newtype with a private field so no pre-release type
/// leaves `decode::nu8`, even through a chain of private type aliases in
/// sibling modules.
#[derive(Debug)]
pub(super) struct Nu8Transaction(Nu8LibraryTransaction);

impl Nu8Transaction {
    const fn inner(&self) -> &Nu8LibraryTransaction {
        &self.0
    }
}

/// Version group ID of a version 7 transaction.
///
/// ZIP 248 assigns `0x8787A320`. Use the value from the pinned NU8 protocol
/// pre-release so header classification follows the decoder.
pub(super) const V7_VERSION_GROUP_ID: u32 = zcash_protocol_nu8::constants::V7_VERSION_GROUP_ID;

/// Header field of an overwintered version 7 transaction.
pub(super) const V7_HEADER: u32 = 0x8000_0007;

/// The newest transaction version this build decodes: the newest the NU8
/// pre-release library names, which no `zebra-chain` version exceeds.
///
/// [`version`] matches every library version exhaustively, so a library
/// release that names a newer version fails to build until this follows it.
pub(super) const NEWEST_TRANSACTION_VERSION: u32 = V7_TX_VERSION;

/// The fewest bytes a valid version 7 transaction occupies: a coinbase
/// transaction in a block with no subsidy, whose one transparent output has
/// no value and an empty script.
///
/// Its encoding is the 16-byte header, no value pool deltas, a 16-byte
/// transparent effect entry (the output and empty legacy and post-quantum
/// input lists), an 18-byte coinbase effect entry (height, subsidy, and
/// empty deposit, data, and poll lists), and no authorizing data, with one
/// byte for each of the three map counts. Every other version 7 transaction
/// spends an input, and its header and that input already take more bytes.
pub(super) const MIN_V7_TRANSACTION_SIZE: u64 = 53;

/// Lock times below this value are block heights; the rest are Unix times.
const LOCK_TIME_THRESHOLD: u32 = 500_000_000;

/// Format byte of ZIP 273 format-0 post-quantum outputs, the only format
/// defined by the NU8 pre-release library.
const POST_QUANTUM_FORMAT_0: u8 = 0;

/// Scheme byte of ZIP 273 Bonsai signatures within format 0.
const POST_QUANTUM_SCHEME_BONSAI: u8 = 1;

/// Fixed wire size of a version 7 post-quantum output: an 8-byte value,
/// 1-byte format, 1-byte scheme, and 32-byte commitment.
const POST_QUANTUM_OUTPUT_SIZE: usize = 42;

/// Fixed wire size of ZIP 248 variant-0 transparent `sighashInfo`.
const SIGHASH_INFO_V0_SIZE: usize = 2;

/// Fixed wire size of a ZIP 248 version 7 header: version header, version
/// group ID, consensus branch ID, and expiry height.
const V7_HEADER_SIZE: usize = 16;

/// Consensus `compactSize` ceiling (32 MiB) enforced by ZIP 248 framing.
const MAX_COMPACT_SIZE: u64 = 0x0200_0000;

/// The library that decodes one transaction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Backend {
    /// `zebra-chain`, for every transaction it can name.
    Zebra,
    /// The librustzcash NU8 pre-release library, for version 7 and for
    /// versions 5 and 6 under a consensus branch only it knows.
    Nu8,
}

/// Chooses the library for the transaction at the start of `bytes` from its
/// header alone.
pub(super) fn backend_for(bytes: &[u8]) -> Backend {
    let Some(header) = read_u32_le(bytes, 0) else {
        return Backend::Zebra;
    };
    let overwintered = header >> 31 == 1;
    match (overwintered, header & 0x7FFF_FFFF) {
        (true, 7) => Backend::Nu8,
        (true, 5 | 6) => match read_u32_le(bytes, 8) {
            Some(branch_id)
                if LibrustzcashBranchId::try_from(branch_id).is_err()
                    && Nu8BranchId::try_from(branch_id).is_ok() =>
            {
                Backend::Nu8
            }
            Some(_) | None => Backend::Zebra,
        },
        _ => Backend::Zebra,
    }
}

/// Returns the fewest bytes a valid transaction of `transaction`'s version
/// occupies, which bounds how many transactions a block's bytes can hold.
pub(super) fn minimum_transaction_size(transaction: &Nu8Transaction) -> u64 {
    match transaction.inner().version() {
        Nu8TransactionVersion::V7 => MIN_V7_TRANSACTION_SIZE,
        Nu8TransactionVersion::Sprout(_)
        | Nu8TransactionVersion::V3
        | Nu8TransactionVersion::V4
        | Nu8TransactionVersion::V5
        | Nu8TransactionVersion::V6 => MIN_TRANSPARENT_TX_SIZE,
    }
}

/// Returns whether the NU8 pre-release library knows consensus branch
/// `branch_id`.
pub(super) fn knows_consensus_branch(branch_id: u32) -> bool {
    Nu8BranchId::try_from(branch_id).is_ok()
}

/// Returns whether the NU8 pre-release library admits overwintered
/// transactions of `version` under consensus branch `branch_id`.
pub(super) fn admits_transaction_version(branch_id: u32, version: u32) -> bool {
    let Ok(branch) = Nu8BranchId::try_from(branch_id) else {
        return false;
    };
    let version = match version {
        V3_TX_VERSION => Nu8TransactionVersion::V3,
        V4_TX_VERSION => Nu8TransactionVersion::V4,
        V5_TX_VERSION => Nu8TransactionVersion::V5,
        V6_TX_VERSION => Nu8TransactionVersion::V6,
        V7_TX_VERSION => Nu8TransactionVersion::V7,
        _ => return false,
    };
    version.valid_in_branch(branch)
}

/// Decodes the transaction `reader` yields with the NU8 pre-release library.
///
/// `transaction_bytes` starts with the same transaction and classifies a
/// refusal. Like `zebra-chain`'s parser, every read stops at `MAX_BLOCK_BYTES`,
/// and a transaction that breaks a rule it can decide alone is refused:
/// version 7 transactions run through `TransactionBytes::validate_v7`, and
/// version 5 or 6 transactions check the null-outpoint and coinbase-height
/// rules `zebra-chain` enforces.
pub(super) fn read_transaction(
    reader: impl Read,
    transaction_bytes: &[u8],
) -> Result<Arc<Nu8Transaction>, DecodeError> {
    if read_u32_le(transaction_bytes, 0) == Some(V7_HEADER) {
        return read_v7_transaction(reader, transaction_bytes);
    }
    // The branch argument applies only to versions before 5, which the
    // selection rule never routes here.
    let transaction = Nu8LibraryTransaction::read(reader.take(MAX_BLOCK_BYTES), Nu8BranchId::Nu8)
        .map_err(|error| {
        DecodeError::from_transaction_refusal(transaction_bytes, error.to_string())
    })?;
    check_legacy_transaction_rules(&transaction)?;
    Ok(Arc::new(Nu8Transaction(transaction)))
}

/// Serializes a decoded NU8 transaction back to Zcash wire bytes.
pub(super) fn write_transaction(
    transaction: &Nu8Transaction,
    writer: impl std::io::Write,
) -> std::io::Result<()> {
    transaction.inner().write(writer)
}

/// Reads and validates a version 7 transaction, classifying typed validation
/// errors into `DecodeError`.
fn read_v7_transaction(
    reader: impl Read,
    transaction_bytes: &[u8],
) -> Result<Arc<Nu8Transaction>, DecodeError> {
    let parsed_bytes = TransactionBytes::read(reader.take(MAX_BLOCK_BYTES)).map_err(|error| {
        if read_u32_le(transaction_bytes, 4) == Some(V7_VERSION_GROUP_ID) {
            v7_envelope_refusal(transaction_bytes, error.to_string())
        } else {
            DecodeError::from_transaction_refusal(transaction_bytes, error.to_string())
        }
    })?;
    let transaction = parsed_bytes
        .validate_v7()
        .map_err(|error| v7_refusal(&parsed_bytes, &error))?;
    Ok(Arc::new(Nu8Transaction(transaction)))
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
    if !knows_consensus_branch(envelope.consensus_branch_id) {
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
    let max_bytes = usize::try_from(MAX_BLOCK_BYTES).ok()?;
    let bounded = &transaction_bytes[..transaction_bytes.len().min(max_bytes)];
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

/// Refuses a version 5 or 6 transaction that breaks `zebra-chain`'s input rules.
///
/// Only a coinbase transaction may spend the null outpoint, and its input
/// script must encode a block height.
fn check_legacy_transaction_rules(transaction: &Nu8LibraryTransaction) -> Result<(), DecodeError> {
    let Some(bundle) = transaction.transparent_bundle() else {
        return Ok(());
    };
    let spends_null_outpoint = bundle.vin().iter().any(|input| {
        let prevout = input.prevout();
        is_null_outpoint(prevout.hash(), prevout.n())
    });
    if !spends_null_outpoint {
        return Ok(());
    }
    if !is_nu8_coinbase(transaction) {
        return Err(DecodeError::null_outpoint_spend());
    }
    legacy_coinbase_input(transaction).map(|_| ())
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
        let mut encoded = Vec::with_capacity(POST_QUANTUM_OUTPUT_SIZE);
        if output.write(&mut encoded).is_err() {
            return false;
        }
        let Some(pair) = encoded.get_mut(OUTPUT_VALUE_SIZE..OUTPUT_VALUE_SIZE + 2) else {
            return false;
        };
        pair.copy_from_slice(&[POST_QUANTUM_FORMAT_0, POST_QUANTUM_SCHEME_BONSAI]);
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

pub(super) fn transaction_id(transaction: &Nu8Transaction) -> TransactionId {
    TransactionId::from_bytes(*transaction.inner().txid().as_ref())
}

pub(super) fn auth_digest(transaction: &Nu8Transaction) -> Option<AuthDigest> {
    let digest = transaction.inner().auth_commitment(&()).ok()?;
    <[u8; 32]>::try_from(digest.as_bytes())
        .ok()
        .map(AuthDigest::from_bytes)
}

pub(super) fn version(transaction: &Nu8Transaction) -> TransactionVersion {
    match transaction.inner().version() {
        Nu8TransactionVersion::Sprout(1) => TransactionVersion::V1,
        Nu8TransactionVersion::Sprout(2) => TransactionVersion::V2,
        Nu8TransactionVersion::Sprout(effective_version) => TransactionVersion::Unsupported {
            effective_version,
            version_group_id: None,
        },
        Nu8TransactionVersion::V3 => TransactionVersion::V3,
        Nu8TransactionVersion::V4 => TransactionVersion::V4,
        Nu8TransactionVersion::V5 => TransactionVersion::V5,
        Nu8TransactionVersion::V6 => TransactionVersion::V6,
        Nu8TransactionVersion::V7 => TransactionVersion::V7,
    }
}

pub(super) fn is_coinbase(transaction: &Nu8Transaction) -> bool {
    is_nu8_coinbase(transaction.inner())
}

pub(super) fn has_transparent_inputs(transaction: &Nu8Transaction) -> bool {
    let inner = transaction.inner();
    inner.coinbase_bundle().is_some()
        || inner
            .transparent_bundle()
            .is_some_and(|bundle| !bundle.vin().is_empty() || !bundle.pq_inputs().is_empty())
}

/// Returns the height a coinbase transaction states: the coinbase bundle's
/// block height for version 7, otherwise the height its coinbase input
/// script encodes.
///
/// Decoding refused a coinbase input script that encodes no height, so
/// `None` means the transaction is not a coinbase transaction.
pub(super) fn coinbase_height(transaction: &Nu8Transaction) -> Option<BlockHeight> {
    let inner = transaction.inner();
    if let Some(bundle) = inner.coinbase_bundle() {
        return Some(BlockHeight::new(u32::from(bundle.block_height())));
    }
    match legacy_coinbase_input(inner).ok().flatten()? {
        ZebraTransparentInput::Coinbase { height, .. } => Some(BlockHeight::new(height.0)),
        ZebraTransparentInput::PrevOut { .. } => None,
    }
}

/// Returns the miner data of a coinbase transaction: the coinbase bundle's
/// coinbase data for version 7, otherwise the coinbase script after its
/// encoded height.
pub(super) fn coinbase_miner_data(transaction: &Nu8Transaction) -> Option<Vec<u8>> {
    let inner = transaction.inner();
    if let Some(bundle) = inner.coinbase_bundle() {
        return Some(bundle.coinbase_data().to_vec());
    }
    legacy_coinbase_input(inner)
        .ok()
        .flatten()?
        .miner_data()
        .cloned()
}

/// Reads the coinbase input of a version 5 or 6 coinbase transaction through
/// `zebra-chain`'s input parser, which owns the coinbase height encoding.
///
/// Returns `None` for a transaction that is not a coinbase transaction, and
/// refuses a coinbase input script that does not encode a block height.
fn legacy_coinbase_input(
    transaction: &Nu8LibraryTransaction,
) -> Result<Option<ZebraTransparentInput>, DecodeError> {
    if !is_nu8_coinbase(transaction) {
        return Ok(None);
    }
    let Some(input) = transaction
        .transparent_bundle()
        .and_then(|bundle| bundle.vin().first())
    else {
        return Ok(None);
    };
    let malformed = |reason: String| DecodeError::Malformed {
        reason: format!("coinbase input does not encode a block height: {reason}"),
    };
    let mut input_bytes = Vec::new();
    write_txin(&mut input_bytes, input).map_err(|error| malformed(error.to_string()))?;
    ZebraTransparentInput::zcash_deserialize(input_bytes.as_slice())
        .map(Some)
        .map_err(|error| malformed(error.to_string()))
}

/// Bytes of a transparent input's previous output and sequence number: a
/// 32-byte transaction ID, a 4-byte output index, and a 4-byte `nSequence`.
const OUTPOINT_AND_SEQUENCE_SIZE: usize = 32 + 4 + 4;

/// Bytes of a transparent output's value.
const OUTPUT_VALUE_SIZE: usize = 8;

/// The ZIP 317 sizes of a transaction's transparent inputs and outputs, in
/// bytes, saturating at `u32::MAX`.
///
/// A legacy input counts its previous output, `compactSize`-prefixed
/// `scriptSig`, and sequence number, and a legacy output its value and
/// `compactSize`-prefixed `scriptPubKey`, as in a version 5 transaction. A
/// post-quantum input also counts the 2-byte `sighashInfo` of its
/// authorizing data, and a post-quantum output is a fixed 42 bytes, matching
/// `zcash_primitives`'s ZIP 317 fee rule.
fn transparent_sizes(transaction: &Nu8LibraryTransaction) -> (u32, u32) {
    let Some(bundle) = transaction.transparent_bundle() else {
        return (0, 0);
    };
    let legacy_inputs: usize = bundle
        .vin()
        .iter()
        .map(|input| OUTPOINT_AND_SEQUENCE_SIZE + script_serialized_size(input.script_sig()))
        .sum();
    let post_quantum_inputs: usize = bundle
        .pq_inputs()
        .iter()
        .map(|input| {
            OUTPOINT_AND_SEQUENCE_SIZE
                + SIGHASH_INFO_V0_SIZE
                + script_serialized_size(input.script_sig())
        })
        .sum();
    let legacy_outputs: usize = bundle
        .vout()
        .iter()
        .map(|output| OUTPUT_VALUE_SIZE + script_serialized_size(output.script_pubkey()))
        .sum();
    let post_quantum_outputs = bundle
        .pq_outputs()
        .len()
        .saturating_mul(POST_QUANTUM_OUTPUT_SIZE);
    let size = |legacy: usize, post_quantum: usize| {
        u32::try_from(legacy.saturating_add(post_quantum)).unwrap_or(u32::MAX)
    };
    (
        size(legacy_inputs, post_quantum_inputs),
        size(legacy_outputs, post_quantum_outputs),
    )
}

pub(super) fn component_counts(transaction: &Nu8Transaction) -> TransactionComponentCounts {
    let transaction = transaction.inner();
    let count = |len: usize| u32::try_from(len).unwrap_or(u32::MAX);
    let (legacy_inputs, legacy_outputs, pq_inputs, pq_outputs) = transaction
        .transparent_bundle()
        .map_or((0, 0, 0, 0), |bundle| {
            (
                bundle.vin().len(),
                bundle.vout().len(),
                bundle.pq_inputs().len(),
                bundle.pq_outputs().len(),
            )
        });
    let (transparent_input_size_bytes, transparent_output_size_bytes) =
        transparent_sizes(transaction);
    let (sapling_spends, sapling_outputs) = transaction.sapling_bundle().map_or((0, 0), |bundle| {
        (
            bundle.shielded_spends().len(),
            bundle.shielded_outputs().len(),
        )
    });
    TransactionComponentCounts {
        transparent_input_count: count(legacy_inputs.saturating_add(pq_inputs)),
        transparent_output_count: count(legacy_outputs.saturating_add(pq_outputs)),
        sapling_spend_count: count(sapling_spends),
        sapling_output_count: count(sapling_outputs),
        orchard_action_count: count(
            transaction
                .orchard_bundle()
                .map_or(0, |bundle| bundle.actions().len()),
        ),
        ironwood_action_count: count(
            transaction
                .ironwood_bundle()
                .map_or(0, |bundle| bundle.actions().len()),
        ),
        sprout_joinsplit_count: count(
            transaction
                .sprout_bundle()
                .map_or(0, |bundle| bundle.joinsplits.len()),
        ),
        transparent_input_size_bytes,
        transparent_output_size_bytes,
    }
}

pub(super) fn public_facts(
    transaction: &Nu8Transaction,
    serialized_size_bytes: usize,
) -> Result<TransactionPublicFacts, DecodeError> {
    let version = version(transaction);
    let counts = component_counts(transaction);
    let is_coinbase = is_coinbase(transaction);
    let transaction_id = transaction_id(transaction);
    let auth_digest = auth_digest(transaction).ok_or_else(|| DecodeError::Malformed {
        reason: "witnessed transaction has no 32-byte auth digest".to_owned(),
    })?;
    let mut wtxid_bytes = [0u8; 64];
    wtxid_bytes[..32].copy_from_slice(&transaction_id.as_bytes());
    wtxid_bytes[32..].copy_from_slice(&auth_digest.as_bytes());
    let explicit_fee_zat = stated_fee_zat(transaction)?;
    let zip233_amount_zat = zip233_amount_zat(transaction);
    let inner = transaction.inner();
    Ok(TransactionPublicFacts {
        transaction_id,
        auth_digest: Some(auth_digest),
        wtxid: Some(Wtxid::from_bytes(wtxid_bytes)),
        version,
        consensus_branch_id: Some(ConsensusBranchId::new(u32::from(
            inner.consensus_branch_id(),
        ))),
        lock_time: lock_time(inner),
        expiry_height: match u32::from(inner.expiry_height()) {
            0 => None,
            height => Some(BlockHeight::new(height)),
        },
        size_bytes: u32::try_from(serialized_size_bytes).unwrap_or(u32::MAX),
        counts,
        orchard_value_balance_zat: inner
            .orchard_bundle()
            .map(|bundle| i64::from(*bundle.value_balance())),
        orchard_anchor: inner
            .orchard_bundle()
            .map(|bundle| bundle.anchor().to_bytes()),
        ironwood_value_balance_zat: inner
            .ironwood_bundle()
            .map(|bundle| i64::from(*bundle.value_balance())),
        privacy_shape: classify_privacy_shape(counts, is_coinbase, version),
        is_coinbase,
        unsupported_sections: Vec::new(),
        explicit_fee_zat,
        zip233_amount_zat,
    })
}

/// Returns the fee a version 7 transaction that is not a coinbase states, and
/// `None` for any other transaction.
///
/// An absent fee bundle delta in a non-coinbase version 7 transaction states
/// a zero-zatoshi fee, because ZIP 248 omits zero entries from
/// `mValuePoolDeltas`.
pub(super) fn stated_fee_zat(transaction: &Nu8Transaction) -> Result<Option<u64>, DecodeError> {
    let inner = transaction.inner();
    if inner.version() != Nu8TransactionVersion::V7 || is_nu8_coinbase(inner) {
        return Ok(None);
    }
    let fee_delta = inner
        .value_pool_deltas()
        .value_delta(BundleType::FEE)
        .map_or(0_i64, i64::from);
    u64::try_from(-fee_delta)
        .map(Some)
        .map_err(|_| DecodeError::Malformed {
            reason: "version 7 fee bundle delta is not a fee".to_owned(),
        })
}

/// Returns the ZIP 233 NSM removal amount a version 7 transaction states in
/// its bundle type 6 value pool delta, or `None` when absent.
pub(super) fn zip233_amount_zat(transaction: &Nu8Transaction) -> Option<u64> {
    let inner = transaction.inner();
    if inner.version() != Nu8TransactionVersion::V7 {
        return None;
    }
    inner.value_pool_deltas().zip233_amount().map(u64::from)
}

/// Applies the lock-time rule `zebra-chain` applies: a zero lock time, or one
/// that every input's final sequence number disables, is no lock time.
fn lock_time(transaction: &Nu8LibraryTransaction) -> LockTime {
    let raw_lock_time = transaction.lock_time();
    let enabled = transaction.transparent_bundle().is_some_and(|bundle| {
        bundle
            .vin()
            .iter()
            .any(|input| input.sequence() != u32::MAX)
            || bundle
                .pq_inputs()
                .iter()
                .any(|input| input.sequence() != u32::MAX)
    });
    match raw_lock_time {
        0 => LockTime::Unlocked,
        _ if !enabled => LockTime::Unlocked,
        height if height < LOCK_TIME_THRESHOLD => LockTime::Height(BlockHeight::new(height)),
        seconds => LockTime::UnixSeconds(u64::from(seconds)),
    }
}

pub(super) fn public_fact_set(
    transaction: &Nu8Transaction,
    serialized_size_bytes: usize,
) -> Result<TransactionPublicFactSet, DecodeError> {
    let public_facts = public_facts(transaction, serialized_size_bytes)?;
    let inner = transaction.inner();
    let intrinsic_value_balances = TransactionIntrinsicValueBalances::new(
        0,
        i64::from(inner.sapling_value_balance()),
        inner
            .orchard_bundle()
            .map_or(0, |bundle| i64::from(*bundle.value_balance())),
        inner
            .ironwood_bundle()
            .map_or(0, |bundle| i64::from(*bundle.value_balance())),
    );
    let lockbox_deposits = inner.coinbase_bundle().map_or(Ok(Vec::new()), |bundle| {
        bundle
            .lockbox_deposits()
            .iter()
            .map(|&(lockbox_id, amount)| {
                let lockbox_id = u32::try_from(lockbox_id.to_u64()).map_err(|_| {
                    DecodeError::ComponentIndexOverflow {
                        component: "lockbox id",
                    }
                })?;
                Ok(LockboxDeposit::new(lockbox_id, u64::from(amount)))
            })
            .collect::<Result<Vec<_>, DecodeError>>()
    })?;
    Ok(TransactionPublicFactSet {
        public_facts,
        intrinsic_value_balances,
        transparent_inputs: transparent_inputs(inner)?,
        transparent_outputs: transparent_outputs(inner)?,
        post_quantum_inputs: post_quantum_inputs(inner)?,
        lockbox_deposits,
    })
}

fn component_index(position: usize, component: &'static str) -> Result<u32, DecodeError> {
    u32::try_from(position).map_err(|_| DecodeError::ComponentIndexOverflow { component })
}

fn transparent_inputs(
    transaction: &Nu8LibraryTransaction,
) -> Result<Vec<TransparentInputFact>, DecodeError> {
    let Some(bundle) = transaction.transparent_bundle() else {
        return Ok(Vec::new());
    };
    let mut inputs = Vec::new();
    for (position, input) in bundle.vin().iter().enumerate() {
        let input_index = component_index(position, "transparent input")?;
        let prevout = input.prevout();
        if is_null_outpoint(prevout.hash(), prevout.n()) {
            continue;
        }
        inputs.push(TransparentInputFact::new(
            input_index,
            TransparentOutPoint::new(TransactionId::from_bytes(*prevout.hash()), prevout.n()),
        ));
    }
    Ok(inputs)
}

/// Returns the post-quantum outputs in order, before they take their
/// outpoint indexes, and the outpoints the post-quantum inputs spend.
pub(super) fn post_quantum_transparent_facts(
    transaction: &Nu8Transaction,
) -> PostQuantumTransparentFacts {
    let Some(bundle) = transaction.inner().transparent_bundle() else {
        return PostQuantumTransparentFacts::default();
    };
    PostQuantumTransparentFacts {
        outputs: bundle
            .pq_outputs()
            .iter()
            .map(|output| PostQuantumOutput {
                value_zat: u64::from(output.value()),
                format: POST_QUANTUM_FORMAT_0,
                scheme: output.scheme().to_byte(),
                commitment: *output.commitment().as_bytes(),
            })
            .collect(),
        spent_outpoints: bundle
            .pq_inputs()
            .iter()
            .map(|input| {
                let prevout = input.prevout();
                TransparentOutPoint::new(TransactionId::from_bytes(*prevout.hash()), prevout.n())
            })
            .collect(),
    }
}

/// Returns the outpoints the post-quantum inputs spend, each numbered by its
/// position among them.
fn post_quantum_inputs(
    transaction: &Nu8LibraryTransaction,
) -> Result<Vec<TransparentInputFact>, DecodeError> {
    let Some(bundle) = transaction.transparent_bundle() else {
        return Ok(Vec::new());
    };
    bundle
        .pq_inputs()
        .iter()
        .enumerate()
        .map(|(position, input)| {
            let prevout = input.prevout();
            Ok(TransparentInputFact::new(
                component_index(position, "post-quantum input")?,
                TransparentOutPoint::new(TransactionId::from_bytes(*prevout.hash()), prevout.n()),
            ))
        })
        .collect()
}

/// Returns the legacy outputs, then the post-quantum outputs, which take the
/// output indexes after the `n` legacy outputs: post-quantum output `j` has
/// index `n + j`.
fn transparent_outputs(
    transaction: &Nu8LibraryTransaction,
) -> Result<Vec<TransparentOutputFact>, DecodeError> {
    let Some(bundle) = transaction.transparent_bundle() else {
        return Ok(Vec::new());
    };
    let mut outputs = Vec::new();
    for (position, output) in bundle.vout().iter().enumerate() {
        outputs.push(TransparentOutputFact::script(
            component_index(position, "transparent output")?,
            u64::from(output.value()),
            output.script_pubkey().0.0.clone(),
        ));
    }
    for (position, output) in bundle.pq_outputs().iter().enumerate() {
        let output_index =
            bundle
                .pq_output_index(position)
                .ok_or(DecodeError::ComponentIndexOverflow {
                    component: "post-quantum output",
                })?;
        let post_quantum = PostQuantumOutput {
            value_zat: u64::from(output.value()),
            format: POST_QUANTUM_FORMAT_0,
            scheme: output.scheme().to_byte(),
            commitment: *output.commitment().as_bytes(),
        };
        outputs.push(TransparentOutputFact {
            output_index,
            value_zat: post_quantum.value_zat,
            lock: post_quantum.lock(),
        });
    }
    Ok(outputs)
}

fn is_null_outpoint(hash: &[u8; 32], output_index: u32) -> bool {
    hash == &[0; 32] && output_index == u32::MAX
}

/// Reads the compact actions of an Orchard or Ironwood bundle, which share
/// one library type that this crate does not name.
macro_rules! compact_actions {
    ($bundle:expr) => {
        $bundle
            .into_iter()
            .flat_map(|bundle| bundle.actions().iter())
            .map(|action| {
                let encrypted_note = action.encrypted_note();
                Ok(CompactShieldedAction {
                    nullifier: action.nullifier().to_bytes(),
                    commitment: action.cmx().to_bytes(),
                    ephemeral_key: encrypted_note.epk_bytes,
                    ciphertext: compact_note_ciphertext_prefix(
                        encrypted_note.enc_ciphertext.as_ref(),
                    )?,
                })
            })
            .collect::<Result<Vec<_>, DecodeError>>()
    };
}

/// Reads the wallet scan data. Post-quantum inputs and outputs are left out:
/// the compact format carries transparent outputs as scripts, and a
/// post-quantum output has none.
pub(super) fn compact_transaction_data(
    transaction: &Nu8Transaction,
) -> Result<CompactTransactionData, DecodeError> {
    let transaction = transaction.inner();
    let (sapling_spends, sapling_outputs) = match transaction.sapling_bundle() {
        Some(bundle) => (
            bundle
                .shielded_spends()
                .iter()
                .map(|spend| CompactSaplingSpend {
                    nullifier: spend.nullifier().0,
                })
                .collect(),
            bundle
                .shielded_outputs()
                .iter()
                .map(|output| {
                    Ok(CompactSaplingOutput {
                        commitment: output.cmu().to_bytes(),
                        ephemeral_key: output.ephemeral_key().0,
                        ciphertext: compact_note_ciphertext_prefix(output.enc_ciphertext())?,
                    })
                })
                .collect::<Result<_, DecodeError>>()?,
        ),
        None => (Vec::new(), Vec::new()),
    };
    let transparent = transaction.transparent_bundle();
    Ok(CompactTransactionData {
        fee_zat: None,
        sapling_spends,
        sapling_outputs,
        orchard_actions: compact_actions!(transaction.orchard_bundle())?,
        ironwood_actions: compact_actions!(transaction.ironwood_bundle())?,
        transparent_inputs: transparent
            .into_iter()
            .flat_map(|bundle| bundle.vin().iter())
            .filter(|input| !is_null_outpoint(input.prevout().hash(), input.prevout().n()))
            .map(|input| CompactTransparentInput {
                previous_transaction_id: TransactionId::from_bytes(*input.prevout().hash()),
                previous_output_index: input.prevout().n(),
            })
            .collect(),
        transparent_outputs: transparent
            .into_iter()
            .flat_map(|bundle| bundle.vout().iter())
            .map(|output| CompactTransparentOutput {
                value_zat: u64::from(output.value()),
                script_pub_key: output.script_pubkey().0.0.clone(),
            })
            .collect(),
    })
}

#[cfg(test)]
#[path = "nu8_tests.rs"]
mod tests;
