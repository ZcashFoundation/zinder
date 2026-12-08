//! The Zakura backend: transactions that `zebra-chain` cannot name.
//!
//! [`backend_for`] applies the selection rule the module documentation of
//! [`decode`](super) states. Every function here reads a Zakura library
//! transaction and answers with `zinder-core` values.

use std::{
    io::{Cursor, Read},
    sync::Arc,
};

use zakura_primitives::transaction::{
    Transaction as ZakuraLibraryTransaction, TxVersion as ZakuraTransactionVersion,
    v7::{
        BundleId, BundleType, BundleVariant, Envelope, PQ_FORMAT_0, PqTxOut, SIGHASH_INFO_V0,
        pq_parameters,
    },
};
use zakura_protocol::{
    consensus::BranchId as ZakuraBranchId,
    constants::{V3_TX_VERSION, V4_TX_VERSION, V5_TX_VERSION, V6_TX_VERSION, V7_TX_VERSION},
    encoding::CompactSize,
};
use zcash_protocol::consensus::BranchId as LibrustzcashBranchId;
use zebra_chain::{
    block::MAX_BLOCK_BYTES, serialization::ZcashDeserialize as _,
    transaction::MIN_TRANSPARENT_TX_SIZE, transparent::Input as ZebraTransparentInput,
};
use zinder_core::{
    AuthDigest, BlockHeight, CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction,
    CompactTransactionData, CompactTransparentInput, CompactTransparentOutput, ConsensusBranchId,
    LockTime, LockboxDeposit, PostQuantumOutput, PostQuantumTransparentFacts,
    TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
    TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentLockHash,
    TransparentOutPoint, TransparentOutputFact, Wtxid, classify_privacy_shape,
};

use super::{
    DecodeError,
    error::read_u32_le,
    transaction::{TransactionPublicFactSet, compact_note_ciphertext_prefix},
};

/// A transaction the Zakura library decoded.
pub(super) type ZakuraTransaction = ZakuraLibraryTransaction;

/// Version group ID of a version 7 transaction.
///
/// ZIP 248 leaves it a placeholder. This is `V7_VERSION_GROUP_ID` in
/// `crates/zcash_protocol/src/constants.rs` of Zakura Common
/// (`zakura-core/common`) at commit
/// `f5805b7c12ed3b83f3a758103091cefb2eb5fe82`, from which the published
/// `zakura-protocol` 7.0.0-alpha.5 was built.
pub(super) const V7_VERSION_GROUP_ID: u32 = zakura_protocol::constants::V7_VERSION_GROUP_ID;

/// Header field of an overwintered version 7 transaction.
pub(super) const V7_HEADER: u32 = 0x8000_0007;

/// The newest transaction version this build decodes: the newest the Zakura
/// library names, which no `zebra-chain` version exceeds.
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

/// The library that decodes one transaction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Backend {
    /// `zebra-chain`, for every transaction it can name.
    Zebra,
    /// Zakura's library, for version 7 and for versions 5 and 6 under a
    /// consensus branch only it knows.
    Zakura,
}

/// Chooses the library for the transaction at the start of `bytes` from its
/// header alone.
pub(super) fn backend_for(bytes: &[u8]) -> Backend {
    let Some(header) = read_u32_le(bytes, 0) else {
        return Backend::Zebra;
    };
    let overwintered = header >> 31 == 1;
    match (overwintered, header & 0x7FFF_FFFF) {
        (true, 7) => Backend::Zakura,
        (true, 5 | 6) => match read_u32_le(bytes, 8) {
            Some(branch_id)
                if LibrustzcashBranchId::try_from(branch_id).is_err()
                    && ZakuraBranchId::try_from(branch_id).is_ok() =>
            {
                Backend::Zakura
            }
            Some(_) | None => Backend::Zebra,
        },
        _ => Backend::Zebra,
    }
}

/// Returns the fewest bytes a valid transaction of `transaction`'s version
/// occupies, which bounds how many transactions a block's bytes can hold.
pub(super) fn minimum_transaction_size(transaction: &ZakuraTransaction) -> u64 {
    match transaction.version() {
        ZakuraTransactionVersion::V7 => MIN_V7_TRANSACTION_SIZE,
        ZakuraTransactionVersion::Sprout(_)
        | ZakuraTransactionVersion::V3
        | ZakuraTransactionVersion::V4
        | ZakuraTransactionVersion::V5
        | ZakuraTransactionVersion::V6 => MIN_TRANSPARENT_TX_SIZE,
    }
}

/// Returns whether the Zakura library knows consensus branch `branch_id`.
pub(super) fn knows_consensus_branch(branch_id: u32) -> bool {
    ZakuraBranchId::try_from(branch_id).is_ok()
}

/// Returns whether the Zakura library admits overwintered transactions of
/// `version` under consensus branch `branch_id`.
pub(super) fn admits_transaction_version(branch_id: u32, version: u32) -> bool {
    let Ok(branch) = ZakuraBranchId::try_from(branch_id) else {
        return false;
    };
    let version = match version {
        V3_TX_VERSION => ZakuraTransactionVersion::V3,
        V4_TX_VERSION => ZakuraTransactionVersion::V4,
        V5_TX_VERSION => ZakuraTransactionVersion::V5,
        V6_TX_VERSION => ZakuraTransactionVersion::V6,
        V7_TX_VERSION => ZakuraTransactionVersion::V7,
        _ => return false,
    };
    version.valid_in_branch(branch)
}

/// Decodes the transaction `reader` yields with the Zakura library.
///
/// `transaction_bytes` starts with the same transaction and classifies a
/// refusal. Like `zebra-chain`'s parser, every read of either stops at
/// `MAX_BLOCK_BYTES`, and a transaction that breaks a rule it can decide
/// alone is refused: [`check_transaction_rules`] lists them.
pub(super) fn read_transaction(
    reader: impl Read,
    transaction_bytes: &[u8],
) -> Result<Arc<ZakuraTransaction>, DecodeError> {
    // The branch argument applies only to versions before 5, which the
    // selection rule never routes here.
    let transaction = ZakuraTransaction::read(reader.take(MAX_BLOCK_BYTES), ZakuraBranchId::Nu8)
        .map_err(|error| refusal(transaction_bytes, error.to_string()))?;
    check_transaction_rules(&transaction)?;
    Ok(Arc::new(transaction))
}

/// Refuses a transaction that breaks a rule it decides by itself.
///
/// A version 7 transaction must pass the library's ZIP 248 transaction
/// rules, which include that no legacy or post-quantum input spends the null
/// outpoint. A version 5 or 6 transaction gets the checks `zebra-chain`'s
/// parser applies to its inputs: only a coinbase transaction spends the null
/// outpoint, and its input script must encode a block height.
fn check_transaction_rules(transaction: &ZakuraTransaction) -> Result<(), DecodeError> {
    transaction
        .check_v7_transaction_rules()
        .map_err(|error| DecodeError::Malformed {
            reason: format!("version 7 transaction breaks a ZIP 248 rule: {error}"),
        })?;
    let Some(bundle) = transaction.transparent_bundle() else {
        return Ok(());
    };
    let spends_null_outpoint = bundle.vin.iter().any(|input| {
        let prevout = input.prevout();
        is_null_outpoint(prevout.hash(), prevout.n())
    });
    if !spends_null_outpoint {
        return Ok(());
    }
    if !bundle.is_coinbase() {
        return Err(DecodeError::null_outpoint_spend());
    }
    legacy_coinbase_input(transaction).map(|_| ())
}

/// Classifies the Zakura library's refusal of `transaction_bytes`.
///
/// A header other than version 7 under its version group gets the
/// classification a `zebra-chain` refusal gets. A version 7 transaction is
/// parsed again as a bare ZIP 248 envelope, which keeps every bundle opaque,
/// so a bundle type or variant this build does not decode, or a post-quantum
/// output format and scheme pair it does not define, is named rather than
/// reported as malformed bytes. The envelope parser has no size limit of its
/// own, so an envelope longer than `MAX_BLOCK_BYTES` is malformed.
fn refusal(transaction_bytes: &[u8], reason: String) -> DecodeError {
    if read_u32_le(transaction_bytes, 0) != Some(V7_HEADER)
        || read_u32_le(transaction_bytes, 4) != Some(V7_VERSION_GROUP_ID)
    {
        return DecodeError::from_transaction_refusal(transaction_bytes, reason);
    }
    let Ok(envelope) = Envelope::read(Cursor::new(transaction_bytes).take(MAX_BLOCK_BYTES)) else {
        return DecodeError::Malformed { reason };
    };
    let branch_id = envelope.header().consensus_branch_id;
    if ZakuraBranchId::try_from(branch_id).is_err() {
        return DecodeError::UnknownConsensusBranch { branch_id, reason };
    }
    let bundles = envelope
        .value_pool_deltas()
        .iter()
        .map(|delta| delta.bundle)
        .chain(envelope.effect_bundles().iter().map(|bundle| bundle.bundle))
        .chain(envelope.auth_bundles().iter().map(|bundle| bundle.bundle));
    for bundle in bundles {
        if let Some(error) = undecoded_bundle(bundle, &reason) {
            return error;
        }
    }
    match undefined_post_quantum_pair(envelope) {
        Some((format, scheme)) => DecodeError::UnsupportedPostQuantumScheme {
            format,
            scheme,
            reason,
        },
        None => DecodeError::Malformed { reason },
    }
}

/// Names the first post-quantum output pair this build does not define.
///
/// It returns that output's format and scheme only when the transaction
/// decodes once every such pair is replaced by a defined one. Bytes that stay
/// refused after the replacement are at fault themselves, so they return
/// `None`.
fn undefined_post_quantum_pair(envelope: Envelope) -> Option<(u8, u8)> {
    let defined_scheme =
        (0..=u8::MAX).find(|scheme| pq_parameters(PQ_FORMAT_0, *scheme).is_some())?;
    let (header, deltas, mut effects, auths) = envelope.into_parts();
    let transparent = effects
        .iter_mut()
        .find(|bundle| bundle.bundle == BundleId::TRANSPARENT)?;
    let mut first_undefined = None;
    for offset in post_quantum_pair_offsets(&transparent.data)? {
        let pair = transparent.data.get_mut(offset..offset.checked_add(2)?)?;
        if let [format, scheme] = pair
            && pq_parameters(*format, *scheme).is_none()
        {
            first_undefined.get_or_insert((*format, *scheme));
            pair.copy_from_slice(&[PQ_FORMAT_0, defined_scheme]);
        }
    }
    let undefined = first_undefined?;
    let mut defined = Vec::new();
    Envelope::new(header, deltas, effects, auths)
        .ok()?
        .write(&mut defined)
        .ok()?;
    let transaction = ZakuraTransaction::read(
        Cursor::new(&defined).take(MAX_BLOCK_BYTES),
        ZakuraBranchId::Nu8,
    )
    .ok()?;
    check_transaction_rules(&transaction).ok()?;
    Some(undefined)
}

/// Returns where each post-quantum output's format byte sits in the
/// effecting data of a version 7 transparent bundle, or `None` when the
/// data ends before the post-quantum output list does.
///
/// The data lists the legacy inputs (a 36-byte outpoint and a 4-byte
/// sequence each), the legacy outputs (an 8-byte value and a
/// `compactSize`-prefixed script each), the post-quantum inputs (40 bytes
/// each), and the post-quantum outputs (an 8-byte value, the format, the
/// scheme, and a 32-byte commitment each), every list after a
/// `compactSize` count.
fn post_quantum_pair_offsets(payload: &[u8]) -> Option<Vec<usize>> {
    const INPUT_BYTES: u64 = 40;
    const VALUE_BYTES: u64 = 8;
    const POST_QUANTUM_OUTPUT_BYTES: u64 = 42;
    let mut reader = Cursor::new(payload);
    let skip = |reader: &mut Cursor<&[u8]>, byte_count: u64| {
        let end = reader.position().checked_add(byte_count)?;
        (end <= u64::try_from(payload.len()).ok()?).then(|| reader.set_position(end))
    };
    let legacy_inputs = CompactSize::read(&mut reader).ok()?;
    skip(&mut reader, legacy_inputs.checked_mul(INPUT_BYTES)?)?;
    for _ in 0..CompactSize::read(&mut reader).ok()? {
        skip(&mut reader, VALUE_BYTES)?;
        let script_bytes = CompactSize::read(&mut reader).ok()?;
        skip(&mut reader, script_bytes)?;
    }
    let post_quantum_inputs = CompactSize::read(&mut reader).ok()?;
    skip(&mut reader, post_quantum_inputs.checked_mul(INPUT_BYTES)?)?;
    let post_quantum_outputs = CompactSize::read(&mut reader).ok()?;
    let mut offsets = Vec::new();
    for _ in 0..post_quantum_outputs {
        let output_start = reader.position();
        skip(&mut reader, POST_QUANTUM_OUTPUT_BYTES)?;
        offsets.push(usize::try_from(output_start.checked_add(VALUE_BYTES)?).ok()?);
    }
    Some(offsets)
}

/// Names a bundle this build does not decode, or returns `None` for one it
/// decodes.
fn undecoded_bundle(bundle: BundleId, reason: &str) -> Option<DecodeError> {
    let bundle_type = bundle.bundle_type.id();
    let variant_zero = BundleId::new(bundle.bundle_type, BundleVariant::V0);
    if variant_zero.registration().is_none() || bundle.bundle_type == BundleType::NSM {
        return Some(DecodeError::UnsupportedBundleType {
            bundle_type,
            reason: reason.to_owned(),
        });
    }
    (bundle.variant != BundleVariant::V0).then(|| DecodeError::UnsupportedBundleVariant {
        bundle_type,
        variant: bundle.variant.id(),
        reason: reason.to_owned(),
    })
}

pub(super) fn transaction_id(transaction: &ZakuraTransaction) -> TransactionId {
    TransactionId::from_bytes(*transaction.txid().as_ref())
}

pub(super) fn auth_digest(transaction: &ZakuraTransaction) -> Option<AuthDigest> {
    let digest = transaction.auth_commitment();
    <[u8; 32]>::try_from(digest.as_bytes())
        .ok()
        .map(AuthDigest::from_bytes)
}

pub(super) fn version(transaction: &ZakuraTransaction) -> TransactionVersion {
    match transaction.version() {
        ZakuraTransactionVersion::Sprout(1) => TransactionVersion::V1,
        ZakuraTransactionVersion::Sprout(2) => TransactionVersion::V2,
        ZakuraTransactionVersion::Sprout(effective_version) => TransactionVersion::Unsupported {
            effective_version,
            version_group_id: None,
        },
        ZakuraTransactionVersion::V3 => TransactionVersion::V3,
        ZakuraTransactionVersion::V4 => TransactionVersion::V4,
        ZakuraTransactionVersion::V5 => TransactionVersion::V5,
        ZakuraTransactionVersion::V6 => TransactionVersion::V6,
        ZakuraTransactionVersion::V7 => TransactionVersion::V7,
    }
}

pub(super) fn is_coinbase(transaction: &ZakuraTransaction) -> bool {
    transaction.is_coinbase()
}

pub(super) fn has_transparent_inputs(transaction: &ZakuraTransaction) -> bool {
    transaction.coinbase_bundle().is_some()
        || transaction
            .transparent_bundle()
            .is_some_and(|bundle| !bundle.vin.is_empty())
        || transaction
            .pq_parts()
            .is_some_and(|parts| !parts.inputs().is_empty())
}

/// Returns the height a coinbase transaction states: the coinbase bundle's
/// block height for version 7, otherwise the height its coinbase input
/// script encodes.
///
/// Decoding refused a coinbase input script that encodes no height, so
/// `None` means the transaction is not a coinbase transaction.
pub(super) fn coinbase_height(transaction: &ZakuraTransaction) -> Option<BlockHeight> {
    if let Some(bundle) = transaction.coinbase_bundle() {
        return Some(BlockHeight::new(u32::from(bundle.block_height())));
    }
    match legacy_coinbase_input(transaction).ok().flatten()? {
        ZebraTransparentInput::Coinbase { height, .. } => Some(BlockHeight::new(height.0)),
        ZebraTransparentInput::PrevOut { .. } => None,
    }
}

/// Returns the miner data of a coinbase transaction: the coinbase bundle's
/// coinbase data for version 7, otherwise the coinbase script after its
/// encoded height.
pub(super) fn coinbase_miner_data(transaction: &ZakuraTransaction) -> Option<Vec<u8>> {
    if let Some(bundle) = transaction.coinbase_bundle() {
        return Some(bundle.coinbase_data().to_vec());
    }
    legacy_coinbase_input(transaction)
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
    transaction: &ZakuraTransaction,
) -> Result<Option<ZebraTransparentInput>, DecodeError> {
    let Some(input) = transaction
        .transparent_bundle()
        .filter(|bundle| bundle.is_coinbase())
        .and_then(|bundle| bundle.vin.first())
    else {
        return Ok(None);
    };
    let malformed = |reason: String| DecodeError::Malformed {
        reason: format!("coinbase input does not encode a block height: {reason}"),
    };
    let mut input_bytes = Vec::new();
    input
        .write(&mut input_bytes)
        .map_err(|error| malformed(error.to_string()))?;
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
/// authorizing data, and a post-quantum output is a fixed 42 bytes. Zakura's
/// transaction builder counts each part the same way when it computes the
/// ZIP 317 fee.
fn transparent_sizes(transaction: &ZakuraTransaction) -> (u32, u32) {
    let legacy = transaction.transparent_bundle();
    let post_quantum = transaction.pq_parts();
    let legacy_inputs = legacy.map_or(0, |bundle| {
        bundle
            .vin
            .iter()
            .map(|input| OUTPOINT_AND_SEQUENCE_SIZE + input.script_sig().serialized_size())
            .sum()
    });
    let post_quantum_inputs = post_quantum.map_or(0, |parts| {
        parts
            .inputs()
            .iter()
            .map(|input| {
                OUTPOINT_AND_SEQUENCE_SIZE
                    + SIGHASH_INFO_V0.len()
                    + input.script_sig().serialized_size()
            })
            .sum()
    });
    let legacy_outputs = legacy.map_or(0, |bundle| {
        bundle
            .vout
            .iter()
            .map(|output| OUTPUT_VALUE_SIZE + output.script_pubkey().serialized_size())
            .sum()
    });
    let post_quantum_outputs = post_quantum.map_or(0, |parts| {
        parts
            .outputs()
            .len()
            .saturating_mul(PqTxOut::SERIALIZED_SIZE)
    });
    let size = |legacy: usize, post_quantum: usize| {
        u32::try_from(legacy.saturating_add(post_quantum)).unwrap_or(u32::MAX)
    };
    (
        size(legacy_inputs, post_quantum_inputs),
        size(legacy_outputs, post_quantum_outputs),
    )
}

pub(super) fn component_counts(transaction: &ZakuraTransaction) -> TransactionComponentCounts {
    let count = |len: usize| u32::try_from(len).unwrap_or(u32::MAX);
    let (legacy_inputs, legacy_outputs) = transaction
        .transparent_bundle()
        .map_or((0, 0), |bundle| (bundle.vin.len(), bundle.vout.len()));
    let (pq_inputs, pq_outputs) = transaction.pq_parts().map_or((0, 0), |parts| {
        (parts.inputs().len(), parts.outputs().len())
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
    transaction: &ZakuraTransaction,
    serialized_size_bytes: usize,
) -> Result<TransactionPublicFacts, DecodeError> {
    let version = version(transaction);
    let counts = component_counts(transaction);
    let is_coinbase = transaction.is_coinbase();
    let transaction_id = transaction_id(transaction);
    let auth_digest = auth_digest(transaction).ok_or_else(|| DecodeError::Malformed {
        reason: "witnessed transaction has no 32-byte auth digest".to_owned(),
    })?;
    let mut wtxid_bytes = [0u8; 64];
    wtxid_bytes[..32].copy_from_slice(&transaction_id.as_bytes());
    wtxid_bytes[32..].copy_from_slice(&auth_digest.as_bytes());
    let explicit_fee_zat = stated_fee_zat(transaction)?;
    Ok(TransactionPublicFacts {
        transaction_id,
        auth_digest: Some(auth_digest),
        wtxid: Some(Wtxid::from_bytes(wtxid_bytes)),
        version,
        consensus_branch_id: Some(ConsensusBranchId::new(u32::from(
            transaction.consensus_branch_id(),
        ))),
        lock_time: lock_time(transaction),
        expiry_height: match u32::from(transaction.expiry_height()) {
            0 => None,
            height => Some(BlockHeight::new(height)),
        },
        size_bytes: u32::try_from(serialized_size_bytes).unwrap_or(u32::MAX),
        counts,
        orchard_value_balance_zat: transaction
            .orchard_bundle()
            .map(|bundle| i64::from(*bundle.value_balance())),
        orchard_anchor: transaction
            .orchard_bundle()
            .map(|bundle| bundle.anchor().to_bytes()),
        ironwood_value_balance_zat: transaction
            .ironwood_bundle()
            .map(|bundle| i64::from(*bundle.value_balance())),
        privacy_shape: classify_privacy_shape(counts, is_coinbase, version),
        is_coinbase,
        unsupported_sections: Vec::new(),
        explicit_fee_zat,
    })
}

/// Returns the fee a version 7 transaction that is not a coinbase states, and
/// `None` for any other transaction.
pub(super) fn stated_fee_zat(transaction: &ZakuraTransaction) -> Result<Option<u64>, DecodeError> {
    match transaction.v7_fields() {
        Some(fields) if !transaction.is_coinbase() => {
            u64::try_from(-i64::from(fields.value_deltas.fee))
                .map(Some)
                .map_err(|_| DecodeError::Malformed {
                    reason: "version 7 fee bundle delta is not a fee".to_owned(),
                })
        }
        Some(_) | None => Ok(None),
    }
}

/// Applies the lock-time rule `zebra-chain` applies: a zero lock time, or one
/// that every input's final sequence number disables, is no lock time.
fn lock_time(transaction: &ZakuraTransaction) -> LockTime {
    let raw_lock_time = transaction.lock_time();
    let enabled = transaction
        .transparent_bundle()
        .is_some_and(|bundle| bundle.vin.iter().any(|input| input.sequence() != u32::MAX))
        || transaction.pq_parts().is_some_and(|parts| {
            parts
                .inputs()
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
    transaction: &ZakuraTransaction,
    serialized_size_bytes: usize,
) -> Result<TransactionPublicFactSet, DecodeError> {
    let public_facts = public_facts(transaction, serialized_size_bytes)?;
    let intrinsic_value_balances = TransactionIntrinsicValueBalances::new(
        0,
        i64::from(transaction.sapling_value_balance()),
        transaction
            .orchard_bundle()
            .map_or(0, |bundle| i64::from(*bundle.value_balance())),
        transaction
            .ironwood_bundle()
            .map_or(0, |bundle| i64::from(*bundle.value_balance())),
    );
    let lockbox_deposits = transaction
        .coinbase_bundle()
        .map_or_else(Vec::new, |bundle| {
            bundle
                .lockbox_deposits()
                .iter()
                .map(|deposit| {
                    LockboxDeposit::new(deposit.lockbox_id.id(), u64::from(deposit.value))
                })
                .collect()
        });
    Ok(TransactionPublicFactSet {
        public_facts,
        intrinsic_value_balances,
        transparent_inputs: transparent_inputs(transaction)?,
        transparent_outputs: transparent_outputs(transaction)?,
        post_quantum_inputs: post_quantum_inputs(transaction)?,
        lockbox_deposits,
    })
}

fn component_index(position: usize, component: &'static str) -> Result<u32, DecodeError> {
    u32::try_from(position).map_err(|_| DecodeError::ComponentIndexOverflow { component })
}

fn transparent_inputs(
    transaction: &ZakuraTransaction,
) -> Result<Vec<TransparentInputFact>, DecodeError> {
    let Some(bundle) = transaction.transparent_bundle() else {
        return Ok(Vec::new());
    };
    let mut inputs = Vec::new();
    for (position, input) in bundle.vin.iter().enumerate() {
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
    transaction: &ZakuraTransaction,
) -> PostQuantumTransparentFacts {
    let Some(parts) = transaction.pq_parts() else {
        return PostQuantumTransparentFacts::default();
    };
    PostQuantumTransparentFacts {
        outputs: parts
            .outputs()
            .iter()
            .map(|output| PostQuantumOutput {
                value_zat: u64::from(output.value()),
                format: output.format(),
                scheme: output.scheme(),
                commitment: *output.commitment(),
            })
            .collect(),
        spent_outpoints: parts
            .inputs()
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
    transaction: &ZakuraTransaction,
) -> Result<Vec<TransparentInputFact>, DecodeError> {
    let Some(parts) = transaction.pq_parts() else {
        return Ok(Vec::new());
    };
    parts
        .inputs()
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
    transaction: &ZakuraTransaction,
) -> Result<Vec<TransparentOutputFact>, DecodeError> {
    let legacy_outputs = transaction
        .transparent_bundle()
        .map_or(&[][..], |bundle| bundle.vout.as_slice());
    let mut outputs = Vec::new();
    for (position, output) in legacy_outputs.iter().enumerate() {
        let script_pub_key = output.script_pubkey().0.0.clone();
        let lock_hash = TransparentLockHash::of_script_pub_key(&script_pub_key);
        outputs.push(TransparentOutputFact::new(
            component_index(position, "transparent output")?,
            u64::from(output.value()),
            script_pub_key,
            lock_hash,
        ));
    }
    let pq_outputs = transaction
        .pq_parts()
        .map_or(&[][..], |parts| parts.outputs());
    for (position, output) in pq_outputs.iter().enumerate() {
        let output_index = legacy_outputs.len().checked_add(position).ok_or(
            DecodeError::ComponentIndexOverflow {
                component: "post-quantum output",
            },
        )?;
        outputs.push(TransparentOutputFact::post_quantum(
            component_index(output_index, "post-quantum output")?,
            u64::from(output.value()),
            output.format(),
            output.scheme(),
            *output.commitment(),
        ));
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
    transaction: &ZakuraTransaction,
) -> Result<CompactTransactionData, DecodeError> {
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
            .flat_map(|bundle| &bundle.vin)
            .filter(|input| !is_null_outpoint(input.prevout().hash(), input.prevout().n()))
            .map(|input| CompactTransparentInput {
                previous_transaction_id: TransactionId::from_bytes(*input.prevout().hash()),
                previous_output_index: input.prevout().n(),
            })
            .collect(),
        transparent_outputs: transparent
            .into_iter()
            .flat_map(|bundle| &bundle.vout)
            .map(|output| CompactTransparentOutput {
                value_zat: u64::from(output.value()),
                script_pub_key: output.script_pubkey().0.0.clone(),
            })
            .collect(),
    })
}

#[cfg(test)]
#[path = "zakura_tests.rs"]
mod tests;
