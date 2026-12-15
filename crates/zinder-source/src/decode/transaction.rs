//! Decoded transactions and the Zinder facts read from them.

use std::{fmt, io::Cursor, ops::Range, sync::Arc};

use zcash_primitives::transaction::{
    TxVersion as LibrustzcashTransactionVersion, components::transparent::script_serialized_size,
    zip248::BundleType,
};
use zcash_protocol::{constants::V7_TX_VERSION, value::Zatoshis};
use zcash_transparent::bundle::{Authorized, Bundle, OutPoint, TxIn, pq};
use zebra_chain::{
    block::MAX_BLOCK_BYTES,
    parameters::NetworkUpgrade as ZebraNetworkUpgrade,
    serialization::{ZcashDeserialize as _, ZcashSerialize as _},
    transaction::Transaction as ZebraTransaction,
    transparent::Input as ZebraTransparentInput,
};
use zinder_core::{
    ActionCountingRule, AuthDigest, BlockHeight, CompactSaplingOutput, CompactSaplingSpend,
    CompactShieldedAction, CompactTransactionData, CompactTransparentInput,
    CompactTransparentOutput, ConsensusBranchId, LockTime, LockboxDeposit,
    NetworkUpgradeActivations, PostQuantumOutput, PostQuantumTransparentFacts,
    TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
    TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentOutPoint,
    TransparentOutputFact, UnsupportedSection, Wtxid, classify_privacy_shape,
};

use super::{
    DecodeError,
    error::read_u32_le,
    v7_refusal::{V7_HEADER, classify_v7_refusal},
};

/// The newest transaction version this build decodes.
///
/// [`classify_transaction_version`] matches every library version
/// exhaustively, so a library release that names a newer version fails to
/// build until this follows it.
pub(super) const NEWEST_TRANSACTION_VERSION: u32 = V7_TX_VERSION;

/// Lock times below this value are block heights; the rest are Unix times.
const LOCK_TIME_THRESHOLD: u32 = 500_000_000;

/// Bytes of a transparent input's previous output and sequence number: a
/// 32-byte transaction ID, a 4-byte output index, and a 4-byte `nSequence`.
const OUTPOINT_AND_SEQUENCE_SIZE: usize = 32 + 4 + 4;

/// Bytes of a transparent output's value.
const OUTPUT_VALUE_SIZE: usize = 8;

/// Fixed wire size of ZIP 248 variant-0 transparent `sighashInfo`.
const SIGHASH_INFO_V0_SIZE: usize = 2;

type TransparentBundle = Bundle<Authorized, Zatoshis>;

/// Bytes of a note ciphertext that a compact output carries for wallet
/// trial decryption.
pub(super) const COMPACT_NOTE_CIPHERTEXT_PREFIX_LEN: usize = 52;

/// Complete public transaction facts read from one decoded transaction.
///
/// The scalar facts and ordered transparent rows share one decode so ingest,
/// mined explorer reads, and transient mempool reads cannot drift.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionPublicFactSet {
    /// Scalar transaction metadata and component counts.
    pub public_facts: TransactionPublicFacts,
    /// Signed shielded-pool balances intrinsic to the transaction bytes.
    pub intrinsic_value_balances: TransactionIntrinsicValueBalances,
    /// Ordered transparent inputs, excluding the coinbase sentinel.
    pub transparent_inputs: Vec<TransparentInputFact>,
    /// Ordered transparent outputs: the legacy outputs, then the
    /// post-quantum outputs of a version 7 transaction.
    pub transparent_outputs: Vec<TransparentOutputFact>,
    /// The outpoints a version 7 transaction's post-quantum inputs spend, in
    /// order. Each `input_index` is the input's position among the
    /// post-quantum inputs. The unlocking data is not a fact.
    pub post_quantum_inputs: Vec<TransparentInputFact>,
    /// The lockbox deposits of a version 7 coinbase transaction, in
    /// ascending lockbox order.
    pub lockbox_deposits: Vec<LockboxDeposit>,
}

/// One transaction the decoder accepted.
///
/// The value answers in Zinder types only. Each fact is read from the one
/// decode when asked for, so a caller that needs only the transaction ID
/// pays for nothing else.
#[derive(Clone)]
pub struct DecodedTransaction {
    transaction: Arc<ZebraTransaction>,
    byte_range: Range<usize>,
}

impl fmt::Debug for DecodedTransaction {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DecodedTransaction")
            .field("transaction_id", &self.transaction_id())
            .field("byte_range", &self.byte_range)
            .finish_non_exhaustive()
    }
}

/// Decodes exactly one serialized transaction.
///
/// # Errors
///
/// Returns [`DecodeError::TrailingBytes`] when bytes follow the transaction,
/// and the variant that names the failure when the bytes do not decode.
/// Bytes longer than `MAX_BLOCK_BYTES`, the most a block holds, are
/// [`DecodeError::Malformed`] even when they start with a newer protocol's
/// header.
pub fn decode_transaction(raw_transaction_bytes: &[u8]) -> Result<DecodedTransaction, DecodeError> {
    let transaction = decode_transaction_prefix(raw_transaction_bytes)
        .map_err(|error| error.for_input_of_length(raw_transaction_bytes.len()))?;
    let consumed_byte_count = transaction.serialized_size();
    if consumed_byte_count != raw_transaction_bytes.len() {
        return Err(DecodeError::TrailingBytes {
            consumed_byte_count,
            total_byte_count: raw_transaction_bytes.len(),
        });
    }
    Ok(transaction)
}

/// Decodes the transaction at the start of `bytes` and ignores any bytes
/// after it.
///
/// [`DecodedTransaction::serialized_size`] reports how many bytes the
/// transaction occupies. Use [`decode_transaction`] unless the caller must
/// accept what a node accepted, as a node's raw-transaction parser does not
/// refuse trailing bytes. Only the first `MAX_BLOCK_BYTES` are read, and a
/// refusal is classified from them alone.
///
/// # Errors
///
/// Returns the variant that names the failure when the bytes do not decode.
pub fn decode_transaction_prefix(bytes: &[u8]) -> Result<DecodedTransaction, DecodeError> {
    let readable_bytes = within_block_byte_limit(bytes);
    let mut cursor = Cursor::new(readable_bytes);
    let transaction = read_transaction(&mut cursor, readable_bytes)?;
    let consumed_byte_count = usize::try_from(cursor.position()).unwrap_or(usize::MAX);
    Ok(DecodedTransaction::new(transaction, 0..consumed_byte_count))
}

/// Returns the bytes a reader limited to `MAX_BLOCK_BYTES` reaches from the
/// start of `bytes`.
///
/// No transaction is longer than a block, so the decoder reads, allocates,
/// and classifies a refusal from these bytes alone.
pub(super) fn within_block_byte_limit(bytes: &[u8]) -> &[u8] {
    bytes
        .get(..usize::try_from(MAX_BLOCK_BYTES).unwrap_or(usize::MAX))
        .unwrap_or(bytes)
}

/// Decodes the transaction `reader` yields. `transaction_bytes` starts with
/// the same transaction and classifies a refusal; it holds only bytes
/// `reader` can reach.
///
/// `zebra-chain`'s parser leaves transaction-local rules to Zebra's verifier,
/// so two refusals happen here. A version 7 transaction must pass the ZIP 248
/// rules it decides by itself, such as the sign of its fee and the balance of
/// its value pool deltas. A transaction that is not a coinbase transaction
/// must not spend the null outpoint, which the parser reads as a coinbase
/// input; refusing it keeps every input of a decoded non-coinbase
/// transaction a spend.
pub(super) fn read_transaction(
    reader: impl std::io::Read,
    transaction_bytes: &[u8],
) -> Result<Arc<ZebraTransaction>, DecodeError> {
    let refusal = |reason: String| {
        if read_u32_le(transaction_bytes, 0) == Some(V7_HEADER) {
            classify_v7_refusal(transaction_bytes, reason)
        } else {
            DecodeError::from_transaction_refusal(transaction_bytes, reason)
        }
    };
    let transaction =
        ZebraTransaction::zcash_deserialize(reader).map_err(|error| refusal(error.to_string()))?;
    if transaction.tx_version() == LibrustzcashTransactionVersion::V7 {
        transaction
            .check_v7_consensus_rules()
            .map_err(|error| refusal(error.to_string()))?;
    }
    if !transaction.is_coinbase() && !transaction.is_valid_non_coinbase() {
        return Err(DecodeError::null_outpoint_spend());
    }
    Ok(Arc::new(transaction))
}

impl DecodedTransaction {
    pub(super) const fn new(transaction: Arc<ZebraTransaction>, byte_range: Range<usize>) -> Self {
        Self {
            transaction,
            byte_range,
        }
    }

    /// Returns the `zebra-chain` value.
    #[cfg(test)]
    pub(super) fn zebra_transaction(&self) -> &ZebraTransaction {
        &self.transaction
    }

    /// Returns the transaction ID.
    ///
    /// Before version 5 the ID hashes every transaction byte; from version 5
    /// it is the ZIP 244 digest, which leaves out authorizing data.
    #[must_use]
    pub fn transaction_id(&self) -> TransactionId {
        TransactionId::from_bytes(self.transaction.hash().0)
    }

    /// Returns the ZIP 244 authorizing-data digest of a version 5 or later
    /// transaction, or `None` for an earlier version.
    #[must_use]
    pub fn auth_digest(&self) -> Option<AuthDigest> {
        self.transaction
            .auth_digest()
            .map(|digest| AuthDigest::from_bytes(digest.0))
    }

    /// Returns the transaction version.
    #[must_use]
    pub fn version(&self) -> TransactionVersion {
        classify_transaction_version(&self.transaction)
    }

    /// Returns the number of bytes the transaction occupies.
    #[must_use]
    pub fn serialized_size(&self) -> usize {
        self.byte_range.len()
    }

    /// Returns where the transaction's bytes sit in the decoded input: the
    /// block for a transaction of a [`DecodedBlock`](super::DecodedBlock),
    /// otherwise the bytes passed to the decoder.
    #[must_use]
    pub fn byte_range(&self) -> Range<usize> {
        self.byte_range.clone()
    }

    pub(super) fn write_to(&self, writer: &mut impl std::io::Write) -> std::io::Result<()> {
        self.transaction.zcash_serialize(writer)
    }

    /// Returns whether this is a coinbase transaction.
    #[must_use]
    pub fn is_coinbase(&self) -> bool {
        self.transaction.is_coinbase()
    }

    /// Returns the fee the transaction states: the fee bundle of a version 7
    /// transaction that is not a coinbase.
    ///
    /// Returns `None` for a coinbase and for every earlier version, which
    /// states no fee. An absent fee bundle delta states a zero-zatoshi fee,
    /// because ZIP 248 omits zero entries from `mValuePoolDeltas`.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError::Malformed`] when a version 7 fee bundle adds
    /// value instead of paying a fee.
    pub fn stated_fee_zat(&self) -> Result<Option<u64>, DecodeError> {
        let transaction = &self.transaction;
        if transaction.tx_version() != LibrustzcashTransactionVersion::V7
            || transaction.is_coinbase()
        {
            return Ok(None);
        }
        let fee_delta = transaction
            .value_pool_deltas()
            .value_delta(BundleType::FEE)
            .map_or(0_i64, i64::from);
        u64::try_from(-fee_delta)
            .map(Some)
            .map_err(|_| DecodeError::Malformed {
                reason: "version 7 fee bundle delta is not a fee".to_owned(),
            })
    }

    /// Returns the ZIP 233 NSM removal amount a version 7 transaction states
    /// in its bundle type 6 value pool delta, or `None` when absent.
    #[must_use]
    pub fn zip233_amount_zat(&self) -> Option<u64> {
        if self.transaction.tx_version() != LibrustzcashTransactionVersion::V7 {
            return None;
        }
        self.transaction
            .value_pool_deltas()
            .zip233_amount()
            .map(u64::from)
    }

    /// Returns whether the transaction has transparent inputs, counting a
    /// coinbase input, a version 7 coinbase bundle, and post-quantum inputs.
    #[must_use]
    pub fn has_transparent_inputs(&self) -> bool {
        self.transaction.coinbase_bundle().is_some() || self.transaction.has_transparent_inputs()
    }

    /// Returns the block height a coinbase transaction states, or `None` for
    /// a transaction that is not a coinbase.
    ///
    /// Before version 7 the height is encoded in the coinbase input script;
    /// a version 7 coinbase bundle states it as a field.
    #[must_use]
    pub fn coinbase_height(&self) -> Option<BlockHeight> {
        if let Some(bundle) = self.transaction.coinbase_bundle() {
            return Some(BlockHeight::new(u32::from(bundle.block_height())));
        }
        if !self.transaction.is_coinbase() {
            return None;
        }
        self.transaction
            .coinbase_height()
            .map(|height| BlockHeight::new(height.0))
    }

    /// Returns the miner data of a coinbase transaction: the coinbase script
    /// after its encoded height, or a version 7 coinbase bundle's coinbase
    /// data.
    #[must_use]
    pub fn coinbase_miner_data(&self) -> Option<Vec<u8>> {
        if let Some(bundle) = self.transaction.coinbase_bundle() {
            return Some(bundle.coinbase_data().to_vec());
        }
        if !self.transaction.is_coinbase() {
            return None;
        }
        self.transaction
            .inputs()
            .iter()
            .find_map(ZebraTransparentInput::miner_data)
            .cloned()
    }

    /// Counts the transparent and shielded components of the transaction.
    /// The transparent counts include a version 7 transaction's post-quantum
    /// inputs and outputs.
    ///
    /// Each count saturates at `u32::MAX`; a transaction with more than four
    /// billion of any component would not validate, so the cap is defensive.
    #[must_use]
    pub fn component_counts(&self) -> TransactionComponentCounts {
        transaction_component_counts(&self.transaction)
    }

    /// Reads the scalar public facts.
    ///
    /// `activations` resolves the consensus branch ID of a version 3 or 4
    /// transaction mined at `mined_height`, whose header omits it.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError::UnknownConsensusBranch`] or
    /// [`DecodeError::Malformed`] when a version 5 or later transaction's
    /// branch ID and authorizing digest are inconsistent, and
    /// [`DecodeError::Malformed`] when a version 7 fee bundle adds value or
    /// a version 7 transaction is mined below NU8 activation.
    pub fn public_facts(
        &self,
        mined_height: Option<BlockHeight>,
        activations: &NetworkUpgradeActivations,
    ) -> Result<TransactionPublicFacts, DecodeError> {
        validate_mined_height_for_version(&self.transaction, mined_height, activations)?;
        let consensus_branch_id =
            resolve_consensus_branch_id(&self.transaction, mined_height, activations);
        self.public_facts_for_branch(consensus_branch_id)
    }

    /// Reads the scalar public facts of an unmined transaction without
    /// consulting an activation table.
    ///
    /// Version 5 and later transactions carry their consensus branch ID in
    /// the transaction header; earlier versions have no resolved branch ID
    /// without a mined height, so `consensus_branch_id` is `None`.
    ///
    /// # Errors
    ///
    /// Returns the [`Self::public_facts`] errors.
    pub fn unmined_public_facts(&self) -> Result<TransactionPublicFacts, DecodeError> {
        self.public_facts_for_branch(unmined_consensus_branch_id(&self.transaction))
    }

    fn public_facts_for_branch(
        &self,
        consensus_branch_id: Option<ConsensusBranchId>,
    ) -> Result<TransactionPublicFacts, DecodeError> {
        let transaction = &self.transaction;
        let version = classify_transaction_version(transaction);
        let counts = transaction_component_counts(transaction);
        let orchard_value_balance_zat = transaction.has_orchard_shielded_data().then(|| {
            transaction
                .orchard_value_balance()
                .orchard_amount()
                .zatoshis()
        });
        let orchard_anchor = transaction.orchard_anchor().map(<[u8; 32]>::from);
        let ironwood_value_balance_zat = transaction.has_ironwood_shielded_data().then(|| {
            transaction
                .ironwood_value_balance()
                .ironwood_amount()
                .zatoshis()
        });
        let is_coinbase = transaction.is_coinbase();
        let unsupported_sections = if version.is_supported() {
            Vec::new()
        } else {
            vec![UnsupportedSection::FutureVersionHeader]
        };
        let (transaction_id, auth_digest, wtxid) = transaction_identifiers(transaction)?;

        Ok(TransactionPublicFacts {
            transaction_id,
            auth_digest,
            wtxid,
            version,
            consensus_branch_id,
            lock_time: extract_lock_time(transaction),
            expiry_height: extract_expiry_height(transaction),
            size_bytes: u32::try_from(self.serialized_size()).unwrap_or(u32::MAX),
            counts,
            orchard_value_balance_zat,
            orchard_anchor,
            ironwood_value_balance_zat,
            privacy_shape: classify_privacy_shape(counts, is_coinbase, version),
            is_coinbase,
            unsupported_sections,
            explicit_fee_zat: self.stated_fee_zat()?,
            zip233_amount_zat: self.zip233_amount_zat(),
        })
    }

    /// Reads the scalar facts, the intrinsic value balances, the ordered
    /// transparent inputs and outputs, and a version 7 coinbase's lockbox
    /// deposits.
    ///
    /// # Errors
    ///
    /// Returns the [`Self::public_facts`] errors, and
    /// [`DecodeError::Malformed`] when the Sprout value balance leaves the
    /// monetary range.
    pub fn public_fact_set(
        &self,
        mined_height: Option<BlockHeight>,
        activations: &NetworkUpgradeActivations,
    ) -> Result<TransactionPublicFactSet, DecodeError> {
        validate_mined_height_for_version(&self.transaction, mined_height, activations)?;
        let consensus_branch_id =
            resolve_consensus_branch_id(&self.transaction, mined_height, activations);
        self.public_fact_set_for_branch(consensus_branch_id)
    }

    /// Reads the scalar facts, intrinsic value balances, ordered transparent
    /// inputs and outputs, and a version 7 coinbase's lockbox deposits of an
    /// unmined transaction without consulting an activation table.
    ///
    /// # Errors
    ///
    /// Returns the [`Self::public_fact_set`] errors.
    pub fn unmined_public_fact_set(&self) -> Result<TransactionPublicFactSet, DecodeError> {
        self.public_fact_set_for_branch(unmined_consensus_branch_id(&self.transaction))
    }

    fn public_fact_set_for_branch(
        &self,
        consensus_branch_id: Option<ConsensusBranchId>,
    ) -> Result<TransactionPublicFactSet, DecodeError> {
        let transaction = &self.transaction;
        let bundle = transaction.transparent_bundle();
        Ok(TransactionPublicFactSet {
            public_facts: self.public_facts_for_branch(consensus_branch_id)?,
            intrinsic_value_balances: transaction_intrinsic_value_balances(transaction)?,
            transparent_inputs: bundle.map_or(Ok(Vec::new()), transparent_inputs)?,
            transparent_outputs: bundle.map_or(Ok(Vec::new()), transparent_outputs)?,
            post_quantum_inputs: bundle.map_or(Ok(Vec::new()), post_quantum_inputs)?,
            lockbox_deposits: lockbox_deposits(transaction)?,
        })
    }

    /// Reads a version 7 transaction's post-quantum outputs and the outpoints
    /// its post-quantum inputs spend, which [`Self::compact_transaction_data`]
    /// leaves out. Both lists are empty for any other transaction.
    #[must_use]
    pub fn post_quantum_transparent_facts(&self) -> PostQuantumTransparentFacts {
        let Some(bundle) = self.transaction.transparent_bundle() else {
            return PostQuantumTransparentFacts::default();
        };
        PostQuantumTransparentFacts {
            outputs: bundle
                .pq_outputs()
                .iter()
                .map(post_quantum_output)
                .collect(),
            spent_outpoints: bundle
                .pq_inputs()
                .iter()
                .map(|input| transparent_outpoint(input.prevout()))
                .collect(),
        }
    }

    /// Reads the wallet scan data: nullifiers, note commitments, ephemeral
    /// keys, and compact note ciphertexts of every shielded output, and the
    /// script and post-quantum transparent inputs and outputs. The fee is left unknown.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError::Malformed`] only when a note ciphertext is
    /// shorter than the compact prefix.
    pub fn compact_transaction_data(&self) -> Result<CompactTransactionData, DecodeError> {
        let transaction = &self.transaction;
        let bundle = transaction.transparent_bundle();
        Ok(CompactTransactionData {
            fee_zat: None,
            sapling_spends: compact_sapling_spends(transaction),
            sapling_outputs: compact_sapling_outputs(transaction)?,
            orchard_actions: compact_orchard_actions(transaction)?,
            ironwood_actions: compact_ironwood_actions(transaction)?,
            transparent_inputs: bundle.map_or_else(Vec::new, compact_transparent_inputs),
            transparent_outputs: bundle.map_or_else(Vec::new, compact_transparent_outputs),
            post_quantum_inputs: bundle.map_or_else(Vec::new, compact_post_quantum_inputs),
            post_quantum_outputs: bundle.map_or_else(Vec::new, compact_post_quantum_outputs),
        })
    }
}

fn transaction_intrinsic_value_balances(
    transaction: &ZebraTransaction,
) -> Result<TransactionIntrinsicValueBalances, DecodeError> {
    let sprout_zat = transaction
        .sprout_value_balance()
        .map_err(|source| DecodeError::Malformed {
            reason: source.to_string(),
        })?
        .sprout_amount()
        .zatoshis();
    let sapling_zat = transaction
        .sapling_value_balance()
        .sapling_amount()
        .zatoshis();
    let orchard_zat = transaction
        .orchard_value_balance()
        .orchard_amount()
        .zatoshis();
    let ironwood_zat = transaction
        .ironwood_value_balance()
        .ironwood_amount()
        .zatoshis();

    Ok(TransactionIntrinsicValueBalances::new(
        sprout_zat,
        sapling_zat,
        orchard_zat,
        ironwood_zat,
    ))
}

/// Returns the outpoints the legacy inputs spend, each numbered by its
/// position among them. A coinbase input spends nothing and is skipped.
fn transparent_inputs(
    bundle: &TransparentBundle,
) -> Result<Vec<TransparentInputFact>, DecodeError> {
    let mut inputs = Vec::with_capacity(bundle.vin().len());
    for (position, input) in bundle.vin().iter().enumerate() {
        let input_index = component_index(position, "transparent input")?;
        if *input.prevout() == OutPoint::NULL {
            continue;
        }
        inputs.push(TransparentInputFact::new(
            input_index,
            transparent_outpoint(input.prevout()),
        ));
    }
    Ok(inputs)
}

/// Returns the outpoints the post-quantum inputs spend, each numbered by its
/// position among them.
fn post_quantum_inputs(
    bundle: &TransparentBundle,
) -> Result<Vec<TransparentInputFact>, DecodeError> {
    bundle
        .pq_inputs()
        .iter()
        .enumerate()
        .map(|(position, input)| {
            Ok(TransparentInputFact::new(
                component_index(position, "post-quantum input")?,
                transparent_outpoint(input.prevout()),
            ))
        })
        .collect()
}

/// Returns the legacy outputs, then the post-quantum outputs, which take the
/// output indexes after the `n` legacy outputs: post-quantum output `j` has
/// index `n + j`.
fn transparent_outputs(
    bundle: &TransparentBundle,
) -> Result<Vec<TransparentOutputFact>, DecodeError> {
    let mut outputs = Vec::with_capacity(bundle.vout().len() + bundle.pq_outputs().len());
    for (position, output) in bundle.vout().iter().enumerate() {
        outputs.push(TransparentOutputFact::script(
            component_index(position, "transparent output")?,
            u64::from(output.value()),
            output.script_pubkey().0.0.as_slice(),
        ));
    }
    for (position, output) in bundle.pq_outputs().iter().enumerate() {
        let output_index =
            bundle
                .pq_output_index(position)
                .ok_or(DecodeError::ComponentIndexOverflow {
                    component: "post-quantum output",
                })?;
        let post_quantum = post_quantum_output(output);
        outputs.push(TransparentOutputFact {
            output_index,
            value_zat: post_quantum.value_zat,
            lock: post_quantum.lock(),
        });
    }
    Ok(outputs)
}

fn post_quantum_output(output: &pq::Output<Zatoshis>) -> PostQuantumOutput {
    PostQuantumOutput {
        value_zat: u64::from(output.value()),
        format: pq::Format::V0.to_byte(),
        scheme: output.scheme().to_byte(),
        commitment: *output.commitment().as_bytes(),
    }
}

fn transparent_outpoint(outpoint: &OutPoint) -> TransparentOutPoint {
    TransparentOutPoint::new(TransactionId::from_bytes(*outpoint.hash()), outpoint.n())
}

fn component_index(position: usize, component: &'static str) -> Result<u32, DecodeError> {
    u32::try_from(position).map_err(|_| DecodeError::ComponentIndexOverflow { component })
}

/// Returns the lockbox deposits a version 7 coinbase bundle states, in
/// ascending lockbox order.
fn lockbox_deposits(transaction: &ZebraTransaction) -> Result<Vec<LockboxDeposit>, DecodeError> {
    let Some(bundle) = transaction.coinbase_bundle() else {
        return Ok(Vec::new());
    };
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
        .collect()
}

fn classify_transaction_version(transaction: &ZebraTransaction) -> TransactionVersion {
    match transaction.tx_version() {
        LibrustzcashTransactionVersion::Sprout(1) => TransactionVersion::V1,
        LibrustzcashTransactionVersion::Sprout(2) => TransactionVersion::V2,
        LibrustzcashTransactionVersion::Sprout(effective_version) => {
            TransactionVersion::Unsupported {
                effective_version,
                version_group_id: None,
            }
        }
        LibrustzcashTransactionVersion::V3 => TransactionVersion::V3,
        LibrustzcashTransactionVersion::V4 => TransactionVersion::V4,
        LibrustzcashTransactionVersion::V5 => TransactionVersion::V5,
        LibrustzcashTransactionVersion::V6 => TransactionVersion::V6,
        LibrustzcashTransactionVersion::V7 => TransactionVersion::V7,
    }
}

fn validate_mined_height_for_version(
    transaction: &ZebraTransaction,
    mined_height: Option<BlockHeight>,
    activations: &NetworkUpgradeActivations,
) -> Result<(), DecodeError> {
    if let Some(height) = mined_height
        && classify_transaction_version(transaction) == TransactionVersion::V7
        && ActionCountingRule::for_height(activations, height) == ActionCountingRule::PreNu8
    {
        return Err(DecodeError::Malformed {
            reason: format!(
                "version 7 transaction at height {} precedes NU8 activation",
                height.value()
            ),
        });
    }
    Ok(())
}

fn transaction_component_counts(transaction: &ZebraTransaction) -> TransactionComponentCounts {
    let version = classify_transaction_version(transaction);
    let count = |len: usize| u32::try_from(len).unwrap_or(u32::MAX);
    let bundle = transaction.transparent_bundle();
    let (transparent_input_count, transparent_output_count) = bundle.map_or((0, 0), |bundle| {
        (
            bundle.vin().len().saturating_add(bundle.pq_inputs().len()),
            bundle
                .vout()
                .len()
                .saturating_add(bundle.pq_outputs().len()),
        )
    });
    let (
        transparent_legacy_input_size_bytes,
        transparent_pq_input_size_bytes,
        transparent_output_size_bytes,
    ) = bundle.map_or((0, 0, 0), |bundle| transparent_sizes(version, bundle));
    TransactionComponentCounts {
        transparent_input_count: count(transparent_input_count),
        transparent_output_count: count(transparent_output_count),
        sapling_spend_count: count(transaction.sapling_spends_count()),
        sapling_output_count: count(transaction.sapling_outputs().count()),
        orchard_action_count: count(transaction.orchard_actions().count()),
        ironwood_action_count: count(transaction.ironwood_actions().count()),
        sprout_joinsplit_count: count(transaction.joinsplit_count()),
        transparent_legacy_input_size_bytes,
        transparent_pq_input_size_bytes,
        transparent_output_size_bytes,
    }
}

/// The ZIP 317 sizes of a transaction's legacy inputs (`T`), post-quantum
/// inputs (`P`), and transparent outputs (`tx_out_total_size`), in bytes,
/// saturating at `u32::MAX`.
///
/// A legacy input counts its previous output, `compactSize`-prefixed
/// `scriptSig`, sequence number, and for version 7 transactions the 2-byte
/// `sighashInfo` of its authorizing data. A post-quantum input counts its
/// previous output, sequence number, 2-byte `sighashInfo`, and
/// `compactSize`-prefixed `scriptSig`. A legacy output counts its value and
/// `compactSize`-prefixed `scriptPubKey`, and a post-quantum output is a
/// fixed 42 bytes, matching `zcash_primitives`'s ZIP 317 fee rule.
fn transparent_sizes(version: TransactionVersion, bundle: &TransparentBundle) -> (u32, u32, u32) {
    let legacy_sighash_info_size = if version == TransactionVersion::V7 {
        SIGHASH_INFO_V0_SIZE
    } else {
        0
    };
    let legacy_inputs: usize = bundle
        .vin()
        .iter()
        .map(|input| {
            OUTPOINT_AND_SEQUENCE_SIZE
                + legacy_sighash_info_size
                + script_serialized_size(input.script_sig())
        })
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
    let post_quantum_outputs = bundle.pq_outputs().len().saturating_mul(pq::OUTPUT_BYTES);
    let legacy_input_bytes = u32::try_from(legacy_inputs).unwrap_or(u32::MAX);
    let pq_input_bytes = u32::try_from(post_quantum_inputs).unwrap_or(u32::MAX);
    let output_bytes =
        u32::try_from(legacy_outputs.saturating_add(post_quantum_outputs)).unwrap_or(u32::MAX);
    (legacy_input_bytes, pq_input_bytes, output_bytes)
}

fn transaction_identifiers(
    transaction: &ZebraTransaction,
) -> Result<(TransactionId, Option<AuthDigest>, Option<Wtxid>), DecodeError> {
    let transaction_id_bytes = transaction.hash().0;
    match transaction.tx_version() {
        LibrustzcashTransactionVersion::Sprout(_)
        | LibrustzcashTransactionVersion::V3
        | LibrustzcashTransactionVersion::V4 => {
            Ok((TransactionId::from_bytes(transaction_id_bytes), None, None))
        }
        LibrustzcashTransactionVersion::V5
        | LibrustzcashTransactionVersion::V6
        | LibrustzcashTransactionVersion::V7 => {
            witnessed_transaction_identifiers(transaction, transaction_id_bytes)
        }
    }
}

/// Returns the authorizing digest and witnessed ID of a v5 or later
/// transaction.
///
/// A `zebra-chain` transaction wraps the librustzcash transaction its parse
/// built. That parse computed the ZIP-244 transaction ID, so
/// `Transaction::hash` reads it, and `Transaction::auth_digest` hashes the
/// authorizing data once.
fn witnessed_transaction_identifiers(
    transaction: &ZebraTransaction,
    transaction_id_bytes: [u8; 32],
) -> Result<(TransactionId, Option<AuthDigest>, Option<Wtxid>), DecodeError> {
    let branch_id = u32::from(transaction.consensus_branch_id());
    let supported_branch_id = transaction
        .network_upgrade()
        .and_then(|network_upgrade| network_upgrade.branch_id())
        .ok_or_else(|| DecodeError::UnknownConsensusBranch {
            branch_id,
            reason: "witnessed transaction has no supported consensus branch ID".to_owned(),
        })?;
    if u32::from(supported_branch_id) != branch_id {
        return Err(DecodeError::Malformed {
            reason: "witnessed transaction branch ID does not match its network upgrade".to_owned(),
        });
    }
    let auth_digest_bytes = transaction
        .auth_digest()
        .ok_or_else(|| DecodeError::Malformed {
            reason: "witnessed transaction has no auth digest".to_owned(),
        })?
        .0;
    let mut wtxid_bytes = [0u8; 64];
    wtxid_bytes[..32].copy_from_slice(&transaction_id_bytes);
    wtxid_bytes[32..].copy_from_slice(&auth_digest_bytes);

    Ok((
        TransactionId::from_bytes(transaction_id_bytes),
        Some(AuthDigest::from_bytes(auth_digest_bytes)),
        Some(Wtxid::from_bytes(wtxid_bytes)),
    ))
}

/// Applies the lock-time rule `zebra-chain` applies.
///
/// A zero lock time, or one that every legacy and post-quantum input's final
/// sequence number disables, is no lock time.
fn extract_lock_time(transaction: &ZebraTransaction) -> LockTime {
    let enabled = transaction.transparent_bundle().is_some_and(|bundle| {
        bundle
            .vin()
            .iter()
            .map(TxIn::sequence)
            .chain(bundle.pq_inputs().iter().map(pq::Input::sequence))
            .any(|sequence| sequence != u32::MAX)
    });
    match transaction.raw_lock_time() {
        0 => LockTime::Unlocked,
        _ if !enabled => LockTime::Unlocked,
        height if height < LOCK_TIME_THRESHOLD => LockTime::Height(BlockHeight::new(height)),
        seconds => LockTime::UnixSeconds(u64::from(seconds)),
    }
}

fn extract_expiry_height(transaction: &ZebraTransaction) -> Option<BlockHeight> {
    transaction
        .expiry_height()
        .map(|height| BlockHeight::new(height.0))
}

fn unmined_consensus_branch_id(transaction: &ZebraTransaction) -> Option<ConsensusBranchId> {
    transaction
        .network_upgrade()
        .and_then(zebra_network_upgrade_branch_id)
}

fn resolve_consensus_branch_id(
    transaction: &ZebraTransaction,
    mined_height: Option<BlockHeight>,
    activations: &NetworkUpgradeActivations,
) -> Option<ConsensusBranchId> {
    if let Some(branch_id) = unmined_consensus_branch_id(transaction) {
        return Some(branch_id);
    }
    match transaction.tx_version() {
        LibrustzcashTransactionVersion::Sprout(_) => None,
        LibrustzcashTransactionVersion::V3
        | LibrustzcashTransactionVersion::V4
        | LibrustzcashTransactionVersion::V5
        | LibrustzcashTransactionVersion::V6
        | LibrustzcashTransactionVersion::V7 => {
            mined_height.map(|height| activations.consensus_branch_id_at(height))
        }
    }
}

fn zebra_network_upgrade_branch_id(
    network_upgrade: ZebraNetworkUpgrade,
) -> Option<ConsensusBranchId> {
    network_upgrade
        .branch_id()
        .map(|branch_id| ConsensusBranchId::new(branch_id.into()))
}

fn compact_sapling_spends(transaction: &ZebraTransaction) -> Vec<CompactSaplingSpend> {
    transaction
        .sapling_spends()
        .map(|spend| CompactSaplingSpend {
            nullifier: spend.nullifier().0,
        })
        .collect()
}

fn compact_sapling_outputs(
    transaction: &ZebraTransaction,
) -> Result<Vec<CompactSaplingOutput>, DecodeError> {
    transaction
        .sapling_outputs()
        .map(|output| {
            Ok(CompactSaplingOutput {
                commitment: output.cmu().to_bytes(),
                ephemeral_key: output.ephemeral_key().0,
                ciphertext: compact_note_ciphertext_prefix(output.enc_ciphertext())?,
            })
        })
        .collect()
}

fn compact_orchard_actions(
    transaction: &ZebraTransaction,
) -> Result<Vec<CompactShieldedAction>, DecodeError> {
    transaction
        .orchard_actions()
        .map(|action| {
            let encrypted_note = action.encrypted_note();
            Ok(CompactShieldedAction {
                nullifier: action.nullifier().to_bytes(),
                commitment: action.cmx().to_bytes(),
                ephemeral_key: encrypted_note.epk_bytes,
                ciphertext: compact_note_ciphertext_prefix(encrypted_note.enc_ciphertext.as_ref())?,
            })
        })
        .collect()
}

fn compact_ironwood_actions(
    transaction: &ZebraTransaction,
) -> Result<Vec<CompactShieldedAction>, DecodeError> {
    transaction
        .ironwood_actions()
        .map(|action| {
            let encrypted_note = action.encrypted_note();
            Ok(CompactShieldedAction {
                nullifier: action.nullifier().to_bytes(),
                commitment: action.cmx().to_bytes(),
                ephemeral_key: encrypted_note.epk_bytes,
                ciphertext: compact_note_ciphertext_prefix(encrypted_note.enc_ciphertext.as_ref())?,
            })
        })
        .collect()
}

pub(super) fn compact_note_ciphertext_prefix(
    ciphertext: &[u8],
) -> Result<[u8; COMPACT_NOTE_CIPHERTEXT_PREFIX_LEN], DecodeError> {
    ciphertext
        .get(..COMPACT_NOTE_CIPHERTEXT_PREFIX_LEN)
        .and_then(|prefix| prefix.try_into().ok())
        .ok_or_else(|| DecodeError::Malformed {
            reason: format!(
                "compact note ciphertext is shorter than {COMPACT_NOTE_CIPHERTEXT_PREFIX_LEN} bytes"
            ),
        })
}

fn compact_transparent_inputs(bundle: &TransparentBundle) -> Vec<CompactTransparentInput> {
    bundle
        .vin()
        .iter()
        .map(TxIn::prevout)
        .filter(|prevout| **prevout != OutPoint::NULL)
        .map(|prevout| CompactTransparentInput {
            previous_transaction_id: TransactionId::from_bytes(*prevout.hash()),
            previous_output_index: prevout.n(),
        })
        .collect()
}

fn compact_transparent_outputs(bundle: &TransparentBundle) -> Vec<CompactTransparentOutput> {
    bundle
        .vout()
        .iter()
        .map(|output| CompactTransparentOutput {
            value_zat: u64::from(output.value()),
            script_pub_key: output.script_pubkey().0.0.clone(),
        })
        .collect()
}

fn compact_post_quantum_inputs(bundle: &TransparentBundle) -> Vec<CompactTransparentInput> {
    bundle
        .pq_inputs()
        .iter()
        .map(|input| CompactTransparentInput {
            previous_transaction_id: TransactionId::from_bytes(*input.prevout().hash()),
            previous_output_index: input.prevout().n(),
        })
        .collect()
}

fn compact_post_quantum_outputs(bundle: &TransparentBundle) -> Vec<PostQuantumOutput> {
    bundle
        .pq_outputs()
        .iter()
        .map(post_quantum_output)
        .collect()
}

#[cfg(test)]
#[path = "transaction_tests.rs"]
mod tests;
