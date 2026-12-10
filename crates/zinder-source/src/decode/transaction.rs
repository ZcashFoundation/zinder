//! Decoded transactions and the Zinder facts read from them.

use std::{fmt, io::Cursor, ops::Range, sync::Arc};

use zcash_primitives::transaction::TxVersion as LibrustzcashTransactionVersion;
use zebra_chain::{
    block::MAX_BLOCK_BYTES,
    parameters::NetworkUpgrade as ZebraNetworkUpgrade,
    serialization::{ZcashDeserialize as _, ZcashSerialize},
    transaction::{
        LockTime as ZebraLockTime, MIN_TRANSPARENT_TX_SIZE, Transaction as ZebraTransaction,
    },
    transparent::Input as ZebraTransparentInput,
};
use zinder_core::{
    AuthDigest, BlockHeight, CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction,
    CompactTransactionData, CompactTransparentInput, CompactTransparentOutput, ConsensusBranchId,
    LockTime, LockboxDeposit, NetworkUpgradeActivations, PostQuantumTransparentFacts,
    TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
    TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentOutPoint,
    TransparentOutputFact, UnsupportedSection, Wtxid, classify_privacy_shape,
};

use super::{
    DecodeError,
    nu8::{self, Backend, Nu8Transaction},
};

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
    transaction: LibraryTransaction,
    byte_range: Range<usize>,
}

/// The library value behind a [`DecodedTransaction`], from the backend
/// [`nu8::backend_for`] chose.
#[derive(Clone)]
pub(super) enum LibraryTransaction {
    Zebra(Arc<ZebraTransaction>),
    Nu8(Arc<Nu8Transaction>),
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
    let transaction = read_library_transaction(&mut cursor, readable_bytes)?;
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

/// Decodes the transaction `reader` yields with the backend its header
/// selects. `transaction_bytes` starts with the same transaction and
/// classifies a refusal; it holds only bytes `reader` can reach.
///
/// Both backends refuse a transaction that is not a coinbase transaction but
/// spends the null outpoint. `zebra-chain`'s parser reads such an input as a
/// coinbase input and leaves the refusal to Zebra's verifier, so no block
/// holds one; refusing it here keeps every input of a decoded non-coinbase
/// transaction a spend.
pub(super) fn read_library_transaction(
    reader: impl std::io::Read,
    transaction_bytes: &[u8],
) -> Result<LibraryTransaction, DecodeError> {
    match nu8::backend_for(transaction_bytes) {
        Backend::Zebra => {
            let transaction = ZebraTransaction::zcash_deserialize(reader).map_err(|error| {
                DecodeError::from_transaction_refusal(transaction_bytes, error.to_string())
            })?;
            if !transaction.is_coinbase() && !transaction.is_valid_non_coinbase() {
                return Err(DecodeError::null_outpoint_spend());
            }
            Ok(LibraryTransaction::Zebra(Arc::new(transaction)))
        }
        Backend::Nu8 => {
            nu8::read_transaction(reader, transaction_bytes).map(LibraryTransaction::Nu8)
        }
    }
}

impl LibraryTransaction {
    /// Returns the fewest bytes a valid transaction of this version occupies,
    /// according to the backend that decoded it.
    pub(super) fn minimum_serialized_size(&self) -> u64 {
        match self {
            Self::Zebra(_) => MIN_TRANSPARENT_TX_SIZE,
            Self::Nu8(transaction) => nu8::minimum_transaction_size(transaction),
        }
    }
}

impl DecodedTransaction {
    pub(super) const fn new(transaction: LibraryTransaction, byte_range: Range<usize>) -> Self {
        Self {
            transaction,
            byte_range,
        }
    }

    /// Returns the `zebra-chain` value, or `None` when the NU8 backend
    /// decoded the transaction.
    #[cfg(test)]
    pub(super) fn zebra_transaction(&self) -> Option<&ZebraTransaction> {
        match &self.transaction {
            LibraryTransaction::Zebra(transaction) => Some(transaction),
            LibraryTransaction::Nu8(_) => None,
        }
    }

    /// Returns whether the NU8 backend decoded the transaction.
    #[cfg(test)]
    pub(super) const fn is_nu8_decoded(&self) -> bool {
        matches!(self.transaction, LibraryTransaction::Nu8(_))
    }

    /// Returns the transaction ID.
    ///
    /// Before version 5 the ID hashes every transaction byte; from version 5
    /// it is the ZIP 244 digest, which leaves out authorizing data.
    #[must_use]
    pub fn transaction_id(&self) -> TransactionId {
        match &self.transaction {
            LibraryTransaction::Zebra(transaction) => {
                TransactionId::from_bytes(transaction.hash().0)
            }
            LibraryTransaction::Nu8(transaction) => nu8::transaction_id(transaction),
        }
    }

    /// Returns the ZIP 244 authorizing-data digest of a version 5 or later
    /// transaction, or `None` for an earlier version.
    #[must_use]
    pub fn auth_digest(&self) -> Option<AuthDigest> {
        match &self.transaction {
            LibraryTransaction::Zebra(transaction) => transaction
                .auth_digest()
                .map(|digest| AuthDigest::from_bytes(digest.0)),
            LibraryTransaction::Nu8(transaction) => nu8::auth_digest(transaction),
        }
    }

    /// Returns the transaction version.
    #[must_use]
    pub fn version(&self) -> TransactionVersion {
        match &self.transaction {
            LibraryTransaction::Zebra(transaction) => classify_transaction_version(transaction),
            LibraryTransaction::Nu8(transaction) => nu8::version(transaction),
        }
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
        match &self.transaction {
            LibraryTransaction::Zebra(transaction) => transaction.zcash_serialize(writer),
            LibraryTransaction::Nu8(transaction) => nu8::write_transaction(transaction, writer),
        }
    }

    /// Returns whether this is a coinbase transaction.
    #[must_use]
    pub fn is_coinbase(&self) -> bool {
        match &self.transaction {
            LibraryTransaction::Zebra(transaction) => transaction.is_coinbase(),
            LibraryTransaction::Nu8(transaction) => nu8::is_coinbase(transaction),
        }
    }

    /// Returns the fee the transaction states: the fee bundle of a version 7
    /// transaction that is not a coinbase.
    ///
    /// Returns `None` for a coinbase and for every earlier version, which
    /// states no fee.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError::Malformed`] when a version 7 fee bundle adds
    /// value instead of paying a fee.
    pub fn stated_fee_zat(&self) -> Result<Option<u64>, DecodeError> {
        match &self.transaction {
            LibraryTransaction::Zebra(_) => Ok(None),
            LibraryTransaction::Nu8(transaction) => nu8::stated_fee_zat(transaction),
        }
    }

    /// Returns the ZIP 233 NSM removal amount a version 7 transaction states
    /// in its bundle type 6 value pool delta, or `None` when absent.
    #[must_use]
    pub fn zip233_amount_zat(&self) -> Option<u64> {
        match &self.transaction {
            LibraryTransaction::Zebra(_) => None,
            LibraryTransaction::Nu8(transaction) => nu8::zip233_amount_zat(transaction),
        }
    }

    /// Returns whether the transaction has transparent inputs, counting a
    /// coinbase input, a version 7 coinbase bundle, and post-quantum inputs.
    #[must_use]
    pub fn has_transparent_inputs(&self) -> bool {
        match &self.transaction {
            LibraryTransaction::Zebra(transaction) => transaction.has_transparent_inputs(),
            LibraryTransaction::Nu8(transaction) => nu8::has_transparent_inputs(transaction),
        }
    }

    /// Returns the block height a coinbase transaction states, or `None` for
    /// a transaction that is not a coinbase.
    ///
    /// Before version 7 the height is encoded in the coinbase input script;
    /// a version 7 coinbase bundle states it as a field.
    #[must_use]
    pub fn coinbase_height(&self) -> Option<BlockHeight> {
        match &self.transaction {
            LibraryTransaction::Zebra(transaction) => transaction
                .inputs()
                .into_iter()
                .next()
                .and_then(|input| match input {
                    ZebraTransparentInput::Coinbase { height, .. } => {
                        Some(BlockHeight::new(height.0))
                    }
                    ZebraTransparentInput::PrevOut { .. } => None,
                }),
            LibraryTransaction::Nu8(transaction) => nu8::coinbase_height(transaction),
        }
    }

    /// Returns the miner data of a coinbase transaction: the coinbase script
    /// after its encoded height, or a version 7 coinbase bundle's coinbase
    /// data.
    #[must_use]
    pub fn coinbase_miner_data(&self) -> Option<Vec<u8>> {
        match &self.transaction {
            LibraryTransaction::Zebra(transaction) => transaction
                .inputs()
                .iter()
                .find_map(ZebraTransparentInput::miner_data)
                .cloned(),
            LibraryTransaction::Nu8(transaction) => nu8::coinbase_miner_data(transaction),
        }
    }

    /// Counts the transparent and shielded components of the transaction.
    /// The transparent counts include a version 7 transaction's post-quantum
    /// inputs and outputs.
    ///
    /// Each count saturates at `u32::MAX`; a transaction with more than four
    /// billion of any component would not validate, so the cap is defensive.
    #[must_use]
    pub fn component_counts(&self) -> TransactionComponentCounts {
        match &self.transaction {
            LibraryTransaction::Zebra(transaction) => transaction_component_counts(transaction),
            LibraryTransaction::Nu8(transaction) => nu8::component_counts(transaction),
        }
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
    /// branch ID and authorizing digest are inconsistent.
    pub fn public_facts(
        &self,
        mined_height: Option<BlockHeight>,
        activations: &NetworkUpgradeActivations,
    ) -> Result<TransactionPublicFacts, DecodeError> {
        match &self.transaction {
            LibraryTransaction::Zebra(transaction) => transaction_public_facts(
                transaction,
                self.serialized_size(),
                mined_height,
                activations,
            ),
            LibraryTransaction::Nu8(transaction) => {
                nu8::public_facts(transaction, self.serialized_size())
            }
        }
    }

    /// Reads the scalar facts, the intrinsic value balances, and the ordered
    /// transparent inputs and outputs.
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
        match &self.transaction {
            LibraryTransaction::Zebra(transaction) => zebra_public_fact_set(
                transaction,
                self.serialized_size(),
                mined_height,
                activations,
            ),
            LibraryTransaction::Nu8(transaction) => {
                nu8::public_fact_set(transaction, self.serialized_size())
            }
        }
    }

    /// Reads a version 7 transaction's post-quantum outputs and the outpoints
    /// its post-quantum inputs spend, which [`Self::compact_transaction_data`]
    /// leaves out. Both lists are empty for any other transaction.
    #[must_use]
    pub fn post_quantum_transparent_facts(&self) -> PostQuantumTransparentFacts {
        match &self.transaction {
            LibraryTransaction::Zebra(_) => PostQuantumTransparentFacts::default(),
            LibraryTransaction::Nu8(transaction) => {
                nu8::post_quantum_transparent_facts(transaction)
            }
        }
    }

    /// Reads the wallet scan data: nullifiers, note commitments, ephemeral
    /// keys, and compact note ciphertexts of every shielded output, and the
    /// transparent inputs and outputs. The fee is left unknown.
    ///
    /// A version 7 transaction's post-quantum inputs and outputs are left
    /// out: the compact format carries a transparent output as a script, and
    /// a post-quantum output has none.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError::Malformed`] only when a note ciphertext is
    /// shorter than the compact prefix.
    pub fn compact_transaction_data(&self) -> Result<CompactTransactionData, DecodeError> {
        let transaction = match &self.transaction {
            LibraryTransaction::Zebra(transaction) => transaction,
            LibraryTransaction::Nu8(transaction) => {
                return nu8::compact_transaction_data(transaction);
            }
        };
        Ok(CompactTransactionData {
            fee_zat: None,
            sapling_spends: compact_sapling_spends(transaction),
            sapling_outputs: compact_sapling_outputs(transaction)?,
            orchard_actions: compact_orchard_actions(transaction)?,
            ironwood_actions: compact_ironwood_actions(transaction)?,
            transparent_inputs: compact_transparent_inputs(transaction),
            transparent_outputs: compact_transparent_outputs(transaction),
        })
    }
}

fn zebra_public_fact_set(
    transaction: &ZebraTransaction,
    serialized_size_bytes: usize,
    mined_height: Option<BlockHeight>,
    activations: &NetworkUpgradeActivations,
) -> Result<TransactionPublicFactSet, DecodeError> {
    let public_facts = transaction_public_facts(
        transaction,
        serialized_size_bytes,
        mined_height,
        activations,
    )?;
    let intrinsic_value_balances = transaction_intrinsic_value_balances(transaction)?;
    let (transparent_inputs, transparent_outputs) = transaction_transparent_facts(transaction)?;
    Ok(TransactionPublicFactSet {
        public_facts,
        intrinsic_value_balances,
        transparent_inputs,
        transparent_outputs,
        post_quantum_inputs: Vec::new(),
        lockbox_deposits: Vec::new(),
    })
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

fn transaction_public_facts(
    transaction: &ZebraTransaction,
    serialized_size_bytes: usize,
    mined_height: Option<BlockHeight>,
    activations: &NetworkUpgradeActivations,
) -> Result<TransactionPublicFacts, DecodeError> {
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
    let consensus_branch_id = resolve_consensus_branch_id(transaction, mined_height, activations);
    let (transaction_id, auth_digest, wtxid) = transaction_identifiers(transaction)?;
    let lock_time = extract_lock_time(transaction);
    let expiry_height = extract_expiry_height(transaction);
    let size_bytes = u32::try_from(serialized_size_bytes).unwrap_or(u32::MAX);
    let privacy_shape = classify_privacy_shape(counts, is_coinbase, version);

    Ok(TransactionPublicFacts {
        transaction_id,
        auth_digest,
        wtxid,
        version,
        consensus_branch_id,
        lock_time,
        expiry_height,
        size_bytes,
        counts,
        orchard_value_balance_zat,
        orchard_anchor,
        ironwood_value_balance_zat,
        privacy_shape,
        is_coinbase,
        unsupported_sections,
        explicit_fee_zat: None,
        zip233_amount_zat: None,
    })
}

fn transaction_transparent_facts(
    transaction: &ZebraTransaction,
) -> Result<(Vec<TransparentInputFact>, Vec<TransparentOutputFact>), DecodeError> {
    let mut inputs = Vec::new();
    for (input_index, input) in transaction.inputs().iter().enumerate() {
        let input_index =
            u32::try_from(input_index).map_err(|_| DecodeError::ComponentIndexOverflow {
                component: "transparent input",
            })?;
        let ZebraTransparentInput::PrevOut { outpoint, .. } = input else {
            continue;
        };
        inputs.push(TransparentInputFact::new(
            input_index,
            TransparentOutPoint::new(TransactionId::from_bytes(outpoint.hash.0), outpoint.index),
        ));
    }

    let mut outputs = Vec::new();
    for (output_index, output) in transaction.outputs().iter().enumerate() {
        let output_index =
            u32::try_from(output_index).map_err(|_| DecodeError::ComponentIndexOverflow {
                component: "transparent output",
            })?;
        outputs.push(TransparentOutputFact::script(
            output_index,
            u64::from(output.value()),
            output.lock_script.as_raw_bytes(),
        ));
    }
    Ok((inputs, outputs))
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
    }
}

fn transaction_component_counts(transaction: &ZebraTransaction) -> TransactionComponentCounts {
    let inputs = transaction.inputs();
    let outputs = transaction.outputs();
    let transparent_input_count = u32::try_from(inputs.len()).unwrap_or(u32::MAX);
    let transparent_output_count = u32::try_from(outputs.len()).unwrap_or(u32::MAX);
    let sapling_spend_count = u32::try_from(transaction.sapling_spends_count()).unwrap_or(u32::MAX);
    let sapling_output_count =
        u32::try_from(transaction.sapling_outputs().count()).unwrap_or(u32::MAX);
    let orchard_action_count =
        u32::try_from(transaction.orchard_actions().count()).unwrap_or(u32::MAX);
    let ironwood_action_count =
        u32::try_from(transaction.ironwood_actions().count()).unwrap_or(u32::MAX);
    let sprout_joinsplit_count = u32::try_from(transaction.joinsplit_count()).unwrap_or(u32::MAX);
    TransactionComponentCounts {
        transparent_input_count,
        transparent_output_count,
        sapling_spend_count,
        sapling_output_count,
        orchard_action_count,
        ironwood_action_count,
        sprout_joinsplit_count,
        transparent_input_size_bytes: serialized_size(&inputs),
        transparent_output_size_bytes: serialized_size(&outputs),
    }
}

/// Total serialized size of `components` in bytes, saturating at `u32::MAX`.
fn serialized_size<Component: ZcashSerialize>(components: &[Component]) -> u32 {
    let total: usize = components
        .iter()
        .map(ZcashSerialize::zcash_serialized_size)
        .sum();
    u32::try_from(total).unwrap_or(u32::MAX)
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
        LibrustzcashTransactionVersion::V5 | LibrustzcashTransactionVersion::V6 => {
            witnessed_transaction_identifiers(transaction, transaction_id_bytes)
        }
    }
}

/// Returns the authorizing digest and witnessed ID of a v5 or v6 transaction.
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

fn extract_lock_time(transaction: &ZebraTransaction) -> LockTime {
    match transaction.lock_time() {
        Some(ZebraLockTime::Height(height)) => LockTime::Height(BlockHeight::new(height.0)),
        Some(ZebraLockTime::Time(timestamp)) => {
            LockTime::UnixSeconds(u64::try_from(timestamp.timestamp()).unwrap_or(0))
        }
        None => LockTime::Unlocked,
    }
}

fn extract_expiry_height(transaction: &ZebraTransaction) -> Option<BlockHeight> {
    transaction
        .expiry_height()
        .map(|height| BlockHeight::new(height.0))
}

fn resolve_consensus_branch_id(
    transaction: &ZebraTransaction,
    mined_height: Option<BlockHeight>,
    activations: &NetworkUpgradeActivations,
) -> Option<ConsensusBranchId> {
    if let Some(network_upgrade) = transaction.network_upgrade() {
        return zebra_network_upgrade_branch_id(network_upgrade);
    }
    match transaction.tx_version() {
        LibrustzcashTransactionVersion::Sprout(_) => None,
        LibrustzcashTransactionVersion::V3
        | LibrustzcashTransactionVersion::V4
        | LibrustzcashTransactionVersion::V5
        | LibrustzcashTransactionVersion::V6 => {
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

fn compact_transparent_inputs(transaction: &ZebraTransaction) -> Vec<CompactTransparentInput> {
    transaction
        .inputs()
        .iter()
        .filter_map(|input| match input {
            ZebraTransparentInput::PrevOut { outpoint, .. } => Some(CompactTransparentInput {
                previous_transaction_id: TransactionId::from_bytes(outpoint.hash.0),
                previous_output_index: outpoint.index,
            }),
            ZebraTransparentInput::Coinbase { .. } => None,
        })
        .collect()
}

fn compact_transparent_outputs(transaction: &ZebraTransaction) -> Vec<CompactTransparentOutput> {
    transaction
        .outputs()
        .iter()
        .map(|output| CompactTransparentOutput {
            value_zat: u64::from(output.value()),
            script_pub_key: output.lock_script.as_raw_bytes().to_vec(),
        })
        .collect()
}

#[cfg(test)]
#[path = "transaction_tests.rs"]
mod tests;
