//! Versioned per-block tagged sections (`Tag 1` transparent supplement and
//! `Tag 2` extensible canonical metadata) inside `ZSTSUP01` decompressed records.

use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalTransactionFacts, SerializedBytesDigest,
};
use zinder_canonical_facts::{
    STORED_UNSUPPORTED_TRANSACTION_VERSION_KIND, decode_stored_supported_transaction_version,
    encode_stored_transaction_version_kind,
};
use zinder_core::{
    BlockHeaderArtifact, BlockHeight, CompactBlock, CompactTransaction, CompactTransparentInput,
    CompactTransparentOutput, ConsensusBranchId, LockTime, LockboxDeposit, PostQuantumOutput,
    PrivacyShape, TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
    TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentLock,
    TransparentOutPoint, TransparentOutputFact, UnsupportedSection,
    wire::{
        decode_internal_auth_digest, decode_internal_block_hash, decode_internal_transaction_id,
        decode_internal_wtxid, encode_canonical_fee_facts, encode_internal_auth_digest,
        encode_internal_transaction_id, encode_internal_wtxid,
    },
};

use super::{
    SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES, SettledSupplementSegmentError,
    format::{
        ROW_FLAG_HAS_CANONICAL_METADATA, ROW_FLAG_HAS_PQ_TRANSPARENT, ROW_FLAG_HAS_TRANSPARENT,
        ROW_FLAG_HAS_WIDE_FEE, ROW_KNOWN_FLAGS,
    },
};

const BLOCK_ENVELOPE_VERSION_V1: u8 = 1;
const BLOCK_ENVELOPE_HEADER_LEN: usize = 74;

const SECTION_TAG_TRANSPARENT_SUPPLEMENT: u16 = 1;
const SECTION_TAG_CANONICAL_METADATA: u16 = 2;
const SECTION_TAG_OPTIONAL_MASK: u16 = 0x8000;
const TAG1_SECTION_VERSION: u16 = 1;
const TAG2_SECTION_VERSION: u16 = 1;

const EXT_TAG_OPTIONAL_MASK: u16 = 0x8000;
const EXT_TAG_EXPLICIT_TRANSPARENT_FACTS: u16 = 0x0001;
const EXT_TAG_VERSION_7_FACTS: u16 = 0x0002;
/// Explicit transparent facts whose outputs each carry a lock kind.
const EXPLICIT_TRANSPARENT_FACTS_VERSION: u8 = 1;
const VERSION_7_FACTS_VERSION_V1: u8 = 1;
const OUTPUT_LOCK_SCRIPT: u8 = 0;
const OUTPUT_LOCK_POST_QUANTUM: u8 = 1;
const EXPLICIT_INPUT_BYTES: usize = 4 + 32 + 4;
const EXPLICIT_OUTPUT_HEADER_BYTES: usize = 4 + 8 + 1;
const MIN_EXPLICIT_OUTPUT_BYTES: usize = EXPLICIT_OUTPUT_HEADER_BYTES + 4;
const LOCKBOX_DEPOSIT_BYTES: usize = 4 + 8;
const MAX_EXPLICIT_TRANSPARENT_INPUTS: usize =
    SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES / EXPLICIT_INPUT_BYTES;

const SETTLED_EXPLICIT_FACTS_LIMITS: ExplicitTransparentFactsLimits =
    ExplicitTransparentFactsLimits::new(
        MAX_EXPLICIT_TRANSPARENT_INPUTS,
        SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES / MIN_EXPLICIT_OUTPUT_BYTES,
        SETTLED_SUPPLEMENT_SEGMENT_MAX_BLOCK_BYTES,
    );

/// Compact transparent transaction supplement stored in `ZSTSUP01` Tag 1.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompactTransparentSupplementTx {
    /// Block-local transaction index (`CompactTx.index`).
    pub index: u64,
    /// Consensus transaction identifier.
    pub transaction_id: TransactionId,
    /// Transaction fee in zatoshis, preserving `None` vs `Some(0)`.
    pub fee_zat: Option<u64>,
    /// Ordered transparent inputs (coinbase sentinel omitted).
    pub transparent_inputs: Vec<CompactTransparentInput>,
    /// Ordered transparent outputs.
    pub transparent_outputs: Vec<CompactTransparentOutput>,
    /// Ordered post-quantum transparent inputs.
    pub post_quantum_inputs: Vec<CompactTransparentInput>,
    /// Ordered post-quantum transparent outputs.
    pub post_quantum_outputs: Vec<PostQuantumOutput>,
}

/// Explicit optional shielded note-commitment-tree anchors stored per transaction.
///
/// Presence is always encoded with an explicit presence tag (`0` = absent,
/// `1` = present); an all-zero anchor is never used as an absence sentinel.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SupplementShieldedAnchors {
    /// Orchard bundle note-commitment-tree anchor, when present.
    pub orchard: Option<[u8; 32]>,
    /// Ironwood bundle note-commitment-tree anchor, when present.
    pub ironwood: Option<[u8; 32]>,
    /// Sapling note-commitment-tree anchor, when present.
    pub sapling: Option<[u8; 32]>,
}

/// Optional transaction-derived fee and burn amounts stored in Tag 2.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SupplementTxFeeAndBurn {
    /// Fee in the matching compact frame, when present.
    pub fee_zat: Option<u64>,
    /// Explicit burn slot in zatoshis, when present.
    pub burn_zat: Option<u64>,
}

/// Explicit transparent input and output facts stored in Tag-2 TLV `0x0001`.
///
/// Populated only when [`CanonicalTransactionFacts`] transparent inputs or
/// outputs diverge from the compact Tag-1 derivation, for example when the
/// transaction has post-quantum outputs or the explicit coinbase sentinel.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExplicitTransparentFacts {
    /// Ordered transparent input facts for the transaction.
    pub transparent_inputs: Vec<TransparentInputFact>,
    /// Ordered transparent output facts for the transaction.
    pub transparent_outputs: Vec<TransparentOutputFact>,
}

/// Item counts and script bytes allowed by the enclosing facts record.
#[derive(Clone, Copy)]
pub struct ExplicitTransparentFactsLimits {
    input_count: usize,
    output_count: usize,
    script_bytes: usize,
}

impl ExplicitTransparentFactsLimits {
    /// Sets the limits for decoding, framing, and sizing explicit facts.
    #[must_use]
    pub const fn new(max_inputs: usize, max_outputs: usize, max_script_bytes: usize) -> Self {
        Self {
            input_count: max_inputs,
            output_count: max_outputs,
            script_bytes: max_script_bytes,
        }
    }
}

/// Version 7 transaction facts that neither Tag 1 nor the explicit
/// transparent facts carry, stored in Tag-2 TLV `0x0002`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Version7TransactionFacts {
    /// Ordered post-quantum inputs. Each `input_index` is the position among
    /// the post-quantum inputs.
    pub post_quantum_inputs: Vec<TransparentInputFact>,
    /// Lockbox deposits of a version 7 coinbase, in transaction order.
    pub lockbox_deposits: Vec<LockboxDeposit>,
}

/// A version 7 rule a [`CanonicalTransactionSupplement`] breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum Version7FactsViolation {
    /// A post-quantum output on an earlier transaction version.
    #[error("post-quantum output belongs to an earlier transaction version")]
    PostQuantumOutputBeforeVersion7,
    /// Version 7 facts on an earlier transaction version.
    #[error("version 7 facts belong to an earlier transaction version")]
    FactsBeforeVersion7,
    /// Version 7 facts with neither a post-quantum input nor a lockbox
    /// deposit, which a version 7 transaction without either never carries.
    #[error("version 7 facts hold no post-quantum input or lockbox deposit")]
    EmptyFacts,
}

/// Extensible per-transaction canonical supplement metadata stored in Tag 2.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CanonicalTransactionSupplement {
    /// Block-local transaction index (`0` for coinbase).
    pub tx_index: u64,
    /// Scalar protocol facts parsed from the transaction.
    pub public_facts: TransactionPublicFacts,
    /// SHA-256 commitment to the exact serialized transaction bytes.
    pub serialized_bytes_digest: SerializedBytesDigest,
    /// Signed intrinsic value balances across shielded pools.
    pub intrinsic_value_balances: TransactionIntrinsicValueBalances,
    /// Explicit optional shielded anchors without all-zero sentinels.
    pub shielded_anchors: SupplementShieldedAnchors,
    /// Compact fee and raw ZIP 233 bundle presence.
    pub fee_and_burn: SupplementTxFeeAndBurn,
    /// Full-width fee facts, checked against the reconstructed transaction.
    pub encoded_fee_facts: Vec<u8>,
    /// Explicit transparent facts when divergent from Tag 1: synthetic
    /// fixtures, or a transaction with a post-quantum output.
    pub explicit_transparent_facts: Option<ExplicitTransparentFacts>,
    /// Post-quantum inputs and lockbox deposits, when the transaction has
    /// either.
    pub version_7_facts: Option<Version7TransactionFacts>,
}

impl CanonicalTransactionSupplement {
    /// The version 7 rule these facts break, which every codec refuses to
    /// encode.
    #[must_use]
    pub fn version_7_facts_violation(&self) -> Option<Version7FactsViolation> {
        let is_version_7 = self.public_facts.version == TransactionVersion::V7;
        if let Err(violation) = check_post_quantum_output_version(is_version_7)
            && self
                .explicit_transparent_facts
                .as_ref()
                .is_some_and(|explicit| has_post_quantum_output(&explicit.transparent_outputs))
        {
            return Some(violation);
        }
        match &self.version_7_facts {
            Some(_) if !is_version_7 => Some(Version7FactsViolation::FactsBeforeVersion7),
            Some(facts)
                if facts.post_quantum_inputs.is_empty() && facts.lockbox_deposits.is_empty() =>
            {
                Some(Version7FactsViolation::EmptyFacts)
            }
            Some(_) | None => None,
        }
    }
}

/// Extensible per-block canonical supplement metadata stored in Tag 2.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CanonicalBlockSupplement {
    /// SHA-256 commitment to the exact serialized block bytes.
    pub serialized_bytes_digest: SerializedBytesDigest,
    /// Ordered per-transaction canonical metadata entries.
    pub transactions: Vec<CanonicalTransactionSupplement>,
}

impl CanonicalBlockSupplement {
    /// Builds a [`CanonicalBlockSupplement`] from [`CanonicalBlockFacts`] and an
    /// optional matching [`CompactBlock`] for `fee_zat` and Tag-1 matching.
    ///
    /// # Errors
    ///
    /// Returns [`SettledSupplementSegmentError::ChainLinkage`] if `compact_block`
    /// disagrees with `facts`, or [`SettledSupplementSegmentError::InvalidFormat`]
    /// on index conversion overflow.
    pub fn from_canonical_facts(
        facts: &CanonicalBlockFacts,
        compact_block: Option<&CompactBlock>,
    ) -> Result<Self, SettledSupplementSegmentError> {
        let compact_txs = compact_block.map_or(&[][..], CompactBlock::transactions);
        check_compact_facts_alignment(facts, compact_txs)?;
        let mut transactions = Vec::with_capacity(facts.transactions.len());
        let mut compact_cursor = 0_usize;
        for (idx, tx_facts) in facts.transactions.iter().enumerate() {
            let tx_index = u64::try_from(idx).map_err(|_| {
                SettledSupplementSegmentError::InvalidFormat(
                    "canonical transaction index exceeds u64".to_owned(),
                )
            })?;
            let matched_compact_tx =
                advance_compact_tx_lookup(compact_txs, &mut compact_cursor, tx_index);
            transactions.push(transaction_supplement_from_facts(
                tx_index,
                tx_facts,
                matched_compact_tx,
            )?);
        }
        Ok(Self {
            serialized_bytes_digest: facts.serialized_bytes_digest,
            transactions,
        })
    }
}

fn check_compact_facts_alignment(
    facts: &CanonicalBlockFacts,
    compact_txs: &[CompactTransaction],
) -> Result<(), SettledSupplementSegmentError> {
    for tx in compact_txs {
        let idx = usize::try_from(tx.index).map_err(|_| {
            SettledSupplementSegmentError::ChainLinkage(
                "compact transaction index exceeds host address space".to_owned(),
            )
        })?;
        let Some(fact_tx) = facts.transactions.get(idx) else {
            return Err(SettledSupplementSegmentError::ChainLinkage(format!(
                "canonical block facts missing compact transaction at index {}",
                tx.index
            )));
        };
        if fact_tx.public_facts.transaction_id != tx.transaction_id {
            return Err(SettledSupplementSegmentError::ChainLinkage(format!(
                "canonical block facts txid disagrees with compact transaction at index {}",
                tx.index
            )));
        }
    }
    Ok(())
}

/// Decoded per-block sections carried by one `ZSTSUP01` block record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlockSupplementRecord {
    /// Tag-1 compact transparent supplement transactions ordered by `index`.
    pub transparent_transactions: Vec<CompactTransparentSupplementTx>,
    /// Optional Tag-2 extensible canonical block/transaction supplement metadata.
    pub canonical_metadata: Option<CanonicalBlockSupplement>,
}

/// Reconstructs exact [`CanonicalBlockFacts`] from a [`BlockHeaderArtifact`] and
/// a decoded [`BlockSupplementRecord`].
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError::PayloadIntegrity`] when Tag 2 is
/// missing, transaction positions disagree, or Tag 1 and Tag 2 conflict.
pub fn reconstruct_canonical_block_facts(
    block_header: BlockHeaderArtifact,
    record: &BlockSupplementRecord,
) -> Result<CanonicalBlockFacts, SettledSupplementSegmentError> {
    let canonical = record.canonical_metadata.as_ref().ok_or_else(|| {
        SettledSupplementSegmentError::PayloadIntegrity(
            "supplement block record is missing Tag 2 canonical metadata".to_owned(),
        )
    })?;
    ensure_strictly_ascending_transparent(&record.transparent_transactions)?;
    let mut transactions = Vec::with_capacity(canonical.transactions.len());
    let mut sup_cursor = 0_usize;
    for (pos, tx_sup) in canonical.transactions.iter().enumerate() {
        let expected_idx = u64::try_from(pos).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat(
                "canonical transaction index exceeds u64".to_owned(),
            )
        })?;
        if tx_sup.tx_index != expected_idx {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                "Tag 2 transaction index {} disagrees with canonical position {expected_idx}",
                tx_sup.tx_index
            )));
        }
        if tx_sup.public_facts.orchard_anchor != tx_sup.shielded_anchors.orchard {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "Tag 2 public_facts.orchard_anchor disagrees with shielded_anchors".to_owned(),
            ));
        }
        if tx_sup.public_facts.version == TransactionVersion::V7
            && tx_sup.public_facts.zip233_amount_zat != tx_sup.fee_and_burn.burn_zat
        {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "Tag 2 public_facts.zip233_amount_zat disagrees with fee_and_burn.burn_zat"
                    .to_owned(),
            ));
        }
        if tx_sup.public_facts.version != TransactionVersion::V7
            && tx_sup.public_facts.zip233_amount_zat.is_some()
        {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "Tag 2 zip233_amount_zat requires a version 7 transaction".to_owned(),
            ));
        }
        let matched_sup = match_transparent_supplement_tx(
            &record.transparent_transactions,
            &mut sup_cursor,
            tx_sup.tx_index,
        )?;
        if let Some(sup_tx) = matched_sup
            && sup_tx.transaction_id != tx_sup.public_facts.transaction_id
        {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "Tag 1 and Tag 2 disagree on transaction_id".to_owned(),
            ));
        }
        transactions.push(reconstruct_tx_facts(tx_sup, matched_sup)?);
    }
    if sup_cursor != record.transparent_transactions.len() {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 1 contains transparent transaction missing from Tag 2 canonical metadata"
                .to_owned(),
        ));
    }
    Ok(CanonicalBlockFacts {
        block_header,
        serialized_bytes_digest: canonical.serialized_bytes_digest,
        transactions,
    })
}

fn ensure_strictly_ascending_transparent(
    transparent: &[CompactTransparentSupplementTx],
) -> Result<(), SettledSupplementSegmentError> {
    if transparent
        .windows(2)
        .any(|pair| pair[0].index >= pair[1].index)
    {
        return Err(SettledSupplementSegmentError::InvalidFormat(
            "Tag 1 transparent supplement transactions must be strictly ascending by index"
                .to_owned(),
        ));
    }
    Ok(())
}

fn match_transparent_supplement_tx<'a>(
    transparent: &'a [CompactTransparentSupplementTx],
    sup_cursor: &mut usize,
    tx_index: u64,
) -> Result<Option<&'a CompactTransparentSupplementTx>, SettledSupplementSegmentError> {
    let Some(sup_tx) = transparent.get(*sup_cursor) else {
        return Ok(None);
    };
    if sup_tx.index < tx_index {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 1 transparent transaction index precedes Tag 2 canonical metadata".to_owned(),
        ));
    }
    if sup_tx.index == tx_index {
        *sup_cursor += 1;
        Ok(Some(sup_tx))
    } else {
        Ok(None)
    }
}

fn reconstruct_tx_facts(
    tx_sup: &CanonicalTransactionSupplement,
    matched_sup: Option<&CompactTransparentSupplementTx>,
) -> Result<CanonicalTransactionFacts, SettledSupplementSegmentError> {
    let (transparent_inputs, transparent_outputs) =
        if let Some(explicit) = &tx_sup.explicit_transparent_facts {
            (
                explicit.transparent_inputs.clone(),
                explicit.transparent_outputs.clone(),
            )
        } else if let Some(sup_tx) = matched_sup {
            (
                derive_transparent_input_facts(&sup_tx.transparent_inputs)?,
                derive_transparent_output_facts(&sup_tx.transparent_outputs)?,
            )
        } else {
            (Vec::new(), Vec::new())
        };
    let facts = CanonicalTransactionFacts {
        public_facts: tx_sup.public_facts.clone(),
        serialized_bytes_digest: tx_sup.serialized_bytes_digest,
        intrinsic_value_balances: tx_sup.intrinsic_value_balances,
        transparent_inputs,
        transparent_outputs,
        post_quantum_inputs: tx_sup
            .version_7_facts
            .as_ref()
            .map_or_else(Vec::new, |facts| facts.post_quantum_inputs.clone()),
        lockbox_deposits: tx_sup
            .version_7_facts
            .as_ref()
            .map_or_else(Vec::new, |facts| facts.lockbox_deposits.clone()),
    };
    if encode_canonical_fee_facts(facts.fee_facts()) != tx_sup.encoded_fee_facts {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 2 fee facts disagree with the reconstructed transaction".to_owned(),
        ));
    }
    Ok(facts)
}

/// Authenticated block envelope identity pinned inside each `ZSTSUP01` block record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BlockEnvelopeIdentity {
    /// Block height in canonical consensus order.
    pub height: BlockHeight,
    /// Wire-order block hash.
    pub block_hash_wire: [u8; 32],
    /// Wire-order previous block hash.
    pub prev_hash_wire: [u8; 32],
    /// Block header timestamp in seconds.
    pub block_time: u32,
}

fn advance_compact_tx_lookup<'a>(
    compact_txs: &'a [CompactTransaction],
    cursor: &mut usize,
    tx_index: u64,
) -> Option<&'a CompactTransaction> {
    while *cursor < compact_txs.len() && compact_txs[*cursor].index < tx_index {
        *cursor += 1;
    }
    if *cursor < compact_txs.len() && compact_txs[*cursor].index == tx_index {
        Some(&compact_txs[*cursor])
    } else {
        None
    }
}

fn compact_tx_parts(
    compact_tx: &CompactTransaction,
) -> (
    Option<u64>,
    &[CompactTransparentInput],
    &[CompactTransparentOutput],
) {
    (
        compact_tx.data.fee_zat,
        compact_tx.data.transparent_inputs.as_slice(),
        compact_tx.data.transparent_outputs.as_slice(),
    )
}

fn transaction_supplement_from_facts(
    tx_index: u64,
    tx_facts: &CanonicalTransactionFacts,
    matched_compact_tx: Option<&CompactTransaction>,
) -> Result<CanonicalTransactionSupplement, SettledSupplementSegmentError> {
    let (fee_zat, compact_inputs, compact_outputs) =
        matched_compact_tx.map_or((None, &[][..], &[][..]), compact_tx_parts);
    let inputs_match =
        matches_derived_transparent_inputs(&tx_facts.transparent_inputs, compact_inputs)?;
    let matches_tag1 = inputs_match
        && matches_derived_transparent_outputs(&tx_facts.transparent_outputs, compact_outputs)?;
    let explicit_transparent_facts = if matches_tag1 {
        None
    } else {
        Some(ExplicitTransparentFacts {
            transparent_inputs: tx_facts.transparent_inputs.clone(),
            transparent_outputs: tx_facts.transparent_outputs.clone(),
        })
    };
    Ok(CanonicalTransactionSupplement {
        tx_index,
        public_facts: tx_facts.public_facts.clone(),
        serialized_bytes_digest: tx_facts.serialized_bytes_digest,
        intrinsic_value_balances: tx_facts.intrinsic_value_balances,
        shielded_anchors: SupplementShieldedAnchors {
            orchard: tx_facts.public_facts.orchard_anchor,
            ironwood: None,
            sapling: None,
        },
        encoded_fee_facts: encode_canonical_fee_facts(tx_facts.fee_facts()),
        fee_and_burn: SupplementTxFeeAndBurn {
            fee_zat,
            burn_zat: tx_facts.public_facts.zip233_amount_zat,
        },
        explicit_transparent_facts,
        version_7_facts: (!tx_facts.post_quantum_inputs.is_empty()
            || !tx_facts.lockbox_deposits.is_empty())
        .then(|| Version7TransactionFacts {
            post_quantum_inputs: tx_facts.post_quantum_inputs.clone(),
            lockbox_deposits: tx_facts.lockbox_deposits.clone(),
        }),
    })
}

fn matches_derived_transparent_inputs(
    facts_inputs: &[TransparentInputFact],
    compact_inputs: &[CompactTransparentInput],
) -> Result<bool, SettledSupplementSegmentError> {
    if facts_inputs.len() != compact_inputs.len() {
        return Ok(false);
    }
    for (idx, (fact_in, compact_in)) in facts_inputs.iter().zip(compact_inputs).enumerate() {
        let expected_index = u32::try_from(idx).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat(
                "transparent input index exceeds u32".to_owned(),
            )
        })?;
        if fact_in.input_index != expected_index
            || fact_in.spent_outpoint.transaction_id != compact_in.previous_transaction_id
            || fact_in.spent_outpoint.output_index != compact_in.previous_output_index
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn matches_derived_transparent_outputs(
    facts_outputs: &[TransparentOutputFact],
    compact_outputs: &[CompactTransparentOutput],
) -> Result<bool, SettledSupplementSegmentError> {
    if facts_outputs.len() != compact_outputs.len() {
        return Ok(false);
    }
    for (idx, (fact_out, compact_out)) in facts_outputs.iter().zip(compact_outputs).enumerate() {
        let expected_index = u32::try_from(idx).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat(
                "transparent output index exceeds u32".to_owned(),
            )
        })?;
        if fact_out.output_index != expected_index
            || fact_out.value_zat != compact_out.value_zat
            || fact_out.script_pub_key() != Some(compact_out.script_pub_key.as_slice())
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn derive_transparent_input_facts(
    compact_inputs: &[CompactTransparentInput],
) -> Result<Vec<TransparentInputFact>, SettledSupplementSegmentError> {
    let mut derived = Vec::with_capacity(compact_inputs.len());
    for (idx, compact_in) in compact_inputs.iter().enumerate() {
        let input_index = u32::try_from(idx).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat(
                "transparent input index exceeds u32".to_owned(),
            )
        })?;
        derived.push(TransparentInputFact::new(
            input_index,
            TransparentOutPoint::new(
                compact_in.previous_transaction_id,
                compact_in.previous_output_index,
            ),
        ));
    }
    Ok(derived)
}

fn derive_transparent_output_facts(
    compact_outputs: &[CompactTransparentOutput],
) -> Result<Vec<TransparentOutputFact>, SettledSupplementSegmentError> {
    let mut derived = Vec::with_capacity(compact_outputs.len());
    for (idx, compact_out) in compact_outputs.iter().enumerate() {
        let output_index = u32::try_from(idx).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat(
                "transparent output index exceeds u32".to_owned(),
            )
        })?;
        derived.push(TransparentOutputFact::script(
            output_index,
            compact_out.value_zat,
            compact_out.script_pub_key.clone(),
        ));
    }
    Ok(derived)
}

/// Extracts Tag-1 compact transparent supplement entries from a [`CompactBlock`].
#[must_use]
pub fn transparent_supplement_from_compact(
    block: &CompactBlock,
) -> Vec<CompactTransparentSupplementTx> {
    block
        .transactions()
        .iter()
        .filter(|tx| {
            let has_transparent =
                !tx.data.transparent_inputs.is_empty() || !tx.data.transparent_outputs.is_empty();
            let has_pq =
                !tx.data.post_quantum_inputs.is_empty() || !tx.data.post_quantum_outputs.is_empty();
            let has_shielded = !tx.data.sapling_spends.is_empty()
                || !tx.data.sapling_outputs.is_empty()
                || !tx.data.orchard_actions.is_empty()
                || !tx.data.ironwood_actions.is_empty();
            has_transparent || has_pq || tx.data.fee_zat.is_some() || !has_shielded
        })
        .map(|tx| CompactTransparentSupplementTx {
            index: tx.index,
            transaction_id: tx.transaction_id,
            fee_zat: tx.data.fee_zat,
            transparent_inputs: tx.data.transparent_inputs.clone(),
            transparent_outputs: tx.data.transparent_outputs.clone(),
            post_quantum_inputs: tx.data.post_quantum_inputs.clone(),
            post_quantum_outputs: tx.data.post_quantum_outputs.clone(),
        })
        .collect()
}

/// Encodes one [`BlockSupplementRecord`] with its envelope identity into raw
/// bytes and `ZSTSUP01` row flags.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError`] on unsorted transactions,
/// Tag-1/Tag-2 disagreements, or size overflow.
pub fn encode_block_record(
    identity: BlockEnvelopeIdentity,
    record: &BlockSupplementRecord,
) -> Result<(Vec<u8>, u8), SettledSupplementSegmentError> {
    let mut encoded = Vec::with_capacity(BLOCK_ENVELOPE_HEADER_LEN + 64);
    encoded.push(BLOCK_ENVELOPE_VERSION_V1);
    encoded.push(0);
    encoded.extend_from_slice(&identity.height.value().to_be_bytes());
    encoded.extend_from_slice(&identity.block_hash_wire);
    encoded.extend_from_slice(&identity.prev_hash_wire);
    encoded.extend_from_slice(&identity.block_time.to_be_bytes());

    let tag1 = encode_tag1_section(&record.transparent_transactions)?;
    append_section(
        &mut encoded,
        SECTION_TAG_TRANSPARENT_SUPPLEMENT,
        TAG1_SECTION_VERSION,
        &tag1,
    )?;
    let mut row_flags = 0_u8;
    if record_has_transparent(&record.transparent_transactions) {
        row_flags |= ROW_FLAG_HAS_TRANSPARENT;
    }
    if record_has_pq(&record.transparent_transactions) {
        row_flags |= ROW_FLAG_HAS_PQ_TRANSPARENT;
    }
    if let Some(canonical) = &record.canonical_metadata {
        let tag2 = encode_tag2_section(canonical)?;
        append_section(
            &mut encoded,
            SECTION_TAG_CANONICAL_METADATA,
            TAG2_SECTION_VERSION,
            &tag2,
        )?;
        row_flags |= ROW_FLAG_HAS_CANONICAL_METADATA;
    }
    if record_has_wide_fee(
        &record.transparent_transactions,
        record.canonical_metadata.as_ref(),
    ) {
        row_flags |= ROW_FLAG_HAS_WIDE_FEE;
    }
    verify_decoded_record_consistency(
        &record.transparent_transactions,
        record.canonical_metadata.as_ref(),
        row_flags,
    )?;
    Ok((encoded, row_flags))
}

fn append_section(
    out: &mut Vec<u8>,
    tag: u16,
    section_version: u16,
    payload: &[u8],
) -> Result<(), SettledSupplementSegmentError> {
    let len_u32 = u32::try_from(payload.len()).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("supplement section exceeds u32".to_owned())
    })?;
    out.extend_from_slice(&tag.to_be_bytes());
    out.extend_from_slice(&section_version.to_be_bytes());
    out.push(0);
    out.extend_from_slice(&len_u32.to_be_bytes());
    out.extend_from_slice(payload);
    Ok(())
}

/// Decodes only the Tag-1 transparent supplement section from a `ZSTSUP01`
/// block record.
///
/// Still validates envelope identity, section framing, tag ordering and
/// uniqueness, Tag-2 section bounds, and row-flag consistency.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError`] on malformed framing, envelope
/// disagreement, duplicate or unknown mandatory tags, or flag mismatch.
pub fn decode_tag1_only_record(
    raw: &[u8],
    expected: BlockEnvelopeIdentity,
    expected_row_flags: u8,
) -> Result<Vec<CompactTransparentSupplementTx>, SettledSupplementSegmentError> {
    if (expected_row_flags & !ROW_KNOWN_FLAGS) != 0 {
        return Err(SettledSupplementSegmentError::InvalidFormat(format!(
            "unknown row flags {expected_row_flags:#04x}"
        )));
    }
    let mut cursor = raw;
    check_block_envelope_header(&mut cursor, expected)?;
    let (transparent_transactions, saw_tag2) = decode_tag1_section_only(&mut cursor)?;
    let has_transparent = (expected_row_flags & ROW_FLAG_HAS_TRANSPARENT) != 0;
    let has_canonical = (expected_row_flags & ROW_FLAG_HAS_CANONICAL_METADATA) != 0;
    let has_wide_fee = (expected_row_flags & ROW_FLAG_HAS_WIDE_FEE) != 0;
    let has_pq = (expected_row_flags & ROW_FLAG_HAS_PQ_TRANSPARENT) != 0;
    let tag1_has_wide_fee = record_has_wide_fee(&transparent_transactions, None);
    if record_has_transparent(&transparent_transactions) != has_transparent
        || record_has_pq(&transparent_transactions) != has_pq
        || saw_tag2 != has_canonical
        || (!saw_tag2 && tag1_has_wide_fee != has_wide_fee)
        || (saw_tag2 && tag1_has_wide_fee && !has_wide_fee)
    {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "supplement block sections disagree with row index flags".to_owned(),
        ));
    }
    Ok(transparent_transactions)
}

/// Decodes and validates one decompressed `ZSTSUP01` block record against
/// `expected` envelope identity and `expected_row_flags`.
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError`] on unknown flags, envelope
/// identity mismatch, corrupt sections, or Tag-1/Tag-2 conflict.
pub fn decode_block_record(
    raw: &[u8],
    expected: BlockEnvelopeIdentity,
    expected_row_flags: u8,
) -> Result<BlockSupplementRecord, SettledSupplementSegmentError> {
    if (expected_row_flags & !ROW_KNOWN_FLAGS) != 0 {
        return Err(SettledSupplementSegmentError::InvalidFormat(format!(
            "unknown row flags {expected_row_flags:#04x}"
        )));
    }
    let mut cursor = raw;
    check_block_envelope_header(&mut cursor, expected)?;
    let (transparent_transactions, canonical_metadata) = decode_sections(&mut cursor)?;
    verify_decoded_record_consistency(
        &transparent_transactions,
        canonical_metadata.as_ref(),
        expected_row_flags,
    )?;
    Ok(BlockSupplementRecord {
        transparent_transactions,
        canonical_metadata,
    })
}

fn check_block_envelope_header(
    cursor: &mut &[u8],
    expected: BlockEnvelopeIdentity,
) -> Result<(), SettledSupplementSegmentError> {
    let version = read_u8(cursor, "envelope version")?;
    if version != BLOCK_ENVELOPE_VERSION_V1 {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "unsupported supplement block envelope version {version}"
        )));
    }
    let flags = read_u8(cursor, "envelope flags")?;
    if flags != 0 {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "unsupported supplement block envelope flags {flags:#04x}"
        )));
    }
    let height = read_u32(cursor, "envelope height")?;
    let block_hash = read_array::<32>(cursor, "envelope block hash")?;
    let prev_hash = read_array::<32>(cursor, "envelope prev hash")?;
    let block_time = read_u32(cursor, "envelope block time")?;
    if height != expected.height.value()
        || block_hash != expected.block_hash_wire
        || prev_hash != expected.prev_hash_wire
        || block_time != expected.block_time
    {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "supplement block envelope identity disagrees with row index".to_owned(),
        ));
    }
    Ok(())
}

fn decode_tag1_section_only(
    cursor: &mut &[u8],
) -> Result<(Vec<CompactTransparentSupplementTx>, bool), SettledSupplementSegmentError> {
    let mut tag1: Option<Vec<CompactTransparentSupplementTx>> = None;
    let mut saw_tag2 = false;
    while !cursor.is_empty() {
        let (tag, section_version, payload) = read_section_frame(cursor)?;
        match tag {
            SECTION_TAG_TRANSPARENT_SUPPLEMENT => {
                if tag1.is_some() {
                    return Err(SettledSupplementSegmentError::PayloadIntegrity(
                        "duplicate Tag 1 section in block record".to_owned(),
                    ));
                }
                if section_version != TAG1_SECTION_VERSION {
                    return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                        "unsupported Tag 1 section version {section_version}"
                    )));
                }
                tag1 = Some(decode_tag1_section(payload)?);
            }
            SECTION_TAG_CANONICAL_METADATA => {
                if saw_tag2 {
                    return Err(SettledSupplementSegmentError::PayloadIntegrity(
                        "duplicate Tag 2 section in block record".to_owned(),
                    ));
                }
                if section_version != TAG2_SECTION_VERSION {
                    return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                        "unsupported Tag 2 section version {section_version}"
                    )));
                }
                saw_tag2 = true;
            }
            unknown if (unknown & SECTION_TAG_OPTIONAL_MASK) != 0 => {}
            mandatory => {
                return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "unknown mandatory supplement section tag {mandatory}"
                )));
            }
        }
    }
    let transparent = tag1.ok_or_else(|| {
        SettledSupplementSegmentError::PayloadIntegrity(
            "supplement block record is missing mandatory Tag 1 section".to_owned(),
        )
    })?;
    Ok((transparent, saw_tag2))
}

fn read_section_frame<'a>(
    cursor: &mut &'a [u8],
) -> Result<(u16, u16, &'a [u8]), SettledSupplementSegmentError> {
    let tag = read_u16(cursor, "section tag")?;
    let section_version = read_u16(cursor, "section version")?;
    let section_flags = read_u8(cursor, "section flags")?;
    if section_flags != 0 {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "unsupported supplement section flags {section_flags:#04x}"
        )));
    }
    let payload_len = usize::try_from(read_u32(cursor, "section length")?).map_err(|_| {
        SettledSupplementSegmentError::PayloadIntegrity("section length overflow".to_owned())
    })?;
    let payload = take_slice(cursor, payload_len, "section payload")?;
    Ok((tag, section_version, payload))
}

fn decode_sections(
    cursor: &mut &[u8],
) -> Result<
    (
        Vec<CompactTransparentSupplementTx>,
        Option<CanonicalBlockSupplement>,
    ),
    SettledSupplementSegmentError,
> {
    let mut tag1: Option<Vec<CompactTransparentSupplementTx>> = None;
    let mut tag2: Option<CanonicalBlockSupplement> = None;
    while !cursor.is_empty() {
        let (tag, section_version, payload) = read_section_frame(cursor)?;
        dispatch_section(tag, section_version, payload, &mut tag1, &mut tag2)?;
    }
    let transparent = tag1.ok_or_else(|| {
        SettledSupplementSegmentError::PayloadIntegrity(
            "supplement block record is missing mandatory Tag 1 section".to_owned(),
        )
    })?;
    Ok((transparent, tag2))
}

fn dispatch_section(
    tag: u16,
    section_version: u16,
    payload: &[u8],
    tag1: &mut Option<Vec<CompactTransparentSupplementTx>>,
    tag2: &mut Option<CanonicalBlockSupplement>,
) -> Result<(), SettledSupplementSegmentError> {
    match tag {
        SECTION_TAG_TRANSPARENT_SUPPLEMENT => {
            if tag1.is_some() {
                return Err(SettledSupplementSegmentError::PayloadIntegrity(
                    "duplicate Tag 1 section in block record".to_owned(),
                ));
            }
            if section_version != TAG1_SECTION_VERSION {
                return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "unsupported Tag 1 section version {section_version}"
                )));
            }
            *tag1 = Some(decode_tag1_section(payload)?);
        }
        SECTION_TAG_CANONICAL_METADATA => {
            if tag2.is_some() {
                return Err(SettledSupplementSegmentError::PayloadIntegrity(
                    "duplicate Tag 2 section in block record".to_owned(),
                ));
            }
            if section_version != TAG2_SECTION_VERSION {
                return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "unsupported Tag 2 section version {section_version}"
                )));
            }
            *tag2 = Some(decode_tag2_section(payload)?);
        }
        unknown if (unknown & SECTION_TAG_OPTIONAL_MASK) != 0 => {}
        mandatory => {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                "unknown mandatory supplement section tag {mandatory}"
            )));
        }
    }
    Ok(())
}

fn record_has_transparent(transparent: &[CompactTransparentSupplementTx]) -> bool {
    transparent.iter().any(|tx| {
        !tx.transparent_inputs.is_empty()
            || !tx.transparent_outputs.is_empty()
            || (tx.post_quantum_inputs.is_empty() && tx.post_quantum_outputs.is_empty())
    })
}

fn record_has_pq(transparent: &[CompactTransparentSupplementTx]) -> bool {
    transparent
        .iter()
        .any(|tx| !tx.post_quantum_inputs.is_empty() || !tx.post_quantum_outputs.is_empty())
}

fn verify_decoded_record_consistency(
    transparent: &[CompactTransparentSupplementTx],
    canonical: Option<&CanonicalBlockSupplement>,
    expected_row_flags: u8,
) -> Result<(), SettledSupplementSegmentError> {
    let has_transparent = (expected_row_flags & ROW_FLAG_HAS_TRANSPARENT) != 0;
    let has_canonical = (expected_row_flags & ROW_FLAG_HAS_CANONICAL_METADATA) != 0;
    let has_wide_fee = (expected_row_flags & ROW_FLAG_HAS_WIDE_FEE) != 0;
    let has_pq = (expected_row_flags & ROW_FLAG_HAS_PQ_TRANSPARENT) != 0;
    if record_has_transparent(transparent) != has_transparent
        || record_has_pq(transparent) != has_pq
        || canonical.is_some() != has_canonical
        || record_has_wide_fee(transparent, canonical) != has_wide_fee
    {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "supplement block sections disagree with row index flags".to_owned(),
        ));
    }
    let Some(canonical_block) = canonical else {
        return Ok(());
    };
    let mut meta_idx = 0_usize;
    let metas = &canonical_block.transactions;
    for sup_tx in transparent {
        while meta_idx < metas.len() && metas[meta_idx].tx_index < sup_tx.index {
            meta_idx += 1;
        }
        if meta_idx < metas.len() && metas[meta_idx].tx_index == sup_tx.index {
            if metas[meta_idx].public_facts.transaction_id != sup_tx.transaction_id {
                return Err(SettledSupplementSegmentError::PayloadIntegrity(
                    "Tag 1 and Tag 2 disagree on transaction_id".to_owned(),
                ));
            }
            if let (Some(sup_fee), Some(tag2_fee)) =
                (sup_tx.fee_zat, metas[meta_idx].fee_and_burn.fee_zat)
                && tag2_fee != sup_fee
            {
                return Err(SettledSupplementSegmentError::PayloadIntegrity(
                    "Tag 1 and Tag 2 disagree on fee_zat".to_owned(),
                ));
            }
        }
    }
    Ok(())
}

fn record_has_wide_fee(
    transparent: &[CompactTransparentSupplementTx],
    canonical: Option<&CanonicalBlockSupplement>,
) -> bool {
    transparent
        .iter()
        .any(|tx| tx.fee_zat.is_some_and(|fee| u32::try_from(fee).is_err()))
        || canonical.is_some_and(|canonical_block| {
            canonical_block.transactions.iter().any(|tx| {
                tx.fee_and_burn
                    .fee_zat
                    .is_some_and(|fee| u32::try_from(fee).is_err())
            })
        })
}

fn encode_tag1_section(
    txs: &[CompactTransparentSupplementTx],
) -> Result<Vec<u8>, SettledSupplementSegmentError> {
    let tx_count = u32::try_from(txs.len()).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("Tag 1 transaction count overflow".to_owned())
    })?;
    let mut out = Vec::with_capacity(4 + txs.len() * 48);
    out.extend_from_slice(&tx_count.to_be_bytes());
    let mut prev_index: Option<u64> = None;
    for tx in txs {
        if prev_index.is_some_and(|prev| tx.index <= prev) {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "Tag 1 transactions must be strictly ascending by index".to_owned(),
            ));
        }
        prev_index = Some(tx.index);
        encode_tag1_tx(&mut out, tx)?;
    }
    Ok(out)
}

fn encode_tag1_tx(
    out: &mut Vec<u8>,
    tx: &CompactTransparentSupplementTx,
) -> Result<(), SettledSupplementSegmentError> {
    out.extend_from_slice(&tx.index.to_be_bytes());
    out.extend_from_slice(&encode_internal_transaction_id(tx.transaction_id));
    encode_optional_u64(out, tx.fee_zat);
    let vin_count = u32::try_from(tx.transparent_inputs.len()).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("Tag 1 vin count overflow".to_owned())
    })?;
    out.extend_from_slice(&vin_count.to_be_bytes());
    for tx_in in &tx.transparent_inputs {
        out.extend_from_slice(&encode_internal_transaction_id(
            tx_in.previous_transaction_id,
        ));
        out.extend_from_slice(&tx_in.previous_output_index.to_be_bytes());
    }
    let vout_count = u32::try_from(tx.transparent_outputs.len()).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("Tag 1 vout count overflow".to_owned())
    })?;
    out.extend_from_slice(&vout_count.to_be_bytes());
    for tx_out in &tx.transparent_outputs {
        out.extend_from_slice(&tx_out.value_zat.to_be_bytes());
        let script_len = u32::try_from(tx_out.script_pub_key.len()).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat("scriptPubKey length overflow".to_owned())
        })?;
        out.extend_from_slice(&script_len.to_be_bytes());
        out.extend_from_slice(&tx_out.script_pub_key);
    }
    let pq_vin_count = u32::try_from(tx.post_quantum_inputs.len()).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("Tag 1 pq_vin count overflow".to_owned())
    })?;
    out.extend_from_slice(&pq_vin_count.to_be_bytes());
    for tx_in in &tx.post_quantum_inputs {
        out.extend_from_slice(&encode_internal_transaction_id(
            tx_in.previous_transaction_id,
        ));
        out.extend_from_slice(&tx_in.previous_output_index.to_be_bytes());
    }
    let pq_vout_count = u32::try_from(tx.post_quantum_outputs.len()).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("Tag 1 pq_vout count overflow".to_owned())
    })?;
    out.extend_from_slice(&pq_vout_count.to_be_bytes());
    for tx_out in &tx.post_quantum_outputs {
        out.extend_from_slice(&tx_out.value_zat.to_be_bytes());
        out.push(tx_out.format);
        out.push(tx_out.scheme);
        out.extend_from_slice(&tx_out.commitment);
    }
    Ok(())
}

fn decode_tag1_section(
    payload: &[u8],
) -> Result<Vec<CompactTransparentSupplementTx>, SettledSupplementSegmentError> {
    let mut cursor = payload;
    let tx_count = usize::try_from(read_u32(&mut cursor, "Tag 1 tx count")?).map_err(|_| {
        SettledSupplementSegmentError::PayloadIntegrity("Tag 1 tx count overflow".to_owned())
    })?;
    let min_tx_bytes = 8 + 32 + 1 + 4 + 4 + 4 + 4;
    if tx_count > cursor.len() / min_tx_bytes {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 1 tx count exceeds remaining section bytes".to_owned(),
        ));
    }
    let mut txs = Vec::with_capacity(tx_count);
    let mut prev_index: Option<u64> = None;
    for _ in 0..tx_count {
        let tx = decode_tag1_tx(&mut cursor)?;
        if prev_index.is_some_and(|prev| tx.index <= prev) {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "Tag 1 transactions are not strictly ascending by index".to_owned(),
            ));
        }
        prev_index = Some(tx.index);
        txs.push(tx);
    }
    reject_trailing_bytes(cursor, "Tag 1")?;
    Ok(txs)
}

fn decode_tag1_tx(
    cursor: &mut &[u8],
) -> Result<CompactTransparentSupplementTx, SettledSupplementSegmentError> {
    let index = read_u64(cursor, "Tag 1 tx index")?;
    let txid_bytes = read_array::<32>(cursor, "Tag 1 txid")?;
    let transaction_id = decode_internal_transaction_id(&txid_bytes).map_err(|err| {
        SettledSupplementSegmentError::PayloadIntegrity(format!("invalid Tag 1 txid: {err}"))
    })?;
    let fee_zat = read_optional_u64(cursor, "Tag 1 fee_zat")?;
    let transparent_inputs = decode_tag1_inputs(cursor)?;
    let transparent_outputs = decode_tag1_outputs(cursor)?;
    let post_quantum_inputs = decode_tag1_inputs(cursor)?;
    let post_quantum_outputs = decode_tag1_pq_outputs(cursor)?;
    Ok(CompactTransparentSupplementTx {
        index,
        transaction_id,
        fee_zat,
        transparent_inputs,
        transparent_outputs,
        post_quantum_inputs,
        post_quantum_outputs,
    })
}

fn decode_tag1_inputs(
    cursor: &mut &[u8],
) -> Result<Vec<CompactTransparentInput>, SettledSupplementSegmentError> {
    let vin_count = usize::try_from(read_u32(cursor, "Tag 1 vin count")?).map_err(|_| {
        SettledSupplementSegmentError::PayloadIntegrity("Tag 1 vin count overflow".to_owned())
    })?;
    let entry_bytes = 36_usize;
    if vin_count > cursor.len() / entry_bytes {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 1 vin count exceeds remaining section bytes".to_owned(),
        ));
    }
    let mut inputs = Vec::with_capacity(vin_count);
    for _ in 0..vin_count {
        let prev_bytes = read_array::<32>(cursor, "Tag 1 prevout_txid")?;
        let previous_transaction_id =
            decode_internal_transaction_id(&prev_bytes).map_err(|err| {
                SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "invalid Tag 1 prevout_txid: {err}"
                ))
            })?;
        let previous_output_index = read_u32(cursor, "Tag 1 prevout_index")?;
        inputs.push(CompactTransparentInput {
            previous_transaction_id,
            previous_output_index,
        });
    }
    Ok(inputs)
}

fn decode_tag1_outputs(
    cursor: &mut &[u8],
) -> Result<Vec<CompactTransparentOutput>, SettledSupplementSegmentError> {
    let vout_count = usize::try_from(read_u32(cursor, "Tag 1 vout count")?).map_err(|_| {
        SettledSupplementSegmentError::PayloadIntegrity("Tag 1 vout count overflow".to_owned())
    })?;
    let min_entry_bytes = 12_usize;
    if vout_count > cursor.len() / min_entry_bytes {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 1 vout count exceeds remaining section bytes".to_owned(),
        ));
    }
    let mut outputs = Vec::with_capacity(vout_count);
    for _ in 0..vout_count {
        let amount_zat = read_u64(cursor, "Tag 1 vout value_zat")?;
        let script_len =
            usize::try_from(read_u32(cursor, "Tag 1 script length")?).map_err(|_| {
                SettledSupplementSegmentError::PayloadIntegrity(
                    "Tag 1 script length overflow".to_owned(),
                )
            })?;
        let script_slice = take_slice(cursor, script_len, "Tag 1 script_pub_key")?;
        outputs.push(CompactTransparentOutput {
            value_zat: amount_zat,
            script_pub_key: script_slice.to_vec(),
        });
    }
    Ok(outputs)
}

fn decode_tag1_pq_outputs(
    cursor: &mut &[u8],
) -> Result<Vec<PostQuantumOutput>, SettledSupplementSegmentError> {
    let pq_vout_count =
        usize::try_from(read_u32(cursor, "Tag 1 pq_vout count")?).map_err(|_| {
            SettledSupplementSegmentError::PayloadIntegrity(
                "Tag 1 pq_vout count overflow".to_owned(),
            )
        })?;
    let entry_bytes = 8 + 1 + 1 + 32;
    if pq_vout_count > cursor.len() / entry_bytes {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 1 pq_vout count exceeds remaining section bytes".to_owned(),
        ));
    }
    let mut outputs = Vec::with_capacity(pq_vout_count);
    for _ in 0..pq_vout_count {
        let value_zat = read_u64(cursor, "Tag 1 pq_vout value_zat")?;
        let format = read_u8(cursor, "Tag 1 pq_vout format")?;
        let scheme = read_u8(cursor, "Tag 1 pq_vout scheme")?;
        let commitment = read_array::<32>(cursor, "Tag 1 pq_vout commitment")?;
        outputs.push(PostQuantumOutput {
            value_zat,
            format,
            scheme,
            commitment,
        });
    }
    Ok(outputs)
}

fn encode_tag2_section(
    canonical: &CanonicalBlockSupplement,
) -> Result<Vec<u8>, SettledSupplementSegmentError> {
    let tx_count = u32::try_from(canonical.transactions.len()).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("Tag 2 transaction count overflow".to_owned())
    })?;
    let mut out = Vec::with_capacity(38 + canonical.transactions.len() * 128);
    out.extend_from_slice(&canonical.serialized_bytes_digest.as_bytes());
    out.extend_from_slice(&tx_count.to_be_bytes());
    let mut prev_index: Option<u64> = None;
    for tx in &canonical.transactions {
        if prev_index.is_some_and(|prev| tx.tx_index <= prev) {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "Tag 2 transactions must be strictly ascending by index".to_owned(),
            ));
        }
        if tx.public_facts.orchard_anchor != tx.shielded_anchors.orchard {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "Tag 2 public_facts.orchard_anchor disagrees with shielded_anchors".to_owned(),
            ));
        }
        if tx.public_facts.version == TransactionVersion::V7
            && tx.public_facts.zip233_amount_zat != tx.fee_and_burn.burn_zat
        {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "Tag 2 public_facts.zip233_amount_zat disagrees with fee_and_burn.burn_zat"
                    .to_owned(),
            ));
        }
        prev_index = Some(tx.tx_index);
        encode_tag2_tx(&mut out, tx)?;
    }
    out.extend_from_slice(&0_u16.to_be_bytes());
    Ok(out)
}

fn encode_tag2_tx(
    out: &mut Vec<u8>,
    tx: &CanonicalTransactionSupplement,
) -> Result<(), SettledSupplementSegmentError> {
    if let Some(violation) = tx.version_7_facts_violation() {
        return Err(SettledSupplementSegmentError::InvalidFormat(format!(
            "Tag 2 {violation}"
        )));
    }
    out.extend_from_slice(&tx.tx_index.to_be_bytes());
    encode_public_facts(out, &tx.public_facts)?;
    out.extend_from_slice(&tx.serialized_bytes_digest.as_bytes());
    encode_intrinsic_balances(out, tx.intrinsic_value_balances);
    encode_shielded_anchors(out, tx.shielded_anchors);
    encode_optional_u64(out, tx.fee_and_burn.fee_zat);
    encode_optional_u64(out, tx.fee_and_burn.burn_zat);
    let fee_len = u32::try_from(tx.encoded_fee_facts.len()).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("Tag 2 fee facts length overflow".to_owned())
    })?;
    out.extend_from_slice(&fee_len.to_be_bytes());
    out.extend_from_slice(&tx.encoded_fee_facts);
    encode_tag2_tx_ext_tlvs(
        out,
        tx.explicit_transparent_facts.as_ref(),
        tx.version_7_facts.as_ref(),
    )
}

fn has_post_quantum_output(outputs: &[TransparentOutputFact]) -> bool {
    outputs
        .iter()
        .any(|output| matches!(output.lock, TransparentLock::PostQuantum { .. }))
}

fn encode_tag2_tx_ext_tlvs(
    out: &mut Vec<u8>,
    explicit_transparent: Option<&ExplicitTransparentFacts>,
    version_7_facts: Option<&Version7TransactionFacts>,
) -> Result<(), SettledSupplementSegmentError> {
    let mut extensions = Vec::with_capacity(2);
    if let Some(explicit) = explicit_transparent {
        extensions.push((EXT_TAG_EXPLICIT_TRANSPARENT_FACTS, {
            let mut payload =
                Vec::with_capacity(explicit.encoded_len(SETTLED_EXPLICIT_FACTS_LIMITS)?);
            explicit.encode_into(&mut payload, SETTLED_EXPLICIT_FACTS_LIMITS)?;
            payload
        }));
    }
    if let Some(facts) = version_7_facts {
        extensions.push((EXT_TAG_VERSION_7_FACTS, encode_version_7_facts(facts)?));
    }
    let extension_count = u16::try_from(extensions.len()).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat("Tag 2 ext TLV count overflow".to_owned())
    })?;
    out.extend_from_slice(&extension_count.to_be_bytes());
    for (tag, payload) in extensions {
        let payload_len = u32::try_from(payload.len()).map_err(|_| {
            SettledSupplementSegmentError::InvalidFormat("Tag 2 tx ext TLV exceeds u32".to_owned())
        })?;
        out.extend_from_slice(&tag.to_be_bytes());
        out.extend_from_slice(&payload_len.to_be_bytes());
        out.extend_from_slice(&payload);
    }
    Ok(())
}

fn encode_version_7_facts(
    facts: &Version7TransactionFacts,
) -> Result<Vec<u8>, SettledSupplementSegmentError> {
    let deposit_count = u32::try_from(facts.lockbox_deposits.len()).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat(
            "Tag 2 lockbox deposit count overflow".to_owned(),
        )
    })?;
    let mut out = vec![VERSION_7_FACTS_VERSION_V1];
    encode_input_facts(&mut out, &facts.post_quantum_inputs)?;
    out.extend_from_slice(&deposit_count.to_be_bytes());
    for deposit in &facts.lockbox_deposits {
        out.extend_from_slice(&deposit.lockbox_id.to_be_bytes());
        out.extend_from_slice(&deposit.amount_zat.to_be_bytes());
    }
    Ok(out)
}

fn encode_input_facts(
    out: &mut Vec<u8>,
    inputs: &[TransparentInputFact],
) -> Result<(), SettledSupplementSegmentError> {
    if inputs.len() > MAX_EXPLICIT_TRANSPARENT_INPUTS {
        return Err(SettledSupplementSegmentError::InvalidFormat(
            "Tag 2 explicit transparent input count exceeds bounds".to_owned(),
        ));
    }
    let input_count = u32::try_from(inputs.len()).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat(
            "Tag 2 explicit transparent input count overflow".to_owned(),
        )
    })?;
    out.extend_from_slice(&input_count.to_be_bytes());
    for tx_in in inputs {
        out.extend_from_slice(&tx_in.input_index.to_be_bytes());
        out.extend_from_slice(&encode_internal_transaction_id(
            tx_in.spent_outpoint.transaction_id,
        ));
        out.extend_from_slice(&tx_in.spent_outpoint.output_index.to_be_bytes());
    }
    Ok(())
}

impl ExplicitTransparentFacts {
    /// Appends the versioned facts body to a record.
    ///
    /// # Errors
    ///
    /// Returns an error if a count or script exceeds the format limits.
    pub fn encode_into(
        &self,
        out: &mut Vec<u8>,
        limits: ExplicitTransparentFactsLimits,
    ) -> Result<(), SettledSupplementSegmentError> {
        let output_count = explicit_output_count(self.transparent_outputs.len(), limits)?;
        if self.transparent_inputs.len() > limits.input_count {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "explicit transparent input count exceeds bounds".to_owned(),
            ));
        }
        out.push(EXPLICIT_TRANSPARENT_FACTS_VERSION);
        encode_input_facts(out, &self.transparent_inputs)?;
        out.extend_from_slice(&output_count.to_be_bytes());
        for tx_out in &self.transparent_outputs {
            out.extend_from_slice(&tx_out.output_index.to_be_bytes());
            out.extend_from_slice(&tx_out.value_zat.to_be_bytes());
            match &tx_out.lock {
                TransparentLock::Script { script_pub_key, .. } => {
                    let script_len = explicit_script_len(script_pub_key.len(), limits)?;
                    out.push(OUTPUT_LOCK_SCRIPT);
                    out.extend_from_slice(&script_len.to_be_bytes());
                    out.extend_from_slice(script_pub_key);
                }
                TransparentLock::PostQuantum {
                    format,
                    scheme,
                    commitment,
                } => {
                    out.extend_from_slice(&[OUTPUT_LOCK_POST_QUANTUM, *format, *scheme]);
                    out.extend_from_slice(commitment);
                }
            }
        }
        Ok(())
    }

    /// Returns the encoded length of the versioned facts body.
    ///
    /// # Errors
    ///
    /// Returns an error if the length overflows or a count or script exceeds
    /// the enclosing format's limits.
    pub fn encoded_len(
        &self,
        limits: ExplicitTransparentFactsLimits,
    ) -> Result<usize, SettledSupplementSegmentError> {
        let _ = explicit_output_count(self.transparent_outputs.len(), limits)?;
        if self.transparent_inputs.len() > limits.input_count {
            return Err(SettledSupplementSegmentError::InvalidFormat(
                "explicit transparent input count exceeds bounds".to_owned(),
            ));
        }
        let mut bytes = self
            .transparent_inputs
            .len()
            .checked_mul(EXPLICIT_INPUT_BYTES)
            .and_then(|input_bytes| input_bytes.checked_add(9))
            .ok_or_else(explicit_facts_size_overflow)?;
        for output in &self.transparent_outputs {
            let lock_bytes = match &output.lock {
                TransparentLock::Script { script_pub_key, .. } => {
                    4 + explicit_script_len(script_pub_key.len(), limits)? as usize
                }
                TransparentLock::PostQuantum { .. } => 2 + 32,
            };
            bytes = bytes
                .checked_add(EXPLICIT_OUTPUT_HEADER_BYTES)
                .and_then(|bytes| bytes.checked_add(lock_bytes))
                .ok_or_else(explicit_facts_size_overflow)?;
        }
        Ok(bytes)
    }

    /// Reads one versioned facts body and advances the cursor past it.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed bytes or a post-quantum output in a
    /// transaction earlier than version 7.
    pub fn decode_prefix(
        cursor: &mut &[u8],
        is_version_7: bool,
        limits: ExplicitTransparentFactsLimits,
    ) -> Result<Self, SettledSupplementSegmentError> {
        read_explicit_transparent_facts_version(cursor)?;
        let mut input_body = read_explicit_input_body(cursor, limits.input_count)?;
        let transparent_inputs = decode_input_facts(&mut input_body)?;
        let mut transparent_outputs = Vec::new();
        visit_explicit_outputs(
            cursor,
            is_version_7,
            limits,
            |output_index, amount_zat, lock| {
                let output = match lock {
                    ExplicitOutputLock::Script(script) => {
                        TransparentOutputFact::script(output_index, amount_zat, script)
                    }
                    ExplicitOutputLock::PostQuantum {
                        format,
                        scheme,
                        commitment,
                    } => TransparentOutputFact::post_quantum(
                        output_index,
                        amount_zat,
                        format,
                        scheme,
                        commitment,
                    ),
                };
                transparent_outputs.push(output);
            },
        )?;
        Ok(Self {
            transparent_inputs,
            transparent_outputs,
        })
    }

    /// Validates and skips one versioned facts body without allocating rows.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed bytes or a post-quantum output in a
    /// transaction earlier than version 7.
    pub fn skip_prefix(
        cursor: &mut &[u8],
        is_version_7: bool,
        limits: ExplicitTransparentFactsLimits,
    ) -> Result<(), SettledSupplementSegmentError> {
        read_explicit_transparent_facts_version(cursor)?;
        let _ = read_explicit_input_body(cursor, limits.input_count)?;
        visit_explicit_outputs(cursor, is_version_7, limits, |_, _, _| {})
    }
}

fn explicit_facts_size_overflow() -> SettledSupplementSegmentError {
    SettledSupplementSegmentError::InvalidFormat(
        "explicit transparent facts size overflow".to_owned(),
    )
}

fn explicit_output_count(
    count: usize,
    limits: ExplicitTransparentFactsLimits,
) -> Result<u32, SettledSupplementSegmentError> {
    u32::try_from(count)
        .ok()
        .filter(|_| count <= limits.output_count)
        .ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat(
                "explicit transparent output count exceeds bounds".to_owned(),
            )
        })
}

fn explicit_script_len(
    len: usize,
    limits: ExplicitTransparentFactsLimits,
) -> Result<u32, SettledSupplementSegmentError> {
    u32::try_from(len)
        .ok()
        .filter(|_| len <= limits.script_bytes)
        .ok_or_else(|| {
            SettledSupplementSegmentError::InvalidFormat(
                "explicit script_pub_key length exceeds bounds".to_owned(),
            )
        })
}

fn encode_public_facts(
    out: &mut Vec<u8>,
    facts: &TransactionPublicFacts,
) -> Result<(), SettledSupplementSegmentError> {
    out.extend_from_slice(&encode_internal_transaction_id(facts.transaction_id));
    encode_optional_fixed(out, facts.auth_digest.map(encode_internal_auth_digest));
    encode_optional_fixed(out, facts.wtxid.map(encode_internal_wtxid));
    encode_tx_version(out, facts.version);
    if facts.version == TransactionVersion::V7 {
        encode_optional_u64(out, facts.explicit_fee_zat);
    } else if facts.explicit_fee_zat.is_some() {
        return Err(SettledSupplementSegmentError::InvalidFormat(
            "Tag 2 explicit fee requires a version 7 transaction".to_owned(),
        ));
    } else if facts.zip233_amount_zat.is_some() {
        return Err(SettledSupplementSegmentError::InvalidFormat(
            "Tag 2 zip233_amount_zat requires a version 7 transaction".to_owned(),
        ));
    }
    encode_optional_u32(out, facts.consensus_branch_id.map(ConsensusBranchId::value));
    encode_lock_time(out, facts.lock_time);
    encode_optional_u32(out, facts.expiry_height.map(BlockHeight::value));
    out.extend_from_slice(&facts.size_bytes.to_be_bytes());
    encode_counts(out, facts.counts);
    encode_optional_i64(out, facts.orchard_value_balance_zat);
    encode_optional_i64(out, facts.ironwood_value_balance_zat);
    out.push(privacy_shape_code(facts.privacy_shape));
    out.push(u8::from(facts.is_coinbase));
    encode_unsupported_sections(out, &facts.unsupported_sections)
}

fn encode_tx_version(out: &mut Vec<u8>, version: TransactionVersion) {
    out.push(encode_stored_transaction_version_kind(version));
    if let TransactionVersion::Unsupported {
        effective_version,
        version_group_id,
    } = version
    {
        out.extend_from_slice(&effective_version.to_be_bytes());
        encode_optional_u32(out, version_group_id);
    }
}

fn encode_lock_time(out: &mut Vec<u8>, lock_time: LockTime) {
    match lock_time {
        LockTime::Unlocked => out.push(1),
        LockTime::Height(height) => {
            out.push(2);
            out.extend_from_slice(&height.value().to_be_bytes());
        }
        LockTime::UnixSeconds(seconds) => {
            out.push(3);
            out.extend_from_slice(&seconds.to_be_bytes());
        }
    }
}

fn encode_counts(out: &mut Vec<u8>, counts: TransactionComponentCounts) {
    out.extend_from_slice(&counts.transparent_input_count.to_be_bytes());
    out.extend_from_slice(&counts.transparent_output_count.to_be_bytes());
    out.extend_from_slice(&counts.sapling_spend_count.to_be_bytes());
    out.extend_from_slice(&counts.sapling_output_count.to_be_bytes());
    out.extend_from_slice(&counts.orchard_action_count.to_be_bytes());
    out.extend_from_slice(&counts.ironwood_action_count.to_be_bytes());
    out.extend_from_slice(&counts.sprout_joinsplit_count.to_be_bytes());
    out.extend_from_slice(&counts.transparent_legacy_input_size_bytes.to_be_bytes());
    out.extend_from_slice(&counts.transparent_pq_input_size_bytes.to_be_bytes());
    out.extend_from_slice(&counts.transparent_output_size_bytes.to_be_bytes());
}

const fn privacy_shape_code(shape: PrivacyShape) -> u8 {
    match shape {
        PrivacyShape::TransparentOnly => 1,
        PrivacyShape::Shielding => 2,
        PrivacyShape::Deshielding => 3,
        PrivacyShape::ShieldedOnly => 4,
        PrivacyShape::Mixed => 5,
        PrivacyShape::Coinbase => 6,
        PrivacyShape::ShieldedCoinbase => 7,
        PrivacyShape::Unclassified => 8,
    }
}

fn encode_unsupported_sections(
    out: &mut Vec<u8>,
    sections: &[UnsupportedSection],
) -> Result<(), SettledSupplementSegmentError> {
    let count = u32::try_from(sections.len()).map_err(|_| {
        SettledSupplementSegmentError::InvalidFormat(
            "unsupported section count overflow".to_owned(),
        )
    })?;
    out.extend_from_slice(&count.to_be_bytes());
    for section in sections {
        #[allow(
            unreachable_patterns,
            clippy::wildcard_enum_match_arm,
            reason = "UnsupportedSection is #[non_exhaustive] in zinder-core; fail closed on future variants."
        )]
        let code = match section {
            UnsupportedSection::FutureVersionHeader => 1_u8,
            UnsupportedSection::FutureShieldedProtocol => 2_u8,
            _ => {
                return Err(SettledSupplementSegmentError::InvalidFormat(
                    "unrecognized UnsupportedSection variant".to_owned(),
                ));
            }
        };
        out.push(code);
    }
    Ok(())
}

fn encode_intrinsic_balances(out: &mut Vec<u8>, balances: TransactionIntrinsicValueBalances) {
    out.extend_from_slice(&balances.sprout_zat.to_be_bytes());
    out.extend_from_slice(&balances.sapling_zat.to_be_bytes());
    out.extend_from_slice(&balances.orchard_zat.to_be_bytes());
    out.extend_from_slice(&balances.ironwood_zat.to_be_bytes());
}

fn encode_shielded_anchors(out: &mut Vec<u8>, anchors: SupplementShieldedAnchors) {
    encode_optional_fixed(out, anchors.orchard);
    encode_optional_fixed(out, anchors.ironwood);
    encode_optional_fixed(out, anchors.sapling);
}

fn decode_tag2_section(
    payload: &[u8],
) -> Result<CanonicalBlockSupplement, SettledSupplementSegmentError> {
    let mut cursor = payload;
    let block_digest =
        SerializedBytesDigest::from_bytes(read_array::<32>(&mut cursor, "Tag 2 block digest")?);
    let tx_count = usize::try_from(read_u32(&mut cursor, "Tag 2 tx count")?).map_err(|_| {
        SettledSupplementSegmentError::PayloadIntegrity("Tag 2 tx count overflow".to_owned())
    })?;
    let min_tx_bytes = 96_usize;
    if tx_count > cursor.len() / min_tx_bytes {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 2 tx count exceeds remaining section bytes".to_owned(),
        ));
    }
    let mut transactions = Vec::with_capacity(tx_count);
    let mut prev_index: Option<u64> = None;
    for _ in 0..tx_count {
        let tx = decode_tag2_tx(&mut cursor)?;
        if prev_index.is_some_and(|prev| tx.tx_index <= prev) {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(
                "Tag 2 transactions are not strictly ascending by index".to_owned(),
            ));
        }
        prev_index = Some(tx.tx_index);
        transactions.push(tx);
    }
    skip_ext_tlvs(&mut cursor, "Tag 2 block")?;
    reject_trailing_bytes(cursor, "Tag 2")?;
    Ok(CanonicalBlockSupplement {
        serialized_bytes_digest: block_digest,
        transactions,
    })
}

fn decode_tag2_tx(
    cursor: &mut &[u8],
) -> Result<CanonicalTransactionSupplement, SettledSupplementSegmentError> {
    let tx_index = read_u64(cursor, "Tag 2 tx_index")?;
    let mut public_facts = decode_public_facts(cursor)?;
    let serialized_bytes_digest =
        SerializedBytesDigest::from_bytes(read_array::<32>(cursor, "Tag 2 tx digest")?);
    let intrinsic_value_balances = TransactionIntrinsicValueBalances::new(
        read_i64(cursor, "Tag 2 sprout_zat")?,
        read_i64(cursor, "Tag 2 sapling_zat")?,
        read_i64(cursor, "Tag 2 orchard_zat")?,
        read_i64(cursor, "Tag 2 ironwood_zat")?,
    );
    let shielded_anchors = SupplementShieldedAnchors {
        orchard: read_optional_fixed::<32>(cursor, "Tag 2 orchard_anchor")?,
        ironwood: read_optional_fixed::<32>(cursor, "Tag 2 ironwood_anchor")?,
        sapling: read_optional_fixed::<32>(cursor, "Tag 2 sapling_anchor")?,
    };
    public_facts.orchard_anchor = shielded_anchors.orchard;
    let fee_and_burn = SupplementTxFeeAndBurn {
        fee_zat: read_optional_u64(cursor, "Tag 2 fee_zat")?,
        burn_zat: read_optional_u64(cursor, "Tag 2 burn_zat")?,
    };
    if public_facts.version == TransactionVersion::V7 {
        public_facts.zip233_amount_zat = fee_and_burn.burn_zat;
    }
    let fee_len = usize::try_from(read_u32(cursor, "Tag 2 fee facts length")?).map_err(|_| {
        SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 2 fee facts length overflow".to_owned(),
        )
    })?;
    let encoded_fee_facts = take_slice(cursor, fee_len, "Tag 2 fee facts")?.to_vec();
    let (explicit_transparent_facts, version_7_facts) =
        decode_tag2_tx_ext_tlvs(cursor, public_facts.version == TransactionVersion::V7)?;
    if version_7_facts.is_some() && public_facts.version != TransactionVersion::V7 {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "Tag 2 {}",
            Version7FactsViolation::FactsBeforeVersion7
        )));
    }
    Ok(CanonicalTransactionSupplement {
        tx_index,
        public_facts,
        serialized_bytes_digest,
        intrinsic_value_balances,
        shielded_anchors,
        fee_and_burn,
        encoded_fee_facts,
        explicit_transparent_facts,
        version_7_facts,
    })
}

type Tag2TxExtensions = (
    Option<ExplicitTransparentFacts>,
    Option<Version7TransactionFacts>,
);

fn decode_tag2_tx_ext_tlvs(
    cursor: &mut &[u8],
    is_version_7: bool,
) -> Result<Tag2TxExtensions, SettledSupplementSegmentError> {
    let count = usize::from(read_u16(cursor, "ext TLV count")?);
    let min_ext_bytes = 6_usize;
    if count > cursor.len() / min_ext_bytes {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 2 tx ext TLV count exceeds remaining bytes".to_owned(),
        ));
    }
    let mut explicit_transparent = None;
    let mut version_7_facts = None;
    for _ in 0..count {
        let ext_tag = read_u16(cursor, "ext TLV tag")?;
        let ext_len = usize::try_from(read_u32(cursor, "ext TLV length")?).map_err(|_| {
            SettledSupplementSegmentError::PayloadIntegrity("ext TLV length overflow".to_owned())
        })?;
        let ext_payload = take_slice(cursor, ext_len, "ext TLV payload")?;
        match ext_tag {
            EXT_TAG_EXPLICIT_TRANSPARENT_FACTS => {
                if explicit_transparent.is_some() {
                    return Err(SettledSupplementSegmentError::PayloadIntegrity(
                        "duplicate Tag 2 tx explicit transparent facts TLV".to_owned(),
                    ));
                }
                explicit_transparent = Some(decode_explicit_transparent_facts(
                    ext_payload,
                    is_version_7,
                )?);
            }
            EXT_TAG_VERSION_7_FACTS => {
                if version_7_facts.is_some() {
                    return Err(SettledSupplementSegmentError::PayloadIntegrity(
                        "duplicate Tag 2 tx version 7 facts TLV".to_owned(),
                    ));
                }
                version_7_facts = Some(decode_version_7_facts(ext_payload)?);
            }
            unknown if (unknown & EXT_TAG_OPTIONAL_MASK) != 0 => {}
            mandatory => {
                return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "unknown mandatory Tag 2 tx extension tag {mandatory}"
                )));
            }
        }
    }
    Ok((explicit_transparent, version_7_facts))
}

fn decode_version_7_facts(
    payload: &[u8],
) -> Result<Version7TransactionFacts, SettledSupplementSegmentError> {
    let mut cursor = payload;
    let version = read_u8(&mut cursor, "Tag 2 version 7 facts version")?;
    if version != VERSION_7_FACTS_VERSION_V1 {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "unsupported Tag 2 version 7 facts version {version}"
        )));
    }
    let mut input_body = read_explicit_input_body(&mut cursor, MAX_EXPLICIT_TRANSPARENT_INPUTS)?;
    let post_quantum_inputs = decode_input_facts(&mut input_body)?;
    let raw_count = read_u32(&mut cursor, "Tag 2 lockbox deposit count")?;
    let deposit_count = usize::try_from(raw_count).map_err(|_| {
        SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 2 lockbox deposit count overflow".to_owned(),
        )
    })?;
    if deposit_count > cursor.len() / LOCKBOX_DEPOSIT_BYTES {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 2 lockbox deposit count exceeds bounds".to_owned(),
        ));
    }
    let mut lockbox_deposits = Vec::with_capacity(deposit_count);
    for _ in 0..deposit_count {
        lockbox_deposits.push(LockboxDeposit::new(
            read_u32(&mut cursor, "Tag 2 lockbox_id")?,
            read_u64(&mut cursor, "Tag 2 lockbox amount_zat")?,
        ));
    }
    reject_trailing_bytes(cursor, "Tag 2 version 7 facts")?;
    if post_quantum_inputs.is_empty() && lockbox_deposits.is_empty() {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 2 version 7 facts TLV is empty".to_owned(),
        ));
    }
    Ok(Version7TransactionFacts {
        post_quantum_inputs,
        lockbox_deposits,
    })
}

/// Decodes explicit transparent facts. Only a version 7 transaction has a
/// post-quantum output.
fn decode_explicit_transparent_facts(
    payload: &[u8],
    is_version_7: bool,
) -> Result<ExplicitTransparentFacts, SettledSupplementSegmentError> {
    let mut cursor = payload;
    let facts = ExplicitTransparentFacts::decode_prefix(
        &mut cursor,
        is_version_7,
        SETTLED_EXPLICIT_FACTS_LIMITS,
    )?;
    reject_trailing_bytes(cursor, "Tag 2 explicit transparent facts")?;
    Ok(facts)
}

fn read_explicit_transparent_facts_version(
    cursor: &mut &[u8],
) -> Result<(), SettledSupplementSegmentError> {
    let version = read_u8(cursor, "explicit transparent facts version")?;
    if version != EXPLICIT_TRANSPARENT_FACTS_VERSION {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "unsupported Tag 2 explicit transparent facts version {version}"
        )));
    }
    Ok(())
}

fn read_explicit_input_body<'a>(
    cursor: &mut &'a [u8],
    max_count: usize,
) -> Result<&'a [u8], SettledSupplementSegmentError> {
    let raw_count = read_u32(cursor, "Tag 2 explicit transparent input count")?;
    let count = usize::try_from(raw_count).map_err(|_| {
        SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 2 explicit transparent input count overflow".to_owned(),
        )
    })?;
    if count > max_count || count > cursor.len() / EXPLICIT_INPUT_BYTES {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 2 explicit transparent input count exceeds bounds".to_owned(),
        ));
    }
    take_slice(
        cursor,
        count * EXPLICIT_INPUT_BYTES,
        "explicit transparent inputs",
    )
}

fn decode_input_facts(
    cursor: &mut &[u8],
) -> Result<Vec<TransparentInputFact>, SettledSupplementSegmentError> {
    let count = cursor.len() / EXPLICIT_INPUT_BYTES;
    let mut inputs = Vec::with_capacity(count);
    for _ in 0..count {
        let input_index = read_u32(cursor, "Tag 2 explicit input_index")?;
        let prev_bytes = read_array::<32>(cursor, "Tag 2 explicit prevout_txid")?;
        let transaction_id = decode_internal_transaction_id(&prev_bytes).map_err(|err| {
            SettledSupplementSegmentError::PayloadIntegrity(format!(
                "invalid Tag 2 explicit prevout_txid: {err}"
            ))
        })?;
        let output_index = read_u32(cursor, "Tag 2 explicit prevout_index")?;
        inputs.push(TransparentInputFact::new(
            input_index,
            TransparentOutPoint::new(transaction_id, output_index),
        ));
    }
    Ok(inputs)
}

enum ExplicitOutputLock<'a> {
    Script(&'a [u8]),
    PostQuantum {
        format: u8,
        scheme: u8,
        commitment: [u8; 32],
    },
}

fn visit_explicit_outputs(
    cursor: &mut &[u8],
    is_version_7: bool,
    limits: ExplicitTransparentFactsLimits,
    mut visit: impl FnMut(u32, u64, ExplicitOutputLock<'_>),
) -> Result<(), SettledSupplementSegmentError> {
    let count = read_u32(cursor, "explicit transparent output count")? as usize;
    if count > limits.output_count || count > cursor.len() / MIN_EXPLICIT_OUTPUT_BYTES {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "explicit transparent output count exceeds bounds".to_owned(),
        ));
    }
    for _ in 0..count {
        let output_index = read_u32(cursor, "explicit output_index")?;
        let amount_zat = read_u64(cursor, "explicit value_zat")?;
        let lock = read_explicit_output_lock(cursor, is_version_7, limits.script_bytes)?;
        visit(output_index, amount_zat, lock);
    }
    Ok(())
}

fn read_explicit_output_lock<'a>(
    cursor: &mut &'a [u8],
    is_version_7: bool,
    max_script_bytes: usize,
) -> Result<ExplicitOutputLock<'a>, SettledSupplementSegmentError> {
    match read_u8(cursor, "explicit output lock kind")? {
        OUTPUT_LOCK_SCRIPT => {
            let len = read_u32(cursor, "explicit script_pub_key length")? as usize;
            if len > max_script_bytes {
                return Err(SettledSupplementSegmentError::PayloadIntegrity(
                    "explicit script_pub_key length exceeds bounds".to_owned(),
                ));
            }
            Ok(ExplicitOutputLock::Script(take_slice(
                cursor,
                len,
                "explicit script_pub_key",
            )?))
        }
        OUTPUT_LOCK_POST_QUANTUM => {
            check_post_quantum_output_version(is_version_7).map_err(|violation| {
                SettledSupplementSegmentError::PayloadIntegrity(violation.to_string())
            })?;
            Ok(ExplicitOutputLock::PostQuantum {
                format: read_u8(cursor, "post-quantum output format")?,
                scheme: read_u8(cursor, "post-quantum output scheme")?,
                commitment: read_array::<32>(cursor, "post-quantum output commitment")?,
            })
        }
        kind => Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "unknown explicit output lock kind {kind}"
        ))),
    }
}

fn check_post_quantum_output_version(is_version_7: bool) -> Result<(), Version7FactsViolation> {
    if is_version_7 {
        Ok(())
    } else {
        Err(Version7FactsViolation::PostQuantumOutputBeforeVersion7)
    }
}

fn decode_public_facts(
    cursor: &mut &[u8],
) -> Result<TransactionPublicFacts, SettledSupplementSegmentError> {
    let txid_bytes = read_array::<32>(cursor, "Tag 2 transaction_id")?;
    let transaction_id = decode_internal_transaction_id(&txid_bytes).map_err(|err| {
        SettledSupplementSegmentError::PayloadIntegrity(format!("invalid Tag 2 txid: {err}"))
    })?;
    let auth_digest = read_optional_fixed::<32>(cursor, "Tag 2 auth_digest")?
        .map(|bytes| {
            decode_internal_auth_digest(&bytes).map_err(|err| {
                SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "invalid Tag 2 auth_digest: {err}"
                ))
            })
        })
        .transpose()?;
    let wtxid = read_optional_fixed::<64>(cursor, "Tag 2 wtxid")?
        .map(|bytes| {
            decode_internal_wtxid(&bytes).map_err(|err| {
                SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "invalid Tag 2 wtxid: {err}"
                ))
            })
        })
        .transpose()?;
    let version = decode_tx_version(cursor)?;
    let explicit_fee_zat = if version == TransactionVersion::V7 {
        read_optional_u64(cursor, "Tag 2 explicit_fee_zat")?
    } else {
        None
    };
    let consensus_branch_id =
        read_optional_u32(cursor, "Tag 2 consensus_branch_id")?.map(ConsensusBranchId::new);
    let lock_time = decode_lock_time(cursor)?;
    let expiry_height = read_optional_u32(cursor, "Tag 2 expiry_height")?.map(BlockHeight::new);
    let size_bytes = read_u32(cursor, "Tag 2 size_bytes")?;
    let counts = decode_counts(cursor, version)?;
    let orchard_value_balance_zat = read_optional_i64(cursor, "Tag 2 orchard_value_balance_zat")?;
    let ironwood_value_balance_zat = read_optional_i64(cursor, "Tag 2 ironwood_value_balance_zat")?;
    let privacy_shape = decode_privacy_shape(read_u8(cursor, "Tag 2 privacy_shape")?)?;
    let is_coinbase = read_bool(cursor, "Tag 2 is_coinbase")?;
    let unsupported_sections = decode_unsupported_sections(cursor)?;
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
        orchard_anchor: None,
        ironwood_value_balance_zat,
        privacy_shape,
        is_coinbase,
        unsupported_sections,
        explicit_fee_zat,
        zip233_amount_zat: None,
    })
}

fn decode_tx_version(
    cursor: &mut &[u8],
) -> Result<TransactionVersion, SettledSupplementSegmentError> {
    let kind = read_u8(cursor, "Tag 2 tx version kind")?;
    if kind == STORED_UNSUPPORTED_TRANSACTION_VERSION_KIND {
        return Ok(TransactionVersion::Unsupported {
            effective_version: read_u32(cursor, "Tag 2 unsupported effective_version")?,
            version_group_id: read_optional_u32(cursor, "Tag 2 unsupported version_group_id")?,
        });
    }
    decode_stored_supported_transaction_version(kind).ok_or_else(|| {
        SettledSupplementSegmentError::PayloadIntegrity(format!(
            "unknown Tag 2 transaction version kind {kind}"
        ))
    })
}

fn decode_lock_time(cursor: &mut &[u8]) -> Result<LockTime, SettledSupplementSegmentError> {
    match read_u8(cursor, "Tag 2 lock_time kind")? {
        1 => Ok(LockTime::Unlocked),
        2 => Ok(LockTime::Height(BlockHeight::new(read_u32(
            cursor,
            "Tag 2 lock_time height",
        )?))),
        3 => Ok(LockTime::UnixSeconds(read_u64(
            cursor,
            "Tag 2 lock_time unix_seconds",
        )?)),
        kind => Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "unknown Tag 2 lock_time kind {kind}"
        ))),
    }
}

fn decode_counts(
    cursor: &mut &[u8],
    version: TransactionVersion,
) -> Result<TransactionComponentCounts, SettledSupplementSegmentError> {
    let counts = TransactionComponentCounts {
        transparent_input_count: read_u32(cursor, "Tag 2 transparent_input_count")?,
        transparent_output_count: read_u32(cursor, "Tag 2 transparent_output_count")?,
        sapling_spend_count: read_u32(cursor, "Tag 2 sapling_spend_count")?,
        sapling_output_count: read_u32(cursor, "Tag 2 sapling_output_count")?,
        orchard_action_count: read_u32(cursor, "Tag 2 orchard_action_count")?,
        ironwood_action_count: read_u32(cursor, "Tag 2 ironwood_action_count")?,
        sprout_joinsplit_count: read_u32(cursor, "Tag 2 sprout_joinsplit_count")?,
        transparent_legacy_input_size_bytes: read_u32(
            cursor,
            "Tag 2 transparent_legacy_input_size_bytes",
        )?,
        transparent_pq_input_size_bytes: read_u32(cursor, "Tag 2 transparent_pq_input_size_bytes")?,
        transparent_output_size_bytes: read_u32(cursor, "Tag 2 transparent_output_size_bytes")?,
    };
    if !counts.transparent_sizes_fit_counts(version) {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 2 transparent sizes cannot hold the counted inputs and outputs".to_owned(),
        ));
    }
    Ok(counts)
}

fn decode_privacy_shape(code: u8) -> Result<PrivacyShape, SettledSupplementSegmentError> {
    match code {
        1 => Ok(PrivacyShape::TransparentOnly),
        2 => Ok(PrivacyShape::Shielding),
        3 => Ok(PrivacyShape::Deshielding),
        4 => Ok(PrivacyShape::ShieldedOnly),
        5 => Ok(PrivacyShape::Mixed),
        6 => Ok(PrivacyShape::Coinbase),
        7 => Ok(PrivacyShape::ShieldedCoinbase),
        8 => Ok(PrivacyShape::Unclassified),
        _ => Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "unknown Tag 2 privacy_shape discriminant {code}"
        ))),
    }
}

fn decode_unsupported_sections(
    cursor: &mut &[u8],
) -> Result<Vec<UnsupportedSection>, SettledSupplementSegmentError> {
    let count =
        usize::try_from(read_u32(cursor, "Tag 2 unsupported_sections count")?).map_err(|_| {
            SettledSupplementSegmentError::PayloadIntegrity(
                "Tag 2 unsupported_sections count overflow".to_owned(),
            )
        })?;
    if count > cursor.len() {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(
            "Tag 2 unsupported_sections count exceeds remaining bytes".to_owned(),
        ));
    }
    let mut sections = Vec::with_capacity(count);
    for _ in 0..count {
        match read_u8(cursor, "Tag 2 unsupported_section")? {
            1 => sections.push(UnsupportedSection::FutureVersionHeader),
            2 => sections.push(UnsupportedSection::FutureShieldedProtocol),
            code => {
                return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                    "unknown Tag 2 unsupported_section discriminant {code}"
                )));
            }
        }
    }
    Ok(sections)
}

fn skip_ext_tlvs(cursor: &mut &[u8], label: &str) -> Result<(), SettledSupplementSegmentError> {
    let count = usize::from(read_u16(cursor, "ext TLV count")?);
    let min_ext_bytes = 6_usize;
    if count > cursor.len() / min_ext_bytes {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "{label} ext TLV count exceeds remaining bytes"
        )));
    }
    for _ in 0..count {
        let ext_tag = read_u16(cursor, "ext TLV tag")?;
        let ext_len = usize::try_from(read_u32(cursor, "ext TLV length")?).map_err(|_| {
            SettledSupplementSegmentError::PayloadIntegrity("ext TLV length overflow".to_owned())
        })?;
        let _ext_payload = take_slice(cursor, ext_len, "ext TLV payload")?;
        if (ext_tag & EXT_TAG_OPTIONAL_MASK) == 0 {
            return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
                "unknown mandatory {label} extension tag {ext_tag}"
            )));
        }
    }
    Ok(())
}

/// Decodes a wire-order `32`-byte block hash into [`zinder_core::BlockHash`].
///
/// # Errors
///
/// Returns [`SettledSupplementSegmentError::PayloadIntegrity`] if the hash bytes
/// fail domain validation.
pub fn block_hash_wire_to_domain(
    wire: &[u8; 32],
) -> Result<zinder_core::BlockHash, SettledSupplementSegmentError> {
    decode_internal_block_hash(wire).map_err(|err| {
        SettledSupplementSegmentError::PayloadIntegrity(format!("invalid wire block hash: {err}"))
    })
}

fn encode_optional_fixed<const N: usize>(out: &mut Vec<u8>, maybe: Option<[u8; N]>) {
    match maybe {
        None => out.push(0),
        Some(bytes) => {
            out.push(1);
            out.extend_from_slice(&bytes);
        }
    }
}

fn encode_optional_u32(out: &mut Vec<u8>, maybe: Option<u32>) {
    match maybe {
        None => out.push(0),
        Some(num) => {
            out.push(1);
            out.extend_from_slice(&num.to_be_bytes());
        }
    }
}

fn encode_optional_u64(out: &mut Vec<u8>, maybe: Option<u64>) {
    match maybe {
        None => out.push(0),
        Some(num) => {
            out.push(1);
            out.extend_from_slice(&num.to_be_bytes());
        }
    }
}

fn encode_optional_i64(out: &mut Vec<u8>, maybe: Option<i64>) {
    match maybe {
        None => out.push(0),
        Some(num) => {
            out.push(1);
            out.extend_from_slice(&num.to_be_bytes());
        }
    }
}

fn read_presence_tag(
    cursor: &mut &[u8],
    label: &str,
) -> Result<bool, SettledSupplementSegmentError> {
    match read_u8(cursor, label)? {
        0 => Ok(false),
        1 => Ok(true),
        flag => Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "invalid presence tag {flag} for {label}"
        ))),
    }
}

fn read_bool(cursor: &mut &[u8], label: &str) -> Result<bool, SettledSupplementSegmentError> {
    read_presence_tag(cursor, label)
}

fn read_optional_fixed<const N: usize>(
    cursor: &mut &[u8],
    label: &str,
) -> Result<Option<[u8; N]>, SettledSupplementSegmentError> {
    if read_presence_tag(cursor, label)? {
        Ok(Some(read_array::<N>(cursor, label)?))
    } else {
        Ok(None)
    }
}

fn read_optional_u32(
    cursor: &mut &[u8],
    label: &str,
) -> Result<Option<u32>, SettledSupplementSegmentError> {
    if read_presence_tag(cursor, label)? {
        Ok(Some(read_u32(cursor, label)?))
    } else {
        Ok(None)
    }
}

fn read_optional_u64(
    cursor: &mut &[u8],
    label: &str,
) -> Result<Option<u64>, SettledSupplementSegmentError> {
    if read_presence_tag(cursor, label)? {
        Ok(Some(read_u64(cursor, label)?))
    } else {
        Ok(None)
    }
}

fn read_optional_i64(
    cursor: &mut &[u8],
    label: &str,
) -> Result<Option<i64>, SettledSupplementSegmentError> {
    if read_presence_tag(cursor, label)? {
        Ok(Some(read_i64(cursor, label)?))
    } else {
        Ok(None)
    }
}

fn read_u8(cursor: &mut &[u8], label: &str) -> Result<u8, SettledSupplementSegmentError> {
    Ok(read_array::<1>(cursor, label)?[0])
}

fn read_u16(cursor: &mut &[u8], label: &str) -> Result<u16, SettledSupplementSegmentError> {
    Ok(u16::from_be_bytes(read_array::<2>(cursor, label)?))
}

fn read_u32(cursor: &mut &[u8], label: &str) -> Result<u32, SettledSupplementSegmentError> {
    Ok(u32::from_be_bytes(read_array::<4>(cursor, label)?))
}

fn read_u64(cursor: &mut &[u8], label: &str) -> Result<u64, SettledSupplementSegmentError> {
    Ok(u64::from_be_bytes(read_array::<8>(cursor, label)?))
}

fn read_i64(cursor: &mut &[u8], label: &str) -> Result<i64, SettledSupplementSegmentError> {
    Ok(i64::from_be_bytes(read_array::<8>(cursor, label)?))
}

fn read_array<const N: usize>(
    cursor: &mut &[u8],
    label: &str,
) -> Result<[u8; N], SettledSupplementSegmentError> {
    let slice = take_slice(cursor, N, label)?;
    let mut array = [0_u8; N];
    array.copy_from_slice(slice);
    Ok(array)
}

fn take_slice<'a>(
    cursor: &mut &'a [u8],
    len: usize,
    label: &str,
) -> Result<&'a [u8], SettledSupplementSegmentError> {
    let slice = cursor.get(..len).ok_or_else(|| {
        SettledSupplementSegmentError::PayloadIntegrity(format!("truncated {label} in section"))
    })?;
    *cursor = &cursor[len..];
    Ok(slice)
}

fn reject_trailing_bytes(cursor: &[u8], label: &str) -> Result<(), SettledSupplementSegmentError> {
    if !cursor.is_empty() {
        return Err(SettledSupplementSegmentError::PayloadIntegrity(format!(
            "{label} section contains {} trailing bytes",
            cursor.len()
        )));
    }
    Ok(())
}
