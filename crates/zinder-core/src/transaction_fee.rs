//! The fee a transaction pays, and the ZIP 317 conventional fee a wallet
//! should attach to it.
//!
//! [`transaction_fee_zat`] is the one derivation of a paid fee and
//! [`zip317_conventional_fee_zat`] the one derivation of a conventional fee.
//! Every surface that reports either value goes through them.

use crate::{
    ActionCountingRule, BlockHeight, CanonicalTransactionFacts, Network, NetworkUpgradeActivations,
    TransactionIntrinsicValueBalances, TransactionPublicFacts, TransactionVersion,
    TransparentOutPoint, UnsupportedSection,
};

/// A value pool with a transaction-local balance change.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[repr(u8)]
pub enum TransactionValuePool {
    /// Script and post-quantum transparent coins.
    Transparent = 1,
    /// Sprout.
    Sprout = 2,
    /// Sapling.
    Sapling = 3,
    /// Orchard.
    Orchard = 4,
    /// Ironwood.
    Ironwood = 5,
}

impl TransactionIntrinsicValueBalances {
    /// Signed amounts entering the transaction from each shielded pool.
    pub fn shielded_balances(self) -> impl Iterator<Item = (TransactionValuePool, i64)> {
        let Self {
            sprout_zat,
            sapling_zat,
            orchard_zat,
            ironwood_zat,
        } = self;
        [
            (TransactionValuePool::Sprout, sprout_zat),
            (TransactionValuePool::Sapling, sapling_zat),
            (TransactionValuePool::Orchard, orchard_zat),
            (TransactionValuePool::Ironwood, ironwood_zat),
        ]
        .into_iter()
    }
}

/// Transaction-local fee facts. Each absent amount is unknown, distinct from zero.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CanonicalFeeFacts {
    /// Paid fee in zatoshis, before any narrowing for a compact wallet response.
    pub paid_fee_zat: Option<u64>,
    /// ZIP 233 removal in zatoshis, zero for a known absence.
    pub burned_zat: Option<u64>,
    transparent_delta_zat: Option<i64>,
    balances: TransactionIntrinsicValueBalances,
    complete: bool,
}

impl CanonicalFeeFacts {
    /// Returns each pool's post-transaction balance minus its prior balance in
    /// zatoshis. A transparent spend needs its previous outputs to give a delta.
    pub fn pool_deltas(self) -> impl Iterator<Item = (TransactionValuePool, Option<i64>)> {
        std::iter::once((
            TransactionValuePool::Transparent,
            self.transparent_delta_zat,
        ))
        .chain(
            self.balances
                .shielded_balances()
                .map(move |(pool, balance)| {
                    (
                        pool,
                        self.complete.then_some(balance).and_then(i64::checked_neg),
                    )
                }),
        )
    }
}

impl CanonicalTransactionFacts {
    /// Returns the facts committed by canonical storage, without resolving
    /// previous outputs. Views complete a pending fee with [`transaction_fee_zat`].
    #[must_use]
    pub fn fee_facts(&self) -> CanonicalFeeFacts {
        let public = &self.public_facts;
        let complete = reads_value_flow(public);
        let paid_fee_zat = match TransactionFeeBasis::new(
            public,
            Some(self.intrinsic_value_balances),
            self.transparent_inputs
                .iter()
                .map(|input| input.spent_outpoint),
            self.transparent_outputs
                .iter()
                .map(|output| output.value_zat),
        ) {
            Ok(TransactionFeeBasis::Known { fee_zat }) => Some(fee_zat),
            Ok(TransactionFeeBasis::Unknown | TransactionFeeBasis::NeedsInputValues(_))
            | Err(_) => None,
        };
        let transparent_delta_zat = if complete
            && (public.is_coinbase
                || (self.transparent_inputs.is_empty()
                    && self.post_quantum_inputs.is_empty()
                    && !public.counts.has_transparent_input()))
            && usize::try_from(public.counts.transparent_output_count)
                == Ok(self.transparent_outputs.len())
        {
            self.transparent_outputs
                .iter()
                .try_fold(0_i64, |sum, output| {
                    sum.checked_add(i64::try_from(output.value_zat).ok()?)
                })
        } else {
            None
        };
        CanonicalFeeFacts {
            paid_fee_zat,
            burned_zat: complete.then_some(public.zip233_amount_zat.unwrap_or(0)),
            transparent_delta_zat,
            balances: self.intrinsic_value_balances,
            complete,
        }
    }
}

/// Failure to count ZIP 317 logical actions for a transaction at a block height.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum ActionCountingError {
    /// Version 7 transaction evaluated below NU8 activation (or without `"NU8"`
    /// in the activation table).
    #[error("version 7 transaction at height {height:?} precedes NU8 activation")]
    Version7BeforeNu8 {
        /// Evaluated block height (or next block height for a mempool entry).
        height: BlockHeight,
    },
    /// Non-zero post-quantum transparent input bytes on a transaction earlier than version 7.
    #[error("post-quantum transparent input bytes require a version 7 transaction")]
    PostQuantumInputsBeforeVersion7,
    /// Summed pool actions exceed `u32::MAX`.
    #[error("ZIP 317 logical action count exceeds u32::MAX")]
    ActionCountOverflow,
}

impl TransactionPublicFacts {
    /// Counts the ZIP 317 logical actions under `activations` at `height`,
    /// returning a typed error if the facts violate version or NU8 activation
    /// invariants or overflow `u32`.
    ///
    /// Returns `Ok(None)` when Zinder does not read the transaction's whole
    /// value flow, including for unsupported versions.
    ///
    /// # Errors
    ///
    /// Returns [`ActionCountingError::Version7BeforeNu8`] when a version 7
    /// transaction is evaluated below `"NU8"` activation (or when `"NU8"` is
    /// absent), [`ActionCountingError::PostQuantumInputsBeforeVersion7`] when
    /// `transparent_pq_input_size_bytes > 0` on a pre-v7 version, and
    /// [`ActionCountingError::ActionCountOverflow`] when summed pool
    /// contributions exceed `u32::MAX`.
    pub fn try_zip317_logical_actions(
        &self,
        activations: &NetworkUpgradeActivations,
        height: BlockHeight,
    ) -> Result<Option<u32>, ActionCountingError> {
        if !reads_value_flow(self) {
            return Ok(None);
        }
        let rule = ActionCountingRule::for_height(activations, height);
        if self.version == TransactionVersion::V7 && rule != ActionCountingRule::Revision3 {
            return Err(ActionCountingError::Version7BeforeNu8 { height });
        }
        if self.version != TransactionVersion::V7 && self.counts.transparent_pq_input_size_bytes > 0
        {
            return Err(ActionCountingError::PostQuantumInputsBeforeVersion7);
        }
        self.counts
            .logical_actions(rule)
            .map(Some)
            .ok_or(ActionCountingError::ActionCountOverflow)
    }

    /// Returns the unpriced ZIP 317 action count under `activations` at
    /// `height` when the transaction shape is known and valid, including the
    /// shape of an unpriced coinbase.
    ///
    /// Returns `None` when Zinder does not read the transaction's value flow,
    /// for a version 7 transaction below NU8 activation (or when `"NU8"` is
    /// absent), for pre-v7 transactions carrying PQ input bytes, or on `u32`
    /// overflow.
    #[must_use]
    pub fn zip317_logical_actions(
        &self,
        activations: &NetworkUpgradeActivations,
        height: BlockHeight,
    ) -> Option<u32> {
        self.try_zip317_logical_actions(activations, height)
            .ok()
            .flatten()
    }

    /// Returns the unpriced ZIP 317 action count using an explicit
    /// [`ActionCountingRule`] rather than an activation schedule.
    ///
    /// Returns `None` under the same version and overflow rules as
    /// [`Self::zip317_logical_actions`] (treating `V7` under
    /// [`ActionCountingRule::PreNu8`] as invalid).
    #[must_use]
    pub fn zip317_logical_actions_with_rule(&self, rule: ActionCountingRule) -> Option<u32> {
        if !reads_value_flow(self) {
            return None;
        }
        if self.version == TransactionVersion::V7 && rule != ActionCountingRule::Revision3 {
            return None;
        }
        if self.version != TransactionVersion::V7 && self.counts.transparent_pq_input_size_bytes > 0
        {
            return None;
        }
        self.counts.logical_actions(rule)
    }
}

/// ZIP 317 `grace_actions`: the fewest logical actions a conventional fee
/// charges for.
pub const ZIP317_GRACE_ACTIONS: u32 = 2;

/// ZIP 317 `marginal_fee` below the ZIP 2009 fee reduction height, in
/// zatoshis per logical action.
pub const ZIP317_MARGINAL_FEE_BEFORE_REDUCTION_ZAT: u64 = 5_000;

/// ZIP 317 `marginal_fee` from the fee reduction height (ZIP 317 Revision 2,
/// specified by [ZIP 2009](https://zips.z.cash/zip-2009)), in zatoshis per
/// logical action.
pub const ZIP317_MARGINAL_FEE_FROM_REDUCTION_ZAT: u64 = 1_000;

/// Facts that cannot be a transaction's fee.
///
/// Consensus requires a non-coinbase transaction's inputs to cover its
/// outputs, so these errors mean the facts themselves are wrong.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum TransactionFeeError {
    /// The value leaving the transaction exceeds the value entering it.
    #[error("transaction value in minus value out is negative: {fee_zat} zatoshis")]
    NegativeFee {
        /// Value in minus value out, in zatoshis.
        fee_zat: i128,
    },
    /// The value arithmetic leaves the `u64` zatoshi range.
    #[error("transaction fee exceeds the u64 zatoshi range")]
    FeeOutOfRange,
}

/// Returns the fee a transaction pays, in zatoshis.
///
/// The fee is the value entering the transaction minus the value leaving it:
/// the transparent input values, plus the Sprout, Sapling, Orchard, and
/// Ironwood value balances, minus the transparent output values and the burned amount. Pass every
/// transparent input in input order as its spent outpoint and the value of
/// that previous output, `None` where the value is not known, and every
/// transparent output value.
///
/// Returns `Ok(None)` when the facts cannot determine the fee:
///
/// - the transaction is a coinbase, which collects fees rather than paying one;
/// - Zinder does not read its whole value flow, as
///   [`TransactionFeeBasis::new`] describes;
/// - `intrinsic_value_balances` is `None`;
/// - the inputs or outputs passed differ in number from the transaction's
///   [`counts`](TransactionPublicFacts::counts);
/// - an input spends the null outpoint, which only a coinbase input may; or
/// - any transparent input value is `None`.
///
/// A version 7 transaction states its fee explicitly in its fee bundle, so the
/// result is its
/// [`explicit_fee_zat`](TransactionPublicFacts::explicit_fee_zat) whatever
/// input values, output values, or
/// [`zip233_amount_zat`](TransactionPublicFacts::zip233_amount_zat) NSM removal
/// it carries, as [`TransactionFeeBasis::new`] describes.
///
/// # Errors
///
/// Returns [`TransactionFeeError::NegativeFee`] when the value leaving exceeds
/// the value entering, and [`TransactionFeeError::FeeOutOfRange`] when the
/// result does not fit a `u64`.
pub fn transaction_fee_zat(
    public_facts: &TransactionPublicFacts,
    intrinsic_value_balances: Option<TransactionIntrinsicValueBalances>,
    transparent_inputs: impl IntoIterator<Item = (TransparentOutPoint, Option<u64>)>,
    transparent_output_values_zat: impl IntoIterator<Item = u64>,
) -> Result<Option<u64>, TransactionFeeError> {
    let (spent_outpoints, input_values_zat): (Vec<_>, Vec<_>) =
        transparent_inputs.into_iter().unzip();
    TransactionFeeBasis::new(
        public_facts,
        intrinsic_value_balances,
        spent_outpoints,
        transparent_output_values_zat,
    )?
    .fee_zat(input_values_zat)
}

/// What a transaction's own facts say about its fee.
///
/// [`transaction_fee_zat`] in two steps, for a caller that resolves
/// previous outputs in a later batch: it resolves them only for
/// [`Self::NeedsInputValues`], and need not keep every transaction's facts
/// until then. `basis.fee_zat(values)` equals
/// `transaction_fee_zat(facts, balances, inputs, outputs)`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransactionFeeBasis {
    /// The facts give the fee without any previous-output value: the
    /// transaction has no transparent inputs, or it is a version 7
    /// transaction, which states its fee.
    ///
    /// Previous-output values cannot change a known fee, so a caller resolves
    /// none for it, and [`Self::fee_zat`] ignores any it is passed.
    Known {
        /// The fee, in zatoshis.
        fee_zat: u64,
    },
    /// The fee needs the value of every transparent input's previous output.
    NeedsInputValues(PendingTransactionFee),
    /// The facts cannot determine the fee, whatever the input values are.
    Unknown,
}

/// A fee that the values of a transaction's previous outputs complete.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PendingTransactionFee {
    /// Shielded value balances minus transparent output values and burns.
    value_without_inputs_zat: i128,
    /// Transparent inputs whose values complete the fee.
    transparent_input_count: u32,
}

impl TransactionFeeBasis {
    /// Captures what the transaction's facts, value balances, spent
    /// outpoints, and transparent output values say about its fee.
    ///
    /// A version 7 transaction states its fee, so its basis is
    /// [`Self::Known`] with its
    /// [`explicit_fee_zat`](TransactionPublicFacts::explicit_fee_zat), and
    /// the value balances, outpoints, and output values are not read. A
    /// version 7 coinbase, or a version 7 transaction whose facts state no
    /// fee, is [`Self::Unknown`].
    ///
    /// For earlier versions the fee is derived. The basis is
    /// [`Self::Unknown`] for a coinbase, without value balances, when the
    /// outpoints or output values passed differ in number from the
    /// transaction's counts, when an input spends the null outpoint, and when
    /// Zinder does not read the transaction's whole value flow. It reads the
    /// value flow of versions 1 to 6 without an unsupported section, and of a
    /// pre-Overwinter version above 2, which keeps the version 2 layout that
    /// the decoder reads completely although no [`TransactionVersion`]
    /// variant names it.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionFeeError::FeeOutOfRange`] when the output values
    /// overflow the internal accumulator, and, for a transaction without
    /// transparent inputs, the errors [`transaction_fee_zat`] lists.
    pub fn new(
        public_facts: &TransactionPublicFacts,
        intrinsic_value_balances: Option<TransactionIntrinsicValueBalances>,
        spent_outpoints: impl IntoIterator<Item = TransparentOutPoint>,
        transparent_output_values_zat: impl IntoIterator<Item = u64>,
    ) -> Result<Self, TransactionFeeError> {
        if public_facts.version == TransactionVersion::V7 {
            return Ok(public_facts
                .stated_fee_zat()
                .map_or(Self::Unknown, |fee_zat| Self::Known { fee_zat }));
        }
        let (false, true, Some(balances)) = (
            public_facts.is_coinbase,
            reads_value_flow(public_facts),
            intrinsic_value_balances,
        ) else {
            return Ok(Self::Unknown);
        };
        let mut transparent_input_count = 0_u32;
        for spent_outpoint in spent_outpoints {
            if spent_outpoint.is_coinbase_sentinel() {
                return Ok(Self::Unknown);
            }
            transparent_input_count = transparent_input_count.saturating_add(1);
        }
        let shielded_zat: i128 = balances
            .shielded_balances()
            .map(|(_, amount)| i128::from(amount))
            .sum();
        let mut transparent_output_count = 0_u32;
        let mut value_without_inputs_zat =
            shielded_zat - i128::from(public_facts.zip233_amount_zat.unwrap_or(0));
        for output_zat in transparent_output_values_zat {
            transparent_output_count = transparent_output_count.saturating_add(1);
            value_without_inputs_zat = value_without_inputs_zat
                .checked_sub(i128::from(output_zat))
                .ok_or(TransactionFeeError::FeeOutOfRange)?;
        }
        if transparent_input_count != public_facts.counts.transparent_input_count
            || transparent_output_count != public_facts.counts.transparent_output_count
        {
            return Ok(Self::Unknown);
        }
        if transparent_input_count == 0 {
            return Ok(Self::Known {
                fee_zat: settled_fee_zat(value_without_inputs_zat)?,
            });
        }
        Ok(Self::NeedsInputValues(PendingTransactionFee {
            value_without_inputs_zat,
            transparent_input_count,
        }))
    }

    /// Completes the fee with every transparent input value, in input order.
    ///
    /// Returns `Ok(None)` under the conditions [`transaction_fee_zat`] lists.
    ///
    /// # Errors
    ///
    /// Returns the errors [`transaction_fee_zat`] lists.
    pub fn fee_zat(
        self,
        transparent_input_values_zat: impl IntoIterator<Item = Option<u64>>,
    ) -> Result<Option<u64>, TransactionFeeError> {
        match self {
            Self::Known { fee_zat } => Ok(Some(fee_zat)),
            Self::NeedsInputValues(pending) => pending.fee_zat(transparent_input_values_zat),
            Self::Unknown => Ok(None),
        }
    }
}

impl PendingTransactionFee {
    /// Completes the fee with every transparent input value, in input order.
    ///
    /// Returns `Ok(None)` when any value is `None`, or when the values
    /// passed differ in number from the transaction's transparent inputs.
    ///
    /// # Errors
    ///
    /// Returns the errors [`transaction_fee_zat`] lists.
    pub fn fee_zat(
        self,
        transparent_input_values_zat: impl IntoIterator<Item = Option<u64>>,
    ) -> Result<Option<u64>, TransactionFeeError> {
        let mut fee_zat = self.value_without_inputs_zat;
        let mut input_count = 0_u32;
        for input_zat in transparent_input_values_zat {
            let Some(input_zat) = input_zat else {
                return Ok(None);
            };
            input_count = input_count.saturating_add(1);
            fee_zat = fee_zat
                .checked_add(i128::from(input_zat))
                .ok_or(TransactionFeeError::FeeOutOfRange)?;
        }
        if input_count != self.transparent_input_count {
            return Ok(None);
        }
        settled_fee_zat(fee_zat).map(Some)
    }
}

/// Returns whether Zinder reads every value the transaction moves.
fn reads_value_flow(public_facts: &TransactionPublicFacts) -> bool {
    match public_facts.version {
        TransactionVersion::V1
        | TransactionVersion::V2
        | TransactionVersion::V3
        | TransactionVersion::V4
        | TransactionVersion::V5
        | TransactionVersion::V6
        | TransactionVersion::V7 => public_facts.unsupported_sections.is_empty(),
        // A pre-Overwinter header has no version group. Its facts mark the
        // unnamed version with `FutureVersionHeader`, which here means no
        // section the decoder skipped.
        TransactionVersion::Unsupported {
            effective_version,
            version_group_id: None,
        } => {
            effective_version > 2
                && public_facts
                    .unsupported_sections
                    .iter()
                    .all(|section| matches!(section, UnsupportedSection::FutureVersionHeader))
        }
        TransactionVersion::Unsupported {
            version_group_id: Some(_),
            ..
        } => false,
    }
}

fn settled_fee_zat(fee_zat: i128) -> Result<u64, TransactionFeeError> {
    if fee_zat < 0 {
        return Err(TransactionFeeError::NegativeFee { fee_zat });
    }
    u64::try_from(fee_zat).map_err(|_| TransactionFeeError::FeeOutOfRange)
}

/// Returns the height from which ZIP 317 Revision 2 lowers the marginal fee
/// on `network`.
///
/// [ZIP 2009](https://zips.z.cash/zip-2009) names `FEE_REDUCTION_HEIGHT`
/// 3,590,000 on Mainnet and 4,465,026, the Testnet NU7 height, on Testnet. It
/// names no Regtest height; Zinder applies Revision 2 from genesis there, as
/// the certified node runtimes report it at every Regtest height.
#[must_use]
pub(crate) const fn zip317_fee_reduction_height(network: Network) -> BlockHeight {
    match network {
        Network::ZcashMainnet => BlockHeight::new(3_590_000),
        Network::ZcashTestnet => BlockHeight::new(4_465_026),
        Network::ZcashRegtest => BlockHeight::new(0),
    }
}

/// Returns the ZIP 317 `marginal_fee`, in zatoshis per logical action, for a
/// transaction mined at `height` on `network`.
///
/// For a mined transaction `height` is its block height. For a transaction
/// not yet mined it is the height of the next block, the height ZIP 317
/// tells a node to use.
#[must_use]
pub const fn zip317_marginal_fee_zat(network: Network, height: BlockHeight) -> u64 {
    if height.value() >= zip317_fee_reduction_height(network).value() {
        ZIP317_MARGINAL_FEE_FROM_REDUCTION_ZAT
    } else {
        ZIP317_MARGINAL_FEE_BEFORE_REDUCTION_ZAT
    }
}

/// Returns the ZIP 317 conventional fee for `logical_actions` logical
/// actions at `height` on `network`, in zatoshis.
///
/// The fee is `marginal_fee * max(grace_actions, logical_actions)`, with the
/// marginal fee from [`zip317_marginal_fee_zat`].
#[must_use]
pub fn zip317_fee_for_logical_actions_zat(
    logical_actions: u32,
    network: Network,
    height: BlockHeight,
) -> u64 {
    let billed_actions = logical_actions.max(ZIP317_GRACE_ACTIONS);
    zip317_marginal_fee_zat(network, height).saturating_mul(u64::from(billed_actions))
}

/// Returns the ZIP 317 conventional fee for a transaction evaluated at `height`
/// under `activations`, in zatoshis.
///
/// This is the fee a wallet should attach to a transaction of this shape,
/// not the fee it paid; [`transaction_fee_zat`] gives that. The logical
/// actions come from [`TransactionPublicFacts::zip317_logical_actions`] using
/// `activations` and `height`, while the marginal fee uses
/// [`zip317_marginal_fee_zat`] for `(activations.network(), height)`.
///
/// Returns `None` for a coinbase, which pays no fee, for a transaction whose
/// value flow Zinder does not read completely, and for an invalid version 7 or
/// post-quantum shape at `height`.
#[must_use]
pub fn zip317_conventional_fee_zat(
    public_facts: &TransactionPublicFacts,
    activations: &NetworkUpgradeActivations,
    height: BlockHeight,
) -> Option<u64> {
    if public_facts.is_coinbase {
        return None;
    }
    Some(zip317_fee_for_logical_actions_zat(
        public_facts.zip317_logical_actions(activations, height)?,
        activations.network(),
        height,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ConsensusBranchId, LockTime, NetworkUpgradeActivation, TransactionComponentCounts,
        TransactionId, UnsupportedSection, classify_privacy_shape,
    };

    const MAINNET_REDUCTION: u32 = 3_590_000;
    const TESTNET_REDUCTION: u32 = 4_465_026;

    fn activations_with_nu8(network: Network, nu8_height: u32) -> NetworkUpgradeActivations {
        NetworkUpgradeActivations::new(
            network,
            vec![NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0x42e1_3092),
                activation_height: BlockHeight::new(nu8_height),
                name: "NU8".to_owned(),
            }],
        )
        .unwrap_or_else(|_| NetworkUpgradeActivations::empty(network))
    }

    fn facts(counts: TransactionComponentCounts, is_coinbase: bool) -> TransactionPublicFacts {
        TransactionPublicFacts {
            transaction_id: TransactionId::from_bytes([7; 32]),
            auth_digest: None,
            wtxid: None,
            version: TransactionVersion::V5,
            consensus_branch_id: None,
            lock_time: LockTime::Unlocked,
            expiry_height: None,
            size_bytes: 0,
            counts,
            orchard_value_balance_zat: None,
            orchard_anchor: None,
            ironwood_value_balance_zat: None,
            privacy_shape: classify_privacy_shape(counts, is_coinbase, TransactionVersion::V5),
            is_coinbase,
            unsupported_sections: Vec::new(),
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        }
    }

    /// A P2PKH input spending with a compressed key: a 36-byte outpoint, a
    /// 107-byte script with its 1-byte length, and a 4-byte sequence number.
    const P2PKH_INPUT_SIZE: u32 = 148;
    /// A P2PKH output: an 8-byte value and a 25-byte script with its 1-byte
    /// length.
    const P2PKH_OUTPUT_SIZE: u32 = 34;

    fn counts(values: [u32; 7]) -> TransactionComponentCounts {
        TransactionComponentCounts {
            transparent_input_count: values[0],
            transparent_output_count: values[1],
            sapling_spend_count: values[2],
            sapling_output_count: values[3],
            orchard_action_count: values[4],
            ironwood_action_count: values[5],
            sprout_joinsplit_count: values[6],
            transparent_legacy_input_size_bytes: values[0] * P2PKH_INPUT_SIZE,
            transparent_pq_input_size_bytes: 0,
            transparent_output_size_bytes: values[1] * P2PKH_OUTPUT_SIZE,
        }
    }

    fn balances(
        sprout: i64,
        sapling: i64,
        orchard: i64,
        ironwood: i64,
    ) -> TransactionIntrinsicValueBalances {
        TransactionIntrinsicValueBalances::new(sprout, sapling, orchard, ironwood)
    }

    fn spent(output_index: u32) -> TransparentOutPoint {
        TransparentOutPoint::new(TransactionId::from_bytes([9; 32]), output_index)
    }

    fn inputs<const N: usize>(
        input_values_zat: [Option<u64>; N],
    ) -> Vec<(TransparentOutPoint, Option<u64>)> {
        input_values_zat
            .into_iter()
            .zip(0_u32..)
            .map(|(input_zat, output_index)| (spent(output_index), input_zat))
            .collect()
    }

    fn versioned(
        version: TransactionVersion,
        component_counts: TransactionComponentCounts,
        unsupported_sections: &[UnsupportedSection],
    ) -> TransactionPublicFacts {
        TransactionPublicFacts {
            version,
            unsupported_sections: unsupported_sections.to_vec(),
            ..facts(component_counts, false)
        }
    }

    const PRE_OVERWINTER_V3: TransactionVersion = TransactionVersion::Unsupported {
        effective_version: 3,
        version_group_id: None,
    };

    #[test]
    fn a_derived_fee_deducts_burns_once_after_resolving_every_spend() {
        let mut tx = facts(counts([2, 1, 0, 0, 0, 0, 0]), false);
        tx.zip233_amount_zat = Some(7);
        let shielded = Some(balances(0, 11, -3, 0));
        for (second, expected) in [(Some(4), Some(15)), (None, None)] {
            assert_eq!(
                transaction_fee_zat(&tx, shielded, inputs([Some(30), second]), [20]),
                Ok(expected)
            );
        }
    }

    #[test]
    fn transparent_only_fee_is_inputs_minus_outputs() {
        let transaction = facts(counts([2, 1, 0, 0, 0, 0, 0]), false);
        assert_eq!(
            transaction_fee_zat(
                &transaction,
                Some(balances(0, 0, 0, 0)),
                inputs([Some(30_000), Some(20_000)]),
                [40_000]
            ),
            Ok(Some(10_000))
        );
    }

    #[test]
    fn shielding_fee_subtracts_the_value_entering_the_pool() {
        let transaction = facts(counts([1, 0, 0, 2, 0, 0, 0]), false);
        assert_eq!(
            transaction_fee_zat(
                &transaction,
                Some(balances(0, -45_000, 0, 0)),
                inputs([Some(50_000)]),
                []
            ),
            Ok(Some(5_000))
        );
    }

    #[test]
    fn sprout_shielding_fee_subtracts_the_value_entering_the_pool() {
        // vpub_old 45,000 into one JoinSplit gives a Sprout balance of -45,000.
        let transaction = versioned(TransactionVersion::V2, counts([1, 0, 0, 0, 0, 0, 1]), &[]);
        assert_eq!(
            transaction_fee_zat(
                &transaction,
                Some(balances(-45_000, 0, 0, 0)),
                inputs([Some(50_000)]),
                []
            ),
            Ok(Some(5_000))
        );
    }

    #[test]
    fn deshielding_fee_adds_the_value_leaving_the_pool() {
        let transaction = facts(counts([0, 1, 1, 0, 0, 0, 0]), false);
        assert_eq!(
            transaction_fee_zat(&transaction, Some(balances(0, 0, 50_000, 0)), [], [45_000]),
            Ok(Some(5_000))
        );
    }

    #[test]
    fn fully_shielded_fee_is_the_net_value_balance() {
        let sapling = facts(counts([0, 0, 1, 2, 0, 0, 0]), false);
        assert_eq!(
            transaction_fee_zat(&sapling, Some(balances(0, 10_000, 0, 0)), [], []),
            Ok(Some(10_000))
        );
        let orchard = facts(counts([0, 0, 0, 0, 2, 0, 0]), false);
        assert_eq!(
            transaction_fee_zat(&orchard, Some(balances(0, 0, 15_000, 0)), [], []),
            Ok(Some(15_000))
        );
    }

    #[test]
    fn zero_fee_is_known_rather_than_negative() -> Result<(), TransactionFeeError> {
        let transaction = facts(counts([0, 1, 1, 0, 0, 0, 0]), false);
        assert_eq!(
            transaction_fee_zat(&transaction, Some(balances(0, 9_000, 0, 0)), [], [9_000]),
            Ok(Some(0))
        );
        assert_eq!(
            TransactionFeeBasis::new(&transaction, Some(balances(0, 9_000, 0, 0)), [], [9_000])?,
            TransactionFeeBasis::Known { fee_zat: 0 }
        );
        let spending = facts(counts([1, 1, 0, 0, 0, 0, 0]), false);
        assert_eq!(
            transaction_fee_zat(
                &spending,
                Some(balances(0, 0, 0, 0)),
                inputs([Some(7)]),
                [7]
            ),
            Ok(Some(0))
        );
        Ok(())
    }

    #[test]
    fn fee_combines_every_pool_and_output() {
        let transaction = facts(counts([1, 2, 1, 1, 1, 1, 1]), false);
        assert_eq!(
            transaction_fee_zat(
                &transaction,
                Some(balances(-11, 30, -5, 50)),
                inputs([Some(100)]),
                [12, 20]
            ),
            Ok(Some(132))
        );
    }

    #[test]
    fn every_version_with_read_value_flow_has_a_fee() {
        let activations = NetworkUpgradeActivations::empty(Network::ZcashMainnet);
        let height = BlockHeight::new(1);
        for version in [
            TransactionVersion::V1,
            TransactionVersion::V2,
            TransactionVersion::V3,
            TransactionVersion::V4,
            TransactionVersion::V5,
            TransactionVersion::V6,
        ] {
            let transaction = versioned(version, counts([1, 1, 0, 0, 0, 0, 0]), &[]);
            assert_eq!(
                transaction_fee_zat(
                    &transaction,
                    Some(balances(0, 0, 0, 0)),
                    inputs([Some(12_000)]),
                    [2_000]
                ),
                Ok(Some(10_000)),
                "{version:?}"
            );
            assert_eq!(
                zip317_conventional_fee_zat(&transaction, &activations, height),
                Some(10_000),
                "{version:?}"
            );
        }
    }

    #[test]
    fn pre_overwinter_version_above_two_has_a_fee() {
        let activations = NetworkUpgradeActivations::empty(Network::ZcashMainnet);
        let height = BlockHeight::new(1);
        // The decoder reads this version in the version 2 layout and marks it
        // only with `FutureVersionHeader`.
        let transaction = versioned(
            PRE_OVERWINTER_V3,
            counts([0, 1, 0, 0, 0, 0, 1]),
            &[UnsupportedSection::FutureVersionHeader],
        );
        assert_eq!(
            transaction_fee_zat(&transaction, Some(balances(6_000, 0, 0, 0)), [], [1_000]),
            Ok(Some(5_000))
        );
        assert_eq!(
            zip317_conventional_fee_zat(&transaction, &activations, height),
            Some(15_000)
        );
    }

    #[test]
    fn coinbase_has_no_fee() {
        let coinbase = facts(counts([1, 1, 0, 0, 0, 0, 0]), true);
        assert_eq!(
            transaction_fee_zat(
                &coinbase,
                Some(balances(0, 0, 0, 0)),
                [(TransparentOutPoint::COINBASE_SENTINEL, None)],
                [625_000]
            ),
            Ok(None)
        );
    }

    #[test]
    fn unknown_facts_leave_the_fee_unknown() {
        let transaction = facts(counts([2, 1, 0, 0, 0, 0, 0]), false);
        assert_eq!(
            transaction_fee_zat(
                &transaction,
                Some(balances(0, 0, 0, 0)),
                inputs([Some(10), None]),
                [1]
            ),
            Ok(None)
        );
        assert_eq!(
            transaction_fee_zat(&transaction, None, inputs([Some(10), Some(10)]), [1]),
            Ok(None)
        );

        let unknown_version_group = TransactionVersion::Unsupported {
            effective_version: 5,
            version_group_id: Some(0x26A7_270A),
        };
        let shielded = counts([0, 0, 0, 0, 0, 0, 0]);
        for unread in [
            versioned(unknown_version_group, shielded, &[]),
            versioned(
                unknown_version_group,
                shielded,
                &[UnsupportedSection::FutureVersionHeader],
            ),
            versioned(
                TransactionVersion::V5,
                shielded,
                &[UnsupportedSection::FutureShieldedProtocol],
            ),
            versioned(
                PRE_OVERWINTER_V3,
                shielded,
                &[
                    UnsupportedSection::FutureVersionHeader,
                    UnsupportedSection::FutureShieldedProtocol,
                ],
            ),
            // Only an unnamed pre-Overwinter version above 2 is read in the
            // version 2 layout.
            versioned(
                TransactionVersion::Unsupported {
                    effective_version: 2,
                    version_group_id: None,
                },
                shielded,
                &[UnsupportedSection::FutureVersionHeader],
            ),
        ] {
            assert_eq!(
                transaction_fee_zat(&unread, Some(balances(0, 10, 0, 0)), [], []),
                Ok(None),
                "{unread:?}"
            );
        }
    }

    #[test]
    fn counts_that_disagree_with_the_facts_leave_the_fee_unknown() {
        let transaction = facts(counts([2, 1, 0, 0, 0, 0, 0]), false);
        let balanced = Some(balances(0, 0, 0, 0));
        assert_eq!(
            transaction_fee_zat(&transaction, balanced, inputs([Some(30_000)]), [10_000]),
            Ok(None)
        );
        assert_eq!(
            transaction_fee_zat(
                &transaction,
                balanced,
                inputs([Some(30_000), Some(1), Some(1)]),
                [10_000]
            ),
            Ok(None)
        );
        assert_eq!(
            transaction_fee_zat(
                &transaction,
                balanced,
                inputs([Some(30_000), Some(1)]),
                [10_000, 1]
            ),
            Ok(None)
        );
        assert_eq!(
            transaction_fee_zat(&transaction, balanced, inputs([Some(30_000), Some(1)]), []),
            Ok(None)
        );
    }

    #[test]
    fn null_prevout_on_a_spending_transaction_leaves_the_fee_unknown()
    -> Result<(), TransactionFeeError> {
        let transaction = facts(counts([2, 1, 0, 0, 0, 0, 0]), false);
        let spent_outpoints = [spent(0), TransparentOutPoint::COINBASE_SENTINEL];
        assert_eq!(
            transaction_fee_zat(
                &transaction,
                Some(balances(0, 0, 0, 0)),
                spent_outpoints.into_iter().zip([Some(30_000), Some(1)]),
                [10_000]
            ),
            Ok(None)
        );
        assert_eq!(
            TransactionFeeBasis::new(
                &transaction,
                Some(balances(0, 0, 0, 0)),
                spent_outpoints,
                [10_000]
            )?,
            TransactionFeeBasis::Unknown
        );
        Ok(())
    }

    #[test]
    fn negative_fee_is_refused() {
        let transaction = facts(counts([1, 1, 0, 0, 0, 0, 0]), false);
        assert_eq!(
            transaction_fee_zat(
                &transaction,
                Some(balances(0, 0, 0, 0)),
                inputs([Some(10)]),
                [11]
            ),
            Err(TransactionFeeError::NegativeFee { fee_zat: -1 })
        );
        let shielded = facts(counts([0, 1, 1, 0, 0, 0, 0]), false);
        assert_eq!(
            TransactionFeeBasis::new(&shielded, Some(balances(0, 10, 0, 0)), [], [11]),
            Err(TransactionFeeError::NegativeFee { fee_zat: -1 })
        );
    }

    #[test]
    fn fee_beyond_u64_is_refused() {
        let transaction = facts(counts([2, 0, 0, 0, 0, 0, 0]), false);
        assert_eq!(
            transaction_fee_zat(
                &transaction,
                Some(balances(0, 0, 0, 0)),
                inputs([Some(u64::MAX), Some(1)]),
                []
            ),
            Err(TransactionFeeError::FeeOutOfRange)
        );
        let one_input = facts(counts([1, 0, 0, 0, 0, 0, 0]), false);
        assert_eq!(
            transaction_fee_zat(
                &one_input,
                Some(balances(0, 0, 0, 0)),
                inputs([Some(u64::MAX)]),
                []
            ),
            Ok(Some(u64::MAX))
        );
    }

    #[test]
    fn basis_tells_known_pending_and_unknown_fees_apart() -> Result<(), TransactionFeeError> {
        let shielded = facts(counts([0, 1, 1, 0, 0, 0, 0]), false);
        let known = TransactionFeeBasis::new(&shielded, Some(balances(0, 9, 0, 0)), [], [4])?;
        assert_eq!(known, TransactionFeeBasis::Known { fee_zat: 5 });
        assert_eq!(known.fee_zat([]), Ok(Some(5)));
        assert_eq!(known.fee_zat([Some(1)]), Ok(Some(5)));

        let transaction = facts(counts([1, 1, 1, 0, 0, 0, 0]), false);
        let pending =
            TransactionFeeBasis::new(&transaction, Some(balances(0, 7, 0, 0)), [spent(0)], [3])?;
        assert!(matches!(pending, TransactionFeeBasis::NeedsInputValues(_)));
        assert_eq!(
            pending.fee_zat([Some(5)]),
            transaction_fee_zat(
                &transaction,
                Some(balances(0, 7, 0, 0)),
                inputs([Some(5)]),
                [3]
            )
        );
        assert_eq!(pending.fee_zat([Some(5)]), Ok(Some(9)));
        assert_eq!(pending.fee_zat([None]), Ok(None));
        assert_eq!(pending.fee_zat([]), Ok(None));
        assert_eq!(pending.fee_zat([Some(5), Some(5)]), Ok(None));

        let coinbase = facts(counts([1, 1, 0, 0, 0, 0, 0]), true);
        let coinbase_basis = TransactionFeeBasis::new(
            &coinbase,
            Some(balances(0, 0, 0, 0)),
            [TransparentOutPoint::COINBASE_SENTINEL],
            [3],
        )?;
        assert_eq!(coinbase_basis, TransactionFeeBasis::Unknown);
        assert_eq!(coinbase_basis.fee_zat([Some(5)]), Ok(None));

        let without_balances = TransactionFeeBasis::new(&transaction, None, [spent(0)], [3])?;
        assert_eq!(without_balances, TransactionFeeBasis::Unknown);
        Ok(())
    }

    #[test]
    fn version_7_fee_is_the_stated_fee_without_previous_outputs() -> Result<(), TransactionFeeError>
    {
        let regtest_nu8 = activations_with_nu8(Network::ZcashRegtest, 1);
        let regtest_empty = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        let height = BlockHeight::new(1);
        let stated = TransactionPublicFacts {
            explicit_fee_zat: Some(21_200),
            ..versioned(TransactionVersion::V7, counts([2, 3, 0, 0, 0, 0, 0]), &[])
        };
        // No value balances, an unresolved input, and counts that disagree
        // with the facts: none of them is read.
        assert_eq!(
            TransactionFeeBasis::new(&stated, None, [spent(0)], [1])?,
            TransactionFeeBasis::Known { fee_zat: 21_200 }
        );
        assert_eq!(
            transaction_fee_zat(&stated, None, inputs([None, Some(1)]), []),
            Ok(Some(21_200))
        );
        // A ZIP 233 NSM removal is distinct from the paid fee: it does not
        // add to the fee even when the fee itself is zero.
        let with_nsm = TransactionPublicFacts {
            zip233_amount_zat: Some(100),
            ..stated.clone()
        };
        assert_eq!(
            transaction_fee_zat(&with_nsm, None, inputs([None, Some(1)]), []),
            Ok(Some(21_200))
        );
        let zero_fee_with_nsm = TransactionPublicFacts {
            explicit_fee_zat: Some(0),
            zip233_amount_zat: Some(100),
            ..stated.clone()
        };
        assert_eq!(
            transaction_fee_zat(&zero_fee_with_nsm, None, inputs([None, Some(1)]), []),
            Ok(Some(0))
        );
        // Under NU8 Revision 3, 2 * 148 legacy bytes take ceil(5 * 296 / 800) = 2
        // input actions, while 3 * 34 output bytes take 3 output actions.
        assert_eq!(
            zip317_conventional_fee_zat(&stated, &regtest_nu8, height),
            Some(3_000)
        );
        // Version 7 without NU8 activation at the evaluated height is refused.
        assert_eq!(
            stated.try_zip317_logical_actions(&regtest_empty, height),
            Err(ActionCountingError::Version7BeforeNu8 { height })
        );
        assert_eq!(
            zip317_conventional_fee_zat(&stated, &regtest_empty, height),
            None
        );

        let coinbase = TransactionPublicFacts {
            is_coinbase: true,
            ..stated.clone()
        };
        let silent = TransactionPublicFacts {
            explicit_fee_zat: None,
            ..stated.clone()
        };
        let pre_v7 = TransactionPublicFacts {
            version: TransactionVersion::V6,
            ..stated
        };
        for unstated in [&coinbase, &silent] {
            assert_eq!(
                TransactionFeeBasis::new(unstated, Some(balances(0, 0, 0, 0)), [], [])?,
                TransactionFeeBasis::Unknown,
                "{unstated:?}"
            );
        }
        // A stated fee on an earlier version is not a fee fact; the fee is
        // derived as for every version 6 transaction.
        assert_eq!(
            transaction_fee_zat(
                &pre_v7,
                Some(balances(0, 0, 0, 0)),
                inputs([Some(10), Some(10)]),
                [5, 5, 5]
            ),
            Ok(Some(5))
        );
        Ok(())
    }

    #[test]
    fn marginal_fee_drops_at_the_fee_reduction_height() {
        for (network, reduction) in [
            (Network::ZcashMainnet, MAINNET_REDUCTION),
            (Network::ZcashTestnet, TESTNET_REDUCTION),
        ] {
            assert_eq!(
                zip317_marginal_fee_zat(network, BlockHeight::new(reduction - 1)),
                5_000
            );
            assert_eq!(
                zip317_marginal_fee_zat(network, BlockHeight::new(reduction)),
                1_000
            );
        }
        assert_eq!(
            zip317_marginal_fee_zat(Network::ZcashRegtest, BlockHeight::new(0)),
            1_000
        );
    }

    #[test]
    fn conventional_fee_matches_zip_317_on_both_sides_of_the_reduction() {
        let mainnet = NetworkUpgradeActivations::empty(Network::ZcashMainnet);
        let testnet = NetworkUpgradeActivations::empty(Network::ZcashTestnet);
        let before = BlockHeight::new(MAINNET_REDUCTION - 1);
        let from = BlockHeight::new(MAINNET_REDUCTION);
        // 1 transparent input and output: 1 logical action, billed as 2.
        let p2pkh = facts(counts([1, 1, 0, 0, 0, 0, 0]), false);
        // max(1, 2) transparent + max(1, 0) Sapling + 3 Orchard = 6.
        let mixed = facts(counts([1, 2, 1, 0, 3, 0, 0]), false);
        // max(4, 7) Sapling = 7.
        let sapling = facts(counts([0, 0, 4, 7, 0, 0, 0]), false);
        // 3 Orchard + 2 Ironwood = 5.
        let orchard_ironwood = facts(counts([0, 0, 0, 0, 3, 2, 0]), false);
        // 2 per Sprout JoinSplit + 1 transparent output = 3.
        let sprout = facts(counts([0, 1, 0, 0, 0, 0, 1]), false);
        for (transaction, actions) in [
            (&p2pkh, 2),
            (&mixed, 6),
            (&sapling, 7),
            (&orchard_ironwood, 5),
            (&sprout, 3),
        ] {
            assert_eq!(
                zip317_conventional_fee_zat(transaction, &mainnet, before),
                Some(5_000 * actions)
            );
            assert_eq!(
                zip317_conventional_fee_zat(transaction, &mainnet, from),
                Some(1_000 * actions)
            );
        }
        let testnet_from = BlockHeight::new(TESTNET_REDUCTION);
        assert_eq!(
            zip317_conventional_fee_zat(&p2pkh, &testnet, testnet_from),
            Some(2_000)
        );
        assert_eq!(
            zip317_conventional_fee_zat(&p2pkh, &testnet, from),
            Some(10_000)
        );
    }

    #[test]
    fn conventional_fee_is_absent_where_logical_actions_are_unknown() {
        let mainnet = NetworkUpgradeActivations::empty(Network::ZcashMainnet);
        let height = BlockHeight::new(1);
        let coinbase = facts(counts([1, 1, 0, 0, 0, 0, 0]), true);
        assert_eq!(
            zip317_conventional_fee_zat(&coinbase, &mainnet, height),
            None
        );
        let mut unmodelled = facts(counts([1, 1, 0, 0, 0, 0, 0]), false);
        unmodelled
            .unsupported_sections
            .push(UnsupportedSection::FutureVersionHeader);
        assert_eq!(
            zip317_conventional_fee_zat(&unmodelled, &mainnet, height),
            None
        );
        let unknown_version_group = versioned(
            TransactionVersion::Unsupported {
                effective_version: 5,
                version_group_id: Some(0x26A7_270A),
            },
            counts([1, 1, 0, 0, 0, 0, 0]),
            &[],
        );
        assert_eq!(
            zip317_conventional_fee_zat(&unknown_version_group, &mainnet, height),
            None
        );
    }

    #[test]
    fn grace_actions_floor_the_billed_actions() {
        let height = BlockHeight::new(MAINNET_REDUCTION);
        for logical_actions in [0, 1, 2] {
            assert_eq!(
                zip317_fee_for_logical_actions_zat(logical_actions, Network::ZcashMainnet, height),
                2_000
            );
        }
        assert_eq!(
            zip317_fee_for_logical_actions_zat(3, Network::ZcashMainnet, height),
            3_000
        );
    }
}
