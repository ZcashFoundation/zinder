//! Public-facts read-model for explorer transaction views.
//!
//! Single typed value the explorer plane returns when rendering a
//! transaction page. Parsed once at the source boundary
//! (`zinder_source::parse_transaction_public_fact_set`) from raw serialized
//! transaction bytes plus the node-discovered network upgrade table.
//! Carries everything the wallet plane already publishes plus the
//! ZIP-aware version, lock-time, expiry-height, component counts, and
//! privacy classification the explorer needs.
//!
//! The full design contract lives in
//! [ADR-0018](../../../docs/adrs/0018-transaction-facts-status-and-broadcast.md).

use crate::{AuthDigest, BlockHeight, ConsensusBranchId, TransactionId};

/// Wallet-transaction identifier carrying the witness-data commitment.
///
/// Per [ZIP-239](https://zips.z.cash/zip-0239), v5 transactions are relayed
/// under `MSG_WTX` with `wtxid = txid || auth_digest` (64 bytes total).
/// Pre-v5 transactions have no distinct wtxid because their txid already
/// covers their witness data; `Wtxid` is therefore only populated for v5+
/// transactions and `None` otherwise.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Wtxid([u8; 64]);

impl Wtxid {
    /// Creates a wtxid from canonical 64-byte material (`txid || auth_digest`).
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 64]) -> Self {
        Self(bytes)
    }

    /// Returns the wtxid bytes.
    #[must_use]
    pub const fn as_bytes(self) -> [u8; 64] {
        self.0
    }

    /// Returns the leading 32 bytes (`txid` half) of the wtxid.
    #[must_use]
    pub const fn txid_bytes(self) -> [u8; 32] {
        let mut out = [0_u8; 32];
        let mut idx = 0;
        while idx < 32 {
            out[idx] = self.0[idx];
            idx += 1;
        }
        out
    }
}

/// Coarse transaction-format identifier surfaced on the explorer wire.
///
/// Carries the integer `effective_version` from [ZIP-225](https://zips.z.cash/zip-0225)
/// for every variant plus the `version_group_id` from the v3/v4/v5 header so
/// future variants stay distinguishable without inventing fresh enum values.
/// `Unsupported` covers transactions whose effective version the parser
/// does not model; the explorer surface degrades to `unsupported_sections`
/// and `PrivacyShape::Unclassified` for those rows instead of failing
/// outright.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransactionVersion {
    /// Sprout v1 transaction (pre-Overwinter).
    V1,
    /// Sprout v2 transaction (pre-Overwinter).
    V2,
    /// Overwinter-activated v3 transaction.
    V3,
    /// Sapling-activated v4 transaction.
    V4,
    /// NU5-activated v5 transaction.
    V5,
    /// NU6.3/Ironwood-activated v6 transaction.
    V6,
    /// NU8-activated v7 transaction, the extensible format of
    /// [ZIP-248](https://zips.z.cash/zip-0248).
    V7,
    /// Transaction format the parser does not model end-to-end.
    Unsupported {
        /// Raw effective-version field from the transaction header.
        effective_version: u32,
        /// Raw `version_group_id` when one is present in the header.
        version_group_id: Option<u32>,
    },
}

impl TransactionVersion {
    /// Returns the effective-version integer the wire surface advertises.
    #[must_use]
    pub const fn effective_version(self) -> u32 {
        match self {
            Self::V1 => 1,
            Self::V2 => 2,
            Self::V3 => 3,
            Self::V4 => 4,
            Self::V5 => 5,
            Self::V6 => 6,
            Self::V7 => 7,
            Self::Unsupported {
                effective_version, ..
            } => effective_version,
        }
    }

    /// Returns `true` for any version Zinder fully models.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        !matches!(self, Self::Unsupported { .. })
    }
}

/// Lock-time classification kept thin so the wire can carry it as a oneof.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LockTime {
    /// No lock-time constraint applies (header value zero or all sequences max).
    Unlocked,
    /// Lock time interpreted as a block height.
    Height(BlockHeight),
    /// Lock time interpreted as a Unix epoch seconds value.
    UnixSeconds(u64),
}

/// Coarse privacy classification surfaced verbatim on the explorer wire.
///
/// Computed by [`classify_privacy_shape`] from the component counts and
/// `is_coinbase` flag; the classifier does not look at scripts, values, or
/// shielded encryption blobs. Every transaction the explorer renders falls
/// into exactly one shape; `Unclassified` covers `TransactionVersion::Unsupported`
/// rows where the parser could not extract reliable component counts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrivacyShape {
    /// Transparent inputs and outputs only.
    TransparentOnly,
    /// Transparent inputs, shielded outputs, no shielded inputs.
    Shielding,
    /// Shielded inputs, transparent outputs, no shielded outputs.
    Deshielding,
    /// Shielded inputs and outputs only, no transparent components.
    ShieldedOnly,
    /// Mixed transparent and shielded components on both sides.
    Mixed,
    /// Coinbase transaction with transparent-only outputs.
    Coinbase,
    /// Coinbase transaction with shielded outputs ([ZIP-213](https://zips.z.cash/zip-0213)).
    ShieldedCoinbase,
    /// Parser could not classify because the transaction version is unsupported.
    Unclassified,
}

/// Forward-compatibility marker for transaction sections the parser does not model.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum UnsupportedSection {
    /// Future transaction-version header the parser does not decode.
    FutureVersionHeader,
    /// Future shielded protocol the parser does not iterate.
    FutureShieldedProtocol,
}

impl UnsupportedSection {
    /// Returns the stable numeric identifier of this transaction section.
    #[must_use]
    pub const fn id(self) -> u8 {
        match self {
            Self::FutureVersionHeader => 1,
            Self::FutureShieldedProtocol => 2,
        }
    }
}

/// Component counts feeding [`classify_privacy_shape`] and the wire surface.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransactionComponentCounts {
    /// Transparent input count, counting a coinbase input and the
    /// post-quantum inputs of a version 7 transaction.
    pub transparent_input_count: u32,
    /// Transparent output count, counting the post-quantum outputs of a
    /// version 7 transaction.
    pub transparent_output_count: u32,
    /// Sapling spend count.
    pub sapling_spend_count: u32,
    /// Sapling output count.
    pub sapling_output_count: u32,
    /// Orchard action count.
    pub orchard_action_count: u32,
    /// Ironwood action count.
    pub ironwood_action_count: u32,
    /// Sprout `JoinSplit` count.
    pub sprout_joinsplit_count: u32,
    /// Serialized size of the transparent inputs in bytes, ZIP 317's
    /// `tx_in_total_size`. A post-quantum input counts as its 36-byte
    /// outpoint, 4-byte sequence number, 2-byte `sighashInfo`, and
    /// length-prefixed script.
    pub transparent_input_size_bytes: u32,
    /// Serialized size of the transparent outputs in bytes, ZIP 317's
    /// `tx_out_total_size`. A post-quantum output counts as 42 bytes.
    pub transparent_output_size_bytes: u32,
}

/// ZIP 317 `p2pkh_standard_input_size`, in bytes.
const ZIP317_P2PKH_STANDARD_INPUT_SIZE: u32 = 150;
/// ZIP 317 `p2pkh_standard_output_size`, in bytes.
const ZIP317_P2PKH_STANDARD_OUTPUT_SIZE: u32 = 34;
/// Smallest serialized transparent input: an outpoint, an empty
/// length-prefixed script, and a sequence number.
const MIN_TRANSPARENT_INPUT_SIZE: u64 = 36 + 1 + 4;
/// Smallest serialized transparent output: a value and an empty
/// length-prefixed script.
const MIN_TRANSPARENT_OUTPUT_SIZE: u64 = 8 + 1;

impl TransactionComponentCounts {
    /// All-zero counts marker, useful as a default for unsupported transactions.
    pub const EMPTY: Self = Self {
        transparent_input_count: 0,
        transparent_output_count: 0,
        sapling_spend_count: 0,
        sapling_output_count: 0,
        orchard_action_count: 0,
        ironwood_action_count: 0,
        sprout_joinsplit_count: 0,
        transparent_input_size_bytes: 0,
        transparent_output_size_bytes: 0,
    };

    /// Returns `true` when the transparent sizes can hold the counted
    /// inputs and outputs: zero without any, and at least the smallest
    /// serialized input or output for each one.
    ///
    /// Stored counts that fail this check were written without their sizes.
    #[must_use]
    pub fn transparent_sizes_fit_counts(self) -> bool {
        fn fits(count: u32, size_bytes: u32, min_size: u64) -> bool {
            if count == 0 {
                size_bytes == 0
            } else {
                u64::from(size_bytes) >= u64::from(count) * min_size
            }
        }
        fits(
            self.transparent_input_count,
            self.transparent_input_size_bytes,
            MIN_TRANSPARENT_INPUT_SIZE,
        ) && fits(
            self.transparent_output_count,
            self.transparent_output_size_bytes,
            MIN_TRANSPARENT_OUTPUT_SIZE,
        )
    }

    /// Returns `true` when the transaction has any transparent inputs.
    #[must_use]
    pub const fn has_transparent_input(self) -> bool {
        self.transparent_input_count > 0
    }

    /// Returns `true` when the transaction has any transparent outputs.
    #[must_use]
    pub const fn has_transparent_output(self) -> bool {
        self.transparent_output_count > 0
    }

    /// Returns `true` when the transaction has any shielded inputs
    /// (Sapling spend, Orchard or Ironwood action acting as spend, or Sprout
    /// `JoinSplit`).
    #[must_use]
    pub const fn has_shielded_input(self) -> bool {
        self.sapling_spend_count > 0
            || self.orchard_action_count > 0
            || self.ironwood_action_count > 0
            || self.sprout_joinsplit_count > 0
    }

    /// Returns the [ZIP-317](https://zips.z.cash/zip-0317) logical-action
    /// count for this component shape.
    ///
    /// The count is the sum of each pool's contribution:
    ///
    /// ```text
    /// max(ceil(transparent_input_size_bytes / 150),
    ///     ceil(transparent_output_size_bytes / 34))
    ///   + 2 * sprout_joinsplit_count
    ///   + max(sapling_spend_count, sapling_output_count)
    ///   + orchard_action_count
    ///   + ironwood_action_count
    /// ```
    ///
    /// The grace-actions floor is **not** applied here; this is the raw
    /// shape-derived count consumers surface on per-transaction views.
    /// [`zip317_conventional_fee_zat`](crate::zip317_conventional_fee_zat)
    /// applies it.
    #[must_use]
    pub const fn logical_actions(self) -> u32 {
        let input_actions = self
            .transparent_input_size_bytes
            .div_ceil(ZIP317_P2PKH_STANDARD_INPUT_SIZE);
        let output_actions = self
            .transparent_output_size_bytes
            .div_ceil(ZIP317_P2PKH_STANDARD_OUTPUT_SIZE);
        let transparent_logical = if input_actions > output_actions {
            input_actions
        } else {
            output_actions
        };
        let sapling_logical = if self.sapling_spend_count > self.sapling_output_count {
            self.sapling_spend_count
        } else {
            self.sapling_output_count
        };
        transparent_logical
            .saturating_add(self.sprout_joinsplit_count.saturating_mul(2))
            .saturating_add(sapling_logical)
            .saturating_add(self.orchard_action_count)
            .saturating_add(self.ironwood_action_count)
    }

    /// Returns `true` when the transaction has any shielded outputs
    /// (Sapling output, Orchard or Ironwood action acting as output, or Sprout
    /// `JoinSplit`).
    #[must_use]
    pub const fn has_shielded_output(self) -> bool {
        self.sapling_output_count > 0
            || self.orchard_action_count > 0
            || self.ironwood_action_count > 0
            || self.sprout_joinsplit_count > 0
    }
}

/// Read-model carrying every public fact the explorer renders for a transaction.
///
/// Constructed once by `zinder_source::parse_transaction_public_fact_set` and
/// surfaced verbatim on `ExplorerQuery.TransactionDetail`. Wallet ingest and
/// the mempool entry hydration path will adopt the same struct in subsequent
/// slices so all three call sites share one parse. Adding a new field is a
/// breaking change for external constructors; the struct stays passive on
/// purpose so callers spell out every field at construction time.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionPublicFacts {
    /// Canonical transaction identifier.
    pub transaction_id: TransactionId,
    /// ZIP-244 authorization digest (v5+; `None` for v1-v4).
    pub auth_digest: Option<AuthDigest>,
    /// ZIP-239 witness-data identifier (v5+; `None` for v1-v4).
    pub wtxid: Option<Wtxid>,
    /// Coarse transaction-format identifier.
    pub version: TransactionVersion,
    /// Consensus branch ID that authorized the transaction.
    ///
    /// Pulled from the transaction header for v5+; resolved from the node
    /// activation table for v3/v4 transactions; `None` for v1/v2 (no
    /// `nVersionGroupId` field on those legacy headers).
    pub consensus_branch_id: Option<ConsensusBranchId>,
    /// Lock-time classification.
    pub lock_time: LockTime,
    /// [ZIP-203](https://zips.z.cash/zip-0203) `nExpiryHeight` when present and
    /// non-sentinel. `None` for v1/v2 (no expiry field) and for the
    /// "no expiry" sentinel value 0.
    pub expiry_height: Option<BlockHeight>,
    /// Raw transaction byte length.
    pub size_bytes: u32,
    /// Component counts feeding the privacy classifier and wire surface.
    pub counts: TransactionComponentCounts,
    /// Signed Orchard value balance in zatoshis; `Some` only when the
    /// transaction carries an Orchard bundle.
    ///
    /// Positive means net value leaves the chain-wide Orchard pool through this
    /// transaction (its bundle's spends exceed its outputs); negative means net
    /// value enters the pool. A legitimate bundle can balance to `Some(0)`.
    pub orchard_value_balance_zat: Option<i64>,
    /// `anchorOrchard`: the Orchard bundle's shared note-commitment-tree root
    /// that its spends prove membership against; `Some` only when the
    /// transaction carries an Orchard bundle.
    ///
    /// Conformant Orchard-to-Ironwood migration transactions from many
    /// different wallets share this exact root when broadcast in the same
    /// network-wide anchor-height bucket (per the draft ZIP "Orchard to
    /// Ironwood Migration"), which lets a later consumer group them into
    /// privacy cohorts.
    pub orchard_anchor: Option<[u8; 32]>,
    /// Signed Ironwood value balance in zatoshis; `Some` only when the
    /// transaction carries an Ironwood bundle.
    ///
    /// Positive means net value leaves the chain-wide Ironwood pool through this
    /// transaction (its bundle's spends exceed its outputs); negative means net
    /// value enters the pool. A legitimate bundle can balance to `Some(0)`.
    pub ironwood_value_balance_zat: Option<i64>,
    /// Coarse privacy classification.
    pub privacy_shape: PrivacyShape,
    /// `true` when the transaction is a coinbase row.
    pub is_coinbase: bool,
    /// Forward-compatibility markers for sections the parser does not decode.
    pub unsupported_sections: Vec<UnsupportedSection>,
    /// Fee a version 7 transaction states explicitly, in zatoshis: the
    /// negated value delta of its fee bundle
    /// ([ZIP 248](https://zips.z.cash/zip-0248)).
    ///
    /// `None` for earlier versions, whose fee is derived from their value
    /// flow, and for a coinbase, whose fee bundle holds the fees it collects.
    pub explicit_fee_zat: Option<u64>,
    /// Value a version 7 transaction removes from circulation into the
    /// Network Sustainability Mechanism, in zatoshis: the negated value delta
    /// of its ZIP 233 NSM bundle (bundle type 6,
    /// [ZIP 233](https://zips.z.cash/zip-0233)).
    ///
    /// `None` when the transaction carries no ZIP 233 NSM delta, including
    /// every transaction before version 7.
    pub zip233_amount_zat: Option<u64>,
}

impl TransactionPublicFacts {
    /// Returns the fee in zatoshis that a non-coinbase version 7
    /// transaction states in its own bytes.
    #[must_use]
    pub const fn stated_fee_zat(&self) -> Option<u64> {
        if matches!(self.version, TransactionVersion::V7) && !self.is_coinbase {
            self.explicit_fee_zat
        } else {
            None
        }
    }
}

/// Classifies a transaction's privacy shape from its component counts.
///
/// Pure function on the counts struct and `is_coinbase` flag; no I/O, no
/// transaction bytes. Coinbase transactions classify as
/// [`PrivacyShape::Coinbase`] when their outputs are transparent-only and
/// [`PrivacyShape::ShieldedCoinbase`] when they contain Sapling outputs or
/// Orchard or Ironwood actions per [ZIP-213](https://zips.z.cash/zip-0213).
/// Non-coinbase transactions classify into the four pure shapes
/// ([`PrivacyShape::TransparentOnly`], [`Shielding`](PrivacyShape::Shielding),
/// [`Deshielding`](PrivacyShape::Deshielding),
/// [`ShieldedOnly`](PrivacyShape::ShieldedOnly)) when the counts split
/// cleanly, [`PrivacyShape::Mixed`] when both sides carry both kinds, and
/// [`PrivacyShape::Unclassified`] when no rule fires (e.g. zero-input,
/// zero-output transactions or unsupported versions).
#[must_use]
pub fn classify_privacy_shape(
    counts: TransactionComponentCounts,
    is_coinbase: bool,
    version: TransactionVersion,
) -> PrivacyShape {
    if !version.is_supported() {
        return PrivacyShape::Unclassified;
    }
    if is_coinbase {
        return if counts.sapling_output_count > 0
            || counts.orchard_action_count > 0
            || counts.ironwood_action_count > 0
        {
            PrivacyShape::ShieldedCoinbase
        } else {
            PrivacyShape::Coinbase
        };
    }
    classify_non_coinbase(counts)
}

fn classify_non_coinbase(counts: TransactionComponentCounts) -> PrivacyShape {
    let has_transparent_in = counts.has_transparent_input();
    let has_transparent_out = counts.has_transparent_output();
    let has_shielded_in = counts.has_shielded_input();
    let has_shielded_out = counts.has_shielded_output();
    match (
        has_transparent_in,
        has_transparent_out,
        has_shielded_in,
        has_shielded_out,
    ) {
        (true, true, false, false) => PrivacyShape::TransparentOnly,
        (true, _, false, true) if !has_shielded_in => PrivacyShape::Shielding,
        (_, true, true, false) if !has_shielded_out => PrivacyShape::Deshielding,
        (false, false, true, true) => PrivacyShape::ShieldedOnly,
        (true, true, true, true) | (true, _, true, _) | (_, true, _, true) => PrivacyShape::Mixed,
        _ => PrivacyShape::Unclassified,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A P2PKH input spending with a compressed key: a 36-byte outpoint, a
    /// 107-byte script with its 1-byte length, and a 4-byte sequence number.
    const P2PKH_INPUT_SIZE: u32 = 148;
    /// A P2PKH output: an 8-byte value and a 25-byte script with its 1-byte
    /// length.
    const P2PKH_OUTPUT_SIZE: u32 = 34;

    /// Builds counts from a positional array, sizing each transparent input
    /// and output as P2PKH.
    ///
    /// Indices: `[transparent_in, transparent_out, sapling_spend, sapling_out, orchard_action, ironwood_action, sprout_joinsplit]`.
    fn counts(values: [u32; 7]) -> TransactionComponentCounts {
        TransactionComponentCounts {
            transparent_input_count: values[0],
            transparent_output_count: values[1],
            sapling_spend_count: values[2],
            sapling_output_count: values[3],
            orchard_action_count: values[4],
            ironwood_action_count: values[5],
            sprout_joinsplit_count: values[6],
            transparent_input_size_bytes: values[0] * P2PKH_INPUT_SIZE,
            transparent_output_size_bytes: values[1] * P2PKH_OUTPUT_SIZE,
        }
    }

    #[test]
    fn transparent_only_v5_classifies_as_transparent_only() {
        let shape =
            classify_privacy_shape(counts([1, 1, 0, 0, 0, 0, 0]), false, TransactionVersion::V5);
        assert_eq!(shape, PrivacyShape::TransparentOnly);
    }

    #[test]
    fn shielding_v5_classifies_as_shielding() {
        let shape =
            classify_privacy_shape(counts([1, 0, 0, 1, 0, 0, 0]), false, TransactionVersion::V5);
        assert_eq!(shape, PrivacyShape::Shielding);
    }

    #[test]
    fn deshielding_v5_classifies_as_deshielding() {
        let shape =
            classify_privacy_shape(counts([0, 1, 1, 0, 0, 0, 0]), false, TransactionVersion::V5);
        assert_eq!(shape, PrivacyShape::Deshielding);
    }

    #[test]
    fn shielded_only_orchard_classifies_as_shielded_only() {
        let shape =
            classify_privacy_shape(counts([0, 0, 0, 0, 2, 0, 0]), false, TransactionVersion::V5);
        assert_eq!(shape, PrivacyShape::ShieldedOnly);
    }

    #[test]
    fn shielded_only_ironwood_classifies_as_shielded_only() {
        let shape =
            classify_privacy_shape(counts([0, 0, 0, 0, 0, 2, 0]), false, TransactionVersion::V6);
        assert_eq!(shape, PrivacyShape::ShieldedOnly);
    }

    #[test]
    fn mixed_components_classify_as_mixed() {
        let shape =
            classify_privacy_shape(counts([1, 1, 1, 1, 0, 0, 0]), false, TransactionVersion::V5);
        assert_eq!(shape, PrivacyShape::Mixed);
    }

    #[test]
    fn coinbase_transparent_only_classifies_as_coinbase() {
        let shape =
            classify_privacy_shape(counts([1, 1, 0, 0, 0, 0, 0]), true, TransactionVersion::V5);
        assert_eq!(shape, PrivacyShape::Coinbase);
    }

    #[test]
    fn coinbase_with_sapling_outputs_classifies_as_shielded_coinbase() {
        let shape =
            classify_privacy_shape(counts([1, 0, 0, 1, 0, 0, 0]), true, TransactionVersion::V5);
        assert_eq!(shape, PrivacyShape::ShieldedCoinbase);
    }

    #[test]
    fn unsupported_version_classifies_as_unclassified() {
        let unsupported = TransactionVersion::Unsupported {
            effective_version: 6,
            version_group_id: Some(0x0123_4567),
        };
        let shape = classify_privacy_shape(counts([1, 1, 0, 0, 0, 0, 0]), false, unsupported);
        assert_eq!(shape, PrivacyShape::Unclassified);
    }

    #[test]
    fn v6_classifies_as_a_supported_shape_not_unclassified() {
        let shape =
            classify_privacy_shape(counts([1, 1, 1, 1, 0, 0, 0]), false, TransactionVersion::V6);
        assert_eq!(shape, PrivacyShape::Mixed);
    }

    #[test]
    fn logical_actions_sum_pool_contributions() {
        // max(1, 2) transparent + max(1, 0) Sapling + 3 Orchard = 6.
        assert_eq!(counts([1, 2, 1, 0, 3, 0, 0]).logical_actions(), 6);
        // max(4, 7) Sapling = 7.
        assert_eq!(counts([0, 0, 4, 7, 0, 0, 0]).logical_actions(), 7);
        assert_eq!(TransactionComponentCounts::EMPTY.logical_actions(), 0);
    }

    #[test]
    fn logical_actions_sums_pools_rather_than_max_folding() {
        // 2 transparent_in, 2 orchard_action across two pools: the summed
        // contributions give 2 + 2 = 4, not max(2, 2) = 2.
        let payload = counts([2, 0, 0, 0, 2, 0, 0]);
        assert_eq!(payload.logical_actions(), 4);
    }

    #[test]
    fn logical_actions_add_ironwood_actions_marginally() {
        assert_eq!(counts([0, 0, 0, 0, 0, 5, 0]).logical_actions(), 5);
        assert_eq!(counts([0, 0, 0, 0, 3, 2, 0]).logical_actions(), 5);
    }

    #[test]
    fn logical_actions_count_two_per_sprout_joinsplit() {
        // ZIP 317 contribution_Sprout = 2 * nJoinSplit.
        assert_eq!(counts([0, 0, 0, 0, 0, 0, 3]).logical_actions(), 6);
        assert_eq!(counts([1, 1, 0, 0, 0, 0, 1]).logical_actions(), 3);
    }

    #[test]
    fn logical_actions_count_transparent_bytes_rather_than_parts() {
        // 75 P2PKH inputs fill 11,100 bytes, exactly 74 standard inputs.
        assert_eq!(counts([75, 0, 0, 0, 0, 0, 0]).logical_actions(), 74);
        // 17 P2SH outputs of 32 bytes fill 544 bytes, exactly 16 standard outputs.
        let p2sh_outputs = TransactionComponentCounts {
            transparent_output_size_bytes: 17 * 32,
            ..counts([0, 17, 0, 0, 0, 0, 0])
        };
        assert_eq!(p2sh_outputs.logical_actions(), 16);
        // A 2-of-3 multisig input with a 253-byte script spans two standard inputs.
        let multisig_input = TransactionComponentCounts {
            transparent_input_size_bytes: 36 + 3 + 253 + 4,
            ..counts([1, 1, 0, 0, 0, 0, 0])
        };
        assert_eq!(multisig_input.logical_actions(), 2);
        // One byte over the standard output size rounds up to a second action.
        let long_output = TransactionComponentCounts {
            transparent_output_size_bytes: P2PKH_OUTPUT_SIZE + 1,
            ..counts([0, 1, 0, 0, 0, 0, 0])
        };
        assert_eq!(long_output.logical_actions(), 2);
    }

    #[test]
    fn transparent_sizes_fit_counts_requires_the_smallest_serialized_parts() {
        let sized =
            |input_count, input_size, output_count, output_size| TransactionComponentCounts {
                transparent_input_count: input_count,
                transparent_input_size_bytes: input_size,
                transparent_output_count: output_count,
                transparent_output_size_bytes: output_size,
                ..TransactionComponentCounts::EMPTY
            };
        assert!(sized(0, 0, 0, 0).transparent_sizes_fit_counts());
        assert!(sized(2, 82, 2, 18).transparent_sizes_fit_counts());
        assert!(!sized(2, 81, 2, 18).transparent_sizes_fit_counts());
        assert!(!sized(2, 82, 2, 17).transparent_sizes_fit_counts());
        assert!(!sized(0, 41, 0, 0).transparent_sizes_fit_counts());
        assert!(!sized(0, 0, 0, 9).transparent_sizes_fit_counts());
        assert!(!sized(1, 0, 0, 0).transparent_sizes_fit_counts());
        assert!(!sized(u32::MAX, u32::MAX, 0, 0).transparent_sizes_fit_counts());
    }

    #[test]
    fn wtxid_txid_bytes_matches_leading_half() {
        let mut bytes = [0_u8; 64];
        for (idx, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::try_from(idx % 256).unwrap_or(0);
        }
        let wtxid = Wtxid::from_bytes(bytes);
        let txid = wtxid.txid_bytes();
        for idx in 0..32 {
            assert_eq!(txid[idx], bytes[idx]);
        }
    }
}
