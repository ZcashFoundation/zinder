#![allow(
    missing_docs,
    reason = "Integration test names and fixtures describe the ZIP 317 rules under test."
)]
//! Golden-vector and differential harness comparing `PreNu8` and `Nu8Weighted`
//! ZIP 317 transparent input-weighting rules against current `zinder-core`
//! production behavior.
//!
//! Scope limit: this harness models the two weighting formulas in isolation
//! without a transaction-version (`V5`/`V6`/`V7`) or block-height / NU8
//! activation dimension, so which rule applies to a given transaction version or
//! chain height is untested here and remains for the production NU8 cutover.

use zinder_core::{
    BlockHeight, LockTime, Network, TransactionComponentCounts, TransactionId,
    TransactionPublicFacts, TransactionVersion, ZIP317_GRACE_ACTIONS,
    ZIP317_MARGINAL_FEE_BEFORE_REDUCTION_ZAT, ZIP317_MARGINAL_FEE_FROM_REDUCTION_ZAT,
    zip317_conventional_fee_zat, zip317_fee_for_logical_actions_zat,
};

/// Transparent input size-weighting rule for ZIP 317 logical-action counting.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Zip317InputWeightRule {
    /// Pre-NU8 rule: `ceil((legacy + pq) / 150)`.
    PreNu8,
    /// NU8 weighted rule: `ceil((5 * legacy + pq) / 800)`.
    Nu8Weighted,
}

/// Serialized transparent input byte split between script (`legacy_bytes`) and
/// post-quantum (`pq_bytes`) inputs.
///
/// Matches `zinder_source::decode::transaction::transparent_sizes`: legacy inputs
/// count `36 (outpoint) + 4 (sequence) + compactSize(script_sig) + script_sig`
/// (omitting the 2-byte v7 `sighashInfo`), while post-quantum inputs count
/// `36 + 4 + 2 (sighashInfo) + compactSize(script_sig) + script_sig`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TransparentInputByteSplit {
    legacy_bytes: u64,
    pq_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct InvalidTransparentInputSplit {
    total_bytes: u64,
    pq_bytes: u64,
}

impl TransparentInputByteSplit {
    const fn new(legacy_bytes: u64, pq_bytes: u64) -> Self {
        Self {
            legacy_bytes,
            pq_bytes,
        }
    }

    fn from_total_and_pq(
        total_bytes: u64,
        pq_bytes: u64,
    ) -> Result<Self, InvalidTransparentInputSplit> {
        let legacy_bytes =
            total_bytes
                .checked_sub(pq_bytes)
                .ok_or(InvalidTransparentInputSplit {
                    total_bytes,
                    pq_bytes,
                })?;
        Ok(Self {
            legacy_bytes,
            pq_bytes,
        })
    }
}

impl Zip317InputWeightRule {
    const fn transparent_input_actions(self, split: TransparentInputByteSplit) -> u64 {
        match self {
            Self::PreNu8 => split
                .legacy_bytes
                .saturating_add(split.pq_bytes)
                .div_ceil(150),
            Self::Nu8Weighted => split
                .legacy_bytes
                .saturating_mul(5)
                .saturating_add(split.pq_bytes)
                .div_ceil(800),
        }
    }
}

fn logical_actions_u64(
    rule: Zip317InputWeightRule,
    split: TransparentInputByteSplit,
    counts: TransactionComponentCounts,
) -> u64 {
    let input_actions = rule.transparent_input_actions(split);
    let output_actions = u64::from(counts.transparent_output_size_bytes).div_ceil(34);
    let transparent_actions = input_actions.max(output_actions);
    let sprout_actions = u64::from(counts.sprout_joinsplit_count).saturating_mul(2);
    let sapling_actions = u64::from(counts.sapling_spend_count.max(counts.sapling_output_count));
    transparent_actions
        .saturating_add(sprout_actions)
        .saturating_add(sapling_actions)
        .saturating_add(u64::from(counts.orchard_action_count))
        .saturating_add(u64::from(counts.ironwood_action_count))
}

fn logical_actions_from_counts(
    rule: Zip317InputWeightRule,
    counts: TransactionComponentCounts,
    pq_input_size_bytes: u32,
) -> Result<u64, InvalidTransparentInputSplit> {
    let split = TransparentInputByteSplit::from_total_and_pq(
        u64::from(counts.transparent_input_size_bytes),
        u64::from(pq_input_size_bytes),
    )?;
    Ok(logical_actions_u64(rule, split, counts))
}

fn billed_actions_u64(logical_actions: u64) -> u64 {
    logical_actions.max(u64::from(ZIP317_GRACE_ACTIONS))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum VectorRealizability {
    /// Legacy and/or pre-NU8 shielded components constructible on a real chain
    /// under both rules.
    ChainRealizableBothRules,
    /// Realizable on an NU8+ chain using real 7,903 B Bonsai post-quantum
    /// inputs and/or 42 B post-quantum outputs; `PreNu8` asserts the current
    /// production tripwire behavior expected to change at NU8.
    Nu8ChainRealizablePreNu8ProductionTripwire,
    /// Synthetic arithmetic or boundary vector not constructible on a real
    /// chain under either rule (for example empty zero-component shapes,
    /// `u32::MAX` counts, or 59-61 B sub-Bonsai PQ inputs). On
    /// `u32`-representable splits, `PreNu8` still tracks current production.
    ArithmeticOnly,
}

#[derive(Clone, Copy, Debug)]
struct GoldenVector {
    name: &'static str,
    legacy_bytes: u64,
    pq_bytes: u64,
    has_pq_output: bool,
    counts: TransactionComponentCounts,
    fits_u32_combined_inputs: bool,
    realizability: VectorRealizability,
    expected_pre_nu8_input: u64,
    expected_pre_nu8_total: u64,
    expected_pre_nu8_billed: u64,
    expected_nu8_input: u64,
    expected_nu8_total: u64,
    expected_nu8_billed: u64,
}

const P2PKH_STANDARD_INPUT_BYTES: u32 = 150;
const P2PKH_SERIALIZED_INPUT_BYTES: u32 = 148;
const P2PKH_OUTPUT_BYTES: u32 = 34;
const P2SH_OUTPUT_BYTES: u32 = 32;
/// Single-key Bonsai post-quantum input:
/// 36 (outpoint) + 4 (sequence) + 2 (`sighashInfo`) + 3 (`compactSize`) + 7,858 (`scriptSig`).
const BONSAI_SINGLE_KEY_INPUT_BYTES: u32 = 7_903;
const PQ_OUTPUT_BYTES: u32 = 42;

const MAINNET_PRE_REDUCTION: BlockHeight = BlockHeight::new(3_589_999);
const MAINNET_FROM_REDUCTION: BlockHeight = BlockHeight::new(3_590_000);

const GOLDEN_VECTORS: &[GoldenVector] = &[
    GoldenVector {
        name: "legacy_only_16_x_150",
        legacy_bytes: 16 * 150,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 16,
            transparent_input_size_bytes: 16 * P2PKH_STANDARD_INPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ChainRealizableBothRules,
        expected_pre_nu8_input: 16,
        expected_pre_nu8_total: 16,
        expected_pre_nu8_billed: 16,
        expected_nu8_input: 15,
        expected_nu8_total: 15,
        expected_nu8_billed: 15,
    },
    GoldenVector {
        name: "legacy_only_16_x_148_p2pkh",
        legacy_bytes: 16 * 148,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 16,
            transparent_input_size_bytes: 16 * P2PKH_SERIALIZED_INPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ChainRealizableBothRules,
        expected_pre_nu8_input: 16,
        expected_pre_nu8_total: 16,
        expected_pre_nu8_billed: 16,
        expected_nu8_input: 15,
        expected_nu8_total: 15,
        expected_nu8_billed: 15,
    },
    // Flips the 16-to-15 headline to 17-to-16 when legacy inputs weigh 151 bytes.
    // Note: Zinder's decoder currently omits the 2-byte `sighashInfo` on v7 legacy
    // inputs (`crates/zinder-source/src/decode/transaction.rs:672-677`,
    // `crates/zinder-source/src/decode/nu8_tests.rs:267-269`), whereas ZIP 317
    // Revision 3 requires counting it (`zip-0317.rst:195-197`), so the production
    // NU8 task must settle the 151/152-byte basis for v7 legacy inputs.
    GoldenVector {
        name: "legacy_only_16_x_151_above_150_bound",
        legacy_bytes: 16 * 151,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 16,
            transparent_input_size_bytes: 16 * 151,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ChainRealizableBothRules,
        expected_pre_nu8_input: 17,
        expected_pre_nu8_total: 17,
        expected_pre_nu8_billed: 17,
        expected_nu8_input: 16,
        expected_nu8_total: 16,
        expected_nu8_billed: 16,
    },
    GoldenVector {
        name: "legacy_only_v5_v6_step_160",
        legacy_bytes: 160,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 1,
            transparent_input_size_bytes: 160,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ChainRealizableBothRules,
        expected_pre_nu8_input: 2,
        expected_pre_nu8_total: 2,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 1,
        expected_nu8_total: 1,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "legacy_only_v5_v6_step_161",
        legacy_bytes: 161,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 1,
            transparent_input_size_bytes: 161,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ChainRealizableBothRules,
        expected_pre_nu8_input: 2,
        expected_pre_nu8_total: 2,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 2,
        expected_nu8_total: 2,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "pq_only_single_bonsai_7903",
        legacy_bytes: 0,
        pq_bytes: 7_903,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_input_size_bytes: BONSAI_SINGLE_KEY_INPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::Nu8ChainRealizablePreNu8ProductionTripwire,
        expected_pre_nu8_input: 53,
        expected_pre_nu8_total: 53,
        expected_pre_nu8_billed: 53,
        expected_nu8_input: 10,
        expected_nu8_total: 10,
        expected_nu8_billed: 10,
    },
    GoldenVector {
        name: "pq_only_two_bonsai_with_pq_output",
        legacy_bytes: 0,
        pq_bytes: 2 * 7_903,
        has_pq_output: true,
        counts: TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            transparent_input_size_bytes: 2 * BONSAI_SINGLE_KEY_INPUT_BYTES,
            transparent_output_size_bytes: PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::Nu8ChainRealizablePreNu8ProductionTripwire,
        expected_pre_nu8_input: 106,
        expected_pre_nu8_total: 106,
        expected_pre_nu8_billed: 106,
        expected_nu8_input: 20,
        expected_nu8_total: 20,
        expected_nu8_billed: 20,
    },
    GoldenVector {
        name: "mixed_boundary_5l_plus_p_799",
        legacy_bytes: 148,
        pq_bytes: 59,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES + 59,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 2,
        expected_pre_nu8_total: 2,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 1,
        expected_nu8_total: 1,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "mixed_boundary_5l_plus_p_800",
        legacy_bytes: 148,
        pq_bytes: 60,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES + 60,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 2,
        expected_pre_nu8_total: 2,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 1,
        expected_nu8_total: 1,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "mixed_boundary_5l_plus_p_801",
        legacy_bytes: 148,
        pq_bytes: 61,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES + 61,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 2,
        expected_pre_nu8_total: 2,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 2,
        expected_nu8_total: 2,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "mixed_boundary_5l_plus_p_799_with_orchard_above_grace",
        legacy_bytes: 148,
        pq_bytes: 59,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            orchard_action_count: 1,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES + 59,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 2,
        expected_pre_nu8_total: 3,
        expected_pre_nu8_billed: 3,
        expected_nu8_input: 1,
        expected_nu8_total: 2,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "mixed_boundary_5l_plus_p_800_with_orchard_above_grace",
        legacy_bytes: 148,
        pq_bytes: 60,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            orchard_action_count: 1,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES + 60,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 2,
        expected_pre_nu8_total: 3,
        expected_pre_nu8_billed: 3,
        expected_nu8_input: 1,
        expected_nu8_total: 2,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "mixed_boundary_5l_plus_p_801_with_orchard_above_grace",
        legacy_bytes: 148,
        pq_bytes: 61,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            orchard_action_count: 1,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES + 61,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 2,
        expected_pre_nu8_total: 3,
        expected_pre_nu8_billed: 3,
        expected_nu8_input: 2,
        expected_nu8_total: 3,
        expected_nu8_billed: 3,
    },
    GoldenVector {
        name: "mixed_boundary_5l_plus_p_799_with_pq_output",
        legacy_bytes: 148,
        pq_bytes: 59,
        has_pq_output: true,
        counts: TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES + 59,
            transparent_output_size_bytes: PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 2,
        expected_pre_nu8_total: 2,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 1,
        expected_nu8_total: 2,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "mixed_boundary_5l_plus_p_800_with_pq_output",
        legacy_bytes: 148,
        pq_bytes: 60,
        has_pq_output: true,
        counts: TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES + 60,
            transparent_output_size_bytes: PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 2,
        expected_pre_nu8_total: 2,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 1,
        expected_nu8_total: 2,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "mixed_boundary_5l_plus_p_801_with_pq_output",
        legacy_bytes: 148,
        pq_bytes: 61,
        has_pq_output: true,
        counts: TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES + 61,
            transparent_output_size_bytes: PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 2,
        expected_pre_nu8_total: 2,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 2,
        expected_nu8_total: 2,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "output_dominated_legacy_p2sh",
        legacy_bytes: 148,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 17,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES,
            transparent_output_size_bytes: 17 * P2SH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ChainRealizableBothRules,
        expected_pre_nu8_input: 1,
        expected_pre_nu8_total: 16,
        expected_pre_nu8_billed: 16,
        expected_nu8_input: 1,
        expected_nu8_total: 16,
        expected_nu8_billed: 16,
    },
    GoldenVector {
        name: "output_dominated_mixed_legacy_and_pq_outputs",
        legacy_bytes: 2 * 150,
        pq_bytes: 7_903,
        has_pq_output: true,
        counts: TransactionComponentCounts {
            transparent_input_count: 3,
            transparent_output_count: 46,
            transparent_input_size_bytes: 2 * P2PKH_STANDARD_INPUT_BYTES
                + BONSAI_SINGLE_KEY_INPUT_BYTES,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES + 45 * PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::Nu8ChainRealizablePreNu8ProductionTripwire,
        expected_pre_nu8_input: 55,
        expected_pre_nu8_total: 57,
        expected_pre_nu8_billed: 57,
        expected_nu8_input: 12,
        expected_nu8_total: 57,
        expected_nu8_billed: 57,
    },
    GoldenVector {
        name: "output_dominated_regime_flip_pq",
        legacy_bytes: 0,
        pq_bytes: 7_903,
        has_pq_output: true,
        counts: TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 20,
            transparent_input_size_bytes: BONSAI_SINGLE_KEY_INPUT_BYTES,
            transparent_output_size_bytes: 20 * PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::Nu8ChainRealizablePreNu8ProductionTripwire,
        expected_pre_nu8_input: 53,
        expected_pre_nu8_total: 53,
        expected_pre_nu8_billed: 53,
        expected_nu8_input: 10,
        expected_nu8_total: 25,
        expected_nu8_billed: 25,
    },
    GoldenVector {
        name: "grace_floor_zero_actions_empty",
        legacy_bytes: 0,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts::EMPTY,
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 0,
        expected_pre_nu8_total: 0,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 0,
        expected_nu8_total: 0,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "grace_floor_one_action_p2pkh",
        legacy_bytes: 148,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 1,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ChainRealizableBothRules,
        expected_pre_nu8_input: 1,
        expected_pre_nu8_total: 1,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 1,
        expected_nu8_total: 1,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "grace_floor_two_actions_p2pkh",
        legacy_bytes: 148,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 2,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES,
            transparent_output_size_bytes: 2 * P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ChainRealizableBothRules,
        expected_pre_nu8_input: 1,
        expected_pre_nu8_total: 2,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 1,
        expected_nu8_total: 2,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "zero_inputs_shielded_only_orchard",
        legacy_bytes: 0,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            orchard_action_count: 2,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ChainRealizableBothRules,
        expected_pre_nu8_input: 0,
        expected_pre_nu8_total: 2,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 0,
        expected_nu8_total: 2,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "zero_inputs_deshielding_to_pq_output",
        legacy_bytes: 0,
        pq_bytes: 0,
        has_pq_output: true,
        counts: TransactionComponentCounts {
            transparent_output_count: 2,
            sapling_spend_count: 1,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES + PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::Nu8ChainRealizablePreNu8ProductionTripwire,
        expected_pre_nu8_input: 0,
        expected_pre_nu8_total: 4,
        expected_pre_nu8_billed: 4,
        expected_nu8_input: 0,
        expected_nu8_total: 4,
        expected_nu8_billed: 4,
    },
    // Non-saturated Sprout and Ironwood checks (also covered in unit tests at
    // `crates/zinder-core/src/transaction_public_facts.rs:587,593`).
    GoldenVector {
        name: "non_saturated_sprout_joinsplit",
        legacy_bytes: 148,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 1,
            sprout_joinsplit_count: 1,
            transparent_input_size_bytes: P2PKH_SERIALIZED_INPUT_BYTES,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ChainRealizableBothRules,
        expected_pre_nu8_input: 1,
        expected_pre_nu8_total: 3,
        expected_pre_nu8_billed: 3,
        expected_nu8_input: 1,
        expected_nu8_total: 3,
        expected_nu8_billed: 3,
    },
    GoldenVector {
        name: "non_saturated_ironwood_actions",
        legacy_bytes: 0,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            ironwood_action_count: 3,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ChainRealizableBothRules,
        expected_pre_nu8_input: 0,
        expected_pre_nu8_total: 3,
        expected_pre_nu8_billed: 3,
        expected_nu8_input: 0,
        expected_nu8_total: 3,
        expected_nu8_billed: 3,
    },
    GoldenVector {
        name: "u32_max_legacy_inputs_only",
        legacy_bytes: u32::MAX as u64,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_size_bytes: u32::MAX,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 28_633_116,
        expected_pre_nu8_total: 28_633_116,
        expected_pre_nu8_billed: 28_633_116,
        expected_nu8_input: 26_843_546,
        expected_nu8_total: 26_843_546,
        expected_nu8_billed: 26_843_546,
    },
    GoldenVector {
        name: "u32_max_pq_inputs_only",
        legacy_bytes: 0,
        pq_bytes: u32::MAX as u64,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_size_bytes: u32::MAX,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 28_633_116,
        expected_pre_nu8_total: 28_633_116,
        expected_pre_nu8_billed: 28_633_116,
        expected_nu8_input: 5_368_710,
        expected_nu8_total: 5_368_710,
        expected_nu8_billed: 5_368_710,
    },
    GoldenVector {
        name: "u32_max_both_legacy_and_pq_in_u64",
        legacy_bytes: u32::MAX as u64,
        pq_bytes: u32::MAX as u64,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_size_bytes: u32::MAX,
            ..TransactionComponentCounts::EMPTY
        },
        fits_u32_combined_inputs: false,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 57_266_231,
        expected_pre_nu8_total: 57_266_231,
        expected_pre_nu8_billed: 57_266_231,
        expected_nu8_input: 32_212_255,
        expected_nu8_total: 32_212_255,
        expected_nu8_billed: 32_212_255,
    },
    GoldenVector {
        name: "u32_max_all_fields_saturated",
        legacy_bytes: u32::MAX as u64,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: u32::MAX,
            transparent_output_count: u32::MAX,
            sapling_spend_count: u32::MAX,
            sapling_output_count: u32::MAX,
            orchard_action_count: u32::MAX,
            ironwood_action_count: u32::MAX,
            sprout_joinsplit_count: u32::MAX,
            transparent_input_size_bytes: u32::MAX,
            transparent_output_size_bytes: u32::MAX,
        },
        fits_u32_combined_inputs: true,
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 28_633_116,
        expected_pre_nu8_total: 21_601_159_043,
        expected_pre_nu8_billed: 21_601_159_043,
        expected_nu8_input: 26_843_546,
        expected_nu8_total: 21_601_159_043,
        expected_nu8_billed: 21_601_159_043,
    },
];

fn public_facts_for_counts(
    counts: TransactionComponentCounts,
    version: TransactionVersion,
) -> TransactionPublicFacts {
    TransactionPublicFacts {
        transaction_id: TransactionId::from_bytes([0x11; 32]),
        auth_digest: None,
        wtxid: None,
        version,
        consensus_branch_id: None,
        lock_time: LockTime::Unlocked,
        expiry_height: None,
        size_bytes: 0,
        counts,
        orchard_value_balance_zat: None,
        orchard_anchor: None,
        ironwood_value_balance_zat: None,
        privacy_shape: zinder_core::classify_privacy_shape(counts, false, version),
        is_coinbase: false,
        unsupported_sections: Vec::new(),
        explicit_fee_zat: None,
        zip233_amount_zat: None,
    }
}

fn assert_production_pre_nu8_parity(
    vector: &GoldenVector,
    pre_nu8_total: u64,
    pre_nu8_billed: u64,
) {
    assert_eq!(
        u64::from(vector.counts.transparent_input_size_bytes),
        vector.legacy_bytes + vector.pq_bytes,
        "{}: combined transparent_input_size_bytes matches split",
        vector.name
    );
    let pq_u32 = u32::try_from(vector.pq_bytes).unwrap_or(u32::MAX);
    assert_eq!(
        logical_actions_from_counts(Zip317InputWeightRule::PreNu8, vector.counts, pq_u32),
        Ok(pre_nu8_total),
        "{}: PreNu8 from TransactionComponentCounts",
        vector.name
    );
    assert_eq!(
        logical_actions_from_counts(Zip317InputWeightRule::Nu8Weighted, vector.counts, pq_u32),
        Ok(vector.expected_nu8_total),
        "{}: Nu8Weighted from TransactionComponentCounts",
        vector.name
    );

    // Current production tripwire: `TransactionComponentCounts::logical_actions()`
    // and `zip317_conventional_fee_zat()` currently apply `PreNu8` even on V7/PQ
    // shapes (`53` for a 7,903 B Bonsai input); this is expected to change at NU8.
    let expected_production_clamped = u32::try_from(pre_nu8_total).unwrap_or(u32::MAX);
    assert_eq!(
        vector.counts.logical_actions(),
        expected_production_clamped,
        "{}: production logical_actions() must match clamped PreNu8",
        vector.name
    );

    let version = if vector.pq_bytes > 0 || vector.has_pq_output {
        TransactionVersion::V7
    } else {
        TransactionVersion::V5
    };
    let facts = public_facts_for_counts(vector.counts, version);
    let expected_billed_u32 = u32::try_from(pre_nu8_billed).unwrap_or(u32::MAX);
    assert_eq!(
        zip317_conventional_fee_zat(&facts, Network::ZcashMainnet, MAINNET_PRE_REDUCTION),
        Some(ZIP317_MARGINAL_FEE_BEFORE_REDUCTION_ZAT * u64::from(expected_billed_u32)),
        "{}: production pre-reduction fee",
        vector.name
    );
    assert_eq!(
        zip317_conventional_fee_zat(&facts, Network::ZcashMainnet, MAINNET_FROM_REDUCTION),
        Some(ZIP317_MARGINAL_FEE_FROM_REDUCTION_ZAT * u64::from(expected_billed_u32)),
        "{}: production post-reduction fee",
        vector.name
    );
}

fn assert_golden_vector(vector: &GoldenVector) {
    let split = TransparentInputByteSplit::new(vector.legacy_bytes, vector.pq_bytes);

    let pre_nu8_input = Zip317InputWeightRule::PreNu8.transparent_input_actions(split);
    let pre_nu8_total = logical_actions_u64(Zip317InputWeightRule::PreNu8, split, vector.counts);
    let pre_nu8_billed = billed_actions_u64(pre_nu8_total);
    assert_eq!(
        pre_nu8_input, vector.expected_pre_nu8_input,
        "{}: PreNu8 input actions",
        vector.name
    );
    assert_eq!(
        pre_nu8_total, vector.expected_pre_nu8_total,
        "{}: PreNu8 total actions",
        vector.name
    );
    assert_eq!(
        pre_nu8_billed, vector.expected_pre_nu8_billed,
        "{}: PreNu8 billed actions",
        vector.name
    );

    let nu8_input = Zip317InputWeightRule::Nu8Weighted.transparent_input_actions(split);
    let nu8_total = logical_actions_u64(Zip317InputWeightRule::Nu8Weighted, split, vector.counts);
    let nu8_billed = billed_actions_u64(nu8_total);
    assert_eq!(
        nu8_input, vector.expected_nu8_input,
        "{}: Nu8Weighted input actions",
        vector.name
    );
    assert_eq!(
        nu8_total, vector.expected_nu8_total,
        "{}: Nu8Weighted total actions",
        vector.name
    );
    assert_eq!(
        nu8_billed, vector.expected_nu8_billed,
        "{}: Nu8Weighted billed actions",
        vector.name
    );

    assert!(nu8_input <= pre_nu8_input, "{}", vector.name);
    assert!(nu8_total <= pre_nu8_total, "{}", vector.name);

    let nu8_clamped = u32::try_from(nu8_total).unwrap_or(u32::MAX);
    assert_eq!(
        zip317_fee_for_logical_actions_zat(
            nu8_clamped,
            Network::ZcashMainnet,
            MAINNET_FROM_REDUCTION
        ),
        ZIP317_MARGINAL_FEE_FROM_REDUCTION_ZAT
            .saturating_mul(u64::from(u32::try_from(nu8_billed).unwrap_or(u32::MAX))),
        "{}: Nu8Weighted conventional fee from reduction height",
        vector.name
    );

    if vector.fits_u32_combined_inputs {
        assert_production_pre_nu8_parity(vector, pre_nu8_total, pre_nu8_billed);
    }
}

#[test]
fn golden_vectors_match_both_zip317_rules_and_grace_floor() {
    for vector in GOLDEN_VECTORS {
        assert_golden_vector(vector);
    }
}

#[test]
fn pq_vectors_and_synthetic_boundaries_match_construction_labels() {
    for vector in GOLDEN_VECTORS {
        let has_pq_data = vector.pq_bytes > 0 || vector.has_pq_output;
        let sub_bonsai_pq_input =
            vector.pq_bytes > 0 && vector.pq_bytes < u64::from(BONSAI_SINGLE_KEY_INPUT_BYTES);
        if has_pq_data {
            assert_ne!(
                vector.realizability,
                VectorRealizability::ChainRealizableBothRules,
                "{}: PQ data before NU8 cannot occur on a real chain",
                vector.name
            );
        }
        match vector.realizability {
            VectorRealizability::ChainRealizableBothRules => {
                assert!(!has_pq_data, "{}", vector.name);
                assert_ne!(vector.counts, TransactionComponentCounts::EMPTY);
                assert!(
                    vector.counts.transparent_sizes_fit_counts(),
                    "{}: realizable counts must satisfy minimum byte sizes",
                    vector.name
                );
            }
            VectorRealizability::Nu8ChainRealizablePreNu8ProductionTripwire => {
                assert!(has_pq_data, "{}", vector.name);
                assert!(
                    !sub_bonsai_pq_input,
                    "{}: sub-Bonsai PQ inputs cannot occur on a real chain",
                    vector.name
                );
                assert!(
                    vector.counts.transparent_sizes_fit_counts(),
                    "{}: NU8-realizable counts must satisfy minimum byte sizes",
                    vector.name
                );
            }
            VectorRealizability::ArithmeticOnly => {
                let empty_shape = vector.counts == TransactionComponentCounts::EMPTY;
                let max_bytes = vector.legacy_bytes == u64::from(u32::MAX)
                    || vector.pq_bytes == u64::from(u32::MAX);
                assert!(
                    empty_shape || max_bytes || sub_bonsai_pq_input,
                    "{}: unexpected ArithmeticOnly classification",
                    vector.name
                );
            }
        }
    }
}

#[test]
fn invalid_split_where_pq_exceeds_total_is_rejected() {
    for (total, pq) in [
        (0_u32, 1_u32),
        (149, 150),
        (150, 151),
        (7_902, 7_903),
        (u32::MAX - 1, u32::MAX),
    ] {
        let counts = TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_input_size_bytes: total,
            ..TransactionComponentCounts::EMPTY
        };
        let expected_err = InvalidTransparentInputSplit {
            total_bytes: u64::from(total),
            pq_bytes: u64::from(pq),
        };
        assert_eq!(
            TransparentInputByteSplit::from_total_and_pq(u64::from(total), u64::from(pq)),
            Err(expected_err)
        );
        assert_eq!(
            logical_actions_from_counts(Zip317InputWeightRule::PreNu8, counts, pq),
            Err(expected_err)
        );
        assert_eq!(
            logical_actions_from_counts(Zip317InputWeightRule::Nu8Weighted, counts, pq),
            Err(expected_err)
        );
    }
}

#[test]
fn differential_sweep_verifies_pre_nu8_parity_and_monotonicity() {
    let legacy_samples = [0_u32, 1, 41, 148, 150, 296, 300, 1_200, 2_400, 10_000];
    let pq_samples = [0_u32, 1, 43, 59, 60, 61, 799, 800, 801, 7_903, 15_806];
    let output_samples = [0_u32, 34, 42, 68, 840, 2_000];
    let orchard_samples = [0_u32, 1, 2];

    for &legacy in &legacy_samples {
        for &pq in &pq_samples {
            let split = TransparentInputByteSplit::new(u64::from(legacy), u64::from(pq));
            let pre_input = Zip317InputWeightRule::PreNu8.transparent_input_actions(split);
            let nu8_input = Zip317InputWeightRule::Nu8Weighted.transparent_input_actions(split);
            assert!(
                nu8_input <= pre_input,
                "legacy={legacy}, pq={pq}: Nu8Weighted ({nu8_input}) <= PreNu8 ({pre_input})"
            );

            // Increasing either component by 1 byte cannot decrease either rule.
            let next_legacy = TransparentInputByteSplit::new(u64::from(legacy) + 1, u64::from(pq));
            let next_pq = TransparentInputByteSplit::new(u64::from(legacy), u64::from(pq) + 1);
            assert!(
                Zip317InputWeightRule::PreNu8.transparent_input_actions(next_legacy) >= pre_input
            );
            assert!(
                Zip317InputWeightRule::Nu8Weighted.transparent_input_actions(next_legacy)
                    >= nu8_input
            );
            assert!(Zip317InputWeightRule::PreNu8.transparent_input_actions(next_pq) >= pre_input);
            assert!(
                Zip317InputWeightRule::Nu8Weighted.transparent_input_actions(next_pq) >= nu8_input
            );

            for &output_bytes in &output_samples {
                for &orchard in &orchard_samples {
                    let counts = TransactionComponentCounts {
                        transparent_input_size_bytes: legacy + pq,
                        transparent_output_size_bytes: output_bytes,
                        orchard_action_count: orchard,
                        ..TransactionComponentCounts::EMPTY
                    };
                    let pre_total =
                        logical_actions_from_counts(Zip317InputWeightRule::PreNu8, counts, pq);
                    assert_eq!(
                        pre_total,
                        Ok(u64::from(counts.logical_actions())),
                        "legacy={legacy}, pq={pq}, output_bytes={output_bytes}, orchard={orchard}"
                    );
                }
            }
        }
    }
}

#[test]
fn nu8_weighted_matches_16_to_15_scaling_and_800_byte_step_boundaries() {
    // 16 standard 150-byte legacy inputs scale linearly: 16*k PreNu8 vs 15*k Nu8Weighted.
    for factor in 1_u64..=10 {
        let split = TransparentInputByteSplit::new(factor * 16 * 150, 0);
        assert_eq!(
            Zip317InputWeightRule::PreNu8.transparent_input_actions(split),
            16 * factor
        );
        assert_eq!(
            Zip317InputWeightRule::Nu8Weighted.transparent_input_actions(split),
            15 * factor
        );
    }

    // Exact 800-weighted-byte step boundaries for both pure-PQ and mixed inputs.
    for multiple in 1_u64..=12 {
        let target = multiple * 800;
        let pure_pq_below = TransparentInputByteSplit::new(0, target - 1);
        let pure_pq_exact = TransparentInputByteSplit::new(0, target);
        let pure_pq_above = TransparentInputByteSplit::new(0, target + 1);
        assert_eq!(
            Zip317InputWeightRule::Nu8Weighted.transparent_input_actions(pure_pq_below),
            multiple
        );
        assert_eq!(
            Zip317InputWeightRule::Nu8Weighted.transparent_input_actions(pure_pq_exact),
            multiple
        );
        assert_eq!(
            Zip317InputWeightRule::Nu8Weighted.transparent_input_actions(pure_pq_above),
            multiple + 1
        );

        let mixed_legacy = 148_u64;
        let pq_at_exact = target - 5 * mixed_legacy;
        let mixed_below = TransparentInputByteSplit::new(mixed_legacy, pq_at_exact - 1);
        let mixed_exact = TransparentInputByteSplit::new(mixed_legacy, pq_at_exact);
        let mixed_above = TransparentInputByteSplit::new(mixed_legacy, pq_at_exact + 1);
        assert_eq!(
            Zip317InputWeightRule::Nu8Weighted.transparent_input_actions(mixed_below),
            multiple
        );
        assert_eq!(
            Zip317InputWeightRule::Nu8Weighted.transparent_input_actions(mixed_exact),
            multiple
        );
        assert_eq!(
            Zip317InputWeightRule::Nu8Weighted.transparent_input_actions(mixed_above),
            multiple + 1
        );
    }
}
