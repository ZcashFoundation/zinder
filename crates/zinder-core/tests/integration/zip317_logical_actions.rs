#![allow(
    missing_docs,
    reason = "Integration test names and fixtures describe the ZIP 317 rules under test."
)]
//! Golden-vector and differential harness verifying ZIP 317 logical-action
//! counting across pre-NU8 and NU8 (`Revision 3`) production rules.

use zcash_primitives::transaction::fees::zip317::FeeRule as StandardFeeRule;
use zcash_primitives::transaction::fees::{FeeRule as _, transparent::InputSize};
use zcash_protocol::consensus::{BranchId, MAIN_NETWORK};
use zinder_core::{
    ActionCountingError, ActionCountingRule, BlockHeight, ConsensusBranchId, LockTime, Network,
    NetworkUpgradeActivation, NetworkUpgradeActivations, TransactionComponentCounts, TransactionId,
    TransactionPublicFacts, TransactionVersion, ZIP317_GRACE_ACTIONS,
    ZIP317_MARGINAL_FEE_BEFORE_REDUCTION_ZAT, ZIP317_MARGINAL_FEE_FROM_REDUCTION_ZAT,
    ZIP317_REVISION_3_UPGRADE_NAME, zip317_conventional_fee_zat,
    zip317_fee_for_logical_actions_zat,
};

fn billed_actions_u64(logical_actions: u64) -> u64 {
    logical_actions.max(u64::from(ZIP317_GRACE_ACTIONS))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum VectorRealizability {
    /// Legacy and/or pre-NU8 shielded components constructible on a real chain
    /// under both rules.
    ChainRealizableBothRules,
    /// Realizable on an NU8+ chain using real 7,903 B Bonsai post-quantum
    /// inputs and/or 42 B post-quantum outputs.
    Nu8ChainRealizable,
    /// Synthetic arithmetic or boundary vector not constructible on a real
    /// chain under either rule (for example empty zero-component shapes,
    /// `u32::MAX` counts, or 59-61 B sub-Bonsai PQ inputs).
    ArithmeticOnly,
}

#[derive(Clone, Copy, Debug)]
struct GoldenVector {
    name: &'static str,
    legacy_bytes: u64,
    pq_bytes: u64,
    has_pq_output: bool,
    counts: TransactionComponentCounts,
    realizability: VectorRealizability,
    expected_pre_nu8_input: u64,
    expected_pre_nu8_total: u64,
    expected_pre_nu8_billed: u64,
    expected_nu8_input: u64,
    expected_nu8_total: u64,
    expected_nu8_billed: u64,
}

const P2PKH_OUTPUT_BYTES: u32 = 34;
const P2SH_OUTPUT_BYTES: u32 = 32;
/// Single-key Bonsai post-quantum input:
/// 36 (outpoint) + 4 (sequence) + 2 (`sighashInfo`) + 3 (`compactSize`) + 7,858 (`scriptSig`).
const BONSAI_SINGLE_KEY_INPUT_BYTES: u32 = 7_903;
const PQ_OUTPUT_BYTES: u32 = 42;

const MAINNET_PRE_REDUCTION: BlockHeight = BlockHeight::new(3_589_999);
const MAINNET_FROM_REDUCTION: BlockHeight = BlockHeight::new(3_590_000);
const TEST_NU8_HEIGHT: BlockHeight = BlockHeight::new(3_590_000);

const GOLDEN_VECTORS: &[GoldenVector] = &[
    GoldenVector {
        name: "legacy_only_16_x_150",
        legacy_bytes: 16 * 150,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 16,
            transparent_legacy_input_size_bytes: 16 * 150,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 16 * 148,
            ..TransactionComponentCounts::EMPTY
        },
        realizability: VectorRealizability::ChainRealizableBothRules,
        expected_pre_nu8_input: 16,
        expected_pre_nu8_total: 16,
        expected_pre_nu8_billed: 16,
        expected_nu8_input: 15,
        expected_nu8_total: 15,
        expected_nu8_billed: 15,
    },
    // Flips the 16-to-15 headline to 17-to-16 when legacy inputs weigh 151 bytes.
    GoldenVector {
        name: "legacy_only_16_x_151_above_150_bound",
        legacy_bytes: 16 * 151,
        pq_bytes: 0,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 16,
            transparent_legacy_input_size_bytes: 16 * 151,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 160,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 161,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_pq_input_size_bytes: 7_903,
            ..TransactionComponentCounts::EMPTY
        },
        realizability: VectorRealizability::Nu8ChainRealizable,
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
            transparent_pq_input_size_bytes: 2 * 7_903,
            transparent_output_size_bytes: PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        realizability: VectorRealizability::Nu8ChainRealizable,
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
            transparent_legacy_input_size_bytes: 148,
            transparent_pq_input_size_bytes: 59,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 148,
            transparent_pq_input_size_bytes: 60,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 148,
            transparent_pq_input_size_bytes: 61,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 2,
        expected_pre_nu8_total: 2,
        expected_pre_nu8_billed: 2,
        expected_nu8_input: 2,
        expected_nu8_total: 2,
        expected_nu8_billed: 2,
    },
    GoldenVector {
        name: "adr_0028_worked_example_combined_2400",
        legacy_bytes: 179,
        pq_bytes: 1_505,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            transparent_legacy_input_size_bytes: 179,
            transparent_pq_input_size_bytes: 1_505,
            transparent_output_size_bytes: PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 12,
        expected_pre_nu8_total: 12,
        expected_pre_nu8_billed: 12,
        expected_nu8_input: 3,
        expected_nu8_total: 3,
        expected_nu8_billed: 3,
    },
    GoldenVector {
        name: "adr_0028_worked_example_combined_2401",
        legacy_bytes: 179,
        pq_bytes: 1_506,
        has_pq_output: false,
        counts: TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            transparent_legacy_input_size_bytes: 179,
            transparent_pq_input_size_bytes: 1_506,
            transparent_output_size_bytes: PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 12,
        expected_pre_nu8_total: 12,
        expected_pre_nu8_billed: 12,
        expected_nu8_input: 4,
        expected_nu8_total: 4,
        expected_nu8_billed: 4,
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
            transparent_legacy_input_size_bytes: 148,
            transparent_pq_input_size_bytes: 59,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 148,
            transparent_pq_input_size_bytes: 60,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 148,
            transparent_pq_input_size_bytes: 61,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 148,
            transparent_pq_input_size_bytes: 59,
            transparent_output_size_bytes: PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 148,
            transparent_pq_input_size_bytes: 60,
            transparent_output_size_bytes: PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 148,
            transparent_pq_input_size_bytes: 61,
            transparent_output_size_bytes: PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 148,
            transparent_output_size_bytes: 17 * P2SH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 2 * 150,
            transparent_pq_input_size_bytes: 7_903,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES + 45 * PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        realizability: VectorRealizability::Nu8ChainRealizable,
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
            transparent_pq_input_size_bytes: 7_903,
            transparent_output_size_bytes: 20 * PQ_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
        realizability: VectorRealizability::Nu8ChainRealizable,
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
            transparent_legacy_input_size_bytes: 148,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: 148,
            transparent_output_size_bytes: 2 * P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
        realizability: VectorRealizability::Nu8ChainRealizable,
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
            transparent_legacy_input_size_bytes: 148,
            transparent_output_size_bytes: P2PKH_OUTPUT_BYTES,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: u32::MAX,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_pq_input_size_bytes: u32::MAX,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: u32::MAX,
            transparent_pq_input_size_bytes: u32::MAX,
            ..TransactionComponentCounts::EMPTY
        },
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
            transparent_legacy_input_size_bytes: u32::MAX,
            transparent_pq_input_size_bytes: 0,
            transparent_output_size_bytes: u32::MAX,
        },
        realizability: VectorRealizability::ArithmeticOnly,
        expected_pre_nu8_input: 28_633_116,
        expected_pre_nu8_total: 21_601_159_043,
        expected_pre_nu8_billed: 21_601_159_043,
        expected_nu8_input: 26_843_546,
        expected_nu8_total: 21_601_159_043,
        expected_nu8_billed: 21_601_159_043,
    },
];

fn mainnet_nu8_activations(
    nu8_height: Option<BlockHeight>,
) -> eyre::Result<NetworkUpgradeActivations> {
    let entries = nu8_height.map_or_else(Vec::new, |activation_height| {
        vec![NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(u32::from(BranchId::Nu8)),
            activation_height,
            name: ZIP317_REVISION_3_UPGRADE_NAME.to_string(),
        }]
    });
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashMainnet,
        entries,
    )?)
}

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

fn assert_golden_vector(vector: &GoldenVector, activations: &NetworkUpgradeActivations) {
    assert_eq!(
        vector.counts.transparent_input_size_bytes(),
        vector.legacy_bytes + vector.pq_bytes,
        "{}: combined transparent_input_size_bytes() matches split",
        vector.name
    );

    let pre_nu8_total = vector
        .counts
        .logical_actions_u64(ActionCountingRule::PreNu8);
    let pre_nu8_billed = billed_actions_u64(pre_nu8_total);
    assert_eq!(
        ActionCountingRule::PreNu8.transparent_input_actions(vector.counts),
        vector.expected_pre_nu8_input,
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

    let nu8_total = vector
        .counts
        .logical_actions_u64(ActionCountingRule::Revision3);
    let nu8_billed = billed_actions_u64(nu8_total);
    assert_eq!(
        ActionCountingRule::Revision3.transparent_input_actions(vector.counts),
        vector.expected_nu8_input,
        "{}: Revision3 input actions",
        vector.name
    );
    assert_eq!(
        nu8_total, vector.expected_nu8_total,
        "{}: Revision3 total actions",
        vector.name
    );
    assert_eq!(
        nu8_billed, vector.expected_nu8_billed,
        "{}: Revision3 billed actions",
        vector.name
    );

    assert!(nu8_total <= pre_nu8_total, "{}", vector.name);

    let has_pq_data = vector.pq_bytes > 0 || vector.has_pq_output;
    let version = if has_pq_data {
        TransactionVersion::V7
    } else {
        TransactionVersion::V5
    };
    let facts = public_facts_for_counts(vector.counts, version);

    assert_golden_pre_nu8_height(vector, &facts, activations, pre_nu8_total, pre_nu8_billed);
    assert_golden_nu8_height(vector, &facts, activations, nu8_total, nu8_billed);
}

fn assert_golden_pre_nu8_height(
    vector: &GoldenVector,
    facts: &TransactionPublicFacts,
    activations: &NetworkUpgradeActivations,
    pre_nu8_total: u64,
    pre_nu8_billed: u64,
) {
    let expected_pre_u32 = u32::try_from(pre_nu8_total).ok();
    if facts.version == TransactionVersion::V7 {
        assert_eq!(
            facts.try_zip317_logical_actions(activations, MAINNET_PRE_REDUCTION),
            Err(ActionCountingError::Version7BeforeNu8 {
                height: MAINNET_PRE_REDUCTION,
            }),
            "{}: v7 before NU8 must fail closed",
            vector.name
        );
        assert_eq!(
            facts.zip317_logical_actions(activations, MAINNET_PRE_REDUCTION),
            None
        );
        assert_eq!(
            zip317_conventional_fee_zat(facts, activations, MAINNET_PRE_REDUCTION),
            None
        );
        return;
    }

    assert_eq!(
        vector.counts.logical_actions(ActionCountingRule::PreNu8),
        expected_pre_u32,
        "{}: PreNu8 checked u32",
        vector.name
    );
    assert_eq!(
        facts.zip317_logical_actions(activations, MAINNET_PRE_REDUCTION),
        expected_pre_u32,
        "{}: V5 before NU8 must use PreNu8",
        vector.name
    );
    let expected_pre_fee = expected_pre_u32.map(|_| {
        ZIP317_MARGINAL_FEE_BEFORE_REDUCTION_ZAT
            * u64::from(u32::try_from(pre_nu8_billed).unwrap_or(u32::MAX))
    });
    assert_eq!(
        zip317_conventional_fee_zat(facts, activations, MAINNET_PRE_REDUCTION),
        expected_pre_fee,
        "{}: V5 pre-NU8 conventional fee",
        vector.name
    );
}

fn assert_golden_nu8_height(
    vector: &GoldenVector,
    facts: &TransactionPublicFacts,
    activations: &NetworkUpgradeActivations,
    nu8_total: u64,
    nu8_billed: u64,
) {
    let expected_nu8_u32 = u32::try_from(nu8_total).ok();
    assert_eq!(
        vector.counts.logical_actions(ActionCountingRule::Revision3),
        expected_nu8_u32,
        "{}: Revision3 checked u32",
        vector.name
    );
    assert_eq!(
        facts.zip317_logical_actions(activations, TEST_NU8_HEIGHT),
        expected_nu8_u32,
        "{}: Revision3 via TransactionPublicFacts at NU8",
        vector.name
    );
    let expected_nu8_fee = expected_nu8_u32.map(|actions| {
        assert_eq!(
            zip317_fee_for_logical_actions_zat(
                actions,
                Network::ZcashMainnet,
                MAINNET_FROM_REDUCTION
            ),
            ZIP317_MARGINAL_FEE_FROM_REDUCTION_ZAT
                * u64::from(u32::try_from(nu8_billed).unwrap_or(u32::MAX)),
            "{}: fee schedule helper mismatch",
            vector.name
        );
        ZIP317_MARGINAL_FEE_FROM_REDUCTION_ZAT
            * u64::from(u32::try_from(nu8_billed).unwrap_or(u32::MAX))
    });
    assert_eq!(
        zip317_conventional_fee_zat(facts, activations, TEST_NU8_HEIGHT),
        expected_nu8_fee,
        "{}: Revision3 conventional fee at NU8",
        vector.name
    );
}

#[test]
fn nu8_upgrade_name_and_branch_id_match_zcash_protocol() -> eyre::Result<()> {
    let expected_branch_id = u32::from(BranchId::Nu8);
    assert_eq!(expected_branch_id, 0x42E1_3092);
    assert_eq!(ZIP317_REVISION_3_UPGRADE_NAME, "NU8");

    let activations = mainnet_nu8_activations(Some(TEST_NU8_HEIGHT))?;
    assert_eq!(
        activations.active_at(TEST_NU8_HEIGHT).map(|entry| (
            entry.branch_id,
            entry.name.as_str(),
            entry.activation_height
        )),
        Some((
            ConsensusBranchId::new(expected_branch_id),
            ZIP317_REVISION_3_UPGRADE_NAME,
            TEST_NU8_HEIGHT,
        ))
    );
    assert_eq!(
        activations.activation_height_by_name(ZIP317_REVISION_3_UPGRADE_NAME),
        Some(TEST_NU8_HEIGHT)
    );
    assert_eq!(
        ActionCountingRule::for_height(&activations, BlockHeight::new(TEST_NU8_HEIGHT.value() - 1)),
        ActionCountingRule::PreNu8
    );
    assert_eq!(
        ActionCountingRule::for_height(&activations, TEST_NU8_HEIGHT),
        ActionCountingRule::Revision3
    );
    Ok(())
}

#[test]
fn golden_vectors_match_both_zip317_rules_and_grace_floor() -> eyre::Result<()> {
    let activations = mainnet_nu8_activations(Some(TEST_NU8_HEIGHT))?;
    for vector in GOLDEN_VECTORS {
        assert_golden_vector(vector, &activations);
    }
    Ok(())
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
                    vector
                        .counts
                        .transparent_sizes_fit_counts(TransactionVersion::V5),
                    "{}: realizable V5 counts must satisfy minimum byte sizes",
                    vector.name
                );
                assert!(
                    vector
                        .counts
                        .transparent_sizes_fit_counts(TransactionVersion::V6),
                    "{}: realizable V6 counts must satisfy minimum byte sizes",
                    vector.name
                );
            }
            VectorRealizability::Nu8ChainRealizable => {
                assert!(has_pq_data, "{}", vector.name);
                assert!(
                    !sub_bonsai_pq_input,
                    "{}: sub-Bonsai PQ inputs cannot occur on a real chain",
                    vector.name
                );
                assert!(
                    vector
                        .counts
                        .transparent_sizes_fit_counts(TransactionVersion::V7),
                    "{}: NU8-realizable counts must satisfy V7 minimum byte sizes",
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
fn v5_and_v6_after_nu8_apply_revision_3_with_zero_pq_bytes() -> eyre::Result<()> {
    let activations = mainnet_nu8_activations(Some(BlockHeight::new(2_000_000)))?;
    let eval_height = BlockHeight::new(2_000_000);
    let counts = TransactionComponentCounts {
        transparent_input_count: 16,
        transparent_legacy_input_size_bytes: 16 * 150,
        ..TransactionComponentCounts::EMPTY
    };
    for version in [TransactionVersion::V5, TransactionVersion::V6] {
        let facts = public_facts_for_counts(counts, version);
        assert_eq!(
            facts.zip317_logical_actions(&activations, eval_height),
            Some(15)
        );
        assert_eq!(
            facts.zip317_logical_actions(&activations, BlockHeight::new(1_999_999)),
            Some(16)
        );
    }
    Ok(())
}

#[test]
fn corrupt_transparent_input_splits_are_rejected() {
    // Non-zero PQ bytes on V5/V6 fail consistency check.
    let pq_on_pre_v7 = TransactionComponentCounts {
        transparent_input_count: 1,
        transparent_pq_input_size_bytes: 43,
        ..TransactionComponentCounts::EMPTY
    };
    for version in [
        TransactionVersion::V4,
        TransactionVersion::V5,
        TransactionVersion::V6,
    ] {
        assert!(!pq_on_pre_v7.transparent_sizes_fit_counts(version));
    }
    assert!(pq_on_pre_v7.transparent_sizes_fit_counts(TransactionVersion::V7));

    // Sub-43B PQ input bytes fail on V7, and both non-zero with 1 counted input fail.
    let sub_43_pq = TransactionComponentCounts {
        transparent_input_count: 1,
        transparent_pq_input_size_bytes: 42,
        ..TransactionComponentCounts::EMPTY
    };
    assert!(!sub_43_pq.transparent_sizes_fit_counts(TransactionVersion::V7));

    let both_parts_single_input = TransactionComponentCounts {
        transparent_input_count: 1,
        transparent_legacy_input_size_bytes: 43,
        transparent_pq_input_size_bytes: 43,
        ..TransactionComponentCounts::EMPTY
    };
    assert!(!both_parts_single_input.transparent_sizes_fit_counts(TransactionVersion::V7));
    assert!(
        TransactionComponentCounts {
            transparent_input_count: 2,
            ..both_parts_single_input
        }
        .transparent_sizes_fit_counts(TransactionVersion::V7)
    );

    // V7 legacy input minimum is 43B (41B pre-v7 + 2B sighashInfo).
    let v7_under_min_legacy = TransactionComponentCounts {
        transparent_input_count: 1,
        transparent_legacy_input_size_bytes: 41,
        ..TransactionComponentCounts::EMPTY
    };
    assert!(v7_under_min_legacy.transparent_sizes_fit_counts(TransactionVersion::V5));
    assert!(!v7_under_min_legacy.transparent_sizes_fit_counts(TransactionVersion::V7));

    // Zero inputs with non-zero PQ bytes fail on all versions.
    let zero_inputs_pq = TransactionComponentCounts {
        transparent_pq_input_size_bytes: 43,
        ..TransactionComponentCounts::EMPTY
    };
    assert!(!zero_inputs_pq.transparent_sizes_fit_counts(TransactionVersion::V7));
}

#[test]
fn differential_sweep_verifies_production_rules_and_monotonicity() -> eyre::Result<()> {
    let activations = mainnet_nu8_activations(Some(TEST_NU8_HEIGHT))?;
    let legacy_samples = [0_u32, 1, 41, 148, 150, 296, 300, 1_200, 2_400, 10_000];
    let pq_samples = [0_u32, 1, 43, 59, 60, 61, 799, 800, 801, 7_903, 15_806];
    let output_samples = [0_u32, 34, 42, 68, 840, 2_000];
    let orchard_samples = [0_u32, 1, 2];

    for &legacy in &legacy_samples {
        for &pq in &pq_samples {
            let counts = TransactionComponentCounts {
                transparent_legacy_input_size_bytes: legacy,
                transparent_pq_input_size_bytes: pq,
                ..TransactionComponentCounts::EMPTY
            };
            let pre_input = ActionCountingRule::PreNu8.transparent_input_actions(counts);
            let nu8_input = ActionCountingRule::Revision3.transparent_input_actions(counts);
            assert!(
                nu8_input <= pre_input,
                "legacy={legacy}, pq={pq}: Revision3 ({nu8_input}) <= PreNu8 ({pre_input})"
            );

            let next_legacy = TransactionComponentCounts {
                transparent_legacy_input_size_bytes: legacy + 1,
                transparent_pq_input_size_bytes: pq,
                ..TransactionComponentCounts::EMPTY
            };
            let next_pq = TransactionComponentCounts {
                transparent_legacy_input_size_bytes: legacy,
                transparent_pq_input_size_bytes: pq + 1,
                ..TransactionComponentCounts::EMPTY
            };
            assert!(ActionCountingRule::PreNu8.transparent_input_actions(next_legacy) >= pre_input);
            assert!(
                ActionCountingRule::Revision3.transparent_input_actions(next_legacy) >= nu8_input
            );
            assert!(ActionCountingRule::PreNu8.transparent_input_actions(next_pq) >= pre_input);
            assert!(ActionCountingRule::Revision3.transparent_input_actions(next_pq) >= nu8_input);

            for &output_bytes in &output_samples {
                for &orchard in &orchard_samples {
                    let full = TransactionComponentCounts {
                        transparent_legacy_input_size_bytes: legacy,
                        transparent_pq_input_size_bytes: pq,
                        transparent_output_size_bytes: output_bytes,
                        orchard_action_count: orchard,
                        ..TransactionComponentCounts::EMPTY
                    };
                    let facts = public_facts_for_counts(full, TransactionVersion::V7);
                    assert_eq!(
                        facts.zip317_logical_actions(&activations, TEST_NU8_HEIGHT),
                        full.logical_actions(ActionCountingRule::Revision3)
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
fn nu8_weighted_matches_16_to_15_scaling_and_800_byte_step_boundaries() {
    for factor in 1_u32..=10 {
        let counts = TransactionComponentCounts {
            transparent_legacy_input_size_bytes: factor * 16 * 150,
            ..TransactionComponentCounts::EMPTY
        };
        assert_eq!(
            ActionCountingRule::PreNu8.transparent_input_actions(counts),
            u64::from(16 * factor)
        );
        assert_eq!(
            ActionCountingRule::Revision3.transparent_input_actions(counts),
            u64::from(15 * factor)
        );
    }

    for multiple in 1_u32..=12 {
        let target = multiple * 800;
        let pure_pq_below = TransactionComponentCounts {
            transparent_pq_input_size_bytes: target - 1,
            ..TransactionComponentCounts::EMPTY
        };
        let pure_pq_exact = TransactionComponentCounts {
            transparent_pq_input_size_bytes: target,
            ..TransactionComponentCounts::EMPTY
        };
        let pure_pq_above = TransactionComponentCounts {
            transparent_pq_input_size_bytes: target + 1,
            ..TransactionComponentCounts::EMPTY
        };
        assert_eq!(
            ActionCountingRule::Revision3.transparent_input_actions(pure_pq_below),
            u64::from(multiple)
        );
        assert_eq!(
            ActionCountingRule::Revision3.transparent_input_actions(pure_pq_exact),
            u64::from(multiple)
        );
        assert_eq!(
            ActionCountingRule::Revision3.transparent_input_actions(pure_pq_above),
            u64::from(multiple + 1)
        );

        let mixed_legacy = 148_u32;
        let pq_at_exact = target - 5 * mixed_legacy;
        let mixed_below = TransactionComponentCounts {
            transparent_legacy_input_size_bytes: mixed_legacy,
            transparent_pq_input_size_bytes: pq_at_exact - 1,
            ..TransactionComponentCounts::EMPTY
        };
        let mixed_exact = TransactionComponentCounts {
            transparent_legacy_input_size_bytes: mixed_legacy,
            transparent_pq_input_size_bytes: pq_at_exact,
            ..TransactionComponentCounts::EMPTY
        };
        let mixed_above = TransactionComponentCounts {
            transparent_legacy_input_size_bytes: mixed_legacy,
            transparent_pq_input_size_bytes: pq_at_exact + 1,
            ..TransactionComponentCounts::EMPTY
        };
        assert_eq!(
            ActionCountingRule::Revision3.transparent_input_actions(mixed_below),
            u64::from(multiple)
        );
        assert_eq!(
            ActionCountingRule::Revision3.transparent_input_actions(mixed_exact),
            u64::from(multiple)
        );
        assert_eq!(
            ActionCountingRule::Revision3.transparent_input_actions(mixed_above),
            u64::from(multiple + 1)
        );
    }
}

#[test]
fn zcash_primitives_standard_fee_rule_matches_pre_nu8_vectors() -> eyre::Result<()> {
    let activations = mainnet_nu8_activations(None)?;
    let rule = StandardFeeRule::standard();
    for vector in GOLDEN_VECTORS {
        if vector.realizability == VectorRealizability::ArithmeticOnly
            || vector.counts.sprout_joinsplit_count > 0
            || vector.pq_bytes > 0
            || vector.has_pq_output
        {
            continue;
        }
        let facts = public_facts_for_counts(vector.counts, TransactionVersion::V5);
        let inputs = [InputSize::Legacy(usize::try_from(
            vector.counts.transparent_legacy_input_size_bytes,
        )?)];
        let outputs = [usize::try_from(
            vector.counts.transparent_output_size_bytes,
        )?];
        for height in [MAINNET_PRE_REDUCTION, MAINNET_FROM_REDUCTION] {
            let expected = rule
                .fee_required(
                    &MAIN_NETWORK,
                    zcash_protocol::consensus::BlockHeight::from_u32(height.value()),
                    inputs.clone(),
                    outputs,
                    usize::try_from(vector.counts.sapling_spend_count)?,
                    usize::try_from(vector.counts.sapling_output_count)?,
                    usize::try_from(vector.counts.orchard_action_count)?,
                    usize::try_from(vector.counts.ironwood_action_count)?,
                )
                .map_err(|err| eyre::eyre!("{err}"))?
                .into_u64();
            assert_eq!(
                zip317_conventional_fee_zat(&facts, &activations, height),
                Some(expected),
                "{}: FeeRule::standard parity at height {}",
                vector.name,
                height.value()
            );
        }
    }
    Ok(())
}
