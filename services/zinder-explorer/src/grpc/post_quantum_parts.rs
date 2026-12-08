//! Post-quantum inputs and outputs of version 7 transactions on explorer
//! responses.
//!
//! A post-quantum output has no script, so explorer responses list it apart
//! from the script outputs, with its lock. The lists map onto the draft
//! lightwalletd protocol's `pqVin` and `pqVout`.

use std::collections::HashMap;

use zinder_core::{
    TransactionId, TransparentInputFact, TransparentLock, TransparentOutPoint,
    TransparentOutputFact,
};
use zinder_proto::v1::explorer::{
    DisplacedBlockPostQuantumCoinbaseOutput as WireDisplacedPostQuantumOutput, PostQuantumInput,
    PostQuantumOutput,
};
use zinder_proto::v1::wallet;
use zinder_proto::wire::{outpoint_message, post_quantum_lock_message};

/// Encodes the post-quantum outputs among `outputs`, each with the spend
/// `spends` records for its outpoint.
pub(super) fn encode_post_quantum_outputs(
    transaction_id: TransactionId,
    outputs: &[TransparentOutputFact],
    spends: &HashMap<TransparentOutPoint, wallet::TransparentSpend>,
) -> Vec<PostQuantumOutput> {
    outputs
        .iter()
        .filter_map(|output| {
            let TransparentLock::PostQuantum {
                format,
                scheme,
                commitment,
            } = &output.lock
            else {
                return None;
            };
            Some(PostQuantumOutput {
                output_index: output.output_index,
                value_zat: output.value_zat,
                lock: Some(post_quantum_lock_message(*format, *scheme, commitment)),
                spent_by: spends
                    .get(&TransparentOutPoint::new(
                        transaction_id,
                        output.output_index,
                    ))
                    .cloned(),
            })
        })
        .collect()
}

/// Encodes post-quantum inputs, each with the spent output's value when
/// `value_of` knows it.
pub(super) fn encode_post_quantum_inputs(
    inputs: &[TransparentInputFact],
    value_of: impl Fn(&TransparentInputFact) -> Option<u64>,
) -> Vec<PostQuantumInput> {
    inputs
        .iter()
        .map(|input| PostQuantumInput {
            input_index: input.input_index,
            spent_outpoint: Some(outpoint_message(&input.spent_outpoint)),
            value_zat: value_of(input),
        })
        .collect()
}

/// Encodes the post-quantum outputs among a coinbase's `outputs` for a
/// displaced block or its canonical counterpart.
pub(super) fn encode_displaced_post_quantum_coinbase_outputs(
    outputs: &[TransparentOutputFact],
) -> Vec<WireDisplacedPostQuantumOutput> {
    outputs
        .iter()
        .filter_map(|output| {
            let TransparentLock::PostQuantum {
                format,
                scheme,
                commitment,
            } = &output.lock
            else {
                return None;
            };
            Some(WireDisplacedPostQuantumOutput {
                output_index: output.output_index,
                value_zat: output.value_zat,
                lock: Some(post_quantum_lock_message(*format, *scheme, commitment)),
            })
        })
        .collect()
}
