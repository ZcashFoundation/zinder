//! Encoded sizes for mempool admission.

use prost::encoding::{encoded_len_varint, key_len};
use zinder_core::{
    BlockHeight, ChainEpoch, CompactShieldedAction, CompactTransactionData, MempoolEntry,
    TransparentInputKind, TransparentLock, TransparentMempoolOutput, TransparentMempoolSpend,
    wire::encode_zinder_native_chain_name,
};

const HASH_BYTES: usize = 32;
const RPC_HASH_HEX_BYTES: usize = HASH_BYTES * 2;

/// Returns the protobuf payload length of [`super::mempool_entry_message`].
///
/// Counts field framing and lengths from the domain entry without allocating
/// buffers or computing lock hashes.
#[must_use]
pub fn mempool_entry_encoded_len(entry: &MempoolEntry) -> usize {
    let mut len = delimited(1, RPC_HASH_HEX_BYTES)
        + entry
            .auth_digest()
            .map_or(0, |_| delimited(2, RPC_HASH_HEX_BYTES))
        + bytes(3, entry.raw_transaction_bytes().len())
        + uint(5, entry.first_seen_unix_millis().value())
        + delimited(6, chain_epoch_len(entry.first_seen_chain_epoch()));

    if let Some(decoded) = entry.decoded() {
        len += delimited(4, compact_scan_len(decoded.compact_transaction_data()));
        len += decoded
            .transparent_outputs()
            .iter()
            .map(transparent_output_len)
            .sum::<usize>();
        len += decoded
            .transparent_spends()
            .iter()
            .map(transparent_spend_len)
            .sum::<usize>();
    }
    len
}

/// Returns the bytes `entry` takes in the repeated `entries` field of a
/// `MempoolSnapshotResponse`, including its field key and length prefix.
#[must_use]
pub fn mempool_snapshot_entry_encoded_len(entry: &MempoolEntry) -> usize {
    delimited(4, mempool_entry_encoded_len(entry))
}

fn chain_epoch_len(epoch: ChainEpoch) -> usize {
    let tip_len =
        |height: BlockHeight| uint(1, height.value().into()) + delimited(2, RPC_HASH_HEX_BYTES);
    uint(1, epoch.id.value())
        + bytes(2, encode_zinder_native_chain_name(epoch.network).len())
        + uint(3, epoch.artifact_schema_version.value().into())
        + uint(4, epoch.created_at.value())
        + delimited(5, tip_len(epoch.visible_tip_height))
        + delimited(6, tip_len(epoch.settled_tip_height))
        + uint(7, epoch.tip_metadata.sapling_commitment_tree_size.into())
        + uint(8, epoch.tip_metadata.orchard_commitment_tree_size.into())
        + uint(9, epoch.tip_metadata.ironwood_commitment_tree_size.into())
}

fn compact_scan_len(scan: &CompactTransactionData) -> usize {
    let action_len = |action: &CompactShieldedAction| {
        delimited(1, action.nullifier.len())
            + delimited(2, action.commitment.len())
            + delimited(3, action.ephemeral_key.len())
            + delimited(4, action.ciphertext.len())
    };
    scan.fee_zat
        .map_or(0, |fee| key_len(1) + encoded_len_varint(fee))
        + fixed_message_list_len(2, &scan.sapling_spends, |spend| {
            delimited(1, spend.nullifier.len())
        })
        + fixed_message_list_len(3, &scan.sapling_outputs, |output| {
            delimited(1, output.commitment.len())
                + delimited(2, output.ephemeral_key.len())
                + delimited(3, output.ciphertext.len())
        })
        + fixed_message_list_len(4, &scan.orchard_actions, action_len)
        + fixed_message_list_len(5, &scan.ironwood_actions, action_len)
        + scan
            .transparent_inputs
            .iter()
            .map(|input| {
                delimited(
                    6,
                    delimited(1, HASH_BYTES) + uint(2, input.previous_output_index.into()),
                )
            })
            .sum::<usize>()
        + scan
            .transparent_outputs
            .iter()
            .map(|output| {
                delimited(
                    7,
                    uint(1, output.value_zat) + bytes(2, output.script_pub_key.len()),
                )
            })
            .sum::<usize>()
        + scan
            .post_quantum_inputs
            .iter()
            .map(|input| {
                delimited(
                    8,
                    delimited(1, HASH_BYTES) + uint(2, input.previous_output_index.into()),
                )
            })
            .sum::<usize>()
        + scan
            .post_quantum_outputs
            .iter()
            .map(|output| {
                delimited(
                    9,
                    uint(1, output.value_zat)
                        + uint(2, output.format.into())
                        + uint(3, output.scheme.into())
                        + bytes(4, output.commitment.len()),
                )
            })
            .sum::<usize>()
}

/// Every member of a fixed-width list has the same encoded payload length.
fn fixed_message_list_len<T>(
    tag: u32,
    messages: &[T],
    payload_len: impl FnOnce(&T) -> usize,
) -> usize {
    messages.first().map_or(0, |message| {
        messages.len() * delimited(tag, payload_len(message))
    })
}

fn transparent_output_len(output: &TransparentMempoolOutput) -> usize {
    let lock_len = match &output.lock {
        // The script oneof arm remains present for a zero-length script.
        TransparentLock::Script { script_pub_key, .. } => delimited(2, script_pub_key.len()),
        TransparentLock::PostQuantum {
            format,
            scheme,
            commitment,
        } => delimited(
            5,
            uint(1, (*format).into()) + uint(2, (*scheme).into()) + delimited(3, commitment.len()),
        ),
    };
    delimited(
        7,
        delimited(1, HASH_BYTES)
            + delimited(3, outpoint_len(output.outpoint.output_index))
            + uint(4, output.value_zat)
            + lock_len,
    )
}

fn transparent_spend_len(spend: &TransparentMempoolSpend) -> usize {
    delimited(
        8,
        delimited(1, outpoint_len(spend.spent_outpoint.output_index))
            + delimited(2, RPC_HASH_HEX_BYTES)
            + uint(
                3,
                u64::from(spend.input_kind == TransparentInputKind::PostQuantum),
            ),
    )
}

fn outpoint_len(output_index: u32) -> usize {
    delimited(1, RPC_HASH_HEX_BYTES) + uint(2, output_index.into())
}

fn delimited(tag: u32, len: usize) -> usize {
    key_len(tag) + prost::length_delimiter_len(len) + len
}

fn bytes(tag: u32, len: usize) -> usize {
    if len == 0 { 0 } else { delimited(tag, len) }
}

fn uint(tag: u32, number: u64) -> usize {
    if number == 0 {
        0
    } else {
        key_len(tag) + encoded_len_varint(number)
    }
}
