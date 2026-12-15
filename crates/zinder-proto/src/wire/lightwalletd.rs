use zinder_core::{
    TransparentLock, TransparentUnspentOutput,
    wire::{encode_internal_transaction_id, has_post_quantum_lookup_prefix},
};

use crate::compat::lightwalletd::{GetAddressUtxosReply, PoolType, PqOutputData};

/// Deprecated numeric alias for [`PoolType::PqTransparent`].
#[deprecated(
    note = "use `zinder_proto::compat::lightwalletd::PoolType::PqTransparent as i32` directly"
)]
pub const LIGHTWALLETD_POOL_TYPE_POST_QUANTUM: i32 = PoolType::PqTransparent as i32;

/// Why an indexed output cannot be encoded for a lightwalletd address.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum LightwalletdAddressUtxoError {
    /// The output index does not fit the reply.
    #[error("transparent output index exceeds i32")]
    Index,
    /// The output value does not fit the reply.
    #[error("transparent output value exceeds i64")]
    Value,
    /// The address and the indexed output name different lock kinds.
    #[error("transparent address lookup returned a different lock kind")]
    LockKind,
}

/// Encodes an indexed output with its validated lightwalletd lookup address.
///
/// Post-quantum replies carry lock data and an empty script. The outpoint uses
/// the shared transparent index space for both lock kinds.
///
/// # Errors
///
/// Returns an error if the output's lock kind disagrees with the address, or if
/// the index or value cannot be represented in the reply.
pub fn lightwalletd_address_utxo_message(
    address: &str,
    utxo: TransparentUnspentOutput,
) -> Result<GetAddressUtxosReply, LightwalletdAddressUtxoError> {
    let (script, pq) = match utxo.lock {
        TransparentLock::Script { script_pub_key } => (script_pub_key, None),
        TransparentLock::PostQuantum {
            format,
            scheme,
            commitment,
        } => (
            Vec::new(),
            Some(PqOutputData {
                format: u32::from(format),
                scheme: u32::from(scheme),
                commitment: commitment.to_vec(),
            }),
        ),
    };
    if pq.is_some() != has_post_quantum_lookup_prefix(address) {
        return Err(LightwalletdAddressUtxoError::LockKind);
    }
    Ok(GetAddressUtxosReply {
        address: address.to_owned(),
        txid: encode_internal_transaction_id(utxo.outpoint.transaction_id).to_vec(),
        index: i32::try_from(utxo.outpoint.output_index)
            .map_err(|_| LightwalletdAddressUtxoError::Index)?,
        script,
        value_zat: i64::try_from(utxo.value_zat)
            .map_err(|_| LightwalletdAddressUtxoError::Value)?,
        height: u64::from(utxo.block_height.value()),
        pq,
    })
}
